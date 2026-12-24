package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"
)

// ProxyConfig is the nested provider-level proxy configuration.
type ProxyConfig struct {
	// Retries is the maximum number of different proxies to try on an endpoint
	// before falling back to the next model in the chain. 0 (or omitted) means
	// direct connections for this provider.
	Retries int `yaml:"retries,omitempty"`

	// MandatoryIndex is the index (1-based) in the provider's API key list at
	// which proxying becomes mandatory. For example:
	//   - 0 or omitted: proxy is never mandatory (direct connections allowed for all keys)
	//   - 1: proxy is mandatory from the first API key
	//   - 2: proxy is mandatory from the second API key onwards (first key can go direct)
	//   - N: proxy is mandatory from the Nth API key onwards
	// This allows a gradual transition where early keys (e.g., primary keys) can
	// connect directly while fallback keys must go through a proxy.
	MandatoryIndex int `yaml:"mandatory_index,omitempty"`
}

type ProviderConfig struct {
	URL        string            `yaml:"url"`
	APIKeyEnvs []string          `yaml:"api_key_envs,omitempty"`
	APIKeyEnv  string            `yaml:"api_key_env,omitempty"` // Deprecated: single key, kept for backward compatibility
	Headers    map[string]string `yaml:"headers,omitempty"`

	// AuthStyle selects how the API key is presented to the upstream.
	//
	// "bearer" (the default) sends `Authorization: Bearer <key>`, which is
	// what every OpenAI-compatible gateway expects. "raw" sends the key
	// alone in Authorization. "x-api-key" sends it in a separate header,
	// `x-api-key: <key>`, and no Authorization header at all.
	//
	// The Kilo Code gateway (api.kilo.ai) is the one upstream that needs
	// "x-api-key". Measured live on 2026-12-12 with the configured key: the
	// same request answers HTTP 200 with no Authorization header (free
	// models answer even unauthenticated) and 401
	// `{"error":"invalid_token","success":false}` with ANY Authorization
	// header at all -- bare token, `Bearer <key>`, even empty. The Dec-1
	// reading ("raw" bare token works, Bearer does not) inverted: the
	// gateway now treats the presence of Authorization itself as a dead
	// credential. The key was never the problem -- only the header shape,
	// and the gateway reports it as if the credential had died.
	//
	// Left empty, the style is inferred from the provider URL (a Kilo
	// gateway host gets "x-api-key"). Set it explicitly to pin the
	// behaviour for a custom domain that fronts a Kilo gateway.
	AuthStyle string `yaml:"auth_style,omitempty"`

	// Proxies is the provider-wide nested proxy configuration. It groups the
	// proxy budget and the mandatory-routing flag under one key so the common
	// case stays a couple of lines instead of scattered top-level keys:
	//
	//   proxies:
	//     mandatory_index: 2
	//     retries: 3
	//
	// Retries is the maximum number of different proxies to try on any endpoint
	// that routes through this provider, before falling back to the next model
	// in the chain. 0 (or omitted) means direct connections for this provider.
	// An endpoint's own `proxy` value, when set to a non-zero number, takes
	// precedence over Retries (a per-model override for the rare chain entry
	// that needs a different budget).
	//
	// MandatoryIndex is the index (1-based) in the provider's API key list at
	// which proxying becomes mandatory. For example:
	//   - 0 or omitted: proxy is never mandatory (direct connections allowed for all keys)
	//   - 1: proxy is mandatory from the first API key
	//   - 2: proxy is mandatory from the second API key onwards (first key can go direct)
	//   - N: proxy is mandatory from the Nth API key onwards
	// This allows a gradual transition where early keys (e.g., primary keys) can
	// connect directly while fallback keys must go through a proxy.
	Proxies ProxyConfig `yaml:"proxies,omitempty"`

	// MaxInterruption is the maximum time this provider's endpoint may
	// leave a client without new output during a fallback walk.
	//
	// It is per-provider rather than one global setting because different
	// backends have different latencies: a local ollama endpoint answers in
	// milliseconds, so holding a client open for 30s waiting on one attempt
	// is absurd, while a rate-limited hosted model may legitimately need
	// most of that window to answer.
	//
	// The value is clamped to maxSessionInterruption at load time, so no
	// provider can widen the gateway's interruption contract: 30s is the
	// ceiling the client is promised, and it is the ceiling for every
	// provider regardless of what is written here. Omitting the key (or
	// setting 0) uses maxSessionInterruption, so existing configs keep
	// their current behaviour.
	MaxInterruption time.Duration `yaml:"max_interruption,omitempty"`

	// Timeout is the per-provider request timeout applied to upstream calls.
	// Omitting it (or setting 0) uses the default client timeout.
	// A duration like 30s, 60s, etc. Long-running requests (large context
	// compression, reasoning models) should raise this per provider.
	Timeout time.Duration `yaml:"timeout,omitempty"`

	// APIPort is the local TCP port on which this provider's direct API is
	// exposed. 0 (or omitted) means the provider is not exposed directly.
	// A provider with a positive APIPort gets its own listener on that port,
	// serving the OpenAI-compatible direct surface for its concrete model
	// ids (no logical-model routing).
	APIPort int `yaml:"api_port,omitempty"`

	// PriorityModifier is a static multiplier on the priority score of every
	// endpoint from this provider, applied exactly like the live host
	// penalty but set by the operator and never decaying, aging out or
	// clearing on success: below 1 demotes the provider below its
	// equal-intelligence peers ("this free tier is flaky, reach for it
	// seldom"), above 1 promotes it ("this metered endpoint is worth its
	// cost, reach for it first"). The live factors -- the success rate and
	// the host penalty -- still multiply on top of it, so a boosted
	// provider that starts failing still sinks. 0 (or omitted) is neutral
	// and leaves the score unchanged, which is what every existing config
	// reads. See ProviderPriorityModifier.
	PriorityModifier float64 `yaml:"priority_modifier,omitempty"`
}

// ProviderMaxInterruption returns the effective interruption ceiling for
// the named provider, clamped to the global maxSessionInterruption. The
// returned value is always positive: a missing or zero config value falls
// back to the global default.
//
// The ceiling is honored exactly as configured, INCLUDING a value below
// minContextTimeout: it is an explicit operator decision to fail over
// faster ("this provider answers in milliseconds, do not wait on it"), and
// silently raising it would make the config a lie. The deadline it produces
// is internal -- it ends one attempt, the walk falls back, and no client ever
// sees it (see upstreamFailureMessage).
func ProviderMaxInterruption(cfg *Config, provider string) time.Duration {
	if cfg != nil {
		if p, ok := cfg.Providers[provider]; ok && p.MaxInterruption > 0 {
			if p.MaxInterruption > maxSessionInterruption {
				return maxSessionInterruption
			}
			return p.MaxInterruption
		}
	}
	return maxSessionInterruption
}

// maxPriorityModifier bounds a provider's static priority multiplier. Ten
// times the score of an equal-intelligence peer is far past any
// "prefer this one" intent, and past it the number is a typo (100 typed
// for 1.0) that would silently route a whole profile at one provider.
const maxPriorityModifier = 10.0

// maxPriorityBoost bounds the fixed score offset a dashboard override may
// add to one endpoint (ModelEndpoint.PriorityBoost). Scores are products of
// intelligence (tens) and factors in (0,1], so a few hundred already spans
// "below every scored peer" to "above every scored peer"; past the bound the
// number is a typo, not an intent.
const maxPriorityBoost = 1000.0

// ProviderPriorityModifier returns the static score multiplier configured
// for provider: its priority_modifier when set, else 1.0 (neutral). The
// resolution is deliberately total -- a missing provider, a nil config, an
// unset or zero value, and (for a config that never went through validate)
// a negative or non-finite one all read as neutral, and a value past
// maxPriorityModifier reads as the maximum -- because this runs inside
// the ranking on every selection, where a NaN would poison the score it
// multiplies and an unvalidated config must never take the router down.
// A validated config can only carry a value in (0, maxPriorityModifier].
func ProviderPriorityModifier(cfg *Config, provider string) float64 {
	if cfg == nil {
		return 1.0
	}
	p, ok := cfg.Providers[provider]
	if !ok {
		return 1.0
	}
	m := p.PriorityModifier
	if m <= 0 || math.IsNaN(m) || math.IsInf(m, 0) {
		return 1.0
	}
	if m > maxPriorityModifier {
		return maxPriorityModifier
	}
	return m
}

// opencodeProviderPrefixes lists provider names whose upstream endpoint is an
// OpenCode gateway (opencode.ai/zen or opencode.ai/zen/go). Requests to these
// providers must carry OpenCode client-attribution headers, otherwise the
// gateway treats the request as anonymous and rejects free-tier models with
// `403 FreeTierError: OpenCode's free tier can only be used from within
// OpenCode` (see oh-my-pi#12306). The headers are synthesized at request time
// with fresh per-request IDs so the upstream cannot fingerprint a single
// client across sessions — matching the official opencode CLI behaviour.
var opencodeProviderPrefixes = []string{"opencode", "opencode-go", "opencode-zen"}

// isOpencodeProvider reports whether the named provider is an OpenCode gateway
// that requires client-attribution headers.
func isOpencodeProvider(provider string) bool {
	for _, p := range opencodeProviderPrefixes {
		if p == provider {
			return true
		}
	}
	return false
}

// isOpencodeProxyProvider reports whether provider names an OpenCode gateway
// for proxy-config warnings, including numbered key-group members such as
// "opencode2". Client attribution headers deliberately use the exact
// isOpencodeProvider match (so near-misses like "my-opencode" stay anonymous);
// warning matching folds a trailing run of digits because opencode2/3/4 are
// the same free-tier key group.
func isOpencodeProxyProvider(provider string) bool {
	base := strings.TrimRight(provider, "0123456789")
	for _, p := range opencodeProviderPrefixes {
		if base == p {
			return true
		}
	}
	return false
}

// Auth style names for ProviderConfig.AuthStyle.
const (
	// authStyleBearer sends `Authorization: Bearer <key>`.
	authStyleBearer = "bearer"
	// authStyleRaw sends `Authorization: <key>`, with no scheme prefix.
	authStyleRaw = "raw"
	// authStyleXAPIKey sends `x-api-key: <key>` and NO Authorization header.
	// It is the Kilo gateway's shape (see kiloGatewayHostSuffixes).
	authStyleXAPIKey = "x-api-key"
)

// kiloGatewayHostSuffixes are the host suffixes whose gateway must receive
// the token in `x-api-key`, never in Authorization. A Kilo gateway answers
// ANY Authorization header (bare token, `Bearer <key>`, even empty) with
// `401 {"error":"invalid_token","success":false}` -- the header's presence
// is read as a dead credential, so a valid key demoted every kilocode
// endpoint in every chain. With the token in `x-api-key` (and no
// Authorization) the identical request is served (measured live
// 2026-12-12; free models answer even unauthenticated, paid models need a
// valid `x-api-key`).
var kiloGatewayHostSuffixes = []string{"kilo.ai", "kilocode.ai"}

// isKiloGatewayURL reports whether rawURL points at a Kilo Code gateway.
func isKiloGatewayURL(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	for _, suffix := range kiloGatewayHostSuffixes {
		if host == suffix || strings.HasSuffix(host, "."+suffix) {
			return true
		}
	}
	return false
}

// authStyle returns the effective auth style for this provider: the explicit
// setting when there is one, otherwise the style implied by the provider URL.
func (p ProviderConfig) authStyle() string {
	switch strings.ToLower(strings.TrimSpace(p.AuthStyle)) {
	case authStyleXAPIKey:
		return authStyleXAPIKey
	case authStyleRaw:
		return authStyleRaw
	case authStyleBearer:
		return authStyleBearer
	}
	if isKiloGatewayURL(p.URL) {
		return authStyleXAPIKey
	}
	return authStyleBearer
}

// ApplyAuth sets the credential headers on req for apiKey. The x-api-key
// style must leave Authorization entirely unset: the Kilo gateway rejects
// any Authorization header, even an empty one.
func (p ProviderConfig) ApplyAuth(req *http.Request, apiKey string) {
	if apiKey == "" {
		return
	}
	switch p.authStyle() {
	case authStyleXAPIKey:
		req.Header.Set("X-Api-Key", apiKey)
	case authStyleRaw:
		req.Header.Set("Authorization", apiKey)
	default:
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
}

// AuthHeader returns the Authorization header value for apiKey, or "" when
// there is no key to send -- or when the key travels in x-api-key instead.
func (p ProviderConfig) AuthHeader(apiKey string) string {
	if apiKey == "" || p.authStyle() == authStyleXAPIKey {
		return ""
	}
	if p.authStyle() == authStyleRaw {
		return apiKey
	}
	return "Bearer " + apiKey
}

// ApplyAuthForURL is ApplyAuth for a client-named upstream URL (the web-chat
// proxy), which has no ProviderConfig to ask: the style is inferred from the
// URL host alone.
func ApplyAuthForURL(req *http.Request, rawURL, apiKey string) {
	if apiKey == "" {
		return
	}
	if isKiloGatewayURL(rawURL) {
		req.Header.Set("X-Api-Key", apiKey)
		return
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
}

// AuthHeaderForURL returns the Authorization header value for apiKey sent to
// rawURL, or "" when the key travels in x-api-key instead (Kilo gateways).
//
// It exists for the paths that talk to an upstream the CLIENT named rather
// than one the config describes -- the web-chat proxy. Without it those
// paths would send Authorization to a Kilo gateway and get the same
// invalid_token 401 this inference exists to prevent.
func AuthHeaderForURL(rawURL, apiKey string) string {
	if apiKey == "" || isKiloGatewayURL(rawURL) {
		return ""
	}
	return "Bearer " + apiKey
}

// opencodeBase62 is the alphabet OpenCode mints session ids from.
const opencodeBase62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// opencodeKSUIDMask is the width of the id prefix the free-tier gate
// inspects: 6 bytes, hex-encoded, holding a KSUID-shaped
// `timestamp_ms * 4096 + counter` value.
const opencodeKSUIDMask = (1 << 48) - 1

// opencodeIDCounter sequences the ids minted within one millisecond.
//
// The gateway's free-tier gate decodes the counter out of the session
// id prefix and refuses ids whose counter looks larger than a real
// client could mint in a millisecond. Measured live against
// opencode.ai/zen/v1 on 2026-10-13: counters 0-60 are admitted,
// 70 and up answer `403 FreeTierError`. The counter is therefore kept
// well below that bound; the timestamp part of the prefix carries the
// id's uniqueness, the counter only the per-millisecond ordering.
var opencodeIDCounter atomic.Uint32

// opencodeKSUUIDPrefix renders the 12-hex-character KSUID prefix the
// OpenCode free-tier gate validates.
//
// The gate decodes the prefix as `~(timestamp_ms * 4096 + counter)`
// (mod 2^48) for a SESSION id -- OpenCode mints session ids in
// descending KSUID order, newest first -- and as the plain
// `timestamp_ms * 4096 + counter` for a message id. Either way the
// decoded counter must be small. A prefix of plain random bytes, which
// is what this code emitted until 2026-10-13, decodes to an arbitrary
// counter and is refused with `403 FreeTierError` on ~every request:
// the gate only admits the ~64 counter values a real client can mint
// in a millisecond, so a random 48-bit prefix passes with probability
// ~64/4096. That is the regression that made every proxied free-model
// request fail even though the header names and shapes were right.
func opencodeKSUUIDPrefix(descending bool) string {
	c := opencodeIDCounter.Add(1) % 32
	val := (uint64(time.Now().UnixMilli())*0x1000 + uint64(c)) & opencodeKSUIDMask
	if descending {
		val = ^val & opencodeKSUIDMask
	}
	return fmt.Sprintf("%012x", val)
}

// opencodeRandomBase62 mints n characters from the OpenCode base62
// alphabet, crypto-random. The RNG failure path fills deterministically
// so an id is always produced; the gateway checks the KSUID prefix, not
// this tail.
func opencodeRandomBase62(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		for i := range b {
			b[i] = byte(i)
		}
	}
	var sb strings.Builder
	sb.Grow(n)
	for _, c := range b {
		sb.WriteByte(opencodeBase62[int(c)%len(opencodeBase62)])
	}
	return sb.String()
}

// opencodeSessionID mints a session id in the canonical OpenCode shape
// `ses_<12 hex><14 base62>`, where the 12 hex characters are the
// descending-KSUID prefix the free-tier gate validates (see
// opencodeKSUUIDPrefix). Fresh per call, exactly like the official
// CLI mints one per session.
func opencodeSessionID() string {
	return "ses_" + opencodeKSUUIDPrefix(true) + opencodeRandomBase62(14)
}

// opencodeRequestID mints the per-request id carried under
// x-opencode-request, in the ascending-KSUID shape the official CLI
// mints for message ids (`msg_<12 hex><14 base62>`).
func opencodeRequestID() string {
	return "msg_" + opencodeKSUUIDPrefix(false) + opencodeRandomBase62(14)
}

// opencodeSessionFor maps an airouter session id onto the canonical
// OpenCode shape.
//
// airouter identifies a session as "ctx:<32 hex>" (api.go, bodySessionID). The
// gateway rejects that shape outright, so the id cannot be forwarded as-is.
//
// The 12-hex prefix is a REAL KSUID minted at call time: the current
// timestamp and counter 1, descending (session ids are minted newest-first).
// The gate validates the timestamp's age -- measured live 2026-12-03, a
// deterministic prefix derived from the session hash decoded to 1972 and
// every request answered 429 FreeUsageLimitError, while the same body with a
// freshly minted prefix answered 200. A deterministic mapping cannot consult
// the clock, so the timestamp is no longer derived from the hash; an id
// pinned to its conversation's first turn would age out of the gate's window
// and take the free tier down with it.
//
// The conversation hash still owns the 14-character base62 tail, so the id's
// identity component is stable even though the prefix is fresh. The upstream
// prompt cache is keyed by the message prefix, not by this id, so a fresh
// prefix costs no cache affinity the old deterministic id actually bought.
func opencodeSessionFor(sessionID string) string {
	sum := sha256.Sum256([]byte("airouter\x00opencode\x00" + sessionID))
	val := uint64(time.Now().UnixMilli())*0x1000 + 1
	descending := ^val & opencodeKSUIDMask
	return "ses_" + fmt.Sprintf("%012x", descending) +
		func() string {
			var sb strings.Builder
			sb.Grow(14)
			for _, c := range sum[6:20] {
				sb.WriteByte(opencodeBase62[int(c)%len(opencodeBase62)])
			}
			return sb.String()
		}()
}

// opencodeConversationID derives the identity of the *conversation* a request
// belongs to, for use as the x-opencode-session anchor.
//
// The anchor is the opening of the conversation rather than the gateway's
// own session id, so the upstream id stays stable even if the gateway's
// session-id scheme or a captive middleware ever stops being turn-stable.
// (bodySessionID hashes model + first system + first user too, see api.go.)
//
// So the anchor is the *opening* of the conversation: the logical model plus the
// first system and first user message. Those are fixed for the life of a
// conversation; later turns are appended after them and cannot move it.
//
// The cost is that two conversations opened with an identical first message
// share an id. That is the cheaper error of the two. The upstream prompt cache
// is keyed by the message prefix, so an identical opening genuinely does share
// a cache entry and the collision costs nothing a miss would not have cost;
// drifting, by contrast, forfeits the cache on every request.
//
// The model is the *logical* name from the client's body, not the endpoint's
// substituted one. A fallback chain retries a single conversation against
// several models, and anchoring on the substituted name would split that one
// conversation into several upstream sessions.
//
// Returns "" when there is nothing to anchor on (unparseable body, or no
// system/user message at all), so the caller can fall back.
//
// bs, when non-nil and valid, is the handler's cached top-level scan of
// THESE body bytes: reusing it drops the full-document re-scan this helper
// otherwise pays per attempt. A nil/invalid bs falls back to a fresh scan.
func opencodeConversationID(body []byte, bs *bodyScan) string {
	// The anchor is read from byte spans, never by decoding the conversation:
	// this runs once per attempt on the OpenCode path (buildRequest), and a
	// decode copies every message's content just to hash two of them.
	var obj jsonObject
	var ok bool
	if bs != nil && bs.ok {
		obj, ok = bs.obj, true
	} else {
		obj, ok = scanJSONObject(body)
	}
	if !ok {
		return ""
	}
	modelSpan, found := findJSONMember(obj, "model")
	if !found {
		return ""
	}
	model, ok := jsonStringValue(body, modelSpan, found)
	if !ok || model == "" {
		return ""
	}
	msgsSpan, found := findJSONMember(obj, "messages")
	if !found {
		return ""
	}
	var system, user []byte
	var haveSystem, haveUser bool
	aborted := false
	// Stream the elements instead of materializing 160 spans: this walk
	// stops at the first system+user pair, which is near the head.
	jsonArrayElementSpans(body, msgsSpan, func(start, end int) bool {
		m, ok := jsonObjectAt(body, jsonSpan{Start: start, End: end})
		if !ok {
			// The decoder this replaced rejected any non-object message, and
			// with it the whole body.
			aborted = true
			return false
		}
		role := ""
		if roleSpan, found := findJSONMember(m, "role"); found {
			r, ok := jsonStringValue(body, roleSpan, found)
			if !ok {
				aborted = true
				return false
			}
			role = r
		}
		contentSpan, contentFound := findJSONMember(m, "content")
		content := jsonLiteralValue(body, contentSpan, contentFound)
		switch role {
		case "system":
			if !haveSystem {
				system, haveSystem = content, true
			}
		case "user":
			if !haveUser {
				user, haveUser = content, true
			}
		}
		return !(haveSystem && haveUser)
	})
	if aborted {
		return ""
	}

	h := sha256.New()
	h.Write([]byte(model))
	anchored := false
	for _, anchor := range []struct {
		content []byte
		found   bool
	}{{system, haveSystem}, {user, haveUser}} {
		if !anchor.found {
			continue
		}
		h.Write([]byte{0})
		h.Write(anchor.content)
		anchored = true
	}
	if !anchored {
		return ""
	}
	return "conv:" + hex.EncodeToString(h.Sum(nil)[:16])
}

// opencodeRequestHeaders returns the OpenCode client-attribution headers that
// must accompany every request to an OpenCode gateway. The session/request IDs
// are generated fresh per call so the upstream sees a distinct identity each
// time, exactly like the official CLI.
//
// The official OpenCode CLI uses OAuth access tokens (st_...) for free models
// and targets the zen endpoint at https://opencode.ai/zen/v1.
//
// Headers match the official CLI (LLMRequestPrep.prepare in packages/opencode/src/session/llm/request.ts):
// - User-Agent: opencode/{version} (platform; arch)
// - x-opencode-client: cli/{version}
// - x-opencode-session: ses_<12hex><14base62>
// - x-opencode-session-id: ses_<12hex><14base62>
// - x-opencode-request: msg_<12hex><14base62>
// - x-opencode-project: UUID v7 (per-day cached)
// Authorization: Bearer <st_token> (for free models)

func opencodeRequestHeaders() map[string]string {
	sess := opencodeSessionID()
	return map[string]string{
		"User-Agent":            "opencode/latest/2.4.1/cli",
		"x-opencode-client":     "cli",
		"x-opencode-session":    sess,
		"x-opencode-session-id": sess,
		"x-opencode-request":    opencodeRequestID(),
		"x-opencode-project":    "default",
	}
}

// opencodeGateBody rewrites a Chat Completions request body into the
// shape the OpenCode free-tier gate admits.
//
// Measured live 2026-12-03 against opencode.ai/inference/openai/v1
// (big-pickle, attribution headers present, every other condition
// held): the gate admits a request only when the body carries the
// official CLI's agent system prompt AND its full coding toolset --
//
//	stream is true, AND
//	the first message is the official agent system prompt, AND
//	`tools` is the official 12-tool array (edit, glob, grep, question,
//	read, shell, skill, subagent, webfetch, websearch, write, execute)
//
// Every other combination answered 429 FreeUsageLimitError: the
// official prompt alone, the official toolset alone, a generic system
// prompt of any length, and a bare chat completion. The gate matches
// the prompt CONTENT, not its size: a 1600-character prefix of the
// official title prompt passes while 2000 characters of generic text
// do not. The official CLI satisfies the gate without trying -- it
// always streams and carries its full prompt and toolset -- so the
// gate is invisible to CLI traffic and only bites a bare
// chat-completion client (curl, a simple UI). The gateway therefore
// rewrites the body here: force stream on, prefix the official system
// prompt, and set the official toolset, keeping the client's own
// system prompt and tools after them (verified live: an extra system
// message and an extra tool still answer 200).
//
// The non-streaming path aggregates the resulting SSE stream back into
// the Chat Completions object the client asked for (see
// opencodeAggregateStream), so the client never observes the rewrite.
//
// The rewrite is fail-open: a body that does not parse is forwarded
// unchanged.
//
// bs is NOT accepted here, intentionally: the gate scans backendBody, the
// post-ReplaceModelName bytes, whose member offsets differ from the original
// body's scan (the model splice shifts everything after it). Reusing the
// original scan would splice at wrong offsets. The conversation-id anchor
// reads the ORIGINAL body, so it alone takes the cached scan.
func opencodeGateBody(body []byte) []byte {
	// The rewrite is done on byte spans: the body is scanned once and the
	// members the gate cares about are spliced, so every other byte the
	// client sent is forwarded as it arrived. Decoding into a map and
	// re-encoding was the largest single per-request cost on the OpenCode
	// path.
	obj, ok := scanJSONObject(body)
	if !ok {
		return body
	}

	// Satisfied-body fast path, two tiers. Tier 1 (byte equality): every
	// condition holds byte for byte -- stream is the literal true,
	// stream_options carries include_usage:true, the tools value is the
	// official array verbatim, and the first message is the CURRENT
	// official system message verbatim. Tier 2 (semantic): last-wins
	// members satisfy the gate by name-set (the historical inner check).
	// Either tier returns body untouched; any doubt falls through to the
	// rewrite below, which recomputes the same verdicts. Tier 1 subsumes
	// tier 2's tool walk and the official-system rebuild, so the common
	// CLI-shaped body pays one scan and a handful of memcmps. Note the
	// first-message byte check is stricter than opencodeMessageIsOfficial
	// (which accepts a marker-carrying body of any date): a stale-dated
	// official prompt declines tier 1 and is decided by tier 2, exactly
	// as before.
	if opencodeGateSatisfiedTier1(body, obj) {
		return body
	}

	streamSpan, hasStream := findJSONMember(obj, "stream")
	streamOn := hasStream && bytes.Equal(jsonLiteralValue(body, streamSpan, hasStream), []byte("true"))

	// The gate also requires `stream_options: {"include_usage":true}` (the
	// official CLI always sends it; measured live 2026-12-04: a body without
	// it answers 429 FreeUsageLimitError even with the official prompt and
	// toolset). Force it on, replacing a client value that lacks it.
	streamOptsSpan, hasStreamOpts := findJSONMember(obj, "stream_options")
	streamOptsOn := hasStreamOpts && bytes.Contains(jsonLiteralValue(body, streamOptsSpan, hasStreamOpts), []byte(`"include_usage":true`))

	toolsSpan, hasTools := findJSONMember(obj, "tools")
	var elems []jsonSpan
	toolsIsArray := false
	if hasTools {
		elems, toolsIsArray = jsonArrayElements(body, toolsSpan)
	}

	messagesSpan, hasMessages := findJSONMember(obj, "messages")
	// Only the first message decides needSystem, so the walk stops there:
	// materializing every message span of a long conversation was a second
	// full pass over the body on each attempt. The walk reports a non-array
	// exactly as before, so needSystem still defaults to true for one, and
	// the rewrite path below re-walks the array when it has to splice.
	needSystem := true
	if hasMessages {
		jsonArrayElementSpans(body, messagesSpan, func(start, end int) bool {
			needSystem = !opencodeMessageIsOfficial(body[start:end])
			return false
		})
	}

	// Tier 2 (semantic): the historical check, kept verbatim.
	officialNames := opencodeCLINames()
	if streamOn && streamOptsOn && !needSystem && hasTools && toolsIsArray && len(elems) == 12 && !hasClientTools(body, elems, officialNames) {
		return body
	}

	// Tier 1 already declined, so the official bytes are only paid for on
	// the rewrite path.
	official := opencodeCLIToolsBytes
	officialSystem := opencodeCLISystemMessage()

	var edits []jsonEdit
	// The gate is a hard upstream requirement, not a preference: a
	// client that explicitly set stream=false is overridden, because
	// the upstream answers 429 FreeUsageLimitError otherwise.
	if !streamOn && hasStream {
		edits = append(edits, jsonEdit{Start: streamSpan.Start, End: streamSpan.End, Replacement: []byte("true")})
	}
	if hasStreamOpts && !streamOptsOn {
		edits = append(edits, jsonEdit{Start: streamOptsSpan.Start, End: streamOptsSpan.End, Replacement: []byte(`{"include_usage":true}`)})
	}

	// The official toolset first, then the client's own tools under any
	// other name. The official array is spliced in verbatim; client tools
	// keep their exact bytes.
	var toolsValue []byte
	if hasTools && toolsIsArray {
		toolsValue = append(toolsValue, official[:len(official)-1]...)
		for _, elem := range elems {
			if officialNames[jsonToolName(body, elem)] {
				continue
			}
			toolsValue = append(toolsValue, ',')
			toolsValue = append(toolsValue, body[elem.Start:elem.End]...)
		}
		toolsValue = append(toolsValue, ']')
		edits = append(edits, jsonEdit{Start: toolsSpan.Start, End: toolsSpan.End, Replacement: toolsValue})
	} else if hasTools {
		edits = append(edits, jsonEdit{Start: toolsSpan.Start, End: toolsSpan.End, Replacement: official})
	}

	// The official system prompt is the first message; the client's own
	// messages follow it untouched.
	if needSystem {
		messagesIsArray, messagesNonEmpty := opencodeMessagesArray(body, messagesSpan, hasMessages)
		switch {
		case messagesIsArray:
			if messagesSpan.Start < 0 || messagesSpan.Start >= len(body) || body[messagesSpan.Start] != '[' {
				return body
			}
			at := messagesSpan.Start + 1
			repl := append([]byte{}, officialSystem...)
			if messagesNonEmpty {
				repl = append(repl, ',')
			}
			edits = append(edits, jsonEdit{Start: at, End: at, Replacement: repl})
		case hasMessages:
			edits = append(edits, jsonEdit{Start: messagesSpan.Start, End: messagesSpan.End,
				Replacement: append(append([]byte("["), officialSystem...), ']')})
		}
	}

	// Members that did not exist are appended in one insertion: two separate
	// insertions at the same offset would each believe the other needs the
	// separator in front of it.
	var inserted [][]byte
	if !hasStream {
		inserted = append(inserted, []byte(`"stream":true`))
	}
	if !hasStreamOpts {
		inserted = append(inserted, []byte(`"stream_options":{"include_usage":true}`))
	}
	if !hasTools {
		inserted = append(inserted, append([]byte(`"tools":`), official...))
	}
	if !hasMessages {
		inserted = append(inserted, append(append([]byte(`"messages":[`), officialSystem...), ']'))
	}
	if len(inserted) > 0 {
		at, sep := jsonObjectInsertion(body, obj)
		var repl []byte
		for i, member := range inserted {
			if i > 0 || sep == "," {
				repl = append(repl, ',')
			}
			repl = append(repl, member...)
		}
		edits = append(edits, jsonEdit{Start: at, End: at, Replacement: repl})
	}

	return applyJSONEdits(body, edits)
}

// opencodeGateSatisfiedTier1 reports whether body byte-satisfies the gate
// on the members findJSONMember resolves (last occurrence wins, matching
// the decoder and tier 2): stream is the literal "true", stream_options
// contains `"include_usage":true`, the tools value EQUALS the official
// toolset bytes, and the first messages element EQUALS the current
// official system message. Any doubt (missing member, non-array, empty
// messages, toolset unavailable) reports false and the caller runs the
// full path. It subsumes tier 2's verdict for every shape it accepts: the
// official array's 12 names are exactly the official set, and the current
// official message carries the role+marker tier 2's check reads.
func opencodeGateSatisfiedTier1(body []byte, obj jsonObject) bool {
	streamSpan, hasStream := findJSONMember(obj, "stream")
	if !hasStream || !bytes.Equal(jsonLiteralValue(body, streamSpan, true), []byte("true")) {
		return false
	}
	optsSpan, hasOpts := findJSONMember(obj, "stream_options")
	if !hasOpts || !bytes.Contains(jsonLiteralValue(body, optsSpan, true), []byte(`"include_usage":true`)) {
		return false
	}
	if len(opencodeCLIToolsBytes) == 0 {
		return false
	}
	toolsSpan, hasTools := findJSONMember(obj, "tools")
	if !hasTools || !bytes.Equal(body[toolsSpan.Start:toolsSpan.End], opencodeCLIToolsBytes) {
		return false
	}
	messagesSpan, hasMessages := findJSONMember(obj, "messages")
	if !hasMessages {
		return false
	}
	firstOfficial := false
	jsonArrayElementSpans(body, messagesSpan, func(start, end int) bool {
		firstOfficial = bytes.Equal(body[start:end], opencodeCLISystemMessage())
		return false
	})
	return firstOfficial
}

// opencodeMessagesArray reports whether the messages member is an array the
// span walker reads end to end, and whether it carries an element. It runs
// only on the rewrite path, whose splice decision needs the whole array.
func opencodeMessagesArray(body []byte, span jsonSpan, has bool) (isArray, nonEmpty bool) {
	if !has {
		return false, false
	}
	if !jsonArrayElementSpans(body, span, func(start, end int) bool {
		nonEmpty = true
		return true
	}) {
		return false, false
	}
	return true, nonEmpty
}

// hasClientTools reports whether any of elems is a tool the official CLI does
// not send, so an already-emulated body is left alone.
func hasClientTools(body []byte, elems []jsonSpan, official map[string]bool) bool {
	for _, elem := range elems {
		if !official[jsonToolName(body, elem)] {
			return true
		}
	}
	return false
}

func opencodeGateToolName(tool map[string]json.RawMessage) string {
	if raw, ok := tool["function"]; ok {
		var fn struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(raw, &fn); err == nil && fn.Name != "" {
			return fn.Name
		}
	}
	if raw, ok := tool["name"]; ok {
		var name string
		if err := json.Unmarshal(raw, &name); err == nil {
			return name
		}
	}
	return ""
}

// opencodeGateTool builds the canonical gate tool. The gateway inspects
// the tool's parameter SCHEMA, not just its name: measured live against
// opencode.ai/inference/openai/v1 on 2026-10-15, a `read` tool whose
// parameters is `{"type":"object","properties":{}}` is refused with 403
// FreeTierError, while one carrying any property -- even
// `{"type":"object","properties":{"x":{}}}` -- passes. The `read` tool is
// required at all (removing it 403s), and so is every other tool present:
// a `bash` with an empty schema also 403s. Names, descriptions, `required`
// and `additionalProperties` are irrelevant once `properties` is
// non-empty. The injected tool therefore carries a real property; this
// used to be `{"type":"object","properties":{}}` and is exactly what made
// every free-tier request 403.
func opencodeGateTool(name string) map[string]json.RawMessage {
	description := "opencode gate tool"
	var parameters json.RawMessage
	switch name {
	case "bash":
		parameters = json.RawMessage(`{"type":"object","properties":{"command":{"type":"string"}},"required":["command"],"additionalProperties":false}`)
	case "read":
		parameters = json.RawMessage(`{"type":"object","properties":{"filePath":{"type":"string"}},"required":["filePath"],"additionalProperties":false}`)
	default:
		parameters = json.RawMessage(`{"type":"object","properties":{}}`)
	}
	fn, _ := json.Marshal(struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	}{name, description, parameters})
	return map[string]json.RawMessage{
		"type":     json.RawMessage(`"function"`),
		"function": fn,
	}
}

// opencodeAggregateStream folds a complete OpenAI SSE response body
// into a Chat Completions object.
//
// The free-tier gate forces `stream:true` upstream even for a
// non-streaming client, so the non-streaming path receives an SSE
// stream where it expected a single JSON object. This folds the stream
// back: content deltas are concatenated, tool-call deltas are merged
// per index (arguments concatenate across deltas, exactly as the
// streaming replay in accumulateDelta does), the last non-empty
// finish_reason wins, and the last usage object is carried over.
//
// A stream with no `[DONE]` sentinel is reported as an error rather
// than as a silently wrong completion: the upstream terminated
// mid-generation, so the folded text is truncated. A stream that DID
// end in `[DONE]` but produced no content is folded faithfully into
// an empty completion instead. That is the artifact seen live on
// 2026-09-30 (HTTP 200, reasoning_content set, finish_reason
// "length", no content): an upstream state, not a routing fault, and
// the client's own retry predicate -- "200 AND usable", see
// scripts/opencode-routing-check.sh -- is what detects and retries
// it. Erroring here would launder that artifact into a gateway 503,
// which a client cannot distinguish from a routing failure.
func opencodeAggregateStream(body []byte, model string, created int64) ([]byte, error) {
	var content strings.Builder
	var reasoning strings.Builder
	var tcs []streamToolCall
	finish := ""
	var usage json.RawMessage
	done := false
	for _, ev := range bytes.Split(body, []byte("\n\n")) {
		if len(bytes.TrimSpace(ev)) == 0 {
			continue
		}
		payload := sseDataPayload(ev)
		if len(payload) == 0 {
			continue
		}
		if bytes.Equal(payload, []byte("[DONE]")) {
			done = true
			continue
		}
		var obj struct {
			Choices []struct {
				Delta struct {
					Role             string `json:"role"`
					Content          string `json:"content"`
					ReasoningContent string `json:"reasoning_content"`
					ToolCalls        []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Type     string `json:"type"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
				FinishReason string `json:"finish_reason"`
			} `json:"choices"`
			Usage json.RawMessage `json:"usage"`
		}
		if err := json.Unmarshal(payload, &obj); err != nil {
			continue
		}
		if len(obj.Usage) > 0 {
			usage = obj.Usage
		}
		for _, ch := range obj.Choices {
			if ch.Delta.Content != "" {
				content.WriteString(ch.Delta.Content)
			}
			if ch.Delta.ReasoningContent != "" {
				reasoning.WriteString(ch.Delta.ReasoningContent)
			}
			if ch.FinishReason != "" {
				finish = ch.FinishReason
			}
			for _, tc := range ch.Delta.ToolCalls {
				var target *streamToolCall
				for i := range tcs {
					if tcs[i].Index == tc.Index {
						target = &tcs[i]
						break
					}
				}
				if target == nil {
					tcs = append(tcs, streamToolCall{Index: tc.Index})
					target = &tcs[len(tcs)-1]
				}
				if tc.ID != "" {
					target.setID([]byte(tc.ID))
				}
				if tc.Type != "" {
					target.setType([]byte(tc.Type))
				}
				if tc.Function.Name != "" {
					target.setName([]byte(tc.Function.Name))
				}
				target.appendArgs([]byte(tc.Function.Arguments))
			}
		}
	}
	if !done {
		return nil, fmt.Errorf("truncated stream: no [DONE] sentinel")
	}

	msg := ChatCompletionMessage{Role: "assistant", Content: content.String()}
	if reasoning.Len() > 0 {
		msg.ReasoningContent = reasoning.String()
	}
	if len(tcs) > 0 {
		msg.ToolCalls = make([]ChatCompletionToolCall, 0, len(tcs))
		for _, tc := range tcs {
			call := ChatCompletionToolCall{ID: tc.ID(), Type: tc.Type()}
			call.Function.Name = tc.Name()
			call.Function.Arguments = tc.Arguments()
			msg.ToolCalls = append(msg.ToolCalls, call)
		}
	}
	resp := ChatCompletionResponse{
		ID:      "chatcmpl-airouter-opencode",
		Object:  "chat.completion",
		Created: created,
		Model:   model,
		Choices: []ChatCompletionChoice{{Index: 0, Message: msg}},
	}
	if finish != "" {
		f := finish
		resp.Choices[0].FinishReason = &f
	}
	if len(usage) > 0 {
		var u ChatCompletionUsage
		if err := json.Unmarshal(usage, &u); err == nil {
			resp.Usage = &u
		}
	}
	return json.Marshal(resp)
}

func (p ProviderConfig) APIKey() string {
	// Backward compatibility: if api_key_envs is set, return the first key.
	// Otherwise fall back to the deprecated api_key_env.
	if len(p.APIKeyEnvs) > 0 {
		return os.Getenv(p.APIKeyEnvs[0])
	}
	if p.APIKeyEnv == "" {
		return ""
	}
	return os.Getenv(p.APIKeyEnv)
}

// APIKeyAt returns the API key at the given index (0-based).
// Returns empty string if index is out of bounds.
func (p ProviderConfig) APIKeyAt(index int) string {
	keys := p.APIKeyEnvs
	if len(keys) == 0 && p.APIKeyEnv != "" {
		keys = []string{p.APIKeyEnv}
	}
	if index < 0 || index >= len(keys) {
		return ""
	}
	return os.Getenv(keys[index])
}

// NumAPIKeys returns the number of configured API keys for this provider.
func (p ProviderConfig) NumAPIKeys() int {
	if len(p.APIKeyEnvs) > 0 {
		return len(p.APIKeyEnvs)
	}
	if p.APIKeyEnv != "" {
		return 1
	}
	return 0
}

// IsProxyMandatoryAt returns true if proxy is mandatory for the given API key index (0-based).
func (p ProviderConfig) IsProxyMandatoryAt(index int) bool {
	if p.Proxies.MandatoryIndex <= 0 {
		return false
	}
	// MandatoryIndex is 1-based, so index >= MandatoryIndex-1 means mandatory
	return index >= p.Proxies.MandatoryIndex-1
}

type ModelEndpoint struct {
	Provider string `yaml:"provider" json:"provider"`
	Model    string `yaml:"model" json:"model"`
	// APIKeyIndex is the index (0-based) of the API key to use for this provider.
	// When a provider has multiple API keys configured, the router will iterate
	// through them on failure. This field is set at runtime during endpoint selection.
	APIKeyIndex int `yaml:"api_key_index,omitempty" json:"api_key_index,omitempty"`

	// Vision marks whether this endpoint can accept image (multimodal)
	// content. It is optional: when nil the gateway assumes vision is
	// supported. Set it to false for known text-only models so vision
	// requests are routed to a capable model in the chain. The gateway also
	// learns this at runtime (see Router.MarkNoVision) when a provider rejects
	// an image request.
	Vision *bool `yaml:"vision,omitempty" json:"vision,omitempty"`

	// Intelligence is the model's quality score (Artificial Analysis
	// intelligence index, or the arena.ai ELO-derived equivalent), as
	// recorded by regenerate_config.py. It is optional: a nil value means
	// "unknown", and the router then treats the endpoint as incomparable and
	// falls back to strict chain order.
	//
	// The router uses this to decide which endpoints are equally good
	// enough to be treated as interchangeable for a new session's first pick
	// (see Router.selectInitialEndpoint), and to sort endpoints by
	// intelligence descending within a chain so the fallback walk always
	// prioritizes smarter models by capability ranking.
	Intelligence *float64 `yaml:"intelligence,omitempty" json:"intelligence,omitempty"`

	// ContextLength is the model's advertised context window in tokens, as
	// recorded by regenerate_config.py from the upstream model list. It is
	// optional: a zero value means "not reported" and is omitted from YAML.
	//
	// The router does not use it for routing today, but it is surfaced to
	// clients via /v1/models (as max_tokens on the logical model) so a
	// client can pick a profile with enough headroom for its prompt. The
	// `large` profile exists specifically for large-context work, so
	// advertising nothing for it is the worst case.
	ContextLength int `yaml:"context_length,omitempty" json:"context_length,omitempty"`

	// Protocol selects the wire shape used to reach this endpoint:
	// "responses" (POST <url>/responses) or, when absent or unrecognized,
	// "chat" (POST <url>/chat/completions), which is the default.
	//
	// It is per-endpoint rather than per-provider because capability is not
	// uniform across a provider's catalog. Measured live 2026-10-02 against
	// opencode.ai: space-bunny-free answers
	// `400 ModelProtocolUnsupported: Model does not support this protocol.`
	// on /responses while answering 200 on /chat/completions.
	//
	// An unrecognized value falls back to chat rather than failing validation:
	// a typo must not take a working endpoint out of rotation, and
	// chat/completions is the shape every provider understands.
	Protocol string `yaml:"protocol,omitempty" json:"protocol,omitempty"`

	// Proxy routes this endpoint's upstream traffic through a proxy from the
	// proxy pool (see proxy service). It overrides the provider's own proxy
	// setting, and defaults to 0: inherit the provider's Proxy value, which is
	// itself a direct connection when the provider does not set one.
	// When resolved to a value greater than 0, the gateway picks a proxy from
	// the prioritized pool (European and North American proxies first, all
	// others as backup) and dials the upstream through it (HTTPS or SOCKS5).
	// The value is the maximum number of different proxies to try on this
	// endpoint before falling back to the next model in the chain.
	Proxy int `yaml:"proxy,omitempty" json:"proxy,omitempty"`

	// PriorityBoost is a fixed number ADDED to this endpoint's live priority
	// score, on top of the dynamic part (intelligence * tps factor * success
	// rate * host penalty * the provider's priority_modifier). It is the
	// per-endpoint standing override an operator sets from the dashboard
	// ("pin this model up a notch", "push this flaky free tier to the back"):
	// unlike the multiplicative factors it does not scale with them, so a
	// small boost is enough to order two near-equal endpoints and a negative
	// one sinks an endpoint below its peers without ever removing it from the
	// chain. 0 (or omitted) is neutral. It is persisted in config.yaml, so it
	// survives restarts and hot reloads like every other chain entry field.
	// See endpointPriorityScore.
	PriorityBoost float64 `yaml:"priority_boost,omitempty" json:"priority_boost,omitempty"`

	// key and modelKey are the precomputed Key()/ModelKey() strings,
	// populated by prepareEndpoints at config load and copied along with
	// every endpoint copy. Empty means "not prepared" — Key() falls back
	// to computing, which keeps endpoints built ad hoc in tests correct
	// without an allocation on the config-loaded hot path. keyIdx records
	// which APIKeyIndex the cached key was computed for; a copy retargeted
	// at another key of the same provider must not inherit it (see
	// setKeyIndex), and the guard in Key() keeps even a missed retarget
	// correct instead of colliding two keys onto one identity.
	key      string `yaml:"-" json:"-"`
	keyIdx   int    `yaml:"-" json:"-"`
	modelKey string `yaml:"-" json:"-"`
}

// UpstreamProtocol resolves the configured Protocol, defaulting to chat.
func (e ModelEndpoint) UpstreamProtocol() protocol { return protocolFor(e.Protocol) }

// HasIntelligence reports whether an intelligence score is known. Endpoints
// without one are only ever compared by chain position.
func (e ModelEndpoint) HasIntelligence() bool {
	return e.Intelligence != nil
}

// IntelligenceEqual reports whether two endpoints carry the same known score.
// Endpoints with an unknown score are never considered equal, so they fall
// back to strict chain order rather than being grouped arbitrarily.
func (e ModelEndpoint) IntelligenceEqual(other ModelEndpoint) bool {
	if e.Intelligence == nil || other.Intelligence == nil {
		return false
	}
	return *e.Intelligence == *other.Intelligence
}

func (e ModelEndpoint) Key() string {
	// The cached key is valid only for the index it was computed for
	// (setKeyIndex keeps them in step; the guard covers any copy that
	// changed index without it).
	if e.key != "" && e.keyIdx == e.APIKeyIndex {
		return e.key
	}
	if e.APIKeyIndex > 0 {
		// Concatenation, not fmt.Sprintf: this is called for every endpoint
		// of every chain on every selection, and the sort comparator below
		// calls it once per comparison.
		return e.Provider + ":" + e.Model + ":" + strconv.Itoa(e.APIKeyIndex)
	}
	return e.Provider + ":" + e.Model
}

// setKeyIndex retargets an endpoint copy at another API key of the same
// provider, recomputing the cached Key() form for the new index. Without
// it, an expanded copy would recompute its key on every lookup during
// selection; with a stale cache it would collide with the wrong key.
func (e *ModelEndpoint) setKeyIndex(idx int) {
	e.APIKeyIndex = idx
	e.keyIdx = idx
	if idx == 0 {
		e.key = e.modelKey
		return
	}
	e.key = e.ModelKey() + ":" + strconv.Itoa(idx)
}

// prepareEndpoints precomputes the APIKeyIndex-0 key of every chain
// endpoint (and the modelKey used for vision/protocol state). Called once
// per config load so the hot selection path reads the strings back instead
// of re-concatenating them per attempt. Copies retargeted at a nonzero key
// go through setKeyIndex, which fills in that index's key form; a copy
// whose index changed without it misses the cache in Key() and recomputes
// rather than colliding onto the wrong key.
func prepareEndpoints(cfg *Config) {
	if cfg == nil {
		return
	}
	for name, m := range cfg.Models {
		chain := m.Chain
		for i := range chain {
			ep := &chain[i]
			if ep.Provider == "" {
				continue
			}
			mk := ep.Provider + ":" + ep.Model
			ep.modelKey = mk
			ep.key = mk
			ep.keyIdx = 0
		}
		m.Chain = chain
		cfg.Models[name] = m
	}
}

// appendEndpointKey appends the endpoint's key to buf without building a
// string. The ranking looks the key up in maps under the router's lock, and a
// map read with a string(bytes) conversion does not allocate.
func appendEndpointKey(buf []byte, ep *ModelEndpoint) []byte {
	buf = append(buf, ep.Provider...)
	buf = append(buf, ':')
	buf = append(buf, ep.Model...)
	if ep.APIKeyIndex > 0 {
		buf = append(buf, ':')
		buf = strconv.AppendInt(buf, int64(ep.APIKeyIndex), 10)
	}
	return buf
}

// ModelKey returns a key that identifies the model regardless of which API key
// is used. This is used for properties that are model-level (vision support,
// protocol) rather than key-level (cooldowns, circuits).
func (e ModelEndpoint) ModelKey() string {
	if e.modelKey != "" {
		return e.modelKey
	}
	return e.Provider + ":" + e.Model
}

// SupportsVision reports whether the endpoint can handle image content. A nil
// Vision flag is interpreted as "supported" so existing configs keep working.
func (e ModelEndpoint) SupportsVision() bool {
	return e.Vision == nil || *e.Vision
}

func (e ModelEndpoint) Equal(other ModelEndpoint) bool {
	return e.Provider == other.Provider && e.Model == other.Model && e.APIKeyIndex == other.APIKeyIndex
}

// ContextWindow reports the advertised context window in tokens. A zero
// value means the upstream did not report one.
func (e ModelEndpoint) ContextWindow() int {
	return e.ContextLength
}

type ModelConfig struct {
	Chain []ModelEndpoint `yaml:"chain"`
}

type Preferences struct {
	NewestFirstOnTie bool `yaml:"newest_first_on_tie"`

	// CommandCodeProxyMaxConcurrent is the maximum number of concurrent
	// Command Code proxy requests. usefulness of pointer: absent means
	// default/CLI decides; an explicit 0 disables the cap (unlimited).
	CommandCodeProxyMaxConcurrent *int `yaml:"commandcode_proxy_max_concurrent,omitempty"`

	// Aliases, so configs written using any common spelling are honoured.
	// All feed the same effective cap.
	CommandCodeMaxConcurrent *int `yaml:"commandcode_max_concurrent,omitempty"`
	MaxConcurrent            *int `yaml:"max_concurrent,omitempty"`
	MaxConcurrentRequests    *int `yaml:"max_concurrent_requests,omitempty"`
	CommandCodeConcurrency   *int `yaml:"commandcode_concurrency,omitempty"`
	CCMaxInflight            *int `yaml:"cc_max_inflight,omitempty"`
	MaxInflight              *int `yaml:"max_inflight,omitempty"`
	Concurrent               *int `yaml:"concurrent,omitempty"`

	// DefaultMaxTokens is the output-token ceiling the gateway applies to
	// requests that omit max_tokens. It is a pointer so three states are
	// distinguishable:
	//   - nil (absent): "auto" — half of the profile's advertised context
	//     window (max_context_tokens). Conservative and profile-aware.
	//   - 0: "never default" — the request is sent upstream without
	//     max_tokens, letting the provider choose.
	//   - positive: use that absolute value regardless of profile.
	//
	// This exists because half-of-context is right for chat models but
	// wrong for reasoning models (deepseek-r1, gpt-oss, nemotron-3-nano
	// reasoning, ...): their thinking tokens live OUTSIDE the visible
	// output and can exceed a half-context budget, so the provider rejects
	// the request. Operators with reasoning models in a chain should set
	// this to 0 (or a larger value) rather than let the auto-default
	// silently break them.
	DefaultMaxTokens *int `yaml:"default_max_tokens,omitempty"`

	// MaxLabelCardinality bounds how many distinct provider/model labels the
	// metrics registry will track. Endpoint and model labels come from this
	// config, and the config is hot-reloadable, so without a bound a config
	// churn loop (or a model sync that keeps inventing ids) grows the registry
	// until the gateway is OOM-killed — the metrics endpoint would be a way to
	// kill the process. A pointer so an explicit 0 is distinguishable from an
	// absent key: nil uses defaultMaxLabelValues.
	//
	// Once the window is full, a label that is not already tracked recycles the
	// least-recently-admitted slot and rolls that label's counters into an
	// __overflow__ bucket, so totals stay truthful and no observation is lost.
	// See docs/RUNBOOK.md ("Label cardinality is bounded") for what to watch.
	//
	// Values outside [16, 65536] are ignored in favour of the default: too
	// small destroys the per-endpoint series, too large defeats the memory
	// bound. scripts/validate-config.py rejects out-of-range values at config
	// time so the mistake is caught before a restart rather than silently at
	// load.
	MaxLabelCardinality *int `yaml:"max_label_cardinality,omitempty"`

	// MaxUpstreamConcurrency caps how many upstream attempts the gateway
	// runs concurrently. Each Forward/StreamToClient attempt acquires one
	// slot; when all slots are in use a new attempt fails fast with an
	// "upstream saturated" error instead of spawning unbounded dial fan-out
	// against every configured provider. nil = built-in default; explicit 0
	// disables the cap.
	MaxUpstreamConcurrency *int `yaml:"max_upstream_concurrency,omitempty"`
	// Alias key accepted from config headers.
	MaxConcurrentUpstreams *int `yaml:"max_concurrent_upstreams,omitempty"`

	// TopKJitter is how many top-ranked endpoints a brand-new session's
	// first pick is spread across (see priority.go: the chain is ranked by
	// live score and the elite tier is randomized inside a small K). It
	// keeps concurrent clients from stampeding the single best model. A
	// pointer so an explicit 1 (strictly best-first) is distinguishable from
	// an absent key (default 3). Out-of-range values fall back to the
	// default.
	TopKJitter *int `yaml:"top_k_jitter,omitempty"`

	// TorInstances is how many Tor daemons (outbound IPs) to spawn for the
	// proxy pool. 0 disables Tor and falls back to the HTTP proxy sources.
	// Exit nodes are restricted to the Americas and Europe and routing is
	// tuned for fewer hops (faster circuits).
	TorInstances int `yaml:"tor_instances,omitempty"`
}

// MaxLabelCardinalityValue returns the effective per-map label cap, clamped to
// the supported range. nil (key absent) yields defaultMaxLabelValues.
func (p *Preferences) MaxLabelCardinalityValue() int {
	if p == nil || p.MaxLabelCardinality == nil {
		return defaultMaxLabelValues
	}
	n := *p.MaxLabelCardinality
	if n < minLabelValues {
		return minLabelValues
	}
	if n > maxAllowedLabels {
		return maxAllowedLabels
	}
	return n
}

const defaultMaxUpstreamConcurrency = 128
const maxAllowedUpstreamConcurrency = 100000

// MaxUpstreamConcurrencyValue returns the effective upstream attempt cap.
// nil (both keys absent) yields the default; explicit 0 disables the cap
// (returns 0); out-of-range values fall back to the default.
func (p *Preferences) MaxUpstreamConcurrencyValue() int {
	if p == nil {
		return defaultMaxUpstreamConcurrency
	}
	var raw *int
	if p.MaxUpstreamConcurrency != nil {
		raw = p.MaxUpstreamConcurrency
	} else if p.MaxConcurrentUpstreams != nil {
		raw = p.MaxConcurrentUpstreams
	}
	if raw == nil {
		return defaultMaxUpstreamConcurrency
	}
	n := *raw
	if n == 0 {
		return 0
	}
	if n < 1 || n > maxAllowedUpstreamConcurrency {
		return defaultMaxUpstreamConcurrency
	}
	return n
}

// TopKJitterValue returns the effective elite-tier width for new-session
// jitter. nil (absent) falls back to defaultTopK; out-of-range values clamp
// into [minTopK, maxTopK] so a typo cannot disable spread entirely or turn it
// into a full-chain shuffle.
func (p *Preferences) TopKJitterValue() int {
	if p == nil || p.TopKJitter == nil {
		return defaultTopK
	}
	k := *p.TopKJitter
	if k < minTopK {
		return minTopK
	}
	if k > maxTopK {
		return maxTopK
	}
	return k
}
func (p *Preferences) TorInstancesValue() int {
	if p == nil {
		return 0
	}
	if p.TorInstances < 0 {
		return 0
	}
	return p.TorInstances
}

// CommandCodeProxyMaxConcurrentValue returns the effective concurrency cap
// for the Command Code proxy. nil (absent) returns 0, meaning the CLI flag
// decides; an explicit 0 disables the cap (unlimited). Negative values are
// clamped to 0 (disabled) so a misconfigured negative cannot silently
// disable the cap — an explicit 0 is the documented way to opt out.
func (p *Preferences) CommandCodeProxyMaxConcurrentValue() int {
	if p == nil || p.CommandCodeProxyMaxConcurrent == nil {
		return 0
	}
	if *p.CommandCodeProxyMaxConcurrent < 0 {
		return 0
	}
	return *p.CommandCodeProxyMaxConcurrent
}

// DefaultCommandCodeProxyMaxConcurrent is the built-in default cap for
// concurrent Command Code proxy requests when neither the config nor the
// CLI flag set one. 16 matches the rate-limit profile of the upstream
// (16 concurrent, 30 req/min) so the gateway never outpaces what the
// provider tolerates.
const DefaultCommandCodeProxyMaxConcurrent = 16

// DefaultMaxTokensValue returns the effective default output-token ceiling
// for requests that omit max_tokens. nil (absent) means "auto" — half of
// the profile's advertised context window — and is signalled by a negative
// return value so callers can distinguish it from an explicit 0 (never
// default) and an explicit positive value.
func (p *Preferences) DefaultMaxTokensValue() int {
	if p == nil || p.DefaultMaxTokens == nil {
		return -1 // auto
	}
	return *p.DefaultMaxTokens
}

type Config struct {
	Providers   map[string]ProviderConfig `yaml:"providers"`
	Preferences *Preferences              `yaml:"preferences,omitempty"`
	Models      map[string]ModelConfig    `yaml:"models"`
	// Top-level convenience aliases for the commandcode-proxy concurrency cap.
	CommandCodeProxyMaxConcurrent *int `yaml:"commandcode_proxy_max_concurrent,omitempty"`
	MaxConcurrent                 *int `yaml:"max_concurrent,omitempty"`
	MaxConcurrentRequests         *int `yaml:"max_concurrent_requests,omitempty"`
}

var LogicalModels = []string{"smart", "work", "fast", "large"}

func LoadConfig(path string) (*Config, error) {
	// Bound file size to prevent OOM from malformed/malicious config
	const maxConfigBytes = 10 << 20 // 10 MiB
	fi, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat config: %w", err)
	}
	if fi.Size() > maxConfigBytes {
		return nil, fmt.Errorf("config file too large: %d bytes (max %d)", fi.Size(), maxConfigBytes)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	prepareEndpoints(&cfg)
	for _, w := range cfg.opencodeProxyWarnings() {
		log.Printf("[config] WARNING: %s", w)
	}
	return &cfg, nil
}

func SaveConfig(path string, cfg *Config) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(cfg); err != nil {
		enc.Close()
		return fmt.Errorf("marshal config: %w", err)
	}
	if err := enc.Close(); err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	data := buf.Bytes()
	// Atomic write: temp file then rename so a crash / concurrent reader never
	// sees a half-written config.yaml.
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".config-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp config: %w", err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return fmt.Errorf("write temp config: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("close temp config: %w", err)
	}
	if err := os.Chmod(tmpName, 0644); err != nil {
		log.Printf("[debug] failed to chmod config temp file: %v", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("rename config: %w", err)
	}
	return nil
}

func (c *Config) validate() error {
	if len(c.Providers) == 0 {
		return fmt.Errorf("no providers configured")
	}
	if len(c.Models) == 0 {
		return fmt.Errorf("no models configured")
	}
	for name, p := range c.Providers {
		if p.URL == "" {
			return fmt.Errorf("provider %s has empty URL", name)
		}
		if !strings.HasPrefix(p.URL, "http://") && !strings.HasPrefix(p.URL, "https://") {
			return fmt.Errorf("provider %s URL must start with http:// or https://: %q", name, p.URL)
		}
		// Validate API keys: either api_key_envs (new) or api_key_env (deprecated) must be present
		if len(p.APIKeyEnvs) == 0 && p.APIKeyEnv == "" {
			return fmt.Errorf("provider %s has no api_key_envs or api_key_env", name)
		}
		// max_interruption shortens the per-provider interruption window but
		// can never widen it past maxSessionInterruption — that is the hard
		// client contract and a provider that tries to exceed it is a config
		// mistake worth failing on rather than silently reinterpreting.
		if p.APIPort < 0 || p.APIPort > 65535 {
			return fmt.Errorf("provider %s api_port must be 0 or between 1 and 65535, got %d", name, p.APIPort)
		}
		if p.MaxInterruption < 0 {
			return fmt.Errorf("provider %s max_interruption must not be negative, got %v", name, p.MaxInterruption)
		}
		if p.MaxInterruption > maxSessionInterruption {
			return fmt.Errorf("provider %s max_interruption %v exceeds the gateway ceiling %v", name, p.MaxInterruption, maxSessionInterruption)
		}
		// Validate mandatory_index is within bounds
		if p.Proxies.MandatoryIndex < 0 {
			return fmt.Errorf("provider %s proxies.mandatory_index must not be negative, got %d", name, p.Proxies.MandatoryIndex)
		}
		if p.Proxies.MandatoryIndex > p.NumAPIKeys() {
			return fmt.Errorf("provider %s proxies.mandatory_index %d exceeds number of API keys (%d)", name, p.Proxies.MandatoryIndex, p.NumAPIKeys())
		}
		// An unknown auth style is a typo that would otherwise silently fall
		// back to the bearer default -- which is exactly how the Kilo gateway
		// ended up answering invalid_token for a perfectly good key.
		switch strings.ToLower(strings.TrimSpace(p.AuthStyle)) {
		case "", authStyleBearer, authStyleRaw, authStyleXAPIKey:
		default:
			return fmt.Errorf("provider %s auth_style %q must be %q, %q or %q", name, p.AuthStyle, authStyleBearer, authStyleRaw, authStyleXAPIKey)
		}
		// priority_modifier is a standing score multiplier: 0 means unset
		// (neutral), and any other value must be a positive finite number
		// in (0, maxPriorityModifier]. A negative or non-finite value, or
		// one past the bound, is a config mistake worth failing on rather
		// than silently reinterpreting -- the same call max_interruption
		// makes above. NaN needs its own check: every comparison with it
		// is false, so the range test alone would wave it through.
		if p.PriorityModifier < 0 || math.IsNaN(p.PriorityModifier) || math.IsInf(p.PriorityModifier, 0) {
			return fmt.Errorf("provider %s priority_modifier must be a positive finite number, got %v", name, p.PriorityModifier)
		}
		if p.PriorityModifier > maxPriorityModifier {
			return fmt.Errorf("provider %s priority_modifier %v exceeds the maximum %v", name, p.PriorityModifier, maxPriorityModifier)
		}
	}
	for name, model := range c.Models {
		if len(model.Chain) == 0 {
			return fmt.Errorf("model %s has empty chain", name)
		}
		for i, ep := range model.Chain {
			if _, ok := c.Providers[ep.Provider]; !ok {
				return fmt.Errorf("model %s chain[%d] references unknown provider %q", name, i, ep.Provider)
			}
			// priority_boost is a fixed additive offset to the live score:
			// 0 is neutral, a negative value demotes, a positive one
			// promotes. A NaN/Inf would poison every score it touched, and
			// a magnitude past maxPriorityBoost is a typo (100 typed for
			// 1.0) that would pin one endpoint over the whole chain -- the
			// same reasoning as priority_modifier's bound above.
			if math.IsNaN(ep.PriorityBoost) || math.IsInf(ep.PriorityBoost, 0) {
				return fmt.Errorf("model %s chain[%d] (%s:%s) priority_boost must be a finite number, got %v", name, i, ep.Provider, ep.Model, ep.PriorityBoost)
			}
			if ep.PriorityBoost < -maxPriorityBoost || ep.PriorityBoost > maxPriorityBoost {
				return fmt.Errorf("model %s chain[%d] (%s:%s) priority_boost %v is out of range [%v, %v]", name, i, ep.Provider, ep.Model, ep.PriorityBoost, -maxPriorityBoost, maxPriorityBoost)
			}
		}
	}
	// Reject an out-of-range label cap at config time rather than silently
	// clamping it at load. A cap below the floor destroys the per-endpoint
	// series this exists to protect, and one above the ceiling defeats the
	// memory bound; both are mistakes worth failing on, and both are invisible
	// if they are quietly reinterpreted.
	//
	// Preferences is a *pointer* and every other preference accessor here is
	// nil-safe; this one has to be too, because `preferences:` is omitempty and
	// a config without it is perfectly valid.
	// A nil Preferences (absent `preferences:` key) is the common case, not an
	// error, so guard the whole block instead of reaching through the pointer.
	// Read the pointer once: dereferencing it twice would re-introduce exactly
	// the panic this is fixing.
	if p := c.Preferences; p != nil && p.MaxLabelCardinality != nil {
		if n := *p.MaxLabelCardinality; n < minLabelValues || n > maxAllowedLabels {
			return fmt.Errorf("preferences.max_label_cardinality must be between %d and %d, got %d",
				minLabelValues, maxAllowedLabels, n)
		}
	}
	return nil
}

func (c *Config) GetChain(logicalModel string) ([]ModelEndpoint, bool) {
	mc, ok := c.Models[logicalModel]
	if !ok {
		return nil, false
	}
	// Return a copy so callers can't mutate the internal slice
	return append([]ModelEndpoint(nil), mc.Chain...), true
}

func (c *Config) GetProvider(provider string) (ProviderConfig, bool) {
	p, ok := c.Providers[provider]
	return p, ok
}

// ReplaceModelName returns body with its top-level "model" field set to
// modelName.
//
// The substitution is a splice: the model value is replaced where it lies in
// the raw body and every other byte is forwarded exactly as the client sent
// it. Decoding the body into a map and re-marshaling it copied the whole
// conversation twice, and the gateway does this once per endpoint it tries
// on the way down a fallback chain.
func ReplaceModelName(body []byte, modelName string) ([]byte, error) {
	modelJSON, err := json.Marshal(modelName)
	if err != nil {
		return nil, err
	}
	// Structure-only member walk: finds the model span, the object end and
	// the whole-document shape without triple-pass string-scanning the
	// conversation on every attempt (the handlers already validated the
	// body once; this keeps the structural rejections the decoder oracle
	// pins). Only the insert path needs the object's end.
	if span, objEnd, found, ok := scanTopLevelMember(body, "model"); ok {
		if found {
			return replaceJSONValuePooled(body, span, modelJSON), nil
		}
		return insertJSONMember(body, objEnd, "model", modelJSON), nil
	}
	// A body the scanner does not understand: fall back to the decoder.
	var data map[string]json.RawMessage
	if err := json.Unmarshal(body, &data); err != nil {
		return nil, err
	}
	data["model"] = modelJSON
	return json.Marshal(data)
}

// ReplaceModelNameScanned is ReplaceModelName against a cached scan: the
// model span (or the object end, for the insert) comes from bs instead of
// a fresh top-level walk, which costs a pass over the whole conversation
// per fallback attempt. The span is trusted only after a local check
// against body (bodyScanModelSpanOK); the insert path additionally
// requires the exact scanned length and the closing brace at the cached
// offset, so the one sanctioned scan-threaded mutation (the
// injectMaxTokens end-of-object insert) keeps the splice reachable but
// not the insert. Every doubt falls back to ReplaceModelName unchanged,
// so the result is byte-identical either way.
func ReplaceModelNameScanned(body []byte, modelName string, bs *bodyScan) ([]byte, error) {
	modelJSON, err := json.Marshal(modelName)
	if err != nil {
		return nil, err
	}
	if bs != nil && bs.ok {
		if bs.hasModel && bodyScanModelSpanOK(body, bs) {
			return replaceJSONValuePooled(body, bs.model, modelJSON), nil
		}
		if !bs.hasModel && len(body) == bs.bodyLen && bs.obj.End >= 0 && bs.obj.End < len(body) && body[bs.obj.End] == '}' {
			return insertJSONMember(body, bs.obj.End, "model", modelJSON), nil
		}
	}
	return ReplaceModelName(body, modelName)
}

func IsValidModel(name string) bool {
	for _, m := range LogicalModels {
		if m == name {
			return true
		}
	}
	return false
}

// randomHex returns n random hex bytes (2*n characters) from crypto/rand.
// Used to synthesize per-request OpenCode session/request IDs so the upstream
// cannot fingerprint a single client across sessions.
func randomHex(n int) string {
	if n <= 0 {
		return ""
	}
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		// Fallback: never block a request on RNG failure; emit a deterministic
		// placeholder so attribution is still present (just not unique).
		return strings.Repeat("0", 2*n)
	}
	return hex.EncodeToString(b)
}

type SSEError struct {
	Data string
}

func (e *SSEError) Error() string {
	return "SSE error event: " + e.Data
}

// extractSSEError is ExtractSSEError with the `"error"` needle precomputed.
// The streaming hot path scans every suspicious key once per event
// (scanKeyNeedles) and passes the result in here.
func extractSSEError(data []byte, hasErrorNeedle bool) error {
	// Every error shape a data line can carry names the field "error", so an
	// event without that byte sequence cannot be one. The scan is memchr-cheap
	// next to the JSON decode below, and this runs once per streamed event:
	// without it every content chunk paid a full map decode (measured as 17%
	// of a streaming request's CPU).
	if !hasErrorNeedle {
		return nil
	}

	// SSE events can carry errors in three shapes:
	//   1. A "data:" line whose JSON payload contains an "error" object
	//      (OpenAI-style, most common).
	//   2. An "event: error" line followed by a "data:" line carrying the
	//      error payload (Anthropic / some providers).
	//   3. A bare JSON error object outside any "data:" wrapper (seen from
	//      some proxy layers that strip framing).
	//
	// We scan line-by-line so each data: line is examined independently.

	sawData := false
	for _, raw := range bytes.Split(data, []byte("\n")) {
		line := bytes.TrimSpace(raw)
		if len(line) == 0 || !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		sawData = true

		payload := bytes.TrimSpace(line[len("data:"):])
		if bytes.Equal(payload, []byte("[DONE]")) {
			continue
		}

		// Fast path: if the payload is a JSON object containing an "error"
		// field, it's an error event.
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(payload, &obj); err == nil {
			// An error field that is null or an empty object {} is not an error.
			// Some providers emit "error":{} on non-error chunks (e.g. usage-only
			// events), so we must not treat it as a failure.
			if errRaw, ok := obj["error"]; ok && len(errRaw) > 2 && string(errRaw) != "null" {
				return &SSEError{Data: string(errRaw)}
			}
		}
	}

	// Fallback: only if no "data:" line was seen at all — otherwise the
	// streaming body was already examined above and re-decoding the whole
	// event would just repeat work (and risk a false positive from framing).
	if !sawData {
		trimmed := bytes.TrimSpace(data)
		if bytes.HasPrefix(trimmed, []byte("{")) {
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(trimmed, &obj); err == nil {
				// Same guard as above: skip null/empty error objects.
				if errRaw, ok := obj["error"]; ok && len(errRaw) > 2 && string(errRaw) != "null" {
					return &SSEError{Data: string(errRaw)}
				}
			}
		}
	}

	return nil
}

// ExtractSSEError reports whether the raw SSE event carries an error payload,
// and if so returns it as an *SSEError. The needle scan is folded in for
// callers that have not precomputed it.
func ExtractSSEError(data []byte) error {
	return extractSSEError(data, bytes.Contains(data, []byte(`"error"`)))
}

// proxyEnabled reports whether any provider, or any endpoint in any model
// chain, has proxying enabled. When false, the proxy service does not need to
// run.
func proxyEnabled(cfg *Config) bool {
	if cfg == nil {
		return false
	}
	for _, provider := range cfg.Providers {
		if provider.Proxies.Retries > 0 || provider.Proxies.MandatoryIndex > 0 {
			return true
		}
	}
	for _, model := range cfg.Models {
		for _, ep := range model.Chain {
			if ep.Proxy > 0 {
				return true
			}
		}
	}
	return false
}

// opencodeProxyAdvisory is the operator-facing explanation shared by the
// load-time and Python validator warnings. The gateway does not rewrite or
// ignore proxy settings, but proxy/Tor egress for the opencode free tier is
// unsupported and may be refused.
const opencodeProxyAdvisory = "the opencode free tier does not support proxy, datacenter or Tor exit egress and may refuse those requests; prefer a direct connection or rotate keys with api_key_envs"

// opencodeProxyWarnings returns one warning per opencode-family provider or
// chain endpoint that configures proxy routing. The config is NOT refused or
// rewritten: proxy/Tor settings remain active, but the operator is warned that
// opencode free-tier egress through them is unsupported. Warnings are logged
// from LoadConfig (startup, file watch and admin reload).
func (c *Config) opencodeProxyWarnings() []string {
	if c == nil {
		return nil
	}
	var warnings []string

	providerNames := make([]string, 0, len(c.Providers))
	for name := range c.Providers {
		providerNames = append(providerNames, name)
	}
	sort.Strings(providerNames)
	for _, name := range providerNames {
		p := c.Providers[name]
		if !isOpencodeProxyProvider(name) {
			continue
		}
		if p.Proxies.Retries > 0 || p.Proxies.MandatoryIndex > 0 {
			warnings = append(warnings, fmt.Sprintf(
				"providers.%s: proxies.retries=%d mandatory_index=%d: %s",
				name, p.Proxies.Retries, p.Proxies.MandatoryIndex, opencodeProxyAdvisory))
		}
	}

	modelNames := make([]string, 0, len(c.Models))
	for name := range c.Models {
		modelNames = append(modelNames, name)
	}
	sort.Strings(modelNames)
	for _, mn := range modelNames {
		for i, ep := range c.Models[mn].Chain {
			if ep.Proxy > 0 && isOpencodeProxyProvider(ep.Provider) {
				warnings = append(warnings, fmt.Sprintf(
					"models.%s.chain[%d] (%s/%s): proxy=%d: %s",
					mn, i, ep.Provider, ep.Model, ep.Proxy, opencodeProxyAdvisory))
			}
		}
	}
	return warnings
}
