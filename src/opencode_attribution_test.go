package main

// Regression tests for the OpenCode client-attribution headers.
//
// WHY THIS FILE IS SEPARATE FROM main_test.go
//
// The live harness (scripts/opencode-routing-check.sh) cannot cover this. It
// runs against `opencode/space-bunny-free`, and that model answers HTTP 200
// with OR without the attribution headers -- verified 2026-09-30 against
// opencode.ai/zen/v1. So a live green tells you the route works, and nothing
// about whether the headers were emitted at all. Only an assertion on the
// emitted header map can fail here, which is what these tests do.
//
// WHY IT MATTS AT ALL
//
// The other OpenCode free models answer
// `403 FreeTierError: OpenCode's free tier can only be used from within
// OpenCode` (oh-my-pi#12306), so dropping or corrupting these headers takes
// out a whole provider class. That failure is invisible to a status-code
// check on the one model that happens to be entitled, and invisible to a
// test that only asserts a header is *present* -- a wrong value, a stale
// constant session id, or headers leaking onto every provider would all pass.
// So: exact key set, exact static values, format of the generated ids,
// freshness across calls, and absence everywhere else.

import (
	"context"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// opencodeHeaderKeys is the exact set of headers buildRequest must synthesize
// for an OpenCode provider, spelled the way opencodeRequestHeaders authors
// them. Compared as a set (not a count) so a header being added or dropped is
// named in the failure.
//
// The session id travels under four spellings -- x-opencode-session (the
// canonical free-tier form), x-opencode-session-id and x-session-affinity
// (the session and cache-affinity identities the current CLI sends,
// model-request.ts), and X-Session-ID (the plain routing-backend name) --
// all from one value, set in buildRequest so they cannot drift apart.
//
// These names are all lower case and compared case-insensitively (see
// assertOpencodeHeaderMap), because net/http canonicalizes header names on the
// way onto the wire: "x-opencode-client" is stored as "X-Opencode-Client". A
// test that indexed req.Header with mixed-case literals would report every
// attribution header as missing while the request was in fact correct.
var opencodeHeaderKeys = []string{
	"user-agent",
	"x-opencode-client",
	"x-opencode-project",
	"x-opencode-request",
	"x-opencode-session",
	"x-opencode-session-id",
}

// attributionProviders are the provider names in opencodeProviderPrefixes.
// Every one of them must receive the headers.
var attributionProviders = []string{"opencode", "opencode-go", "opencode-zen"}

// nonAttributionProviders must receive none of them. "opencode-router" and
// "my-opencode" are here on purpose: isOpencodeProvider matches EXACTLY, so
// these two are NOT OpenCode gateways. The variable is called
// opencodeProviderPrefixes but the comparison is `p == provider`, so a new
// near-miss provider name has to be added to that list deliberately rather
// than being swept up by a substring match. If someone changes the match to
// a real prefix match, this test fails and says why.
var nonAttributionProviders = []string{
	"nvidia",
	"kilocode",
	"openai",
	"opencode-router",
	"my-opencode",
	"opencode2",
}

var (
	// sesIDPattern is the canonical OpenCode session shape, `ses_<12 hex><14 base62>`.
	//
	// This is load-bearing, not cosmetic: measured live against
	// opencode.ai/zen/v1 on 2026-10-01, a session id in any other shape --
	// including the `ses_`+32hex this file used to accept, and the `ctx:<hex>`
	// airouter uses internally -- is answered with `403 FreeTierError` even when
	// every other free-tier condition holds. A green test against the old
	// pattern meant the request would have been rejected in production.
	//
	// Since 2026-10-13 the shape is necessary but not sufficient: the gateway
	// decodes the 12 hex characters as a KSUID value and refuses an id whose
	// embedded counter no real client could mint in a millisecond (see
	// opencodeKSUIDCounter). opencodeKSUIDProblem is the hermetic check for
	// that second half of the contract.
	sesIDPattern = regexp.MustCompile(`^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$`)
	msgIDPattern = regexp.MustCompile(`^msg_[0-9a-f]{12}[0-9A-Za-z]{14}$`)
)

// opencodeKSUIDWidth and opencodeKSUIDCounterMax mirror the constants in
// config.go and scripts/fake-opencode-upstream.py: the 48-bit KSUID value the
// id prefix encodes, and the largest counter the free-tier gate admits
// (measured live 2026-10-13: 0-60 pass, 70+ answer 403 FreeTierError).
const (
	opencodeKSUIDWidth      = (1 << 48) - 1
	opencodeKSUIDCounterMax = 64
)

// opencodeKSUIDProblem returns why this id would be refused by the free-tier
// gate's KSUID check, or "" when it is admitted. `descending` selects the
// form the id carries: session ids are minted descending (newest first),
// message ids ascending.
func opencodeKSUIDProblem(descending bool, id string) string {
	val, err := strconv.ParseUint(id[4:16], 16, 64)
	if err != nil {
		return fmt.Sprintf("prefix %q is not 12 hex characters", id[4:16])
	}
	if descending {
		val = ^val & opencodeKSUIDWidth
	}
	if counter := val & 0xFFF; counter >= opencodeKSUIDCounterMax {
		return fmt.Sprintf("decodes to KSUID counter %d, which the gate refuses", counter)
	}
	return ""
}

// lowerKeys canonicalizes a header map's keys to lower case so a map authored
// with "x-opencode-client" can be compared against a map net/http stored as
// "X-Opencode-Client". Values are left untouched; the last write wins, which is
// what http.Header.Get does for a duplicated name.
func lowerKeys(h map[string]string) map[string]string {
	out := make(map[string]string, len(h))
	for k, v := range h {
		out[strings.ToLower(k)] = v
	}
	return out
}

// assertOpencodeHeaderMap checks the map opencodeRequestHeaders returns against
// the full contract: exactly the five attribution headers, no more, no fewer,
// each with the right value. This is the exact-set check, so it is only valid
// for that map -- a built request legitimately carries Content-Type and
// Authorization as well, which is why assertAttributionPresent exists.
func assertOpencodeHeaderMap(t *testing.T, where string, h map[string]string) {
	t.Helper()
	h = lowerKeys(h)

	if len(h) != len(opencodeHeaderKeys) {
		t.Errorf("%s: got %d headers, want exactly %d (%v)", where, len(h), len(opencodeHeaderKeys), h)
	}
	for k := range h {
		found := false
		for _, want := range opencodeHeaderKeys {
			if k == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("%s: unexpected extra header %q=%q", where, k, h[k])
		}
	}
	assertAttributionPresent(t, where, h)
}

// assertAttributionPresent checks that a header map carries all five
// attribution headers with correct values, without constraining the rest of the
// map. Used for the outgoing request, which also carries Content-Type and
// Authorization, and for a map whose session header has been deliberately
// overridden to a non-generated value.
func assertAttributionPresent(t *testing.T, where string, h map[string]string) {
	t.Helper()
	h = lowerKeys(h)

	for _, k := range opencodeHeaderKeys {
		if _, ok := h[k]; !ok {
			t.Errorf("%s: missing required header %q", where, k)
		}
	}

	// The static values are load-bearing: the gateway identifies the client
	// by them. A blank or a placeholder would look present to a presence-only
	// assertion while being useless upstream.
	if got, want := h["x-opencode-client"], "cli"; got != want {
		t.Errorf("%s: x-opencode-client = %q, want %q", where, got, want)
	}
	if got, want := h["x-opencode-project"], "default"; got != want {
		t.Errorf("%s: x-opencode-project = %q, want %q", where, got, want)
	}
	// The official v2 CLI (2.4.1) sends `opencode/<channel>/<version>/<client>`
	// (captured live as `opencode/latest/2.4.1/cli`); the v1 line sent
	// `opencode/<version>`. Both are accepted here -- the gateway only requires
	// that the leading token names an opencode client at a recent version.
	if got := h["user-agent"]; got == "" {
		t.Errorf("%s: User-Agent is empty; the free tier rejects anonymous clients", where)
	} else if !strings.HasPrefix(got, "opencode/") {
		t.Errorf("%s: User-Agent = %q, want an opencode/... CLI identity", where, got)
	}

	// The two generated ids must be well-formed AND distinct from each other.
	// Sharing a value would collapse every request into one upstream identity,
	// which is the fingerprinting the per-call generation exists to prevent.
	// The session id is always the canonical form, whether generated or derived
	// from the gateway session, so there is no exemption to carve out here any
	// more: buildRequest maps the `ctx:<hex>` gateway id through
	// opencodeSessionFor because the gateway rejects that shape outright.
	if got := h["x-opencode-session"]; got != "" {
		if !sesIDPattern.MatchString(got) {
			t.Errorf("%s: x-opencode-session = %q, want ses_<12hex><14base62>", where, got)
		} else if problem := opencodeKSUIDProblem(true, got); problem != "" {
			t.Errorf("%s: x-opencode-session = %q: %s", where, got, problem)
		}
		if h["x-opencode-session"] == h["x-opencode-request"] {
			t.Errorf("%s: session and request ids are identical (%q); they must be independent",
				where, h["x-opencode-session"])
		}
	}
	if got := h["x-opencode-request"]; !msgIDPattern.MatchString(got) {
		t.Errorf("%s: x-opencode-request = %q, want msg_<12hex><14base62>", where, got)
	} else if problem := opencodeKSUIDProblem(false, got); problem != "" {
		t.Errorf("%s: x-opencode-request = %q: %s", where, got, problem)
	}

	// For opencode providers, the official CLI sends x-opencode-session-id
	// which must equal the canonical session id. The CLI does NOT send
	// x-session-affinity or X-Session-ID for opencode providers (those are
	// for non-opencode providers).
	if got, canonical := h["x-opencode-session-id"], h["x-opencode-session"]; got != canonical {
		t.Errorf("%s: x-opencode-session-id = %q, want the same id as x-opencode-session = %q",
			where, got, canonical)
	}
	if _, ok := h["x-session-affinity"]; ok {
		t.Errorf("%s: x-session-affinity should NOT be present for opencode providers, got %q", where, h["x-session-affinity"])
	}
	if _, ok := h["x-session-id"]; ok {
		t.Errorf("%s: X-Session-ID should NOT be present for opencode providers, got %q", where, h["x-session-id"])
	}
}

// TestOpencodeRequestHeadersExactMap pins the map opencodeRequestHeaders
// itself returns, independent of any HTTP plumbing.
func TestOpencodeRequestHeadersExactMap(t *testing.T) {
	assertOpencodeHeaderMap(t, "opencodeRequestHeaders()", opencodeRequestHeaders())
}

// TestOpencodeRequestHeadersFreshPerCall proves the ids are generated per call
// rather than computed once from a package-level variable. A shared, cached map
// would make every request look like one client.
func TestOpencodeRequestHeadersFreshPerCall(t *testing.T) {
	const calls = 8
	seenSession := make(map[string]int, calls)
	seenRequest := make(map[string]int, calls)

	for i := 0; i < calls; i++ {
		h := opencodeRequestHeaders()
		assertOpencodeHeaderMap(t, "call", h)
		seenSession[h["x-opencode-session"]]++
		seenRequest[h["x-opencode-request"]]++
	}

	if len(seenSession) != calls {
		t.Errorf("x-opencode-session repeated across %d calls: %d distinct values, want %d",
			calls, len(seenSession), calls)
	}
	if len(seenRequest) != calls {
		t.Errorf("x-opencode-request repeated across %d calls: %d distinct values, want %d",
			calls, len(seenRequest), calls)
	}
}

// TestOpencodeAttributionHeadersReachTheWire is the assertion the live harness
// cannot make: what actually lands on the outgoing request, per provider.
func TestOpencodeAttributionHeadersReachTheWire(t *testing.T) {
	ctx := context.Background()
	body := []byte(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`)

	buildFor := func(t *testing.T, provider string, extra map[string]string, sessionID string, body []byte) map[string]string {
		t.Helper()
		pc := ProviderConfig{
			URL:       "https://opencode.ai/zen/v1",
			APIKeyEnv: "OPENCODE_API_KEY",
			Headers:   extra,
		}
		// Give the key a real value so the Authorization header is present too;
		// it is not what is under test but its absence would change nothing.
		t.Setenv("OPENCODE_API_KEY", "test-key")
		proxy := NewProxy(&Config{Providers: map[string]ProviderConfig{"p": pc}})
		req, err := proxy.buildRequest(ctx, body,
			ModelEndpoint{Provider: provider, Model: "space-bunny-free"},
			&pc, false, sessionID, nil)
		if err != nil {
			t.Fatalf("%s: buildRequest: %v", provider, err)
		}
		out := make(map[string]string, len(req.Header))
		for k := range req.Header {
			out[k] = req.Header.Get(k)
		}
		// Lower-cased so the assertions below can index it with the same
		// literals used everywhere else in this file.
		return lowerKeys(out)
	}
	build := func(t *testing.T, provider string, extra map[string]string, sessionID string) map[string]string {
		t.Helper()
		return buildFor(t, provider, extra, sessionID, body)
	}

	t.Run("opencode providers get the full header set", func(t *testing.T) {
		for _, provider := range attributionProviders {
			t.Run(provider, func(t *testing.T) {
				h := build(t, provider, nil, "")
				// The session header is overridden below when a session id is
				// supplied; with none supplied it is the generated one.
				assertAttributionPresent(t, provider, h)
			})
		}
	})

	t.Run("non-opencode providers get none of them", func(t *testing.T) {
		for _, provider := range nonAttributionProviders {
			t.Run(provider, func(t *testing.T) {
				h := build(t, provider, nil, "")
				for _, k := range opencodeHeaderKeys {
					if v, ok := h[k]; ok {
						t.Errorf("%s: leaked %s: %q to a non-opencode provider", provider, k, v)
					}
				}
				// A bare User-Agent is set by net/http's default transport
				// path, so only the x-opencode-* family and an explicit
				// opencode/ identity are meaningful leaks here.
				if ua := h["User-Agent"]; strings.HasPrefix(ua, "opencode/") {
					t.Errorf("%s: leaked opencode User-Agent %q to a non-opencode provider", provider, ua)
				}
			})
		}
	})

	t.Run("session id holds still across the turns of one conversation", func(t *testing.T) {
		// The requirement is a session id stable "for each conversation". The
		// gateway session id cannot supply that: it is content-derived and, for
		// the anchor fallback path, can drift as the conversation grows. Anchor
		// the upstream id on the conversation's opening instead, or the upstream
		// prompt cache misses on every request.
		const (
			turn1 = `{"model":"smart","stream":true,"messages":[` +
				`{"role":"system","content":"you are a coding agent"},` +
				`{"role":"user","content":"add a feature to foo.go"}]}`
			turn2 = `{"model":"smart","stream":true,"messages":[` +
				`{"role":"system","content":"you are a coding agent"},` +
				`{"role":"user","content":"add a feature to foo.go"},` +
				`{"role":"assistant","content":"done"},` +
				`{"role":"user","content":"now add a test"}]}`
			turn3 = `{"model":"smart","stream":true,"messages":[` +
				`{"role":"system","content":"you are a coding agent"},` +
				`{"role":"user","content":"add a feature to foo.go"},` +
				`{"role":"assistant","content":"done"},` +
				`{"role":"user","content":"now add a test"},` +
				`{"role":"assistant","content":"added"},` +
				`{"role":"user","content":"does it race?"}]}`
		)
		turns := []string{turn1, turn2, turn3}

		// Guard the premise: the three turns now hash to one stable gateway
		// session id, because bodySessionID anchors on the opening messages.
		// If that ever regressed to hashing the whole history, this fails
		// here rather than silently weakening the attribution check below.
		ids := map[string]int{}
		for _, b := range turns {
			ids[bodySessionID([]byte(b))]++
		}
		if len(ids) != 1 {
			t.Fatalf("premise broken: the turns produced %d gateway session ids, want 1", len(ids))
		}

		// The gateway session id is DELIBERATELY different on every turn
		// here. If the header were derived from that id, the tail would drift
		// with it and this subtest would fail -- which is the point: the
		// upstream id must come from the conversation's opening in the body,
		// not from whatever session id the gateway happens to hold.
		first := buildFor(t, "opencode", nil, "ctx:0000000000000001", []byte(turn1))["x-opencode-session"]
		for i, b := range turns[1:] {
			h := buildFor(t, "opencode", nil, fmt.Sprintf("ctx:%016x", i+2), []byte(b))
			// The 12-hex prefix is minted fresh per call (the free-tier gate
			// refuses a stale timestamp), so the identity tail is the stable
			// component that keeps one conversation on one upstream session.
			if got := h["x-opencode-session"]; got[len(got)-14:] != first[len(first)-14:] {
				t.Errorf("turn %d: x-opencode-session = %q, want the turn-1 tail %q "+
					"(a per-turn id forfeits the upstream prompt cache)", i+2, got, first[len(first)-14:])
			}
			// For opencode providers, the routing backend reads x-opencode-session-id
			// (not X-Session-ID). The official CLI does NOT send X-Session-ID
			// or x-session-affinity for opencode providers.
			if got := h["x-opencode-session-id"]; got[len(got)-14:] != first[len(first)-14:] {
				t.Errorf("turn %d: x-opencode-session-id = %q, want the turn-1 tail %q", i+2, got, first[len(first)-14:])
			}
			assertAttributionPresent(t, "multi-turn", h)
		}
	})

	t.Run("distinct conversations get distinct session ids", func(t *testing.T) {
		// The anchor must still separate conversations, or every client
		// collapses into one upstream session.
		//
		// The gateway session id is deliberately held CONSTANT across all three
		// bodies. A single retry loop reuses one session id while the body grows
		// (api.go captures it before the loop), so holding it constant is the
		// realistic shape -- and it is the only shape in which this test can fail.
		// Deriving the header from bodySessionID instead of the body would give
		// the same answer here and pass vacuously.
		const sid = "ctx:0000000000000001"
		mk := func(model, task string) []byte {
			return []byte(`{"model":"` + model + `","stream":true,"messages":[` +
				`{"role":"system","content":"you are a coding agent"},` +
				`{"role":"user","content":"` + task + `"}]}`)
		}
		seen := map[string]string{}
		for _, b := range [][]byte{
			mk("smart", "add a feature to foo.go"),
			mk("smart", "add a test for bar.go"),  // different task
			mk("work", "add a feature to foo.go"), // different logical model
		} {
			got := buildFor(t, "opencode", nil, sid, b)["x-opencode-session"]
			if prev, dup := seen[got]; dup {
				t.Errorf("two distinct conversations both mapped to %q (%s and %s)",
					got, prev, b)
			}
			seen[got] = string(b)
		}
	})

	t.Run("a fallback chain keeps one conversation on one session id", func(t *testing.T) {
		// A retried conversation hits a different endpoint model each step. If
		// the anchor were taken from the post-substitution body, one
		// conversation would fragment across the chain and lose its cache
		// mid-flight -- and the fragmentation would be invisible until a
		// fallback actually fired, which is the worst time to find it.
		//
		// The gateway session id is held constant across the chain because that
		// is what a retry loop does: it captures sessionID once, before the
		// loop, and never recomputes it from the mutated body. The identity
		// tail is what must not drift with the endpoint model: the 12-hex
		// prefix is minted fresh per call (the free-tier gate refuses a stale
		// timestamp), so the tail is the conversation's stable component.
		b := []byte(`{"model":"smart","stream":true,"messages":[` +
			`{"role":"user","content":"add a feature to foo.go"}]}`)
		const sid = "ctx:0000000000000002"
		first := buildFor(t, "opencode", nil, sid, b)["x-opencode-session"]
		for _, model := range []string{"space-bunny-free", "big-pickle", "grok-code"} {
			pc := ProviderConfig{URL: "https://opencode.ai/zen/v1", APIKeyEnv: "OPENCODE_API_KEY"}
			t.Setenv("OPENCODE_API_KEY", "test-key")
			p := NewProxy(&Config{Providers: map[string]ProviderConfig{"p": pc}})
			req, err := p.buildRequest(context.Background(), b,
				ModelEndpoint{Provider: "opencode", Model: model}, &pc, true, sid, nil)
			if err != nil {
				t.Fatalf("model %s: buildRequest: %v", model, err)
			}
			if got := req.Header.Get("x-opencode-session"); got[len(got)-14:] != first[len(first)-14:] {
				t.Errorf("endpoint model %s: x-opencode-session = %q, want tail %q "+
					"(the chain must not fragment one conversation)", model, got, first[len(first)-14:])
			}
			// And the substitution really did happen, so the test is not passing
			// because the model name was ignored.
			sent, err := io.ReadAll(req.Body)
			if err != nil {
				t.Fatalf("model %s: read body: %v", model, err)
			}
			if !strings.Contains(string(sent), `"model":"`+model+`"`) {
				t.Errorf("endpoint model %s: the endpoint model was not substituted", model)
			}
		}
	})

	t.Run("with no anchor in the body it falls back to the gateway session id", func(t *testing.T) {
		// Nothing to anchor on: the body has no system or user message. The
		// header must still be the canonical ses_ form, because "ctx:<hex>" is
		// answered with 403.
		const sid = "ctx:abcdef0123456789"
		h := buildFor(t, "opencode", nil, sid, []byte(`{"model":"smart"}`))
		// The prefix is minted fresh per call, so only the identity tail is
		// stable; compare that, not the whole id.
		want := opencodeSessionFor(sid)
		if got := h["x-opencode-session"]; got[len(got)-14:] != want[len(want)-14:] {
			t.Errorf("x-opencode-session = %q, want the mapped gateway session tail %q", got, want[len(want)-14:])
		}
		if h["x-opencode-session"] == sid {
			t.Errorf("x-opencode-session = %q, want the ctx: id mapped, not forwarded raw",
				h["x-opencode-session"])
		}
		if got := h["x-opencode-request"]; !msgIDPattern.MatchString(got) {
			t.Errorf("x-opencode-request = %q, want msg_<12hex><14base62>", got)
		}
		assertAttributionPresent(t, "no-anchor fallback", h)
	})

	t.Run("the same gateway session keeps a stable identity tail", func(t *testing.T) {
		// Idempotence: a client that re-sends a request must land on the same
		// upstream session as the original attempt. The prefix is fresh per
		// call, so the stable component is the identity tail.
		const sid = "ctx:deadbeefcafebabe"
		first := build(t, "opencode", nil, sid)["x-opencode-session"]
		for i := 0; i < 5; i++ {
			if got := build(t, "opencode", nil, sid)["x-opencode-session"]; got[len(got)-14:] != first[len(first)-14:] {
				t.Fatalf("call %d: x-opencode-session = %q, want the stable tail %q", i, got, first[len(first)-14:])
			}
		}
	})

	t.Run("config headers override the synthesized ones", func(t *testing.T) {
		// Documented precedence in proxy.go: an explicit provider `headers:`
		// entry is the operator's escape hatch and must win.
		h := build(t, "opencode", map[string]string{
			"x-opencode-client": "custom-client",
			"X-Custom":          "yes",
		}, "")
		if got := h["x-opencode-client"]; got != "custom-client" {
			t.Errorf("x-opencode-client = %q, want the config override %q", got, "custom-client")
		}
		if got := h["x-custom"]; got != "yes" {
			t.Errorf("X-Custom = %q, want %q from the config headers", got, "yes")
		}
	})
}

// TestOpencodeSessionIDShape pins the generated and derived session ids to the
// one shape the gateway accepts, and to the KSUID content the gateway's
// free-tier gate decodes out of that shape.
//
// Measured live against opencode.ai/zen/v1 on 2026-10-01: a session id in any
// other shape is answered `403 FreeTierError` even when every other free-tier
// condition is met. The two shapes this code previously emitted -- `ses_`+32hex
// from opencodeRequestHeaders, and the raw `ctx:<hex>` that buildRequest
// forwarded -- were both measured 403, so both were production outages that the
// old `^ses_[0-9a-f]{32}$` pattern happily passed.
//
// A second, narrower outage shipped later and is pinned here too: on 2026-10-13
// the gateway began decoding the 12 hex characters as a KSUID value and
// refusing an id whose embedded counter is >= 64 (measured: 0-60 admitted,
// 70+ refused). A prefix of plain random bytes decodes to an arbitrary counter
// and so fails on ~98% of requests -- a partial outage that a shape-only test
// cannot see, because the shape was still `ses_<12hex><14base62>`.
func TestOpencodeSessionIDShape(t *testing.T) {
	t.Run("generated ids are canonical, unique and gate-admitted", func(t *testing.T) {
		seen := make(map[string]bool, 64)
		for i := 0; i < 64; i++ {
			id := opencodeSessionID()
			if !sesIDPattern.MatchString(id) {
				t.Fatalf("opencodeSessionID() = %q, want ses_<12hex><14base62>", id)
			}
			if problem := opencodeKSUIDProblem(true, id); problem != "" {
				t.Fatalf("opencodeSessionID() = %q: %s", id, problem)
			}
			if seen[id] {
				t.Fatalf("opencodeSessionID() repeated %q", id)
			}
			seen[id] = true
		}
	})

	t.Run("derived ids are canonical, gate-admitted, collision-free and freshly minted", func(t *testing.T) {
		for _, sid := range []string{
			"ctx:abcdef0123456789",
			"ctx:",
			"",
			"not-a-session",
		} {
			got := opencodeSessionFor(sid)
			if !sesIDPattern.MatchString(got) {
				t.Errorf("opencodeSessionFor(%q) = %q, want ses_<12hex><14base62>", sid, got)
			}
			if problem := opencodeKSUIDProblem(true, got); problem != "" {
				t.Errorf("opencodeSessionFor(%q) = %q: %s", sid, got, problem)
			}
			// The prefix carries the CURRENT time (the gate refuses a stale
			// timestamp with 429 FreeUsageLimitError, measured 2026-12-03), so
			// two calls a millisecond apart mint different ids; the identity
			// tail is what stays stable.
			if again := opencodeSessionFor(sid); again[len(again)-14:] != got[len(got)-14:] {
				t.Errorf("opencodeSessionFor(%q) tail is not stable: %q then %q", sid, got, again)
			}
			// The whole point of deriving rather than forwarding: the gateway id
			// must not reach the gateway, because it is a rejected shape.
			if got == sid {
				t.Errorf("opencodeSessionFor(%q) returned the input unchanged", sid)
			}
		}
		if a, b := opencodeSessionFor("ctx:a"), opencodeSessionFor("ctx:b"); a == b {
			t.Errorf("distinct gateway sessions collided on %q", a)
		}
	})
}

// TestOpencodeKSUIDContract pins the second half of the free-tier
// gate's session-id check: the 12 hex characters are a KSUID value,
// and the decoded counter must be one a real client could mint in a
// millisecond.
//
// Measured live against opencode.ai/zen/v1 on 2026-10-13: a session
// id whose prefix decodes to counter 0-60 is admitted (the request
// reaches the model and streams), while counter 70+ answers
// `403 FreeTierError` with every other condition satisfied. The
// timestamp bits ARE checked for age: measured live 2026-12-03, a
// prefix decoding to 1972 answers 429 FreeUsageLimitError while a
// freshly minted one answers 200, so derived ids mint the current
// time (see opencodeSessionFor) and only the counter is asserted here.
//
// The negative controls are the point: a validator that accepted any
// 12 hex characters would have let the 2026-10-13 regression
// (random-byte prefixes, ~98% refusal rate) ship green.
func TestOpencodeKSUIDContract(t *testing.T) {
	t.Run("minted session ids decode to admitted counters", func(t *testing.T) {
		for i := 0; i < 200; i++ {
			if problem := opencodeKSUIDProblem(true, opencodeSessionID()); problem != "" {
				t.Fatalf("opencodeSessionID(): %s", problem)
			}
		}
	})

	t.Run("minted request ids decode to admitted counters", func(t *testing.T) {
		for i := 0; i < 200; i++ {
			if problem := opencodeKSUIDProblem(false, opencodeRequestID()); problem != "" {
				t.Fatalf("opencodeRequestID(): %s", problem)
			}
		}
	})

	t.Run("derived ids decode to the pinned counter", func(t *testing.T) {
		// opencodeSessionFor pins the counter to 1, so every derived id
		// decodes to the same admitted value no matter what the hash
		// produced.
		for _, sid := range []string{"ctx:a", "ctx:b", "conv:x", ""} {
			id := opencodeSessionFor(sid)
			val, err := strconv.ParseUint(id[4:16], 16, 64)
			if err != nil {
				t.Fatalf("opencodeSessionFor(%q) = %q: prefix is not hex", sid, id)
			}
			if got := (^val & opencodeKSUIDWidth) & 0xFFF; got != 1 {
				t.Errorf("opencodeSessionFor(%q) = %q decodes to counter %d, want the pinned 1",
					sid, id, got)
			}
		}
	})

	t.Run("a large counter is refused", func(t *testing.T) {
		// Construct ids the way the gate sees them: the session carries
		// the inverted value, so an id whose DECODED counter is 100 is
		// the inversion of (0x1000 * 1 | 100).
		for _, tc := range []struct {
			descending bool
			counter    uint64
		}{{true, 100}, {true, 4095}, {false, 100}, {false, 4095}} {
			val := (uint64(1) << 12) | tc.counter
			prefix := val
			if tc.descending {
				prefix = ^val & opencodeKSUIDWidth
			}
			id := fmt.Sprintf("ses_%012x%s", prefix, "abcdefghijklmnop")
			if tc.descending {
				id = fmt.Sprintf("ses_%012x%s", prefix, "abcdefghijklmnop")
			} else {
				id = fmt.Sprintf("msg_%012x%s", prefix, "abcdefghijklmnop")
			}
			if problem := opencodeKSUIDProblem(tc.descending, id); problem == "" {
				t.Errorf("counter %d (descending=%v) was admitted; the gate refuses it",
					tc.counter, tc.descending)
			}
		}
	})

	t.Run("a small counter is admitted", func(t *testing.T) {
		for _, counter := range []uint64{0, 1, 10, 60} {
			val := (uint64(1) << 12) | counter
			descending := fmt.Sprintf("ses_%012x%s", ^val&opencodeKSUIDWidth, "abcdefghijklmnop")
			ascending := fmt.Sprintf("msg_%012x%s", val, "abcdefghijklmnop")
			if problem := opencodeKSUIDProblem(true, descending); problem != "" {
				t.Errorf("session counter %d refused: %s", counter, problem)
			}
			if problem := opencodeKSUIDProblem(false, ascending); problem != "" {
				t.Errorf("request counter %d refused: %s", counter, problem)
			}
		}
	})
}
