package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// maxRequestBytes caps how much of a client request body we are willing to
// buffer by default. Most chat turns are tiny; keeping the default small
// protects memory from a single misbehaving or hostile client.
const maxRequestBytes = 8 << 20 // 8 MiB

// maxLargeRequestBytes is the ceiling used for models that are expected to
// carry very large contexts ("large"). It still bounds the single-buffer
// memory pinned per request, but lets those uploads through.
const maxLargeRequestBytes = 32 << 20 // 32 MiB

// maxUpstreamErrorBytes caps how much of a non-2xx upstream body we buffer
// in order to classify the failure and report it. Error payloads are small;
// anything bigger is truncated.
const maxUpstreamErrorBytes = 1 << 20 // 1 MiB

// maxUpstreamBodyBytes caps successful upstream bodies that are buffered
// whole (non-streaming chat / responses completions). Enough for any
// real completion while bounding per-request memory.
const maxUpstreamBodyBytes = 8 << 20 // 8 MiB

// FailoverReason categorizes why a fallback chain advanced past an endpoint.
// It is recorded alongside the endpoint so operators can answer
// "which endpoints are failing and WHY" without log grepping.
type FailoverReason string

const (
	FailoverTransport   FailoverReason = "transport"    // dial/TLS/timeout/EOF before any HTTP response
	FailoverHTTP5xx     FailoverReason = "http_5xx"     // upstream returned 5xx
	FailoverHTTP429     FailoverReason = "http_429"     // upstream returned 429 (rate limit)
	FailoverHTTP4xx     FailoverReason = "http_4xx"     // upstream returned other 4xx (400/401/403/404)
	FailoverProtocol    FailoverReason = "protocol"     // upstream refused this wire shape (ModelProtocolUnsupported)
	FailoverQuota       FailoverReason = "quota"        // upstream quota refusal (not rate limit)
	FailoverTruncation  FailoverReason = "truncation"   // upstream body exceeded maxUpstreamBodyBytes
	FailoverParse       FailoverReason = "parse"        // 200 response but body not a valid completion
	FailoverSSEParse    FailoverReason = "sse_parse"    // streaming: SSE event parsing failed mid-stream
	FailoverIdleTimeout FailoverReason = "idle_timeout" // streaming: upstream stalled past idle timeout
	FailoverUnknown     FailoverReason = "unknown"      // fallback reason not classified above
)

// requestBytesForModel picks the request-body cap for a logical model.
func requestBytesForModel(model string) int {
	if model == "large" {
		return maxLargeRequestBytes
	}
	return maxRequestBytes
}

// readUpstreamErrorBody buffers up to maxUpstreamErrorBytes of resp's body
// and closes it, so neither an unbounded payload nor an unclosed body can
// pin per-request memory.
func readUpstreamErrorBody(resp *http.Response) ([]byte, error) {
	if resp == nil || resp.Body == nil {
		return nil, nil
	}
	defer resp.Body.Close()
	return io.ReadAll(io.LimitReader(resp.Body, maxUpstreamErrorBytes))
}

// proxyCooldown is how long a proxy is cooled down after a transport-layer
// failure. The endpoint is not penalized for proxy errors -- only the proxy is.
const proxyCooldown = 30 * time.Second

// maxSessionInterruption is the contract this gateway makes to a client: once
// a session has stopped receiving output, it either gets resumed output from
// another model in the fallback chain or gets a terminal failure within 30s.
// It is the ceiling applied to every failure/cooldown wait, and every attempt
// is clamped to the interruption budget left, so the cumulative walk cannot
// exceed it either.
//
// It is also the hard ceiling on the per-provider `max_interruption` setting:
// a provider may shorten the window, never lengthen it past this.
const maxSessionInterruption = 60 * time.Second

type ChatCompletionRequest struct {
	Model            string                  `json:"model"`
	Messages         []ChatCompletionMessage `json:"messages"`
	Temperature      *float64                `json:"temperature,omitempty"`
	TopP             *float64                `json:"top_p,omitempty"`
	N                *int                    `json:"n,omitempty"`
	Stream           bool                    `json:"stream,omitempty"`
	StreamOptions    *StreamOptions          `json:"stream_options,omitempty"`
	MaxTokens        *int                    `json:"max_tokens,omitempty"`
	PresencePenalty  *float64                `json:"presence_penalty,omitempty"`
	FrequencyPenalty *float64                `json:"frequency_penalty,omitempty"`
	LogitBias        map[string]int          `json:"logit_bias,omitempty"`
	User             string                  `json:"user,omitempty"`
	ReasoningEffort  *string                 `json:"reasoning_effort,omitempty"`
}

type ChatCompletionMessage struct {
	Role             string                   `json:"role"`
	Content          string                   `json:"content"`
	ReasoningContent string                   `json:"reasoning_content,omitempty"`
	Name             string                   `json:"name,omitempty"`
	ToolCalls        []ChatCompletionToolCall `json:"tool_calls,omitempty"`

	// ImageURLs holds image references for a multimodal message. When it is
	// non-empty MarshalJSON emits content as the array form
	// ([{"type":"text",...},{"type":"image_url",...}]) instead of a bare
	// string, and drops the separate Content string, since the two forms are
	// mutually exclusive on the wire. It is populated by the Responses
	// translation, which is the only surface that produces images.
	ImageURLs []string `json:"-"`
}

type ChatCompletionToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// UnmarshalJSON tolerates both string content (standard) and array content
// (vision / multimodal requests, where content is a list of text/image parts).
// The raw request body is forwarded verbatim to providers, so we only need
// Content as a string for token estimation; for array content we extract the
// concatenated text of text parts so the estimate is realistic (storing the
// raw JSON blob would massively over-count tokens).
func (m *ChatCompletionMessage) UnmarshalJSON(data []byte) error {
	var a struct {
		Role             string                   `json:"role"`
		Content          json.RawMessage          `json:"content"`
		ReasoningContent string                   `json:"reasoning_content,omitempty"`
		Name             string                   `json:"name,omitempty"`
		ToolCalls        []ChatCompletionToolCall `json:"tool_calls,omitempty"`
	}
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	m.Role, m.Name, m.ReasoningContent = a.Role, a.Name, a.ReasoningContent
	// ToolCalls must be carried through: a custom UnmarshalJSON that ignores
	// them silently drops every tool call in a decoded response, which breaks
	// tool-result round trips on both the chat and Responses surfaces.
	m.ToolCalls = a.ToolCalls
	if len(a.Content) == 0 || string(a.Content) == "null" {
		m.Content = ""
		return nil
	}
	if a.Content[0] == '"' {
		var s string
		if json.Unmarshal(a.Content, &s) == nil {
			m.Content = s
		}
		return nil
	}
	if a.Content[0] == '[' {
		var parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(a.Content, &parts) == nil {
			var sb strings.Builder
			for _, p := range parts {
				if p.Type == "text" {
					sb.WriteString(p.Text)
				}
			}
			m.Content = sb.String()
		}
	}
	return nil
}

type StreamOptions struct {
	IncludeUsage bool `json:"include_usage,omitempty"`
}

// MarshalJSON emits the multimodal array form of content when ImageURLs is
// populated, and the ordinary string form otherwise.
func (m ChatCompletionMessage) MarshalJSON() ([]byte, error) {
	if len(m.ImageURLs) == 0 {
		return json.Marshal(struct {
			Role             string                   `json:"role"`
			Content          string                   `json:"content"`
			ReasoningContent string                   `json:"reasoning_content,omitempty"`
			Name             string                   `json:"name,omitempty"`
			ToolCalls        []ChatCompletionToolCall `json:"tool_calls,omitempty"`
		}{m.Role, m.Content, m.ReasoningContent, m.Name, m.ToolCalls})
	}
	parts := make([]map[string]any, 0, len(m.ImageURLs)+1)
	if m.Content != "" {
		parts = append(parts, map[string]any{"type": "text", "text": m.Content})
	}
	for _, u := range m.ImageURLs {
		parts = append(parts, map[string]any{
			"type":      "image_url",
			"image_url": map[string]any{"url": u},
		})
	}
	return json.Marshal(struct {
		Role             string                   `json:"role"`
		Content          []map[string]any         `json:"content"`
		ReasoningContent string                   `json:"reasoning_content,omitempty"`
		Name             string                   `json:"name,omitempty"`
		ToolCalls        []ChatCompletionToolCall `json:"tool_calls,omitempty"`
	}{m.Role, parts, m.ReasoningContent, m.Name, m.ToolCalls})
}

type ChatCompletionResponse struct {
	ID      string                 `json:"id"`
	Object  string                 `json:"object"`
	Created int64                  `json:"created"`
	Model   string                 `json:"model"`
	Choices []ChatCompletionChoice `json:"choices"`
	Usage   *ChatCompletionUsage   `json:"usage,omitempty"`
}

type ChatCompletionChoice struct {
	Index        int                   `json:"index"`
	Message      ChatCompletionMessage `json:"message"`
	FinishReason *string               `json:"finish_reason,omitempty"`
}

type ChatCompletionUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type ChatCompletionStreamResponse struct {
	ID      string                       `json:"id"`
	Object  string                       `json:"object"`
	Created int64                        `json:"created"`
	Model   string                       `json:"model"`
	Choices []ChatCompletionStreamChoice `json:"choices"`
}

type ChatCompletionStreamChoice struct {
	Index        int                       `json:"index"`
	Delta        ChatCompletionStreamDelta `json:"delta"`
	FinishReason *string                   `json:"finish_reason,omitempty"`
}

type ChatCompletionStreamDelta struct {
	Content string `json:"content,omitempty"`
	Role    string `json:"role,omitempty"`
}

type ErrorResponse struct {
	Error ErrorDetail `json:"error"`
}

type ErrorDetail struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code,omitempty"`
}

type ModelListResponse struct {
	Object string  `json:"object"`
	Data   []Model `json:"data"`
}

type Model struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	OwnedBy string `json:"owned_by"`
	// MaxContextTokens is the advertised context window (input capacity) of
	// this logical model, in tokens. It is derived from the smallest
	// context_length in the fallback chain, so it is safe for every backend
	// the profile might relay to, including fallbacks after a failure.
	//
	// It is deliberately NOT named max_tokens: in OpenAI's chat-completions
	// API max_tokens means the OUTPUT ceiling, and we have no output-token
	// data for any backend (the upstream model lists don't publish one, and
	// neither does OpenAI's own /v1/models schema). Putting the context
	// window under max_tokens would be a lie the first time a client used it
	// to bound its generation.
	MaxContextTokens *int `json:"max_context_tokens,omitempty"`
}

type cachedResponse struct {
	body []byte
	at   time.Time
}

type GatewayContext struct {
	router        *Router
	proxy         *Proxy
	config        *atomic.Pointer[Config]
	configPath    string
	gatewayAPIKey string
	allowNoAuth   bool          // explicit opt-in to unauthenticated mode (-allow-no-auth)
	testCooldown  time.Duration // override for tests: forces all cooldowns to this duration
	metrics       *Metrics      // Prometheus-style metrics; nil in tests that don't need it
	inflight      *inflightTracker
	isProxy       bool // true for airouter-proxy (standalone provider proxy)
	// Stale-while-revalidate cache: the last successful response body per
	// session, served when the entire fallback chain is exhausted so the
	// client still gets a usable answer instead of a degraded message.
	lastRespMu sync.Mutex
	lastResp   map[string]*cachedResponse
}

func NewGatewayContext(router *Router, proxy *Proxy, cfg *Config, configPath, gatewayAPIKey string, allowNoAuth ...bool) *GatewayContext {
	return NewGatewayContextWithProxy(router, proxy, cfg, configPath, gatewayAPIKey, false, allowNoAuth...)
}

func NewGatewayContextWithProxy(router *Router, proxy *Proxy, cfg *Config, configPath, gatewayAPIKey string, isProxy bool, allowNoAuth ...bool) *GatewayContext {
	g := &GatewayContext{
		router:        router,
		proxy:         proxy,
		configPath:    configPath,
		gatewayAPIKey: gatewayAPIKey,
		metrics:       NewMetrics(),
		inflight:      newInflightTracker(),
		lastResp:      make(map[string]*cachedResponse),
		isProxy:       isProxy,
	}
	if len(allowNoAuth) > 0 {
		g.allowNoAuth = allowNoAuth[0]
	}
	// Share ONE atomic.Pointer[Config] across gateway, router and proxy so a
	// config reload is a single atomic store that all three observe together.
	// Without this, ReloadConfig would swap three independent pointers with no
	// synchronization, and an in-flight request could observe a mix (e.g.
	// routing from the new chain while forwarding through old provider URLs),
	// which is undefined and can misroute or 404.
	shared := &atomic.Pointer[Config]{}
	shared.Store(cfg)
	g.config = shared
	g.router.config = shared
	g.proxy.config = shared
	// Apply the configured label cap at construction, not only on reload. The
	// collector is created here, so this is the first chance to honour
	// max_label_cardinality; ReloadConfig keeps it in sync afterwards.
	if g.metrics != nil {
		g.metrics.SetLabelCap(cfg.Preferences.MaxLabelCardinalityValue())
	}
	return g
}

// Close stops background goroutines and releases resources held by the gateway.
// It should be called during graceful shutdown after active requests have drained.
func (g *GatewayContext) Close() {
	if g.inflight != nil {
		g.inflight.Stop()
	}
}

// SetTestCooldown overrides the cooldown duration returned by
// ApplyCooldownForSession for testing. Zero disables the override.
func (g *GatewayContext) SetTestCooldown(d time.Duration) {
	g.testCooldown = d
}

// ResetTestCooldowns clears all cooldowns and circuit state. Used by tests to
// reset the router to a clean state so that each pass starts independent. Normal
// code should not call this.
func (g *GatewayContext) ResetTestCooldowns() {
	g.router.ResetAllCooldowns()
}

// staleResponseWindow is how long a cached last-successful response may be
// served stale when the entire fallback chain is exhausted. Beyond this, the
// degraded message is served instead.
const staleResponseWindow = 5 * time.Minute

// recordLastResponse stores the successful response body for a session so a
// later request that exhausts the fallback chain can serve it stale.
func (g *GatewayContext) recordLastResponse(sessionID string, body []byte) {
	if sessionID == "" || len(body) == 0 {
		return
	}
	g.lastRespMu.Lock()
	defer g.lastRespMu.Unlock()
	g.lastResp[sessionID] = &cachedResponse{body: append([]byte(nil), body...), at: time.Now()}
	// Bound the cache to avoid unbounded growth: drop the oldest entry when it
	// exceeds a small cap.
	if len(g.lastResp) > 256 {
		var oldest string
		var oldestAt time.Time
		for k, v := range g.lastResp {
			if oldest == "" || v.at.Before(oldestAt) {
				oldest, oldestAt = k, v.at
			}
		}
		delete(g.lastResp, oldest)
	}
}

// lastStaleResponse returns the cached body for a session if it is within the
// stale window, along with a boolean indicating whether a stale response is
// available.
func (g *GatewayContext) lastStaleResponse(sessionID string) ([]byte, bool) {
	g.lastRespMu.Lock()
	defer g.lastRespMu.Unlock()
	c, ok := g.lastResp[sessionID]
	if !ok || time.Since(c.at) > staleResponseWindow {
		return nil, false
	}
	return append([]byte(nil), c.body...), true
}

// writeDegradedCompletion serves a degraded 200 response when the entire
// fallback chain is exhausted. If a recent successful response is cached for
// the session (stale-while-revalidate), it is served stale with an
// X-Airouter-Degraded: stale header; otherwise a synthetic unavailable
// message is served with X-Airouter-Degraded: unavailable.
func (g *GatewayContext) writeDegradedCompletion(w http.ResponseWriter, sessionID string) {
	if g.metrics != nil {
		if _, ok := g.lastStaleResponse(sessionID); ok {
			g.metrics.DegradedFallback("stale")
		} else {
			g.metrics.DegradedFallback("unavailable")
		}
	}
	if body, ok := g.lastStaleResponse(sessionID); ok {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Airouter-Degraded", "stale")
		w.WriteHeader(200)
		_, _ = w.Write(body)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Airouter-Degraded", "unavailable")
	w.WriteHeader(200)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"choices": []any{
			map[string]any{
				"message": map[string]any{
					"role":    "assistant",
					"content": "",
				},
				"finish_reason": "stop",
			},
		},
	})
}

// providerMaxInterruption returns the interruption ceiling for the provider
// behind the named endpoint, read from the live config and clamped to the
// global maxSessionInterruption.
//
// It is the value that bounds this provider's cycle-back waits and its share
// of the fallback budget. Every fallback loop asks the endpoint it is about
// to use rather than a single global constant, so a provider configured for a
// short interruption window (a local ollama endpoint that answers in
// milliseconds) does not hold a client open for 30s on its cooldown.
func (g *GatewayContext) providerMaxInterruption(provider string) time.Duration {
	return ProviderMaxInterruption(g.config.Load(), provider)
}

// recordRequest records a request with a known model name. It is a no-op when
// metrics is nil (test contexts that never construct a real gateway).
func (g *GatewayContext) recordRequest(model string, status int, latency time.Duration) {
	if g.metrics != nil {
		g.metrics.Request(model, status, latency)
	}
}

// recordFallback increments the fallback counter. The optional from
// endpoint is the model that failed and triggered the fail-over; when
// provided it is recorded per-endpoint so operators can identify the
// weakest link in a chain. The error, statusCode, and body are used to
// classify the FailoverReason for the airouter_failovers_total_by_endpoint metric.
//
// A structured log line is emitted on every fallback (even when metrics are
// nil, as in tests) so operators can tie "this request took Nms with K
// retries" to "the upstream at step M said 429/timeout/not-found". Without
// it, the only signal is the metric counter, which says THAT something
// advanced but not WHICH request or WHEN in the chain.
func (g *GatewayContext) recordFallback(ep *ModelEndpoint, err error, statusCode int, body string, usedProxy bool) {
	reason := failoverReasonOf(err, statusCode, body)
	key := ""
	if ep != nil {
		key = ep.Key()
	}
	// Log before the metric so a logged fallback is never dropped just because
	// the metrics backend hasn't been wired.
	proxyMarker := ""
	if usedProxy {
		proxyMarker = " [PROXY]"
	}
	log.Printf("[fallback]%s reason=%s endpoint=%s status=%d err=%s%s",
		proxyMarker, reason, key, statusCode, summarizeError(errString(err, body)), proxyMarker)
	if g.metrics == nil {
		return
	}
	g.metrics.FallbackWithReason(key, reason)
}

// recordMidStreamFallback is the user-visible subset of recordFallback:
// the last model died after content had already reached the client, so the
// gateway replayed its partial output on the next model. It lets operators
// count, independently, how often a customer-visible seam occurs.
func (g *GatewayContext) recordMidStreamFallback(ep *ModelEndpoint, err error, statusCode int, body string) {
	reason := failoverReasonOf(err, statusCode, body)
	key := ""
	if ep != nil {
		key = ep.Key()
	}
	log.Printf("[fallback][mid-stream] reason=%s endpoint=%s status=%d err=%s",
		reason, key, statusCode, summarizeError(errString(err, body)))
	if g.metrics == nil {
		return
	}
	g.metrics.MidStreamFailoverWithReason(key, reason)
}

// recordCooldown increments the cooldown counter. It is a no-op when
// metrics is nil.
func (g *GatewayContext) recordCooldown() {
	if g.metrics != nil {
		g.metrics.Cooldown()
	}
}

// recordTransportDrop counts a request abandoned because the client
// disconnected mid-flight. Operators use this counter, alongside the fallback
// and mid-stream series, to separate gateway-side routing pressure from
// client-side flakes.
func (g *GatewayContext) recordTransportDrop() {
	if g.metrics != nil {
		g.metrics.TransportDrop()
	}
}

// recordAttempt records one upstream attempt against an endpoint: how long it
// took and whether it succeeded.
//
// Every fallback loop calls this around its per-endpoint call. Together these
// series answer what the request-level metrics cannot: which endpoints the
// router actually reaches, how often those reaches fail, and how much
// wall-clock each one costs. That is the data needed to decide whether an
// endpoint should be demoted in the chain, or whether the fallback budget is
// set too high for the chain as it stands.
func (g *GatewayContext) recordAttempt(ep *ModelEndpoint, d time.Duration, ok bool) {
	if g.metrics != nil && ep != nil {
		g.metrics.Attempt(ep.Key(), d, ok)
	}
	if g.router != nil && ep != nil {
		g.router.RecordLatency(*ep, d)
		// Proactive circuit check: if latency is consistently high, open circuit
		if d > 0 {
			g.router.ProactiveCircuitCheck(ep, 10*time.Second)
		}
	}
}

// skipSameHostOnTransportFailure retires, for THIS request only, every endpoint
// behind the same upstream as the one that just failed without an HTTP
// response.
//
// The key-group chains place sibling keys adjacently on purpose: a 429 on one
// key must fall through to the next key immediately. That locality is
// expensive when the HOST is down, because every sibling fails the same way.
// nvidia/nvidia2/nvidia3 all point at integrate.api.nvidia.com, so a
// host-level stall costs one full attempt per key; three of them exhaust a
// small request's 20s interruption budget before the walk reaches a provider
// that answers. Measured 2026-11-02 in the live daemon: every `work` request in
// the outage tried nvidia, nvidia2, nvidia and then returned 503, with the
// kilocode/commandcode entries further down the chain never reached (105
// requests, 8 of them 503).
//
// Only an attempt with NO HTTP response qualifies:
//   - a *ProviderError carrying a real status (StatusCode > 0) is a response
//     from this endpoint, so the group is demonstrably reachable and the next
//     sibling key is exactly what should be tried (a 429 or a free-tier
//     refusal is per key). A ProviderError with StatusCode 0 is the proxy's
//     wrapper around a transport failure before any header arrived -- that is
//     exactly the host-level case this exists for;
//   - a *ProxyError is charged to the proxy and says nothing about the
//     endpoint, so other paths to it may still work.
//
// The skip is deliberately per-request. A single slow model must not take a
// whole group out of rotation for every client; the per-endpoint cooldown
// ladder still handles repeated failures.
func (g *GatewayContext) skipSameHostOnTransportFailure(ep *ModelEndpoint, err error, tried map[string]bool) {
	if ep == nil || err == nil || tried == nil || g.router == nil {
		return
	}
	var provErr *ProviderError
	if errors.As(err, &provErr) && provErr.StatusCode > 0 {
		return
	}
	var pErr *ProxyError
	if errors.As(err, &pErr) {
		return
	}
	g.router.SkipSameHost(*ep, tried)
	// SkipSameHost only helps THIS request. Without the persistent host
	// backoff the next request's session hash can land on the same silent
	// upstream and spend its whole budget on one attempt again.
	//
	// Only a TIMEOUT earns the host-wide backoff. It is the failure that costs
	// the whole attempt budget; an EOF or a refused connection fails in
	// milliseconds and the per-endpoint cooldown is enough, while cooling the
	// host for it would also strangle sibling models that share a local test
	// or a multi-model gateway.
	if isTimeoutFailure(err) {
		g.router.PenalizeHost(*ep, err.Error())
	}
}

// HandleMetrics serves the Prometheus text-format metrics endpoint.
//
// Authenticated like the admin surface, not like the health check. The metric
// series are labelled by provider and model and describe routing behaviour
// (attempt counts, failure rates, which endpoint the chain is demoting to),
// which is operator telemetry rather than public health data. Serving it
// unauthenticated would let anyone on the network enumerate the configured
// upstream providers and watch them fail.
func (g *GatewayContext) HandleMetrics(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if g.metrics == nil {
		w.WriteHeader(http.StatusNotImplemented)
		return
	}
	g.metrics.ServeHTTP(w, r)
}

func (g *GatewayContext) checkAuth(r *http.Request) bool {
	// Fail closed unless the operator explicitly opted into unauthenticated
	// mode with -allow-no-auth. An empty key with allowNoAuth=false means
	// auth was never configured correctly, so every request (including
	// admin) must be rejected. Production is additionally guarded by main.go,
	// which refuses to start without a key unless the flag is passed — this
	// is defense-in-depth so a misconfigured instance can't silently serve
	// everything unauthenticated even if it somehow reaches a handler.
	if g.gatewayAPIKey == "" {
		return g.allowNoAuth
	}

	// The header is the primary form and is what every programmatic client
	// uses. It is tried first so an existing API caller is unaffected by the
	// query form below, and so a correct key in the header still wins when a
	// wrong one is lip-synced into the query string.
	auth := r.Header.Get("Authorization")
	if auth != "" {
		parts := strings.SplitN(auth, " ", 2)
		if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
			return apiKeysEqual(g.gatewayAPIKey, parts[1])
		}
		// A malformed header must not fall through to the query form: a client
		// that sent "Basic ..." and an api_key= of the wrong key would then be
		// judged on the query alone, which is the wrong answer to give for a
		// request that was already malformed.
		return false
	}

	// `?api_key=`, so the dashboard can be opened in a browser.
	//
	// A browser cannot attach an Authorization header to the URL you type or
	// to a bookmark, so without this the admin surface — roster, cooldowns,
	// metrics, dashboard — is reachable only from curl. That is a real
	// usability wall on a tool whose whole purpose is being looked at.
	//
	// The cost is stated plainly rather than buried: a query parameter shows
	// up in the browser's history, in any access log that records the request
	// line, and in the Referer of a page it navigates to. The credential is
	// therefore easier to leak than a header is, which is why the header
	// stays the primary form. It is not a weaker check — the comparison is
	// the same constant-time one — it is a credential with a wider footprint,
	// and an operator who cares should keep using curl.
	//
	// Both spellings are accepted because both are common in the wild;
	// `api_key` is the one the dashboard page documents.
	if q := r.URL.Query(); q.Has("api_key") {
		return apiKeysEqual(g.gatewayAPIKey, q.Get("api_key"))
	}
	return false
}

// apiKeysEqual compares a configured key against a presented one in constant
// time. ConstantTimeCompare requires equal-length inputs, so the shorter value
// is padded rather than rejected up front: an early length check would answer
// instantly for a wrong-length key and leak the key's length through timing,
// which is the leak this exists to avoid. The comparison always runs to
// completion.
func apiKeysEqual(want, got string) bool {
	w := []byte(want)
	x := []byte(got)
	if len(w) == len(x) {
		return subtle.ConstantTimeCompare(w, x) == 1
	}
	if len(x) < len(w) {
		x = append(x, make([]byte, len(w)-len(x))...)
	} else {
		w = append(w, make([]byte, len(x)-len(w))...)
	}
	return subtle.ConstantTimeCompare(w, x) == 1
}

// bodySessionID derives a stable session identifier from a request body by
// hashing the logical model and the full conversation messages array (role +
// content). Two requests with the same model and identical message history
// will hash to the same ID, which means:
//
//   - A client re-sending the same request (e.g. after a network timeout
//     before any flush reached the client) gets the same session and the
//     same sticky model choice, so the request is idempotent from the
//     gateway's perspective.
//   - Mid-stream failures that the gateway retries by re-issuing the request
//     with an appended assistant message continue the session, because the
//     retry loop captures sessionID once before the loop and never recomputes
//     it from the mutated body.
//   - Each distinct conversation (different messages or model) maps to its
//     own session, so different users and conversations never share a
//     session or a model choice.
//
// Fields that don't affect the conversation identity (temperature, stream,
// max_tokens, metadata, etc.) are intentionally NOT part of the fingerprint,
// so a client that re-sends the same conversation with minor knobs changed
// still gets the same session.
//
// The hash is content-addressed, so there's no risk of an unauthenticated
// client injecting a chosen ID to manipulate routing.
func bodySessionID(body []byte) string {
	// Only look at fields that identify the conversation: model + messages.
	// Both are hashed where they lie in the raw body, so the fingerprint
	// costs one pass over the bytes instead of a decode-and-re-encode round
	// trip that copied the whole conversation twice. That round trip was
	// the single biggest source of garbage in the gateway: every request
	// paid it, and a long body paid it again for every fallback attempt.
	if obj, ok := scanJSONObject(body); ok {
		modelSpan, hasModel := findJSONMember(obj, "model")
		model, isString := jsonStringValue(body, modelSpan, hasModel)
		if isString && model != "" {
			msgsSpan, hasMessages := findJSONMember(obj, "messages")

			var systemSpan, userSpan jsonSpan
			var sawSystem, sawUser bool
			if hasMessages {
				elems, ok := jsonArrayElements(body, msgsSpan)
				if ok {
					for _, elem := range elems {
						m, ok := jsonObjectAt(body, elem)
						if !ok {
							elems = nil
							break
						}
						role := ""
						if roleSpan, found := findJSONMember(m, "role"); found {
							r, ok := jsonStringValue(body, roleSpan, found)
							if !ok {
								elems = nil
								break
							}
							role = r
						}
						contentSpan, contentFound := findJSONMember(m, "content")
						if !contentFound {
							continue
						}
						switch role {
						case "system":
							if !sawSystem {
								systemSpan, sawSystem = contentSpan, true
							}
						case "user":
							if !sawUser {
								userSpan, sawUser = contentSpan, true
							}
						}
						if sawSystem && sawUser {
							break
						}
					}
				}
			}

			if sawSystem || sawUser {
				h := sha256.New()
				h.Write([]byte(model))
				if sawSystem {
					h.Write([]byte{0})
					h.Write(jsonLiteralValue(body, systemSpan, true))
				}
				if sawUser {
					h.Write([]byte{0})
					h.Write(jsonLiteralValue(body, userSpan, true))
				}
				return "ctx:" + hex.EncodeToString(h.Sum(nil)[:16])
			}

			h := sha256.New()
			h.Write([]byte(model))
			h.Write([]byte{0})
			if hasMessages {
				hashJSONValue(h, body[msgsSpan.Start:msgsSpan.End])
			} else {
				h.Write([]byte("null\n"))
			}
			return "ctx:" + hex.EncodeToString(h.Sum(nil)[:16])
		}
	}

	// Malformed body or missing model: fall back to a content hash of
	// the whole body so the request still gets routed (the chat handler
	// will return 400 anyway, but routing must not panic).
	sum := sha256.Sum256(body)
	return "body:" + hex.EncodeToString(sum[:])
}

func writeAPIError(w http.ResponseWriter, statusCode int, message, errType, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	json.NewEncoder(w).Encode(ErrorResponse{
		Error: ErrorDetail{
			Message: message,
			Type:    errType,
			Code:    code,
		},
	})
}

// writeDegradedSSE emits a normal assistant content delta (instead of an SSE
// error event) when the streaming fallback chain is exhausted, so the client
// observes a degraded completion rather than a 503-class failure. The deferred
// sendDone() emits the trailing [DONE].
func writeDegradedSSE(w http.ResponseWriter, flusher http.Flusher, message string) {
	message = strings.ReplaceAll(message, "\r", " ")
	message = strings.ReplaceAll(message, "\n", " ")
	chunk := map[string]any{
		"id":      "degraded",
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"choices": []any{
			map[string]any{
				"index": 0,
				"delta": map[string]any{
					"content": message,
				},
				"finish_reason": "stop",
			},
		},
	}
	b, _ := json.Marshal(chunk)
	fmt.Fprintf(w, "data: %s\n\n", b)
	flusher.Flush()
}

func writeSSEError(w http.ResponseWriter, flusher http.Flusher, message string) {
	// Sanitize: SSE events are delimited by newlines, so a multi-line
	// message would break framing. Collapse to a single line.
	message = strings.ReplaceAll(message, "\r", " ")
	message = strings.ReplaceAll(message, "\n", " ")
	errJSON, _ := json.Marshal(ErrorResponse{
		Error: ErrorDetail{
			Message: message,
			Type:    "service_unavailable_error",
			Code:    "503",
		},
	})
	fmt.Fprintf(w, "event: error\ndata: %s\n\n", errJSON)
	flusher.Flush()
}

// visionRejectionReply builds a complete ChatCompletionResponse containing a
// synthetic assistant message that tells the caller vision cannot be satisfied
// by the selected model profile. The response is structured as a normal model
// answer (not an error) so clients that only look for HTTP 200 continue to
// operate normally.
func visionRejectionReply(logicalModel, message string) ChatCompletionResponse {
	now := time.Now().Unix()
	return ChatCompletionResponse{
		ID:      "chatcmpl-vision-" + fmt.Sprintf("%d", now),
		Object:  "chat.completion",
		Created: now,
		Model:   logicalModel,
		Choices: []ChatCompletionChoice{{
			Index: 0,
			Message: ChatCompletionMessage{
				Role:    "assistant",
				Content: message,
			},
		}},
	}
}

// writeVisionRejectionSSE emits a single SSE chunk followed by [DONE] that
// carries the supplied message as a synthetic assistant delta. The client sees
// a normal streaming completion, not an error.
func writeVisionRejectionSSE(w io.Writer, flusher http.Flusher, logicalModel, message string) {
	now := time.Now().Unix()
	chunk, _ := json.Marshal(ChatCompletionStreamResponse{
		ID:      "chatcmpl-vision-" + fmt.Sprintf("%d", now),
		Object:  "chat.completion.chunk",
		Created: now,
		Model:   logicalModel,
		Choices: []ChatCompletionStreamChoice{{
			Index: 0,
			Delta: ChatCompletionStreamDelta{
				Content: message,
				Role:    "assistant",
			},
			FinishReason: strPtr("stop"),
		}},
	})
	fmt.Fprintf(w, "data: %s\n\n", chunk)
	fmt.Fprintf(w, "data: [DONE]\n\n")
	flusher.Flush()
}

func strPtr(s string) *string {
	return &s
}

func (g *GatewayContext) HandleModels(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	cfg := g.config.Load()
	models := make([]Model, 0, len(LogicalModels))
	now := time.Now().Unix()
	for _, name := range LogicalModels {
		m := Model{
			ID:      name,
			Object:  "model",
			Created: now,
			OwnedBy: "airouter",
		}
		// Advertise the conservative context window: the smallest
		// context_length in the fallback chain. This is the value that is
		// safe for EVERY backend the profile might relay to, including
		// fallbacks after a failure. It is exposed as
		// max_context_tokens (not max_tokens) because we have no
		// output-token data for any backend — the upstream model lists
		// don't publish one, and neither does OpenAI's own /v1/models
		// schema.
		chain, ok := cfg.Models[name]
		if ok {
			var minCtx int
			for _, ep := range chain.Chain {
				w := ep.ContextWindow()
				if w <= 0 {
					continue
				}
				if minCtx == 0 || w < minCtx {
					minCtx = w
				}
			}
			if minCtx > 0 {
				m.MaxContextTokens = &minCtx
			}
		}
		models = append(models, m)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(ModelListResponse{
		Object: "list",
		Data:   models,
	})
}

func (g *GatewayContext) HandleChatCompletions(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		g.recordRequest("", 401, time.Since(start))
		return
	}
	if r.Method != http.MethodPost {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		g.recordRequest("", 405, time.Since(start))
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxLargeRequestBytes)
	body, err := readRequestBody(r)
	if err != nil {
		writeAPIError(w, 400, "Failed to read request body", "invalid_request_error", "bad_request")
		g.recordRequest("", 400, time.Since(start))
		return
	}

	// Only the routing knobs are decoded here. The conversation is already in
	// the raw body, and decoding it copied every message's content (the
	// message unmarshaler allocates the string) purely so the timeout
	// estimate could measure it -- about a megabyte of garbage per request on
	// a long conversation. The estimate is taken from the raw bytes instead
	// (see estimateTokensFromBody) and the body is forwarded as it arrived.
	var head struct {
		Model     string `json:"model"`
		Stream    bool   `json:"stream"`
		MaxTokens *int   `json:"max_tokens"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		writeAPIError(w, 400, "Invalid JSON", "invalid_request_error", "bad_json")
		g.recordRequest("", 400, time.Since(start))
		return
	}
	req := &ChatCompletionRequest{Model: head.Model, Stream: head.Stream, MaxTokens: head.MaxTokens}

	// Scope the request-body cap to the model: only "large" traffic
	// may carry a 32 MiB body; everyone else is held to a realistic ceiling.
	if len(body) > requestBytesForModel(head.Model) {
		writeAPIError(w, 413, "Request body too large", "invalid_request_error", "request_too_large")
		g.recordRequest(head.Model, 413, time.Since(start))
		return
	}

	if !IsValidModel(req.Model) {
		writeAPIError(w, 400, fmt.Sprintf("Unknown model: %s. Available: %s", req.Model, strings.Join(LogicalModels, ", ")), "invalid_request_error", "model_not_found")
		g.recordRequest("", 400, time.Since(start))
		return
	}

	// Inject default max_tokens if the client omitted it. The default is
	// the smaller of: (profile's min context window / 2), or a positive
	// value from config.DEFAULT_MAX_TOKENS. A value of 0 means "never
	// default" — let the provider pick. We check req.MaxTokens (parsed)
	// since that also handles the Responses API's max_output_tokens.
	if req.MaxTokens == nil {
		if def := g.defaultMaxTokensForModel(req.Model); def > 0 {
			body = injectMaxTokens(body, def)
		}
	}

	sessionID := bodySessionID(body)

	tokens := estimateTokensFromBody(body)

	// A prompt larger than every reachable model's context window cannot be
	// served by any walk: the upstreams accept the connection and then produce
	// nothing until the attempt timeout fires, so the client spends the whole
	// interruption budget and gets an error anyway. Reject it up front and name
	// the largest window on offer. Endpoints with an unknown window count as
	// fitting (see contextFits), so this can only fire when every endpoint
	// advertises a window too small for the request.
	if fits, largest := g.router.ContextCapacity(req.Model, tokens); !fits {
		msg := fmt.Sprintf("Request is about %d tokens, which exceeds every %s model's context window (largest advertised: %d tokens). Reduce the conversation, or use a model whose window fits it.", tokens, req.Model, largest)
		writeAPIError(w, 400, msg, "invalid_request_error", "context_length_exceeded")
		g.recordRequest(req.Model, 400, time.Since(start))
		return
	}

	if req.Stream {
		g.handleStream(w, r, body, req, sessionID, tokens)
	} else {
		g.handleCompletion(w, r, body, req, sessionID, tokens)
	}
}

// requestBodyHeadroom is spare capacity in the request buffer. The gateway
// injects one short member (max_tokens) into bodies that omit it, and writing
// that member into the headroom avoids a second copy of the body.
const requestBodyHeadroom = 64

// readRequestBody reads the request body into a single buffer.
//
// When the client sent a Content-Length, the buffer is sized for it up front.
// io.ReadAll grows its buffer by doubling, so a 500 KB body costs about a
// megabyte of garbage -- and the gateway sees bodies that size on every
// request, from every client.
func readRequestBody(r *http.Request) ([]byte, error) {
	if r.ContentLength <= 0 {
		// Chunked or unknown length: nothing to size the buffer from.
		return io.ReadAll(r.Body)
	}
	buf := make([]byte, 0, r.ContentLength+1+requestBodyHeadroom)
	for {
		if len(buf) == cap(buf) {
			// Grow, keeping the length: the extra capacity is the room the
			// next Read fills.
			buf = append(buf, 0)[:len(buf)]
		}
		n, err := r.Body.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err != nil {
			if err == io.EOF {
				return buf, nil
			}
			return nil, err
		}
	}
}

// estimateTokens approximates the request context size in tokens from the
// prompt messages. We use the heuristic of ~2 characters per token (double the
// common ~4 chars/token estimate) to be conservative about size, since we don't
// have a model-specific tokenizer available here. This drives request timeouts.
func estimateTokens(req *ChatCompletionRequest) int {
	totalChars := 0
	for _, m := range req.Messages {
		totalChars += len(m.Content)
	}
	tokens := totalChars / 2
	if tokens < 1 {
		tokens = 1
	}
	return tokens
}

// estimateTokensFromBody approximates the request context size in tokens from
// the raw request bytes. It measures the "messages" value when the body has one
// and falls back to the whole body otherwise, then applies the same conservative
// two-characters-per-token ratio as estimateTokens. Only bytes are measured, so
// no message content is copied; the JSON structural overhead inside the span is
// counted too, which can only raise the estimate -- and with it the timeout --
// never shrink it below the text it encloses.
func estimateTokensFromBody(body []byte) int {
	chars := len(body)
	if obj, ok := scanJSONObject(body); ok {
		if span, found := findJSONMember(obj, "messages"); found {
			chars = span.End - span.Start
		}
	}
	tokens := chars / 2
	if tokens < 1 {
		tokens = 1
	}
	return tokens
}

// requestHasVision reports whether the raw request body contains image (vision)
// content, by looking for the OpenAI-style image part marker. This drives
// capability-aware model selection. We check for the canonical
// `"type":"image_url"` marker (not a bare "image_url" substring) so a text
// message that merely mentions the field is not mis-routed.
func requestHasVision(body []byte) bool {
	return bytes.Contains(body, []byte(`"type":"image_url"`))
}

// defaultMaxTokensForModel returns the output-token ceiling the gateway
// applies to requests that omit max_tokens. Returns 0 if the client should
// be left alone (no default configured, or explicit 0 = never default).
func (g *GatewayContext) defaultMaxTokensForModel(model string) int {
	prefs := g.config.Load().Preferences
	def := prefs.DefaultMaxTokensValue()
	if def < 0 {
		// auto: half the profile's advertised context window
		chain, ok := g.config.Load().Models[model]
		if !ok {
			return 0
		}
		var minCtx int
		for _, ep := range chain.Chain {
			w := ep.ContextWindow()
			if w <= 0 {
				continue
			}
			if minCtx == 0 || w < minCtx {
				minCtx = w
			}
		}
		if minCtx <= 0 {
			return 0
		}
		return minCtx / 2
	}
	return def
}

// injectMaxTokens sets max_tokens on the raw request body. It preserves all
// other fields and their ordering, and returns the original body unchanged
// on any parse failure (fail-open so a request is never dropped).
func injectMaxTokens(body []byte, maxTokens int) []byte {
	obj, ok := scanJSONObject(body)
	if !ok {
		return body
	}
	if _, found := findJSONMember(obj, "max_tokens"); found {
		return body
	}
	val, err := json.Marshal(maxTokens)
	if err != nil {
		return body
	}
	return insertJSONMemberReusing(body, obj.End, "max_tokens", val)
}

// appendAssistantMessage returns body with an assistant message appended to the
// messages array. It is used to resume a stream on the next model after the
// previous one failed mid-generation: the partial output (and any tool calls)
// already sent to the client is replayed so the new model continues rather than
// regenerating from scratch. On any parse failure it returns the original body
// unchanged (fail-open so a request is never dropped).
//
// Incomplete tool calls (those with no function name yet) are dropped: they
// represent deltas where only the id arrived but the name never did, and
// replaying them as `{"function":{"arguments":...}}` with no name would produce
// a malformed tool call that breaks the next model's parser.
func appendAssistantMessage(body []byte, content string, toolCalls []streamToolCall, reasoning string) []byte {
	obj, ok := scanJSONObject(body)
	if !ok {
		return body
	}
	msg := map[string]interface{}{
		"role":    "assistant",
		"content": content,
	}
	// Command Code's thinking models require the reasoning that produced an
	// assistant turn to be echoed back; without it the replayed turn is
	// rejected with "Missing required parameter: 'messages[N].reasoning_content'"
	// and the failover dies on arrival.
	if reasoning != "" {
		msg["reasoning_content"] = reasoning
	}
	if len(toolCalls) > 0 {
		atcs := make([]map[string]interface{}, 0, len(toolCalls))
		for _, tc := range toolCalls {
			// Skip incomplete tool calls: a name with no arguments (or no name
			// at all) produces an invalid tool call event. The streamer only
			// emits complete tool calls to the client, but the fallback
			// accumulator also holds partial deltas for replay. Replaying an
			// incomplete one would break the next model's parser.
			if tc.Name == "" {
				continue
			}
			m := map[string]interface{}{}
			if tc.ID != "" {
				m["id"] = tc.ID
			}
			if tc.Type != "" {
				m["type"] = tc.Type
			}
			fn := map[string]interface{}{
				"arguments": tc.Arguments,
			}
			if tc.Name != "" {
				fn["name"] = tc.Name
			}
			m["function"] = fn
			atcs = append(atcs, m)
		}
		if len(atcs) > 0 {
			msg["tool_calls"] = atcs
		}
	}
	msgJSON, err := json.Marshal(msg)
	if err != nil {
		return body
	}

	// The new message is spliced into the messages array in place: the
	// conversation is forwarded verbatim, and re-encoding it would copy
	// every message again for every failover.
	span, found := findJSONMember(obj, "messages")
	if !found {
		arr := make([]byte, 0, len(msgJSON)+2)
		arr = append(arr, '[')
		arr = append(arr, msgJSON...)
		arr = append(arr, ']')
		return insertJSONMember(body, obj.End, "messages", arr)
	}
	existing := body[span.Start:span.End]
	if len(existing) == 0 {
		return body
	}
	if existing[0] == 'n' {
		// A null messages array carried no messages, so it becomes the
		// one-message array.
		arr := make([]byte, 0, len(msgJSON)+2)
		arr = append(arr, '[')
		arr = append(arr, msgJSON...)
		arr = append(arr, ']')
		return replaceJSONValue(body, span, arr)
	}
	if existing[0] != '[' {
		// Not an array: the old decoder rejected it too, and the body is
		// forwarded unchanged.
		return body
	}
	closing := span.End - 1
	empty := skipJSONSpace(existing[1:len(existing)-1], 0) == len(existing)-2
	out := make([]byte, 0, len(body)+len(msgJSON)+1)
	out = append(out, body[:closing]...)
	if !empty {
		out = append(out, ',')
	}
	out = append(out, msgJSON...)
	out = append(out, body[closing:]...)
	return out
}

// isClientDisconnect reports whether err is caused by the client closing the
// connection (not an upstream/server fault), so we don't cool down a healthy
// model or retry a request nobody is listening for.
func isClientDisconnect(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
		return true
	}
	msg := err.Error()
	for _, s := range []string{"broken pipe", "connection reset by peer", "use of closed network connection", "client disconnected", "context canceled"} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

// isHopByHopHeader reports whether an HTTP header is hop-by-hop and must not be
// forwarded to the client (or would conflict with the ResponseWriter's own
// framing).
func isHopByHopHeader(h string) bool {
	switch strings.ToLower(h) {
	case "connection", "transfer-encoding", "content-length", "content-encoding",
		"trailer", "upgrade", "keep-alive", "proxy-connection":
		return true
	}
	return false
}

// extractCompletionTokens reads the usage field from a non-streaming response body.
func extractCompletionTokens(body []byte) int {
	var out struct {
		Usage *struct {
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(body, &out) == nil && out.Usage != nil {
		return out.Usage.CompletionTokens
	}
	return 0
}

// requestTimeout returns a timeout that scales with the request context size:
// maxRequestAttemptTimeout is the largest connection/first-output budget one
// upstream attempt may receive. It is deliberately five seconds shorter than
// maxSessionInterruption: even when the largest attempt fails at the very end
// of its budget, the fallback walk still has time to try another endpoint
// instead of consuming the client's whole interruption allowance in one call.
//
// A context-size timeout must never be allowed to grow past this ceiling. A
// 500k-token prompt used to produce a 55s attempt timeout, which by itself was
// longer than the maximum interruption the client was promised.
const maxRequestAttemptTimeout = maxSessionInterruption - 5*time.Second

// maxLargeContextAttemptTimeout is the ceiling for a prompt so large that
// prefill cannot finish inside maxSessionInterruption. Measured 2026-11-06: a
// ~350k-token prompt was killed at 20-30s on every provider (gemini, Command
// Code, kilocode), the fallback budget expired with only one real attempt, and
// the client got a 503. A large-context attempt may spend up to this ceiling;
// normal requests stay on maxRequestAttemptTimeout.
const maxLargeContextAttemptTimeout = 5 * time.Minute

// largeContextTokens is the prompt size above which a prefill no longer fits
// in maxSessionInterruption on typical upstreams. Below it the 30s contract is
// kept exactly as it was.
const largeContextTokens = 50_000

// maxLargeContextSessionBudget bounds the whole fallback walk for a large
// context. It allows one size-derived attempt plus a fallback (2 x the attempt
// timeout), capped well below the server's write timeout.
const maxLargeContextSessionBudget = 8 * time.Minute

// prefillKeepalive is how often an attempt waiting for its first token writes
// an SSE comment to the client. It must stay comfortably below the 30s
// low-speed timeout clients such as maki apply to a stream.
const prefillKeepalive = 10 * time.Second

// requestAttemptTimeout is the per-attempt budget one request may use. Small
// prompts keep the 30s interruption contract via requestTimeout. A large
// context gets a size-derived budget long enough for prefill: the 30s window
// plus 2s per 10k tokens above the threshold, capped at
// maxLargeContextAttemptTimeout.
func requestAttemptTimeout(tokens int) time.Duration {
	if tokens < largeContextTokens {
		return requestTimeout(tokens)
	}
	extra := (tokens - largeContextTokens + 9999) / 10000
	timeout := maxSessionInterruption + time.Duration(extra)*2*time.Second
	if timeout > maxLargeContextAttemptTimeout {
		return maxLargeContextAttemptTimeout
	}
	return timeout
}

// attemptCeiling is the hard upper bound on a single attempt for this request.
// It is the interruption contract for a normal prompt and the large-context
// prefill ceiling above the threshold.
func attemptCeiling(tokens int) time.Duration {
	if tokens >= largeContextTokens {
		return maxLargeContextAttemptTimeout
	}
	return maxSessionInterruption
}

// maxCooldownGrace bounds how far past its nominal interruption budget a
// STREAMING request may wait for a short cooldown to expire. Free-tier 429s
// clear in tens of seconds; with the SSE idle keepalive the client stays
// connected, so waiting beats a 503. The grace is a per-request total, not
// a per-wait one, so a chain of cooldowns cannot hold a client indefinitely.
//
// The escalation curve means a 429 at errorCount=3 already sits at 120s
// (plus jitter ~150s) and timeouts at errorCount=2 hit 240s. The grace must
// exceed those or concurrent rate-limiting across every provider in a chain
// forces an immediate 503 even though endpoints recover within minutes.
const maxCooldownGrace = 5 * time.Minute

// cooldownRetryMargin is added to the extended budget when a wait is granted,
// so the attempt after the wait has room to run instead of dying in
// attemptTimeout with a zero budget.
const cooldownRetryMargin = 10 * time.Second

// requestTimeout returns a timeout that scales with the request context size:
// 5s for up to 1000 tokens, plus 1s for each additional 10000 tokens (ceil
// division), capped at maxRequestAttemptTimeout.
//
// The cap is part of the timeout calculation, not a separate transport limit:
// a larger prompt still gets a larger allowance up to the cap, but no single
// attempt may consume the complete 30s interruption budget. The fallback
// walk clamps each later attempt to the budget that is actually left.
func requestTimeout(tokens int) time.Duration {
	const base = 5 * time.Second
	if tokens <= 1000 {
		return base
	}
	extra := (tokens - 1000 + 9999) / 10000 // ceil division, 1s per extra 10k tokens
	timeout := base + time.Duration(extra)*time.Second
	if timeout > maxRequestAttemptTimeout {
		return maxRequestAttemptTimeout
	}
	return timeout
}

// maxFallbackWallClock bounds the total time a single request may spend
// walking its chain, independent of how many endpoints the chain contains.
//
// The per-attempt loop is bounded by maxAttempts = chainLen*3+1, which for the
// shipped config is 82 (smart), 145 (work), 115 (large). Combined with a 5s
// per-attempt timeout for a small request, that is a theoretical 7 minutes of
// retrying before a client sees anything. Measured on 2026-09-29: a 4-token
// `smart` request whose providers were all timing out took 62.6s, walking 20+
// endpoints at 5s apiece. The client just sees a hung request.
//
// Cooldowns normally mask this — a timing-out endpoint is skipped on the next
// request — but the very first request after a restart or a bulk cooldown
// clear pays the full walk, which is exactly when a user is watching.
//
// Attempts are also skipped entirely once this budget is spent, so the
// fallback still degrades gracefully; it just stops grinding.
const maxFallbackWallClock = maxSessionInterruption

// fallbackBudget returns the wall-clock ceiling for one request's fallback
// walk, scaled to the size of the request.
//
// The 45s ceiling above is the worst case, appropriate for a large-context
// request where each attempt legitimately gets a 17s+ per-attempt timeout. A
// small request is different: requestTimeout() gives it only 5s per attempt, so
// walking a long chain is 5s of *dead time* per endpoint. That is the case that
// was measured at 62.6s (4-token `smart` request, 20+ nvidia endpoints) and
// then 22.9s after the flat bound was added. For a small request 22.9s is still
// a user staring at a spinner, and it buys very little: the endpoints that
// matter for a short prompt are near the head of the chain.
//
// So scale the budget to what the request can actually justify. A small
// request gets a short one, and because the per-attempt timeout is also small,
// the walk still covers many endpoints — just not dozens.
//
// The budget always allows at least two full attempts where that fits inside
// the ceiling, so a single transient failure never ends a request. It is
// clamped to maxFallbackWallClock: for a very large context a single attempt
// can already approach 45s on its own, and letting 2*timeout through would put
// the effective ceiling back at minutes — the exact failure the ceiling exists
// to prevent.
func fallbackBudget(timeout time.Duration) time.Duration {
	// A timeout above the normal per-attempt ceiling can only come from a
	// large-context request. The 30s interruption budget does not fit one
	// prefill, let alone a fallback, so scale the wall clock to the attempt:
	// one full attempt plus a second one, capped.
	if timeout > maxRequestAttemptTimeout {
		budget := 2*timeout + 10*time.Second
		if budget > maxLargeContextSessionBudget {
			budget = maxLargeContextSessionBudget
		}
		return budget
	}
	budget := maxFallbackWallClock
	switch {
	case timeout <= 5*time.Second:
		// Small request: 12s buys ~2 attempts at 5s plus the fast successes
		// that usually come back in well under a second.
		budget = 12 * time.Second
	case timeout <= 8*time.Second:
		budget = 20 * time.Second
	}
	if min := 2 * timeout; budget < min && min <= maxFallbackWallClock {
		budget = min
	}
	return budget
}

// budgetState tracks a request's fallback walk against its wall-clock budget.
//
// Every fallback loop in the gateway uses this rather than repeating
// `attempts > 0 && time.Since(start) > budget`. The duplication is not
// cosmetic: when the budget was first added to the chat path, the two
// Responses loops in responses_api.go were simply missed, and they happily
// held a client open for 2m30s (measured 2026-09-29) while the chat path was
// capped at 12s for a small request. Copy-paste across a fourth and fifth
// loop is exactly how that happened, so the check lives here once and each
// loop constructs a state and asks it a question.
//
// It also owns the attempt counter, so `attempts` and the budget check can
// never disagree about how many attempts have been made.
type budgetState struct {
	start     time.Time
	budget    time.Duration
	attempts  int
	exhausted bool
	// lastProgress starts at the request start and moves forward every time
	// output reaches the client. Before the first output it is the start of
	// the interruption; after the first output it is the start of the current
	// gap. A successful long generation that then fails mid-stream is
	// therefore still allowed a full failover budget for the RESUME, while the
	// time it spent producing output is not counted as interruption.
	lastProgress time.Time
	// cooldownGrace is the total extra wall clock this request may spend
	// waiting out short cooldowns beyond its nominal budget. It is non-zero
	// only for streaming requests (see maxCooldownGrace): a non-streaming
	// client cannot be kept alive during the wait.
	cooldownGrace time.Duration
}

// newBudgetState starts a budget for one request's fallback walk. timeout is
// the per-attempt timeout; the budget is scaled from it by fallbackBudget.
func newBudgetState(start time.Time, timeout time.Duration) *budgetState {
	return &budgetState{start: start, budget: fallbackBudget(timeout), lastProgress: start}
}

// next records that another attempt is about to be made.
func (b *budgetState) next() { b.attempts++ }

// markProgress records that output reached the client, which starts a new
// interruption window. The fallback loops call it from the streaming write
// path, so a long generation is not charged against the resume budget.
func (b *budgetState) markProgress() { b.lastProgress = time.Now() }

// exhausted reports whether the walk should stop. The first attempt is always
// allowed, so a request is never failed before it has been tried once.
func (b *budgetState) exhaustedNow() bool {
	if b.attempts > 0 && b.elapsedSinceProgress() > b.budget {
		b.exhausted = true
		return true
	}
	return false
}

// elapsed is the wall-clock time spent so far, for logging.
func (b *budgetState) elapsed() time.Duration { return time.Since(b.start) }

// elapsedSinceProgress is the length of the current interruption: how long the
// client has now been without new output. It is the interval the 30s contract
// bounds.
func (b *budgetState) elapsedSinceProgress() time.Duration {
	return time.Since(b.lastProgress)
}

// remaining is the wall-clock time this request's fallback walk has left in
// the current interruption window before the budget forces a 503. It goes
// negative once the budget is spent, which is exactly what the cycle-back
// waiter compares against: a wait that outlasts the remaining budget cannot
// help, because the loop re-checks the budget the instant the wait ends.
func (b *budgetState) remaining() time.Duration {
	return b.budget - b.elapsedSinceProgress()
}

// attemptTimeout returns the timeout ONE upstream attempt may use. It is the
// smaller of the request's size-derived allowance and the interruption budget
// that is left, so a first long attempt does not let a second long attempt run
// and put a double-length interruption in front of a client.
//
// A non-positive result means there is no budget left; the caller must give up
// now rather than start an attempt whose promised bound is already spent.
func (b *budgetState) attemptTimeout(preferred time.Duration) time.Duration {
	if preferred <= 0 {
		return 0
	}
	remaining := b.remaining()
	if remaining <= 0 {
		return 0
	}
	// The FIRST attempt may not spend the entire interruption budget. A
	// Command Code attempt is allowed its full `max_interruption` (30s), which
	// equalled the whole budget: when it timed out the walk had 0s left and the
	// client got a 503 with every other provider untried. Measured 2026-11-04,
	// every ~2 minutes: "budget exhausted after 1 attempts in 30.001s" while
	// healthy providers sat further down the chain. Reserve a third of the
	// budget for one fallback; later attempts may use whatever is left.
	if b.attempts <= 1 && b.budget > 0 {
		if limit := b.budget - b.budget/3; remaining > limit {
			remaining = limit
		}
	}
	if preferred > remaining {
		return remaining
	}
	return preferred
}

// cycleBackSleep returns how long the cycle-back waiter may sleep, and false
// when the request must give up NOW instead of waiting.
//
// The sleep is capped at the provider's own interruption ceiling (30s by
// default), so a long cooldown cannot hold a request open indefinitely. The
// cap is not the whole story: a cooldown that outlasts the budget the request
// has left is pure latency, because the loop re-checks the budget when the
// sleep ends and returns the 503 the budget was going to force anyway. That
// comparison uses the REAL cooldown, not the capped sleep: waiting 30s of a
// 16-minute cooldown would otherwise repeat until the budget ran out.
//
// STREAMING callers may grant a bounded grace (walk.cooldownGrace) for a
// cooldown that is longer than the nominal budget but still short. Free-tier
// 429s clear in 30-90s, and a live client that is kept alive with SSE comments
// prefers a 30s wait to a 503. The grace is charged against a per-request
// total, so a chain of waits cannot hold the client indefinitely. Non-streaming
// paths leave the grace at zero: they cannot send keepalives, so a silent wait
// is worse than a fast error.
//
// Measured on 2026-11-07: the dominant 503 was
// "cycle-back wait 31.352s outlasts the remaining fallback budget 20s" while
// nvidia/gemini 429s had 25-55s left. Those are exactly the waits the grace
// exists for.
func cycleBackSleep(wait time.Duration, walk *budgetState, ceiling time.Duration) (time.Duration, bool) {
	if ceiling <= 0 {
		ceiling = maxSessionInterruption
	}
	if ceiling > maxSessionInterruption {
		ceiling = maxSessionInterruption
	}
	if wait <= 0 {
		return 0, false
	}
	if remaining := walk.remaining(); wait > remaining {
		// The cooldown outlasts the nominal budget. Allow it only when the
		// request has grace left and the overrun fits that grace.
		extra := wait - remaining
		if extra > walk.cooldownGrace {
			return 0, false
		}
		walk.cooldownGrace -= extra
		// Extend the walk too, or the exhaustion check fires the instant the
		// sleep ends and returns the same 503 a little later. The margin gives
		// the retry that follows the wait somewhere to run.
		walk.budget += extra + cooldownRetryMargin
	}
	sleep := minDuration(wait, ceiling)
	// Full jitter on wake: sessions waiting on the same cooldown still
	// wake at slightly different moments so they do not re-hit the provider
	// in lockstep. The 0..25% haircut (hostname independence) shaves at most
	// a quarter of the cooldown window off the sleep; SelectEndpoint is
	// re-evaluated afterwards, so a short sleep just retries sooner.
	if sleep > 0 {
		jitter := sleep / 4
		if jitter > 0 {
			sleep -= time.Duration(rand.Int64N(int64(jitter)))
		}
	}
	return sleep, true
}

// isRetryableForChain classifies whether a failed upstream attempt warrants
// retrying on the next chain entry. 429/5xx/timeouts and protocol/quota
// refusals are (the refusal is endpoint-specific and the other endpoint may
// still answer). 400/401/403/404 are not: the request is unacceptable or the
// endpoint is misconfigured, so an immediate retry of the next entry is fair
// at most once before surfacing.
func isRetryableForChain(statusCode int, body string) bool {
	if statusCode == 0 {
		return true
	}
	if statusCode == 429 {
		return true
	}
	if statusCode >= 500 && statusCode <= 599 {
		return true
	}
	if isProtocolUnsupported(statusCode, body) {
		return true
	}
	if isQuotaRefusal(statusCode, body) {
		return true
	}
	return false
}

// failoverReasonOf classifies a failed attempt into a FailoverReason.
// It inspects the error, HTTP status code, and response body to determine
// why the fallback chain advanced past an endpoint. This classification
// powers the airouter_failovers_total_by_endpoint metric so operators can
// see "which endpoints are failing and WHY" without log grepping.
func failoverReasonOf(err error, statusCode int, body string) FailoverReason {
	// Client disconnect is not an upstream failure.
	if errors.Is(err, context.Canceled) {
		return FailoverTransport
	}

	// Proxy errors: transport-layer issues with a proxy in the path.
	var pErr *ProxyError
	if errors.As(err, &pErr) {
		if pErr.MidStream {
			// Mid-stream proxy failure: the proxy died after content flowed.
			return FailoverSSEParse
		}
		return FailoverTransport
	}

	// Provider errors: endpoint failures wrapped by the gateway.
	var provErr *ProviderError
	if errors.As(err, &provErr) {
		// Idle timeout during streaming (no data for maxIdle window).
		if errors.Is(err, errStreamIdle) || errors.Is(err, context.DeadlineExceeded) {
			return FailoverIdleTimeout
		}

		// HTTP status-based classification takes precedence when available.
		if statusCode != 0 {
			switch {
			case statusCode == 429:
				return FailoverHTTP429
			case statusCode >= 500 && statusCode <= 599:
				return FailoverHTTP5xx
			case statusCode >= 400 && statusCode < 500:
				// 429 already handled above; 400/401/403/404 etc.
				return FailoverHTTP4xx
			}
		}

		// Body-based classification for 200 OK with error payloads (SSE error events).
		if statusCode == 200 && len(body) > 0 {
			if isQuotaRefusal(statusCode, body) {
				return FailoverHTTP429
			}
			if isProtocolUnsupported(statusCode, body) {
				return FailoverProtocol
			}
			if !isValidCompletion(body) {
				return FailoverParse
			}
			// SSE error events with 200 status but error payload.
			var sseErr *SSEError
			if errors.As(err, &sseErr) {
				return FailoverSSEParse
			}
		}

		// Truncation: body exceeded maxUpstreamBodyBytes.
		if len(body) > maxUpstreamBodyBytes {
			return FailoverTruncation
		}

		// Transport-level errors (dial, TLS, EOF) wrapped in ProviderError.Err.
		if provErr.Err != nil {
			var netErr net.Error
			if errors.As(provErr.Err, &netErr) && (netErr.Timeout() || netErr.Temporary()) {
				return FailoverTransport
			}
			return FailoverTransport
		}

		return FailoverUnknown
	}

	// SSE parse errors directly (not wrapped in ProviderError).
	var sseErr *SSEError
	if errors.As(err, &sseErr) {
		return FailoverSSEParse
	}

	// Idle timeout not wrapped in ProviderError.
	if errors.Is(err, errStreamIdle) {
		return FailoverIdleTimeout
	}

	// Pure HTTP status codes without an error value.
	if statusCode != 0 {
		switch {
		case statusCode == 429:
			return FailoverHTTP429
		case statusCode >= 500 && statusCode <= 599:
			return FailoverHTTP5xx
		case statusCode >= 400 && statusCode < 500:
			return FailoverHTTP4xx
		}
	}

	// Body-based classification for 200 OK with error payloads (SSE error events).
	// Network-level failures that arrive bare (no ProviderError wrapper, no status
	// code) are connection-level dropouts, not application-level refusals.
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return FailoverIdleTimeout
		}
		return FailoverTransport
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return FailoverTransport
	}

	return FailoverUnknown
}

// isValidCompletion does a quick check if body parses as a valid completion.
func isValidCompletion(body string) bool {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &obj); err != nil {
		return false
	}
	// Minimal shape: choices array or object with id/model.
	_, hasChoices := obj["choices"]
	_, hasID := obj["id"]
	return hasChoices || hasID
}

const interAttemptBackoff = 250 * time.Millisecond

// interAttemptWait pauses the request's fallback walk by a small jittered
// duration before advancing to the next chain entry. It reuses
// cycleBackSleep's remaining-budget check so a pause never outlasts the walk.
func (g *GatewayContext) interAttemptWait(walk *budgetState, ceiling time.Duration, ctx context.Context, statusCode int) {
	base := interAttemptBackoff
	if statusCode == 429 {
		// Rate limits always signal "wait longer": give the provider a
		// generous jittered pause (double the baseline) so the next attempt
		// doesn't re-trigger the same throttling limit immediately.
		base = interAttemptBackoff * 2
	}
	wait := base + time.Duration(rand.Int64N(int64(interAttemptBackoff/4)))
	sleep, ok := cycleBackSleep(wait, walk, ceiling)
	if !ok || sleep <= 0 {
		return
	}
	timer := time.NewTimer(sleep)
	select {
	case <-ctx.Done():
		timer.Stop()
	case <-timer.C:
	}
}

func (g *GatewayContext) handleCompletion(w http.ResponseWriter, r *http.Request, body []byte, req *ChatCompletionRequest, sessionID string, tokens int) {
	start := time.Now()
	ctx := r.Context()
	timeout := requestAttemptTimeout(tokens)
	// Wall-clock budget for this request's fallback walk. Shared by all four
	// fallback loops so none can ship without the bound.
	walk := newBudgetState(start, timeout)
	chainLen := g.router.ChainLength(req.Model)
	maxAttempts := chainLen*3 + 1
	if maxAttempts <= 1 {
		maxAttempts = 1
	}

	// tried tracks endpoints that have failed in THIS request's fallback loop.
	// It is local to this goroutine so concurrent requests with the same
	// session ID don't interfere with each other's endpoint selection.
	tried := map[string]bool{}
	// protocolFlips bounds protocol switching to ONE flip per endpoint per
	// request. Without it, an endpoint that refuses both shapes would bounce
	// between them forever inside the fallback budget.
	protocolFlips := map[string]bool{}
	nonRetryableAdvanced := false

	// The session is inflight for the lifetime of the request:
	// the dashboard counts the sessions each model is serving
	// right now, and a request walking its fallback chain is
	// still being served by its model. The deferred untrack
	// covers every exit path below — success, upstream error,
	// client disconnect, budget exhaustion — so a session can
	// never linger in the inflight set after its request is
	if g.router.SessionRetryBudgetExhausted(sessionID) {
		if g.router.MigrateSessionOnBudgetExhaustion(sessionID, req.Model) {
			// Session switched to an alternate chain; retry budget reset inside migration.
			// Re-key the inflight tracker under the chain actually serving the session,
			// so the dashboard groups it under the correct logical profile instead of
			// the client-requested one (which would show impossible pairs like
			// smart + gemini-flash-lite-latest).
			g.inflight.UpdateServingModel(sessionID, g.router.ServingChain(sessionID))
			log.Printf("[debug] session=%s model=%s -> session retry budget exhausted; migrated to alternate chain", sessionID, req.Model)
		} else {
			log.Printf("[debug] session=%s model=%s -> session retry budget exhausted; returning 200 degraded", sessionID, req.Model)
			if g.metrics != nil {
				g.metrics.SessionRetryBudgetExhausted()
			}
			g.writeDegradedCompletion(w, sessionID)
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
	}
	g.router.IncrementSessionRetry(sessionID)
	servingModel := g.router.ServingChain(sessionID)
	if servingModel == "" {
		servingModel = req.Model
	}
	g.inflight.Track(sessionID, servingModel, "")
	defer g.inflight.Untrack(sessionID)

	for {
		iterationStart := time.Now()
		if ctx.Err() != nil {
			// Client disconnected or request context expired: nothing can be
			// delivered, so record a 499 (matching the streaming path) instead
			// of a 503 that would look like a server-side outage.
			g.recordRequest(req.Model, 499, time.Since(start))
			return
		}
		// Wall-clock guard: stop grinding through the chain once this request
		// has spent its whole fallback budget, so a client never waits
		// minutes on a chain of failing providers.
		if walk.exhaustedNow() {
			log.Printf("[debug] session=%s model=%s -> fallback budget exhausted after %d attempts in %v (budget %v)", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond), walk.budget)
			g.writeDegradedCompletion(w, sessionID)
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		if walk.attempts >= maxAttempts {
			if requestHasVision(body) {
				state, _ := g.router.VisionChainStatus(req.Model, sessionID)
				switch state {
				case VisionUnsupported:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(200)
					json.NewEncoder(w).Encode(visionRejectionReply(req.Model, "Vision not supported"))
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				case VisionUnavailable:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(200)
					json.NewEncoder(w).Encode(visionRejectionReply(req.Model, "Vision currently not available"))
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				}
			}
			log.Printf("[debug] session=%s model=%s -> fallback attempt limit (%d) reached in %v; returning 200 degraded", sessionID, req.Model, maxAttempts, walk.elapsed().Round(time.Millisecond))
			g.writeDegradedCompletion(w, sessionID)
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		if walk.attempts > 0 && g.metrics != nil {
			g.metrics.FallbackChainTransition(time.Since(iterationStart))
		}
		walk.next()

		ep, wait := g.router.SelectEndpointForTokens(req.Model, sessionID, requestHasVision(body), tried, tokens)
		if ep == nil {
			requireVision := requestHasVision(body)
			if requireVision {
				state, _ := g.router.VisionChainStatus(req.Model, sessionID)
				switch state {
				case VisionUnsupported:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(200)
					json.NewEncoder(w).Encode(visionRejectionReply(req.Model, "Vision not supported"))
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				case VisionUnavailable:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(200)
					json.NewEncoder(w).Encode(visionRejectionReply(req.Model, "Vision currently not available"))
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				}
			}
			// Every endpoint in the chain is on cooldown (or otherwise
			// ineligible). Wait out the SHORTEST remaining cooldown and
			// cycle back: SelectEndpoint restarts its walk at the head of
			// the chain, so the last model in the chain leads back to the
			// first, and a model that recovers mid-request gives this
			// request another chance instead of a guaranteed 503. The
			// wait is capped at the provider's own interruption
			// ceiling, and the loop stays bounded by the wall-clock
			// budget and the attempts counter above, so this cannot
			// spin forever. A zero wait means no cooldown is pending
			// anywhere in the chain; there is nothing to wait for, so
			// fail fast.
			if wait > 0 {
				sleep, ok := cycleBackSleep(wait, walk, g.router.MaxInterruptionFor(req.Model))
				if !ok {
					log.Printf("[debug] session=%s model=%s -> cycle-back wait %v outlasts the remaining fallback budget %v; returning 200 degraded", sessionID, req.Model, wait.Round(time.Millisecond), walk.remaining().Round(time.Millisecond))
					g.writeDegradedCompletion(w, sessionID)
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				}
				timer := time.NewTimer(sleep)
				select {
				case <-ctx.Done():
					timer.Stop()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(200)
					json.NewEncoder(w).Encode(map[string]any{
						"choices": []any{
							map[string]any{
								"message": map[string]any{
									"role":    "assistant",
									"content": "Request was cancelled. Please try again.",
								},
								"finish_reason": "stop",
							},
						},
					})
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				case <-timer.C:
				}
				continue
			}
			log.Printf("[debug] session=%s model=%s -> no usable endpoint after %d attempts in %v (budget %v); returning 200 degraded", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond), walk.budget)
			g.writeDegradedCompletion(w, sessionID)
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}

		// Which upstream endpoint is generating for this
		// session right now. A mid-request fallback moves the
		// session to the next endpoint in the chain, and the
		// dashboard should show where it is being served now,
		// not where it started. Re-key under the serving chain so
		// cross-chain failover never appears as an impossible model/endpoint pair.
		g.inflight.UpdateEndpoint(sessionID, ep.Key())
		g.inflight.UpdateServingModel(sessionID, g.router.ServingChain(sessionID))

		// The provider's own interruption ceiling bounds how much silence
		// this endpoint may put in front of the client. It is the smaller of
		// the ceiling and what the fallback walk has left, so a provider
		// configured for a short window (a local endpoint that answers in
		// milliseconds) does not hold a client open for 30s on its cooldown.
		perAttemptBase := timeout
		if g.proxy.effectiveProtocol(ep) == protocolCommandCode && g.providerMaxInterruption(ep.Provider) > perAttemptBase {
			perAttemptBase = g.providerMaxInterruption(ep.Provider)
		}
		// Adaptive timeout: if we have recent latency samples for this endpoint,
		// adjust the per-attempt base timeout to be at least 2x the recent
		// average latency (with a floor of the configured base). This prevents
		// slow endpoints from being cut off prematurely and fast endpoints from
		// holding the client open unnecessarily.
		if avgLat := g.router.AvgLatency(*ep); avgLat > 0 {
			adaptive := avgLat * 2
			if adaptive > perAttemptBase {
				perAttemptBase = adaptive
			}
		}
		attemptTimeout := walk.attemptTimeout(minDuration(perAttemptBase, attemptCeiling(tokens)))
		if attemptTimeout <= 0 {
			log.Printf("[debug] session=%s model=%s -> fallback budget exhausted before attempt %d in %v (budget %v)", sessionID, req.Model, walk.attempts+1, walk.elapsed().Round(time.Millisecond), walk.budget)
			g.writeDegradedCompletion(w, sessionID)
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		reqCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		start := time.Now()
		log.Printf("[debug] session=%s model=%s -> request -> %s/%s (timeout=%v, ~%d tokens)", sessionID, req.Model, ep.Provider, ep.Model, attemptTimeout, tokens)
		// attemptStart times this single upstream call, distinct from the
		// request-level `start` above. Shadowing it would silently turn every
		// time.Since(start) below into a per-attempt measurement, which is how
		// the request-level latency metric would stop meaning request latency.
		attemptStart := time.Now()
		// For proxied endpoints, retry with different proxies before giving up
		// on the endpoint. A proxy transport/dial failure is a proxy problem,
		// not an endpoint problem, so the endpoint must not be cooled down;
		// only the proxy is. proxyTries is the maximum number of different
		// proxies to try: the endpoint's own proxy value, or its provider's when
		// the endpoint does not set one (0 from both = direct connection). Even
		// a direct connection gets one attempt.
		var lastErr error
		var resp *http.Response
		gotResp := false
		var fwdCancel context.CancelFunc = func() {}
		maxProxyTries := g.proxy.proxyTries(ep)
		if maxProxyTries <= 0 {
			maxProxyTries = 1
		}
		var usedProxy bool
		for proxyTry := 0; proxyTry < maxProxyTries; proxyTry++ {
			r, fc, err := g.proxy.Forward(reqCtx, body, *ep, sessionID)
			fwdCancel = fc
			if err != nil {
				if errors.Is(err, ErrUpstreamSaturated) {
					cancel()
					fwdCancel()
					// Upstream saturated on this endpoint: mark it tried and fall
					// back to the next model in the chain instead of returning 503.
					lastErr = err
					break
				}
				var pErr *ProxyError
				if errors.As(err, &pErr) {
					// Proxy failure: mark the proxy down and try again with a
					// different proxy on the same endpoint. A nil-Proxy error is a
					// mandatory-proxy refusal with no proxy in the path: there is
					// nothing to mark down, and the attempt still belongs to the
					// proxy configuration rather than to the endpoint.
					usedProxy = true
					if url := pErr.ProxyURL(); url != "" {
						g.proxy.MarkProxyDown(url, proxyCooldown)
					}
					fwdCancel()
					lastErr = err
					continue
				}
				// Non-proxy error: endpoint failure.
				fwdCancel()
				lastErr = err
				break
			}
			resp = r
			gotResp = true
			usedProxy = g.proxy.proxyTries(ep) > 0
			break
		}
		if !gotResp {
			cancel()
			fwdCancel()
			g.recordAttempt(ep, time.Since(attemptStart), false)
			var pErr *ProxyError
			if !errors.As(lastErr, &pErr) && errors.Is(lastErr, context.Canceled) {
				// The client's own request context died. That is the one error
				// that genuinely means the client went away: the request
				// context is cancelled by the client's http.Request when its
				// connection closes, and nothing else in this codebase
				// cancels it. Every other transport failure -- a proxied
				// attempt returns a *ProxyError (excluded above), a direct
				// attempt returns a *ProviderError wrapping the upstream's
				// TLS reset, EOF, or refused dial -- is an UPSTREAM fault and
				// falls through to cooldown + continue.
				//
				// This used to be a string match over err.Error() for
				// "connection reset by peer", which caught the upstream's TLS
				// reset just as often as the client's: the reset lands on the
				// leg between the gateway and the origin, and its text is
				// identical to a client hangup. The handler then returned 499
				// and stopped, so the request never failed over. Measured live
				// 2026-10-30 against a self-signed TLS backend that hijacks and
				// closes immediately: the client saw 499 "Client disconnected"
				// instead of the healthy fallback answer.
				writeAPIError(w, 499, "Client disconnected", "server_error", "client_disconnected")
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
			tried[ep.Key()] = true
			g.recordFallback(ep, lastErr, 0, lastErr.Error(), usedProxy)
			isSaturated := errors.Is(lastErr, ErrUpstreamSaturated)
			if !errors.As(lastErr, &pErr) && !isSaturated {
				// Only cool down the endpoint for non-proxy errors.
				// Upstream saturation is a gateway-wide concurrency limit, not an
				// endpoint fault: cooling the endpoint would wrongly remove a
				// healthy model from rotation (and could cascade into 503s).
				if g.testCooldown > 0 {
					// In test mode the caller-specified duration wins and the
					// real escalation ladder is skipped (see
					// ApplyCooldownWithDuration): ApplyCooldownFromErrorForSession
					// would compute a 30s×2^n cooldown and overwrite the test
					// duration, parking the endpoint for the rest of the run.
					g.router.ApplyCooldownWithDuration(ep, 0, lastErr.Error(), sessionID, g.testCooldown)
				} else {
					g.router.ApplyCooldownFromErrorForSession(ep, lastErr, sessionID)
				}
			}
			if !isSaturated {
				g.skipSameHostOnTransportFailure(ep, lastErr, tried)
			}
			g.recordCooldown()
			continue
		}
		if resp.StatusCode != 200 {
			respBody, _ := readUpstreamErrorBody(resp)
			cancel()
			fwdCancel()

			// Command Code error statuses are remapped to the
			// OpenAI-equivalent the client and the cooldown
			// classifier expect: 402 payment-required is a rate
			// limit, 5xx is a retryable upstream error, and an
			// unlisted status becomes a 502 rather than a generic
			// failure.
			if ep.UpstreamProtocol() == protocolCommandCode {
				if mapped := ccMapError(resp.StatusCode, respBody); mapped != nil {
					resp.StatusCode = mapped.StatusCode
					respBody = mapped.Body
				}
			}
			// Treat LB health check / maintenance responses as transient transport
			// failures so they trigger fallback without penalizing the endpoint.
			if isLBHealthCheckResponse(resp.StatusCode, resp.Header, respBody) {
				resp.StatusCode = 0 // Treat as transport failure
			}

			// "This model does not support this protocol" is a statement about
			// the PROTOCOL, not about the endpoint's health: the same catalog
			// holds chat-only and responses-only models side by side. Measured
			// live 2026-10-02 against opencode.ai with one key:
			//
			//	muse-spark-1.3-contributor-free  chat 400 -> /responses 200
			//	big-pickle                       chat 200 -> /responses 400
			//
			// So the refusal means "use the other shape", and the endpoint keeps
			// serving. Cooling it down would park a working model for a day.
			// Only once BOTH shapes have refused is the endpoint genuinely
			// unusable, and that falls through to the long cooldown below.
			if isProtocolUnsupported(resp.StatusCode, string(respBody)) {
				key := ep.Key()
				if !protocolFlips[key] {
					protocolFlips[key] = true
					flip := protocolResponses
					if g.proxy.effectiveProtocol(ep) == protocolResponses {
						flip = protocolChatCompletions
					}
					log.Printf("[debug] session=%s model=%s -> %s/%s refuses this protocol; "+
						"retrying the same endpoint over %s and remembering it",
						sessionID, req.Model, ep.Provider, ep.Model, flip)
					g.router.LearnProtocol(ep, flip)
					continue
				}
			}

			g.recordAttempt(ep, time.Since(attemptStart), false)
			tried[ep.Key()] = true
			g.recordFallback(ep, nil, resp.StatusCode, string(respBody), usedProxy)
			if g.testCooldown > 0 {
				// In test mode the caller-specified duration wins and the real
				// escalation ladder is skipped (see ApplyCooldownWithDuration):
				// ApplyCooldownForSession would compute a 30s×2^n cooldown and
				// overwrite the test duration, parking the endpoint for the rest
				// of the run.
				g.router.ApplyCooldownWithDuration(ep, resp.StatusCode, string(respBody), sessionID, g.testCooldown)
			} else {
				g.router.ApplyCooldownForSession(ep, resp.StatusCode, string(respBody), sessionID, ParseRetryAfter(resp.Header.Get("Retry-After")))
			}
			g.recordCooldown()
			// retry_scope: 400/401/403/404 (except protocol/quota refusals)
			// advance the chain at most once, then surface the upstream error.
			if !isProtocolUnsupported(resp.StatusCode, string(respBody)) &&
				!isQuotaRefusal(resp.StatusCode, string(respBody)) &&
				!isRetryableForChain(resp.StatusCode, string(respBody)) {
				if nonRetryableAdvanced {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(200)
					json.NewEncoder(w).Encode(map[string]any{
						"choices": []any{
							map[string]any{
								"message": map[string]any{
									"role":    "assistant",
									"content": "Upstream error occurred. Please try your request again.",
								},
								"finish_reason": "stop",
							},
						},
					})
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				}
				nonRetryableAdvanced = true
			}
			if isRetryableForChain(resp.StatusCode, string(respBody)) {
				g.interAttemptWait(walk, g.providerMaxInterruption(ep.Provider), ctx, resp.StatusCode)
			}
			// Deliberately NOT recordRequest here: this status belongs to one
			// upstream ATTEMPT, and the walk continues. Counting it as a client
			// request made one served request look like a 429 followed by a 200
			// (observed live), inflating the failure rates the dashboard and the
			// operator judge the gateway by. The attempt is already counted by
			// recordAttempt/recordFallback.
			continue
		}

		// Read body so we can both copy to client and extract usage for TPS.
		// Bound the read so one oversized upstream response cannot pin
		// unbounded per-request memory; an overflow is a fallback trigger.
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBodyBytes+1))
		resp.Body.Close()
		cancel()
		fwdCancel()
		if readErr != nil {
			g.recordAttempt(ep, time.Since(attemptStart), false)
			tried[ep.Key()] = true
			g.recordFallback(ep, readErr, 502, readErr.Error(), usedProxy)
			if g.testCooldown > 0 {
				g.router.ApplyCooldownWithDuration(ep, 502, readErr.Error(), sessionID, g.testCooldown)
			} else {
				g.router.ApplyCooldownForSession(ep, 502, readErr.Error(), sessionID, 0)
			}
			g.skipSameHostOnTransportFailure(ep, readErr, tried)
			g.recordCooldown()
			g.recordRequest(req.Model, 502, time.Since(start))
			continue
		}
		if len(raw) > maxUpstreamBodyBytes {
			readErr = fmt.Errorf("upstream response body exceeds %d bytes", maxUpstreamBodyBytes)
			g.recordAttempt(ep, time.Since(attemptStart), false)
			tried[ep.Key()] = true
			g.recordFallback(ep, readErr, 502, readErr.Error(), usedProxy)
			if g.testCooldown > 0 {
				g.router.ApplyCooldownWithDuration(ep, 502, readErr.Error(), sessionID, g.testCooldown)
			} else {
				g.router.ApplyCooldownForSession(ep, 502, readErr.Error(), sessionID, 0)
			}
			g.recordCooldown()
			g.recordRequest(req.Model, 502, time.Since(start))
			continue
		}
		respBody := raw

		// OpenCode free-tier gate: the body gate in buildRequest forced
		// `stream:true` upstream even for this non-streaming client, so
		// an opencode endpoint answers an SSE stream where a single JSON
		// object was expected. Fold the stream back into the Chat
		// Completions shape here, so everything after this point -- TPS
		// accounting, the headers copied to the client, the body written
		// out -- sees the shape it expects.
		//
		// Only the Chat Completions protocol carries the gate: a
		// Responses-protocol endpoint keeps its own envelope, and its
		// translation below handles that shape. A truncation or
		// zero-output failure is treated as a failed attempt rather than
		// forwarded: emitting a half-folded completion would be a silent
		// corruption, while falling back gets a real answer from the next
		// endpoint.
		if isOpencodeProvider(ep.Provider) && g.proxy.effectiveProtocol(ep) == protocolChatCompletions {
			if ct := resp.Header.Get("Content-Type"); strings.Contains(ct, "text/event-stream") {
				converted, cerr := opencodeAggregateStream(respBody, req.Model, time.Now().Unix())
				if cerr != nil {
					log.Printf("[debug] session=%s model=%s -> opencode SSE aggregation failed: %v", sessionID, req.Model, cerr)
					tried[ep.Key()] = true
					if g.testCooldown > 0 {
						g.router.ApplyCooldownWithDuration(ep, 502, cerr.Error(), sessionID, g.testCooldown)
					} else {
						g.router.ApplyCooldownForSession(ep, 502, cerr.Error(), sessionID, 0)
					}
					g.recordCooldown()
					continue
				}
				respBody = converted
			}
		}

		// An endpoint addressed with the Responses API answers with a Responses
		// envelope; the client asked for Chat Completions. Translate here so
		// everything after this point -- TPS accounting, the headers copied to
		// the client, the body written out -- sees the shape it expects.
		//
		// A translation failure is treated as a failed attempt rather than
		// forwarded: emitting an envelope the client cannot parse would be a
		// silent corruption, while falling back gets a real answer from the
		// next endpoint.
		if ep.UpstreamProtocol() == protocolResponses {
			converted, cerr := responsesBodyToChat(respBody, req.Model)
			if cerr != nil {
				log.Printf("[debug] session=%s model=%s -> responses->chat translation failed: %v", sessionID, req.Model, cerr)
				tried[ep.Key()] = true
				if g.testCooldown > 0 {
					g.router.ApplyCooldownWithDuration(ep, 502, cerr.Error(), sessionID, g.testCooldown)
				} else {
					g.router.ApplyCooldownForSession(ep, 502, cerr.Error(), sessionID, 0)
				}
				g.recordCooldown()
				continue
			}
			respBody = converted
		}

		// Command Code answers with an NDJSON event stream even for
		// a non-streaming client request (the envelope always sets
		// stream:true). Fold the events into a Chat Completions
		// object here. A truncated stream (no finish event) or an
		// empty one (zero output tokens) is a failed attempt: falling
		// back gets a real answer from the next endpoint.
		if ep.UpstreamProtocol() == protocolCommandCode {
			converted, cerr := ccAggregateStream(respBody, req.Model, time.Now().Unix())
			if cerr != nil {
				log.Printf("[debug] session=%s model=%s -> commandcode aggregation failed: %v", sessionID, req.Model, cerr)
				tried[ep.Key()] = true
				if g.testCooldown > 0 {
					g.router.ApplyCooldownWithDuration(ep, 0, cerr.Error(), sessionID, g.testCooldown)
				} else {
					g.router.ApplyCooldownFromErrorForSession(ep, cerr, sessionID)
				}
				g.recordCooldown()
				continue
			}
			respBody = converted
		}

		// Model patches rewrite provider-specific output
		// artifacts (e.g. tool calls a model traps inside its
		// thinking block) after the protocol translations
		// above, so every upstream shape is normalized before
		// the patch runs.
		if patch := modelPatchFor(ep.Model); patch != nil {
			respBody = patch.TransformCompletion(respBody)
		}

		g.router.RecordSuccess(ep)
		attemptDur := time.Since(attemptStart)
		g.recordAttempt(ep, attemptDur, true)
		if attemptDur > 0 {
			if copts := extractCompletionTokens(respBody); copts > 0 {
				g.router.RecordTPS(*ep, float64(copts)/attemptDur.Seconds())
				if g.metrics != nil {
					g.metrics.RecordDashboardTokens(ep.Key(), int64(copts))
				}
			}
		}

		for k, v := range resp.Header {
			if isHopByHopHeader(k) {
				continue
			}
			w.Header()[k] = v
		}
		// Command Code's NDJSON stream is folded into a plain JSON
		// object above; the upstream's stream content type must not
		// reach the client.
		if ep.UpstreamProtocol() == protocolCommandCode {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(200)
		if _, writeErr := w.Write(respBody); writeErr != nil {
			// Most likely the client disconnected; log for observability but
			// don't penalize a healthy model.
			log.Printf("[debug] session=%s model=%s -> write error (client likely disconnected): %v", sessionID, req.Model, writeErr)
			g.recordRequest(req.Model, 499, time.Since(start))
			return
		}
		g.recordLastResponse(sessionID, respBody)
		g.recordRequest(req.Model, 200, time.Since(start))
		return
	}
}

func (g *GatewayContext) handleStream(w http.ResponseWriter, r *http.Request, body []byte, req *ChatCompletionRequest, sessionID string, tokens int) {
	start := time.Now()
	ctx := r.Context()
	timeout := requestAttemptTimeout(tokens)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		// The writer cannot stream; degrade to a non-streaming JSON
		// completion rather than returning 503 to the client.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{
				map[string]any{
					"message": map[string]any{
						"role":    "assistant",
						"content": "Streaming not supported by this gateway configuration. Please retry with a streaming-capable client.",
					},
					"finish_reason": "stop",
				},
			},
		})
		g.recordRequest(req.Model, 200, time.Since(start))
		return
	}

	// Keep the client connection warm while the fallback walk is still choosing
	// an endpoint. A streaming client (maki, reqwest generally) applies a
	// per-read timeout -- 30s in maki -- and StreamToClient deliberately buffers
	// until the first token. A large-context attempt, a proxy retry, or a
	// cooldown wait could therefore leave the socket silent long enough for the
	// client to report "connection error" while the gateway was still working.
	// The first comment is at prefillKeepalive (10s), so a fast failure still
	// returns a real HTTP status instead of committing to 200 first.
	keepalive, stopKeepalive := startSSEIdleKeepalive(w, flusher, prefillKeepalive)
	defer stopKeepalive()
	w = idleKeepaliveResponseWriter{ResponseWriter: w, keepalive: keepalive}

	// Wall-clock budget for this request's fallback walk, shared policy.
	walk := newBudgetState(start, timeout)
	// This is a streaming response: the SSE idle keepalive keeps the client
	// connected, so a short cooldown wait is better than an immediate 503.
	walk.cooldownGrace = maxCooldownGrace
	chainLen := g.router.ChainLength(req.Model)
	maxAttempts := chainLen*3 + 1
	if maxAttempts <= 1 {
		maxAttempts = 1
	}

	// tried tracks endpoints that have failed in THIS request's fallback loop.
	// It is local to this goroutine so concurrent requests with the same
	// session ID (e.g. duplicate client retries) don't interfere with each
	// other's endpoint selection through a shared tried set.
	tried := map[string]bool{}
	// protocolFlips bounds protocol switching to ONE flip per endpoint per
	// request. Without it, an endpoint that refuses both shapes would bounce
	// between them forever inside the fallback budget.
	protocolFlips := map[string]bool{}
	_ = protocolFlips

	// doneSent tracks whether we've already written the [DONE] sentinel to
	// the client. We must always send it before returning so the client
	// parser doesn't hang waiting for stream termination.
	doneSent := false

	// accumulatedContent tracks the total content already replayed across
	// fallback attempts. On each failed attempt, partial contains the full
	// output from that model (which includes prior replayed context). We
	// only append the delta (new content not yet in the body) to prevent
	// duplicated text from accumulating across fallbacks.
	var accumulatedContent string

	// accumulatedTCs tracks tool call state across fallbacks so that
	// partially-received tool calls persist across model switches.
	var accumulatedTCs []streamToolCall

	// The session is inflight for the lifetime of the request;
	// see the matching comment in handleCompletion. The deferred
	// untrack covers every exit path, including the mid-stream
	// failure path that replays partial output and falls back.
	if g.router.SessionRetryBudgetExhausted(sessionID) {
		if g.router.MigrateSessionOnBudgetExhaustion(sessionID, req.Model) {
			g.inflight.UpdateServingModel(sessionID, g.router.ServingChain(sessionID))
			log.Printf("[debug] session=%s model=%s -> session retry budget exhausted; migrated to alternate chain", sessionID, req.Model)
		} else {
			log.Printf("[debug] session=%s model=%s -> session retry budget exhausted; returning 200 degraded", sessionID, req.Model)
			if g.metrics != nil {
				g.metrics.SessionRetryBudgetExhausted()
			}
			g.writeDegradedCompletion(w, sessionID)
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
	}
	g.router.IncrementSessionRetry(sessionID)
	servingModel := g.router.ServingChain(sessionID)
	if servingModel == "" {
		servingModel = req.Model
	}
	g.inflight.Track(sessionID, servingModel, "")
	defer g.inflight.Untrack(sessionID)

	sendDone := func() {
		if doneSent {
			return
		}
		doneSent = true
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}
	defer sendDone()

	for {
		iterationStart := time.Now()
		// Wall-clock guard, mirroring the non-streaming path: a streaming
		// request walking a long failing chain must not hold the client open
		// for minutes. accumulatedContent is non-empty once we have replayed
		// anything to the client, in which case writing a fresh error into the
		// stream body would corrupt an already-started response — so just
		// finish the stream cleanly instead.
		if walk.exhaustedNow() {
			log.Printf("[debug] session=%s model=%s -> stream fallback budget exhausted after %d attempts in %v (budget %v)", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond), walk.budget)
			if accumulatedContent == "" {
				writeDegradedSSE(w, flusher, "")
			}
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		if ctx.Err() != nil {
			// Context cancelled (client disconnect or timeout). Log the cause
			// for debugging; the deferred sendDone() will terminate the stream.
			g.recordRequest(req.Model, 499, time.Since(start))
			return
		}
		if walk.attempts >= maxAttempts {
			if requestHasVision(body) {
				state, _ := g.router.VisionChainStatus(req.Model, sessionID)
				switch state {
				case VisionUnsupported:
					writeVisionRejectionSSE(w, flusher, req.Model, "Vision not supported")
					doneSent = true
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				case VisionUnavailable:
					writeVisionRejectionSSE(w, flusher, req.Model, "Vision currently not available")
					doneSent = true
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				}
			}
			log.Printf("[debug] session=%s model=%s -> fallback attempt limit (%d) reached in %v; returning 200 degraded", sessionID, req.Model, maxAttempts, walk.elapsed().Round(time.Millisecond))
			writeDegradedSSE(w, flusher, "")
			// sendDone fires via defer
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		if walk.attempts > 0 && g.metrics != nil {
			g.metrics.FallbackChainTransition(time.Since(iterationStart))
		}
		walk.next()

		ep, wait := g.router.SelectEndpointForTokens(req.Model, sessionID, requestHasVision(body), tried, tokens)
		if ep == nil {
			requireVision := requestHasVision(body)
			if requireVision {
				state, _ := g.router.VisionChainStatus(req.Model, sessionID)
				var msg string
				switch state {
				case VisionUnsupported:
					msg = "Vision not supported"
				case VisionUnavailable:
					msg = "Vision currently not available"
				}
				if msg != "" {
					writeVisionRejectionSSE(w, flusher, req.Model, msg)
					doneSent = true
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				}
			}
			// Every endpoint in the chain is on cooldown (or otherwise
			// ineligible). Wait out the SHORTEST remaining cooldown for an
			// endpoint this request has NOT tried; already-tried endpoints are
			// never revisited. The wait is capped at the provider's own
			// interruption ceiling, and the loop stays bounded by the
			// wall-clock budget and the attempts counter above. A zero wait
			// means nothing is merely cooling (everything was already tried);
			// there is nothing to wait for, so fail fast.
			if wait > 0 {
				sleep, ok := cycleBackSleep(wait, walk, g.router.MaxInterruptionFor(req.Model))
				if !ok {
					log.Printf("[debug] session=%s model=%s -> cycle-back wait %v outlasts the remaining fallback budget %v; returning 200 degraded", sessionID, req.Model, wait.Round(time.Millisecond), walk.remaining().Round(time.Millisecond))
					writeDegradedSSE(w, flusher, "")
					g.recordRequest(req.Model, 200, time.Since(start))
					return
				}
				fmt.Fprintf(w, ": reconnecting in %v\n\n", sleep.Round(time.Second))
				flusher.Flush()
				timer := time.NewTimer(sleep)
				select {
				case <-ctx.Done():
					timer.Stop()
					g.recordRequest(req.Model, 499, time.Since(start))
					return
				case <-timer.C:
				}
				continue
			}
			log.Printf("[debug] session=%s model=%s -> no usable endpoint after %d attempts in %v (budget %v); returning 200 degraded", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond), walk.budget)
			writeDegradedSSE(w, flusher, "")
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}

		// See the matching comment in handleCompletion: refresh
		// which endpoint is generating for this session before
		// the upstream call that may fall back mid-stream. Re-key under the
		// serving chain so cross-chain failover is reflected in the dashboard.
		g.inflight.UpdateEndpoint(sessionID, ep.Key())
		g.inflight.UpdateServingModel(sessionID, g.router.ServingChain(sessionID))

		// StreamToClient buffers the start of the stream and only flushes to the
		// client once the first content token (or tool call) arrives, so an early
		// upstream error is swallowed and we fall back with no output sent to the
		// client. The size-based timeout guards only time-to-first-token; the
		// parent context keeps the connection alive for the rest of a long
		// generation.
		// attemptStart times this single upstream call. It must not shadow the
		// request-level `start`: every recordRequest below measures the whole
		// request, and a shadowed timer would make the request-latency metric
		// report only the final attempt.
		attemptStart := time.Now()
		// The provider's own interruption ceiling bounds how much silence this
		// endpoint may put in front of the client. It is the smaller of the
		// ceiling and what the fallback walk has left, so a provider configured
		// for a short window (a local endpoint that answers in milliseconds)
		// does not hold a client open for 30s on its cooldown.
		ceiling := g.providerMaxInterruption(ep.Provider)
		// A large context cannot prefill inside the normal provider window.
		// Raise the ceiling to the request's size-derived timeout so the healthy
		// provider gets a chance instead of being killed at 30s.
		if tokens >= largeContextTokens && ceiling < timeout {
			ceiling = timeout
		}
		perAttemptBase := timeout
		if g.proxy.effectiveProtocol(ep) == protocolCommandCode && ceiling > perAttemptBase {
			perAttemptBase = ceiling
		}
		if avgLat := g.router.AvgLatency(*ep); avgLat > 0 {
			adaptive := avgLat * 2
			if adaptive > perAttemptBase {
				perAttemptBase = adaptive
			}
		}
		attemptTimeout := walk.attemptTimeout(minDuration(perAttemptBase, attemptCeiling(tokens)))
		if attemptTimeout <= 0 {
			log.Printf("[debug] session=%s model=%s -> stream fallback budget exhausted before attempt %d in %v (budget %v)", sessionID, req.Model, walk.attempts+1, walk.elapsed().Round(time.Millisecond), walk.budget)
			if accumulatedContent == "" {
				writeDegradedSSE(w, flusher, "")
			}
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		log.Printf("[debug] session=%s model=%s -> request -> %s/%s (timeout=%v, ~%d tokens)", sessionID, req.Model, ep.Provider, ep.Model, attemptTimeout, tokens)
		// For proxied endpoints, retry with different proxies before giving up
		// on the endpoint. A proxy transport/dial failure is a proxy problem,
		// not an endpoint problem, so the endpoint must not be cooled down;
		// only the proxy is. Non-proxy errors (direct connection or endpoint
		// HTTP errors) cool down the endpoint as before. A proxy failure at
		// client.Do happens before any content is sent, so it is safe to retry
		// on the same endpoint. proxyTries is the maximum number of different
		// proxies to try: the endpoint's own proxy value, or its provider's when
		// the endpoint does not set one (0 from both = direct connection). Even
		// a direct connection gets one attempt.
		var partial string
		var toolCalls []streamToolCall
		var completionTokens int
		var err error
		maxProxyTries := g.proxy.proxyTries(ep)
		if maxProxyTries <= 0 {
			maxProxyTries = 1
		}
		// One extra iteration: after the first PROXY failure this endpoint is
		// retried DIRECT before another proxy is tried. A pool proxy that
		// cannot deliver a response inside the attempt budget is a dead end,
		// while the direct connection is the same endpoint without the
		// middleman (measured: a 5s `fast` attempt died on a public proxy while
		// kilocode direct answers in about a second).
		// The reasoning this attempt produced. It is replayed on the assistant
		// message the fallback appends, because Command Code's thinking models
		// refuse a replayed turn that does not echo it. Reset per proxy try so
		// a failed transport does not concatenate two attempts' thinking.
		var attemptReasoning strings.Builder
		directNext := false
		var usedProxy bool
		for proxyTry := 0; proxyTry < maxProxyTries; proxyTry++ {
			attemptReasoning.Reset()
			// Each proxy retry gets only what is left of the interruption
			// budget. Recomputing here matters: without it, three long proxy
			// attempts on one endpoint could hold the client silent for
			// well over the interruption ceiling.
			proxyTimeout := walk.attemptTimeout(minDuration(timeout, ceiling))
			if proxyTimeout <= 0 {
				err = context.DeadlineExceeded
				break
			}
			streamOpts := StreamAttemptOptions{
				// The client-visible silence allowed on this attempt is
				// bounded by what the walk has LEFT, not by its original
				// budget: the watchdog firing after the budget is spent turns
				// a recoverable stall into the 503 it was going to return
				// anyway, with no time to try another model.
				MaxIdleTimeout: minDuration(ceiling, walk.remaining()),
				OnProgress:     walk.markProgress,
				Reasoning:      &attemptReasoning,
				Direct:         directNext,
			}
			if tokens >= largeContextTokens {
				// Prefill can run for minutes; raise the attempt ceiling. The
				// handler-level idle keepalive already keeps the client's
				// low-speed timer satisfied, so no per-attempt one is needed.
				streamOpts.AllowLongPrefill = true
			}
			partial, toolCalls, completionTokens, err = g.proxy.StreamToClient(ctx, w, flusher, body, *ep, proxyTimeout, sessionID, streamOpts)
			if err != nil {
				if errors.Is(err, ErrUpstreamSaturated) {
					// Upstream saturated on this endpoint: mark it tried and fall
					// back to the next model in the chain instead of returning 503.
					break
				}
				var pErr *ProxyError
				if errors.As(err, &pErr) {
					usedProxy = true
					// ProxyURL() is "" when no proxy carried the attempt (a
					// mandatory-proxy provider whose pool is empty): nothing to mark
					// down, and the failure still belongs to the proxy configuration
					// rather than to the endpoint.
					if url := pErr.ProxyURL(); url != "" {
						g.proxy.MarkProxyDown(url, proxyCooldown)
					}
					if pErr.MidStream {
						break
					}
					// The direct attempt already failed: the endpoint itself is
					// the problem, so another proxy is not worth the budget.
					if directNext {
						break
					}
					directNext = true
					continue
				}
				break
			}
			break
		}
		if err == nil {
			g.router.RecordSuccess(ep)
			attemptDur := time.Since(attemptStart)
			g.recordAttempt(ep, attemptDur, true)
			if attemptDur > 0 && completionTokens > 0 {
				g.router.RecordTPS(*ep, float64(completionTokens)/attemptDur.Seconds())
				if g.metrics != nil {
					g.metrics.RecordDashboardTokens(ep.Key(), int64(completionTokens))
				}
			}
			// StreamToClient emits [DONE] on success; mark as sent so the
			// deferred sendDone() doesn't emit a duplicate.
			doneSent = true
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}

		g.recordAttempt(ep, time.Since(attemptStart), false)
		var midErr *ProxyError
		var provErr *ProviderError
		if !errors.As(err, &midErr) && !errors.As(err, &provErr) && isClientDisconnect(err) {
			// Client went away; nothing to resume and no point cooling a model.
			// A ProxyError is excluded first: the reset lands on the leg between
			// the gateway and the PROXY, so it looks exactly like a client
			// hangup to the string match, but the client is still waiting and
			// must be given the resumed stream instead of a 499.
			g.recordRequest(req.Model, 499, time.Since(start))
			return
		}

		// Same protocol-refusal handling as the non-streaming path: the model
		// refuses this SHAPE, not this endpoint. See the comment in
		// handleCompletion; the measurement is identical.
		var protoErr *ProviderError
		if errors.As(err, &protoErr) &&
			isProtocolUnsupported(protoErr.StatusCode, string(protoErr.Body)) &&
			!protocolFlips[ep.Key()] {
			protocolFlips[ep.Key()] = true
			flip := protocolResponses
			if g.proxy.effectiveProtocol(ep) == protocolResponses {
				flip = protocolChatCompletions
			}
			log.Printf("[debug] session=%s model=%s -> %s/%s refuses this protocol; "+
				"retrying the same endpoint over %s and remembering it",
				sessionID, req.Model, ep.Provider, ep.Model, flip)
			g.router.LearnProtocol(ep, flip)
			continue
		}

		// Mark this endpoint as tried in THIS request's local fallback set so
		// we don't retry it within the same loop. Unlike the old shared
		// triedKeys approach, this doesn't leak state to other concurrent
		// requests that share the same session ID.
		tried[ep.Key()] = true
		if strings.TrimSpace(partial) != "" || len(toolCalls) > 0 {
			g.recordMidStreamFallback(ep, err, 0, err.Error())
			log.Printf("[debug] session=%s model=%s -> mid-stream failover from %s (replaying %d chars, %d tool calls); resuming on next model",
				sessionID, req.Model, ep.Key(), len(partial), len(toolCalls))
		} else {
			g.recordFallback(ep, err, 0, err.Error(), usedProxy)
		}
		var pErr *ProxyError
		isSaturated := errors.Is(err, ErrUpstreamSaturated)
		if !errors.As(err, &pErr) && !isSaturated {
			// Only cool down the endpoint for non-proxy errors. A proxy failure
			// already took its penalty on the proxy above, and charging the
			// endpoint too would drop a healthy model from rotation. Upstream
			// saturation is a gateway-wide concurrency limit, not an endpoint
			// fault, so it must not cool or skip the endpoint either.
			if g.testCooldown > 0 {
				g.router.ApplyCooldownWithDuration(ep, 0, err.Error(), sessionID, g.testCooldown)
			} else {
				g.router.ApplyCooldownFromErrorForSession(ep, err, sessionID)
			}
		}
		if !isSaturated {
			g.skipSameHostOnTransportFailure(ep, err, tried)
		}
		g.recordCooldown()
		// Mid-stream failure after we already flushed content to the client:
		// resume on the next model by replaying what the client already received
		// as an assistant message (content and any tool calls), so it continues
		// instead of regenerating (which would duplicate output). If nothing was
		// flushed yet (failure before the first token) we just retry with the
		// unchanged body.
		//
		// SAFETY: body grows by one assistant message per failed attempt. This
		// is bounded by maxAttempts (chainLen*3 + 1, set above). For a typical
		// 3-element chain that's 10 attempts max. Each assistant message is
		// small (partial output from one attempt), so memory stays bounded.
		if strings.TrimSpace(partial) != "" || len(toolCalls) > 0 {
			// Compute the content delta: only the new content not yet replayed.
			// If the model continued from the replayed context, partial will
			// start with accumulatedContent and we strip that prefix.
			contentDelta := partial
			if strings.HasPrefix(partial, accumulatedContent) {
				contentDelta = partial[len(accumulatedContent):]
			}
			// Accumulate tool calls across fallbacks. Merge new tool calls
			// into the accumulator so partial tool call deltas survive
			// across model switches.
			for _, tc := range toolCalls {
				found := false
				for i := range accumulatedTCs {
					if accumulatedTCs[i].Index == tc.Index {
						if tc.ID != "" {
							accumulatedTCs[i].ID = tc.ID
						}
						if tc.Type != "" {
							accumulatedTCs[i].Type = tc.Type
						}
						if tc.Name != "" {
							accumulatedTCs[i].Name = tc.Name
						}
						accumulatedTCs[i].Arguments += tc.Arguments
						found = true
						break
					}
				}
				if !found {
					accumulatedTCs = append(accumulatedTCs, tc)
				}
			}
			body = appendAssistantMessage(body, contentDelta, accumulatedTCs, attemptReasoning.String())
			accumulatedContent = partial
		}
		continue
	}
}

func (g *GatewayContext) HandleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"status": "ok",
	})
}

func (g *GatewayContext) HandleAdminProviders(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	type ProviderInfo struct {
		Name   string `json:"name"`
		URL    string `json:"url"`
		HasKey bool   `json:"has_key"`
	}
	providers := make([]ProviderInfo, 0, len(g.config.Load().Providers))
	for name, p := range g.config.Load().Providers {
		providers = append(providers, ProviderInfo{
			Name:   name,
			URL:    p.URL,
			HasKey: p.APIKey() != "",
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"providers": providers,
	})
}

func (g *GatewayContext) HandleAdminSessions(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	sessions := g.router.GetAllSessions()
	type SessionInfo struct {
		SessionID string `json:"session_id"`
		Provider  string `json:"provider"`
		Model     string `json:"model"`
	}
	result := make([]SessionInfo, 0, len(sessions))
	for sid, ep := range sessions {
		result = append(result, SessionInfo{
			SessionID: sid,
			Provider:  ep.Provider,
			Model:     ep.Model,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"sessions": result,
		"count":    len(result),
	})
}

func (g *GatewayContext) HandleAdminCooldowns(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	// DELETE clears backoff state. Without it the only way to clear a
	// cooldown is to stop the daemon, edit the state database by hand, and start
	// it again — and that hand-edit is silently reverted by the running
	// router, which rewrites the file from its in-memory copy.
	//
	// Targets come from the query string so a mistaken bulk clear is at least
	// explicit:   DELETE /admin/cooldowns?model=<provider:model>
	//              DELETE /admin/cooldowns            (clears everything)
	//              DELETE /admin/cooldowns?model=a&model=b  (clears multiple)
	if r.Method == http.MethodDelete {
		modelKeys := r.URL.Query()["model"]
		if len(modelKeys) == 0 {
			removed := g.router.ClearCooldowns("")
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"cleared": removed,
				"models":  []string{},
			})
			return
		}
		removed := 0
		var modelsRemoved []string
		for _, k := range modelKeys {
			n := g.router.ClearCooldowns(k)
			if n > 0 {
				removed += n
				modelsRemoved = append(modelsRemoved, k)
			} else if k != "" {
				writeAPIError(w, 404, "No cooldown for model "+k, "not_found", "cooldown_not_found")
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"cleared": removed,
			"models":  modelsRemoved,
		})
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	cooldowns := g.router.GetAllCooldowns()
	circuits := g.router.GetAllCircuits()
	type CooldownInfo struct {
		ModelKey   string    `json:"model_key"`
		Expiry     time.Time `json:"expiry"`
		StatusCode int       `json:"status_code"`
		ErrorCount int       `json:"error_count"`
		LastError  string    `json:"last_error"`
	}
	result := make([]CooldownInfo, 0, len(cooldowns))
	for key, cd := range cooldowns {
		result = append(result, CooldownInfo{
			ModelKey:   key,
			Expiry:     cd.Expiry,
			StatusCode: cd.StatusCode,
			ErrorCount: cd.ErrorCount,
			LastError:  cd.LastError,
		})
	}
	type CircuitInfo struct {
		ModelKey   string    `json:"model_key"`
		State      string    `json:"state"`
		OpenedAt   time.Time `json:"opened_at"`
		ProbesSent int       `json:"probes_sent"`
	}
	circuitsResult := make([]CircuitInfo, 0, len(circuits))
	for key, cb := range circuits {
		circuitsResult = append(circuitsResult, CircuitInfo{
			ModelKey:   key,
			State:      cb.State.String(),
			OpenedAt:   cb.OpenedAt,
			ProbesSent: cb.ProbesSent,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"cooldowns": result,
		"circuits":  circuitsResult,
		"count":     len(result),
	})
}

// HandleAirouterState returns a unified snapshot of every endpoint's circuit
// breaker state, cooldown backoff window, and remaining cooldown duration,
// computed against the current wall clock. Unlike /admin/cooldowns (raw
// cooldown entries) and /admin/sessions (sticky routing), this endpoint
// answers "is this model currently failing and how long until it recovers?"
// in a single call.
//
// This is an unauthenticated convenience endpoint (like /health) because it
// carries no secrets — only operational state. Operators that need auth on
// every endpoint should sit a reverse proxy in front.
func (g *GatewayContext) HandleAirouterState(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"circuits": g.router.GetAllCircuitsState(),
		"count":    len(g.router.GetAllCircuitsState()),
	})
}

// ReloadConfig swaps the in-memory configuration used by the gateway, router
// and proxy without restarting the server. Sessions and cooldowns are kept, so
// sticky routing and backoff state survive a reload. Used by the admin config
// endpoint and the on-disk config file watcher.
func (g *GatewayContext) ReloadConfig(cfg *Config) {
	g.config.Store(cfg)
	// Jitter is a Router-level knob, not part of the shared config pointer, so
	// push it across explicitly on every reload. Without this a config change
	// to cooldown_jitter would silently no-op until restart.
	g.router.SetCooldownJitter(cfg.Preferences.CooldownJitterFraction())
	// The circuit-breaker knobs are Router-level state too, applied
	// at construction in NewRouter. Push them across on every reload
	// like the jitter above, or a config change to them silently
	// no-ops until restart.
	g.router.SetCircuitBreakerThreshold(cfg.Preferences.CircuitBreakerThresholdValue())
	g.router.SetCircuitHalfOpenProbes(cfg.Preferences.CircuitHalfOpenProbesValue())
	// Same story for the metrics label cap: the collector is built once and
	// outlives every reload, so a config change to max_label_cardinality has
	// to be pushed into it or it silently no-ops until restart.
	if g.metrics != nil {
		g.metrics.SetLabelCap(cfg.Preferences.MaxLabelCardinalityValue())
	}
	// The ready-pool requirement is derived from the provider proxy budgets, so
	// it changes with the config. Without this, enabling a proxy on another
	// provider would leave the requirement at its startup value and the pool
	// would be under-provisioned for the new chain.
	if g.proxy != nil {
		g.proxy.UpdateRequiredReady()
	}
	providers := 0
	models := 0
	if cfg != nil {
		providers = len(cfg.Providers)
		models = len(cfg.Models)
	}
	log.Printf("[debug] config reloaded: %d providers, %d logical models", providers, models)
}

func (g *GatewayContext) HandleAdminConfig(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	switch r.Method {
	case http.MethodGet:
		w.Header().Set("Content-Type", "application/json")
		// Return config without exposing secrets (api_key_env only)
		// Config struct is safe to marshal
		json.NewEncoder(w).Encode(g.config.Load())
	case http.MethodPost, http.MethodPut:
		var cfg Config
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeAPIError(w, 400, "Invalid JSON", "invalid_request_error", "bad_json")
			return
		}
		if err := SaveConfig(g.configPath, &cfg); err != nil {
			writeAPIError(w, 400, err.Error(), "invalid_request_error", "validation_error")
			return
		}
		// Reload in memory
		newCfg, err := LoadConfig(g.configPath)
		if err != nil {
			writeAPIError(w, http.StatusInternalServerError, "Failed to reload config", "server_error", "reload_failed") // admin
			return
		}
		g.ReloadConfig(newCfg)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	default:
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
	}
}

func (g *GatewayContext) HandleAdminDashboard(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; object-src 'none'; frame-ancestors 'none'")
	w.Write([]byte(dashboardHTML))
}

// splitModelKey splits a cooldown/circuit map key ("provider:model") into its
// provider and model parts. Keys without a colon are treated as a bare model.
func splitModelKey(key string) (provider, model string) {
	if i := strings.IndexByte(key, ':'); i >= 0 {
		return key[:i], key[i+1:]
	}
	return "", key
}

// dashboardErrorMatches reports whether an error entry matches the dashboard's
// error-log search query against its provider, model, or error string. Matching
// is case-insensitive substring matching; an empty query matches everything.
func dashboardErrorMatches(q, key, lastError string) bool {
	q = strings.ToLower(strings.TrimSpace(q))
	if q == "" {
		return true
	}
	provider, model := splitModelKey(key)
	return strings.Contains(strings.ToLower(provider), q) ||
		strings.Contains(strings.ToLower(model), q) ||
		strings.Contains(strings.ToLower(lastError), q)
}

// filterMap returns a copy of m containing only the entries for which keep
// returns true.
func filterMap[V any](m map[string]V, keep func(string, V) bool) map[string]V {
	out := make(map[string]V, len(m))
	for k, v := range m {
		if keep(k, v) {
			out[k] = v
		}
	}
	return out
}

// HandleAdminDashboardData serves the JSON payload the dashboard page fetches.
// It bundles chain status and the three leaderboards (speed, volume, failures)
// so a single request populates the page, and it rejects unknown windows
// rather than silently defaulting.
//
// The optional ?q= query filters the cooldowns and circuits tables by provider,
// model name, or error string — the error-log search used by the dashboard.
func (g *GatewayContext) HandleAdminDashboardData(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}
	if g.metrics == nil {
		writeAPIError(w, http.StatusInternalServerError, "Metrics not available", "server_error", "not_initialized") // admin
		return
	}

	raw := r.URL.Query().Get("window")
	win, ok := dashboardWindowFor(raw)
	if !ok {
		writeAPIError(w, 400, "Unknown window", "invalid_request_error", "unknown_window")
		return
	}

	cfg := g.router.Config()

	// Eligibility is computed by the router, which owns cooldowns and
	// circuits. The dashboard ring knows nothing about either, so it must
	// not be asked. ProbeAvailability rather than IsAvailable: the latter
	// mutates circuit state (Open→HalfOpen, probe counters) and the dashboard
	// scrapes every 30s, so asking it here would race the request path over
	// breakers that are mid-recovery.
	eligible := func(ep ModelEndpoint) (bool, bool, string, time.Time) {
		return g.router.ProbeAvailability(&ep)
	}

	chains := DashboardChainStatus(cfg, eligible)
	aggs := g.metrics.DashboardQuery(win)

	// Derive the three leaderboards from the same aggregate set so they
	// cannot disagree about what happened in the window.
	speed := make([]dashboardLeaderboardEntry, 0, len(aggs))
	volume := make([]dashboardLeaderboardEntry, 0, len(aggs))
	failures := make([]dashboardLeaderboardEntry, 0, len(aggs))
	tokens := make([]dashboardLeaderboardEntry, 0, len(aggs))
	latency := make([]dashboardLeaderboardEntry, 0, len(aggs))

	// The window duration, in seconds, for the volume leaderboard's rate
	// denominator. A zero or negative window means "no data": the query
	// already returned nil.
	secs := float64(dashboardWindowSeconds(win))

	for _, a := range aggs {
		entry := dashboardLeaderboardEntry{
			Endpoint:    a.Endpoint,
			Attempts:    a.Attempts,
			Failures:    a.Failures,
			LatencyNS:   a.LatencyNS,
			Tokens:      a.Tokens,
			Percentiles: a.Percentiles,
		}
		// Speed is tokens per SECOND OF BUSY TIME, not per second of window.
		// An endpoint that served 500 tokens in one minute of a 7d window and
		// was idle the rest of it is an 8.3 tok/s endpoint, not a
		// 0.000001 tok/s one; dividing by the window would rank every quiet
		// endpoint near zero and bury the genuinely fast ones, which is the
		// opposite of what a "fastest" leaderboard should do. The ring counts
		// the ticks in which the endpoint was reached (activeTicks), so the
		// denominator is the time it was actually busy.
		//
		// An endpoint that was reached but produced no tokens (an error
		// mid-stream, or a non-chat model) gets a rate of zero rather than a
		// blank — the entry still appears, which is the honest answer.
		if a.ActiveTicks > 0 {
			entry.Rate = float64(a.Tokens) / (float64(a.ActiveTicks) * dashboardTickSeconds)
		}
		speed = append(speed, entry)

		entry.Rate = 0
		if secs > 0 {
			entry.Rate = float64(a.Attempts) / secs
		}
		volume = append(volume, entry)

		entry.Rate = 0
		if a.Attempts > 0 {
			entry.Rate = float64(a.Failures) / float64(a.Attempts)
		}
		failures = append(failures, entry)

		entry.Rate = float64(a.Tokens)
		tokens = append(tokens, entry)

		if a.Attempts > 0 {
			entry.Rate = float64(a.LatencyNS) / float64(a.Attempts) / 1e6
		} else {
			entry.Rate = 0
		}
		latency = append(latency, entry)
	}

	sort.Slice(speed, func(i, j int) bool { return speed[i].Rate > speed[j].Rate })
	sort.Slice(volume, func(i, j int) bool { return volume[i].Rate > volume[j].Rate })
	sort.Slice(failures, func(i, j int) bool { return failures[i].Rate > failures[j].Rate })
	sort.Slice(tokens, func(i, j int) bool { return tokens[i].Rate > tokens[j].Rate })
	sort.Slice(latency, func(i, j int) bool { return latency[i].Rate > latency[j].Rate })

	cooldowns := g.router.GetAllCooldowns()
	circuits := g.router.GetAllCircuits()
	q := r.URL.Query().Get("q")
	if q != "" {
		cooldowns = filterMap(cooldowns, func(k string, cd CooldownEntry) bool {
			return dashboardErrorMatches(q, k, cd.LastError)
		})
		circuits = filterMap(circuits, func(k string, cb *CircuitBreaker) bool {
			return dashboardErrorMatches(q, k, "")
		})
	}

	resp := dashboardResponse{
		Chains:         chains,
		Speed:          speed,
		Volume:         volume,
		Failures:       failures,
		Tokens:         tokens,
		Latency:        latency,
		Inflight:       g.inflight.Snapshot(),
		Window:         string(win),
		Now:            time.Now(),
		Generated:      time.Now(),
		CircuitBreaker: g.router.CircuitBreakerEnabled(),
		Cooldowns:      cooldowns,
		Circuits:       circuits,
		SqliteStats:    g.router.GetAllSqliteStats(),
		ProxySources:   g.proxy.ProxySourceStats(),
		Tor:            g.proxy.ProxyTorStatus(),
		IsProxy:        g.isProxy,
	}

	if g.configPath != "" {
		if info, err := os.Stat(g.configPath); err == nil {
			resp.ConfigUpdatedAt = info.ModTime()
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func (g *GatewayContext) HandleAdminChains(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	cfg := g.config.Load()
	if cfg == nil {
		writeAPIError(w, http.StatusInternalServerError, "Config not loaded", "server_error", "no_config") // admin
		return
	}

	switch r.Method {
	case http.MethodGet:
		w.Header().Set("Content-Type", "application/json")
		chains := make(map[string][]ModelEndpoint)
		for k, m := range cfg.Models {
			chains[k] = m.Chain
		}
		json.NewEncoder(w).Encode(chains)

	case http.MethodPut, http.MethodPost:
		var reqChains map[string][]ModelEndpoint
		if err := json.NewDecoder(r.Body).Decode(&reqChains); err != nil {
			writeAPIError(w, 400, "Invalid JSON body", "invalid_request_error", "bad_json")
			return
		}

		newCfg := *cfg
		newModels := make(map[string]ModelConfig, len(cfg.Models))
		for k, m := range cfg.Models {
			newModels[k] = m
		}

		for modelKey, newChain := range reqChains {
			if len(newChain) == 0 {
				writeAPIError(w, 400, fmt.Sprintf("Chain for model %q cannot be empty", modelKey), "invalid_request_error", "empty_chain")
				return
			}
			mCfg := newModels[modelKey]
			mCfg.Chain = newChain
			newModels[modelKey] = mCfg
		}
		newCfg.Models = newModels

		if err := SaveConfig(g.configPath, &newCfg); err != nil {
			writeAPIError(w, 400, err.Error(), "invalid_request_error", "validation_error")
			return
		}

		loaded, err := LoadConfig(g.configPath)
		if err != nil {
			writeAPIError(w, http.StatusInternalServerError, "Failed to reload config", "server_error", "reload_failed") // admin
			return
		}
		g.ReloadConfig(loaded)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"status": "ok", "chains": reqChains})

	default:
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
	}
}
