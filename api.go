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
	"math"
	"net"
	"net/http"
	"os"
	"slices"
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
	FailoverAuthShape   FailoverReason = "auth_shape"   // upstream refused the credential header shape (invalid_token)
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

// proxyCooldown is how long a proxy is marked down after a transport-layer
// failure. The endpoint is not demoted for proxy errors -- only the proxy is.
const proxyCooldown = 30 * time.Second

// maxSessionInterruption is the contract this gateway makes to a client: once
// a session has stopped receiving output, it either gets resumed output from
// another model in the fallback chain or gets a terminal failure within 30s.
// It is the ceiling applied to every failure and every attempt
// is clamped to the interruption budget left, so the cumulative walk cannot
// exceed it either.
//
// It is also the hard ceiling on the per-provider `max_interruption` setting:
// a provider may shorten the window, never lengthen it past this.
const maxSessionInterruption = 60 * time.Second

// minContextTimeout is the floor on every deadline the GATEWAY derives by
// itself.
//
// A deadline shorter than this kills a healthy-but-slow provider and the
// failure surfaces as the upstream's "context deadline exceeded" instead of a
// fallback. 30s is the window the gateway already promises its clients
// (maxSessionInterruption), so no attempt the gateway sizes itself may be cut
// off before it.
//
// The floor applies to the DEADLINE, not to the client's patience: the walk's
// wall-clock budget is scaled to fit (see fallbackBudget), and a request that
// runs out of budget is answered with a degraded completion rather than a
// deadline error.
//
// It does NOT override an OPERATOR's explicit ceiling: a provider's
// max_interruption and a provider's own timeout are honored exactly as
// configured. They are deliberate "fail over faster" decisions, and the
// deadline they produce is internal -- it ends one attempt, the walk falls
// back, and no client ever sees it.
//
// The one deliberate exception is the stream idle watchdog
// (Proxy.SetStreamIdleTimeout): it is a liveness detector for a stream that
// stopped producing tokens, not a deadline the client observes, and it never
// reports a context deadline.
const minContextTimeout = 30 * time.Second

// floorTimeout raises a duration to the minimum context timeout. A
// non-positive duration is returned unchanged: it means "no timeout" or "no
// budget left", and that distinction belongs to the caller, not to the floor.
func floorTimeout(d time.Duration) time.Duration {
	if d <= 0 || d >= minContextTimeout {
		return d
	}
	return minContextTimeout
}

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
	allowNoAuth   bool     // explicit opt-in to unauthenticated mode (-allow-no-auth)
	metrics       *Metrics // Prometheus-style metrics; nil in tests that don't need it
	inflight      *inflightTracker
	isProxy       bool // true for airouter-proxy (standalone provider proxy)
	// Stale-while-revalidate cache: the last successful response body per
	// session, served when the entire fallback chain is exhausted so the
	// client still gets a usable answer instead of a degraded message.
	lastRespMu sync.Mutex
	lastResp   map[string]*cachedResponse

	// discoverPorts, when non-nil, overrides the listening-port set used
	// by the web-chat discovery handler. Nil in production (enumerate
	// this host); tests inject a fixed list for a hermetic, fast scan.
	discoverPorts func() []int

	// ccQuota tracks Command Code quota-window exhaustion (5-hour/weekly/
	// monthly/daily) observed from 429 refusals. The shim records into it and
	// orders failover by it; the admin quota endpoint publishes it.
	ccQuota *ccQuotaTracker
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
		ccQuota:       newCCQuotaTracker(),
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

// ResetTestErrors clears every endpoint error count so a test pass starts from
// a clean ranking. Normal code should not call this.
func (g *GatewayContext) ResetTestErrors() {
	g.router.ClearErrors("")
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

// cycleExhaustedRetryAfter is the backoff hint sent with a cycle-exhausted
// answer. It is short on purpose: the walk has already spent a full cycling
// window proving the chain is dark, so the client should come back soon rather
// than treat the profile as gone.
const cycleExhaustedRetryAfter = 5 * time.Second

// cycleExhaustedMessage explains, in one line, why a walk that cycled its whole
// chain is being answered with a failure instead of being held open.
func cycleExhaustedMessage(elapsed time.Duration) string {
	return fmt.Sprintf("no model in the requested profile answered within %s; the gateway stopped cycling and this request was not served", elapsed.Round(time.Second))
}

// writeCycleExhausted answers a walk that spent every cycling window it is
// allowed. It is deliberately NOT the empty-200 degraded completion: that answer
// is invisible -- a client handed a successful-looking empty message retries the
// same body forever, which is the client-side loop the cycling policy exists to
// prevent. A visible failure lets the client back off and come back to a chain
// that has had time to recover. A stale session response is still served when
// one exists: stale content beats a failure every time.
func (g *GatewayContext) writeCycleExhausted(w http.ResponseWriter, sessionID string, elapsed time.Duration) {
	if body, ok := g.lastStaleResponse(sessionID); ok {
		if g.metrics != nil {
			g.metrics.DegradedFallback("stale")
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Airouter-Degraded", "stale")
		w.WriteHeader(200)
		_, _ = w.Write(body)
		return
	}
	if g.metrics != nil {
		g.metrics.DegradedFallback("cycle-exhausted")
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Airouter-Degraded", "cycle-exhausted")
	w.Header().Set("Retry-After", "5")
	w.WriteHeader(http.StatusServiceUnavailable)
	_ = json.NewEncoder(w).Encode(ErrorResponse{
		Error: ErrorDetail{
			Message: cycleExhaustedMessage(elapsed),
			Type:    "service_unavailable_error",
			Code:    "503",
		},
	})
}

// writeCycleExhaustedSSE terminates a streaming walk that spent every cycling
// window with an explicit SSE error event followed by the single [DONE]
// sentinel, so a client listening to a silent stream is told why it ended
// instead of parsing an empty success.
func writeCycleExhaustedSSE(w http.ResponseWriter, flusher http.Flusher, elapsed time.Duration) {
	writeSSEError(w, flusher, cycleExhaustedMessage(elapsed))
	fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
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

// upstreamFailureMessage renders an upstream failure for a client.
//
// A context deadline must never reach the client verbatim: "context deadline
// exceeded" reads as "the gateway gave up on you", and it is the exact text
// the 30s minimum exists to stop producing. A timeout is reported as a
// timeout; every other failure keeps its own message, which is what an
// operator needs to debug it.
func upstreamFailureMessage(err error) string {
	if err == nil {
		return "upstream request failed"
	}
	if errors.Is(err, context.DeadlineExceeded) || isTimeoutFailure(err) {
		return "upstream request timed out"
	}
	return err.Error()
}

// computeAttemptBase computes the per-attempt timeout base for an upstream call,
// enforcing the provider's max_interruption ceiling, large-context prefill overrides,
// protocol-specific floors (Command Code), and adaptive latency.
// The caller must still clamp with walk.attemptTimeout(minDuration(base, attemptCeiling(tokens))).
func (g *GatewayContext) computeAttemptBase(ep ModelEndpoint, timeout time.Duration, tokens int) time.Duration {
	ceiling := g.providerMaxInterruption(ep.Provider)
	if tokens >= largeContextTokens && ceiling < timeout {
		ceiling = timeout
	}
	perAttemptBase := timeout
	if g.proxy.effectiveProtocol(&ep) == protocolCommandCode {
		if ceiling > perAttemptBase {
			perAttemptBase = ceiling
		}
	} else {
		perAttemptBase = minDuration(timeout, ceiling)
	}
	if avgLat := g.router.AvgLatency(ep); avgLat > 0 {
		adaptive := avgLat * 2
		if adaptive > perAttemptBase {
			perAttemptBase = adaptive
		}
		// For non-CommandCode providers, adaptive timeout must not exceed
		// the provider's max_interruption ceiling: an explicit config knob
		// must win over an observed-latency heuristic.
		if g.proxy.effectiveProtocol(&ep) != protocolCommandCode && perAttemptBase > ceiling {
			perAttemptBase = ceiling
		}
	}
	return perAttemptBase
}

// behind the named endpoint, read from the live config and clamped to the
// global maxSessionInterruption.
//
// It is the value that bounds this provider's per-attempt timeout and its share
// of the fallback budget. Every fallback loop asks the endpoint it is about
// to use rather than a single global constant, so a provider configured for a
// short interruption window (a local ollama endpoint that answers in
// milliseconds) does not hold a client open for 30s on a single attempt.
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
	// The upstream's own status and body live on the ProviderError wrapper.
	// The streaming surfaces have no status of their own and used to report
	// every refusal as "status=0", which is what made the log unreadable: a
	// 429 quota exhaustion, a 401 dead key and a 400 malformed request were
	// indistinguishable in the line an operator reads.
	statusCode, body = resolveUpstreamStatus(err, statusCode, body)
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

// resolveUpstreamStatus fills in the upstream's own status and body when the
// caller has none. The ProviderError wrapper carries both (proxy.go builds it
// with the upstream's status code and error body), and the streaming surfaces
// pass a zero status because the failure arrives as an error value rather
// than as a response.
func resolveUpstreamStatus(err error, statusCode int, body string) (int, string) {
	if statusCode != 0 {
		return statusCode, body
	}
	var provErr *ProviderError
	if errors.As(err, &provErr) {
		if provErr.StatusCode != 0 {
			statusCode = provErr.StatusCode
		}
		if len(body) == 0 && len(provErr.Body) > 0 {
			body = string(provErr.Body)
		}
	}
	return statusCode, body
}

// logContextSubset reports, once per request, when the request's size
// excludes part of the chain.
//
// The fallback log alone cannot tell "the providers are down" from "this
// conversation no longer fits the models that are up": the excluded endpoints
// never appear in it, because they were never tried. One line naming the
// subset that CAN serve the request is the difference between a five-minute
// puzzle and a one-line answer.
func (g *GatewayContext) logContextSubset(sessionID, logicalModel string, tokens int) {
	if tokens <= 0 {
		return
	}
	eligible, total := g.router.ContextEligible(logicalModel, tokens)
	if total == 0 || len(eligible) == 0 || len(eligible) == total {
		return
	}
	log.Printf("[debug] session=%s model=%s -> ~%d tokens fit only %d of %d chain members (%s)",
		sessionID, logicalModel, tokens, len(eligible), total, strings.Join(eligible, ", "))
}

// recordMidStreamFallback is the user-visible subset of recordFallback:
// the last model died after content had already reached the client, so the
// gateway replayed its partial output on the next model. It lets operators
// count, independently, how often a customer-visible seam occurs.
func (g *GatewayContext) recordMidStreamFallback(ep *ModelEndpoint, err error, statusCode int, body string) {
	statusCode, body = resolveUpstreamStatus(err, statusCode, body)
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

// recordEndpointError increments the endpoint-error counter. It is a no-op
// when metrics is nil.
func (g *GatewayContext) recordEndpointError() {
	if g.metrics != nil {
		g.metrics.EndpointError()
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
	}
}

// recordQuotaRefusal folds a Command Code quota-window refusal observed on one
// attempt into the metrics/rollup counters, so the dashboard shows quota
// pressure per endpoint per day. A nil or non-quota refusal is a no-op; a
// gateway without metrics is a no-op (the Command Code shim's own tracker and
// admin endpoint do not depend on this).
//
// It records against the KEY's API scope the way the routing reorder does: a
// per-model refusal (rateLimit.model set, the free-model daily cap) only
// pressures that model; an account-level refusal pressures every model on the
// key. It never parks anything and never demotes in the ranking -- the quota
// tracker does that through its own ordering, kept separate from the health
// score.
func (g *GatewayContext) recordQuotaRefusal(ep *ModelEndpoint, r *ccQuotaRefusal) {
	if g == nil || g.metrics == nil || ep == nil || r == nil || !r.IsQuota {
		return
	}
	scope := ep.Key()
	if r.Model != "" {
		scope = ep.Key() + "/" + r.Model
	}
	g.metrics.recordQuotaRefusalCount(scope, 1)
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
// whole group out of rotation for every client; the per-endpoint error count
// still demotes a model that fails repeatedly.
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
	// milliseconds and the per-endpoint error count is enough, while penalising
	// the host for it would also demote sibling models that share a local test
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

// bodySessionID derives a session identifier from a request body by hashing
// the logical model plus the opening of the conversation: the first system
// message and the first user message. Appended turns cannot move the anchor,
// so a multi-turn conversation keeps one session (and its sticky model) for
// its whole life.
//
//   - A client re-sending the same request (e.g. after a network timeout
//     before any flush reached the client) gets the same session and the
//     same sticky model choice, so the request is idempotent from the
//     gateway's perspective.
//   - Mid-stream failures that the gateway retries by re-issuing the request
//     with an appended assistant message continue the session: the anchor is
//     the OPENING of the conversation, not the tail, so appending turns does
//     not change the id. The retry loop also captures sessionID once before
//     the loop and never recomputes it from the mutated body.
//   - Each distinct conversation (a different opening, or a different model)
//     maps to its own session. Two conversations that share a model and both
//     open on the same system and user message share a session; that is the
//     unavoidable price of a content-derived id and is the same tradeoff the
//     OpenCode upstream session anchor makes.
//
// When no system or user message exists the whole messages array is hashed
// instead, and a body with no usable anchor falls back to a hash of the whole
// body (see the `body:` prefix).
//
// Fields that don't affect the conversation identity (temperature, stream,
// max_tokens, metadata, etc.) are intentionally NOT part of the fingerprint,
// so a client that re-sends the same conversation with minor knobs changed
// still gets the same session.
//
// The hash is content-addressed, so there's no risk of an unauthenticated
// client injecting a chosen ID to manipulate routing.
func bodySessionID(body []byte) string {
	return bodySessionIDScanned(body, nil)
}

// bodySessionIDScanned is bodySessionID against a cached scan; a nil or
// unusable scan scans here, so every legacy caller keeps its behavior.
func bodySessionIDScanned(body []byte, s *bodyScan) string {
	// Only look at fields that identify the conversation: model + messages.
	// Both are hashed where they lie in the raw body, so the fingerprint
	// costs one pass over the bytes instead of a decode-and-re-encode round
	// trip that copied the whole conversation twice. That round trip was
	// the single biggest source of garbage in the gateway: every request
	// paid it, and a long body paid it again for every fallback attempt.
	if s == nil || !s.ok {
		s = scanRequestBody(body)
	}
	if s.ok {
		obj := s.obj
		modelSpan, hasModel := findJSONMember(obj, "model")
		model, isString := jsonStringValue(body, modelSpan, hasModel)
		if isString && model != "" {
			msgsSpan, hasMessages := findJSONMember(obj, "messages")

			var systemSpan, userSpan jsonSpan
			var sawSystem, sawUser bool
			if hasMessages {
				// Stream the elements: the anchor is the opening turns, so
				// the walk stops after a handful of messages instead of
				// materializing every span of a long conversation. A
				// malformed element aborts the walk (the slice version set
				// elems=nil and fell through to the whole-array hash with
				// whatever anchor was already found).
				var scratch []jsonSpan
				jsonArrayElementSpans(body, msgsSpan, func(start, end int) bool {
					m, scr, ok := jsonObjectAtScratch(body, jsonSpan{Start: start, End: end}, scratch)
					scratch = scr
					if !ok {
						return false
					}
					role := ""
					if roleSpan, found := findJSONMember(m, "role"); found {
						r, ok := jsonStringValue(body, roleSpan, found)
						if !ok {
							return false
						}
						role = r
					}
					contentSpan, contentFound := findJSONMember(m, "content")
					if !contentFound {
						return true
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
					return !(sawSystem && sawUser)
				})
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
//
// The degraded counter is bumped here, not only in the JSON path: the
// streaming surfaces answered 228 clients with an empty completion in 24
// hours while airouter_degraded_fallbacks_total stayed at 0, because nothing
// on this path touched the metric. A metric that is exposed must be
// incremented at the real path.
func writeDegradedSSE(g *GatewayContext, w http.ResponseWriter, flusher http.Flusher, message string) {
	if g != nil && g.metrics != nil {
		g.metrics.DegradedFallback("unavailable")
	}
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
	body, releaseBody, err := readRequestBodyPooled(r)
	if err != nil {
		writeAPIError(w, 400, "Failed to read request body", "invalid_request_error", "bad_request")
		g.recordRequest("", 400, time.Since(start))
		return
	}
	defer releaseBody()

	// Only the routing knobs are decoded here. The conversation is already in
	// the raw body, and decoding it copied every message's content (the
	// message unmarshaler allocates the string) purely so the timeout
	// estimate could measure it -- about a megabyte of garbage per request on
	// a long conversation. The estimate is taken from the raw bytes instead
	// (see estimateTokensFromBody) and the body is forwarded as it arrived.
	// The head is read from spans: a whole-document decode validated every
	// byte of a 550 KB conversation just to read model/stream/max_tokens,
	// and encoding/json's checkValid was the single largest CPU cost in
	// the end-to-end profile. Anything the span scanner cannot read falls
	// back to the decode, which validates and answers the same 400.
	var head chatHead
	bs := scanRequestBody(body)
	if scanned, ok := chatHeadFromScan(body, bs); ok {
		head = scanned
	} else {
		var decoded struct {
			Model     string `json:"model"`
			Stream    bool   `json:"stream"`
			MaxTokens *int   `json:"max_tokens"`
		}
		if err := json.Unmarshal(body, &decoded); err != nil {
			writeAPIError(w, 400, "Invalid JSON", "invalid_request_error", "bad_json")
			g.recordRequest("", 400, time.Since(start))
			return
		}
		head = chatHead(decoded)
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
			body, bs = injectMaxTokensScanned(body, bs, def)
		}
	}

	sessionID := bodySessionIDScanned(body, bs)

	tokens := estimateTokensScanned(body, bs)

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
	g.logContextSubset(sessionID, req.Model, tokens)

	if req.Stream {
		g.handleStream(w, r, body, req, sessionID, tokens, bs)
	} else {
		g.handleCompletion(w, r, body, req, sessionID, tokens, bs)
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

// readRequestBodyPooled is readRequestBody over a requestBodyBufPool buffer:
// the production handlers' bodies are the single largest allocation per
// request (62% of allocated bytes on the large-chat profile), and pooling
// them removes the malloc+zeroing of the whole conversation per request.
// Ownership transfers to the caller, who must invoke release once the body
// is dead (the handlers defer it right after the read; every body use --
// scan spans, preview windows, inject -- ends before the handler returns).
// release is idempotent. A chunked body (no Content-Length) is read with
// io.ReadAll and its release is a no-op: there is no pooled array to return.
// If the read grows past the declared length the final (grown) array is the
// one returned; a body later reallocated by injectMaxTokens leaves the older
// array to release, which is still exclusively owned at that point.
func readRequestBodyPooled(r *http.Request) ([]byte, func(), error) {
	if r.ContentLength <= 0 {
		b, err := io.ReadAll(r.Body)
		return b, func() {}, err
	}
	bp := requestBodyBufPool.Get().(*[]byte)
	buf := *bp
	want := int(r.ContentLength) + 1 + requestBodyHeadroom
	if cap(buf) < want {
		buf = make([]byte, 0, want)
		// The undersized pooled buffer is dropped (GC), mirroring
		// replaceJSONValuePooled; it happens once per size class.
	}
	buf = buf[:0]
	for {
		if len(buf) == cap(buf) {
			buf = append(buf, 0)[:len(buf)]
		}
		n, err := r.Body.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err != nil {
			if err == io.EOF {
				*bp = buf
				released := false
				release := func() {
					if released {
						return
					}
					released = true
					b := *bp
					if cap(b) <= maxPooledRequestBody {
						*bp = b[:0]
						requestBodyBufPool.Put(bp)
					}
				}
				return buf, release, nil
			}
			*bp = buf
			if cap(buf) <= maxPooledRequestBody {
				*bp = buf[:0]
				requestBodyBufPool.Put(bp)
			}
			return nil, func() {}, err
		}
	}
}

// estimateTokens approximates the request context size in tokens from the
// prompt messages. We use the heuristic of ~2 characters per token (double the
// common ~4 chars/token estimate) to be conservative about size, since we don't
// have a model-specific tokenizer available here. This drives request timeouts.
// charsPerToken is the conservative byte-to-token ratio used to estimate a
// request's size before any provider has seen it.
//
// It is deliberately BELOW the ~3.7-4.0 characters per token a BPE tokenizer
// averages on prose and code, because the estimate is also used to decide
// which endpoints are big enough to serve the request (contextFits) -- an
// overestimate there silently removes the best-ranked endpoints from the walk.
// Measured live 2026-12-05: a 550KB request was estimated at ~264k tokens and
// was therefore refused for nvidia:moonshotai/kimi-k3.1-pro (262144 window) by
// a margin of 2k tokens, while the real prompt was ~150k. The `smart` walk was
// left with the six endpoints whose windows are 1M+, every one of which was
// answering 429 free-tier refusals, so the priority ranking never got a say and
// the client timed out.
//
// 3 is above the worst realistic case (symbol-dense JSON, ~3.0) and still
// ~25% above typical prose, so a prompt is only ever under-estimated when the
// upstream is genuinely near its limit -- where a 400 is the right answer and
// the walk advances the chain.
const charsPerToken = 3

// estimateTokens estimates the size of a parsed request. It uses the same
// ratio as estimateTokensFromBody so both agree on the same prompt.
func estimateTokens(req *ChatCompletionRequest) int {
	totalChars := 0
	for _, m := range req.Messages {
		totalChars += len(m.Content)
	}
	tokens := totalChars / charsPerToken
	if tokens < 1 {
		tokens = 1
	}
	return tokens
}

// estimateTokensFromBody approximates the request context size in tokens from
// the raw request bytes. It measures the "messages" value when the body has one
// and falls back to the whole body otherwise, then applies the same
// conservative charsPerToken ratio as estimateTokens. Only bytes are measured,
// so no message content is copied; the JSON structural overhead inside the span
// is counted too, which can only raise the estimate -- and with it the
// timeout -- never shrink it below the text it encloses.
func estimateTokensFromBody(body []byte) int {
	return estimateTokensScanned(body, nil)
}

// estimateTokensScanned is estimateTokensFromBody against a cached scan.
func estimateTokensScanned(body []byte, s *bodyScan) int {
	chars := len(body)
	if s == nil || !s.ok {
		s = scanRequestBody(body)
	}
	if s.ok && s.hasMsgs {
		chars = s.messages.End - s.messages.Start
	}
	tokens := chars / charsPerToken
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
//
// The search probes for the rare `image_url` substring (9 bytes) instead of
// the full 18-byte marker: the short-needle search runs measurably faster
// per byte, and each probe hit is confirmed by the 9 bytes in front of it,
// which keeps the exact-marker semantics (a bare mention still misses).
func requestHasVision(body []byte) bool {
	for {
		i := bytes.Index(body, visionProbe)
		if i < 0 {
			return false
		}
		if i >= len(visionMarkerPrefix) && bytes.Equal(body[i-len(visionMarkerPrefix):i], visionMarkerPrefix) {
			return true
		}
		body = body[i+1:]
	}
}

var (
	visionProbe        = []byte("image_url")
	visionMarkerPrefix = []byte(`"type":"`)
)

// requestHasVisionScanned is requestHasVision against a cached scan: the
// verdict is memoized on the scan (valid for the exact bytes it was built
// from), so the handlers' one-per-request call replaces a full-body
// bytes.Index pass with a field read. A missing/unusable scan falls back
// to the plain probe.
func requestHasVisionScanned(body []byte, s *bodyScan) bool {
	if s != nil && s.ok {
		if !s.visDone {
			s.vision, s.visDone = requestHasVision(body), true
		}
		return s.vision
	}
	return requestHasVision(body)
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
	out, _ := injectMaxTokensScanned(body, nil, maxTokens)
	return out
}

// injectMaxTokensScanned is injectMaxTokens against a cached scan: the
// member lands at the end of the top-level object, which shifts no existing
// member span, so s stays valid for the returned body. When s does not
// cover this body (nil or not ok) it scans as the legacy helper did.
func injectMaxTokensScanned(body []byte, s *bodyScan, maxTokens int) ([]byte, *bodyScan) {
	if s == nil || !s.ok {
		s = scanRequestBody(body)
	}
	if !s.ok {
		return body, s
	}
	if _, found := findJSONMember(s.obj, "max_tokens"); found {
		return body, s
	}
	val, err := json.Marshal(maxTokens)
	if err != nil {
		return body, s
	}
	return insertJSONMemberReusing(body, s.obj.End, "max_tokens", val), s
}

// previewSnippets returns (first30, last30, tags) from the conversation text
// in the raw request body. System messages are skipped: their prompt is
// identical across sessions and would not distinguish one from another.
// tags are the most frequent content words, to hint at the session's topic.
// Edge punctuation is trimmed from each tag and punctuation-only tokens are
// excluded entirely, so a tag always carries a letters/digits core. Best-
// effort: it never fails the request.
//
// Cost is bounded by the preview windows, not by the body: the first pass
// stops at the head of the conversation once the first 30 words are retained,
// and the last window is collected from a bounded tail of messages walked
// backwards from the end of the messages array. A long conversation is never
// scanned word by word -- only its opening and its closing turns are. An
// abnormally large single trailing message could in principle hide a window
// worth of older words behind the tail bound; the preview is a dashboard hint
// and degrades to the newest turns rather than paying a whole-body scan.
func previewSnippets(body []byte) (string, string, []string) {
	return previewSnippetsScanned(body, nil)
}

// previewSnippetsScanned is previewSnippets against a cached scan.
func previewSnippetsScanned(body []byte, s *bodyScan) (string, string, []string) {
	if s == nil || !s.ok {
		s = scanRequestBody(body)
	}
	if !s.ok || !s.hasMsgs {
		return "", "", nil
	}
	msgsSpan := s.messages
	if msgsSpan.Start < 0 || msgsSpan.End > len(body) || msgsSpan.Start >= msgsSpan.End || body[msgsSpan.Start] != '[' {
		return "", "", nil
	}
	const n = 30
	var acc previewAcc
	// First window: stream the elements and stop as soon as 30 words are
	// retained. jsonArrayElementSpans reports false for both "stopped" and
	// "malformed"; the window collected so far is kept either way, which is
	// the best-effort contract this function has always had.
	jsonArrayElementSpans(body, msgsSpan, func(start, end int) bool {
		feedPreviewMessage(body, jsonSpan{Start: start, End: end}, &acc)
		return acc.firstN < n
	})
	if acc.total == 0 {
		return "", "", nil
	}
	// Last window: a fresh accumulator, fed with the trailing messages in
	// array order until its ring is full (or the tail bound is reached).
	// Its `first` window is not used; its `last` ring holds exactly the last
	// min(total, 30) words of the walked tail, in order. The tail bound (30
	// messages) keeps the walk off the middle of a long conversation; a
	// single trailing message that alone cannot fill the ring simply leaves
	// the window short, which is the documented best-effort contract.
	var tail previewAcc
	// Only the walked tail's last 30 words survive in the ring, so feeding
	// every word of every kept message through it (30 messages x ~360
	// words on a long conversation) mostly writes words to evict them.
	// Collect newest-first instead: gather words from the newest kept
	// message backward until 30 are held, then install that window in
	// chronological order — the identical ring contents and lastPos the
	// forward feed produced (older words occupied the slots before the
	// window and were overwritten by it). tail.total is exact when the
	// walk reached the array start (older kept messages are counted, not
	// fed); on a long conversation the caller replaces it with a sentinel
	// and only the ring matters, so older messages are not even counted.
	kept := make([]jsonSpan, 0, n)
	tailWalkedAll := jsonArrayTailSpans(body, msgsSpan, 30, func(start, end int) bool {
		kept = append(kept, jsonSpan{Start: start, End: end})
		return true
	})
	{
		// rev collects the window newest-first. It is pre-grown because
		// the append-growth ladder was ~40% of this walk's allocations.
		rev := make([][]byte, 0, n)
		var msgWords [][]byte
		fedWords := 0
		var csc []jsonSpan
		for i := len(kept) - 1; i >= 0 && len(rev) < n; i-- {
			msgWords, csc = collectPreviewWordsInMessage(body, kept[i], msgWords[:0], csc)
			fedWords += len(msgWords)
			for j := len(msgWords) - 1; j >= 0 && len(rev) < n; j-- {
				rev = append(rev, msgWords[j])
			}
		}
		// Install the window: rev[:n] is newest-first; chronological order
		// is its reverse. tail.lastPos lands where the forward feed left
		// it: with only the window fed, slots are 0..len-1 chronological
		// and lastPos == len(window)%n (0 when full), so the reader's
		// (lastPos+i)%n walk yields the window in order.
		win := len(rev)
		if win > n {
			win = n
		}
		for j := 0; j < win; j++ {
			tail.last[j] = rev[win-1-j]
		}
		tail.lastPos = win % n
		tail.total = fedWords
		if tailWalkedAll {
			// fedWords counts only retained words; the true total needs
			// every kept word: the unretained prefix of fed messages and
			// all of the older kept messages. Count them (counts only —
			// no ring writes); this runs only when the tail walk reached
			// the array start, i.e. short conversations.
			tail.total = 0
			for i := range kept {
				c, scr := countPreviewWordsInMessage(body, kept[i], csc)
				csc = scr
				tail.total += c
			}
		}
	}
	if tail.total > 0 {
		copy(acc.last[:], tail.last[:])
		acc.lastPos = tail.lastPos
		// acc.total must be the conversation's true word count whenever it is
		// known, or previewTags (which decides window overlap from it) double-
		// counts or drops words. It is known when either pass walked to the
		// end of the array:
		switch {
		case acc.firstN < n:
			// The head pass retained every word it fed and stopped short of
			// 30, so it reached the end: acc.total already counts them all.
		case tailWalkedAll:
			// The head stopped early but the tail fed every message, so its
			// total is the conversation's.
			acc.total = tail.total
		default:
			// Long conversation: neither pass saw the middle. The windows are
			// disjoint (>60 words exist), which is all previewTags needs.
			acc.total = 2*n + 1
		}
	}
	first30 := joinPreviewWindow(acc.first[:acc.firstN])
	sb := make([]byte, 0, 256)
	nLast := acc.total
	if nLast > n {
		nLast = n
	}
	start := 0
	if acc.total > n {
		start = acc.lastPos
	}
	for i := 0; i < nLast; i++ {
		if i > 0 {
			sb = append(sb, ' ')
		}
		sb = append(sb, acc.last[(start+i)%n]...)
	}
	return first30, string(sb), previewTags(&acc)
}

// feedPreviewMessage feeds one message element's text parts into acc. System
// messages are skipped by the caller-visible contract of previewSnippets (the
// system prompt is identical across sessions); a message whose object cannot
// be scanned contributes nothing.
func feedPreviewMessage(body []byte, elem jsonSpan, acc *previewAcc) {
	m, scr, ok := jsonObjectAtScratch(body, elem, acc.scratch)
	acc.scratch = scr
	if !ok {
		return
	}
	if roleSpan, found := findJSONMember(m, "role"); found {
		if jsonStringIs(body, roleSpan, "system") {
			return
		}
	}
	contentSpan, contentFound := findJSONMember(m, "content")
	if !contentFound {
		return
	}
	if contentSpan.Start < 0 || contentSpan.End > len(body) || contentSpan.Start >= contentSpan.End {
		return
	}
	switch body[contentSpan.Start] {
	case '"':
		addPreviewWords(body, contentSpan, acc)
	case '[':
		arrElems, ok := jsonArrayElements(body, contentSpan)
		if !ok {
			return
		}
		for _, ae := range arrElems {
			am, scr2, ok := jsonObjectAtScratch(body, ae, acc.scratch)
			acc.scratch = scr2
			if !ok {
				continue
			}
			// text parts carry "text"; some shapes use "content"
			if tSpan, found := findJSONMember(am, "text"); found {
				addPreviewWords(body, tSpan, acc)
			} else if tSpan, found := findJSONMember(am, "content"); found {
				if tSpan.Start >= 0 && tSpan.End <= len(body) && tSpan.Start < tSpan.End && body[tSpan.Start] == '"' {
					addPreviewWords(body, tSpan, acc)
				}
			}
		}
	}
}

// previewTags derives the topic tags from the words the windows retained:
// the first 30 and the last 30 of the conversation. Counting every word of
// a long body for a dashboard hint cost a map hash and a stop-word binary
// search per word (80% of previewSnippets on a 550 KB body); the retained
// windows are the opening and the newest turn, which is what the panel
// shows, so the tags describe the same text. A short conversation's words
// are all retained, so its tags are unchanged.
func previewTags(acc *previewAcc) []string {
	const maxTagWords = 60
	const n = 30
	counts := make(map[string]int32, 16)
	values := make([]int32, 0, maxTagWords)
	var feed func(w []byte)
	feed = func(w []byte) {
		if len(w) == 0 {
			return
		}
		core := w
		for len(core) > 0 && isPreviewEdgePunct(core[0]) {
			core = core[1:]
		}
		for len(core) > 0 && isPreviewEdgePunct(core[len(core)-1]) {
			core = core[:len(core)-1]
		}
		if len(core) <= 2 || !previewCoreHasLetter(core) || previewStopWord(core) {
			return
		}
		if hasASCIIUpper(core) {
			key := lowerASCII(core)
			if idx, ok := counts[key]; ok {
				values[idx]++
			} else if len(counts) < maxTagWords {
				counts[key] = int32(len(values))
				values = append(values, 1)
			}
			return
		}
		if idx, ok := counts[string(core)]; ok {
			values[idx]++
		} else if len(counts) < maxTagWords {
			counts[string(core)] = int32(len(values))
			values = append(values, 1)
		}
	}
	for _, w := range acc.first[:acc.firstN] {
		feed(w)
	}
	// The last ring overlaps the first window when the conversation is
	// short (total <= 60): those words are already counted once above, so
	// only the tail beyond the first window is fed. When the conversation
	// is long the windows are disjoint and the whole last ring counts.
	if acc.total > n {
		overlap := 0
		if acc.total < 2*n {
			overlap = 2*n - acc.total
		}
		for i := overlap; i < n; i++ {
			feed(acc.last[(acc.lastPos+i)%n])
		}
	}
	return topPreviewTags(counts, values, maxPreviewTags)
}

// previewAcc is the streaming first/last window state. The words are
// sub-slices of the request body, not copies: the windows cost no allocation
// and the body outlives them.
type previewAcc struct {
	first   [30][]byte
	last    [30][]byte
	firstN  int
	lastPos int
	total   int
	// scratch backs the message-object scans in feedPreviewMessage: one
	// allocation per preview walk instead of one per message object.
	scratch []jsonSpan
}

// addPreviewWords feeds the JSON string at span through the first/last word
// windows. The string is decoded in place and split on whitespace without
// allocating a decoded copy of the whole part. Tags are NOT counted here:
// they are derived from the retained windows afterwards (previewTags), so
// the per-word cost is a ring write, not a map hash.
func addPreviewWords(body []byte, span jsonSpan, acc *previewAcc) {
	if span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 || body[span.Start] != '"' {
		return
	}
	raw := body[span.Start+1 : span.End-1]
	for i := 0; i < len(raw); {
		i = previewSkipSpaces(raw, i)
		if i >= len(raw) {
			break
		}
		start := i
		var hasEsc bool
		i, hasEsc = previewWordEnd(raw, i)
		w := raw[start:i]
		// Escaped words are rare in prose; unescaping one is needed so the
		// window carries the decoded text. A decoded word may contain
		// whitespace (\t, \n, ...), which Fields treats as a separator.
		if hasEsc {
			var s string
			if err := json.Unmarshal(append(append([]byte{'"'}, w...), '"'), &s); err != nil {
				continue
			}
			// A decoded word may contain whitespace (\t, \n, ...): feed
			// each field of it separately, exactly as Fields would.
			for sub := range strings.FieldsSeq(s) {
				addPreviewWord(acc, []byte(sub))
			}
			continue
		}
		addPreviewWord(acc, w)
	}
}

// addPreviewWord records one whitespace-delimited word in the first window
// (until it fills) and in the last-words ring. It does no tag bookkeeping:
// previewTags derives tags from the retained windows once the walk ends.
func addPreviewWord(acc *previewAcc, w []byte) {
	if len(w) == 0 {
		return
	}
	if acc.firstN < len(acc.first) {
		acc.first[acc.firstN] = w
		acc.firstN++
	}
	acc.last[acc.lastPos] = w
	acc.lastPos = (acc.lastPos + 1) % len(acc.last)
	acc.total++
}

// isPreviewEdgePunct reports whether c is an ASCII special character or
// punctuation byte stripped from a tag's edges. The set is printable ASCII
// minus letters and digits: anything else (space, control, non-ASCII bytes)
// is not punctuation here and stays in the tag. The windows are not trimmed:
// only the tag key is.
func isPreviewEdgePunct(c byte) bool {
	if c >= 0x21 && c <= 0x2f || c >= 0x3a && c <= 0x40 ||
		c >= 0x5b && c <= 0x60 || c >= 0x7b && c <= 0x7e {
		return true
	}
	return false
}

// previewCoreHasLetter reports whether a trimmed tag core contains an ASCII
// letter. A core without one is digits/punctuation only (123, 3.14159) and
// carries no more topic information than a punctuation-only token does.
func previewCoreHasLetter(core []byte) bool {
	for _, c := range core {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' {
			return true
		}
	}
	return false
}

// isPreviewSpace matches the whitespace JSON strings can carry unescaped.
func isPreviewSpace(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r':
		return true
	}
	return false
}

// previewStopWords are common English/JSON/code words that say nothing about
// a session's topic. Sorted for a binary search: a map would be a heap hash
// per word, and this table never changes.
var previewStopWords = []string{
	"about", "all", "also", "and", "are", "assistant", "but", "can", "content",
	"could", "did", "does", "false", "for", "from", "get", "got", "has", "have",
	"her", "here", "how", "into", "json", "just", "let", "like", "made", "make",
	"message", "messages", "model", "more", "most", "need", "not", "now",
	"null", "one", "only", "our", "out", "role", "see", "should", "some",
	"such", "system", "text", "than", "that", "the", "their", "them", "then",
	"there", "these", "they", "this", "those", "true", "type", "use", "used",
	"user", "using", "very", "want", "was", "what", "when", "where", "which",
	"while", "who", "why", "will", "with", "would", "yes", "you", "your",
}

// previewStopWord reports whether w (any case) is a stop word. The compare
// folds case on the fly, so it allocates nothing.
func previewStopWord(w []byte) bool {
	i, j := 0, len(previewStopWords)
	for i < j {
		k := (i + j) / 2
		switch c := foldCompare(previewStopWords[k], w); {
		case c < 0:
			i = k + 1
		case c > 0:
			j = k
		default:
			return true
		}
	}
	return false
}

// foldCompare compares an ASCII-lowercase reference to w, folding w's case.
func foldCompare(ref string, w []byte) int {
	for i := 0; i < len(ref) && i < len(w); i++ {
		c := w[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if ref[i] != c {
			if ref[i] < c {
				return -1
			}
			return 1
		}
	}
	return len(ref) - len(w)
}

// previewFoldKey is w lowercased, for use as the tag table's key. The
// all-lowercase path is allocation-free (Go does not allocate a string
// conversion used only as a map key).
func previewFoldKey(w []byte) string {
	for _, c := range w {
		if c >= 'A' && c <= 'Z' {
			return lowerASCII(w)
		}
	}
	return string(w)
}

func hasASCIIUpper(w []byte) bool {
	for _, c := range w {
		if c >= 'A' && c <= 'Z' {
			return true
		}
	}
	return false
}

// lowerASCII lowercases ASCII letters and copies the rest; it allocates one
// short string per candidate word only.
func lowerASCII(w []byte) string {
	b := make([]byte, len(w))
	for i, c := range w {
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b[i] = c
	}
	return string(b)
}

// maxPreviewTags bounds the per-session tag list.
const maxPreviewTags = 8

// topPreviewTags returns the most frequent words, ties broken by the word
// itself so the list is a pure function of the counts. R87: the sort runs on
// a stack tag array (no sort.Slice closure/reflection) and orders (count,
// word) with slices.SortFunc over the same comparator.
func topPreviewTags(counts map[string]int32, values []int32, limit int) []string {
	if len(counts) == 0 {
		return nil
	}
	type tag struct {
		word  string
		count int32
	}
	var buf [64]tag
	tags := buf[:0]
	tags = slices.Grow(tags, len(counts))
	for w, idx := range counts {
		tags = append(tags, tag{w, values[idx]})
	}
	slices.SortFunc(tags, func(a, b tag) int {
		if a.count != b.count {
			if a.count > b.count {
				return -1
			}
			return 1
		}
		switch {
		case a.word < b.word:
			return -1
		case a.word > b.word:
			return 1
		}
		return 0
	})
	if len(tags) > limit {
		tags = tags[:limit]
	}
	words := make([]string, len(tags))
	for i, tg := range tags {
		words[i] = tg.word
	}
	return words
}

// joinPreviewWindow joins the collected words with single spaces.
func joinPreviewWindow(words [][]byte) string {
	size := 0
	for _, w := range words {
		size += len(w) + 1
	}
	b := make([]byte, 0, size)
	for i, w := range words {
		if i > 0 {
			b = append(b, ' ')
		}
		b = append(b, w...)
	}
	return string(b)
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
			if len(tc.nameB) == 0 {
				continue
			}
			m := map[string]interface{}{}
			if len(tc.idB) > 0 {
				m["id"] = tc.ID()
			}
			if len(tc.typB) > 0 {
				m["type"] = tc.Type()
			}
			fn := map[string]interface{}{
				"arguments": tc.Arguments(),
			}
			if len(tc.nameB) > 0 {
				fn["name"] = tc.Name()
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
// connection (not an upstream/server fault), so a client hang-up is never
// charged to a healthy model as an error.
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
// low-speed timeout clients such as maki apply to a stream, and at or below
// 1s so the client sees a stream update at least once per second.
const prefillKeepalive = time.Second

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

// requestTimeout returns a timeout that scales with the request context size:
// 30s for up to 1000 tokens, plus 1s for each additional 10000 tokens (ceil
// division), capped at maxRequestAttemptTimeout.
//
// The base is minContextTimeout, not a few seconds: an attempt that is cut
// off before the window the gateway promised its client is what surfaces
// "context deadline exceeded" upstream instead of a clean fallback.
//
// The cap is part of the timeout calculation, not a separate transport limit:
// a larger prompt still gets a larger allowance up to the cap, but no single
// attempt may consume the complete interruption budget. The fallback walk
// clamps each later attempt to the budget that is actually left.
func requestTimeout(tokens int) time.Duration {
	const base = minContextTimeout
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
// shipped config is 82 (smart), 145 (work), 115 (large). Combined with the
// 30s per-attempt floor, that is a theoretical 41 minutes of retrying before a
// client sees anything. Measured on 2026-09-29: a 4-token `smart` request
// whose providers were all timing out took 62.6s, walking 20+ endpoints at 5s
// apiece. The client just sees a hung request.
//
// A recorded error only demotes an endpoint's rank, so nothing is skipped:
// every request can walk all of them. That is exactly why this bound exists,
// and it is most visible right after a restart, when the error state is empty.
//
// The bound is enforced against the DEAD time the client spends waiting (see
// budgetState.spent), not against the whole request: output that reached the
// client ends the interruption, so a long generation is never charged here.
const maxFallbackWallClock = maxSessionInterruption

// cycleWallClock is the ceiling on how long a request may keep CYCLING its
// chain. It is half the chain's endpoint count at the per-attempt floor every
// endpoint is allowed (minContextTimeout, 30s): a 10-endpoint chain gets
// 5 x 30s = 150s.
//
// A flat ceiling was the defect: with the shipped `smart` chain (25 endpoints
// once every provider API key is expanded) a 60s cap stopped the walk after two
// attempts and called a live chain dead, while 24 endpoints it never reached
// were still healthy. The ceiling has to scale with the number of models that
// can answer, or a long chain is never actually walked.
//
// It is never smaller than maxFallbackWallClock, so a short chain keeps the
// previous behaviour, and an unknown chain length (0) falls back to it.
func cycleWallClock(chainLen int) time.Duration {
	if chainLen <= 0 {
		return maxFallbackWallClock
	}
	d := time.Duration(chainLen/2) * minContextTimeout
	if d < maxFallbackWallClock {
		d = maxFallbackWallClock
	}
	return d
}

// fallbackBudget returns the wall-clock ceiling for one request's fallback
// walk, scaled to the size of the request.
//
// Every attempt the gateway sizes itself now lasts at least
// minContextTimeout, so the budget has to be able to hold two of them for a
// fallback to exist at all: a budget of 12s could not even hold ONE 30s
// attempt, let alone the second one a transient failure needs. The old size
// tiers (12s for a small request, 20s for a mid-size one) are therefore gone
// — they were scaled to a 5s per-attempt timeout that no longer exists.
//
// What is left is the flat maxFallbackWallClock (60s) for every normal
// request: exactly two 30s attempts, and the fast successes that usually come
// back in well under a second.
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
	start    time.Time
	budget   time.Duration
	attempts int
	// chainLen is the number of endpoints in the walk's chain, keys
	// expanded. It sizes the cycling ceiling (see cycleWallClock): a chain
	// is only as long as the number of models that can answer, so the walk
	// may keep cycling it for half that many 30s attempts.
	chainLen int
	// passes counts how many times the chain has been cycled. A pass that
	// reaches maxAttempts or spends the interruption budget is rolled over,
	// not answered with a degraded completion.
	passes int
	// lastProgress starts at the request start and moves forward every time
	// output reaches the client. Before the first output it is the start of
	// the interruption; after the first output it is the start of the current
	// gap. A successful long generation that then fails mid-stream is
	// therefore still allowed a full failover budget for the RESUME, while the
	// time it spent producing output is not counted as interruption.
	lastProgress time.Time
	// interruptedSince is when the current CLIENT-VISIBLE interruption began.
	// Unlike lastProgress it is NOT reset by next(): a fallback that keeps
	// failing is one long interruption, and it is what the walk's cumulative
	// dead-time ceiling is measured against. Output that reached the client
	// ends the interruption (markProgress), so a long generation is never
	// charged against that ceiling.
	interruptedSince time.Time
	// timeoutMultiplier scales the per-attempt timeout on consecutive timeout
	// errors (1.0 baseline, up to 2.0 max). It lets a session retry a timing-
	// sensitive endpoint with more time instead of failing over immediately.
	timeoutMultiplier float64
}

// newBudgetState starts a budget for one request's fallback walk. timeout is
// the per-attempt timeout; the budget is scaled from it by fallbackBudget.
// chainLen is the number of endpoints in the chain being walked (keys
// expanded), which sizes the cycling ceiling; 0 means "unknown" and keeps the
// flat fallback wall clock.
func newBudgetState(start time.Time, timeout time.Duration, chainLen int) *budgetState {
	return &budgetState{
		start:             start,
		budget:            fallbackBudget(timeout),
		chainLen:          chainLen,
		lastProgress:      start,
		interruptedSince:  start,
		timeoutMultiplier: 1.0,
	}
}

// next records that another attempt is about to be made. It resets the
// interruption clock so each fallback model gets its own full max_interruption
// window rather than inheriting whatever is left from previous models.
func (b *budgetState) next() {
	b.attempts++
	b.lastProgress = time.Now()
}

// markProgress records that output reached the client, which starts a new
// interruption window. The fallback loops call it from the streaming write
// path, so a long generation is not charged against the resume budget.
func (b *budgetState) markProgress() {
	now := time.Now()
	b.lastProgress = now
	b.interruptedSince = now
}

// exhaustedNow reports whether the current interruption window is spent. It
// does not end the walk: the caller rolls the chain over and keeps trying,
// because a degraded completion makes a retrying client loop forever. The
// first attempt is always allowed, so a request is never stopped before it
// has been tried once.
func (b *budgetState) exhaustedNow() bool {
	return b.attempts > 0 && b.elapsedSinceProgress() > b.budget
}

// rollover grants the walk another pass of the chain: a fresh attempt counter
// and a fresh interruption window. One pass failing is never a reason to answer
// a degraded completion -- that answer is invisible to a retrying client, which
// loops forever -- so the walk keeps cycling the profile's models until one of
// them answers or the client goes away.
func (b *budgetState) rollover() {
	b.attempts = 0
	b.passes++
	b.lastProgress = time.Now()
}

// maxCycleWindows is how many interruption windows a walk may spend cycling a
// chain that never answers before the gateway stops cycling and answers the
// client. Two windows is what a transient outage needs to clear; without any
// ceiling a permanently dead chain holds the request -- and its goroutine, its
// sockets and the client -- open forever, which the gateway's bounded-loop
// invariant forbids.
const maxCycleWindows = 2

// cycleLimit is the total time this request may spend walking and cycling its
// chain, measured from the request start. It is the LARGER of two bounds:
//
//   - two interruption windows (maxCycleWindows), which is what a transient
//     outage needs to clear, and
//   - the chain's own cycling ceiling (cycleWallClock): half its endpoints at
//     the 30s per-attempt floor each one is allowed.
//
// The second bound is the one that keeps a long chain walkable. A flat 60s cap
// stopped the walk after two attempts and called a 25-endpoint `smart` chain
// dead with 23 endpoints it never reached still healthy.
func (b *budgetState) cycleLimit() time.Duration {
	limit := time.Duration(maxCycleWindows) * b.budget
	if floor := cycleWallClock(b.chainLen); limit < floor {
		limit = floor
	}
	return limit
}

// capped reports whether the walk has spent every interruption window it is
// allowed. A capped walk must be answered, not cycled again: the alternative is
// a request that never ends.
func (b *budgetState) capped() bool {
	return b.attempts > 0 && b.elapsed() > b.cycleLimit()
}

// spent reports whether the walk has burned its cumulative dead-time
// allowance: the time the client has spent WITHOUT output since the last
// thing that reached it (or since the request started, when nothing has).
//
// This is the bound that keeps a chain of dead upstreams from holding a
// client open for maxAttempts x the 30s per-attempt floor (41 minutes for
// `smart`). Unlike capped() it is not reset by a chain rollover: a client
// that has been waiting two minutes without a token has been waiting two
// minutes, however many times the walk went around the chain.
//
// Output that reached the client ends the interruption (markProgress), so a
// long generation is never charged against it.
func (b *budgetState) spent() bool {
	return b.attempts > 0 && time.Since(b.interruptedSince) > b.deadTimeLimit()
}

// deadTimeLimit is how long this request may spend without producing output
// before the walk has to answer the client. It is two interruption windows:
// enough for a fallback to happen after a full-length attempt, and no more.
//
// A large-context request scales with its own budget (its attempts are
// legitimately minutes long), so the limit is never shorter than the cycle
// limit the walk already uses.
func (b *budgetState) deadTimeLimit() time.Duration {
	limit := 2 * b.budget
	if limit < b.cycleLimit() {
		limit = b.cycleLimit()
	}
	return limit
}

// cyclePause is how long the walk waits before starting another pass of a
// chain whose every endpoint just failed. It doubles per pass and caps below
// 3s, so a dead chain is re-probed at a sane rate -- and every provider API
// key of every model keeps getting its turn -- without the walk going quiet.
func (b *budgetState) cyclePause() time.Duration {
	const base = 250 * time.Millisecond
	const ceiling = 2 * time.Second
	d := base
	for i := 1; i < b.passes && d < ceiling; i++ {
		d *= 2
	}
	if d > ceiling {
		d = ceiling
	}
	return d
}

// cycleChain grants the walk another pass of the chain: every ranked endpoint
// becomes eligible again, the interruption window is refreshed and the walk
// pauses before the next pass. It reports false when the client disconnected
// during the pause OR when the walk has spent every window it is allowed, in
// which case the caller must return.
func cycleChain(ctx context.Context, walk *budgetState, tried map[string]bool, protocolFlips map[string]bool) bool {
	if walk.capped() {
		return false
	}
	clear(tried)
	if protocolFlips != nil {
		clear(protocolFlips)
	}
	walk.rollover()
	return sleepCtx(ctx, walk.cyclePause())
}

// walkCycle is how a fallback loop continues once its walk will not cycle
// again. clientGone writes nothing; cycleDenied is answered on the surface that
// owns the loop, so no request is held open forever.
type walkCycle int

const (
	cycleAgain walkCycle = iota
	cycleDenied
	clientGone
)

// cycleOrAnswer grants the walk another pass of the chain and reports how the
// walk continues: cycleAgain keeps walking, clientGone means the client
// disconnected during the pause, cycleDenied means the walk spent every
// interruption window it is allowed and the caller must answer.
func (g *GatewayContext) cycleOrAnswer(ctx context.Context, walk *budgetState, tried map[string]bool, protocolFlips map[string]bool) walkCycle {
	if cycleChain(ctx, walk, tried, protocolFlips) {
		return cycleAgain
	}
	if ctx.Err() != nil {
		return clientGone
	}
	log.Printf("[debug] the walk spent every interruption window it is allowed after %d attempts in %v; answering the client instead of holding the request open", walk.attempts, walk.elapsed().Round(time.Millisecond))
	return cycleDenied
}

// sleepCtx waits d or until ctx is done, reporting whether the wait ran out.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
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
// the current interruption window before the budget forces a degraded
// response. It goes negative once the budget is spent, which is where the
// walk stops: a new attempt whose promised bound is already gone cannot
// help, and attemptTimeout clamps each one to what is actually left.
func (b *budgetState) remaining() time.Duration {
	return b.budget - b.elapsedSinceProgress()
}

// increaseTimeoutMultiplier raises the per-attempt timeout multiplier for
// consecutive timeout errors (1.0 -> 1.25 -> 1.5 -> 1.75 -> 2.0 max). It also
// recalculates the fallback budget from the scaled timeout so the increased
// per-attempt allowance isn't clamped by a stale budget. Returns false when
// already at the maximum.
func (b *budgetState) increaseTimeoutMultiplier(baseTimeout time.Duration) bool {
	if b.timeoutMultiplier >= 2.0 {
		return false
	}
	b.timeoutMultiplier += 0.25
	if b.timeoutMultiplier > 2.0 {
		b.timeoutMultiplier = 2.0
	}
	if scaled := fallbackBudget(time.Duration(float64(baseTimeout) * b.timeoutMultiplier)); scaled > b.budget {
		b.budget = scaled
	}
	return true
}

// attemptTimeout returns the timeout ONE upstream attempt may use. It is the
// smaller of the request's size-derived allowance and the interruption budget
// that is left, so a first long attempt does not let a second long attempt run
// and put a double-length interruption in front of a client.
//
// The floor lives in the DEFAULT budget, not here: requestTimeout (the
// gateway's own per-attempt allowance) is never shorter than
// minContextTimeout, so an attempt the gateway sizes itself is always at least
// 30s. A provider's explicit ceiling (max_interruption, the provider's own
// timeout) is honored as configured: an operator who asks for a 5s failover
// gets one, and the deadline stays INTERNAL -- it ends an attempt, the walk
// falls back, and the client never sees a deadline text.
//
// The attempt is clamped to what is left of the interruption window, so a
// later attempt may be shorter than the floor when the window is nearly
// spent: the client is already waiting, and the alternative is a deadline
// that is guaranteed to fire.
//
// A non-positive result means there is no budget left; the caller must give up
// now rather than start an attempt whose promised bound is already spent.
func (b *budgetState) attemptTimeout(preferred time.Duration) time.Duration {
	if preferred <= 0 {
		return 0
	}
	// The walk has burned its cumulative dead-time allowance. Another attempt
	// would only hold the client open longer.
	if b.spent() {
		return 0
	}
	// Scale preferred by the timeout multiplier for progressive timeout
	// retries (baseline 1.0, up to 2.0 on consecutive timeout errors).
	preferred = time.Duration(float64(preferred) * b.timeoutMultiplier)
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

// isRetryableForChain classifies whether a failed upstream attempt warrants
// retrying on the next chain entry. 429/5xx/timeouts and protocol/quota
// refusals are (the refusal is endpoint-specific and the other endpoint may
// still answer). 401/403 are too: the API KEY is what failed, and the
// provider's other keys for the same model -- and the rest of the profile's
// chain -- all deserve their turn before the client is told anything.
// 400/404 are not: the request itself is unacceptable, so every endpoint
// rejects it identically and advancing once before surfacing is fair.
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
	// An auth refusal is a key fault, not a request fault: rotate to the
	// provider's next API key and the next model in the profile.
	if statusCode == 401 || statusCode == 403 {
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
//
// The status and the body are resolved from the ProviderError wrapper when
// the caller has no status of its own. The streaming surfaces hand this
// function a zero status and the error text (api.go: the recordFallback
// calls in the stream and Responses loops), and the wrapper is where the
// upstream's own status lives. Without that resolution every HTTP refusal
// -- a 429, a 401, a 400 -- landed in the "unknown" bucket: 82% of all
// failovers in the live daemon, with no way to tell a rate limit from a
// dead key from an exhausted balance.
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

		// The wrapper carries the upstream's own status and body.
		statusCode, body = resolveUpstreamStatus(err, statusCode, body)
	}

	// Body-shape classification comes BEFORE the plain status switch. A 400
	// whose text names an exhausted balance, and a 400/404 whose text says
	// the model speaks the other wire shape, are statements about the
	// ACCOUNT and the PROTOCOL: the status class alone files them under the
	// generic http_4xx bucket, which is exactly the bucket an operator
	// cannot act on.
	//
	// The gate used to be `statusCode == 200`, which made both predicates
	// unreachable: isQuotaRefusal only answers for 400, and
	// isProtocolUnsupported only for 400/404/422/501. The quota and protocol
	// reasons were declared and never emitted.
	if len(body) > 0 {
		if isAuthShapeFailure(statusCode, []byte(body)) {
			return FailoverAuthShape
		}
		if isQuotaExhaustedRefusal(statusCode, body) {
			return FailoverQuota
		}
		if isProtocolUnsupported(statusCode, body) {
			return FailoverProtocol
		}
	}

	// Truncation precedes the status class, and it is NOT gated on the
	// ProviderError wrapper: the chat surface hands the read failure over as
	// a bare error with a 502 and the read message as the body, so checking
	// only inside the wrapper made both conditions unreachable for the one
	// path that produces them. A body the gateway stopped reading (or one
	// whose own text says it was cut) is a GATEWAY-side observation that the
	// status class would otherwise bury under http_5xx.
	if len(body) > maxUpstreamBodyBytes || strings.Contains(body, "body exceeds") {
		return FailoverTruncation
	}

	// HTTP status-based classification.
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

	if errors.As(err, &provErr) {
		// A 200 whose body is not a completion is a parse failure, and an SSE
		// error event carried on a 200 is a stream failure.
		if statusCode == 200 && len(body) > 0 {
			if !isValidCompletion(body) {
				return FailoverParse
			}
			var sseErr *SSEError
			if errors.As(err, &sseErr) {
				return FailoverSSEParse
			}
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

func (g *GatewayContext) handleCompletion(w http.ResponseWriter, r *http.Request, body []byte, req *ChatCompletionRequest, sessionID string, tokens int, bs *bodyScan) {
	start := time.Now()
	ctx := r.Context()
	timeout := requestAttemptTimeout(tokens)
	chainLen := g.router.ChainLength(req.Model)
	// Wall-clock budget for this request's fallback walk. Shared by all four
	// fallback loops so none can ship without the bound.
	walk := newBudgetState(start, timeout, chainLen)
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
	// The vision substring scan walks the whole body; a long fallback walk
	// re-ran it per attempt. Compute it once: bodies here are immutable
	// until the walk ends (mid-stream replay appends text, never images).
	needsVision := requestHasVisionScanned(body, bs)

	// The session is inflight for the lifetime of the request:
	// the dashboard counts the sessions each model is serving
	// right now, and a request walking its fallback chain is
	// still being served by its model. The deferred untrack
	// covers every exit path below — success, upstream error,
	// client disconnect — so a session can
	// never linger in the inflight set after its request is
	servingModel := g.router.ServingChain(sessionID)
	if servingModel == "" {
		servingModel = req.Model
	}
	f30, l30, tags := previewSnippetsScanned(body, bs)
	g.inflight.TrackWithPreview(sessionID, servingModel, "", f30, l30, tags)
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
		// Wall-clock guard: once this pass of the chain has spent its whole
		// fallback budget, cycle the chain again instead of degrading. A
		// degraded 200 makes a retrying client loop forever; the request
		// keeps walking its own profile's models until one of them answers
		// or the client goes away.
		if walk.exhaustedNow() {
			log.Printf("[debug] session=%s model=%s -> fallback pass spent its budget after %d attempts in %v (budget %v); cycling the %s chain again", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond), walk.budget, req.Model)
			switch g.cycleOrAnswer(ctx, walk, tried, protocolFlips) {
			case cycleAgain:
				continue
			case cycleDenied:
				g.writeCycleExhausted(w, sessionID, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}
		if walk.attempts >= maxAttempts {
			if needsVision {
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
			// Every endpoint has been tried once this pass. Cycle the chain
			// rather than degrade: the client asked for this profile and the
			// gateway keeps trying its models until one answers.
			log.Printf("[debug] session=%s model=%s -> fallback attempt limit (%d) reached in %v; cycling the %s chain again", sessionID, req.Model, maxAttempts, walk.elapsed().Round(time.Millisecond), req.Model)
			switch g.cycleOrAnswer(ctx, walk, tried, protocolFlips) {
			case cycleAgain:
				continue
			case cycleDenied:
				g.writeCycleExhausted(w, sessionID, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}
		if walk.attempts > 0 && g.metrics != nil {
			g.metrics.FallbackChainTransition(time.Since(iterationStart))
		}
		walk.next()

		ep, _ := g.router.SelectEndpointForTokens(req.Model, sessionID, needsVision, tried, tokens)
		if ep == nil {
			requireVision := needsVision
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
			if chainLen == 0 {
				// A genuinely empty chain: there is nothing to cycle and
				// nothing to wait out, so this is the only degraded answer left.
				log.Printf("[debug] session=%s model=%s -> empty chain; returning 200 degraded", sessionID, req.Model)
				g.writeDegradedCompletion(w, sessionID)
				g.recordRequest(req.Model, 200, time.Since(start))
				return
			}
			// One full pass of the chain failed: every member had its turn.
			// Cycle the chain again -- including every provider API key of
			// every model -- instead of degrading.
			log.Printf("[debug] session=%s model=%s -> full pass of the %s chain failed after %d attempts in %v; cycling the chain again", sessionID, req.Model, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond))
			switch g.cycleOrAnswer(ctx, walk, tried, protocolFlips) {
			case cycleAgain:
				continue
			case cycleDenied:
				g.writeCycleExhausted(w, sessionID, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}

		// Which upstream endpoint is generating for this
		// session right now. A mid-request fallback moves the
		// session to the next endpoint in the chain, and the
		// dashboard should show where it is being served now,
		// not where it started. Re-key under the serving chain so
		// a fallback never appears as an impossible model/endpoint pair.
		g.inflight.UpdateEndpoint(sessionID, ep.Key())
		g.inflight.UpdateServingModel(sessionID, g.router.ServingChain(sessionID))

		// The provider's own interruption ceiling bounds how much silence
		// this endpoint may put in front of the client. It is the smaller of
		// the ceiling and what the fallback walk has left, so a provider
		// configured for a short window (a local endpoint that answers in
		// milliseconds) does not hold a client open for 30s on a single attempt.
		attemptBase := minDuration(g.computeAttemptBase(*ep, timeout, tokens), attemptCeiling(tokens))
		attemptTimeout := walk.attemptTimeout(attemptBase)
		if attemptTimeout <= 0 {
			if attemptBase > 0 {
				// The walk ran out of TIME, not the endpoint out of timeout.
				// That is a VISIBLE failure (503), never the empty 200: a
				// client handed a successful-looking empty message retries
				// the same body forever, and the session id is derived from
				// the body, so every retry lands on the same exhausted walk.
				//
				// Measured 2026-12-07: a 260k-token request whose chain was
				// entirely rate-limited spent 13m52s walking and then got an
				// empty 200, 228 times in 24 hours.
				log.Printf("[debug] session=%s model=%s -> fallback budget exhausted after %d attempts in %v; answering 503", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond))
				g.writeCycleExhausted(w, sessionID, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			}
			// Only an endpoint whose computed base timeout is not positive
			// reaches this: there is nothing to retry it with.
			log.Printf("[debug] session=%s model=%s -> non-positive attempt timeout for %s/%s in %v; returning 200 degraded", sessionID, req.Model, ep.Provider, ep.Model, walk.elapsed().Round(time.Millisecond))
			g.writeDegradedCompletion(w, sessionID)
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		reqCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		start := time.Now()
		log.Printf("[debug] session=%s model=%s -> request -> %s/%s (timeout=%v, ~%d tokens)", sessionID, req.Model, ep.Provider, ep.Model, attemptTimeout, tokens)
		// request-level `start` above. Shadowing it would silently turn every
		// time.Since(start) below into a per-attempt measurement, which is how
		// the request-level latency metric would stop meaning request latency.
		attemptStart := time.Now()
		// For proxied endpoints, retry with different proxies before giving up
		// on the endpoint. A proxy transport/dial failure is a proxy problem,
		// not an endpoint problem, so the endpoint must not be demoted;
		// only the proxy is marked. proxyTries is the maximum number of different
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
		var ccParts *ccEnvelopeParts
		if g.proxy.effectiveProtocol(ep) == protocolCommandCode {
			ccParts, _ = ccPartsForBody(body, bs)
		}
		for proxyTry := 0; proxyTry < maxProxyTries; proxyTry++ {
			r, fc, err := g.proxy.ForwardOpts(reqCtx, body, *ep, sessionID, bs, ccParts)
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
				// falls through to recorded error + chain advance.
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
				//
				// A client that is gone gets no body: the disconnect is the one
				// exit that writes nothing. The status is still recorded, so the
				// request is counted as a transport drop and not as an answered
				// request. An attempt cancelled while the client is still on the
				// line does get the 499, because that client is waiting for an
				// answer.
				if r.Context().Err() == nil {
					writeAPIError(w, 499, "Client disconnected", "server_error", "client_disconnected")
				}
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
			// Progressive timeout increase: on a timeout error, increase the
			// per-attempt timeout multiplier (up to 2x baseline) for subsequent
			// fallback attempts.
			if isTimeoutFailure(lastErr) {
				if walk.increaseTimeoutMultiplier(timeout) {
					log.Printf("[debug] session=%s model=%s -> timeout on %s/%s, increasing timeout multiplier to %.2f for subsequent attempts",
						sessionID, req.Model, ep.Provider, ep.Model, walk.timeoutMultiplier)
				}
			}
			tried[ep.Key()] = true
			g.recordFallback(ep, lastErr, 0, lastErr.Error(), usedProxy)
			isSaturated := errors.Is(lastErr, ErrUpstreamSaturated)
			if !errors.As(lastErr, &pErr) && !isSaturated && !isAuthShapeError(lastErr) {
				// Only demote the endpoint for non-proxy errors. Upstream
				// saturation is a gateway-wide concurrency limit, not an endpoint
				// fault, so it must not demote a healthy model out of rotation.
				g.router.RecordErrorFromError(ep, lastErr)
			}
			if !isSaturated {
				g.skipSameHostOnTransportFailure(ep, lastErr, tried)
			}
			g.recordEndpointError()
			continue
		}
		if resp.StatusCode != 200 {
			respBody, _ := readUpstreamErrorBody(resp)
			cancel()
			fwdCancel()

			// Command Code error statuses are remapped to the
			// OpenAI-equivalent the client and the ranking expect:
			// 402 payment-required counts as a rate limit, 5xx as a
			// retryable upstream error, and an unlisted status becomes
			// a 502 rather than a generic failure.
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
			// serving. Recording an error here would demote a working model for
			// every protocol flip it simply performs.
			// Only once BOTH shapes have refused is the endpoint genuinely
			// unusable, and that falls through to the error recording below.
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
			// An auth-shape refusal (Kilo's invalid_token) is OUR header
			// bug, not the endpoint's health: the walk already retried
			// this attempt with the correct shape in the proxy, and no
			// RecordError may land -- charging it demoted every kilocode
			// endpoint in every chain for a perfectly good key.
			if !isAuthShapeFailure(resp.StatusCode, respBody) {
				g.router.RecordError(ep, resp.StatusCode, string(respBody))
				g.recordEndpointError()
			}
			// retry_scope: 400/404 (except protocol refusals) advance the
			// chain at most once, then surface the upstream error. 401/403
			// rotate to the provider's other API keys instead.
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
			g.router.RecordError(ep, 502, readErr.Error())
			g.skipSameHostOnTransportFailure(ep, readErr, tried)
			g.recordEndpointError()
			// Same policy as the non-200 branch below: an attempt-level status
			// must not be charged to requests_total while the walk continues.
			continue
		}
		if len(raw) > maxUpstreamBodyBytes {
			readErr = fmt.Errorf("upstream response body exceeds %d bytes", maxUpstreamBodyBytes)
			g.recordAttempt(ep, time.Since(attemptStart), false)
			tried[ep.Key()] = true
			g.recordFallback(ep, readErr, 502, readErr.Error(), usedProxy)
			g.router.RecordError(ep, 502, readErr.Error())
			g.recordEndpointError()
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
					g.router.RecordError(ep, 502, cerr.Error())
					g.recordEndpointError()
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
				g.router.RecordError(ep, 502, cerr.Error())
				g.recordEndpointError()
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
				g.router.RecordErrorFromError(ep, cerr)
				g.recordEndpointError()
				continue
			}
			respBody = converted
		}

		// Model patches rewrite provider-specific output
		// artifacts (e.g. tool calls a model traps inside its
		// thinking block) after the protocol translations
		// above, so every upstream shape is normalized before
		// the patch runs. Tool-call handling is one flag: with
		// -tool-calls off the body reaches the client as the
		// upstream produced it.
		if g.proxy.ToolCallsEnabled() {
			if patch := modelPatchFor(ep.Model); patch != nil {
				respBody = patchWithSchemas(patch, parseToolSchemasScanned(body, bs)).TransformCompletion(respBody)
			}
			// Drop leaked tool-call markup from the content field, whatever
			// the model: it is garbage to the client and never executes.
			if cleaned, calls := ScrubMarkupBody(respBody); len(calls) > 0 || !bytes.Equal(cleaned, respBody) {
				respBody = cleaned
			}
		}

		g.router.RecordSuccess(ep)
		g.router.RebindSessionOnSuccess(sessionID, *ep, tried)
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
		// The upstream produced the answer and the client received it: the
		// session has output, so its model counts as inflight.
		g.inflight.MarkOutput(sessionID)
		g.recordLastResponse(sessionID, respBody)
		g.recordRequest(req.Model, 200, time.Since(start))
		return
	}
}

func (g *GatewayContext) handleStream(w http.ResponseWriter, r *http.Request, body []byte, req *ChatCompletionRequest, sessionID string, tokens int, bs *bodyScan) {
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
	// fallback walk could therefore leave the socket silent long enough for the
	// client to report "connection error" while the gateway was still working.
	// The first comment is at prefillKeepalive (1s), so a fast failure still
	// returns a real HTTP status instead of committing to 200 first.
	keepalive, stopKeepalive := startSSEIdleKeepalive(w, flusher, prefillKeepalive)
	defer stopKeepalive()
	w = idleKeepaliveResponseWriter{ResponseWriter: w, keepalive: keepalive}

	// Wall-clock budget for this request's fallback walk, shared policy.
	chainLen := g.router.ChainLength(req.Model)
	walk := newBudgetState(start, timeout, chainLen)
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

	// See handleCompletion: one vision scan per request, not per attempt.
	needsVision := requestHasVisionScanned(body, bs)
	// Tool schemas for the Step-5 patch: the walk's mid-stream replay only
	// appends messages, so the tools array is immutable across attempts and
	// parsing it once per request answers every attempt. Gated on the
	// flag (Round 61): with -tool-calls off no patch consumes schemas, so
	// the parse -- and its whole-body fallback on unusable scans -- is
	// pure waste on the OFF path.
	var toolsSchemas *toolSchemaSet
	if g.proxy.ToolCallsEnabled() {
		toolsSchemas = parseToolSchemasScanned(body, bs)
	}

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
	servingModel := g.router.ServingChain(sessionID)
	if servingModel == "" {
		servingModel = req.Model
	}
	f30, l30, tags := previewSnippetsScanned(body, bs)
	g.inflight.TrackWithPreview(sessionID, servingModel, "", f30, l30, tags)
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
		// Wall-clock guard, mirroring the non-streaming path: once this pass of
		// the chain has spent its interruption budget, cycle the chain again.
		// The stream is never terminated with a degraded answer -- a client
		// that receives one retries forever. Keepalive comments keep the
		// connection alive while the walk grinds.
		if walk.exhaustedNow() {
			log.Printf("[debug] session=%s model=%s -> stream fallback pass spent its budget after %d attempts in %v (budget %v); cycling the %s chain again", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond), walk.budget, req.Model)
			switch g.cycleOrAnswer(ctx, walk, tried, protocolFlips) {
			case cycleAgain:
				continue
			case cycleDenied:
				if !doneSent {
					writeCycleExhaustedSSE(w, flusher, walk.elapsed())
					doneSent = true
				}
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}
		if ctx.Err() != nil {
			// Context cancelled (client disconnect or timeout). Log the cause
			// for debugging; the deferred sendDone() will terminate the stream.
			g.recordRequest(req.Model, 499, time.Since(start))
			return
		}
		if walk.attempts >= maxAttempts {
			if needsVision {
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
			log.Printf("[debug] session=%s model=%s -> fallback attempt limit (%d) reached in %v; cycling the %s chain again", sessionID, req.Model, maxAttempts, walk.elapsed().Round(time.Millisecond), req.Model)
			switch g.cycleOrAnswer(ctx, walk, tried, protocolFlips) {
			case cycleAgain:
				continue
			case cycleDenied:
				if !doneSent {
					writeCycleExhaustedSSE(w, flusher, walk.elapsed())
					doneSent = true
				}
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}
		if walk.attempts > 0 && g.metrics != nil {
			g.metrics.FallbackChainTransition(time.Since(iterationStart))
		}
		walk.next()

		ep, _ := g.router.SelectEndpointForTokens(req.Model, sessionID, needsVision, tried, tokens)
		if ep == nil {
			requireVision := needsVision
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
			if chainLen == 0 {
				// A genuinely empty chain: nothing to cycle.
				log.Printf("[debug] session=%s model=%s -> empty chain; returning 200 degraded", sessionID, req.Model)
				writeDegradedSSE(g, w, flusher, "")
				g.recordRequest(req.Model, 200, time.Since(start))
				return
			}
			// One full pass of the chain failed: cycle it again rather than
			// terminate the stream with a degraded answer.
			log.Printf("[debug] session=%s model=%s -> full pass of the %s chain failed after %d attempts in %v; cycling the chain again", sessionID, req.Model, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond))
			switch g.cycleOrAnswer(ctx, walk, tried, protocolFlips) {
			case cycleAgain:
				continue
			case cycleDenied:
				if !doneSent {
					writeCycleExhaustedSSE(w, flusher, walk.elapsed())
					doneSent = true
				}
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}

		// See the matching comment in handleCompletion: refresh
		// which endpoint is generating for this session before
		// the upstream call that may fall back mid-stream. Re-key under the
		// serving chain so the fallback is reflected in the dashboard.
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
		// does not hold a client open for a full 30s attempt.
		ceiling := g.providerMaxInterruption(ep.Provider)
		// A large context cannot prefill inside the normal provider window.
		// Raise the ceiling to the request's size-derived timeout so the healthy
		// provider gets a chance instead of being killed at 30s.
		if tokens >= largeContextTokens && ceiling < timeout {
			ceiling = timeout
		}
		attemptBase := minDuration(g.computeAttemptBase(*ep, timeout, tokens), attemptCeiling(tokens))
		attemptTimeout := walk.attemptTimeout(attemptBase)
		if attemptTimeout <= 0 {
			if attemptBase > 0 {
				// The walk ran out of TIME, not the endpoint out of timeout:
				// a VISIBLE failure, never the empty completion. The client
				// must be able to tell "try again later" from "here is your
				// answer", because the session id is derived from the body
				// and every retry of that body lands on the same walk.
				log.Printf("[debug] session=%s model=%s -> fallback budget exhausted after %d attempts in %v; answering 503", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond))
				if !doneSent {
					writeCycleExhaustedSSE(w, flusher, walk.elapsed())
					doneSent = true
				}
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			}
			// Same policy as the completion path: a non-positive base cannot
			// be retried into something positive.
			log.Printf("[debug] session=%s model=%s -> non-positive stream attempt timeout for %s/%s in %v; returning 200 degraded", sessionID, req.Model, ep.Provider, ep.Model, walk.elapsed().Round(time.Millisecond))
			if accumulatedContent == "" {
				writeDegradedSSE(g, w, flusher, "")
			}
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		log.Printf("[debug] session=%s model=%s -> request -> %s/%s (timeout=%v, ~%d tokens)", sessionID, req.Model, ep.Provider, ep.Model, attemptTimeout, tokens)
		// For proxied endpoints, retry with different proxies before giving up
		// on the endpoint. A proxy transport/dial failure is a proxy problem,
		// not an endpoint problem, so the endpoint must not be demoted;
		// only the proxy is marked. Non-proxy errors (direct connection or
		// endpoint HTTP errors) demote the endpoint as before. A proxy failure at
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
		var ccParts *ccEnvelopeParts
		if g.proxy.effectiveProtocol(ep) == protocolCommandCode {
			ccParts, _ = ccPartsForBody(body, bs)
		}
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
				// The session counts as inflight only once the upstream has
				// actually produced a token for it: a chain that refuses
				// every attempt must not show its model as busy.
				OnFirstOutput: func() { g.inflight.MarkOutput(sessionID) },
				Reasoning:     &attemptReasoning,
				Direct:        directNext,
				// The cached top-level scan of body: buildRequest reuses it
				// for the OpenCode conversation anchor instead of re-scanning
				// the whole document on every attempt.
				Scan: bs,
				// Tool schemas for the Step-5 patch's typed arguments. The
				// tools array never changes during the walk (only messages
				// grow), so it is parsed once per request, span-scoped.
				ToolsSchema: toolsSchemas,
				// Command Code envelope parts prepared once from the
				// original body. streamOpts is rebuilt per attempt, so a
				// mid-stream replay that grew body drops this (see the
				// body-growth site below) and the attempt re-prepares.
				CCParts: ccParts,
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
					// The attempt could not use the proxy pool at all (the body
					// is over the proxy limit) and the provider forbids going
					// direct. A direct retry fails identically, so spending a
					// second attempt on the same key buys nothing: measured
					// 2026-12-07, every large request wasted two of its
					// nineteen attempts this way and printed the same log line
					// twice. Advance the chain instead.
					if pErr.NoProxyPossible {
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
			g.router.RebindSessionOnSuccess(sessionID, *ep, tried)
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
			// Client went away; nothing to resume and no model to demote.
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

		if isTimeoutFailure(err) {
			if walk.increaseTimeoutMultiplier(timeout) {
				log.Printf("[debug] session=%s model=%s -> stream timeout on %s/%s, increasing timeout multiplier to %.2f for subsequent attempts",
					sessionID, req.Model, ep.Provider, ep.Model, walk.timeoutMultiplier)
			}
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
		if !errors.As(err, &pErr) && !isSaturated && !isAuthShapeError(err) {
			// Only demote the endpoint for non-proxy errors. A proxy failure
			// already took its penalty on the proxy above, and charging the
			// endpoint too would drop a healthy model from rotation. Upstream
			// saturation is a gateway-wide concurrency limit, not an endpoint
			// fault, so it must not cool or skip the endpoint either.
			g.router.RecordErrorFromError(ep, err)
		}
		if !isSaturated {
			g.skipSameHostOnTransportFailure(ep, err, tried)
		}
		g.recordEndpointError()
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
						if len(tc.idB) > 0 {
							accumulatedTCs[i].setID(tc.idB)
						}
						if len(tc.typB) > 0 {
							accumulatedTCs[i].setType(tc.typB)
						}
						if len(tc.nameB) > 0 {
							accumulatedTCs[i].setName(tc.nameB)
						}
						accumulatedTCs[i].appendArgs(tc.argsB)
						found = true
						break
					}
				}
				if !found {
					accumulatedTCs = append(accumulatedTCs, tc)
				}
			}
			body = appendAssistantMessage(body, contentDelta, accumulatedTCs, attemptReasoning.String())
			// The appended message shifts every span after the insertion
			// point, so the cached scan no longer describes this body:
			// drop it instead of handing stale offsets to the next attempt.
			bs = nil
			ccParts = nil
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
		SessionID     string   `json:"session_id"`
		Provider      string   `json:"provider"`
		Model         string   `json:"model"`
		First30Tokens string   `json:"first_30_tokens,omitempty"`
		Last30Tokens  string   `json:"last_30_tokens,omitempty"`
		Tags          []string `json:"tags,omitempty"`
	}
	result := make([]SessionInfo, 0, len(sessions))
	for sid, ep := range sessions {
		info := SessionInfo{
			SessionID: sid,
			Provider:  ep.Provider,
			Model:     ep.Model,
		}
		// Enrich from the inflight tracker when it remembers this session.
		if g.inflight != nil {
			if f30, l30, tags := g.inflight.GetSessionPreview(sid); f30 != "" || l30 != "" {
				info.First30Tokens = f30
				info.Last30Tokens = l30
				info.Tags = tags
			}
		}
		result = append(result, info)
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
	// DELETE clears recorded error state. Without it the only way to clear it
	// is to stop the daemon, edit the state database by hand, and start it
	// again — and that hand-edit is silently reverted by the running router,
	// which rewrites the rows from its in-memory copy.
	//
	// Targets come from the query string so a mistaken bulk clear is at least
	// explicit:   DELETE /admin/cooldowns?model=<provider:model>
	//              DELETE /admin/cooldowns            (clears everything)
	//              DELETE /admin/cooldowns?model=a&model=b  (clears multiple)
	if r.Method == http.MethodDelete {
		modelKeys := r.URL.Query()["model"]
		if len(modelKeys) == 0 {
			removed := g.router.ClearErrors("")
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
			n := g.router.ClearErrors(k)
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

	errors := g.router.GetAllEndpointState()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"errors": errors,
		"count":  len(errors),
	})
}

// HandleAirouterState returns a unified snapshot of every endpoint's recorded
// error count, last status, last error, and live routing score. Unlike
// /admin/cooldowns (the same entries) and /admin/sessions (sticky routing),
// this endpoint answers "is this model currently failing and where does it
// rank now?" in a single call.
//
// It is authenticated like the rest of the admin surface: error state reveals
// which providers are rate-limiting the gateway, which is operator telemetry
// rather than a public health check.
func (g *GatewayContext) HandleAirouterState(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}
	state := g.router.GetAllEndpointState()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"endpoints": state,
		"count":     len(state),
	})
}

// ReloadConfig swaps the in-memory configuration used by the gateway, router
// and proxy without restarting the server. Sessions and recorded error state
// are kept, so sticky routing and the ranking survive a reload. Used by the
// admin config endpoint and the on-disk config file watcher.
func (g *GatewayContext) ReloadConfig(cfg *Config) {
	g.config.Store(cfg)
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

// splitModelKey splits an error-table map key ("provider:model") into its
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
// The optional ?q= query filters the recorded error entries by provider, model
// name, or error string — the error-log search used by the dashboard.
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

	// Eligibility is computed by the router, which owns the error table and
	// the ranking. The dashboard ring knows nothing about either, so it must
	// not be asked. ProbeAvailability rather than IsAvailable: the probe is
	// read-only, so the 30s scrape cannot race the request path. The error
	// count and the live priority score ride along because the chain card
	// publishes WHY an endpoint is ranked where it is, not merely that it is:
	// the score comes with the breakdown of the sub-values behind it.
	status := func(ep ModelEndpoint) ChainEndpointStatus {
		ok, cd, lastErr, until := g.router.ProbeAvailability(&ep)
		breakdown := g.router.ScoreBreakdown(&ep)
		return ChainEndpointStatus{
			Eligible:      ok,
			Cooldown:      cd,
			LastError:     lastErr,
			CooldownUntil: until,
			ErrorCount:    breakdown.ErrorCount,
			Score:         &breakdown,
		}
	}

	chains := DashboardChainStatus(cfg, status)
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

	errs := g.router.GetAllCooldowns()
	q := r.URL.Query().Get("q")
	if q != "" {
		errs = filterMap(errs, func(k string, cd CooldownEntry) bool {
			return dashboardErrorMatches(q, k, cd.LastError)
		})
	}

	resp := dashboardResponse{
		Chains:       chains,
		Speed:        speed,
		Volume:       volume,
		Failures:     failures,
		Tokens:       tokens,
		Latency:      latency,
		Inflight:     g.inflight.Snapshot(),
		Window:       string(win),
		Now:          time.Now(),
		Generated:    time.Now(),
		Errors:       errs,
		SqliteStats:  g.router.GetAllSqliteStats(),
		ProxySources: g.proxy.ProxySourceStats(),
		Tor:          g.proxy.ProxyTorStatus(),
		IsProxy:      g.isProxy,
	}

	if g.configPath != "" {
		if info, err := os.Stat(g.configPath); err == nil {
			resp.ConfigUpdatedAt = info.ModTime()
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// HandleAdminUsageAnalytics serves the daily/weekly/monthly Command Code usage
// report as JSON. It is an admin surface: authenticated, GET-only, and it
// validates the period and provider filter rather than silently defaulting
// unknown values. The dashboard's Usage Analytics tab fetches it.
func (g *GatewayContext) HandleAdminUsageAnalytics(w http.ResponseWriter, r *http.Request) {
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

	q := r.URL.Query()
	period := q.Get("period")
	provider := q.Get("provider")

	// Validate before touching data. UsageAnalytics also validates, but the
	// handler maps a bad parameter to a 400 with a clear code.
	if _, err := UsagePeriodFor(period); err != nil {
		writeAPIError(w, 400, err.Error(), "invalid_request_error", "invalid_period")
		return
	}
	if _, err := validateUsageProvider(provider); err != nil {
		writeAPIError(w, 400, err.Error(), "invalid_request_error", "invalid_provider")
		return
	}

	report, err := g.metrics.UsageAnalytics(period, provider, time.Now())
	if err != nil {
		writeAPIError(w, 400, err.Error(), "invalid_request_error", "invalid_params")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(report)
}

// HandleAdminCCQuota publishes the Command Code quota-window state observed
// from 429 refusals: which keys are windowed-out, on which window (5-hour /
// daily / weekly / monthly), and when each reopens. The Command Code Provider
// API has no billing/usage surface, so this is the only place an operator can
// see quota pressure; it is derived entirely from refusal bodies the shim
// parsed. Authenticated and GET-only, like the other admin surfaces.
func (g *GatewayContext) HandleAdminCCQuota(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}
	views := g.ccQuota.Snapshot(time.Now())
	if views == nil {
		views = []ccQuotaView{}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(map[string]any{
		"quota": views,
		"count": len(views),
	})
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

// HandleAdminPriorityBoost sets or clears the standing priority boost of one
// chain endpoint: POST /admin/priority {model, provider, model_id, boost}
// sets priority_boost to the given number, DELETE with the same body (or
// boost omitted/0) clears it back to neutral. The value is persisted into
// config.yaml (the endpoint's priority_boost field) and hot-reloaded, so the
// override survives restarts and syncs -- the same persistence as every other
// chain entry edit via /admin/chains, but for one endpoint and without
// rewriting the whole chain. The boost is added on top of the dynamic score
// (score + boost); see ModelEndpoint.PriorityBoost.
func (g *GatewayContext) HandleAdminPriorityBoost(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodDelete {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}
	cfg := g.config.Load()
	if cfg == nil {
		writeAPIError(w, http.StatusInternalServerError, "Config not loaded", "server_error", "no_config") // admin
		return
	}

	var req struct {
		Model    string   `json:"model"`    // logical profile (smart/work/fast/large)
		Provider string   `json:"provider"` // concrete provider of the endpoint
		ModelID  string   `json:"model_id"` // concrete model id of the endpoint
		Boost    *float64 `json:"boost"`    // new priority_boost; nil/DELETE = clear (0)
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeAPIError(w, 400, "Invalid JSON body", "invalid_request_error", "bad_json")
		return
	}
	if req.Model == "" || req.Provider == "" || req.ModelID == "" {
		writeAPIError(w, 400, "model, provider and model_id are required", "invalid_request_error", "missing_fields")
		return
	}

	boost := 0.0
	clear := r.Method == http.MethodDelete || req.Boost == nil
	if !clear {
		boost = *req.Boost
		if math.IsNaN(boost) || math.IsInf(boost, 0) || boost < -maxPriorityBoost || boost > maxPriorityBoost {
			writeAPIError(w, 400, fmt.Sprintf("boost must be a finite number in [%v, %v]", -maxPriorityBoost, maxPriorityBoost), "invalid_request_error", "bad_boost")
			return
		}
	}

	// Copy-on-write the config: mutate the chain entry, persist, reload.
	newCfg := *cfg
	newProviders := make(map[string]ProviderConfig, len(cfg.Providers))
	for k, v := range cfg.Providers {
		newProviders[k] = v
	}
	newCfg.Providers = newProviders
	newModels := make(map[string]ModelConfig, len(cfg.Models))
	for k, m := range cfg.Models {
		newModels[k] = m
	}
	mc, ok := newModels[req.Model]
	if !ok {
		writeAPIError(w, 404, fmt.Sprintf("unknown logical model %q", req.Model), "invalid_request_error", "unknown_model")
		return
	}
	chain := make([]ModelEndpoint, len(mc.Chain))
	copy(chain, mc.Chain)
	found := false
	for i := range chain {
		if chain[i].Provider == req.Provider && chain[i].Model == req.ModelID {
			chain[i].PriorityBoost = boost
			found = true
		}
	}
	if !found {
		writeAPIError(w, 404, fmt.Sprintf("endpoint %s:%s not in %q chain", req.Provider, req.ModelID, req.Model), "invalid_request_error", "unknown_endpoint")
		return
	}
	mc.Chain = chain
	newModels[req.Model] = mc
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
	json.NewEncoder(w).Encode(map[string]any{
		"status":   "ok",
		"model":    req.Model,
		"provider": req.Provider,
		"model_id": req.ModelID,
		"boost":    boost,
		"cleared":  clear || boost == 0,
	})
}
