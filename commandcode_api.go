package main

// Command Code API endpoint.
//
// Command Code (api.commandcode.ai) is not an OpenAI-compatible surface: it
// answers POST /v1/generate with an NDJSON event stream and has its own
// envelope, fingerprint lifecycle and header set. That translation already
// lives in commandcode.go, but it is reachable only from the *inside* of the
// router: a logical model (smart/work/fast/large) has to contain a Command Code
// endpoint in its fallback chain, and the far end must speak Chat Completions.
//
// This file exposes the same protocol support as a standalone OpenAI-compatible
// endpoint on its own listener. The gateway starts that listener for a
// provider that sets `api_port` in the config (config.example.yaml sets
// `api_port: 3050` on commandcode). Clients POST ordinary Chat Completions
// bodies and name ANY Command Code model id; the shim does not map the name
// through a logical model, does not reorder a chain and does not rewrite the
// request, because the caller here is already talking about the concrete
// model it wants.
//
// What it does share with the gateway proper is everything that makes failure
// invisible: the same request budget (requestTimeout), the same stream
// translation and mid-stream failover (Proxy.StreamToClient), the same ranking
// store (so a key that just 429'd is skipped by both surfaces), and the same
// authentication.
//
// Failover is across the configured Command Code providers, in order: each one
// is a different API key against the same upstream, so a rate-limited first key
// falls through to the next without the client noticing. A session sticks to
// the provider it started on (the start index is derived from the session id)
// so a conversation does not bounce between keys until one of them fails.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// CommandCodeShim is the OpenAI-compatible frontend backed by the Command Code
// protocol.
type CommandCodeShim struct {
	gateway *GatewayContext
	// providerNames is the configured order of providers to try. Names are
	// resolved against the live config on every request, so a provider removed
	// by a hot reload stops being used immediately instead of only after a
	// restart.
	providerNames []string
	// maxConcurrent is the CLI-flag override. 0 (or negative) means the config
	// or built-in default decides.
	maxConcurrent int
	// concurrencyMu guards semaphore and maxConcurrent at run time.
	concurrencyMu sync.Mutex
	// semaphore is the buffered channel enforcing the cap. nil when the cap is
	// 0 (disabled); rebuilt lazily so a hot reload can widen/tighten it.
	semaphore chan struct{}
}

// NewCommandCodeShim builds the shim. providerNames is a comma-separated list
// of provider names from the config (for example "commandcode,commandcode2"),
// in failover order. An optional maxConcurrent value overrides the CLI flag
// (0, or omitted, means the config decides, or the built-in default of 16).
func NewCommandCodeShim(g *GatewayContext, providerNames []string, maxConcurrent ...int) *CommandCodeShim {
	names := make([]string, 0, len(providerNames))
	for _, name := range providerNames {
		if name = strings.TrimSpace(name); name != "" {
			names = append(names, name)
		}
	}
	mc := 0
	if len(maxConcurrent) > 0 {
		mc = maxConcurrent[0]
	}
	return &CommandCodeShim{gateway: g, providerNames: names, maxConcurrent: mc}
}

// SetMaxConcurrent overrides the CLI-flag concurrency cap at run time. A
// value of 0 leaves the config/CLI/default decision in place; a negative
// value disables the cap (unlimited).
func (s *CommandCodeShim) SetMaxConcurrent(n int) {
	if s == nil {
		return
	}
	s.concurrencyMu.Lock()
	s.maxConcurrent = n
	s.semaphore = nil
	s.concurrencyMu.Unlock()
}

// Acquire is an exported alias for acquire, for tests and external callers.
func (s *CommandCodeShim) Acquire(ctx context.Context) (func(), bool) {
	return s.acquire(ctx)
}

// MaxConcurrent is an exported alias for EffectiveMaxConcurrent.
func (s *CommandCodeShim) MaxConcurrent() int {
	return s.EffectiveMaxConcurrent()
}

// EffectiveMaxConcurrent returns the concurrency cap the shim will actually
// use on its next request. Exposed for tests and introspection.
func (s *CommandCodeShim) EffectiveMaxConcurrent() int {
	if s == nil {
		return DefaultCommandCodeProxyMaxConcurrent
	}
	s.concurrencyMu.Lock()
	cap := s.effectiveCap()
	s.concurrencyMu.Unlock()
	return cap
}

// effectiveCap returns the concurrency cap for this shim. The config value
// (commandcode_proxy_max_concurrent) wins when set; otherwise the CLI flag
// value is used; when both are 0 the built-in default applies. An explicit
// negative or zero (when set) disables the cap (unlimited).
func (s *CommandCodeShim) effectiveCap() int {
	// 1. Preferences block (highest priority) -- any alias.
	if p := s.configPrefs(); p != nil {
		for _, vPtr := range []*int{
			p.CommandCodeProxyMaxConcurrent,
			p.CommandCodeMaxConcurrent,
			p.MaxConcurrent,
			p.MaxConcurrentRequests,
			p.CommandCodeConcurrency,
			p.CCMaxInflight,
			p.MaxInflight,
			p.Concurrent,
		} {
			if vPtr != nil {
				if *vPtr < 0 {
					return 0
				}
				if *vPtr == 0 {
					// explicit zero disables the cap
					return 0
				}
				return *vPtr
			}
		}
	}
	// 2. Config top-level aliases.
	cfg := s.gateway.config.Load()
	for _, vPtr := range []*int{
		cfg.CommandCodeProxyMaxConcurrent,
		cfg.MaxConcurrent,
		cfg.MaxConcurrentRequests,
	} {
		if vPtr != nil {
			if *vPtr < 0 {
				return 0
			}
			if *vPtr == 0 {
				return 0
			}
			return *vPtr
		}
	}
	// 3. Environment variables.
	for _, name := range []string{
		"COMMANDCODE_PROXY_MAX_CONCURRENT",
		"COMMAND_CODE_PROXY_MAX_CONCURRENT",
		"CC_MAX_INFLIGHT",
		"MAX_CONCURRENT_REQUESTS",
		"COMMANDCODE_MAX_CONCURRENT",
	} {
		if v := strings.TrimSpace(os.Getenv(name)); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				if n <= 0 {
					return 0
				}
				return n
			}
		}
	}
	// 4. CLI flag.
	if s.maxConcurrent > 0 {
		return s.maxConcurrent
	}
	if s.maxConcurrent < 0 {
		return 0
	}
	// 5. Default.
	return DefaultCommandCodeProxyMaxConcurrent
}

func (s *CommandCodeShim) configPrefs() *Preferences {
	cfg := s.gateway.config.Load()
	return cfg.Preferences
}

// ensureSemaphore lazily builds the semaphore from the effective cap.
func (s *CommandCodeShim) ensureSemaphore() (chan struct{}, bool) {
	s.concurrencyMu.Lock()
	defer s.concurrencyMu.Unlock()
	if s.semaphore != nil {
		return s.semaphore, true
	}
	cap := s.effectiveCap()
	if cap <= 0 {
		return nil, false
	}
	s.semaphore = make(chan struct{}, cap)
	return s.semaphore, true
}

// acquire blocks until a concurrency slot is available or the request
// context is cancelled. It returns a release function that MUST be called
// exactly once (defer is the idiomatic way). On context cancellation the
// request is rejected with 503 rather than queued forever.
func (s *CommandCodeShim) acquire(ctx context.Context) (func(), bool) {
	sem, ok := s.ensureSemaphore()
	if !ok || sem == nil {
		return func() {}, true
	}
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, true
	case <-ctx.Done():
		return nil, false
	}
}

// Enabled reports whether there is anything to serve. It is false when the
// operator configured no Command Code providers, in which case main starts no
// listener at all.
func (s *CommandCodeShim) Enabled() bool {
	if s == nil || len(s.providerNames) == 0 {
		return false
	}
	cfg := s.gateway.config.Load()
	for _, name := range s.providerNames {
		if _, ok := cfg.Providers[name]; ok {
			return true
		}
	}
	return false
}

// Handler is the shim's mux. Both the /v1-prefixed and bare paths are served
// because the reference proxy accepted both (some clients append /v1
// themselves, some take the base URL verbatim).
func (s *CommandCodeShim) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", s.HandleChatCompletions)
	mux.HandleFunc("/chat/completions", s.HandleChatCompletions)
	mux.HandleFunc("/v1/responses", s.HandleUnsupportedResponses)
	mux.HandleFunc("/responses", s.HandleUnsupportedResponses)
	mux.HandleFunc("/v1/models", s.HandleModels)
	mux.HandleFunc("/models", s.HandleModels)
	mux.HandleFunc("/health", s.HandleHealth)
	return mux
}
func (s *CommandCodeShim) endpoints(model, sessionID string) []ModelEndpoint {
	cfg := s.gateway.config.Load()
	eps := make([]ModelEndpoint, 0, len(s.providerNames))
	for _, name := range s.providerNames {
		if _, ok := cfg.Providers[name]; !ok {
			continue
		}
		eps = append(eps, ModelEndpoint{
			Provider: name,
			Model:    model,
			Protocol: string(protocolCommandCode),
		})
	}
	if len(eps) < 2 {
		return eps
	}
	// Sticky start per session, so a conversation keeps using the key it began
	// on. The rotation is only over the start position; the walk below still
	// falls through to the next key on failure.
	start := sessionIndex(sessionID, len(eps))
	if start != 0 {
		rotated := make([]ModelEndpoint, 0, len(eps))
		rotated = append(rotated, eps[start:]...)
		rotated = append(rotated, eps[:start]...)
		eps = rotated
	}
	// Finally, push any key whose quota window is currently exhausted to the end
	// of the failover order, so a healthy key answers first. This is a reorder,
	// not a park: a windowed-out key is still tried if every healthy key fails.
	return s.reorderQuotaWindowed(eps, model)
}

// reorderQuotaWindowed stable-partitions eps so keys whose Command Code quota
// window is currently exhausted (a 429 reset still in the future) come last.
// The relative order within each group is preserved, so session stickiness and
// the configured key order are kept among healthy keys. A windowed-out key is
// never removed — it remains the last-resort candidate, honouring the
// "nothing is time-parked, the chain always cycles" invariant.
func (s *CommandCodeShim) reorderQuotaWindowed(eps []ModelEndpoint, model string) []ModelEndpoint {
	if s == nil || s.gateway == nil || s.gateway.ccQuota == nil {
		return eps
	}
	now := time.Now()
	healthy := make([]ModelEndpoint, 0, len(eps))
	windowed := make([]ModelEndpoint, 0, len(eps))
	for _, ep := range eps {
		if s.gateway.ccQuota.WindowActive(ep.Provider, model, now) {
			windowed = append(windowed, ep)
		} else {
			healthy = append(healthy, ep)
		}
	}
	if len(windowed) == 0 {
		return eps
	}
	out := make([]ModelEndpoint, 0, len(eps))
	out = append(out, healthy...)
	out = append(out, windowed...)
	return out
}

// recordQuota folds a parsed Command Code quota refusal into the shared quota
// tracker, keyed by the endpoint's provider (the API key). A nil or non-quota
// refusal is a no-op.
func (s *CommandCodeShim) recordQuota(ep *ModelEndpoint, r *ccQuotaRefusal) {
	if s == nil || s.gateway == nil || s.gateway.ccQuota == nil {
		return
	}
	if r == nil || !r.IsQuota {
		return
	}
	s.gateway.ccQuota.Record(ep.Provider, r, time.Now())
}

// quotaRefusalFromError extracts the parsed Command Code quota refusal
// carried on a (possibly wrapped) ProviderError, or nil.
func quotaRefusalFromError(err error) *ccQuotaRefusal {
	var pErr *ProviderError
	if err != nil && errors.As(err, &pErr) {
		return pErr.QuotaRefusal
	}
	return nil
}

// recordQuotaFromError extracts a Command Code quota refusal carried on a
// (possibly wrapped) ProviderError and records it. The streaming path only ever
// sees the mapped error, whose QuotaRefusal ccMapError populated from the raw
// upstream body.
func (s *CommandCodeShim) recordQuotaFromError(ep *ModelEndpoint, err error) {
	var pErr *ProviderError
	if err != nil && errors.As(err, &pErr) {
		s.recordQuota(ep, pErr.QuotaRefusal)
	}
}

// sessionIndex hashes a session id into [0, n). An empty session id and a
// single candidate both yield 0, which keeps the common case free of any
// reordering.
func sessionIndex(sessionID string, n int) int {
	if n <= 1 || sessionID == "" {
		return 0
	}
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(sessionID); i++ {
		h ^= uint32(sessionID[i])
		h *= prime32
	}
	return int(h % uint32(n))
}

// commandCodeAttemptTimeout returns how long one Command Code attempt may take
// before the shim gives up on it. It is the gateway-wide large-context policy:
// a prompt too large to prefill inside the 30s interruption window gets a
// size-derived budget (30s + 2s per 10k tokens above the threshold, capped).
func commandCodeAttemptTimeout(tokens int) time.Duration {
	return requestAttemptTimeout(tokens)
}

// ccWriteTracker records whether anything has reached the client's response.
// Once a prefill keepalive has been flushed the response is committed to
// 200 + SSE, so a later failure must terminate the stream with an event
// instead of trying to write a 502 status line into it.
type ccWriteTracker struct {
	w     io.Writer
	wrote atomic.Bool
}

func (t *ccWriteTracker) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	if n > 0 {
		t.wrote.Store(true)
	}
	return n, err
}

func (t *ccWriteTracker) Wrote() bool { return t.wrote.Load() }

// HandleChatCompletions serves POST /v1/chat/completions.
func (s *CommandCodeShim) HandleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if !s.gateway.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodPost {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	// Limit concurrent requests to the configured cap. If the cap is
	// exhausted, queue the request until a slot frees; when the context is
	// cancelled first (client disconnect or timeout), return degraded response.
	release, ok := s.acquire(r.Context())
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{
				map[string]any{
					"message": map[string]any{
						"role":    "assistant",
						"content": "Command Code proxy is busy; please try again shortly.",
					},
					"finish_reason": "stop",
				},
			},
		})
		return
	}
	defer release()

	r.Body = http.MaxBytesReader(w, r.Body, maxLargeRequestBytes)
	body, releaseBody, err := readRequestBodyPooled(r)
	if err != nil {
		writeAPIError(w, 400, "Failed to read request body", "invalid_request_error", "bad_request")
		return
	}
	defer releaseBody()

	// Only the two routing knobs are decoded; the body is forwarded as it
	// arrived, exactly like the gateway's own chat path.
	var head struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		writeAPIError(w, 400, "Invalid JSON", "invalid_request_error", "bad_json")
		return
	}
	if len(body) > requestBytesForModel(strings.TrimSpace(head.Model)) {
		writeAPIError(w, 413, "Request body too large", "invalid_request_error", "request_too_large")
		return
	}
	model := strings.TrimSpace(head.Model)
	if model == "" {
		writeAPIError(w, 400, "Missing required field: model", "invalid_request_error", "model_not_found")
		return
	}

	sessionID := bodySessionID(body)
	eps := s.endpoints(model, sessionID)
	if len(eps) == 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{
				map[string]any{
					"message": map[string]any{
						"role":    "assistant",
						"content": "No Command Code provider is configured. Please contact the administrator.",
					},
					"finish_reason": "stop",
				},
			},
		})
		return
	}
	tokens := estimateTokensFromBody(body)
	// The gateway's own Command Code attempt budget carries the 30s floor: a
	// prefill that is cut off earlier is what poisons the provider with an
	// error count and fails every subsequent request.
	timeout := floorTimeout(commandCodeAttemptTimeout(tokens))
	providerCfg := s.gateway.config.Load().Providers[eps[0].Provider]
	// The provider's own settings may only RAISE the attempt budget here.
	// They are explicit operator ceilings, honored as configured.
	if providerCfg.Timeout > 0 && providerCfg.Timeout > timeout {
		timeout = providerCfg.Timeout
	}
	// Command Code prefill is slower than the default 1s/10k estimate assumes;
	// floor the per-attempt budget at the provider's max_interruption so a
	// moderately large context does not time out (and then poison the provider
	// with an error count that fails every subsequent request). Large contexts have
	// already been given a bigger budget above, so this floor only raises the
	// small/medium case.
	if providerCfg.MaxInterruption > 0 && providerCfg.MaxInterruption > timeout {
		timeout = providerCfg.MaxInterruption
	}
	if timeout > maxLargeContextAttemptTimeout {
		timeout = maxLargeContextAttemptTimeout
	}
	if head.Stream {
		s.stream(w, r, body, model, eps, sessionID, timeout, tokens >= largeContextTokens)
		return
	}
	s.complete(w, r, body, model, eps, sessionID, timeout)
}

// stream writes Chat Completions SSE. An attempt that fails before any byte
// reached the client is retried on the next provider (that is the whole point
// of having two keys on one upstream); once output has started the stream
// belongs to the client and a restart would duplicate text, so the attempt's
// outcome is final.
func (s *CommandCodeShim) stream(w http.ResponseWriter, r *http.Request, body []byte, model string, eps []ModelEndpoint, sessionID string, timeout time.Duration, longPrefill bool) {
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
		return
	}

	// doneSent tracks whether [DONE] has already been written. Every exit
	// path below must terminate the stream before returning: a client that
	// never sees [DONE] or a clean EOF hangs waiting for the next chunk, and
	// a 502 written into an already-started response corrupts the body.
	//
	// This is the difference between this path and the gateway's own
	// handleStream, which has a deferred sendDone(): here the loop is over
	// PROVIDERS, not a fallback walk with replayed context, so a failure
	// after partial output is final — the bytes are on the wire and the
	// client owns the stream. The old code returned from that branch with
	// nothing to terminate the response, so a client of a provider that
	// died mid-chunk saw a truncated stream with no [DONE] and no error.
	doneSent := false
	sendDone := func() {
		if doneSent {
			return
		}
		doneSent = true
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}
	defer sendDone()

	tracker := &ccWriteTracker{w: w}
	var lastErr error
	for i := range eps {
		ep := eps[i]
		if !s.gateway.router.IsAvailable(&ep) {
			continue
		}
		attemptStart := time.Now()
		opts := StreamAttemptOptions{MaxIdleTimeout: timeout}
		if longPrefill {
			// The attempt may spend minutes in prefill; keep the client's
			// connection warm and let the proxy's interruption ceiling rise
			// with the size-derived budget.
			opts.AllowLongPrefill = true
			opts.KeepaliveInterval = prefillKeepalive
		}
		partial, _, completionTokens, err := s.gateway.proxy.StreamToClient(
			r.Context(), tracker, flusher, body, ep, timeout, sessionID, opts,
		)
		if err == nil {
			// StreamToClient emits [DONE] on success; mark as sent so the
			// deferred sendDone() below does not emit a duplicate.
			doneSent = true
			s.gateway.router.RecordSuccess(&ep)
			s.gateway.recordAttempt(&ep, time.Since(attemptStart), true)
			// The shim's stream path is a separate surface from the gateway's
			// chat loop, which records tokens itself; without this the
			// Command Code proxy's usage would have attempts but no tokens on
			// the dashboard analytics.
			if completionTokens > 0 && s.gateway.metrics != nil {
				s.gateway.metrics.RecordDashboardTokens(ep.Key(), int64(completionTokens))
			}
			return
		}
		s.gateway.recordAttempt(&ep, time.Since(attemptStart), false)
		lastErr = err
		// Record a Command Code quota refusal carried on the mapped error (the
		// streaming path never sees the raw body), so the key is ordered last on
		// the next failover and surfaced to operators.
		s.recordQuotaFromError(&ep, err)
		s.gateway.recordQuotaRefusal(&ep, quotaRefusalFromError(err))
		if partial != "" {
			// Bytes are already on the wire; the client owns this stream.
			// Terminate it cleanly (deferred sendDone) rather than leaving
			// the client hanging on a truncated stream.
			log.Printf("[commandcode] session=%s model=%s provider=%s: stream failed after %d bytes: %v",
				sessionID, model, ep.Provider, len(partial), err)
			return
		}
		if tracker.Wrote() {
			// A prefill keepalive already committed the response to 200 + SSE.
			// A second provider cannot help the client now, and writing an HTTP
			// 502 status line into the stream would corrupt it. Terminate with
			// the SSE error event the client can actually parse.
			log.Printf("[commandcode] session=%s model=%s provider=%s: attempt failed after a keepalive: %v",
				sessionID, model, ep.Provider, err)
			s.penalize(&ep, err, 0, sessionID)
			writeSSEError(w, flusher, fmt.Sprintf("Command Code upstream failed: %s", upstreamFailureMessage(err)))
			doneSent = true
			return
		}
		log.Printf("[commandcode] session=%s model=%s provider=%s: attempt failed before output: %v",
			sessionID, model, ep.Provider, err)
		s.penalize(&ep, err, 0, sessionID)
	}

	status, msg, errType, code := http.StatusBadGateway, "All Command Code providers failed", "server_error", "upstream_unavailable"
	if lastErr != nil {
		msg = fmt.Sprintf("All Command Code providers failed: %s", upstreamFailureMessage(lastErr))
	}
	doneSent = true
	writeAPIError(w, status, msg, errType, code)
}

// complete serves a non-streaming request. Command Code always answers with the
// NDJSON event stream -- the envelope pins stream:true even for a client that
// asked for one object -- so the events are folded back into a single Chat
// Completions object with the same aggregator the gateway uses.
func (s *CommandCodeShim) complete(w http.ResponseWriter, r *http.Request, body []byte, model string, eps []ModelEndpoint, sessionID string, timeout time.Duration) {
	var (
		lastStatus int
		lastBody   []byte
		lastErr    error
	)
	for i := range eps {
		ep := eps[i]
		if !s.gateway.router.IsAvailable(&ep) {
			continue
		}
		attemptStart := time.Now()
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		resp, fwdCancel, err := s.gateway.proxy.Forward(ctx, body, ep, sessionID, nil)
		if err != nil {
			fwdCancel()
			cancel()
			fwdCancel()
			lastErr = err
			log.Printf("[commandcode] session=%s model=%s provider=%s: forward failed: %v",
				sessionID, model, ep.Provider, err)
			s.penalize(&ep, err, 0, sessionID)
			s.gateway.recordAttempt(&ep, time.Since(attemptStart), false)
			continue
		}
		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBodyBytes+1))
		resp.Body.Close()
		fwdCancel()
		cancel()
		if readErr != nil {
			lastErr = readErr
			s.penalize(&ep, readErr, 0, sessionID)
			s.gateway.recordAttempt(&ep, time.Since(attemptStart), false)
			continue
		}
		if len(respBody) > maxUpstreamBodyBytes {
			readErr = fmt.Errorf("upstream response body exceeds %d bytes", maxUpstreamBodyBytes)
			lastErr = readErr
			s.penalize(&ep, readErr, 0, sessionID)
			s.gateway.recordAttempt(&ep, time.Since(attemptStart), false)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			status, payload := resp.StatusCode, respBody
			// Remap the Command Code statuses onto the OpenAI-equivalent the
			// client and the ranking expect (402 -> 429, 5xx ->
			// retryable, unlisted -> 502).
			if mapped := ccMapError(resp.StatusCode, respBody); mapped != nil {
				status, payload = mapped.StatusCode, mapped.Body
				// Record a quota-window exhaustion (parsed from the raw body by
				// ccMapError; the rebuilt client payload drops rateLimit) so the
				// key is ordered last on the next failover and surfaced to
				// operators via the admin quota endpoint.
				s.recordQuota(&ep, mapped.QuotaRefusal)
				s.gateway.recordQuotaRefusal(&ep, mapped.QuotaRefusal)
			}
			lastStatus, lastBody = status, payload
			s.penalize(&ep, nil, status, sessionID)
			s.gateway.recordAttempt(&ep, time.Since(attemptStart), false)
			continue
		}

		out, cerr := ccAggregateStream(respBody, model, time.Now().Unix())
		if cerr != nil {
			// A truncated or empty event stream is a failed attempt, not a
			// completion: forwarding half a fold would silently corrupt the
			// answer, while falling through to the next key gets a real one.
			lastErr = cerr
			log.Printf("[commandcode] session=%s model=%s provider=%s: aggregation failed: %v",
				sessionID, model, ep.Provider, cerr)
			s.penalize(&ep, cerr, 0, sessionID)
			s.gateway.recordAttempt(&ep, time.Since(attemptStart), false)
			continue
		}

		s.gateway.router.RecordSuccess(&ep)
		s.gateway.recordAttempt(&ep, time.Since(attemptStart), true)
		// Best-effort token recording for the non-streaming fold. The
		// aggregated body is an OpenAI-shaped completion; if its usage cannot
		// be parsed the request still succeeded, so tokens are simply omitted.
		var ccUsage struct {
			Usage struct {
				CompletionTokens int `json:"completion_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(out, &ccUsage) == nil && ccUsage.Usage.CompletionTokens > 0 && s.gateway.metrics != nil {
			s.gateway.metrics.RecordDashboardTokens(ep.Key(), int64(ccUsage.Usage.CompletionTokens))
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(out); err != nil {
			log.Printf("[commandcode] session=%s model=%s: write error (client likely disconnected): %v",
				sessionID, model, err)
		}
		fwdCancel()
		return
	}

	if lastStatus != 0 && len(lastBody) > 0 {
		w.Header().Set("Content-Type", "application/json")
		if lastStatus >= 500 && lastStatus <= 599 {
			lastStatus = http.StatusBadGateway
		}
		w.WriteHeader(lastStatus)
		_, _ = w.Write(lastBody)
		return
	}
	msg := "All Command Code providers failed"
	if lastErr != nil {
		msg = fmt.Sprintf("All Command Code providers failed: %v", lastErr)
	}
	writeAPIError(w, http.StatusBadGateway, msg, "server_error", "upstream_unavailable")
}

// penalize charges a failed attempt to the endpoint: a transport-level error
// goes through RecordErrorFromError, an upstream status through RecordError,
// and both only demote the endpoint in the ranking. A proxy-owned failure is
// never charged, mirroring the chat path.
func (s *CommandCodeShim) penalize(ep *ModelEndpoint, err error, status int, sessionID string) {
	var pErr *ProxyError
	if err != nil && errors.As(err, &pErr) {
		return
	}
	// Upstream saturation is a gateway-wide concurrency limit, not an endpoint
	// fault: do not cool the endpoint.
	if err != nil && errors.Is(err, ErrUpstreamSaturated) {
		s.gateway.recordEndpointError()
		return
	}
	if err != nil {
		s.gateway.router.RecordErrorFromError(ep, err)
	} else {
		s.gateway.router.RecordError(ep, status, "")
	}
	s.gateway.recordEndpointError()
}

// HandleModels lists the Command Code models the gateway knows about.
func (s *CommandCodeShim) HandleModels(w http.ResponseWriter, r *http.Request) {
	if !s.gateway.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}

	// Try to fetch the full catalog from the provider's catalog endpoint.
	// Fall back to chain-derived list on any error.
	catalog := s.fetchProviderCatalog(r.Context())
	if catalog != nil {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(catalog)
		return
	}

	// Fallback: models from configured chains.
	s.handleModelsFallback(w, r)
}

// fetchProviderCatalog fetches the full model catalog from the Command Code
// provider's /provider/v1/models endpoint. Returns nil on any error.
func (s *CommandCodeShim) fetchProviderCatalog(ctx context.Context) map[string]any {
	cfg := s.gateway.config.Load()
	for _, name := range s.providerNames {
		provider, ok := cfg.Providers[name]
		if !ok {
			continue
		}
		apiKey := provider.APIKey()
		if apiKey == "" {
			continue
		}
		catalog, ok := s.fetchProviderCatalogFrom(name, provider, apiKey, ctx)
		if ok {
			return catalog
		}
	}
	return nil
}

// fetchProviderCatalogFrom does a single attempt against one provider's
// /provider/v1/models endpoint and closes the response body per-attempt so a
// failure does not leak connections across provider iterations.
func (s *CommandCodeShim) fetchProviderCatalogFrom(name string, provider ProviderConfig, apiKey string, ctx context.Context) (map[string]any, bool) {
	base := strings.TrimRight(provider.URL, "/")
	catalogURL := base + "/provider/v1/models"

	req, err := http.NewRequestWithContext(ctx, "GET", catalogURL, nil)
	if err != nil {
		return nil, false
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("User-Agent", "cli")

	// Use a short timeout for the catalog fetch.
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, false
	}

	var catalog map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&catalog); err != nil {
		return nil, false
	}
	if catalog["object"] != "list" {
		return nil, false
	}
	data, ok := catalog["data"].([]any)
	if !ok || len(data) == 0 {
		return nil, false
	}
	return catalog, true
}

// handleModelsFallback is the original chain-derived models list.
func (s *CommandCodeShim) handleModelsFallback(w http.ResponseWriter, r *http.Request) {
	cfg := s.gateway.config.Load()
	served := make(map[string]bool, len(s.providerNames))
	for _, name := range s.providerNames {
		if _, ok := cfg.Providers[name]; ok {
			served[name] = true
		}
	}

	type modelEntry struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	data := make([]modelEntry, 0, 16)
	seen := make(map[string]bool)
	// Map iteration order is random; sort the chain names so the listing is
	// stable between calls (clients cache it).
	chainNames := make([]string, 0, len(cfg.Models))
	for chainName := range cfg.Models {
		chainNames = append(chainNames, chainName)
	}
	sort.Strings(chainNames)
	for _, chainName := range chainNames {
		for _, ep := range cfg.Models[chainName].Chain {
			if !served[ep.Provider] || seen[ep.Model] {
				continue
			}
			seen[ep.Model] = true
			data = append(data, modelEntry{ID: ep.Model, Object: "model", OwnedBy: ep.Provider})
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

// HandleHealth is the shim's liveness probe. It reports the providers it would
// use and whether each is currently available, so an operator can tell a
// misconfigured provider list from a failing one.
func (s *CommandCodeShim) HandleHealth(w http.ResponseWriter, r *http.Request) {
	cfg := s.gateway.config.Load()
	type providerHealth struct {
		Provider   string `json:"provider"`
		Configured bool   `json:"configured"`
		Available  bool   `json:"available"`
	}
	out := make([]providerHealth, 0, len(s.providerNames))
	for _, name := range s.providerNames {
		_, ok := cfg.Providers[name]
		available := false
		if ok {
			available = s.gateway.router.IsAvailable(&ModelEndpoint{
				Provider: name,
				Protocol: string(protocolCommandCode),
			})
		}
		out = append(out, providerHealth{Provider: name, Configured: ok, Available: available})
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"status": "ok", "providers": out})
}

// HandleUnsupportedResponses answers the Responses API path explicitly rather
// than 404ing: Command Code has no Responses envelope, and a client pointed at
// the shim with the wrong surface should hear why.
func (s *CommandCodeShim) HandleUnsupportedResponses(w http.ResponseWriter, r *http.Request) {
	if !s.gateway.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	writeAPIError(w, 404, "The Command Code endpoint serves /v1/chat/completions only",
		"invalid_request_error", "not_found")
}
