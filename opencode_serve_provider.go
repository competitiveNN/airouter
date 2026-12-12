//go:build opencode_serve

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

// osProviderServer serves model ids of the form "provider/model" directly
// against the configured providers in config.yaml, applying each provider's
// auth style, headers and (for OpenCode gateways) the free-tier gate body and
// client-attribution headers. It is the standalone equivalent of the airouter
// provider proxy, scoped to OpenAI-compatible chat completions, and is what
// makes `./opencode-serve -port 4096` answer `opencode/big-pickle` without
// an external gateway.
type osProviderServer struct {
	cfg      *atomic.Pointer[Config]
	router   *Router
	proxy    *Proxy
	maxConc  int
	sem      chan struct{}
	reqs     uint64
	errs     uint64
	inflight int64
}

func newOSProviderServer(cfg *Config, maxConc int) *osProviderServer {
	if maxConc <= 0 {
		maxConc = 4
	}
	s := &osProviderServer{
		cfg:     &atomic.Pointer[Config]{},
		maxConc: maxConc,
		sem:     make(chan struct{}, maxConc),
	}
	s.cfg.Store(cfg)
	s.router = NewRouter(cfg, "")
	s.proxy = NewProxy(cfg)
	s.proxy.SetProtocolResolver(s.router.ProtocolFor)
	return s
}

func (s *osProviderServer) cfgLoad() *Config {
	if s.cfg == nil {
		return nil
	}
	return s.cfg.Load()
}

func (s *osProviderServer) acquireSlot(ctx context.Context) bool {
	select {
	case s.sem <- struct{}{}:
		atomic.AddInt64(&s.inflight, 1)
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *osProviderServer) releaseSlot() {
	select {
	case <-s.sem:
	default:
	}
	atomic.AddInt64(&s.inflight, -1)
}

// resolveModel splits a client model id "provider/model" into the configured
// provider name and the upstream model id. Returns ok=false when the provider
// is not configured.
func (s *osProviderServer) resolveModel(id string) (provider, upstream string, ok bool) {
	prefix, rest, found := strings.Cut(id, "/")
	if !found || rest == "" {
		return "", "", false
	}
	cfg := s.cfgLoad()
	if cfg == nil {
		return "", "", false
	}
	if _, ok := cfg.Providers[prefix]; !ok {
		return "", "", false
	}
	return prefix, rest, true
}

// modelIDs lists the unique provider/model ids advertised by this server.
func (s *osProviderServer) modelIDs() []string {
	cfg := s.cfgLoad()
	if cfg == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, mc := range cfg.Models {
		for _, ep := range mc.Chain {
			id := ep.Provider + "/" + ep.Model
			if seen[id] {
				continue
			}
			seen[id] = true
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

func (s *osProviderServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"healthy":  true,
		"version":  "1.0.0",
		"inflight": atomic.LoadInt64(&s.inflight),
	})
}

func (s *osProviderServer) handleModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	atomic.AddUint64(&s.reqs, 1)
	type modelEntry struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		OwnedBy string `json:"owned_by"`
	}
	w.Header().Set("Content-Type", "application/json")
	data := make([]modelEntry, 0)
	for _, id := range s.modelIDs() {
		provider, _, _ := strings.Cut(id, "/")
		data = append(data, modelEntry{ID: id, Object: "model", OwnedBy: provider})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data":   data,
	})
}

func (s *osProviderServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "opencode_serve_requests_total %d\n", atomic.LoadUint64(&s.reqs))
	fmt.Fprintf(w, "opencode_serve_errors_total %d\n", atomic.LoadUint64(&s.errs))
	fmt.Fprintf(w, "opencode_serve_inflight %d\n", atomic.LoadInt64(&s.inflight))
	fmt.Fprintf(w, "opencode_serve_max_concurrency %d\n", s.maxConc)
}

func (s *osProviderServer) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	atomic.AddUint64(&s.reqs, 1)

	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		atomic.AddUint64(&s.errs, 1)
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var head struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		atomic.AddUint64(&s.errs, 1)
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if head.Model == "" {
		atomic.AddUint64(&s.errs, 1)
		http.Error(w, "model parameter required", http.StatusBadRequest)
		return
	}

	provider, upstreamModel, ok := s.resolveModel(head.Model)
	if !ok {
		atomic.AddUint64(&s.errs, 1)
		http.Error(w, "unknown model: "+head.Model, http.StatusNotFound)
		return
	}

	cfg := s.cfgLoad()
	if cfg == nil {
		atomic.AddUint64(&s.errs, 1)
		writeAPIError(w, http.StatusServiceUnavailable, "No configuration loaded", "server_error", "no_config")
		return
	}
	if _, ok := cfg.Providers[provider]; !ok {
		atomic.AddUint64(&s.errs, 1)
		http.Error(w, "unknown provider: "+provider, http.StatusNotFound)
		return
	}
	endpoint := ModelEndpoint{Provider: provider, Model: upstreamModel}

	if !s.acquireSlot(r.Context()) {
		atomic.AddUint64(&s.errs, 1)
		http.Error(w, "server busy", http.StatusServiceUnavailable)
		return
	}
	defer s.releaseSlot()

	sessionID := bodySessionID(body)
	if head.Stream {
		s.streamChat(w, r, body, endpoint, sessionID)
		return
	}
	s.forwardChat(w, r, body, endpoint, sessionID)
}

func (s *osProviderServer) forwardChat(w http.ResponseWriter, r *http.Request, body []byte, endpoint ModelEndpoint, sessionID string) {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Minute)
	defer cancel()

	cfg := s.cfgLoad()
	numKeys := providerAPIKeyCount(cfg, endpoint.Provider)

	start := 0
	var lastErr error
	var lastStatus int
	var lastHeaders http.Header
	var lastBody []byte

	for i := 0; i < numKeys; i++ {
		idx := (start + i) % numKeys
		ep := endpoint
		ep.setKeyIndex(idx)

		resp, release, err := s.proxy.Forward(ctx, body, ep, sessionID, nil)
		if err != nil {
			lastErr = err
			log.Printf("[opencode-serve] %s/%s (key %d) forward failed: %v", endpoint.Provider, endpoint.Model, idx, err)
			continue
		}
		// Cap the read so one oversized upstream response cannot pin
		// unbounded memory; the +1 makes an overflow detectable instead of
		// silently truncating a valid-looking response (as does the gateway's
		// non-stream path, api.go).
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBodyBytes+1))
		resp.Body.Close()
		release()

		if readErr == nil && len(raw) > maxUpstreamBodyBytes {
			readErr = fmt.Errorf("upstream response body exceeds %d bytes", maxUpstreamBodyBytes)
		}
		if readErr != nil {
			lastErr = readErr
			lastStatus = http.StatusBadGateway
			continue
		}

		if resp.StatusCode < 400 || !retryableProxyStatus(resp.StatusCode) {
			// Success / non-retryable: aggregate opencode SSE when the client
			// asked for a non-streaming response but the gate forced a stream.
			out := raw
			if isOpencodeProvider(endpoint.Provider) && strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
				converted, cerr := opencodeAggregateStream(raw, endpoint.Model, time.Now().Unix())
				if cerr == nil {
					out = converted
				}
			}
			for k, v := range resp.Header {
				if isHopByHopHeader(k) {
					continue
				}
				if isOpencodeProvider(endpoint.Provider) && strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
					// Drop the upstream framing headers; we are writing JSON.
					if strings.EqualFold(k, "Content-Type") || strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Transfer-Encoding") {
						continue
					}
				}
				w.Header()[k] = v
			}
			if isOpencodeProvider(endpoint.Provider) && strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
				w.Header().Set("Content-Type", "application/json")
			}
			w.WriteHeader(resp.StatusCode)
			if _, err := w.Write(out); err != nil {
				log.Printf("[opencode-serve] %s/%s response write failed: %v", endpoint.Provider, endpoint.Model, err)
			}
			return
		}

		lastStatus = resp.StatusCode
		lastHeaders = resp.Header.Clone()
		lastBody = raw
		log.Printf("[opencode-serve] %s/%s (key %d) returned %d, retrying next key", endpoint.Provider, endpoint.Model, idx, resp.StatusCode)
	}

	if lastStatus != 0 {
		for k, v := range lastHeaders {
			if isHopByHopHeader(k) {
				continue
			}
			w.Header()[k] = v
		}
		w.WriteHeader(lastStatus)
		if _, err := w.Write(lastBody); err != nil {
			log.Printf("[opencode-serve] %s/%s response write failed: %v", endpoint.Provider, endpoint.Model, err)
		}
		return
	}
	if lastErr != nil {
		log.Printf("[opencode-serve] %s/%s all keys failed: %v", endpoint.Provider, endpoint.Model, lastErr)
	}
	writeAPIError(w, http.StatusBadGateway, "Upstream error", "upstream_error", "upstream_unavailable")
}

func (s *osProviderServer) streamChat(w http.ResponseWriter, r *http.Request, body []byte, endpoint ModelEndpoint, sessionID string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "Streaming not supported", "server_error", "streaming_unsupported")
		return
	}
	tw := &trackWriter{w: w}
	cfg := s.cfgLoad()
	numKeys := providerAPIKeyCount(cfg, endpoint.Provider)
	start := 0
	for i := 0; i < numKeys; i++ {
		idx := (start + i) % numKeys
		ep := endpoint
		ep.setKeyIndex(idx)
		attemptTimeout := minContextTimeout
		_, _, _, err := s.proxy.StreamToClient(r.Context(), tw, flusher, body, ep, attemptTimeout, sessionID, StreamAttemptOptions{KeepaliveInterval: prefillKeepalive})
		if err == nil {
			return
		}
		var pErr *ProxyError
		var provErr *ProviderError
		proxyTag := "direct"
		if errors.As(err, &pErr) {
			if url := pErr.ProxyURL(); url != "" {
				proxyTag = "proxied via " + url
				s.proxy.MarkProxyDown(url, proxyCooldown)
			}
		} else if errors.As(err, &provErr) {
			if url := provErr.ProxyURL(); url != "" {
				proxyTag = "proxied via " + url
			}
		}
		log.Printf("[opencode-serve] %s/%s (key %d) stream failed (%s): %v", endpoint.Provider, endpoint.Model, idx, proxyTag, err)
		if tw.n > 0 {
			break
		}
	}
	if tw.n == 0 && tw.raw == 0 {
		// Nothing reached the wire: the 200 is uncommitted, so it is safe to
		// drop the SSE headers and answer with a real HTTP error status.
		w.Header().Del("Content-Type")
		w.Header().Del("Cache-Control")
		w.Header().Del("Connection")
		writeAPIError(w, http.StatusBadGateway, "Upstream error", "upstream_error", "upstream_unavailable")
		return
	}
	// A keepalive may already have committed the 200 status line; an HTTP
	// error status is no longer possible. Terminate the stream well-formed
	// instead of committing a superfluous WriteHeader.
	_, _ = fmt.Fprintf(w, "data: {\"error\":{\"message\":\"Upstream error\",\"type\":\"upstream_error\"}}\n\n")
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
}

// trackWriter counts bytes that reach the client so a streaming attempt that
// failed before its first write can still return a real HTTP error instead of
// a committed 200 with an empty body. Keepalive comments are tracked
// separately: they carry no content, so they do not stop a cross-key retry,
// but they DO commit the status line on the wire, so the failure path must
// know whether any byte reached the client.
type trackWriter struct {
	w   io.Writer
	n   int64
	raw int64
}

func (t *trackWriter) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	t.raw += int64(n)
	if string(p) != ": keepalive\n\n" {
		t.n += int64(n)
	}
	return n, err
}

func retryableProxyStatus(code int) bool {
	if code == http.StatusUnauthorized || code == http.StatusForbidden || code == http.StatusTooManyRequests {
		return true
	}
	return code >= 500
}

func providerAPIKeyCount(cfg *Config, provider string) int {
	if cfg == nil {
		return 1
	}
	if pc, ok := cfg.Providers[provider]; ok {
		// A provider without configured keys still gets one attempt: the key
		// resolves to the empty string and the provider's auth style decides
		// what to send (the opencode gateways accept "Bearer public").
		// Counting zero keys would skip the upstream entirely.
		if n := pc.NumAPIKeys(); n > 0 {
			return n
		}
	}
	return 1
}
