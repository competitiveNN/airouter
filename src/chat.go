package main

// chat.go — a web chat UI served by the gateway itself, a substitute
// for open-webui.
//
// The UI is a single self-contained HTML page (chatHTML) that talks to
// two proxy endpoints on this gateway:
//
//   - POST /chat/completions  -> <endpoint.url>/chat/completions
//   - POST /chat/responses    -> <endpoint.url>/responses
//   - POST /chat/models       -> GET <endpoint.url>/models
//
// The request body carries an "endpoint" object {url, api_key} naming
// the remote OpenAI-compatible API to talk to; the handler strips it
// and forwards every other field verbatim, so the full request
// vocabulary of both APIs works without re-modelling it here. The
// default endpoint is the gateway itself, exposing smart/work/fast/large.
// The model roster of an endpoint is fetched from its /models path on
// demand, so it is never configured by hand.
//
// Per-response stats (context tokens, time-to-first-token, prefill
// t/s, decode t/s) are measured here where the upstream clock is
// authoritative:
//   - streaming: the SSE stream is scanned line-by-line and passed
//     through live; the proxy appends periodic `airouter.stats` SSE
//     events (final:false) with a running decode speed, then a final
//     event (final:true) with the complete totals.
//   - non-streaming: the same numbers travel as X-Chat-* response
//     headers (headers cannot be sent after the body starts, so the
//     streaming path cannot use them).
//
// Chats, endpoints and UI state are persisted in the browser's
// localStorage, keeping the gateway stateless; the "delete all chats"
// button clears the browser-side store.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// chatMaxRequestBytes mirrors the main API's body cap.
const chatMaxRequestBytes = 32 << 20 // 32 MiB

// Response headers carrying per-request stats on non-streaming replies.
const (
	chatHeaderContextTokens = "X-Chat-Context-Tokens"
	chatHeaderTTFTMs        = "X-Chat-TTFT-Ms"
	chatHeaderElapsedMs     = "X-Chat-Elapsed-Ms"
	chatHeaderPrefillTPS    = "X-Chat-Prefill-Tokens-Per-Sec"
	chatHeaderDecodeTPS     = "X-Chat-Decode-Tokens-Per-Sec"
)

// chatStatsEvent is the SSE event the proxy appends after the upstream
// stream ends. The namespaced name cannot collide with any OpenAI or
// Responses API event, and clients that don't know it simply ignore it.
const chatStatsEvent = "airouter.stats"

// Upstream paths appended to the endpoint's base URL.
const (
	chatUpstreamCompletions = "/chat/completions"
	chatUpstreamResponses   = "/responses"
	chatUpstreamModels      = "/models"
)

const (
	chatProtocolCompletions = "completions"
	chatProtocolResponses   = "responses"
)

// chatEndpointRef is the per-request pointer to the remote API the
// proxy should talk to. The UI keeps the roster of endpoints in
// localStorage and sends the selected one with every request, so the
// gateway stays stateless and endpoint API keys never have to be
// configured server-side.
type chatEndpointRef struct {
	URL    string `json:"url"`
	APIKey string `json:"api_key"`
}

var chatHTTPClient = &http.Client{
	Transport: &http.Transport{
		MaxIdleConns:          1000,
		MaxIdleConnsPerHost:   200,
		MaxConnsPerHost:       500,
		DialContext:           (&net.Dialer{Timeout: minContextTimeout}).DialContext,
		ResponseHeaderTimeout: 300 * time.Second,
	},
}

// chatStats is the measurement payload, both as the airouter.stats
// SSE event body and (field-by-field) as response headers.
//
// Live mode is the DEFAULT: the proxy appends an airouter.stats event
// roughly every chatStatsLiveInterval while a stream is flowing (and once
// more after it ends), so the UI shows a running decode speed instead of
// waiting for the last chunk. Earlier events are cumulative, so the UI can
// either render them live or average them; the final event is the complete
// answer and carries the same fields, with elapsed_ms/generation_ms total.
type chatStats struct {
	ContextTokens int     `json:"context_tokens"`
	TTFTMs        int64   `json:"ttft_ms"`
	ElapsedMs     int64   `json:"elapsed_ms"`
	PrefillTPS    float64 `json:"prefill_tokens_per_sec,omitempty"`
	// DecodeTPS is the completion tokens per second measured so far:
	// total output tokens over the window since the first content
	// token. It is cumulative, not a short-window delta, so it is
	// comparable between live events and the final one.
	DecodeTPS float64 `json:"decode_tokens_per_sec,omitempty"`
	// Progress lets the UI drop non-terminal events: live events
	// carry "final": false and the last event "final": true. A client
	// that ignores the field still gets the same numbers from the last
	// event it saw.
	Final        bool  `json:"final"`
	GenerationMs int64 `json:"generation_ms,omitempty"`
	// OutputTokens is the number of output tokens counted so far: the
	// cumulative completion_tokens when the upstream reported usage
	// (it arrives only with the final chunk, so live events fall back
	// to counting the text deltas until then), and the real total in
	// the final event.
	OutputTokens int `json:"output_tokens"`
}

// chatStreamEvent parses one SSE data payload from either streaming
// grammar the proxy supports:
//   - Chat Completions: {"choices":[{"delta":{"content":"..."}}],
//     "usage":{...}} (usage only on the final chunk). Reasoning
//     models add delta.reasoning_content (or .reasoning / .reasoning_text).
//   - Responses: {"type":"response.output_text.delta","delta":"..."},
//     {"type":"response.reasoning_summary_text.delta","delta":"..."},
//     {"type":"response.reasoning_summary_part.delta","part":{"delta":"..."}}
//     and {"type":"response.completed","response":{"usage":{...}}}
type chatStreamEvent struct {
	Type     string             `json:"type"`
	Delta    string             `json:"delta"`
	Part     *chatStreamPart    `json:"part"`
	Choices  []chatStreamChoice `json:"choices"`
	Usage    *chatUsage         `json:"usage"`
	Response *chatResponseRef   `json:"response"`
}

// chatStreamPart carries the delta of a Responses API
// reasoning summary part, whose text lives one level down.
type chatStreamPart struct {
	Delta string `json:"delta"`
}

type chatStreamChoice struct {
	Delta   chatDeltaContent `json:"delta"`
	Message chatDeltaContent `json:"message"`
}

type chatDeltaContent struct {
	Content          string `json:"content"`
	ReasoningContent string `json:"reasoning_content"`
	Reasoning        string `json:"reasoning"`
	ReasoningText    string `json:"reasoning_text"`
}

type chatResponseRef struct {
	Usage *chatUsage `json:"usage"`
}

// chatUsage carries both grammars' token counts; the accessors prefer
// the Chat Completions spelling and fall back to the Responses one.
type chatUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	InputTokens      int `json:"input_tokens"`
	OutputTokens     int `json:"output_tokens"`
}

func (u *chatUsage) promptTokens() int {
	if u == nil {
		return 0
	}
	if u.PromptTokens > 0 {
		return u.PromptTokens
	}
	return u.InputTokens
}

func (u *chatUsage) completionTokens() int {
	if u == nil {
		return 0
	}
	if u.CompletionTokens > 0 {
		return u.CompletionTokens
	}
	return u.OutputTokens
}

// HandleChatPage serves the chat UI. Authenticated like the admin
// surface: the header is primary, ?api_key= is the browser form (a URL
// typed into the address bar cannot carry a header).
func (g *GatewayContext) HandleChatPage(w http.ResponseWriter, r *http.Request) {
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
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; object-src 'none'; frame-ancestors 'none'")
	w.Write([]byte(chatHTML))
}

// HandleWebChatCompletions proxies a Chat Completions request to the
// remote endpoint named in the request body.
func (g *GatewayContext) HandleWebChatCompletions(w http.ResponseWriter, r *http.Request) {
	g.handleChatProxy(w, r, chatUpstreamCompletions, chatProtocolCompletions)
}

// HandleWebChatResponses proxies a Responses API request to the
// remote endpoint named in the request body.
func (g *GatewayContext) HandleWebChatResponses(w http.ResponseWriter, r *http.Request) {
	g.handleChatProxy(w, r, chatUpstreamResponses, chatProtocolResponses)
}

// HandleWebChatModels fetches the model roster of the remote
// endpoint named in the request body by proxying GET to
// <endpoint.url>/models. The UI uses it to populate its model
// dropdown from what the endpoint actually serves, so the roster
// is never configured by hand. The response is passed through
// verbatim: the OpenAI shape {"object":"list","data":[{"id":...}]}
// is the caller's concern, not the proxy's.
func (g *GatewayContext) HandleWebChatModels(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodPost {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, chatMaxRequestBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeAPIError(w, 413, "Request body too large", "invalid_request_error", "request_too_large")
		return
	}
	_, ep, _, err := chatSplitEndpoint(body)
	if err != nil {
		writeAPIError(w, 400, err.Error(), "invalid_request_error", "bad_json")
		return
	}
	if ep == nil || strings.TrimSpace(ep.URL) == "" {
		writeAPIError(w, 400, "Missing chat endpoint url", "invalid_request_error", "missing_endpoint")
		return
	}

	upstreamURL := strings.TrimSuffix(strings.TrimSpace(ep.URL), "/") + chatUpstreamModels
	upstream, err := http.NewRequestWithContext(r.Context(), http.MethodGet, upstreamURL, nil)
	if err != nil {
		writeAPIError(w, 400, "Invalid endpoint url: "+err.Error(), "invalid_request_error", "invalid_url")
		return
	}
	// The client names the upstream here, so the auth shape is inferred from
	// that URL: a Kilo gateway takes x-api-key and answers ANY
	// Authorization header with 401 invalid_token.
	ApplyAuthForURL(upstream, ep.URL, ep.APIKey)

	resp, err := chatHTTPClient.Do(upstream)
	if err != nil {
		writeAPIError(w, 502, "Upstream request failed: "+upstreamFailureMessage(err), "server_error", "upstream_error")
		return
	}
	defer resp.Body.Close()

	// Hop-by-hop headers belong to this connection, not the upstream's.
	for k, vs := range resp.Header {
		if isHopByHopHeader(k) {
			continue
		}
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	upstreamBody, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		writeAPIError(w, 502, "Failed reading upstream response", "server_error", "upstream_error")
		return
	}
	w.WriteHeader(chatProxyStatus(resp.StatusCode))
	w.Write(upstreamBody)
}

// ---- endpoint liveness checking ------------------------------------------

// chatCheckClient probes named endpoints for liveness. Like the
// discovery client it is deliberately separate from chatHTTPClient so
// probe traffic never inherits the floored proxy transport budgets; its
// per-endpoint timeout is the detector budget, and a slow or silent
// endpoint is reported inactive rather than ever surfacing as a client
// "context deadline exceeded".
const (
	chatCheckProbeTimeout = 4 * time.Second
	chatCheckConcurrency  = 16
	chatCheckMaxEndpoints = 256
)

// chatCheckRequest is the body of POST /chat/check: a batch of endpoints
// to probe. The object key mirrors the /chat/models payload so the UI
// sends one shape for both.
type chatCheckRequest struct {
	Endpoints []chatEndpointRef `json:"endpoints"`
}

// chatCheckResult is one probe outcome. Live means the endpoint answered
// its /models path with a 2xx; any other status, a transport error, or a
// timeout is inactive. The probe is a liveness check, not a model
// attempt: it sends no model and no prompt, so it neither burns quota
// nor needs a specific model to exist.
type chatCheckResult struct {
	URL    string `json:"url"`
	Live   bool   `json:"live"`
	Status int    `json:"status"`
}

type chatCheckResponse struct {
	Results []chatCheckResult `json:"results"`
}

// HandleWebChatCheck probes the named endpoints' /models path and
// reports which are reachable. The browser cannot read remote origins
// directly (CORS), so liveness has to be asked of this gateway, which
// already speaks to every endpoint with the endpoint's own key. Results
// come back in the same order as the request, so the UI can map each
// result back to its endpoint by index. A partial failure (one bad
// endpoint) still returns 200 with that endpoint flagged inactive —
// the request is about the batch, not a single upstream.
func (g *GatewayContext) HandleWebChatCheck(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodPost {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, chatMaxRequestBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeAPIError(w, 413, "Request body too large", "invalid_request_error", "request_too_large")
		return
	}
	var req chatCheckRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeAPIError(w, 400, err.Error(), "invalid_request_error", "bad_json")
		return
	}

	results := make([]chatCheckResult, len(req.Endpoints))
	sem := make(chan struct{}, chatCheckConcurrency)
	var wg sync.WaitGroup
	for i, ep := range req.Endpoints {
		results[i] = chatCheckResult{URL: ep.URL}
		if strings.TrimSpace(ep.URL) == "" {
			results[i].Status = 400
			continue
		}
		if i >= chatCheckMaxEndpoints {
			results[i].Status = 400
			continue
		}
		wg.Add(1)
		go func(i int, ep chatEndpointRef) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			results[i] = probeChatEndpoint(r.Context(), ep)
		}(i, ep)
	}
	wg.Wait()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(chatCheckResponse{Results: results})
}

// probeChatEndpoint asks <url>/models and classifies the outcome as
// live or inactive. Live means the endpoint answered its /models path
// with a 2xx. Any other status, a transport error, or a timeout is
// inactive: the probe is a liveness check, not a model attempt.
func probeChatEndpoint(ctx context.Context, ep chatEndpointRef) chatCheckResult {
	base := strings.TrimSuffix(strings.TrimSpace(ep.URL), "/")
	if base == "" {
		return chatCheckResult{URL: ep.URL, Status: 400}
	}
	probeCtx, cancel := context.WithTimeout(ctx, chatCheckProbeTimeout)
	defer cancel()
	upstream, err := http.NewRequestWithContext(probeCtx, http.MethodGet, base+chatUpstreamModels, nil)
	if err != nil {
		return chatCheckResult{URL: ep.URL, Status: 400}
	}
	// The client names the upstream here, so the auth shape is inferred
	// from that URL, exactly like the other chat proxies.
	ApplyAuthForURL(upstream, ep.URL, ep.APIKey)

	resp, err := chatDiscoverClient.Do(upstream)
	if err != nil {
		return chatCheckResult{URL: ep.URL, Status: 0}
	}
	defer resp.Body.Close()
	// Drain a bounded amount so the connection can be reused; the body is
	// irrelevant to liveness.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<20))
	return chatCheckResult{URL: ep.URL, Status: resp.StatusCode, Live: resp.StatusCode >= 200 && resp.StatusCode < 300}
}

// ---- local endpoint discovery -----------------------------------------

// Discovery is an on-demand liveness scan of this host's loopback
// listeners, not an upstream model attempt. Its per-probe and overall
// budgets are therefore detector timeouts in the same category as the
// stream idle watchdog: a slow or silent candidate is simply omitted,
// the deadline never reaches a chat client as "context deadline
// exceeded", and no healthy generation is killed. The real proxy path
// (chatHTTPClient and the 30s self-derived deadline floor) is untouched.
// The short budget also bounds the goroutines and sockets held against a
// blackhole listener, so a scan cannot park resources for minutes.
const (
	discoveryProbeTimeout = 3 * time.Second
	discoveryScanBudget   = 15 * time.Second
	discoveryConcurrency  = 64
)

// discoverProcFiles are the Linux listener tables. /proc/net/tcp[6] is
// network-namespace-wide and world-readable, so no root or per-process
// inode matching is needed to enumerate every listening socket.
var discoverProcFiles = []string{"/proc/net/tcp", "/proc/net/tcp6"}

// discoverFallbackPorts are probed only when procfs enumeration yields
// nothing (non-Linux or an unreadable /proc). On Linux the authoritative
// listener set already covers arbitrary ports, so closed fallback ports
// are not scanned.
var discoverFallbackPorts = []int{
	11434, // Ollama
	1234,  // LM Studio
	8080,  // llama.cpp / LocalAI / generic
	8000,  // vLLM / FastChat / generic
	8001,
	5000, // text-generation-webui API
	5001, // KoboldCpp / text-generation-webui
	7860, // text-generation-webui Gradio (usually not OpenAI; skipped if so)
	9997, // Xinference
	1337, // Jan
	4891, // GPT4All
	8081,
	8082,
	18080,
}

// chatDiscoverClient probes loopback candidates. It is separate from
// chatHTTPClient so discovery traffic never shares the floored proxy
// transport budgets; the per-request context bounds every probe.
var chatDiscoverClient = &http.Client{
	Transport: &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     30 * time.Second,
	},
}

type discoveredEndpoint struct {
	URL    string   `json:"url"`
	Name   string   `json:"name"`
	Models []string `json:"models"`
	Port   int      `json:"port"`
}

type discoverResponse struct {
	Discovered   []discoveredEndpoint `json:"discovered"`
	ScannedPorts int                  `json:"scanned_ports"`
	TookMS       int64                `json:"took_ms"`
}

// HandleWebChatDiscover scans this machine for local OpenAI-compatible
// servers so the chat UI can offer them without the user typing a port.
// It is authenticated like the other /chat surfaces and is read-only:
// it never mutates router/cooldown state and never forwards the gateway
// key to a probed host.
func (g *GatewayContext) HandleWebChatDiscover(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodPost {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	// The request carries no required body; cap and discard it so the
	// connection is handled consistently with the other chat proxies.
	r.Body = http.MaxBytesReader(w, r.Body, chatMaxRequestBytes)
	if _, err := io.ReadAll(r.Body); err != nil {
		writeAPIError(w, 413, "Request body too large", "invalid_request_error", "request_too_large")
		return
	}

	ports := []int{}
	if g.discoverPorts != nil {
		ports = g.discoverPorts()
	} else {
		ports = listeningLocalPorts()
	}
	selfPort := discoverSelfPort(r.Host)

	started := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), discoveryScanBudget)
	defer cancel()
	found := discoverLocalEndpoints(ctx, ports, selfPort)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(discoverResponse{
		Discovered:   found,
		ScannedPorts: len(ports),
		TookMS:       time.Since(started).Milliseconds(),
	})
}

// listeningLocalPorts returns the unique, sorted set of TCP ports this
// host is listening on, merged with the fallback list only when procfs
// enumeration produced nothing.
func listeningLocalPorts() []int {
	seen := make(map[int]struct{})
	ports := make([]int, 0)
	add := func(p int) {
		if p <= 0 || p > 65535 {
			return
		}
		if _, ok := seen[p]; ok {
			return
		}
		seen[p] = struct{}{}
		ports = append(ports, p)
	}

	for _, path := range discoverProcFiles {
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		for _, p := range parseProcListeningPorts(f) {
			add(p)
		}
		_ = f.Close()
	}

	if len(ports) == 0 {
		for _, p := range discoverFallbackPorts {
			add(p)
		}
	}

	sort.Ints(ports)
	return ports
}

// parseProcListeningPorts decodes LISTEN (state 0A) ports from one
// /proc/net/tcp[6] stream. The local address field is IPHEX:PORTHEX,
// with the port after the final colon; malformed lines are skipped.
func parseProcListeningPorts(r io.Reader) []int {
	ports := make([]int, 0)
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 4 || fields[3] != "0A" {
			continue
		}
		local := fields[1]
		idx := strings.LastIndex(local, ":")
		if idx < 0 || idx+1 >= len(local) {
			continue
		}
		port64, err := strconv.ParseUint(local[idx+1:], 16, 16)
		if err != nil || port64 == 0 {
			continue
		}
		ports = append(ports, int(port64))
	}
	return ports
}

// discoverSelfPort returns the loopback port the client used to reach
// this gateway, so a same-host scan does not probe the gateway itself.
// It returns 0 when the Host has no loopback port (remote access or a
// bare hostname); in that case the gateway's own auth 401 keeps it out of
// the keyless results.
func discoverSelfPort(host string) int {
	if host == "" {
		return 0
	}
	h, portStr, err := net.SplitHostPort(host)
	if err != nil {
		return 0
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return 0
	}
	if h == "" || strings.EqualFold(h, "localhost") {
		return port
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return port
	}
	return 0
}

// discoverLocalEndpoints probes the given ports concurrently, skipping
// excludePort (the gateway's own listener), and returns the discovered
// servers in candidate (ascending port) order.
func discoverLocalEndpoints(ctx context.Context, ports []int, excludePort int) []discoveredEndpoint {
	candidates := make([]int, 0, len(ports))
	seen := make(map[int]struct{}, len(ports))
	for _, p := range ports {
		if p <= 0 || p > 65535 || p == excludePort {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		candidates = append(candidates, p)
	}

	sem := make(chan struct{}, discoveryConcurrency)
	results := make([]*discoveredEndpoint, len(candidates))
	var wg sync.WaitGroup

	for i, port := range candidates {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return collectDiscovered(results)
		}
		wg.Add(1)
		go func(i, port int) {
			defer wg.Done()
			defer func() { <-sem }()
			results[i] = probeLocalEndpoint(ctx, "127.0.0.1", port)
		}(i, port)
	}
	wg.Wait()
	return collectDiscovered(results)
}

func collectDiscovered(results []*discoveredEndpoint) []discoveredEndpoint {
	found := make([]discoveredEndpoint, 0, len(results))
	for _, r := range results {
		if r != nil {
			found = append(found, *r)
		}
	}
	return found
}

// probeLocalEndpoint identifies one loopback port. It tries the standard
// OpenAI base (/v1/models) then a root-mounted /models, returning the
// working base URL and advertised model ids. A transport error or probe
// timeout ends probing for that port (the root path shares the host).
// Non-200 or non-list responses simply fall through; a 401/403 server is
// not auto-added because its key is unknown (the user adds it manually).
func probeLocalEndpoint(parent context.Context, host string, port int) *discoveredEndpoint {
	attempts := []struct {
		modelsURL string
		baseURL   string
	}{
		{fmt.Sprintf("http://%s:%d/v1/models", host, port), fmt.Sprintf("http://%s:%d/v1", host, port)},
		{fmt.Sprintf("http://%s:%d/models", host, port), fmt.Sprintf("http://%s:%d", host, port)},
	}

	for _, attempt := range attempts {
		ctx, cancel := context.WithTimeout(parent, discoveryProbeTimeout)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, attempt.modelsURL, nil)
		if err != nil {
			cancel()
			continue
		}
		req.Header.Set("Accept", "application/json")

		resp, err := chatDiscoverClient.Do(req)
		if err != nil {
			cancel()
			return nil
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		cancel()
		if readErr != nil {
			return nil
		}
		if resp.StatusCode != http.StatusOK {
			continue
		}
		models, ok := parseDiscoveredModels(body)
		if !ok {
			continue
		}
		return &discoveredEndpoint{
			URL:    attempt.baseURL,
			Name:   discoverEndpointName(port),
			Models: models,
			Port:   port,
		}
	}
	return nil
}

// parseDiscoveredModels leniently decodes an OpenAI model list:
// {"data":[{"id":...}]} or {"data":["..."]}, or a bare array of either.
// An empty data array is still a recognized (if unloaded) server. HTML or
// an unrelated JSON object reports false so SPAs and other services are
// not mistaken for model endpoints.
func parseDiscoveredModels(body []byte) ([]string, bool) {
	var object struct {
		Data []json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &object); err == nil && object.Data != nil {
		return discoveredModelIDs(object.Data), true
	}

	var array []json.RawMessage
	if err := json.Unmarshal(body, &array); err == nil && array != nil {
		return discoveredModelIDs(array), true
	}

	return nil, false
}

func discoveredModelIDs(items []json.RawMessage) []string {
	ids := make([]string, 0, len(items))
	for _, raw := range items {
		var s string
		if json.Unmarshal(raw, &s) == nil && s != "" {
			ids = append(ids, s)
			continue
		}
		var m struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &m) == nil && m.ID != "" {
			ids = append(ids, m.ID)
		}
	}
	return ids
}

func discoverEndpointName(port int) string {
	return "Local server (:" + strconv.Itoa(port) + ")"
}

// handleChatProxy is the shared proxy. It authenticates the caller,
// splits the endpoint reference out of the body, forwards the rest of
// the request verbatim, and measures the response.
func chatProxyStatus(status int) int {
	if status >= http.StatusInternalServerError && status <= 599 {
		return http.StatusBadGateway
	}
	return status
}

func (g *GatewayContext) handleChatProxy(w http.ResponseWriter, r *http.Request, upstreamPath, protocol string) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodPost {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, chatMaxRequestBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeAPIError(w, 413, "Request body too large", "invalid_request_error", "request_too_large")
		return
	}
	var headCap struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &headCap); err == nil {
		if len(body) > requestBytesForModel(headCap.Model) {
			writeAPIError(w, 413, "Request body too large", "invalid_request_error", "request_too_large")
			return
		}
	}
	fields, ep, stream, err := chatSplitEndpoint(body)
	if err != nil {
		writeAPIError(w, 400, err.Error(), "invalid_request_error", "bad_json")
		return
	}
	if ep == nil || strings.TrimSpace(ep.URL) == "" {
		writeAPIError(w, 400, "Missing chat endpoint url", "invalid_request_error", "missing_endpoint")
		return
	}

	// Ask the upstream to put token usage in the final stream chunk so
	// the UI can show real counts. Only when the caller streams and did
	// not set stream_options themselves.
	if protocol == chatProtocolCompletions && stream {
		if _, ok := fields["stream_options"]; !ok {
			fields["stream_options"] = json.RawMessage(`{"include_usage":true}`)
		}
	}

	forwarded, err := json.Marshal(fields)
	if err != nil {
		writeAPIError(w, 400, "Invalid JSON", "invalid_request_error", "bad_json")
		return
	}

	upstreamURL := strings.TrimSuffix(strings.TrimSpace(ep.URL), "/") + upstreamPath
	upstream, err := http.NewRequestWithContext(r.Context(), http.MethodPost, upstreamURL, bytes.NewReader(forwarded))
	if err != nil {
		writeAPIError(w, 400, "Invalid endpoint url: "+err.Error(), "invalid_request_error", "invalid_url")
		return
	}
	upstream.Header.Set("Content-Type", "application/json")
	// The client names the upstream here, so the auth shape is inferred from
	// that URL: a Kilo gateway takes x-api-key and answers ANY
	// Authorization header with 401 invalid_token.
	ApplyAuthForURL(upstream, ep.URL, ep.APIKey)

	// Timing starts before the request is sent, not when
	// its response headers arrive: an upstream that walks
	// a fallback chain (the gateway itself does, between
	// its providers) sends nothing — headers included —
	// until it has a first chunk, and the wait for that
	// first token is exactly what the stats (and the
	// benchmark) mean to measure.
	t0 := time.Now()
	resp, err := chatHTTPClient.Do(upstream)
	if err != nil {
		writeAPIError(w, 502, "Upstream request failed: "+upstreamFailureMessage(err), "server_error", "upstream_error")
		return
	}
	defer resp.Body.Close()

	// Hop-by-hop headers belong to this connection, not the upstream's.
	for k, vs := range resp.Header {
		if isHopByHopHeader(k) {
			continue
		}
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}

	// The Content-Type value is case-insensitive (RFC 9110);
	// a provider that spells it "Text/Event-Stream" must still
	// take the streaming path rather than be read as a whole
	// JSON body.
	isStream := stream && strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	// Stats describe a successful completion; an error response
	// (including an error event inside an SSE stream) carries none.
	okStatus := resp.StatusCode >= 200 && resp.StatusCode < 300

	if isStream {
		// Flusher is optional. Every net/http ResponseWriter implements
		// http.Flusher, but a wrapper that does not must still deliver the
		// stream (buffered, flushed when the handler returns) rather than a
		// 503 the client can do nothing about.
		flusher, _ := w.(http.Flusher)
		w.WriteHeader(chatProxyStatus(resp.StatusCode))
		contextEstimate := estimateChatTokens(forwarded)
		res := chatPumpStream(w, flusher, resp.Body, t0, contextEstimate, okStatus)
		if res.scanErr != nil && !isClientDisconnect(res.scanErr) {
			log.Printf("[debug] chat proxy stream scan error (%s %s): %v", protocol, upstreamURL, res.scanErr)
		}
		// Error streams and streams whose pump already emitted the
		// terminal stats event (the pump owns live + final emission) end
		// here. The pump wrote the final event so the UI never has to
		// infer completion from a missing sentinel.
		return
	}

	// Non-streaming: the whole upstream body is read before anything
	// is written, so the stats can travel as headers.
	upstreamBody, err := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBodyBytes+1))
	if err != nil {
		writeAPIError(w, 502, "Failed reading upstream response", "server_error", "upstream_error")
		return
	}
	if len(upstreamBody) > maxUpstreamBodyBytes {
		writeAPIError(w, 502, "Upstream response body too large", "server_error", "upstream_error")
		return
	}
	if !okStatus {
		w.WriteHeader(chatProxyStatus(resp.StatusCode))
		w.Write(upstreamBody)
		return
	}
	elapsed := time.Since(t0)
	usage := chatUsageFromBody(upstreamBody)
	contextTokens := usage.promptTokens()
	if contextTokens <= 0 {
		contextTokens = estimateChatTokens(forwarded)
	}
	stats := chatComputeStats(contextTokens, usage.completionTokens(), elapsed, elapsed)
	if stream {
		// The client asked for a stream but the named endpoint does not
		// speak SSE: synthesize one from the complete body so the client
		// receives a valid, terminated stream (content delta + terminal
		// event + airouter.stats) with HTTP 200, rather than a raw JSON body
		// its SSE reader cannot parse.
		chatWriteSynthesizedStream(w, protocol, upstreamBody, stats)
		return
	}
	w.Header().Set(chatHeaderContextTokens, strconv.Itoa(stats.ContextTokens))
	w.Header().Set(chatHeaderTTFTMs, strconv.FormatInt(stats.TTFTMs, 10))
	w.Header().Set(chatHeaderElapsedMs, strconv.FormatInt(stats.ElapsedMs, 10))
	if stats.PrefillTPS > 0 {
		w.Header().Set(chatHeaderPrefillTPS, strconv.FormatFloat(stats.PrefillTPS, 'f', 1, 64))
	}
	if stats.DecodeTPS > 0 {
		w.Header().Set(chatHeaderDecodeTPS, strconv.FormatFloat(stats.DecodeTPS, 'f', 1, 64))
	}
	w.WriteHeader(http.StatusOK)
	w.Write(upstreamBody)
}

// chatSplitEndpoint parses the request body, extracts and removes the
// "endpoint" object, and reports whether the request asks to stream.
func chatSplitEndpoint(body []byte) (map[string]json.RawMessage, *chatEndpointRef, bool, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, nil, false, fmt.Errorf("invalid JSON: %v", err)
	}
	var ep *chatEndpointRef
	if raw, ok := fields["endpoint"]; ok {
		ep = &chatEndpointRef{}
		if err := json.Unmarshal(raw, ep); err != nil {
			return nil, nil, false, fmt.Errorf("invalid endpoint object: %v", err)
		}
	}
	delete(fields, "endpoint")
	stream := false
	if raw, ok := fields["stream"]; ok {
		_ = json.Unmarshal(raw, &stream)
	}
	return fields, ep, stream, nil
}

// chatScanResult collects what the stream scan learned while the bytes
// were flowing past to the client.
type chatScanResult struct {
	firstContent time.Time
	usage        chatUsage
	scanErr      error
}

// chatLiveStatsInterval bounds how often the proxy writes a live
// airouter.stats event while a stream is flowing, so the UI shows a
// running decode speed. A chat has no reason to need a faster cadence
// than this (the tokens themselves reach the UI on every chunk); the
// value is a floor on write traffic, not on freshness of tokens.
const chatLiveStatsInterval = 250 * time.Millisecond

// chatStreamStats accumulates the numbers a live airouter.stats event
// reports, so the interval timer and the terminal event share one
// accounting pass and cannot disagree about the token count.
type chatStreamStats struct {
	firstContent time.Time
	usage        chatUsage
	usageSeen    bool
	// countedRunes is the total rune length of text/reasoning deltas seen.
	// countedOutput is derived from it (cumulative chars/4 heuristic) so
	// per-chunk rounding does not inflate live tok/s. The real
	// completion_tokens (when reported by upstream usage) replaces
	// countedOutput in the final event.
	countedRunes  int
	countedOutput int
	// firstTokenAt is the time of the first content-bearing chunk,
	// which opens the decode window. It is kept separate from
	// firstContent so a caller can pass a clock at render time.
	firstTokenAt time.Time
	// lastContentAt is the time of the last content-bearing chunk.
	// The final decode window ends here (not at stream teardown) so
	// trailing protocol silence after generation does not deflate the
	// reported tok/s.
	lastContentAt time.Time
	// lastEventAt gates the interval timer: it is the last time a stats
	// event was written, not the last token.
	lastEventAt time.Time
	// contextEstimate is the request size used when the upstream
	// reports no usage: a live prefill figure needs *some* context
	// count, and inventing zero would show a blank prefill.
	contextEstimate int
}

// newChatStreamStats starts the tally for one proxied stream. t0 is the
// time the upstream request was sent, so a TTFT that covers a fallback
// chain's silent retry is the one the stats mean.
func newChatStreamStats(t0 time.Time) chatStreamStats {
	return chatStreamStats{lastEventAt: t0}
}

// chatStreamStatsFor renders the current cumulative tally at now. Callers
// pass the wall clock so a test can pin the arithmetic without sleeping.
//
// Every event reports the same two windows: prefill = context tokens over
// the time to the first content token, decode = output tokens over the
// time since it. Both are cumulative, so a live event never shows a
// figure a later event retracts, and the final event is the last (and,
// with the real usage, the most exact) one.
func (st *chatStreamStats) chatStreamStatsFor(now time.Time, t0 time.Time) chatStats {
	return st.renderStats(now, t0, false)
}

// renderStats is the single arithmetic behind every airouter.stats event.
// Prefill is context tokens over the time to the first content token.
// Decode is output tokens over the generation window: cumulative for
// live events (now - first token) and, for the final event, bounded by
// the last content token so post-generation stream teardown / usage /
// [DONE] silence does not deflate tok/s. Both windows are monotonic in
// meaning: live never retracts upwardly, final reports the real rate.
func (st *chatStreamStats) renderStats(now time.Time, t0 time.Time, final bool) chatStats {
	contextTokens := st.usage.promptTokens()
	if contextTokens <= 0 {
		contextTokens = st.contextEstimate
	}
	out := st.countedOutput
	if st.usageSeen {
		if u := st.usage.completionTokens(); u > 0 {
			out = u
		}
	}
	stats := chatStats{
		ContextTokens: contextTokens,
		OutputTokens:  out,
		Final:         final,
		ElapsedMs:     now.Sub(t0).Milliseconds(),
	}
	if stats.ElapsedMs < 0 {
		stats.ElapsedMs = 0
	}
	if st.firstTokenAt.IsZero() {
		// No content yet: TTFT is the wait so far, no decode window.
		stats.TTFTMs = stats.ElapsedMs
		return stats
	}
	ttft := st.firstTokenAt.Sub(t0)
	if ttft < time.Millisecond {
		ttft = time.Millisecond
	}
	genEnd := now
	if final && !st.lastContentAt.IsZero() {
		genEnd = st.lastContentAt
	}
	gen := genEnd.Sub(st.firstTokenAt)
	if gen < 0 {
		gen = 0
	}
	stats.TTFTMs = ttft.Milliseconds()
	stats.GenerationMs = gen.Milliseconds()
	if contextTokens > 0 {
		stats.PrefillTPS = float64(contextTokens) / ttft.Seconds()
	}
	if out > 0 && gen > 0 {
		stats.DecodeTPS = float64(out) / gen.Seconds()
	}
	return stats
}

// chatTerminalStats renders the final event from the tally.
func (st *chatStreamStats) chatTerminalStats(now time.Time, t0 time.Time) chatStats {
	return st.renderStats(now, t0, true)
}

// chatPumpStream forwards an SSE stream line-by-line (so the UI renders
// tokens live), timing the first content-bearing chunk, counting the
// output tokens, capturing the final usage payload and appending live
// airouter.stats events while the stream flows.
//
// Every line is preserved, including blank event separators; [DONE]
// passes through like any other line. The stats events are appended after
// the stream's own events, never in front of them, so a client that
// concatenates sees the upstream stream exactly as before followed by the
// measurements.
func chatPumpStream(w http.ResponseWriter, flusher http.Flusher, body io.Reader, t0 time.Time, contextEstimate int, emitStats bool) chatScanResult {
	var res chatScanResult
	st := newChatStreamStats(t0)
	st.contextEstimate = contextEstimate
	scanner := bufio.NewScanner(body)
	// A single SSE line can be huge: the Responses
	// API's response.completed event carries the
	// whole output in one line, and providers
	// embed multi-MB base64 parts in a single
	// delta. The cap matches the non-streaming
	// read cap; a smaller one would truncate such
	// a stream mid-line.
	scanner.Buffer(make([]byte, 64*1024), 64<<20)
	// The stats write has to be flushed on its own: the writer is the
	// http.ResponseWriter, and the stream's chunks are flushed per line,
	// so a stats event is complete once its trailing newline is out.
	writeStats := func(final bool) {
		if !emitStats {
			return
		}
		now := time.Now()
		var stats chatStats
		if final {
			stats = st.chatTerminalStats(now, t0)
		} else {
			stats = st.chatStreamStatsFor(now, t0)
		}
		blob, _ := json.Marshal(stats)
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", chatStatsEvent, blob)
		if flusher != nil {
			flusher.Flush()
		}
		st.lastEventAt = now
	}
	// inEvent tracks whether the last forwarded upstream line was inside
	// an unterminated SSE event (non-blank since the last blank separator).
	// It lets us close a missing trailing blank before the terminal stats
	// event so the two are never merged.
	var inEvent bool
	for scanner.Scan() {
		line := scanner.Bytes()
		// A blank line is the SSE event boundary: it terminates the event
		// whose data/comment lines preceded it.
		isBoundary := len(bytes.TrimSpace(line)) == 0
		payload := sseDataPayload(line)
		if len(payload) > 0 && !bytes.Equal(payload, []byte("[DONE]")) {

			if u := chatEventUsage(payload); u != nil {
				res.usage = *u
				st.usage = *u
				st.usageSeen = true
			}
			// Count one output token per text/reasoning delta. A chunk
			// can carry several deltas' worth of text in a single string
			// (a synthesized non-stream answer is one chunk), which the
			// final event corrects with the real usage; live figures
			// stay a lower bound in that case.
			if text := chatEventText(payload); text != "" {
				now := time.Now()
				if st.firstTokenAt.IsZero() {
					st.firstTokenAt = now
					res.firstContent = now
				}
				// Approximate token count from cumulative text length. The real
				// completion_tokens (when the upstream reports usage) replaces
				// this in the final event; live events use this so a
				// reasoning/content delta stream shows decode speed before
				// usage arrives. Count from the cumulative total (not per
				// chunk) so many small deltas do not round up into an
				// inflated live tok/s that collapses when real usage arrives.
				n := len([]rune(text))
				if n > 0 {
					st.countedRunes += n
					st.lastContentAt = now
				}
				if st.firstTokenAt.IsZero() {
					st.firstTokenAt = now
					res.firstContent = now
				}
				tok := st.countedRunes / 4
				if tok < 1 && st.countedRunes > 0 {
					tok = 1
				}
				st.countedOutput = tok
			}
		}
		if _, err := w.Write(line); err != nil {
			res.scanErr = err
			return res
		}
		if _, err := w.Write([]byte("\n")); err != nil {
			res.scanErr = err
			return res
		}
		if flusher != nil {
			flusher.Flush()
		}
		if isBoundary {
			inEvent = false
			// Live stats are injected ONLY at an event boundary, after the
			// upstream event's terminating blank separator has been
			// forwarded. Injecting after a data line would merge the stats
			// event into the upstream event: the browser would see one
			// airouter.stats event whose data is two concatenated JSON
			// objects, fail to parse it, and drop both the stats and the
			// delta. The cadence timer still bounds write traffic.
			if flusher != nil && emitStats && time.Since(st.lastEventAt) >= chatLiveStatsInterval {
				writeStats(false)
			}
		} else {
			inEvent = true
		}
	}
	if err := scanner.Err(); err != nil {
		res.scanErr = err
	}
	// If the upstream ended without terminating its last event (no trailing
	// blank line), close it so the terminal stats event is framed as its
	// own SSE event rather than merged into the final upstream chunk.
	if emitStats && inEvent {
		if _, err := fmt.Fprint(w, "\n"); err != nil && res.scanErr == nil {
			res.scanErr = err
		}
		if flusher != nil {
			flusher.Flush()
		}
		inEvent = false
	}
	// Terminal event: the complete answer, and the one the UI relies on
	// when it has been showing live figures. It is written even if the
	// stream ended without any content.
	res.firstContent = st.firstTokenAt
	res.usage = st.usage
	writeStats(true)
	return res
}

// chatWriteSynthesizedStream turns a complete non-streaming upstream body
// into a single-chunk SSE stream for the requested protocol, then appends the
// airouter.stats event. It is used when the caller asked to stream but the
// named endpoint does not speak SSE: the client still gets a valid, terminated
// stream (content delta + terminal event) at HTTP 200 instead of a raw JSON
// body its SSE reader cannot parse.
func chatWriteSynthesizedStream(w http.ResponseWriter, protocol string, body []byte, stats chatStats) {
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)

	var ev chatStreamEvent
	_ = json.Unmarshal(body, &ev)

	if protocol == chatProtocolResponses {
		// A delta renders the text in the UI; the completed event carries
		// the full output (reasoning items included) for state that the next
		// turn sends back.
		if text := chatResponsesBodyText(body); text != "" {
			delta, _ := json.Marshal(map[string]any{"type": "response.output_text.delta", "delta": text})
			fmt.Fprintf(w, "data: %s\n\n", delta)
			if flusher != nil {
				flusher.Flush()
			}
		}
		completed, _ := json.Marshal(map[string]any{"type": "response.completed", "response": json.RawMessage(body)})
		fmt.Fprintf(w, "data: %s\n\n", completed)
		if flusher != nil {
			flusher.Flush()
		}
	} else {
		text := ""
		if len(ev.Choices) > 0 {
			text = ev.Choices[0].Message.Content
		}
		if text != "" {
			chunk, _ := json.Marshal(map[string]any{
				"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": text}}},
			})
			fmt.Fprintf(w, "data: %s\n\n", chunk)
			if flusher != nil {
				flusher.Flush()
			}
		}
		// Terminal chunk so the client can close out the message, then the
		// [DONE] sentinel the completions stream contract ends on.
		done, _ := json.Marshal(map[string]any{
			"choices": []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"}},
		})
		fmt.Fprintf(w, "data: %s\n\n", done)
		fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}

	stats.Final = true
	blob, _ := json.Marshal(stats)
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", chatStatsEvent, blob)
	if flusher != nil {
		flusher.Flush()
	}
}

// chatResponsesBodyText extracts the concatenated output_text from a complete
// Responses body (the {output:[{content:[{text:...}]}]} shape).
func chatResponsesBodyText(body []byte) string {
	var parsed struct {
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return ""
	}
	var b strings.Builder
	for _, item := range parsed.Output {
		if item.Type != "" && item.Type != "message" {
			continue
		}
		for _, part := range item.Content {
			if part.Type == "output_text" || part.Type == "text" {
				b.WriteString(part.Text)
			}
		}
	}
	return b.String()
}

// chatEventText returns the text carried by a stream event, or "" for
// events with no content (role-only deltas, usage-only chunks, errors).
// Reasoning deltas count as content: they are the first tokens a reasoning
// model emits, so they start the TTFT clock and keep the prefill figure
// honest (it measures the time up to the first output token, and reasoning
// IS output). .done events repeat the full summary text and are excluded
// by the .delta suffix, so reasoning is never counted twice.
func chatEventText(payload []byte) string {
	var ev chatStreamEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return ""
	}
	if strings.HasPrefix(ev.Type, "response.reasoning") && strings.HasSuffix(ev.Type, ".delta") {
		if ev.Delta != "" {
			return ev.Delta
		}
		if ev.Part != nil {
			return ev.Part.Delta
		}
		return ""
	}
	if ev.Type == "response.output_text.delta" {
		return ev.Delta
	}
	if len(ev.Choices) > 0 {
		d := ev.Choices[0].Delta
		if d.ReasoningContent != "" {
			return d.ReasoningContent
		}
		if d.Reasoning != "" {
			return d.Reasoning
		}
		if d.ReasoningText != "" {
			return d.ReasoningText
		}
		return d.Content
	}
	return ""
}

// chatEventUsage returns the usage payload of a stream event, from
// either grammar (top-level for Chat Completions, nested under
// "response" for the Responses API's response.completed event).
func chatEventUsage(payload []byte) *chatUsage {
	var ev chatStreamEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil
	}
	if ev.Usage != nil {
		return ev.Usage
	}
	if ev.Response != nil {
		return ev.Response.Usage
	}
	return nil
}

// chatUsageFromBody reads usage from a complete (non-streaming)
// response of either API shape.
func chatUsageFromBody(body []byte) *chatUsage {
	var ev chatStreamEvent
	if err := json.Unmarshal(body, &ev); err != nil {
		return nil
	}
	if ev.Usage != nil {
		return ev.Usage
	}
	if ev.Response != nil {
		return ev.Response.Usage
	}
	return nil
}

// chatComputeStats derives the displayed numbers. Prefill speed is the
// context tokens per second up to the first content token; decode
// speed is the completion tokens per second after it. Durations are
// floored at 1ms so a fast first token cannot produce a division by
// zero or a negative decode window.
func chatComputeStats(contextTokens, completionTokens int, ttft, elapsed time.Duration) chatStats {
	stats := chatStats{
		ContextTokens: contextTokens,
		TTFTMs:        ttft.Milliseconds(),
		ElapsedMs:     elapsed.Milliseconds(),
		Final:         true,
		OutputTokens:  completionTokens,
	}
	if contextTokens > 0 {
		d := ttft
		if d < time.Millisecond {
			d = time.Millisecond
		}
		stats.PrefillTPS = float64(contextTokens) / d.Seconds()
	}
	if completionTokens > 0 && elapsed > ttft {
		d := elapsed - ttft
		if d < time.Millisecond {
			d = time.Millisecond
		}
		stats.GenerationMs = d.Milliseconds()
		stats.DecodeTPS = float64(completionTokens) / d.Seconds()
	}
	return stats
}

// estimateChatTokens is the fallback context size used when the
// upstream reports no usage: roughly four characters per token over
// every string in the request (the injected stream_options is
// excluded so the proxy's own addition doesn't inflate the estimate).
func estimateChatTokens(body []byte) int {
	var v interface{}
	if err := json.Unmarshal(body, &v); err != nil {
		return len(body) / 4
	}
	chars := 0
	var walk func(x interface{})
	walk = func(x interface{}) {
		switch t := x.(type) {
		case string:
			chars += len(t)
		case map[string]interface{}:
			for k, val := range t {
				if k == "stream_options" {
					continue
				}
				walk(val)
			}
		case []interface{}:
			for _, val := range t {
				walk(val)
			}
		}
	}
	walk(v)
	return chars / 4
}

// chatHTML is the whole chat UI: one page, no build step, no
// external assets (the CSP allows only 'self' plus inline
// script/style). JavaScript uses string concatenation rather than
// template literals because this Go raw string literal is delimited
// by backticks.
const chatHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>airouter chat</title>
<style>
:root { color-scheme: dark; }
* { box-sizing: border-box; }
body { margin: 0; font: 14px/1.5 system-ui, -apple-system, sans-serif; background: #0f1115; color: #e6e6e6; }
#app { display: flex; height: 100vh; }
aside { width: 250px; min-width: 250px; background: #16181d; display: flex; flex-direction: column; border-right: 1px solid #262a32; }
.side-header { padding: 10px; display: flex; gap: 8px; }
.side-header button { flex: 1; }
.side-footer { padding: 10px; border-top: 1px solid #262a32; }
button { background: #23272f; color: #e6e6e6; border: 1px solid #333842; border-radius: 6px; padding: 6px 10px; cursor: pointer; font: inherit; }
button:hover { background: #2c313a; }
button.danger { border-color: #5a2b2b; }
button.danger:hover { background: #3a2222; }
#chat-list { flex: 1; overflow-y: auto; }
.chat-item { padding: 8px 10px; cursor: pointer; border-bottom: 1px solid #22252c; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.chat-item:hover { background: #1c1f26; }
.chat-item.active { background: #23272f; }
main { flex: 1; display: flex; flex-direction: column; min-width: 0; }
#topbar { display: flex; gap: 8px; padding: 10px; border-bottom: 1px solid #262a32; align-items: center; flex-wrap: wrap; }
select, input[type=text] { background: #1b1e24; color: #e6e6e6; border: 1px solid #333842; border-radius: 6px; padding: 6px; font: inherit; }
#model-select, #model-input { flex: 1; min-width: 120px; }
#endpoint-select { max-width: 220px; }
#messages { flex: 1; overflow-y: auto; padding: 16px; }
.msg { margin-bottom: 14px; display: flex; }
.msg.user { justify-content: flex-end; }
.msg.assistant { justify-content: flex-start; }
.bubble { padding: 8px 12px; border-radius: 10px; white-space: pre-wrap; word-wrap: break-word; overflow-wrap: anywhere; }
.msg.user .bubble { background: #2d5a8a; border-bottom-right-radius: 2px; }
.msg.assistant .bubble { background: #23272f; border-bottom-left-radius: 2px; }
.bubble code { background: #1a1d23; border-radius: 4px; padding: 1px 4px; font-family: ui-monospace, Menlo, Consolas, monospace; font-size: 0.9em; }
.code-block { background: #14171c; border: 1px solid #2a2e36; border-radius: 8px; padding: 8px 10px; margin: 6px 0; overflow-x: auto; }
.code-block code { display: block; background: none; padding: 0; color: #d6dbe4; white-space: pre; }
.math { font-family: Georgia, 'Times New Roman', serif; }
.math-inline { color: #cfe3ff; }
.math-display { display: block; background: #1a1d23; border-radius: 6px; padding: 6px 10px; margin: 6px 0; text-align: center; overflow-x: auto; }
.bubble h1, .bubble h2, .bubble h3, .bubble h4 { margin: 8px 0 4px; }
.bubble h1 { font-size: 1.25em; }
.bubble h2 { font-size: 1.15em; }
.bubble h3 { font-size: 1.05em; }
.bubble ul, .bubble ol { margin: 4px 0; padding-left: 20px; }
.bubble hr { border: none; border-top: 1px solid #2a2e36; margin: 8px 0; }
.bubble p { margin: 4px 0; }
.msg-col { max-width: 75%; display: flex; flex-direction: column; }
.msg.user .msg-col { align-items: flex-end; }
.stats { font-size: 11px; color: #8b93a1; margin-top: 4px; }
.stream-error { color: #e08080; margin-top: 4px; }
.thinking { margin: 0 0 6px; }
.thinking summary { cursor: pointer; font-size: 12px; color: #8b93a1; user-select: none; }
.thinking-body { margin-top: 4px; padding: 6px 8px; border-left: 2px solid #333842; color: #a8b2c0; font-size: 13px; }
#composer { display: flex; gap: 8px; padding: 10px; border-top: 1px solid #262a32; }
#prompt { flex: 1; resize: none; min-height: 42px; max-height: 160px; background: #1b1e24; color: #e6e6e6; border: 1px solid #333842; border-radius: 6px; padding: 8px; font: inherit; }
#modal-backdrop { position: fixed; inset: 0; background: rgba(0,0,0,.6); display: none; align-items: center; justify-content: center; z-index: 10; }
#modal { background: #16181d; border: 1px solid #333842; border-radius: 8px; padding: 16px; width: 540px; max-width: 92vw; max-height: 82vh; overflow-y: auto; }
#modal h2 { margin: 0 0 12px; font-size: 16px; }
.ep-row { border: 1px solid #2a2e36; border-radius: 6px; padding: 10px; margin-bottom: 10px; }
.ep-row label { display: block; font-size: 11px; color: #8b93a1; margin: 6px 0 2px; }
.ep-row input { width: 100%; background: #1b1e24; color: #e6e6e6; border: 1px solid #333842; border-radius: 6px; padding: 6px; font: inherit; }
.ep-actions { display: flex; gap: 8px; margin-top: 8px; }
.hint { font-size: 12px; color: #8b93a1; margin: 8px 0; }
.discover-bar { display: flex; gap: 8px; align-items: center; margin: 10px 0 6px; flex-wrap: wrap; }
.discover-bar .hint { margin: 0; flex: 1; min-width: 220px; }
.discover-models { font-size: 12px; color: #a8b2c0; margin: 2px 0; word-break: break-all; }
.bench-table { border-collapse: collapse; font-size: 12px; margin-top: 6px; }
.bench-table th, .bench-table td { border: 1px solid #2a2e36; padding: 3px 8px; text-align: right; white-space: nowrap; }
.bench-table th { color: #8b93a1; font-weight: normal; }
.bench-table th:first-child, .bench-table td:first-child { text-align: left; }
.bench-error { color: #e08080; }
.bench-bar { margin-top: 8px; display: flex; gap: 8px; align-items: center; font-size: 12px; color: #8b93a1; }
.bench-bar input[type=range] { width: 120px; }
.bench-bar label { min-width: 44px; text-align: right; }
.bench-bar select { background: #1b1e24; color: #e6e6e6; border: 1px solid #333842; border-radius: 4px; padding: 2px 6px; font-size: 12px; }
.bench-actions { margin-top: 6px; display: flex; gap: 8px; align-items: center; }
.bench-download { font-size: 12px; padding: 2px 8px; }
.live-dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: #4ade80; margin-right: 6px; vertical-align: middle; flex: none; }
.ep-inactive { color: #6b7280; }
.ep-row input.ep-inactive { color: #6b7280; }
.ep-unknown { color: #8b93a1; }
.ep-row .live-dot { margin-right: 8px; }
.ep-row .ep-name-val { color: #e6e6e6; }
.ep-status { font-size: 12px; color: #8b93a1; margin-top: 6px; }
.ep-name-row { display: flex; align-items: center; gap: 6px; }
.ep-name-row .ep-name { flex: 1; }
.ep-name-row .live-dot { margin-right: 0; }</style>
</head>
<body>
<div id="app">
  <aside>
    <div class="side-header">
      <button id="new-chat" title="Start a new chat">New chat</button>
      <button id="delete-all" class="danger" title="Delete every saved chat">Delete all</button>
    </div>
    <div id="chat-list"></div>
    <div class="side-footer">
      <button id="settings-btn" style="width:100%">API endpoints</button>
    </div>
  </aside>
  <main>
    <div id="topbar">
      <select id="endpoint-select" title="Remote API endpoint"></select>
      <select id="protocol-select" title="API shape">
        <option value="completions">Completions</option>
        <option value="responses">Responses</option>
      </select>
      <select id="model-select" title="Model"></select>
      <input type="text" id="model-input" placeholder="model name" spellcheck="false" style="display:none">
      <button id="benchmark" title="Measure prefill and decode speed at several context depths">Benchmark</button>
      <button id="bench-stop" class="danger" style="display:none" title="Stop the running benchmark">Stop benchmark</button>
      <div id="bench-concurrency" class="bench-bar">
        <label for="bench-concurrency-input">Concurrency</label>
        <input type="range" id="bench-concurrency-input" min="1" max="32" value="1">
        <span id="bench-concurrency-val">1</span>
      </div>
      <div id="bench-window" class="bench-bar">
        <label for="bench-window-input">Context window</label>
        <input type="range" id="bench-window-input" min="1" max="4" value="1">
        <span id="bench-window-val">1</span>
      </div>
      <div id="bench-domain" class="bench-bar">
        <label for="bench-domain-input">Domain</label>
        <select id="bench-domain-input" title="Prompt domain to benchmark with">
          <option value="mixed" selected>Mixed</option>
          <option value="code">Structured Code</option>
          <option value="prose">Creative Prose</option>
        </select>
      </div>
    </div>
    <div id="messages"></div>
    <div id="composer">
      <textarea id="prompt" placeholder="Message... (Enter to send, Shift+Enter for newline)"></textarea>
      <button id="send">Send</button>
      <button id="stop" class="danger" style="display:none" title="Stop the response">Stop</button>
    </div>
  </main>
</div>
<div id="modal-backdrop">
  <div id="modal">
    <h2>Remote API endpoints</h2>
    <div class="hint">Each endpoint is any OpenAI-compatible API (base URL including /v1). The default endpoint is this gateway, exposing the smart / work / fast / large models. Keys are stored in this browser only.</div>
    <div class="discover-bar">
      <button id="ep-discover" type="button">Discover local servers</button>
      <span id="discover-status" class="hint">Scans this machine for local OpenAI-compatible servers (Ollama, llama.cpp, vLLM, LM Studio, ...) and lists them here so you can add one without typing its port.</span>
    </div>
    <div id="discover-results"></div>
    <div id="endpoint-list"></div>
    <button id="ep-add">Add endpoint</button>
    <div style="margin-top:12px;text-align:right"><button id="modal-close">Close</button></div>
  </div>
</div>
<script>
'use strict';

var LS_ENDPOINTS = 'airouter.chat.endpoints';
var LS_CHATS = 'airouter.chat.chats';
var LS_UI = 'airouter.chat.ui';

var apiKey = '';
try { apiKey = new URLSearchParams(window.location.search).get('api_key') || ''; } catch (e) {}

var endpoints = [];
var chats = [];
var ui = {};
var currentChatId = null;
var generating = false;
var abortCtrl = null;
// liveMap caches liveness by normalized endpoint URL, so a re-render
// after a probe does not re-probe. A missing key means "not probed yet".
var liveMap = {};

function $(id) { return document.getElementById(id); }

function load(key, fallback) {
  try {
    var raw = localStorage.getItem(key);
    if (!raw) return fallback;
    return JSON.parse(raw);
  } catch (e) { return fallback; }
}

function save(key, val) {
  try { localStorage.setItem(key, JSON.stringify(val)); } catch (e) {}
}

function newId(prefix) {
  return prefix + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
}

function esc(s) {
  return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

// renderMarkdown renders a chat message as HTML. The text is
// HTML-escaped first, so the only tags that can appear in the
// output are the ones emitted below; message content can never
// inject markup. The page's CSP allows no external scripts, so
// instead of a markdown / LaTeX library the common subset is
// implemented here: fenced and inline code, headings, lists,
// emphasis, horizontal rules, and $ / $$ LaTeX delimiters
// (kept as styled source; no math font is shipped).
function renderMarkdown(src) {
  var s = String(src == null ? '' : src);
  var stash = [];
  function keep(html) {
    stash.push(html);
    return '\u0000' + (stash.length - 1) + '\u0000';
  }
  // Fenced code blocks are extracted before escaping so their
  // content stays verbatim (and is escaped on its own).
  // Backticks are spelled \x60 because the surrounding Go raw
  // string literal is delimited with real backticks.
  s = s.replace(/\x60{3}[ \t]*(\w*)[ \t]*\r?\n([\s\S]*?)\x60{3}/g, function (m, lang, code) {
    return keep('<pre class="code-block"><code>' + esc(code.replace(/^\r?\n/, '').replace(/\r?\n[ \t]*$/, '')) + '</code></pre>');
  });
  // Inline code spans are stashed like fenced blocks, before
  // escaping: their content must survive the markdown passes
  // below (a ** or $$ inside a code span is neither
  // emphasis nor math).
  s = s.replace(/\x60([^\x60\n]+)\x60/g, function (m, code) {
    return keep('<code>' + esc(code) + '</code>');
  });
  s = esc(s);
  // LaTeX: display math $$...$$ and inline $...$.
  // The text is escaped already at this point, so
  // it is inserted as-is: escaping it a second
  // time would render the entities literally.
  s = s.replace(/\$\$([\s\S]*?)\$\$/g, function (m, tex) {
    return keep('<span class="math math-display">' + tex.replace(/\s+/g, ' ').trim() + '</span>');
  });
  s = s.replace(/\$([^$\n]+)\$/g, '<span class="math math-inline">$1</span>');
  // Headings and rules
  s = s.replace(/^#### (.*)$/gm, '<h4>$1</h4>');
  s = s.replace(/^### (.*)$/gm, '<h3>$1</h3>');
  s = s.replace(/^## (.*)$/gm, '<h2>$1</h2>');
  s = s.replace(/^# (.*)$/gm, '<h1>$1</h1>');
  s = s.replace(/^(---|\*\*\*|___)[ \t]*$/gm, '<hr>');
  // Emphasis (** before *)
  s = s.replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
  s = s.replace(/(^|[^*\w])\*([^*\n]+)\*/g, '$1<em>$2</em>');
  // Paragraphs, lists and standalone blocks
  s = s.split(/\n{2,}/).map(function (p) {
    p = p.replace(/^[ \t]+/, '').replace(/[ \t]+$/, '');
    if (!p) return '';
    if (/^\u0000\d+\u0000$/.test(p)) return p;
    if (/^<(?:h[1-6]|ul|ol|pre|div|hr)\b/.test(p)) return p;
    var lines = p.split('\n');
    var items = lines.filter(function (l) { return /^[ \t]*(?:[-*+] |\d+\. )/.test(l); });
    if (items.length && items.length === lines.filter(function (l) { return l.trim(); }).length) {
      var ordered = /^\d+\./.test(items[0]);
      return (ordered ? '<ol>' : '<ul>') + items.map(function (l) {
        return '<li>' + l.replace(/^[ \t]*(?:[-*+] |\d+\. )/, '') + '</li>';
      }).join('') + (ordered ? '</ol>' : '</ul>');
    }
    return '<p>' + p.replace(/\n/g, '<br>') + '</p>';
  }).join('');
  // Restoring can expose markers nested inside a restored
  // block (math that contains a code span), so repeat until
  // no marker is left. A pass only resolves markers, it never
  // creates them, so this terminates. A marker with no
  // stashed block (message text that itself contains NUL
  // bytes) is left as-is, never replaced by "undefined".
  var prev;
  do {
  	prev = s;
  	s = s.replace(/\u0000(\d+)\u0000/g, function (m, i) {
  	  var v = stash[+i];
  	  return v === undefined ? m : v;
  	});
  } while (s !== prev);
  return s;
}

// renderThinking renders the model's reasoning as a collapsible
// block above the answer. The open argument says whether the
// block starts expanded: true only while the reasoning is
// still streaming. A complete or historical message is always
// collapsed, whatever else is happening on the page —
// switching chats mid-stream must not pop old thinking
// blocks open.
function renderThinking(text, open) {
  if (!text) return '';
  return '<details class="thinking"' + (open ? ' open' : '') + '><summary>Thinking…</summary><div class="thinking-body">' + renderMarkdown(text) + '</div></details>';
}

function defaultEndpoint() {
  return {
    id: 'self',
    name: 'airouter (this gateway)',
    url: window.location.origin + '/v1',
    api_key: apiKey,
    models: ['smart', 'work', 'fast', 'large']
  };
}

function apiUrl(path) {
  return path + (apiKey ? '?api_key=' + encodeURIComponent(apiKey) : '');
}

// ---------- endpoints ----------

function currentEndpoint() {
  var id = $('endpoint-select').value;
  for (var i = 0; i < endpoints.length; i++) {
    if (endpoints[i].id === id) return endpoints[i];
  }
  return endpoints[0] || null;
}

// endpointKey normalizes an endpoint URL so liveness can be cached per
// endpoint regardless of a trailing slash in the stored url.
function endpointKey(ep) {
  return String((ep && ep.url) || '').trim().replace(/\/+$/, '').toLowerCase();
}

// checkAllEndpoints probes every endpoint's /models path through the
// gateway (/chat/check) and caches the outcome in liveMap keyed by URL.
// It never throws: an unreachable gateway just leaves everything
// unknown, and the UI keeps the previous rendering. Results arrive as a
// batch so many endpoints cost one round trip.
function checkAllEndpoints(done) {
  if (!endpoints.length) { liveMap = {}; if (done) done(); return; }
  var list = endpoints.map(function (ep) { return { url: ep.url, api_key: ep.api_key }; });
  fetch(apiUrl('/chat/check'), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ endpoints: list })
  }).then(function (resp) {
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    return resp.json();
  }).then(function (obj) {
    var next = Object.assign({}, liveMap);
    var results = (obj && Array.isArray(obj.results)) ? obj.results : [];
    results.forEach(function (r, i) {
      var ep = list[i];
      if (!ep) return;
      if (r && r.url) next[endpointKey({ url: r.url })] = !!r.live;
      else next[endpointKey(ep)] = !!(r && r.live);
    });
    // Anything not answered (e.g. a truncated batch) keeps its old state;
    // anything with no entry at all is treated as not probed, not live.
    liveMap = next;
    if (done) done();
  }).catch(function (err) {
    if (done) done(err);
  });
}

// renderEndpoints() renders the endpoint dropdown. Live endpoints are
// pinned to the top (stable among themselves, configured order breaking
// ties) with a green dot; inactive ones stay in place, grayed, with no
// dot. A not-yet-probed endpoint is rendered neutrally so the list is
// never misleading before a probe finishes.
// Note: <option> cannot render innerHTML; we use a unicode dot and
// option color to signal state.
function renderEndpoints() {
  var sel = $('endpoint-select');
  sel.innerHTML = '';
  var order = endpoints.slice().sort(function (a, b) {
    var la = liveMap[endpointKey(a)];
    var lb = liveMap[endpointKey(b)];
    if (la === undefined && lb === undefined) return 0;
    if (la === undefined) return 1;
    if (lb === undefined) return -1;
    if (la === lb) return 0;
    return la ? -1 : 1;
  });
  order.forEach(function (ep) {
    var opt = document.createElement('option');
    opt.value = ep.id;
    var live = liveMap[endpointKey(ep)];
    var label = (ep.name || ep.url);
    if (live === true) {
      opt.textContent = '\u25CF ' + label;
      opt.style.color = '#4ade80';
      opt.dataset.live = 'true';
    } else if (live === false) {
      opt.textContent = label;
      opt.style.color = '#6b7280';
      opt.dataset.live = 'false';
    } else {
      opt.textContent = label;
      opt.dataset.live = 'unknown';
    }
    sel.appendChild(opt);
  });
  if (ui.endpointId) sel.value = ui.endpointId;
  if (!sel.value && endpoints.length) sel.value = endpoints[0].id;
  renderModels();
}

function renderModels() {
  var ep = currentEndpoint();
  var sel = $('model-select');
  sel.innerHTML = '';
  var models = (ep && ep.models) || [];
  models.forEach(function (m) {
    var opt = document.createElement('option');
    opt.value = m;
    opt.textContent = m;
    sel.appendChild(opt);
  });
  var custom = document.createElement('option');
  custom.value = '__custom__';
  custom.textContent = 'custom…';
  sel.appendChild(custom);
  var wanted = ui.model || models[0] || 'smart';
  if (models.indexOf(wanted) >= 0) {
    sel.value = wanted;
    $('model-input').style.display = 'none';
  } else {
    sel.value = '__custom__';
    $('model-input').style.display = '';
    $('model-input').value = wanted;
  }
}

// fetchModels asks the gateway to GET <endpoint.url>/models and
// returns the advertised model ids. OpenAI endpoints answer with
// {"object":"list","data":[{"id":...}]}; a bare array is also
// accepted.
function fetchModels(ep, done) {
  fetch(apiUrl('/chat/models'), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ endpoint: { url: ep.url, api_key: ep.api_key } })
  }).then(function (resp) {
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    return resp.json();
  }).then(function (obj) {
    var ids = [];
    if (obj && Array.isArray(obj.data)) {
      obj.data.forEach(function (m) {
        if (m && typeof m.id === 'string' && m.id) ids.push(m.id);
      });
    } else if (Array.isArray(obj)) {
      obj.forEach(function (m) {
        if (typeof m === 'string') ids.push(m);
        else if (m && typeof m.id === 'string' && m.id) ids.push(m.id);
      });
    }
    done(null, ids);
  }).catch(function (err) { done(err); });
}

// refreshModels silently refreshes the selected endpoint's
// roster from its /models path. A failure leaves whatever
// roster is stored, so the dropdown never ends up empty.
function refreshModels() {
  var ep = currentEndpoint();
  if (!ep || !ep.url) return;
  fetchModels(ep, function (err, ids) {
    if (err || !ids.length) return;
    ep.models = ids;
    save(LS_ENDPOINTS, endpoints);
    renderModels();
  });
}

function currentModel() {
  if ($('model-select').value === '__custom__') {
    return $('model-input').value.trim() || 'smart';
  }
  return $('model-select').value || 'smart';
}

function persistUI() {
  ui.endpointId = $('endpoint-select').value;
  ui.model = currentModel();
  ui.protocol = $('protocol-select').value;
  ui.benchConcurrency = benchConcurrency;
  ui.benchWindow = benchWindow;
  ui.benchDomain = benchDomain;
  save(LS_UI, ui);
}

function renderSettings() {
  var box = $('endpoint-list');
  box.innerHTML = '';
  var order = endpoints.slice().sort(function (a, b) {
    var la = liveMap[endpointKey(a)];
    var lb = liveMap[endpointKey(b)];
    if (la === undefined && lb === undefined) return 0;
    if (la === undefined) return 1;
    if (lb === undefined) return -1;
    if (la === lb) return 0;
    return la ? -1 : 1;
  });
  order.forEach(function (ep) {
    var row = document.createElement('div');
    row.className = 'ep-row';
    var live = liveMap[endpointKey(ep)];
    var status;
    if (live === true) status = '<span class="live-dot"></span><span class="ep-status-live">live</span>';
    else if (live === false) status = '<span class="ep-inactive">inactive</span>';
    else status = '<span class="ep-unknown">checking…</span>';
    var nameClass = live === false ? 'ep-name ep-inactive' : 'ep-name';
    var nameDot = live === true ? '<span class="live-dot" title="Live"></span>' : '';
    row.innerHTML =
      '<label>Name</label><div class="ep-name-row">' + nameDot + '<input type="text" class="' + nameClass + '" value="' + esc(ep.name) + '"></div>' +
      '<label>Base URL (OpenAI-compatible, incl. /v1)</label><input type="text" class="ep-url" value="' + esc(ep.url) + '">' +
      '<label>API key</label><input type="text" class="ep-key" value="' + esc(ep.api_key) + '">' +
      '<div class="ep-actions"><button class="ep-fetch">Fetch models</button><button class="ep-save">Save</button><button class="ep-del danger">Delete</button></div>' +
      '<div class="ep-status">' + status + '</div>';
    row.querySelector('.ep-save').onclick = function () {
      var name = row.querySelector('.ep-name').value.trim();
      var url = row.querySelector('.ep-url').value.trim();
      var key = row.querySelector('.ep-key').value;
      if (!url) { alert('Base URL is required.'); return; }
      ep.name = name || url;
      ep.url = url;
      ep.api_key = key;
      delete liveMap[endpointKey(ep)];
      save(LS_ENDPOINTS, endpoints);
      renderSettings();
      renderEndpoints();
      persistUI();
      checkAllEndpoints(function () { renderSettings(); renderEndpoints(); });
    };
    row.querySelector('.ep-fetch').onclick = function () {
      var url = row.querySelector('.ep-url').value.trim();
      var key = row.querySelector('.ep-key').value;
      if (!url) { alert('Base URL is required.'); return; }
      fetchModels({ url: url, api_key: key }, function (err, ids) {
        if (err) { alert('Fetching models failed: ' + err.message); return; }
        if (!ids.length) { alert('The endpoint returned no models.'); return; }
        ep.models = ids;
        ep.url = url;
        ep.api_key = key;
        save(LS_ENDPOINTS, endpoints);
        renderSettings();
        renderEndpoints();
        renderModels();
        persistUI();
      });
    };
    row.querySelector('.ep-del').onclick = function () {
      if (ep.id === 'self') {
        alert('The gateway endpoint cannot be deleted.');
        return;
      }
      if (!confirm('Delete endpoint ' + (ep.name || ep.url) + '?')) return;
      delete liveMap[endpointKey(ep)];
      endpoints = endpoints.filter(function (x) { return x.id !== ep.id; });
      save(LS_ENDPOINTS, endpoints);
      renderSettings();
      renderEndpoints();
      persistUI();
    };
    box.appendChild(row);
  });
}

// ---------- local endpoint discovery ----------

var discoverRan = false;
var lastDiscoverFound = [];

function normalizeEndpointURL(u) {
  return String(u == null ? '' : u).trim().replace(/\/+$/, '').toLowerCase();
}

function endpointURLExists(url) {
  var n = normalizeEndpointURL(url);
  if (!n) return false;
  for (var i = 0; i < endpoints.length; i++) {
    if (normalizeEndpointURL(endpoints[i].url) === n) return true;
  }
  return false;
}

function renderDiscoverResults(found) {
  var box = $('discover-results');
  if (!box) return;
  lastDiscoverFound = Array.isArray(found) ? found : [];
  box.innerHTML = '';
  if (!lastDiscoverFound.length) return;
  lastDiscoverFound.forEach(function (d) {
    var row = document.createElement('div');
    row.className = 'ep-row';
    var models = Array.isArray(d.models) ? d.models : [];
    var shown = models.slice(0, 10).map(function (m) { return esc(m); }).join(', ');
    if (models.length > 10) shown += ', ...';
    if (!models.length) shown = 'no models reported; you can still add it and refresh later';
    var title = d.name || d.url || 'Local server';
    row.innerHTML =
      '<div><strong>' + esc(title) + '</strong></div>' +
      '<div class="hint" style="margin:2px 0">' + esc(d.url || '') + '</div>' +
      '<div class="discover-models">Models: ' + shown + '</div>' +
      '<div class="ep-actions"><button type="button" class="discover-add">Add endpoint</button></div>';
    var addBtn = row.querySelector('.discover-add');
    function syncAdded() {
      if (endpointURLExists(d.url)) {
        addBtn.textContent = 'Added';
        addBtn.disabled = true;
      } else {
        addBtn.textContent = 'Add endpoint';
        addBtn.disabled = false;
      }
    }
    syncAdded();
    addBtn.onclick = function () {
      if (endpointURLExists(d.url)) return;
      var ep = {
        id: newId('ep'),
        name: d.name || d.url,
        url: d.url,
        api_key: '',
        models: models.slice()
      };
      endpoints.push(ep);
      save(LS_ENDPOINTS, endpoints);
      ui.endpointId = ep.id;
      renderSettings();
      renderEndpoints();
      refreshModels();
      persistUI();
      renderDiscoverResults(lastDiscoverFound);
    };
    box.appendChild(row);
  });
}

function discoverLocal() {
  var btn = $('ep-discover');
  var status = $('discover-status');
  var results = $('discover-results');
  if (!btn) return;
  var label = btn.textContent;
  btn.disabled = true;
  btn.textContent = 'Scanning...';
  if (status) { status.className = 'hint'; status.textContent = 'Scanning local ports for OpenAI-compatible servers...'; }
  if (results) results.innerHTML = '';
  fetch(apiUrl('/chat/discover'), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: '{}'
  }).then(function (resp) {
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    return resp.json();
  }).then(function (obj) {
    var found = (obj && Array.isArray(obj.discovered)) ? obj.discovered : [];
    renderDiscoverResults(found);
    if (status) {
      status.className = 'hint';
      if (found.length) {
        status.textContent = 'Found ' + found.length + ' local server' + (found.length === 1 ? '' : 's') + '.';
      } else {
        status.textContent = 'No local OpenAI-compatible servers found. Start Ollama, llama.cpp, vLLM or LM Studio, then Rescan.';
      }
    }
    btn.textContent = 'Rescan';
    btn.disabled = false;
    discoverRan = true;
  }).catch(function (err) {
    if (status) {
      status.className = 'bench-error';
      status.textContent = 'Discovery failed: ' + (err && err.message ? err.message : String(err));
    }
    btn.textContent = label;
    btn.disabled = false;
  });
}

// ---------- chats ----------

function chatsSorted() {
  return chats.slice().sort(function (a, b) { return (b.updated || 0) - (a.updated || 0); });
}

function renderChats() {
  var list = $('chat-list');
  list.innerHTML = '';
  chatsSorted().forEach(function (c) {
    var div = document.createElement('div');
    div.className = 'chat-item' + (c.id === currentChatId ? ' active' : '');
    div.textContent = c.title || 'New chat';
    div.title = c.title || '';
    div.onclick = function () {
      currentChatId = c.id;
      renderMessages();
      renderChats();
    };
    list.appendChild(div);
  });
}

function ensureChat() {
  if (currentChatId) {
    for (var i = 0; i < chats.length; i++) {
      if (chats[i].id === currentChatId) return chats[i];
    }
  }
  var chat = { id: newId('c'), title: '', messages: [], created: Date.now(), updated: Date.now() };
  chats.push(chat);
  currentChatId = chat.id;
  return chat;
}

function appendMessage(role, content, stats, thinking) {
  var box = $('messages');
  var wrap = document.createElement('div');
  wrap.className = 'msg ' + role;
  var col = document.createElement('div');
  col.className = 'msg-col';
  var bubble = document.createElement('div');
  bubble.className = 'bubble';
  bubble.innerHTML = renderThinking(thinking, false) + renderMarkdown(content);
  col.appendChild(bubble);
  if (stats) {
    var st = document.createElement('div');
    st.className = 'stats';
    st.textContent = statsText(stats);
    col.appendChild(st);
  }
  wrap.appendChild(col);
  box.appendChild(wrap);
  box.scrollTop = box.scrollHeight;
  return col;
}

function renderMessages() {
  var box = $('messages');
  box.innerHTML = '';
  var chat = null;
  for (var i = 0; i < chats.length; i++) {
    if (chats[i].id === currentChatId) { chat = chats[i]; break; }
  }
  if (!chat) return;
  chat.messages.forEach(function (m) {
    if (m.kind === 'benchmark') {
      appendBenchmarkMessage(m.benchmark);
    } else {
      appendMessage(m.role, m.content, m.stats, m.thinking);
    }
  });
  // A running benchmark's bubble is appended live (not stored in the
  // chat until it finishes), so a re-render (e.g. switching chats back)
  // would drop it. Re-attach the live benchmark row when viewing the
  // run's chat. benchWrap is the outer .msg.assistant element (the
  // direct child of #messages), not .msg-col: the bubble background and
  // layout rules (.msg.assistant .bubble, .msg-col) hang off that
  // ancestor, so re-appending .msg-col alone would show it unstyled.
  if (benchRunning && benchWrap && benchChat && currentChatId === benchChat.id) {
    box.appendChild(benchWrap);
  }
  box.scrollTop = box.scrollHeight;
}

// appendBenchmarkMessage renders a benchmark from the chat history.
// The stored record carries one row per depth in the order the depths
// were measured, so the reloaded table has the same shape as the one
// the run drew live. A benchmark entry is a transcript record, not
// model context: it stays visible but is filtered out of the next
// request payload.
function appendBenchmarkMessage(result) {
  if (!result) return null;
  var col = appendMessage('assistant', '', null, null);
  var bubble = col.querySelector('.bubble');
  var depths = result.depths || [];
  var rows = result.rows || [];
  var concurrency = Number(result.concurrency) || 1;
  var labels = depths.map(benchLabel);
  bubble.innerHTML = '<p>Benchmark <b>' + esc(result.model) + '</b> at ' + esc(labels.join(' / ')) + ' tokens' +
    (concurrency > 1 ? ', ' + concurrency + ' concurrent requests per depth' : '') + '</p>';
  var table = document.createElement('table');
  table.className = 'bench-table';
  var head = table.insertRow(-1);
  var names = ['depth', 'context', 'ttft', 'prefill', 'decode'];
  for (var i = 0; i < names.length; i++) {
    var th = document.createElement('th');
    th.textContent = names[i];
    head.appendChild(th);
  }
  for (var d = 0; d < depths.length; d++) {
    var entry = rows[d] || null;
    var row = table.insertRow(-1);
    var depth = row.insertCell(-1);
    depth.textContent = benchLabel(depths[d]);
    if (!entry || entry.state === 'pending') {
      // A depth the run never finished: the run was stopped while it
      // was in flight, or it was never reached.
      var skipped = row.insertCell(-1);
      skipped.className = 'bench-error';
      skipped.colSpan = 4;
      skipped.textContent = result.stopped ? 'stopped' : 'not run';
      continue;
    }
    if (entry.state === 'error') {
      var bad = row.insertCell(-1);
      bad.className = 'bench-error';
      bad.colSpan = 4;
      bad.textContent = 'Error: ' + entry.error;
      continue;
    }
    var context = row.insertCell(-1);
    context.textContent = fmtInt(entry.context_tokens);
    var ttft = row.insertCell(-1);
    ttft.textContent = entry.ttft_ms ? fmtInt(entry.ttft_ms) + ' ms' : '—';
    var prefill = row.insertCell(-1);
    prefill.textContent = entry.prefill_tokens_per_sec ? Math.round(entry.prefill_tokens_per_sec) + ' t/s' : '—';
    var decode = row.insertCell(-1);
    decode.textContent = entry.decode_tokens_per_sec ? Math.round(entry.decode_tokens_per_sec) + ' t/s' : '—';
  }
  bubble.appendChild(table);
  var note = document.createElement('p');
  note.className = 'stats';
  note.textContent = result.stopped ? 'benchmark stopped' : 'benchmark complete';
  bubble.appendChild(note);
  benchAddDownload(bubble, result);
  return col;
}

function statsText(s) {
  if (!s) return '';
  var parts = ['ctx ' + fmtInt(s.context_tokens) + ' tok'];
  if (s.ttft_ms) parts.push('ttft ' + s.ttft_ms + ' ms');
  if (s.prefill_tokens_per_sec) parts.push('prefill ' + Math.round(s.prefill_tokens_per_sec) + ' t/s');
  if (s.output_tokens) parts.push('out ' + fmtInt(s.output_tokens) + ' tok');
  if (s.decode_tokens_per_sec) {
    var label = s.final === false ? 'decode (live)' : 'decode';
    parts.push(label + ' ' + Math.round(s.decode_tokens_per_sec) + ' t/s');
  } else if (s.final === false && s.output_tokens) {
    parts.push('decode ...');
  }
  if (s.final === false && !s.decode_tokens_per_sec && !s.output_tokens && s.context_tokens) {
    parts.push('waiting for first token...');
  }
  return parts.join(' · ');
}

function fmtInt(n) {
  return (n || 0).toLocaleString();
}

// ---------- sending ----------

// toResponsesItems builds the Responses API "input" from the
// stored history. A reasoning model's reasoning items are passed
// back ahead of the answer they produced: the API expects them
// there (the model keeps its reasoning chain), and sending the
// same items every turn keeps the request prefix identical to
// the one the provider cached server-side — dropping them would
// silently turn every later turn's cache into a miss.
function toResponsesItems(messages) {
  var items = [];
  messages.forEach(function (m) {
    if (m.kind === 'benchmark') return;
    if (m.role === 'assistant') {
      var reasoning = m.reasoning || [];
      for (var i = 0; i < reasoning.length; i++) {
        items.push(reasoning[i]);
      }
      if (!reasoning.length && m.thinking) {
        items.push({ type: 'reasoning', summary: [{ type: 'summary_text', text: m.thinking }] });
      }
    }
    items.push({
      type: 'message',
      role: m.role,
      content: [{ type: m.role === 'user' ? 'input_text' : 'output_text', text: m.content }]
    });
  });
  return items;
}

// updateComposer toggles the Send and Stop buttons so an
// in-flight stream can always be cancelled.
function updateComposer() {
  $('send').style.display = generating ? 'none' : '';
  $('stop').style.display = generating ? '' : 'none';
}

function send() {
  if (generating || benchRunning) return;
  var text = $('prompt').value.trim();
  if (!text) return;
  var ep = currentEndpoint();
  if (!ep || !ep.url) { alert('Add an API endpoint first (button at the bottom left).'); return; }
  var model = currentModel();
  var protocol = $('protocol-select').value;

  var chat = ensureChat();
  chat.messages.push({ role: 'user', content: text });
  if (!chat.title) chat.title = text.length > 40 ? text.slice(0, 40) + '…' : text;
  chat.updated = Date.now();
  save(LS_CHATS, chats);
  renderMessages();
  renderChats();
  $('prompt').value = '';
  $('prompt').focus();

  var col = appendMessage('assistant', '', null, null);
  var bubble = col.querySelector('.bubble');
  var statsEl = document.createElement('div');
  statsEl.className = 'stats';
  col.appendChild(statsEl);

  var payload = {
    endpoint: { url: ep.url, api_key: ep.api_key },
    model: model,
    stream: true
  };
  if (protocol === 'responses') {
    payload.input = toResponsesItems(chat.messages);
  } else {
    payload.messages = chat.messages.filter(function (m) { return m.kind !== 'benchmark'; }).map(function (m) { return { role: m.role, content: m.content }; });
  }

  generating = true;
  abortCtrl = new AbortController();
  updateComposer();
  var full = '';
  var thinking = '';
  var reasoningItems = null;
  var stats = null;

  doSend(payload, protocol,
    function (chunk, isThinking) {
      if (isThinking) thinking += chunk; else full += chunk;
      bubble.innerHTML = renderThinking(thinking, true) + renderMarkdown(full);
      $('messages').scrollTop = $('messages').scrollHeight;
    },
    function (s) { stats = s; statsEl.textContent = statsText(s); },
    function (items) { reasoningItems = items; }
  ).then(function () {
    generating = false;
    abortCtrl = null;
    updateComposer();
    if (full || thinking) {
      chat.messages.push({ role: 'assistant', content: full, thinking: thinking, reasoning: reasoningItems, stats: stats });
      chat.updated = Date.now();
      save(LS_CHATS, chats);
      renderChats();
      // Re-render now that the stream is over so the
      // thinking block collapses.
      bubble.innerHTML = renderThinking(thinking, false) + renderMarkdown(full);
    } else {
      bubble.textContent = '(empty response)';
    }
  }).catch(function (err) {
    var aborted = err && err.name === 'AbortError';
    generating = false;
    abortCtrl = null;
    updateComposer();
    if (aborted) {
      // Stopped mid-stream: keep the partial reasoning and
      // answer exactly as the model produced them so far.
      if (full || thinking) {
        bubble.innerHTML = renderThinking(thinking, false) + renderMarkdown(full);
        chat.messages.push({ role: 'assistant', content: full, thinking: thinking, reasoning: reasoningItems, stats: stats });
        chat.updated = Date.now();
        save(LS_CHATS, chats);
        renderChats();
      } else {
        bubble.textContent = '(stopped)';
      }
      return;
    }
    // The stream failed (an error event mid-stream, a
    // network error, ...). Whatever the model produced
    // before the failure is kept and saved, with the
    // error appended — its work so far is not thrown away.
    if (full || thinking) {
      bubble.innerHTML = renderThinking(thinking, false) + renderMarkdown(full) + '<p class="stream-error">Error: ' + esc(err) + '</p>';
      chat.messages.push({ role: 'assistant', content: full, thinking: thinking, reasoning: reasoningItems, stats: stats });
      chat.updated = Date.now();
      save(LS_CHATS, chats);
      renderChats();
    } else {
      bubble.textContent = 'Error: ' + err;
    }
  });
}

function doSend(payload, protocol, onText, onStats, onItems, signal) {
  return fetch(apiUrl('/chat/' + protocol), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
    signal: signal || (abortCtrl ? abortCtrl.signal : null)
  }).then(function (resp) {
    if (!resp.ok) {
      return resp.text().then(function (t) {
        // An error status can carry an SSE stream whose
        // data lines hold the real error JSON; show that
        // instead of the raw stream text.
        var msg = t || '';
        var m = msg.match(/data:[ \t]*(\{[\s\S]*\})/);
        if (m) {
          try {
            var obj = JSON.parse(m[1]);
            if (obj && obj.error) {
              msg = obj.error.message || JSON.stringify(obj.error);
            }
          } catch (e) {}
        }
        throw new Error('HTTP ' + resp.status + ' ' + String(msg).slice(0, 300));
      });
    }
    var ct = resp.headers.get('content-type') || '';
    if (ct.indexOf('text/event-stream') >= 0) {
      return readStream(resp, onText, onStats, onItems);
    }
    return resp.json().then(function (obj) {
      var parts = extractParts(obj, protocol);
      if (parts.thinking) onText(parts.thinking, true);
      if (parts.text) onText(parts.text, false);
      if (parts.reasoning && parts.reasoning.length) onItems(parts.reasoning);
      onStats(statsFromHeaders(resp));
    });
  });
}

function readStream(resp, onText, onStats, onItems) {
  var reader = resp.body.getReader();
  var decoder = new TextDecoder();
  var buf = '';
  function pump() {
    return reader.read().then(function (result) {
      if (result.done) {
        // Flush the decoder so a multi-byte character split
        // across the final chunks is not dropped.
        buf += decoder.decode();
        if (buf.trim()) handleSSE(buf, onText, onStats, onItems);
        return;
      }
      buf += decoder.decode(result.value, { stream: true });
      var idx;
      while ((idx = buf.indexOf('\n\n')) >= 0) {
        var ev = buf.slice(0, idx);
        buf = buf.slice(idx + 2);
        handleSSE(ev, onText, onStats, onItems);
      }
      return pump();
    });
  }
  // A failed stream (an error event throws out of
  // handleSSE, the request was aborted) releases
  // the response body instead of leaving it open
  // until GC.
  return pump().catch(function (err) {
    reader.cancel();
    throw err;
  });
}

function handleSSE(rawEvent, onText, onStats, onItems) {
  var lines = rawEvent.split('\n');
  var eventName = '';
  var dataLines = [];
  for (var i = 0; i < lines.length; i++) {
    var line = lines[i];
    // A field name is followed by an optional single space
    // (SSE spec), and an event may carry several data: lines,
    // which the spec joins with newlines.
    if (line.indexOf('event:') === 0) {
      eventName = line.slice(6).replace(/^ /, '');
    } else if (line.indexOf('data:') === 0) {
      dataLines.push(line.slice(5).replace(/^ /, ''));
    }
  }
  var data = dataLines.join('\n');
  if (!data) return;
  if (eventName === 'airouter.stats') {
    try { onStats(JSON.parse(data)); } catch (e) {}
    return;
  }
  if (data === '[DONE]') return;
  var obj;
  try { obj = JSON.parse(data); } catch (e) { return; }
  if (obj.error) {
    throw new Error((obj.error && obj.error.message) || JSON.stringify(obj.error));
  }
  // response.completed carries the whole output, reasoning
  // items included (with the ids the provider gave them).
  // Keeping them lets the next turn send them back, which is
  // what the Responses API expects of a reasoning model and
  // what keeps the provider's server-side prefix cache hit.
  if (obj.type === 'response.completed' && obj.response && obj.response.output && onItems) {
    var reasoning = [];
    for (var i = 0; i < obj.response.output.length; i++) {
      if (obj.response.output[i] && obj.response.output[i].type === 'reasoning') {
        reasoning.push(obj.response.output[i]);
      }
    }
    if (reasoning.length) onItems(reasoning);
  }
  var text = '';
  var isThinking = false;
  if (obj.type === 'response.output_text.delta') {
    text = obj.delta || '';
  } else if (obj.type && obj.type.indexOf('response.reasoning') === 0 && obj.type.slice(-6) === '.delta') {
    // The Responses API streams reasoning summaries either as a
    // top-level delta or inside the event's part object.
    text = obj.delta || (obj.part && obj.part.delta) || '';
    isThinking = true;
  } else if (obj.choices && obj.choices[0] && obj.choices[0].delta) {
    var delta = obj.choices[0].delta;
    if (delta.reasoning_content || delta.reasoning || delta.reasoning_text) {
      text = delta.reasoning_content || delta.reasoning || delta.reasoning_text || '';
      isThinking = true;
    } else {
      text = delta.content || '';
    }
  }
  if (text) onText(text, isThinking);
}

// extractParts pulls the answer text, the reasoning text
// and the raw reasoning items out of a complete
// (non-streaming) response of either API shape.
function extractParts(obj, protocol) {
  var parts = { text: '', thinking: '', reasoning: [] };
  if (!obj) return parts;
  if (protocol === 'responses') {
    if (obj.output) {
      for (var i = 0; i < obj.output.length; i++) {
        var item = obj.output[i];
        if (item.type === 'message' && item.content) {
          for (var j = 0; j < item.content.length; j++) {
            if (item.content[j].type === 'output_text' || item.content[j].type === 'text') {
              parts.text += item.content[j].text || '';
            }
          }
        } else if (item.type === 'reasoning') {
          parts.reasoning.push(item);
          var added = false;
          var summary = item.summary || [];
          for (var k = 0; k < summary.length; k++) {
            if (summary[k] && summary[k].text) {
              parts.thinking += summary[k].text;
              added = true;
            }
          }
          if (!added && item.text) parts.thinking += item.text;
        }
      }
    }
    return parts;
  }
  if (obj.choices && obj.choices[0] && obj.choices[0].message) {
    var msg = obj.choices[0].message;
    parts.text = msg.content || '';
    parts.thinking = msg.reasoning_content || msg.reasoning || msg.reasoning_text || '';
  }
  return parts;
}

function statsFromHeaders(resp) {
  var ct = resp.headers.get('X-Chat-Context-Tokens');
  if (!ct) return null;
  return {
    context_tokens: parseInt(ct, 10) || 0,
    ttft_ms: parseInt(resp.headers.get('X-Chat-TTFT-Ms'), 10) || 0,
    elapsed_ms: parseInt(resp.headers.get('X-Chat-Elapsed-Ms'), 10) || 0,
    prefill_tokens_per_sec: parseFloat(resp.headers.get('X-Chat-Prefill-Tokens-Per-Sec')) || 0,
    decode_tokens_per_sec: parseFloat(resp.headers.get('X-Chat-Decode-Tokens-Per-Sec')) || 0
  };
}

// ---------- benchmark ----------

// BENCH_DEPTHS are the context sizes, in tokens, the
// benchmark measures: 512 for the small-prompt floor,
// then the depths where prefill starts to dominate the
// first-token latency.
var BENCH_DEPTHS = [512, 4096, 16384, 65536];

// BENCH_WINDOWS are the context windows the benchmark
// can sweep. Slider position 1 is the default window
// (512 / 4k / 16k / 64k); each later position shifts
// the whole sequence up, topping out at 512k.
var BENCH_WINDOWS = [
  [512, 4096, 16384, 65536],
  [4096, 16384, 65536, 131072],
  [16384, 65536, 131072, 262144],
  [65536, 131072, 262144, 524288]
];
var benchWindow = 0;
// BENCH_DOMAINS is the text domain the benchmark's
// filler prompt is generated from: structured code for
// formal/programming-style content, or creative prose
// for unstructured natural language. The depth, not the
// content, is what the benchmark measures; the domain
// just keeps the prompt realistic for each regime.
var BENCH_DOMAINS = [
  { value: 'mixed', label: 'Mixed' },
  { value: 'code', label: 'Structured Code' },
  { value: 'prose', label: 'Creative Prose' }
];
var benchDomain = 'mixed';
var BENCH_DOMAIN_LABELS = { mixed: 'Mixed', code: 'Structured Code', prose: 'Creative Prose' };

// benchWindowLabel describes the current context window as
// "min .. max" (e.g. "512 .. 64k") so the slider shows real
// depth bounds instead of a meaningless index.
function benchWindowLabel() {
  var w = BENCH_WINDOWS[benchWindow];
  return benchLabel(w[0]) + ' .. ' + benchLabel(w[w.length - 1]);
}

// BENCH_MAX_TOKENS caps the completion so decode speed
// is comparable across depths: every depth produces
// (up to) the same number of output tokens, timed
// from the first one.
var BENCH_MAX_TOKENS = 256;

var benchRunning = false;
var benchStopping = false;
var benchFinished = false;
var benchBubble = null;
var benchWrap = null;
var benchResult = null;
var benchChat = null;
var benchAbortCtrl = null;
var benchAbortCtrls = [];
var benchConcurrency = 1;

function benchLabel(depth) {
  return depth >= 1024 ? (depth / 1024) + 'k' : String(depth);
}

// benchPrompt builds a prompt of roughly "tokens"
// tokens: the gateway's own fallback estimate for
// plain prose is about 4 characters per token, so
// the target length is 4x the depth. The table
// shows the real context size the upstream reports,
// not this estimate. "nonce" varies the prompt per
// concurrent request: identical prompts would share
// one content-derived session and could be served
// from an upstream prompt/cache artifact, so the
// measured TTFT would describe the cache instead of
// the model. The nonce grows the prompt by a few
// characters only, keeping every request in the
// batch at the same depth. A repeat run also gets a
// fresh nonce, so no two runs share a prompt.
// BENCH_CODE_PARAGRAPHS / BENCH_PROSE_PARAGRAPHS: one paragraph
// each of structured code and creative prose. benchPrompt repeats
// them to fill the requested depth; the nonce varies the composition
// per request so no two runs share a prompt.
var BENCH_CODE_PARAGRAPHS = [
  'Consider a Python function fizzbuzz(n) that returns a list of strings for the integers one through n inclusive, where multiples of three map to the string Fizz, multiples of five map to the string Buzz, and multiples of both map to FizzBuzz, and otherwise the decimal representation of the number itself. A correct implementation iterates once, tests divisibility by fifteen first, and appends exactly n elements; complexity is linear time and linear space in n.',
  'A binary search over a sorted array halves the candidate window each iteration and terminates when the target is located or the window is empty; it requires logarithmic time and constant space, and correctness rests on the invariant that the target, if present, always lies within the current bounds. Off-by-one boundaries are the standard failure mode: the loop condition, the midpoint computation, and the inclusive-or-exclusive contract must all agree.',
  'A hash-map word counter reads each token exactly once and updates a count table; expected constant time per insertion makes the whole pass linear in the input length, and the table is the dominant memory cost. When counts must be ranked, a binary heap yields the top-k in linear time overall, while a full sort of all distinct tokens costs log-linear time and is usually unnecessary.'
];

var BENCH_PROSE_PARAGRAPHS = [
  'The lighthouse keeper found a bottle wedged against the copper rail at dawn. Inside, a salt-stained note asked for forgiveness across the tide, its ink blurred by years of water. He read it twice, held it close, and smiled in the quiet room. The whisper of waves carried the sender’s name back to him through the dark, and he felt hope rise like new light over the water, certain that tomorrow would bring a gentle beginning again for both of them.',
  'Rain draped the night market like a dark curtain, and neon lanterns cast a shimmer across slick pavement. Vendors shouted over the clatter of woks while oil began to sizzle and steam rose in fragrant clouds. The aroma of spice and smoky skewers mixed with sweet fruit, and warm buns tasted savory in the damp air. He brushed a wet rail, felt its cold bite, and listened as patter and chatter wove a humming song through the glowing stalls.',
  'Public libraries should stay open late because they give people a safe, quiet place to learn after work or school. Students who share crowded homes can study there, and adults can use computers to apply for jobs or complete important forms. Late hours support shift workers whose schedules do not match daytime services, giving them equal access to books and tools. Keeping the doors open longer shows that a city values knowledge, opportunity, and community for everyone.'
];

function benchPrompt(tokens, nonce) {
  var target = Math.max(16, Math.round(tokens * 4));
  var s = 'bench-' + (nonce || '');
  var n = 0;
  if (benchDomain === 'code' || benchDomain === 'prose') {
    var paras = benchDomain === 'code' ? BENCH_CODE_PARAGRAPHS : BENCH_PROSE_PARAGRAPHS;
    var sep = benchDomain === 'code' ? '\n' : ' ';
    s += sep;
    while (s.length < target) {
      s += paras[n % paras.length] + sep;
      n++;
    }
    return s;
  }
  var sentence = 'The quick brown fox jumps over the lazy dog. ';
  s += ' ';
  while (s.length < target) {
    s += n + ' ' + sentence;
    n++;
  }
  return s;
}

// stopBenchmark aborts every depth request still in
// flight and ends the run. Called by the Benchmark
// button (which becomes Stop) and by the dedicated
// "Stop benchmark" button, so a run can be stopped at
// any time without reloading the page.
function stopBenchmark() {
  if (!benchRunning) return;
  benchStopping = true;
  benchAbortCtrls.forEach(function (c) { c.abort(); });
  benchFinishNote(true);
}

// benchFinishNote ends a benchmark run: it resets the shared
// benchmark state, restores the buttons, appends the stopped/complete
// note to the current benchmark bubble, and saves the measured run in
// the chat that started it. It runs exactly once per run — a finished
// flag guards against the note being appended twice if aborts and
// completions settle together.
function benchFinishNote(stopped) {
  if (benchFinished) return;
  benchFinished = true;
  benchRunning = false;
  benchStopping = false;
  benchAbortCtrls = [];
  if ($('benchmark')) $('benchmark').textContent = 'Benchmark';
  if ($('bench-stop')) $('bench-stop').style.display = 'none';
  if (benchBubble) {
    var note = document.createElement('p');
    note.className = 'stats';
    note.textContent = stopped ? 'benchmark stopped' : 'benchmark complete';
    benchBubble.appendChild(note);
    if (!stopped && benchResult) {
      benchAddDownload(benchBubble, benchResult);
    }
    benchBubble = null;
    benchWrap = null;
  }
  benchSave(stopped);
}

// benchMarkdown formats a benchmark result as a markdown report.
// The table mirrors the in-chat benchmark box so the downloaded file
// is readable on its own.
function benchMarkdown(result) {
  if (!result) return '';
  var depths = result.depths || [];
  var rows = result.rows || [];
  var concurrency = Number(result.concurrency) || 1;
  var labels = depths.map(benchLabel);
  var lines = [];
  lines.push('# Benchmark: ' + (result.model || 'unknown'));
  lines.push('');
  lines.push('- **Model:** ' + (result.model || 'unknown'));
  lines.push('- **Context depths:** ' + labels.join(', ') + ' tokens');
  lines.push('- **Concurrency:** ' + concurrency + ' request' + (concurrency === 1 ? '' : 's') + ' per depth');
  lines.push('- **Status:** ' + (result.stopped ? 'stopped' : 'complete'));
  lines.push('- **Domain:** ' + (BENCH_DOMAIN_LABELS[result.domain] || BENCH_DOMAIN_LABELS.mixed));
  lines.push('');
  lines.push('| Depth | Context (tokens) | TTFT | Prefill | Decode |');
  lines.push('|------:|-----------------:|-----:|--------:|-------:|');
  for (var d = 0; d < depths.length; d++) {
    var entry = rows[d] || null;
    var depth = benchLabel(depths[d]);
    if (!entry || entry.state === 'pending') {
      var pending = result.stopped ? 'stopped' : 'not run';
      lines.push('| ' + depth + ' | ' + pending + ' | - | - | - |');
      continue;
    }
    if (entry.state === 'error') {
      var err = String(entry.error || 'error').replace(/\|/g, '\\|').replace(/[\r\n]+/g, ' ');
      lines.push('| ' + depth + ' | error: ' + err + ' | - | - | - |');
      continue;
    }
    var context = entry.context_tokens ? fmtInt(entry.context_tokens) : '-';
    var ttft = entry.ttft_ms ? fmtInt(entry.ttft_ms) + ' ms' : '-';
    var prefill = entry.prefill_tokens_per_sec ? Math.round(entry.prefill_tokens_per_sec) + ' t/s' : '-';
    var decode = entry.decode_tokens_per_sec ? Math.round(entry.decode_tokens_per_sec) + ' t/s' : '-';
    lines.push('| ' + depth + ' | ' + context + ' | ' + ttft + ' | ' + prefill + ' | ' + decode + ' |');
  }
  lines.push('');
  return lines.join('\n');
}

function benchDownloadName(result) {
  var model = String((result && result.model) || 'benchmark').toLowerCase().replace(/[^a-z0-9._-]+/g, '-').replace(/^-+|-+$/g, '');
  if (!model) model = 'benchmark';
  var concurrency = Number(result && result.concurrency) || 1;
  return 'benchmark-' + model + '-concurrency-' + concurrency + '.md';
}

function benchDownload(result) {
  if (!result) return;
  var md = benchMarkdown(result);
  var blob = new Blob([md], { type: 'text/markdown;charset=utf-8' });
  var url = URL.createObjectURL(blob);
  var a = document.createElement('a');
  a.href = url;
  a.download = benchDownloadName(result);
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  setTimeout(function () { URL.revokeObjectURL(url); }, 0);
}

function benchAddDownload(bubble, result) {
  if (!bubble || !result || result.stopped) return;
  var rows = result.rows || [];
  var depths = result.depths || [];
  if (!depths.length) return;
  var complete = true;
  for (var i = 0; i < depths.length; i++) {
    var r = rows[i];
    if (!r || (r.state !== 'ok' && r.state !== 'error')) { complete = false; break; }
  }
  if (!complete) return;
  var wrap = document.createElement('div');
  wrap.className = 'bench-actions';
  var btn = document.createElement('button');
  btn.className = 'bench-download';
  btn.type = 'button';
  btn.textContent = 'Download results';
  btn.onclick = function () { benchDownload(result); };
  wrap.appendChild(btn);
  bubble.appendChild(wrap);
}

// benchSave writes the benchmark result to the chat that started it.
// A benchmark is a transcript record, not model context: it stays in
// the visible history but is filtered out of the next request payload.
//
// The record is stored as a special message entry (kind: 'benchmark')
// rather than as a chat message, because it is not a turn in the
// conversation: sending it to the model would put a table of
// measurements into the context window.
function benchSave(stopped) {
  if (!benchResult || !benchChat) return;
  benchResult.stopped = !!stopped;
  // A run that measured nothing (stopped before the first depth
  // finished) has nothing worth keeping in the history.
  var measured = benchResult.rows.filter(function (r) { return r.state === 'ok' || r.state === 'error'; });
  if (measured.length) {
    benchChat.messages.push({ kind: 'benchmark', benchmark: benchResult });
    benchChat.updated = Date.now();
    save(LS_CHATS, chats);
    renderChats();
  }
  benchResult = null;
  benchChat = null;
}

// benchMean returns the arithmetic mean of a list of
// numbers, or 0 when the list is empty.
function benchMean(list) {
  if (!list.length) return 0;
  var sum = 0;
  for (var i = 0; i < list.length; i++) sum += list[i];
  return sum / list.length;
}

// benchMax returns the largest value in a list of
// numbers, or 0 when the list is empty.
function benchMax(list) {
  var best = 0;
  for (var i = 0; i < list.length; i++) if (list[i] > best) best = list[i];
  return best;
}

// runBenchmark sends benchConcurrency distinct requests
// per context depth to the selected endpoint and model,
// one depth at a time, and records the proxy's own
// measurements (first-token latency, prefill and decode
// tokens per second) in a table in the chat. Running N
// requests at the same depth is what makes the numbers
// comparable: the prefill and decode columns are
// aggregate throughput — total tokens over the batch's wall
// time — so they describe the endpoint whether the server
// runs the requests in parallel or serializes them. TTFT is
// the mean across the N requests. The Benchmark button
// becomes Stop for the duration; Stop (that button or the
// dedicated one) aborts every in-flight depth. A depth that
// fails (a 64k prompt exceeds the model's context, say)
// shows its error in the table and the run continues.
function runBenchmark() {
  if (benchRunning) {
    stopBenchmark();
    return;
  }
  if (generating) {
    alert('Stop the current response before running a benchmark.');
    return;
  }
  var ep = currentEndpoint();
  if (!ep || !ep.url) { alert('Add an API endpoint first (button at the bottom left).'); return; }
  var model = currentModel();
  var protocol = $('protocol-select').value;
  var depths = BENCH_WINDOWS[benchWindow];

  var col = appendMessage('assistant', '', null, null);
  var bubble = col.querySelector('.bubble');
  var labels = depths.map(benchLabel);
  bubble.innerHTML = '<p>Benchmarking <b>' + esc(model) + '</b> at ' + labels.join(' / ') + ' tokens' +
    (benchConcurrency > 1 ? ', ' + benchConcurrency + ' concurrent requests per depth' : '') +
    ' (' + BENCH_DOMAIN_LABELS[benchDomain] + ')…</p>';
  // The chat the run belongs to is captured BEFORE the first request
  // goes out: the user can switch chats while the benchmark runs, and
  // the result must land in the chat it was started from.
  benchChat = ensureChat();
  benchResult = {
    model: model,
    depths: depths.slice(),
    concurrency: benchConcurrency,
    domain: benchDomain,
    // One row per depth, in depth order, so the table rebuilt from
    // the stored record has the same shape as the one drawn live.
    rows: depths.map(function (depth) { return { depth: depth, state: 'pending' }; })
  };
  var table = document.createElement('table');
  table.className = 'bench-table';
  var head = table.insertRow(-1);
  var names = ['depth', 'context', 'ttft', 'prefill', 'decode'];
  for (var i = 0; i < names.length; i++) {
    var th = document.createElement('th');
    th.textContent = names[i];
    head.appendChild(th);
  }
  bubble.appendChild(table);

  // One row per depth, all created up front. Each depth
  // is a batch of benchConcurrency requests; the batch
  // must drain before the next depth starts, so the
  // numbers describe that depth alone and not the
  // leftovers of the one before it.
  var rows = depths.map(function (depth, idx) {
    var row = table.insertRow(-1);
    var cells = [];
    for (var i = 0; i < names.length; i++) cells.push(row.insertCell(-1));
    cells[0].textContent = benchLabel(depth);
    for (var j = 1; j < names.length; j++) cells[j].textContent = '…';
    return { depth: depth, idx: idx, row: row, cells: cells };
  });

  // benchStoreRow writes a depth's outcome into the run's stored
  // record, in place, so the saved benchmark and the rendered table
  // describe the same depths in the same order. A run that is
  // stopped mid-flight leaves the unmeasured depths as 'pending'
  // and the interrupted one as 'stopped'.
  function benchStoreRow(idx, patch) {
    if (!benchResult || !benchResult.rows[idx]) return;
    var row = benchResult.rows[idx];
    for (var k in patch) {
      if (Object.prototype.hasOwnProperty.call(patch, k)) row[k] = patch[k];
    }
  }

  benchRunning = true;
  benchStopping = false;
  benchFinished = false;
  benchAbortCtrls = [];
  benchBubble = bubble;
  // Store the outer .msg.assistant row (the direct child of #messages),
  // not the .msg-col returned by appendMessage, so a chat-switch
  // re-render re-attaches the full styled row (see renderMessages).
  benchWrap = col.closest('.msg') || col;
  $('benchmark').textContent = 'Stop';
  $('bench-stop').style.display = '';

  var nextIdx = 0;

  function startOne() {
    if (benchFinished || benchStopping || !benchRunning) return;
    if (nextIdx >= rows.length) { benchFinishNote(false); return; }
    var entry = rows[nextIdx++];
    var depth = entry.depth;
    var depthIdx = entry.idx;
    var row = entry.row;
    var cells = entry.cells;

    // Running aggregates for preliminary incomplete aggregate live display.
    // These converge to the final aggregate (computed in renderBatch after all
    // benchConcurrency requests settle) as more requests complete.
    var totalContext = 0;
    var maxTtft = 0;
    var minTtft = 1 / 0;
    var totalOutput = 0;

    // One nonce per depth, branched per concurrent request
    // below: every request in the batch presents a distinct
    // prompt (distinct session, no shared cache artifact),
    // while the batch stays at one depth. The run nonce is
    // bumped per depth so a repeat batch never re-presents
    // a prompt an earlier batch already warmed.
    var runNonce = Math.random().toString(36).slice(2) + '-' + Date.now().toString(36);
    var samples = [];
    var settled = 0;
    var firstError = null;
    var aborted = false;

    function renderBatch() {
      if (benchFinished) return;
      if (aborted || benchStopping) {
        // The whole run ends here: record the depth as
        // interrupted so the saved table shows why it has
        // no numbers, then stop.
        benchStoreRow(depthIdx, { state: 'stopped' });
        cells[1].textContent = 'stopped';
        benchFinishNote(true);
        return;
      }
      if (firstError) {
        // A failed depth does not end the run: the error
        // replaces the pending cells and the next depth
        // still runs.
        while (row.cells.length > 1) row.deleteCell(1);
        var bad = row.insertCell(-1);
        bad.className = 'bench-error';
        bad.colSpan = 4;
        bad.textContent = 'Error: ' + (firstError && firstError.message ? firstError.message : firstError);
        benchStoreRow(depthIdx, { state: 'error', error: firstError && firstError.message ? firstError.message : String(firstError) });
        startOne();
        return;
      }
      if (samples.length) {
        var contextTokens = benchMax(samples.map(function (s) { return s.context_tokens; }));
        var ttft = benchMean(samples.map(function (s) { return s.ttft_ms; }));
        // Aggregate throughput is measured over the batch's wall
        // time, not mean(per-request rate) x N, so the number is
        // correct whether the server runs requests in parallel or
        // serializes them: total tokens / total wall time. All
        // requests fire together, so prefill spans the last first
        // token and decode spans first-first-token to last finish.
        var totalContext = 0;
        var maxTtft = 0;
        var minTtft = 0;
        var haveMin = false;
        var maxElapsed = 0;
        var totalOutput = 0;
        for (var si = 0; si < samples.length; si++) {
          var ss = samples[si];
          totalContext += (ss.context_tokens || 0);
          if (ss.ttft_ms > maxTtft) maxTtft = ss.ttft_ms;
          if (!haveMin || ss.ttft_ms < minTtft) { minTtft = ss.ttft_ms; haveMin = true; }
          if (ss.elapsed_ms > maxElapsed) maxElapsed = ss.elapsed_ms;
          totalOutput += (ss.output_tokens || 0);
        }
        var prefill = (maxTtft > 0) ? (totalContext / (maxTtft / 1000)) : 0;
        var decodeWall = maxElapsed - minTtft;
        var decode = (decodeWall > 0 && totalOutput > 0) ? (totalOutput / (decodeWall / 1000)) : 0;
        if (decode === 0) {
          decode = benchMean(samples.map(function (s) { return s.decode_tokens_per_sec; }));
        }
        cells[1].textContent = fmtInt(contextTokens);
        cells[2].textContent = ttft ?
          fmtInt(Math.round(ttft)) + ' ms' : '—';
        cells[3].textContent = prefill ?
          Math.round(prefill) + ' t/s' : '—';
        cells[4].textContent = decode ?
          Math.round(decode) + ' t/s' : '—';
        benchStoreRow(depthIdx, {
          state: 'ok',
          context_tokens: contextTokens,
          ttft_ms: Math.round(ttft),
          prefill_tokens_per_sec: prefill,
          decode_tokens_per_sec: decode
        });
      }
      startOne();
    }

    function settle() {
      settled++;
      benchAbortCtrls = [];
      // Only the last request in the batch writes the row,
      // which is where the aggregate is computed from every
      // sample that arrived.
      if (settled < benchConcurrency) return;
      renderBatch();
    }

    for (var i = 0; i < benchConcurrency; i++) {
      var prompt = benchPrompt(depth, runNonce + '-' + depthIdx + '-' + i);
      var payload = {
        endpoint: { url: ep.url, api_key: ep.api_key },
        model: model,
        stream: true
      };
      if (protocol === 'responses') {
        payload.input = [{ type: 'message', role: 'user', content: [{ type: 'input_text', text: prompt }] }];
        payload.max_output_tokens = BENCH_MAX_TOKENS;
      } else {
        payload.messages = [{ role: 'user', content: prompt }];
        payload.max_tokens = BENCH_MAX_TOKENS;
      }

      benchAbortCtrl = new AbortController();
      benchAbortCtrls.push(benchAbortCtrl);
      var abortCtrl = benchAbortCtrl;

      doSend(payload, protocol,
        function () {},
        function (s) {
          if (!s) return;
          // Live events update the row in place with a preliminary incomplete
          // aggregate that converges to the final aggregate as requests finish.
          if (s.final === false) {
            totalContext += s.context_tokens || 0;
            if (s.ttft_ms > maxTtft) maxTtft = s.ttft_ms;
            if (s.ttft_ms < minTtft) minTtft = s.ttft_ms;
            totalOutput += s.output_tokens || 0;
            cells[1].textContent = fmtInt(totalContext);
            cells[2].textContent = fmtInt(Math.round(maxTtft)) + ' ms';
            cells[3].textContent =
              maxTtft > 0 ? Math.round(totalContext / (maxTtft / 1000)) + ' t/s' : '--';
            if (totalOutput > 0 && maxTtft > minTtft) {
              cells[4].textContent =
                Math.round(totalOutput / ((maxTtft - minTtft) / 1000)) + ' t/s';
            } else if (s.decode_tokens_per_sec) {
              cells[4].textContent = Math.round(s.decode_tokens_per_sec) + ' t/s (live)';
            } else if (s.output_tokens) {
              cells[4].textContent = fmtInt(s.output_tokens) + ' tok…';
            }
            return;
          }
          samples.push(s);
        },
        function () {},
        abortCtrl.signal
      ).then(function () {
        settle();
      }).catch(function (err) {
        if (err && err.name === 'AbortError') {
          aborted = true;
        } else if (!firstError) {
          firstError = err;
        }
        settle();
      });
    }
  }

  startOne();
}

// ---------- wiring ----------

function init() {
  endpoints = load(LS_ENDPOINTS, []);
  chats = load(LS_CHATS, []);
  ui = load(LS_UI, {});
  if (!Array.isArray(endpoints)) endpoints = [];
  if (!Array.isArray(chats)) chats = [];
  if (typeof ui !== 'object' || ui === null) ui = {};

  // The gateway itself is always the default endpoint; its key is
  // refreshed from the page URL on every load.
  var self = null;
  for (var i = 0; i < endpoints.length; i++) {
    if (endpoints[i].id === 'self') { self = endpoints[i]; break; }
  }
  if (!self) {
    self = defaultEndpoint();
    endpoints.unshift(self);
  } else {
    self.api_key = apiKey;
  }
  save(LS_ENDPOINTS, endpoints);

  // A chat whose id was lost (a hand-edited
  // store) is repaired in place, and the repair
  // is persisted so the next load does not mint
  // a fresh id for it.
  var chatIdsRepaired = false;
  chats.forEach(function (c) {
    if (!c.id) { c.id = newId('c'); chatIdsRepaired = true; }
  });
  if (chatIdsRepaired) save(LS_CHATS, chats);

  renderEndpoints();
  // Probe every endpoint once on load so the dropdown/popup can show
  // live vs inactive from the first paint. The first render shows
  // neutral "checking…"; after results arrive the list re-sorts live-first.
  checkAllEndpoints(function () { renderEndpoints(); renderSettings(); });
  if (ui.protocol) $('protocol-select').value = ui.protocol;
  if (typeof ui.benchConcurrency === 'number' && ui.benchConcurrency >= 1 && ui.benchConcurrency <= 32) benchConcurrency = ui.benchConcurrency;
  var cc = $('bench-concurrency-input');
  if (cc) {
    cc.value = benchConcurrency;
    $('bench-concurrency-val').textContent = benchConcurrency;
    cc.oninput = function () { benchConcurrency = parseInt(cc.value, 10) || 1; $('bench-concurrency-val').textContent = benchConcurrency; persistUI(); };
  }
  if (typeof ui.benchWindow === 'number' && ui.benchWindow >= 0 && ui.benchWindow <= 3) benchWindow = ui.benchWindow;
  var cw = $('bench-window-input');
  if (cw) {
    cw.value = benchWindow + 1;
    $('bench-window-val').textContent = benchWindowLabel();
    cw.oninput = function () { benchWindow = parseInt(cw.value, 10) - 1 || 0; $('bench-window-val').textContent = benchWindowLabel(); persistUI(); };
  }
  if (ui.benchDomain === 'mixed' || ui.benchDomain === 'code' || ui.benchDomain === 'prose') benchDomain = ui.benchDomain;
  var bd = $('bench-domain-input');
  if (bd) {
    bd.value = benchDomain;
    bd.onchange = function () { benchDomain = bd.value; persistUI(); };
  }
  renderModels();
  refreshModels();

  var sorted = chatsSorted();
  if (sorted.length) {
    currentChatId = sorted[0].id;
  } else {
    var chat = { id: newId('c'), title: '', messages: [], created: Date.now(), updated: Date.now() };
    chats.push(chat);
    currentChatId = chat.id;
  }
  renderChats();
  renderMessages();

  $('endpoint-select').onchange = function () {
    persistUI();
    refreshModels();
  };
  $('protocol-select').onchange = persistUI;
  $('model-select').onchange = function () {
    var custom = $('model-select').value === '__custom__';
    $('model-input').style.display = custom ? '' : 'none';
    if (custom) $('model-input').focus();
    persistUI();
  };
  $('model-input').onchange = persistUI;
  $('send').onclick = send;
  $('benchmark').onclick = runBenchmark;
  $('bench-stop').onclick = stopBenchmark;
  $('stop').onclick = function () {
    if (abortCtrl) abortCtrl.abort();
  };
  $('prompt').addEventListener('keydown', function (e) {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      send();
    }
  });
  $('new-chat').onclick = function () {
    if (generating || benchRunning) return;
    var chat = { id: newId('c'), title: '', messages: [], created: Date.now(), updated: Date.now() };
    chats.push(chat);
    currentChatId = chat.id;
    save(LS_CHATS, chats);
    renderChats();
    renderMessages();
    $('prompt').focus();
  };
  $('delete-all').onclick = function () {
    if (generating || benchRunning) return;
    if (!chats.length) return;
    if (!confirm('Delete all ' + chats.length + ' past chats? This cannot be undone.')) return;
    chats = [];
    currentChatId = null;
    save(LS_CHATS, chats);
    var chat = { id: newId('c'), title: '', messages: [], created: Date.now(), updated: Date.now() };
    chats.push(chat);
    currentChatId = chat.id;
    save(LS_CHATS, chats);
    renderChats();
    renderMessages();
  };
$('settings-btn').onclick = function () {
    renderSettings();
    $('modal-backdrop').style.display = 'flex';
    // Re-probe each time the popup opens so the list reflects current
    // liveness; any previously known state is kept until results land.
    checkAllEndpoints(function () {
      if ($('modal-backdrop').style.display !== 'none') renderSettings();
      renderEndpoints();
    });
    if (!discoverRan) discoverLocal();
  };
  $('modal-close').onclick = function () {
    $('modal-backdrop').style.display = 'none';
  };
  $('modal-backdrop').onclick = function (e) {
    if (e.target === $('modal-backdrop')) $('modal-backdrop').style.display = 'none';
  };
  $('ep-add').onclick = function () {
    endpoints.push({ id: newId('ep'), name: 'New endpoint', url: 'http://localhost:8080/v1', api_key: '', models: [] });
    save(LS_ENDPOINTS, endpoints);
    renderSettings();
    checkAllEndpoints(function () { renderSettings(); renderEndpoints(); });
  };
  $('ep-discover').onclick = discoverLocal;
  updateComposer();
  $('prompt').focus();
}

init();
</script>
</body>
</html>`
