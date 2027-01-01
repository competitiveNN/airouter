package main

// chat_test.go — tests for the web chat proxy: endpoint
// forwarding, both streaming grammars, the stats measurement,
// and auth. The upstream is always an httptest server so the
// proxy's parsing and timing logic is exercised end to end
// without touching the network.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const chatTestKey = "chat-test-key"

func newChatTestGateway(t *testing.T) *GatewayContext {
	t.Helper()
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	proxy := NewProxy(cfg)
	return NewGatewayContext(router, proxy, cfg, "", chatTestKey)
}

func chatTestRequest(t *testing.T, method, target, body string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+chatTestKey)
	return req
}

// TestChatPageServedBehindAuth pins the two facts that make the
// UI reachable from a browser: the page answers on GET with the
// HTML, and the ?api_key= query form (the only one a typed URL
// can carry) authenticates.
func TestChatPageServedBehindAuth(t *testing.T) {
	g := newChatTestGateway(t)

	rec := httptest.NewRecorder()
	g.HandleChatPage(rec, chatTestRequest(t, http.MethodGet, "/chat?api_key="+chatTestKey, ""))
	if rec.Code != 200 {
		t.Fatalf("expected 200 with api_key query param, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("expected text/html, got %s", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("expected Cache-Control no-cache like every other HTML surface, got %q", cc)
	}
	if body := rec.Body.String(); !strings.Contains(body, "airouter chat") {
		t.Errorf("expected the chat UI in the response body")
	}

	rec = httptest.NewRecorder()
	g.HandleChatPage(rec, httptest.NewRequest(http.MethodGet, "/chat", nil))
	if rec.Code != 401 {
		t.Errorf("expected 401 without a key, got %d", rec.Code)
	}
}

// TestChatProxyRequiresAuth covers the proxy endpoints
// themselves: no key, wrong key, and wrong method are all
// rejected before anything is forwarded.
func TestChatProxyRequiresAuth(t *testing.T) {
	g := newChatTestGateway(t)
	body := `{"endpoint":{"url":"http://localhost:1/v1"},"model":"smart","messages":[]}`

	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, httptest.NewRequest(http.MethodPost, "/chat/completions", strings.NewReader(body)))
	if rec.Code != 401 {
		t.Errorf("expected 401 without a key, got %d", rec.Code)
	}

	req := chatTestRequest(t, http.MethodPost, "/chat/completions", body)
	req.Header.Set("Authorization", "Bearer wrong-key")
	rec = httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, req)
	if rec.Code != 401 {
		t.Errorf("expected 401 with a wrong key, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodGet, "/chat/completions", ""))
	if rec.Code != 405 {
		t.Errorf("expected 405 for GET, got %d", rec.Code)
	}
}

// TestChatProxyMissingEndpointIsRejected covers the 400 path
// for a body without an endpoint object.
func TestChatProxyMissingEndpointIsRejected(t *testing.T) {
	g := newChatTestGateway(t)
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", `{"model":"smart"}`))
	if rec.Code != 400 {
		t.Errorf("expected 400 for a missing endpoint, got %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", `not json`))
	if rec.Code != 400 {
		t.Errorf("expected 400 for a malformed body, got %d", rec.Code)
	}
}

// TestChatProxyForwardsToEndpointAndKey proves the proxy
// targets the endpoint named in the body (not the gateway's own
// providers), appends the right upstream path, and presents
// the endpoint's API key.
func TestChatProxyForwardsToEndpointAndKey(t *testing.T) {
	var gotPath, gotAuth string
	var gotBody map[string]interface{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1","api_key":"upstream-key"},"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if gotPath != "/v1/chat/completions" {
		t.Errorf("expected upstream path /v1/chat/completions, got %s", gotPath)
	}
	if gotAuth != "Bearer upstream-key" {
		t.Errorf("expected the endpoint's Bearer key upstream, got %q", gotAuth)
	}
	if gotBody["model"] != "smart" {
		t.Errorf("expected the request fields forwarded verbatim, model=%v", gotBody["model"])
	}
	if _, leaked := gotBody["endpoint"]; leaked {
		t.Errorf("endpoint object must be stripped before forwarding")
	}
}

// TestChatProxyKiloEndpointGetsXAPIKey pins the web-chat path's auth shape.
// The client names the upstream here, so the shape is inferred from that
// URL: a Kilo gateway takes the credential in `x-api-key` and answers ANY
// Authorization header with 401 invalid_token, which reads exactly like a
// dead credential.
func TestChatProxyKiloEndpointGetsXAPIKey(t *testing.T) {
	var gotAuth, gotXAPIKey string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotXAPIKey = r.Header.Get("X-Api-Key")
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`)
	}))
	defer upstream.Close()

	// Every host is redirected to the stub, so the request can be addressed to
	// a real Kilo gateway URL while it lands on the test server.
	orig := chatHTTPClient.Transport
	t.Cleanup(func() { chatHTTPClient.Transport = orig })
	chatHTTPClient.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		clone := r.Clone(r.Context())
		clone.URL.Scheme = "http"
		clone.URL.Host = strings.TrimPrefix(upstream.URL, "http://")
		return orig.RoundTrip(clone)
	})

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"https://api.kilo.ai/api/gateway/v1","api_key":"kilo-key"},"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if gotAuth != "" {
		t.Errorf("expected NO Authorization header upstream (any Authorization is answered 401 invalid_token), got %q", gotAuth)
	}
	if gotXAPIKey != "kilo-key" {
		t.Errorf("expected the token in x-api-key upstream, got %q", gotXAPIKey)
	}
}

// roundTripperFunc adapts a function to http.RoundTripper.
type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func chatStatsEvents(body string) []chatStats {
	var out []chatStats
	const marker = "event: " + chatStatsEvent
	rest := body
	for {
		idx := strings.Index(rest, marker)
		if idx < 0 {
			break
		}
		rest = rest[idx+len(marker):]
		dataIdx := strings.Index(rest, "data: ")
		if dataIdx < 0 {
			break
		}
		line := rest[dataIdx+len("data: "):]
		if nl := strings.Index(line, "\n"); nl >= 0 {
			line = line[:nl]
		}
		var st chatStats
		if err := json.Unmarshal([]byte(line), &st); err == nil {
			out = append(out, st)
		}
	}
	return out
}

func lastChatStatsEvent(body string) (chatStats, bool) {
	evs := chatStatsEvents(body)
	if len(evs) == 0 {
		return chatStats{}, false
	}
	return evs[len(evs)-1], true
}

// sseTestBlock is one blank-line-delimited SSE event, parsed the way the
// browser's readStream/handleSSE parses it: an optional "event:" name and
// the "data:" lines joined with newlines. Splitting on event boundaries is
// what the naive chatStatsEvents string search cannot do, so it catches a
// stats event injected into the middle of an upstream event (merged data).
type sseTestBlock struct {
	eventName string
	data      string
}

func parseSSEBlocks(body string) []sseTestBlock {
	var blocks []sseTestBlock
	for _, raw := range strings.Split(body, "\n\n") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		var eventName string
		var dataLines []string
		for _, line := range strings.Split(raw, "\n") {
			if strings.HasPrefix(line, "event:") {
				eventName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			} else if strings.HasPrefix(line, "data:") {
				dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
			}
		}
		blocks = append(blocks, sseTestBlock{eventName: eventName, data: strings.Join(dataLines, "\n")})
	}
	return blocks
}

// TestChatProxyCompletionsStreamingMetrics is the core
// correctness property of the streaming measurement: the
// client sees the upstream stream unmodified, followed by one
// airouter.stats event whose context tokens come from the
// upstream usage chunk and whose speeds are derived from the
// measured first-token time.
func TestChatProxyCompletionsStreamingMetrics(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
		flusher.Flush()
		// A pause before the first content token makes TTFT
		// measurable and deterministic.
		time.Sleep(20 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":2}}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Hel") || !strings.Contains(body, "lo") {
		t.Fatalf("expected the stream content to pass through, got: %s", body)
	}
	if !strings.Contains(body, "data: [DONE]") {
		t.Errorf("expected the [DONE] sentinel to pass through")
	}
	stats, ok := lastChatStatsEvent(body)
	if !ok {
		t.Fatalf("expected an %s event appended to the stream, got: %s", chatStatsEvent, body)
	}
	if !stats.Final {
		t.Errorf("expected final stats event, got %+v", stats)
	}
	if stats.ContextTokens != 100 {
		t.Errorf("expected context tokens 100 from the usage chunk, got %d", stats.ContextTokens)
	}
	if stats.TTFTMs < 10 {
		t.Errorf("expected TTFT >= 10ms after a 20ms pause, got %dms", stats.TTFTMs)
	}
	if stats.PrefillTPS <= 0 {
		t.Errorf("expected a positive prefill t/s, got %f", stats.PrefillTPS)
	}
	if stats.DecodeTPS <= 0 {
		t.Errorf("expected a positive decode t/s, got %f", stats.DecodeTPS)
	}
	if stats.ElapsedMs < stats.TTFTMs {
		t.Errorf("elapsed (%dms) must not precede TTFT (%dms)", stats.ElapsedMs, stats.TTFTMs)
	}
	if stats.OutputTokens <= 0 {
		t.Errorf("expected output_tokens in final stats, got %+v", stats)
	}
	evs := chatStatsEvents(body)
	if len(evs) < 1 {
		t.Fatalf("expected at least one stats event")
	}
	last := evs[len(evs)-1]
	if !last.Final {
		t.Errorf("last stats event must be final: %+v", last)
	}
}

// TestChatProxyTimesFromRequestStart pins when the
// stats clock starts: before the upstream request is
// sent, not when its response headers arrive. An
// upstream that walks a fallback chain (the gateway
// itself does, between its providers) sends nothing
// — headers included — until it has a first chunk,
// so a clock that starts at the headers would report
// a near-zero TTFT for a request the user waited
// seconds for. Here the upstream delays its headers
// by 40ms and its first content token by another
// 30ms; TTFT must cover both waits.
func TestChatProxyTimesFromRequestStart(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(40 * time.Millisecond)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		time.Sleep(30 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":1}}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	stats, ok := lastChatStatsEvent(rec.Body.String())
	if !ok {
		t.Fatalf("expected an %s event, got: %s", chatStatsEvent, rec.Body.String())
	}
	// Both sleeps (40ms before headers, 30ms before
	// the first token) plus scheduling slack. A clock
	// started at the response headers would report
	// only the 30ms.
	if stats.TTFTMs < 60 {
		t.Errorf("expected TTFT >= 60ms (40ms header wait + 30ms token wait), got %dms", stats.TTFTMs)
	}
	if stats.ElapsedMs < stats.TTFTMs {
		t.Errorf("elapsed (%dms) must not precede TTFT (%dms)", stats.ElapsedMs, stats.TTFTMs)
	}
	if stats.PrefillTPS <= 0 {
		t.Errorf("expected a positive prefill t/s, got %f", stats.PrefillTPS)
	}
	if !stats.Final {
		t.Errorf("expected final stats event, got %+v", stats)
	}
}

// TestChatProxyStreamingLiveStats proves live decode stats are emitted while
// the stream is still flowing (not only after it ends): the proxy appends
// periodic airouter.stats events with final=false and a running decode speed,
// then a final=true event carrying the complete totals.
func TestChatProxyStreamingLiveStats(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		// First token starts the TTFT/decode clock.
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\n\n")
		flusher.Flush()
		// Sleep longer than the live-stats interval so the proxy emits
		// at least one live event before the stream ends.
		time.Sleep(350 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\" world there\"}}]}\n\n")
		flusher.Flush()
		time.Sleep(350 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\" friend\"}}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":80,\"completion_tokens\":6}}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	evs := chatStatsEvents(body)
	if len(evs) < 2 {
		t.Fatalf("expected >=2 stats events (live + final), got %d: %s", len(evs), body)
	}
	last := evs[len(evs)-1]
	if !last.Final {
		t.Errorf("last stats event must be final: %+v", last)
	}
	if last.ContextTokens != 80 {
		t.Errorf("final context_tokens=%d want 80", last.ContextTokens)
	}
	if last.OutputTokens != 6 {
		t.Errorf("final output_tokens=%d want 6 (from usage)", last.OutputTokens)
	}
	if last.DecodeTPS <= 0 {
		t.Errorf("final decode t/s must be positive, got %f", last.DecodeTPS)
	}
	// At least one live (non-final) event must have been emitted with
	// a running decode speed, proving the UI can show stats mid-stream.
	sawLive := false
	for _, ev := range evs[:len(evs)-1] {
		if ev.Final {
			t.Errorf("non-terminal stats event marked final: %+v", ev)
		}
		if ev.DecodeTPS > 0 && ev.OutputTokens > 0 {
			sawLive = true
		}
	}
	if !sawLive {
		t.Errorf("expected a live non-final stats event with decode speed/output tokens, got: %+v", evs)
	}
}

// TestChatProxyStreamingLiveStatsNoUsage proves live decode stats still work
// when the upstream never reports usage: the proxy counts output from text
// deltas so the UI shows a running speed instead of waiting forever.
func TestChatProxyStreamingLiveStatsNoUsage(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"one two three four\"}}]}\n\n")
		flusher.Flush()
		time.Sleep(350 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\" five six seven eight\"}}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hello world"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))
	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	evs := chatStatsEvents(rec.Body.String())
	if len(evs) < 2 {
		t.Fatalf("expected live+final stats events, got %d: %+v", len(evs), evs)
	}
	last := evs[len(evs)-1]
	if !last.Final {
		t.Errorf("last event not final: %+v", last)
	}
	if last.OutputTokens <= 0 {
		t.Errorf("expected estimated output_tokens without usage, got %+v", last)
	}
	if last.DecodeTPS <= 0 {
		t.Errorf("expected decode t/s without usage, got %+v", last)
	}
	sawLive := false
	for _, ev := range evs[:len(evs)-1] {
		if ev.DecodeTPS > 0 {
			sawLive = true
		}
	}
	if !sawLive {
		t.Errorf("expected live decode event without usage, got %+v", evs)
	}
}

// TestChatProxyLiveStatsCleanFramingDuringReasoning is the regression test
// for "decode tok/s does not update while the model is thinking". Live
// airouter.stats events must be injected at SSE event boundaries (after the
// upstream event's blank separator), never between a data line and its
// terminating blank line: the latter merges the upstream delta and the
// stats event into one browser-visible event whose data is two concatenated
// JSON objects, so JSON.parse fails and the browser drops both the stats
// and the delta. Reasoning streams are the worst affected because they run
// long with no final event.
func TestChatProxyLiveStatsCleanFramingDuringReasoning(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		// Reasoning-only deltas ("thinking"), spaced wider than the live
		// stats interval so a live event is emitted mid-thinking.
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"Hello\"}}]}\n\n")
		flusher.Flush()
		time.Sleep(350 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\" world\"}}]}\n\n")
		flusher.Flush()
		time.Sleep(350 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\" from thinking\"}}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":70,\"completion_tokens\":10}}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))
	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()

	blocks := parseSSEBlocks(body)
	var stats []chatStats
	reasoningDeltas := 0
	for _, b := range blocks {
		if b.eventName == chatStatsEvent {
			// The merged-framing bug makes b.data two concatenated JSON
			// objects here; Unmarshal then fails and the browser drops it.
			var st chatStats
			if err := json.Unmarshal([]byte(b.data), &st); err != nil {
				t.Fatalf("airouter.stats event is not a clean standalone SSE event (merged with upstream data): %v\ndata=%q\nbody=%s", err, b.data, body)
			}
			stats = append(stats, st)
			continue
		}
		d := strings.TrimSpace(b.data)
		if d == "" || d == "[DONE]" || strings.HasPrefix(d, ":") {
			continue
		}
		// Every non-stats block must be its own valid upstream chunk; a
		// merged block would have been claimed by the stats event above.
		var ev chatStreamEvent
		if err := json.Unmarshal([]byte(d), &ev); err != nil {
			t.Errorf("upstream SSE event is corrupt/merged: %v\ndata=%q", err, d)
			continue
		}
		if chatEventText([]byte(d)) != "" {
			reasoningDeltas++
		}
	}

	if reasoningDeltas < 3 {
		t.Errorf("expected all 3 reasoning deltas to survive as standalone events, got %d; body=%s", reasoningDeltas, body)
	}
	if len(stats) < 2 {
		t.Fatalf("expected live + final stats events, got %d: %+v", len(stats), stats)
	}
	var sawLiveThinking bool
	for _, st := range stats[:len(stats)-1] {
		if st.Final {
			t.Errorf("non-terminal stats event marked final: %+v", st)
		}
		if st.DecodeTPS > 0 && st.OutputTokens > 0 {
			sawLiveThinking = true
		}
	}
	if !sawLiveThinking {
		t.Errorf("expected a live decode speed while the model is still thinking, got: %+v", stats)
	}
	last := stats[len(stats)-1]
	if !last.Final {
		t.Errorf("last stats event must be final: %+v", last)
	}
	if last.ContextTokens != 70 || last.OutputTokens != 10 {
		t.Errorf("final stats wrong: context=%d output=%d, want 70/10", last.ContextTokens, last.OutputTokens)
	}
}

// TestChatProxyStreamingFinalDecodeNotDeflatedByTailSilence is the regression
// for "decode tok/s is high while streaming but drops on finish": the
// decode window must end at the last content token, not at stream teardown.
// A trailing silence after the last content (usage/[DONE] delay, network
// tail) must not deflate the final tok/s below the live rate.
func TestChatProxyStreamingFinalDecodeNotDeflatedByTailSilence(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		// Emit content steadily, then go silent before closing the stream.
		// 4 deltas * "one two three four" (~4 tokens each by heuristic) = 16 tokens.
		for i := 0; i < 4; i++ {
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"one two three four \"}}]}\n\n")
			flusher.Flush()
			time.Sleep(120 * time.Millisecond)
		}
		// Trailing silence: generation is over but the stream lingers.
		time.Sleep(700 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":16}}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))
	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	evs := chatStatsEvents(rec.Body.String())
	if len(evs) < 2 {
		t.Fatalf("expected live+final stats events, got %d: %+v", len(evs), evs)
	}
	var lastLive chatStats
	var sawLive bool
	for _, ev := range evs {
		if !ev.Final && ev.DecodeTPS > 0 {
			lastLive = ev
			sawLive = true
		}
	}
	if !sawLive {
		t.Fatalf("expected at least one live decode event, got %+v", evs)
	}
	final := evs[len(evs)-1]
	if !final.Final {
		t.Fatalf("last event not final: %+v", final)
	}
	if final.OutputTokens != 16 {
		t.Fatalf("final output_tokens=%d want 16", final.OutputTokens)
	}
	// The trailing 700ms silence must not deflate final decode below the
	// live rate. Allow generous tolerance for scheduler jitter, but a
	// tail-deflated final would be ~half (or worse) of live.
	if final.DecodeTPS < lastLive.DecodeTPS*0.60 {
		t.Fatalf("final decode tok/s deflated by trailing silence: live=%.2f final=%.2f (events=%+v)", lastLive.DecodeTPS, final.DecodeTPS, evs)
	}
}

// TestChatProxyResponsesStreamingMetrics covers the Responses
// API grammar: text deltas in response.output_text.delta events
// and usage nested inside response.completed.
func TestChatProxyResponsesStreamingMetrics(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Hi\"}\n\n")
		flusher.Flush()
		time.Sleep(20 * time.Millisecond)
		fmt.Fprint(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\" there\"}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":50,\"output_tokens\":3}}}\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatResponses(rec, chatTestRequest(t, http.MethodPost, "/chat/responses", payload))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Hi") || !strings.Contains(body, " there") {
		t.Fatalf("expected the responses stream content to pass through, got: %s", body)
	}
	stats, ok := lastChatStatsEvent(body)
	if !ok {
		t.Fatalf("expected an %s event appended to the stream, got: %s", chatStatsEvent, body)
	}
	if stats.ContextTokens != 50 {
		t.Errorf("expected context tokens 50 from response.completed, got %d", stats.ContextTokens)
	}
	if stats.PrefillTPS <= 0 || stats.DecodeTPS <= 0 {
		t.Errorf("expected positive speeds, got prefill=%f decode=%f", stats.PrefillTPS, stats.DecodeTPS)
	}
	if !stats.Final {
		t.Errorf("expected final stats event, got %+v", stats)
	}
}

// TestChatProxyReasoningStream covers a reasoning model's
// stream: reasoning_content chunks pass through verbatim like
// any other delta, and they start the TTFT clock (the prefill
// window ends at the model's first output token, reasoning
// included — not at the first answer token).
func TestChatProxyReasoningStream(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
		flusher.Flush()
		// A pause before the first reasoning token makes
		// TTFT measurable and deterministic.
		time.Sleep(20 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"Let \"}}]}\n\n")
		flusher.Flush()
		// A second pause before the answer: if TTFT only
		// watched answer content it would measure ~80ms.
		time.Sleep(60 * time.Millisecond)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"me think\"}}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":3}}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{"Let ", "me think", "Hi"} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected the reasoning and answer to pass through verbatim (missing %q): %s", want, body)
		}
	}
	stats, ok := lastChatStatsEvent(body)
	if !ok {
		t.Fatalf("expected an %s event appended to the stream, got: %s", chatStatsEvent, body)
	}
	if stats.ContextTokens != 100 {
		t.Errorf("expected context tokens 100 from the usage chunk, got %d", stats.ContextTokens)
	}
	// The first reasoning token arrived after ~20ms; the first
	// answer token after ~80ms. TTFT must follow the reasoning.
	if stats.TTFTMs < 10 || stats.TTFTMs >= 60 {
		t.Errorf("expected TTFT to track the first reasoning chunk (~20ms), got %dms", stats.TTFTMs)
	}
	if stats.PrefillTPS <= 0 || stats.DecodeTPS <= 0 {
		t.Errorf("expected positive speeds, got prefill=%f decode=%f", stats.PrefillTPS, stats.DecodeTPS)
	}
	if !stats.Final {
		t.Errorf("expected final stats event, got %+v", stats)
	}
}

// TestChatProxyStreamContentTypeCaseInsensitive pins that
// the streaming path is chosen by the Content-Type value,
// not its letter case: header values are case-insensitive
// (RFC 9110), so a provider that spells it "Text/Event-
// Stream" must still stream live and get the appended
// stats event — not be read as a complete JSON body.
func TestChatProxyStreamContentTypeCaseInsensitive(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "Text/Event-Stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "event: "+chatStatsEvent) {
		t.Errorf("expected the streaming path (appended %s event), got: %s", chatStatsEvent, body)
	}
	if !strings.Contains(body, `"content":"hi"`) {
		t.Errorf("expected the upstream delta passed through, got: %s", body)
	}
}

// TestChatProxyNonStreamingHeaders covers the non-streaming
// path: usage is read from the JSON body and the stats travel
// as headers (there is no body yet when headers are sent).
// Decode t/s is not measurable without a stream, so it must be
// absent rather than invented.
func TestChatProxyNonStreamingHeaders(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"Hello"}}],"usage":{"prompt_tokens":42,"completion_tokens":7}}`)
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":false,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "Hello") {
		t.Errorf("expected the upstream body to pass through, got: %s", rec.Body.String())
	}
	if got := rec.Header().Get(chatHeaderContextTokens); got != "42" {
		t.Errorf("expected %s=42, got %q", chatHeaderContextTokens, got)
	}
	if got := rec.Header().Get(chatHeaderTTFTMs); got == "" {
		t.Errorf("expected %s to be set", chatHeaderTTFTMs)
	}
	if got := rec.Header().Get(chatHeaderPrefillTPS); got == "" {
		t.Errorf("expected %s to be set", chatHeaderPrefillTPS)
	}
	if got := rec.Header().Get(chatHeaderDecodeTPS); got != "" {
		t.Errorf("expected no decode t/s without a stream, got %q", got)
	}
}

// TestChatProxyInjectsStreamOptions proves the proxy asks the
// upstream for usage in the final stream chunk — but never
// overrides a stream_options the caller set themselves.
func TestChatProxyInjectsStreamOptions(t *testing.T) {
	var upstreamBody map[string]interface{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &upstreamBody)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))
	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	opts, ok := upstreamBody["stream_options"].(map[string]interface{})
	if !ok {
		t.Fatalf("expected stream_options to be injected, got: %v", upstreamBody["stream_options"])
	}
	if opts["include_usage"] != true {
		t.Errorf("expected include_usage=true, got %v", opts["include_usage"])
	}

	// Caller-provided stream_options must survive untouched.
	upstreamBody = nil
	payload = `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"stream_options":{"include_usage":false},"messages":[]}`
	rec = httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))
	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	opts, ok = upstreamBody["stream_options"].(map[string]interface{})
	if !ok {
		t.Fatalf("expected stream_options to be forwarded, got: %v", upstreamBody["stream_options"])
	}
	if opts["include_usage"] != false {
		t.Errorf("expected the caller's include_usage=false preserved, got %v", opts["include_usage"])
	}
}

// TestChatProxyPreservesMessagesBytes pins the prefix-cache
// property of the proxy: the conversation history is forwarded
// byte-for-byte. chatSplitEndpoint keeps every field as a
// json.RawMessage, so the messages array (and the Responses
// input array) reach the upstream with their original key
// order and spacing intact — never re-serialized. A
// re-serializing proxy would normalize the history, changing
// the request prefix and turning the provider's server-side
// prefix cache into a miss on every turn.
func TestChatProxyPreservesMessagesBytes(t *testing.T) {
	var gotBodies []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		gotBodies = append(gotBodies, string(raw))
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	// The message uses a non-standard key order (content
	// before role) on purpose: a proxy that re-marshals the
	// history would sort the keys and change the prefix.
	messages := `{"content":"hi","role":"user"}`
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","messages":[` + messages + `]}`

	// The same request twice must produce the same upstream
	// bytes: a stable prefix is what the provider caches.
	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))
		if rec.Code != 200 {
			t.Fatalf("request %d: expected 200, got %d: %s", i, rec.Code, rec.Body.String())
		}
	}
	if len(gotBodies) != 2 {
		t.Fatalf("expected 2 upstream calls, got %d", len(gotBodies))
	}
	if gotBodies[0] != gotBodies[1] {
		t.Errorf("identical requests must forward identical bytes:\n  %s\n  %s", gotBodies[0], gotBodies[1])
	}
	if !strings.Contains(gotBodies[0], `"content":"hi","role":"user"`) {
		t.Errorf("expected the messages bytes preserved verbatim, got: %s", gotBodies[0])
	}

	// The Responses API carries the history in "input"; its
	// bytes are preserved the same way.
	input := `[{"type":"message","content":[{"type":"input_text","text":"hi"}],"role":"user"}]`
	respPayload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","input":` + input + `}`
	rec := httptest.NewRecorder()
	g.HandleWebChatResponses(rec, chatTestRequest(t, http.MethodPost, "/chat/responses", respPayload))
	if rec.Code != 200 {
		t.Fatalf("responses: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	last := gotBodies[len(gotBodies)-1]
	if !strings.Contains(last, input) {
		t.Errorf("expected the input bytes preserved verbatim, got: %s", last)
	}
}

// TestChatProxyUpstreamErrorPassthrough verifies webchat endpoints normalize upstream 5xx errors.
func TestChatProxyUpstreamErrorPassthrough(t *testing.T) {
	for _, tc := range []struct {
		name string
		path string
		body string
		ct   string
	}{
		{
			name: "models",
			path: "/chat/models",
			body: `{"endpoint":{"url":"%s/v1"}}`,
			ct:   "application/json",
		},
		{
			name: "completion",
			path: "/chat/completions",
			body: `{"endpoint":{"url":"%s/v1"},"model":"smart","messages":[]}`,
			ct:   "application/json",
		},
		{
			name: "stream",
			path: "/chat/completions",
			body: `{"endpoint":{"url":"%s/v1"},"model":"smart","messages":[],"stream":true}`,
			ct:   "text/event-stream",
		},
		{
			name: "responses",
			path: "/chat/responses",
			body: `{"endpoint":{"url":"%s/v1"},"model":"smart","input":"hi"}`,
			ct:   "application/json",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.ct)
				w.WriteHeader(http.StatusInternalServerError)
				if tc.ct == "text/event-stream" {
					fmt.Fprint(w, "data: {\"error\":{\"message\":\"boom\",\"type\":\"server_error\"}}\n\n")
				} else {
					fmt.Fprint(w, `{"error":{"message":"boom","type":"server_error"}}`)
				}
			}))
			defer upstream.Close()

			g := newChatTestGateway(t)
			payload := fmt.Sprintf(tc.body, upstream.URL)
			rec := httptest.NewRecorder()
			switch tc.path {
			case "/chat/models":
				g.HandleWebChatModels(rec, chatTestRequest(t, http.MethodPost, tc.path, payload))
			case "/chat/responses":
				g.HandleWebChatResponses(rec, chatTestRequest(t, http.MethodPost, tc.path, payload))
			default:
				g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, tc.path, payload))
			}

			if rec.Code != http.StatusBadGateway {
				t.Fatalf("expected an upstream 500 to become 502, got %d: %s", rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "boom") {
				t.Errorf("expected the upstream error body to remain useful, got: %s", rec.Body.String())
			}
			if rec.Header().Get(chatHeaderContextTokens) != "" {
				t.Errorf("expected no stats headers on an error response")
			}
		})
	}
}

// TestChatProxyUnreachableEndpoint covers a connection failure
// (not an HTTP error): the client gets a 502, not a hang.
func TestChatProxyUnreachableEndpoint(t *testing.T) {
	g := newChatTestGateway(t)
	// Port 1 on localhost refuses connections immediately.
	payload := `{"endpoint":{"url":"http://127.0.0.1:1/v1"},"model":"smart","messages":[]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))
	if rec.Code != 502 {
		t.Errorf("expected 502 for an unreachable endpoint, got %d", rec.Code)
	}
}

// TestChatComputeStats pins the arithmetic: prefill speed is
// context tokens over the time to first token, decode speed is
// completion tokens over the remaining time, and a non-streaming
// response (TTFT == elapsed) reports no decode speed.
func TestChatComputeStats(t *testing.T) {
	stats := chatComputeStats(100, 50, 200*time.Millisecond, 1200*time.Millisecond)
	if stats.ContextTokens != 100 || stats.TTFTMs != 200 || stats.ElapsedMs != 1200 {
		t.Errorf("unexpected base fields: %+v", stats)
	}
	if stats.PrefillTPS < 400 || stats.PrefillTPS > 600 {
		t.Errorf("expected prefill ~500 t/s (100 tok / 200ms), got %f", stats.PrefillTPS)
	}
	if stats.DecodeTPS < 40 || stats.DecodeTPS > 60 {
		t.Errorf("expected decode ~50 t/s (50 tok / 1000ms), got %f", stats.DecodeTPS)
	}

	// Non-streaming: no window to decode in.
	stats = chatComputeStats(100, 50, time.Second, time.Second)
	if stats.DecodeTPS != 0 {
		t.Errorf("expected no decode t/s when TTFT equals elapsed, got %f", stats.DecodeTPS)
	}
	if stats.PrefillTPS != 100 {
		t.Errorf("expected prefill 100 t/s, got %f", stats.PrefillTPS)
	}

	// A first token faster than the clock floor must not divide
	// by zero.
	stats = chatComputeStats(100, 50, 0, 2*time.Millisecond)
	if stats.PrefillTPS <= 0 || stats.DecodeTPS <= 0 {
		t.Errorf("expected floored durations to yield positive speeds, got %+v", stats)
	}
}

// TestEstimateChatTokens covers the fallback context estimate:
// four characters per token over string values, and a
// whole-body fallback for non-JSON.
func TestEstimateChatTokens(t *testing.T) {
	body := []byte(`{"messages":[{"role":"user","content":"hello world"}],"stream":true}`)
	// "user" (4) + "hello world" (11) = 15 chars -> 3 tokens.
	if got := estimateChatTokens(body); got != 3 {
		t.Errorf("expected 3 tokens, got %d", got)
	}
	if got := estimateChatTokens([]byte("not json at all")); got != len("not json at all")/4 {
		t.Errorf("expected the raw-length fallback, got %d", got)
	}
}

// TestChatEventParsing pins the two-grammar event parsing the
// stream scan depends on: content only from real text deltas
// (never role-only chunks), and usage from either shape.
func TestChatEventParsing(t *testing.T) {
	if got := chatEventText([]byte(`{"choices":[{"delta":{"role":"assistant"}}]}`)); got != "" {
		t.Errorf("role-only chunk must not count as content, got %q", got)
	}
	if got := chatEventText([]byte(`{"choices":[{"delta":{"content":"Hi"}}]}`)); got != "Hi" {
		t.Errorf("expected completions delta, got %q", got)
	}
	if got := chatEventText([]byte(`{"type":"response.output_text.delta","delta":"Yo"}`)); got != "Yo" {
		t.Errorf("expected responses delta, got %q", got)
	}

	u := chatEventUsage([]byte(`{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":1}}`))
	if u == nil || u.promptTokens() != 10 || u.completionTokens() != 1 {
		t.Errorf("expected completions usage, got %+v", u)
	}
	u = chatEventUsage([]byte(`{"type":"response.completed","response":{"usage":{"input_tokens":20,"output_tokens":2}}}`))
	if u == nil || u.promptTokens() != 20 || u.completionTokens() != 2 {
		t.Errorf("expected responses usage, got %+v", u)
	}
	if u := chatEventUsage([]byte(`{"choices":[{"delta":{"content":"x"}}]}`)); u != nil {
		t.Errorf("content chunk must not carry usage, got %+v", u)
	}

	// Non-streaming bodies of both shapes.
	u = chatUsageFromBody([]byte(`{"choices":[{"message":{"content":"x"}}],"usage":{"prompt_tokens":5,"completion_tokens":1}}`))
	if u == nil || u.promptTokens() != 5 {
		t.Errorf("expected completions body usage, got %+v", u)
	}
	u = chatUsageFromBody([]byte(`{"output":[{"type":"message"}],"usage":{"input_tokens":6,"output_tokens":1}}`))
	if u == nil || u.promptTokens() != 6 {
		t.Errorf("expected responses body usage, got %+v", u)
	}
}

// TestChatEventReasoningParsing pins the reasoning parsing the
// stream scan depends on: reasoning deltas count as content so a
// reasoning model's first token starts the TTFT clock, from both
// grammars and every field spelling providers use.
func TestChatEventReasoningParsing(t *testing.T) {
	cases := []struct {
		name    string
		payload string
		want    string
	}{
		{"completions reasoning_content", `{"choices":[{"delta":{"reasoning_content":"Think"}}]}`, "Think"},
		{"completions reasoning", `{"choices":[{"delta":{"reasoning":"hmm"}}]}`, "hmm"},
		{"completions reasoning_text", `{"choices":[{"delta":{"reasoning_text":"um"}}]}`, "um"},
		{"completions content without reasoning", `{"choices":[{"delta":{"content":"Hi"}}]}`, "Hi"},
		{"responses summary text delta", `{"type":"response.reasoning_summary_text.delta","delta":"step"}`, "step"},
		{"responses summary part delta", `{"type":"response.reasoning_summary_part.delta","part":{"delta":"part"}}`, "part"},
		{"responses generic reasoning delta", `{"type":"response.reasoning.delta","delta":"raw"}`, "raw"},
	}
	for _, tc := range cases {
		if got := chatEventText([]byte(tc.payload)); got != tc.want {
			t.Errorf("%s: expected %q, got %q", tc.name, tc.want, got)
		}
	}
	// .done events repeat the full summary text; they must not
	// count as content or the reasoning would be measured twice.
	if got := chatEventText([]byte(`{"type":"response.reasoning_summary_text.done","delta":"step"}`)); got != "" {
		t.Errorf("done event must not count as content, got %q", got)
	}
	// A part-added event carries no delta of its own.
	if got := chatEventText([]byte(`{"type":"response.reasoning_summary_part.added","part":{"type":"summary_text"}}`)); got != "" {
		t.Errorf("part-added event must not count as content, got %q", got)
	}
}

// TestChatSplitEndpoint covers the body split: the endpoint
// object is extracted and removed, the stream flag is read, and
// everything else stays in the forwarded fields.
func TestChatSplitEndpoint(t *testing.T) {
	fields, ep, stream, err := chatSplitEndpoint([]byte(`{"endpoint":{"url":"http://x/v1","api_key":"k"},"model":"smart","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ep == nil || ep.URL != "http://x/v1" || ep.APIKey != "k" {
		t.Errorf("unexpected endpoint ref: %+v", ep)
	}
	if !stream {
		t.Errorf("expected stream=true")
	}
	if _, ok := fields["endpoint"]; ok {
		t.Errorf("endpoint must be removed from the forwarded fields")
	}
	if string(fields["model"]) != `"smart"` {
		t.Errorf("expected model preserved, got %s", fields["model"])
	}
}

// TestWebChatModelsProxy pins the roster fetch: the endpoint
// ref's URL gets /models appended (trailing slashes tolerated),
// the API key travels as a Bearer header, and the upstream's
// status and body are passed through verbatim.
func TestWebChatModelsProxy(t *testing.T) {
	var gotAuth, gotPath string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"object":"list","data":[{"id":"smart"},{"id":"work"}]}`))
	}))
	t.Cleanup(upstream.Close)

	g := newChatTestGateway(t)
	body := fmt.Sprintf(`{"endpoint":{"url":%q,"api_key":"upstream-key"}}`, upstream.URL+"/v1/")
	rec := httptest.NewRecorder()
	g.HandleWebChatModels(rec, chatTestRequest(t, http.MethodPost, "/chat/models", body))
	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if gotPath != "/v1/models" {
		t.Errorf("expected upstream path /v1/models, got %s", gotPath)
	}
	if gotAuth != "Bearer upstream-key" {
		t.Errorf("expected bearer auth upstream, got %q", gotAuth)
	}
	if body := rec.Body.String(); !strings.Contains(body, `"smart"`) {
		t.Errorf("expected the upstream roster verbatim, got %s", body)
	}
}

// TestWebChatModelsErrors covers the failure modes: auth,
// method, malformed body, missing url, unreachable upstream
// and an upstream error status (passed through, not masked).
func TestWebChatModelsErrors(t *testing.T) {
	g := newChatTestGateway(t)

	rec := httptest.NewRecorder()
	g.HandleWebChatModels(rec, httptest.NewRequest(http.MethodPost, "/chat/models", strings.NewReader(`{}`)))
	if rec.Code != 401 {
		t.Errorf("expected 401 without a key, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	g.HandleWebChatModels(rec, chatTestRequest(t, http.MethodGet, "/chat/models", ""))
	if rec.Code != 405 {
		t.Errorf("expected 405 for GET, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	g.HandleWebChatModels(rec, chatTestRequest(t, http.MethodPost, "/chat/models", `not json`))
	if rec.Code != 400 {
		t.Errorf("expected 400 for bad json, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	g.HandleWebChatModels(rec, chatTestRequest(t, http.MethodPost, "/chat/models", `{"endpoint":{}}`))
	if rec.Code != 400 {
		t.Errorf("expected 400 for missing url, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	g.HandleWebChatModels(rec, chatTestRequest(t, http.MethodPost, "/chat/models", `{"endpoint":{"url":"http://localhost:1/v1"}}`))
	if rec.Code != 502 {
		t.Errorf("expected 502 for unreachable upstream, got %d", rec.Code)
	}

	errUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte(`{"error":"forbidden"}`))
	}))
	t.Cleanup(errUpstream.Close)
	rec = httptest.NewRecorder()
	g.HandleWebChatModels(rec, chatTestRequest(t, http.MethodPost, "/chat/models", fmt.Sprintf(`{"endpoint":{"url":%q}}`, errUpstream.URL)))
	if rec.Code != 403 {
		t.Errorf("expected upstream 403 passed through, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "forbidden") {
		t.Errorf("expected the upstream error body, got %s", rec.Body.String())
	}
}

// TestChatPageComposerControls pins the page features the
// chat UI must carry: a Stop button that cancels an
// in-flight stream through an AbortController, the
// built-in markdown renderer (the page's CSP allows no
// external scripts, so formatting cannot come from a CDN),
// and the /models roster fetch (the model list is read
// from each endpoint, never configured by hand).
func TestChatPageComposerControls(t *testing.T) {
	for _, want := range []string{
		`id="stop"`,
		"abortCtrl = new AbortController()",
		`signal: signal || (abortCtrl ? abortCtrl.signal : null)`,
		"err.name === 'AbortError'",
		"function renderMarkdown",
		"bubble.innerHTML = renderThinking(thinking, true) + renderMarkdown(full)",
		"function fetchModels",
		"function refreshModels",
		"apiUrl('/chat/models')",
		"class=\"ep-fetch\"",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
	if strings.Contains(chatHTML, "ep-models") {
		t.Errorf("the hand-edited models input must be gone; models come from /models")
	}
}

// TestChatPageThinkingUI pins the reasoning display: thinking
// is parsed from both grammars' deltas (streaming and not),
// rendered as its own collapsible block above the answer, and
// persisted with the message so a reload still shows it.
func TestChatPageThinkingUI(t *testing.T) {
	for _, want := range []string{
		"function renderThinking",
		"class=\"thinking\"",
		"delta.reasoning_content || delta.reasoning || delta.reasoning_text",
		"obj.type.indexOf('response.reasoning') === 0",
		"obj.part && obj.part.delta",
		"function extractParts",
		"item.type === 'reasoning'",
		"msg.reasoning_content || msg.reasoning || msg.reasoning_text",
		"bubble.innerHTML = renderThinking(thinking, true) + renderMarkdown(full)",
		"content: full, thinking: thinking, reasoning: reasoningItems, stats: stats",
		"appendMessage(m.role, m.content, m.stats, m.thinking)",
		"if (text) onText(text, isThinking);",
		"onText(parts.thinking, true);",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
	if strings.Contains(chatHTML, "function extractContent") {
		t.Errorf("extractContent must be replaced by extractParts (it drops reasoning)")
	}
}

// TestChatPageStreamRobustness pins the SSE client fixes:
// endpoint saves validate before mutating the endpoint, the
// delete-all button is blocked mid-stream like new-chat, an
// SSE event's data lines are joined per the spec (and the
// field-name space is optional), the TextDecoder is flushed
// when the stream ends, and a NUL marker with no stashed
// block is left as-is instead of rendering "undefined".
func TestChatPageStreamRobustness(t *testing.T) {
	for _, want := range []string{
		"dataLines.push(line.slice(5)",
		"var data = dataLines.join('\\n');",
		"buf += decoder.decode();",
		"ep.name = name || url;",
		"return v === undefined ? m : v;",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
	// send(), new-chat and delete-all are all blocked
	// while a stream is in flight (or a benchmark is
	// running).
	if got := strings.Count(chatHTML, "if (generating || benchRunning) return;"); got != 3 {
		t.Errorf("expected send/new-chat/delete-all all blocked mid-stream, found %d guards", got)
	}
}

// TestChatPageReasoningRoundTrip pins the prefix-cache
// behavior of the Responses API client: a reasoning model's
// reasoning items are captured from the completed response,
// stored with the message, and passed back ahead of the
// answer on the next turn. The Responses API expects them
// there (the model keeps its reasoning chain) and resending
// the same items every turn keeps the request prefix
// identical to the one the provider cached server-side —
// dropping them would silently turn every later turn's cache
// into a miss.
func TestChatPageReasoningRoundTrip(t *testing.T) {
	for _, want := range []string{
		// Capture the reasoning items from a completed response
		// (they carry the ids the provider assigned).
		"obj.response.output[i].type === 'reasoning'",
		// A non-streaming response carries them in output[].
		"parts.reasoning.push(item)",
		// The items are stored with the message and read back
		// out of the history.
		"reasoning: reasoningItems",
		"m.reasoning",
		// And rebuilt into the request input ahead of the
		// assistant message.
		"items.push(reasoning[i])",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
}

// TestChatPageAudit3Fixes pins the client-side robustness
// fixes: a mid-stream error keeps the answer produced so far
// (with the error appended) instead of wiping it, the
// thinking block is collapsed for any finished or historical
// message (not keyed off the global streaming flag), the
// gateway endpoint cannot be deleted, inline code spans are
// stashed before escaping (so ** and $$ inside code are not
// reformatted), marker restore loops to a fixpoint (so a
// marker nested inside a restored block recovers), and an
// error status carrying an SSE stream shows the stream's
// error message rather than the raw event text.
func TestChatPageAudit3Fixes(t *testing.T) {
	for _, want := range []string{
		// Mid-stream error: partials kept, error appended,
		// message saved.
		`<p class="stream-error">Error: ' + esc(err) + '</p>`,
		// The thinking block is explicitly collapsed for
		// finished and historical messages.
		"renderThinking(thinking, false)",
		// The gateway endpoint is not deletable.
		"ep.id === 'self'",
		// Inline code spans are stashed before escaping.
		"keep('<code>' + esc(code)",
		// Marker restore repeats until no marker is left.
		"} while (s !== prev);",
		// An error status can carry an SSE stream; the real
		// error message is extracted from its data line.
		"var m = msg.match(/data:[ \\t]*(\\{[\\s\\S]*\\})/);",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
}

// TestChatProxyStreamLongLines pins the stream
// scanner's line cap: a single SSE line larger
// than a megabyte (the Responses API's
// response.completed event carries a whole
// output in one line, and providers embed
// multi-MB base64 parts in a single delta) is
// forwarded whole, and the final usage chunk
// after it is still captured for the stats
// event. A smaller cap would truncate the
// stream mid-line and lose the usage.
func TestChatProxyStreamLongLines(t *testing.T) {
	big := strings.Repeat("x", 2<<20)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"%s\"}}]}\n\n", big)
		fmt.Fprintf(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":3}}\n\n")
		w.(http.Flusher).Flush()
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	body := `{"endpoint":{"url":"` + upstream.URL + `"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := httptest.NewRecorder()
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", body))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	out := rec.Body.String()
	if !strings.Contains(out, big) {
		t.Errorf("the 2 MiB SSE line was not forwarded whole")
	}
	if !strings.Contains(out, "event: airouter.stats") {
		t.Fatalf("no stats event appended; stream tail: %.200s", out[len(out)-200:])
	}
	if !strings.Contains(out, "\"context_tokens\":7") {
		t.Errorf("usage was not captured from the chunk after the long line")
	}
}

// TestChatPageAudit4Fixes pins the audit #4
// client fixes: display math is not escaped a
// second time (the text is escaped before the
// math pass, so escaping again would render
// the entities literally), the response body
// reader is released when a stream fails (an
// error event throws out of handleSSE), and a
// chat id repaired at load is persisted.
func TestChatPageAudit4Fixes(t *testing.T) {
	for _, want := range []string{
		// Display math: the already-escaped text
		// is inserted as-is.
		"' + tex.replace(/\\s+/g, ' ').trim() + '</span>'",
		// The reader is cancelled when the stream
		// fails.
		"reader.cancel();",
		// A repaired chat id is persisted.
		"if (chatIdsRepaired) save(LS_CHATS, chats);",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
	// The display-math pass must not escape a
	// second time.
	if strings.Contains(chatHTML, "esc(tex.replace") {
		t.Errorf("display math is escaped twice: entities would render literally")
	}
}

// TestChatPageBenchmarkUI pins the in-chat
// benchmark: it measures the selected model at
// the four context depths through the same
// chat proxy (so the gateway's own
// measurements are the numbers shown), caps
// the completion so decode speed is
// comparable across depths, runs the depths
// sequentially under their own abort
// controller, and a failing depth shows its
// error and lets the run continue.
func TestChatPageBenchmarkUI(t *testing.T) {
	for _, want := range []string{
		`id="benchmark"`,
		"var BENCH_DEPTHS = [512, 4096, 16384, 65536];",
		"var BENCH_MAX_TOKENS = 256;",
		"function benchPrompt",
		// Distinct prompt per concurrent request: identical
		// prompts would share one content-derived session and
		// could be served from an upstream cache artifact, so
		// the numbers would describe the cache, not the model.
		"benchPrompt(depth, runNonce + '-' + depthIdx + '-' + i)",
		"function runBenchmark",
		"function benchWindowLabel",
		"$('bench-window-val').textContent = benchWindowLabel();",
		// Concurrency is per depth: one request per depth is
		// launched in a loop, and the depth's result is written
		// only once every request in the batch has settled.
		"concurrent requests per depth",
		"function renderBatch()",
		"if (settled < benchConcurrency) return;",
		"renderBatch();",
		"payload.max_tokens = BENCH_MAX_TOKENS;",
		"payload.max_output_tokens = BENCH_MAX_TOKENS;",
		"benchAbortCtrl = new AbortController();",
		"signal: signal || (abortCtrl ? abortCtrl.signal : null)",
		"className = 'bench-table';",
		"$('benchmark').onclick = runBenchmark;",
		"if (generating || benchRunning) return;",
		"while (row.cells.length > 1) row.deleteCell(1);",
		"bad.colSpan = 4;",
		// Concurrency slider (1..32).
		`id="bench-concurrency-input"`,
		`min="1"`,
		`max="32"`,
		`id="bench-concurrency-val"`,
		// Context window slider (4 positions).
		`id="bench-window-input"`,
		`min="1"`,
		`max="4"`,
		`id="bench-window-val"`,
		"var BENCH_WINDOWS = [",
		"var benchWindow = 0;",
		// A dedicated stop button that can abort a run at any time.
		`id="bench-stop"`,
		"function stopBenchmark",
		"$('bench-stop').onclick = stopBenchmark;",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
	// The benchmark must measure both directions:
	// a depth row records the real context size
	// plus ttft, prefill and decode.
	if strings.Contains(chatHTML, "function runBenchmark") && !strings.Contains(chatHTML, "s.prefill_tokens_per_sec") {
		t.Errorf("benchmark rows do not record prefill speed")
	}
	if strings.Contains(chatHTML, "function runBenchmark") && !strings.Contains(chatHTML, "s.decode_tokens_per_sec") {
		t.Errorf("benchmark rows do not record decode speed")
	}
	// The aggregate is total tokens / total batch wall time,
	// not mean(per-request rate) x N: the number must be
	// right whether the server runs the batch in parallel
	// or serializes it.
	if strings.Contains(chatHTML, "function runBenchmark") && !strings.Contains(chatHTML, "totalContext / (maxTtft / 1000)") {
		t.Errorf("benchmark prefill aggregate must divide total context tokens by the batch's max TTFT")
	}
	if strings.Contains(chatHTML, "function runBenchmark") && strings.Contains(chatHTML, "prefill * (benchConcurrency > 1 ? benchConcurrency : 1)") {
		t.Errorf("benchmark still multiplies the mean prefill rate by concurrency; that is wrong under serialization")
	}
	if strings.Contains(chatHTML, "function runBenchmark") && !strings.Contains(chatHTML, "totalOutput += (ss.output_tokens || 0);") {
		t.Errorf("benchmark decode aggregate must sum output tokens before dividing by the decode wall time")
	}
}

// TestChatPageBenchmarkDomain pins the benchmark's
// text-domain dropdown: the in-chat benchmark can be
// fed mixed filler (the pre-existing default),
// structured code, or creative prose, and the choice
// is persisted with the other benchmark UI state and
// recorded in the downloaded report. The prompt must
// carry the per-request nonce in every domain: identical
// prompts would share one content-derived session and
// could be served from an upstream cache artifact.
func TestChatPageBenchmarkDomain(t *testing.T) {
	for _, want := range []string{
		`id="bench-domain-input"`,
		`value="mixed"`,
		`value="code"`,
		`value="prose"`,
		"Mixed",
		"Structured Code",
		"Creative Prose",
		"var benchDomain = 'mixed';",
		"var BENCH_CODE_PARAGRAPHS = [",
		"var BENCH_PROSE_PARAGRAPHS = [",
		"function benchPrompt",
		// The nonce is prepended before any domain-specific filler,
		// so no domain sends an identical prompt for two runs.
		"var s = 'bench-' + (nonce || '');",
		"benchDomain === 'code'",
		"benchDomain === 'prose'",
		"ui.benchDomain = benchDomain;",
		"ui.benchDomain === 'mixed'",
		"domain: benchDomain,",
		"**Domain:**",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
}

// TestChatPageScriptParses proves the embedded <script>
// block is syntactically valid JavaScript: a comment
// swallowing a declaration left the whole page dead with
// no suite failure, because nothing executed the JS.
// Uses node when available; skips otherwise.
func TestChatPageScriptParses(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not available; skipping JS syntax check")
	}
	const open = "<script>\n"
	start := strings.Index(chatHTML, open)
	if start < 0 {
		t.Fatal("chatHTML has no <script> block")
	}
	start += len(open)
	end := strings.Index(chatHTML[start:], "\n</script>")
	if end < 0 {
		t.Fatal("chatHTML <script> block is not terminated")
	}
	f := filepath.Join(t.TempDir(), "chat.js")
	if err := os.WriteFile(f, []byte(chatHTML[start:start+end]), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(node, "--check", f).CombinedOutput(); err != nil {
		t.Fatalf("embedded script does not parse: %v\n%s", err, out)
	}
}

// nonFlusherResponseWriter wraps an http.ResponseWriter and intentionally omits
// http.Flusher so we can test that streaming requests degrade gracefully rather
// than returning 503.
type nonFlusherResponseWriter struct {
	http.ResponseWriter
	header http.Header
	code   int
	buf    bytes.Buffer
}

func (w *nonFlusherResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *nonFlusherResponseWriter) WriteHeader(statusCode int) {
	w.code = statusCode
}

func (w *nonFlusherResponseWriter) Write(p []byte) (int, error) {
	return w.buf.Write(p)
}

func TestChatProxyStreamingUnsupportedDegradesToSynthesized200(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"hello non-flusher"}}],"usage":{"prompt_tokens":10,"completion_tokens":2}}`))
	}))
	defer upstream.Close()

	g := newChatTestGateway(t)
	payload := `{"endpoint":{"url":"` + upstream.URL + `/v1"},"model":"smart","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	rec := &nonFlusherResponseWriter{code: 200}
	g.HandleWebChatCompletions(rec, chatTestRequest(t, http.MethodPost, "/chat/completions", payload))

	if rec.code != 200 {
		t.Fatalf("expected status 200, got %d", rec.code)
	}
	body := rec.buf.String()
	if !strings.Contains(body, "hello non-flusher") {
		t.Errorf("expected synthesized stream content, got: %s", body)
	}
	if !strings.Contains(body, chatStatsEvent) {
		t.Errorf("expected stats event appended")
	}
}

// TestChatPageBenchmarkPersistsInChatHistory pins that a benchmark
// run survives a reload.
//
// The benchmark used to be drawn into a transient DOM bubble that was
// never written to the chat history, so the measurements were gone the
// moment the page was reloaded: the user ran a benchmark, read the
// table, and found nothing left to compare against.
//
// The fix stores the run as a special message entry (kind:
// 'benchmark') in the chat that started it. Three things have to hold
// for that to work, and each is pinned here:
//
//  1. the entry is written into the chat's messages and the chats are
//     saved to localStorage, so it survives the reload;
//  2. renderMessages recognises the entry and renders it back, so the
//     reloaded page shows the table again;
//  3. the entry is NOT sent to the model on the next turn. It is a
//     measurement record, not a turn in the conversation, and sending
//     it would put a table of numbers into the context window.
//
// This is a string pin over the page's script, like the rest of the
// chat-page tests: the script is not executed by the Go suite. The
// behavioural counterpart is scripts/smoke_chat.sh, which runs the page's
// own JavaScript under node against the real gateway and asserts these
// three contracts end to end, the reload included.
func TestChatPageBenchmarkPersistsInChatHistory(t *testing.T) {
	for _, want := range []string{
		// (1) The run is written into the chat that started it and
		// the chats are persisted.
		"function benchSave(stopped)",
		"benchChat.messages.push({ kind: 'benchmark', benchmark: benchResult });",
		"save(LS_CHATS, chats);",
		// benchFinishNote is the single exit point of a run, so it
		// is where the save must hang off.
		"benchSave(stopped);",
		// (2) The reloaded page renders the stored entry back.
		"function appendBenchmarkMessage(result)",
		"if (m.kind === 'benchmark') {",
		"appendBenchmarkMessage(m.benchmark);",
		// (3) The entry is filtered out of the next request.
		"if (m.kind === 'benchmark') return;",
		"chat.messages.filter(function (m) { return m.kind !== 'benchmark'; })",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
	// A run that measured nothing must not leave an empty record
	// behind: the history would show a benchmark table with no
	// numbers in it.
	if !strings.Contains(chatHTML, "if (measured.length) {") {
		t.Errorf("an empty benchmark run is stored in the chat history")
	}
	// The stored record keeps one row per depth, in depth order, so
	// the table rebuilt after a reload has the same shape as the one
	// the run drew live.
	for _, want := range []string{
		"rows: depths.map(function (depth) { return { depth: depth, state: 'pending' }; })",
		"benchStoreRow(depthIdx, {",
		"state: 'ok',",
		"state: 'error',",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
}

// TestChatPageBenchmarkLiveRerender pins that a running benchmark's
// live bubble survives chat switches: the bubble is appended live (not
// stored until finish), so renderMessages() must re-attach the active
// benchmark wrapper when the user returns to the benchmark's chat.
//
// The re-attached node must be the outer .msg.assistant row, not the
// .msg-col returned by appendMessage: the bubble background and layout
// selectors (.msg.assistant .bubble, .msg-col) hang off that ancestor,
// and re-appending .msg-col alone made the box reappear unstyled
// (background/borders lost).
func TestChatPageBenchmarkLiveRerender(t *testing.T) {
	for _, want := range []string{
		"var benchWrap = null;",
		"benchWrap = col.closest('.msg') || col;",
		"benchWrap = null;",
		"if (benchRunning && benchWrap && benchChat && currentChatId === benchChat.id) {",
		"box.appendChild(benchWrap);",
		// The styling ancestor the outer wrapper preserves.
		".msg.assistant .bubble {",
		".msg-col {",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
}

// TestChatPageBenchmarkDownload pins the benchmark download: once all
// four context depths have completed (not stopped), the benchmark box
// offers a download that produces a properly formatted markdown report
// with the model, depths, status and a result table.
func TestChatPageBenchmarkDownload(t *testing.T) {
	for _, want := range []string{
		"function benchMarkdown(result)",
		"function benchDownload(result)",
		"function benchDownloadName(result)",
		"function benchAddDownload(bubble, result)",
		"Download results",
		"benchmark-",
		".md",
		// The filename carries the concurrency so runs at different
		// parallelism download as distinct files instead of colliding
		// on benchmark-<model>.md.
		"-concurrency-",
		"'benchmark-' + model + '-concurrency-' + concurrency + '.md'",
		"text/markdown;charset=utf-8",
		"| Depth | Context (tokens) | TTFT | Prefill | Decode |",
		"|------:|-----------------:|-----:|--------:|-------:|",
		"benchAddDownload(bubble, result);",
		"benchAddDownload(benchBubble, benchResult);",
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
	// Download is only offered for a completed run, not a stopped one.
	if !strings.Contains(chatHTML, "if (!bubble || !result || result.stopped) return;") {
		t.Errorf("download must not be offered for a stopped benchmark")
	}
	// Download is only offered once every depth is measured (ok/error), not mid-run.
	if !strings.Contains(chatHTML, "if (!r || (r.state !== 'ok' && r.state !== 'error')) { complete = false; break; }") {
		t.Errorf("download must wait until all benchmark depths are completed")
	}
}

// ---- local endpoint discovery ----

func discoverTestPort(t *testing.T, rawURL string) int {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse server URL %q: %v", rawURL, err)
	}
	p, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("parse port from %q: %v", rawURL, err)
	}
	return p
}

// TestDiscoverParseProcListeningPorts pins the /proc/net/tcp[6] decoder:
// only LISTEN (0A) rows yield a port, the hex host:port field is parsed,
// and malformed/header input is skipped without a panic.
func TestDiscoverParseProcListeningPorts(t *testing.T) {
	const tcp = `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1F90 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 12345 1 0000000000000000 100 0 0 10 0
   1: 00000000:2328 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 12346 1 0000000000000000 100 0 0 10 0
   2: 0100007F:1F91 00000000:0000 01 00000000:00000000 00:00000000 00000000  1000        0 12347 1 0000000000000000 100 0 0 10 0
`
	got := map[int]bool{}
	for _, p := range parseProcListeningPorts(strings.NewReader(tcp)) {
		got[p] = true
	}
	// 0x1F90 = 8080, 0x2328 = 9000; the ESTABLISHED (01) row is skipped.
	if !got[8080] || !got[9000] {
		t.Errorf("expected listening ports 8080 and 9000, got %v", got)
	}
	if got[8081] {
		t.Errorf("a non-LISTEN state row must be skipped, got %v", got)
	}

	const tcp6 = `   0: 00000000000000000000000000000000:2CAA 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 23456 1 0000000000000000 100 0 0 10 0
`
	found11434 := false
	for _, p := range parseProcListeningPorts(strings.NewReader(tcp6)) {
		if p == 11434 { // 0x2CAA
			found11434 = true
		}
	}
	if !found11434 {
		t.Errorf("expected tcp6 listening port 11434")
	}

	if p := parseProcListeningPorts(strings.NewReader("sl local_address st\n\n   \n")); len(p) != 0 {
		t.Errorf("malformed input should yield no ports, got %v", p)
	}
}

// TestDiscoverParseModels pins lenient OpenAI model-list parsing and the
// rejection of HTML / unrelated JSON / garbage.
func TestDiscoverParseModels(t *testing.T) {
	cases := []struct {
		name string
		body string
		ok   bool
		ids  []string
	}{
		{"openai object", `{"object":"list","data":[{"id":"a"},{"id":"b"}]}`, true, []string{"a", "b"}},
		{"object string data", `{"data":["x","y"]}`, true, []string{"x", "y"}},
		{"bare array objects", `[{"id":"m1"}]`, true, []string{"m1"}},
		{"bare array strings", `["s1","s2"]`, true, []string{"s1", "s2"}},
		{"empty data", `{"object":"list","data":[]}`, true, []string{}},
		{"html", `<!DOCTYPE html><html><body>not json</body></html>`, false, nil},
		{"unrelated object", `{"status":"ok","version":"1.0"}`, false, nil},
		{"invalid json", `not json`, false, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ids, ok := parseDiscoveredModels([]byte(tc.body))
			if ok != tc.ok {
				t.Fatalf("ok = %v, want %v (ids=%v)", ok, tc.ok, ids)
			}
			if !tc.ok {
				return
			}
			if len(ids) != len(tc.ids) {
				t.Fatalf("ids = %v, want %v", ids, tc.ids)
			}
			for i := range tc.ids {
				if ids[i] != tc.ids[i] {
					t.Errorf("ids[%d] = %q, want %q (all=%v)", i, ids[i], tc.ids[i], ids)
				}
			}
		})
	}
}

// TestDiscoverSelfPort pins loopback self-port detection so a same-host
// scan does not probe the gateway itself, while remote Host values yield
// no exclusion (the gateway's own auth 401 handles that case).
func TestDiscoverSelfPort(t *testing.T) {
	cases := []struct {
		host string
		want int
	}{
		{"127.0.0.1:9090", 9090},
		{"localhost:8080", 8080},
		{"[::1]:9090", 9090},
		{":9090", 9090},
		{"example.com:9090", 0},
		{"example.com", 0},
		{"127.0.0.1", 0},
		{"", 0},
		{"127.0.0.1:0", 0},
		{"127.0.0.1:99999", 0},
	}
	for _, tc := range cases {
		if got := discoverSelfPort(tc.host); got != tc.want {
			t.Errorf("discoverSelfPort(%q) = %d, want %d", tc.host, got, tc.want)
		}
	}
}

// TestDiscoverLocalEndpointsProbe exercises the probe against real
// loopback httptest servers: an OpenAI /v1 server is found with its base
// and models, a root-mounted /models server falls back to the root base,
// HTML and 401 servers are skipped, and the excluded (self) port is never
// probed.
func TestDiscoverLocalEndpointsProbe(t *testing.T) {
	openai := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"llama-3.1-8b"},{"id":"qwen2.5-7b"}]}`))
	}))
	defer openai.Close()

	root := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/models" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"id":"root-model"}]`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer root.Close()

	htmlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<!DOCTYPE html><html><body>app</body></html>`))
	}))
	defer htmlSrv.Close()

	secured := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
	}))
	defer secured.Close()

	openaiPort := discoverTestPort(t, openai.URL)
	rootPort := discoverTestPort(t, root.URL)
	htmlPort := discoverTestPort(t, htmlSrv.URL)
	securedPort := discoverTestPort(t, secured.URL)

	found := discoverLocalEndpoints(context.Background(),
		[]int{openaiPort, rootPort, htmlPort, securedPort}, 0)

	byPort := map[int]discoveredEndpoint{}
	for _, ep := range found {
		byPort[ep.Port] = ep
	}

	ep, ok := byPort[openaiPort]
	if !ok {
		t.Fatalf("expected OpenAI server on port %d to be discovered; got %+v", openaiPort, found)
	}
	if !strings.HasSuffix(ep.URL, "/v1") {
		t.Errorf("expected /v1 base URL, got %q", ep.URL)
	}
	if len(ep.Models) != 2 || ep.Models[0] != "llama-3.1-8b" || ep.Models[1] != "qwen2.5-7b" {
		t.Errorf("unexpected models: %v", ep.Models)
	}
	if ep.Name == "" {
		t.Errorf("expected a suggested name")
	}

	rootEP, ok := byPort[rootPort]
	if !ok {
		t.Fatalf("expected root-mounted server on port %d to be discovered; got %+v", rootPort, found)
	}
	if strings.HasSuffix(rootEP.URL, "/v1") {
		t.Errorf("root-mounted server should use the root base, got %q", rootEP.URL)
	}
	if len(rootEP.Models) != 1 || rootEP.Models[0] != "root-model" {
		t.Errorf("unexpected root models: %v", rootEP.Models)
	}

	if _, ok := byPort[htmlPort]; ok {
		t.Errorf("an HTML fallback must not be discovered as an OpenAI endpoint")
	}
	if _, ok := byPort[securedPort]; ok {
		t.Errorf("a 401 server must not be auto-discovered (its key is unknown)")
	}

	if excluded := discoverLocalEndpoints(context.Background(), []int{openaiPort}, openaiPort); len(excluded) != 0 {
		t.Errorf("expected the excluded (self) port to be skipped, got %+v", excluded)
	}
}

// TestWebChatDiscoverHandler pins auth, method, and the authenticated
// success shape. The port set is injected so the handler is hermetic and
// does not scan the real host.
func TestWebChatDiscoverHandler(t *testing.T) {
	g := newChatTestGateway(t)

	rec := httptest.NewRecorder()
	g.HandleWebChatDiscover(rec, httptest.NewRequest(http.MethodPost, "/chat/discover", strings.NewReader(`{}`)))
	if rec.Code != 401 {
		t.Errorf("expected 401 without a key, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	g.HandleWebChatDiscover(rec, chatTestRequest(t, http.MethodGet, "/chat/discover", ""))
	if rec.Code != 405 {
		t.Errorf("expected 405 for GET, got %d", rec.Code)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"local-model-1"}]}`))
	}))
	defer srv.Close()
	port := discoverTestPort(t, srv.URL)
	g.discoverPorts = func() []int { return []int{port} }

	rec = httptest.NewRecorder()
	g.HandleWebChatDiscover(rec, chatTestRequest(t, http.MethodPost, "/chat/discover", `{}`))
	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp discoverResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("response is not valid JSON: %v (%s)", err, rec.Body.String())
	}
	if len(resp.Discovered) != 1 {
		t.Fatalf("expected 1 discovered endpoint, got %+v", resp.Discovered)
	}
	d := resp.Discovered[0]
	if d.Port != port || !strings.Contains(d.URL, "127.0.0.1") {
		t.Errorf("unexpected discovered endpoint: %+v", d)
	}
	if len(d.Models) != 1 || d.Models[0] != "local-model-1" {
		t.Errorf("unexpected models: %v", d.Models)
	}
	if resp.ScannedPorts != 1 {
		t.Errorf("expected scanned_ports=1, got %d", resp.ScannedPorts)
	}
}

// TestWebChatCheckLiveness verifies the batch liveness endpoint: a 200
// /models response is live, a transport failure is inactive, and the
// results come back in request order with the right URLs.
func TestWebChatCheckLiveness(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			t.Errorf("expected /v1/models, got %s", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer k" {
			t.Errorf("expected bearer auth, got %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"object":"list","data":[{"id":"m"}]}`))
	}))
	t.Cleanup(upstream.Close)

	g := newChatTestGateway(t)
	body := fmt.Sprintf(`{"endpoints":[{"url":%q,"api_key":"k"},{"url":"http://127.0.0.1:1/v1","api_key":""}]}`,
		upstream.URL+"/v1/")
	rec := httptest.NewRecorder()
	g.HandleWebChatCheck(rec, chatTestRequest(t, http.MethodPost, "/chat/check", body))
	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp chatCheckResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Results) != 2 {
		t.Fatalf("expected 2 results, got %d: %+v", len(resp.Results), resp)
	}
	if !resp.Results[0].Live || resp.Results[0].Status != 200 {
		t.Errorf("expected live 200 for reachable endpoint, got %+v", resp.Results[0])
	}
	if resp.Results[0].URL != upstream.URL+"/v1/" {
		t.Errorf("expected URL echoed, got %q", resp.Results[0].URL)
	}
	if resp.Results[1].Live {
		t.Errorf("expected unreachable endpoint to be inactive, got %+v", resp.Results[1])
	}
}

// TestWebChatCheckErrors covers auth, method, and malformed body.
func TestWebChatCheckErrors(t *testing.T) {
	g := newChatTestGateway(t)

	rec := httptest.NewRecorder()
	g.HandleWebChatCheck(rec, httptest.NewRequest(http.MethodPost, "/chat/check", strings.NewReader(`{}`)))
	if rec.Code != 401 {
		t.Errorf("expected 401 without key, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	g.HandleWebChatCheck(rec, chatTestRequest(t, http.MethodGet, "/chat/check", ""))
	if rec.Code != 405 {
		t.Errorf("expected 405 for GET, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	g.HandleWebChatCheck(rec, chatTestRequest(t, http.MethodPost, "/chat/check", `not json`))
	if rec.Code != 400 {
		t.Errorf("expected 400 for bad json, got %d", rec.Code)
	}
}

// TestWebChatCheckEmptyEndpoint marks an entry with no URL as inactive.
func TestWebChatCheckEmptyEndpoint(t *testing.T) {
	g := newChatTestGateway(t)
	rec := httptest.NewRecorder()
	g.HandleWebChatCheck(rec, chatTestRequest(t, http.MethodPost, "/chat/check", `{"endpoints":[{"url":"","api_key":""}]}`))
	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp chatCheckResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].Live {
		t.Errorf("expected one inactive result, got %+v", resp)
	}
}

// TestChatPageEndpointLivenessUI pins the liveness UX: the popup and the
// dropdown render live endpoints with a green dot, gray inactive ones,
// and sort live-first. The probe goes through /chat/check.
func TestChatPageEndpointLivenessUI(t *testing.T) {
	for _, want := range []string{
		`function checkAllEndpoints`,
		`apiUrl('/chat/check')`,
		`function endpointKey`,
		`liveMap`,
		`class="live-dot"`,
		`class="ep-inactive"`,
		`ep-status-live`,
		`var nameDot = live === true ? '<span class="live-dot" title="Live"></span>' : '';`,
		`'<label>Name</label><div class="ep-name-row">' + nameDot + '<input type="text" class="' + nameClass + '" value="' + esc(ep.name) + '"></div>'`,
		`checkAllEndpoints(function () { renderEndpoints(); renderSettings(); });`,
		`if ($('modal-backdrop').style.display !== 'none') renderSettings();`,
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing %q", want)
		}
	}
	// Sorting: live-first comparator present.
	for _, want := range []string{
		`var order = endpoints.slice().sort(function (a, b) {`,
		`return la ? -1 : 1;`,
	} {
		if !strings.Contains(chatHTML, want) {
			t.Errorf("chatHTML missing sort %q", want)
		}
	}
}
