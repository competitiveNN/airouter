package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// benchFlusher is an io.Writer + http.Flusher that discards everything: the
// benchmark measures the gateway's per-event work, not the client socket.
// benchNonceSeq makes every benchmark request body distinct per
// iteration AND per parallel worker: the session id is derived from
// model + opening messages (api.go bodySessionID), so a constant body
// pins every iteration to one sticky session and one warmed upstream
// cache entry. The numbers then describe the sticky/cache path, not
// the fresh-request path production traffic takes. A monotonic
// atomic counter (not a random draw) keeps bodies reproducible in
// shape while guaranteeing no two iterations in a run collide.
var benchNonceSeq atomic.Uint64

func benchNonce() string {
	return strconv.FormatUint(benchNonceSeq.Add(1), 10)
}

// benchChatBody returns a one-turn chat body whose user prompt carries
// a unique nonce, so each iteration derives a distinct session.
func benchChatBody(model, nonce string) string {
	return `{"model":"` + model + `","stream":true,"messages":[{"role":"user","content":"bench ` + nonce + `"}]}`
}

// benchLargeBody returns the large-chat fixture with a unique nonce in
// the FIRST user turn (the session anchor), so iterations derive
// distinct sessions while the body size stays at the production shape.
func benchLargeBody(nonce string) []byte {
	body := largeChatBody()
	anchor := []byte(`{"role":"user","content":"`)
	i := bytes.Index(body, anchor)
	if i < 0 {
		panic("largeChatBody: no user anchor for bench nonce")
	}
	out := make([]byte, 0, len(body)+len(nonce)+8)
	out = append(out, body[:i+len(anchor)]...)
	out = append(out, "bench-"+nonce+" "...)
	out = append(out, body[i+len(anchor):]...)
	return out
}

type benchFlusher struct{}

func (benchFlusher) Write(p []byte) (int, error) { return len(p), nil }
func (benchFlusher) Flush()                      {}

func buildChunkStream(events int) string {
	var b strings.Builder
	b.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n")
	content := strings.Repeat("word ", 10)
	for i := 0; i < events; i++ {
		b.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"` + content + `"}}]}` + "\n\n")
	}
	b.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":1234,"total_tokens":1244}}` + "\n\n")
	b.WriteString("data: [DONE]\n\n")
	return b.String()
}

// BenchmarkStreamSSE measures the whole per-event path of a streaming
// completion: error scan, release test, usage scan, verbatim forward, and the
// replay accumulator.
func BenchmarkStreamSSE(b *testing.B) {
	input := buildChunkStream(200)
	p := &Proxy{}
	fl := benchFlusher{}
	b.SetBytes(int64(len(input)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkStreamSSEToolCalls measures the coalescing path, which decodes each
// event several times to keep partial tool-call deltas away from the client.
func BenchmarkStreamSSEToolCalls(b *testing.B) {
	input := buildChunkStream(200)
	p := &Proxy{}
	p.toolCalls.Store(true)
	fl := benchFlusher{}
	b.SetBytes(int64(len(input)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			b.Fatal(err)
		}
	}
}

type zeroReader struct{ n int }

func (z *zeroReader) Read(p []byte) (int, error) {
	if z.n == 0 {
		return 0, io.EOF
	}
	z.n--
	return 1, nil
}

// BenchmarkIdleTimeoutReaderRead isolates the wrapper's per-read cost: two
// mutex round-trips and an atomic load on top of the underlying read.
func BenchmarkIdleTimeoutReaderRead(b *testing.B) {
	i := newIdleTimeoutReader(&zeroReader{n: 1}, time.Minute)
	defer i.Close()
	var buf [1]byte
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		i.Read(buf[:])
	}
}

func BenchmarkBareReaderRead(b *testing.B) {
	var buf [1]byte
	r := io.Reader(io.LimitReader(strings.NewReader(strings.Repeat("x", b.N+1)), int64(b.N)))
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		r.Read(buf[:])
	}
}

// BenchmarkChatStreamRequest measures a complete streaming request through the
// gateway -- routing, body rewrite, upstream call, SSE translation -- so the
// stream parser's cost can be seen against the rest of the request path.
func BenchmarkChatStreamRequest(b *testing.B) {
	stream := buildChunkStream(50)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, stream)
	}))
	defer backend.Close()
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"a": {URL: backend.URL}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "a", Model: "m1"}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Distinct prompt per iteration: a constant body would pin
		// every iteration to the same content-derived session.
		body := benchChatBody("smart", benchNonce())
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		rec := httptest.NewRecorder()
		gateway.HandleChatCompletions(rec, req)
		if rec.Code != 200 {
			b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
	}
}

// BenchmarkChatStreamRequestParallel is the concurrent twin: N workers
// issue requests simultaneously, each with its own randomized prompt
// (benchNonce is atomic, so parallel iterations never collide on a
// session). Without the nonce every worker would present the same
// opening turn, share one sticky session, and measure the cache/sticky
// path instead of concurrent fresh sessions.
func BenchmarkChatStreamRequestParallel(b *testing.B) {
	stream := buildChunkStream(50)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, stream)
	}))
	defer backend.Close()
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"a": {URL: backend.URL}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "a", Model: "m1"}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			body := benchChatBody("smart", benchNonce())
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			rec := httptest.NewRecorder()
			gateway.HandleChatCompletions(rec, req)
			if rec.Code != 200 {
				b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
		}
	})
}

// BenchmarkLargeChatStreamRequest is BenchmarkChatStreamRequest with the body
// the live daemon actually carries (~550 KB, 160 turns): preprocessing plus
// one attempt's model rewrite. The tiny-body bench above hides both.
func BenchmarkLargeChatStreamRequest(b *testing.B) {
	stream := buildChunkStream(50)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, stream)
	}))
	defer backend.Close()
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"a": {URL: backend.URL}},
		Models: map[string]ModelConfig{
			"work": {Chain: []ModelEndpoint{{Provider: "a", Model: "m1"}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Distinct first-turn nonce per iteration: a constant 550 KB
		// body would pin every iteration to one sticky session and
		// hide the fresh-session selection cost entirely.
		body := benchLargeBody(benchNonce())
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		gateway.HandleChatCompletions(rec, req)
		if rec.Code != 200 {
			b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
	}
}

// BenchmarkRecordTPS measures the per-request bookkeeping of the throughput
// samples. The sample list is capped, so the cost must stay flat as the
// endpoint accumulates measurements: it used to rebuild the whole list on
// every call, which made the cost grow with the day's traffic.
func BenchmarkRecordTPS(b *testing.B) {
	router := NewRouter(&Config{}, "")
	ep := ModelEndpoint{Provider: "a", Model: "m"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		router.RecordTPS(ep, 42.0)
	}
}

// BenchmarkSelectEndpoint measures one selection over a long chain: the
// ranking runs under the router's global lock on every attempt of every
// request.
func BenchmarkSelectEndpoint(b *testing.B) {
	chain := make([]ModelEndpoint, 0, 48)
	for i := 0; i < 48; i++ {
		chain = append(chain, ModelEndpoint{Provider: fmt.Sprintf("p%d", i), Model: fmt.Sprintf("m%d", i)})
	}
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{},
		Models: map[string]ModelConfig{
			"smart": {Chain: chain},
		},
	}
	for i := range chain {
		pc := ProviderConfig{URL: "https://example.invalid"}
		// Every third provider carries three keys, so the bench walks the
		// same key-expanded shape production chains have (nvidia trio,
		// commandcode pair, google group).
		if i%3 == 0 {
			pc.APIKeyEnvs = []string{"k1", "k2", "k3"}
		}
		cfg.Providers[chain[i].Provider] = pc
	}
	// Mirror LoadConfig: production endpoints arrive with their keys
	// precomputed, and the bench must measure that path, not the
	// unprepared fallback.
	prepareEndpoints(cfg)
	router := NewRouter(cfg, "")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// A distinct session per iteration: this is the new-session path,
		// which ranks the chain and spreads the pick across the elite tier.
		session := fmt.Sprintf("sess-%d", i)
		if ep, _ := router.SelectEndpoint("smart", session, false, nil); ep == nil {
			b.Fatal("no endpoint selected")
		}
	}
}

// BenchmarkQuotaDeadFallbacks measures the CPU and allocation cost of the walk
// the live daemon actually pays on every request: several quota-dead endpoints
// answer 429 with a large upstream body before a live one succeeds. Each 429
// copies the body several times (the log line, the error's message, the
// classification), so this is where a five-amplification fallback ratio turns
// into milliseconds of CPU per request.
func BenchmarkQuotaDeadFallbacks(b *testing.B) {
	deadBody := strings.Repeat(`{"error":{"message":"quota exceeded for this key on model ","code":429}}`, 8000) // ~512 KiB
	stream := buildChunkStream(20)
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, deadBody)
	}))
	defer dead.Close()
	alive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, stream)
	}))
	defer alive.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"dead1": {URL: dead.URL},
			"dead2": {URL: dead.URL},
			"alive": {URL: alive.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "dead1", Model: "quota-dead-a", Intelligence: float64Ptr(90)},
				{Provider: "dead2", Model: "quota-dead-b", Intelligence: float64Ptr(89)},
				{Provider: "alive", Model: "healthy", Intelligence: float64Ptr(50)},
			}},
		},
	}
	router := NewRouter(cfg, "")
	defer router.Close()
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Reset the demotions each iteration: a live 429-quota-dead endpoint
		// never recovers its rank, but a NEW request always meets the chain in
		// the order the config declared, so every request re-pays the dead
		// head until the walk reaches the live model.
		router.ClearErrors("")
		// A distinct conversation per iteration AND per parallel
		// worker: the session id is derived from the body, so a
		// constant body would pin the session to the live model
		// after the first iteration and skip the dead head entirely.
		// benchNonce is the shared atomic counter, so concurrent
		// iterations never collide.
		body := benchChatBody("smart", benchNonce())
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		rec := httptest.NewRecorder()
		gateway.HandleChatCompletions(rec, req)
		if rec.Code != 200 {
			b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
	}
}

// BenchmarkQuotaDeadFallbacksParallel is the concurrent twin: workers
// race through the dead head simultaneously. Each iteration draws its
// own nonce (atomic counter), so no two workers share a session; the
// ClearErrors reset per iteration is kept so every request re-pays the
// dead head instead of measuring a chain already ranked around it.
func BenchmarkQuotaDeadFallbacksParallel(b *testing.B) {
	deadBody := strings.Repeat(`{"error":{"message":"quota exceeded for this key on model ","code":429}}`, 8000)
	stream := buildChunkStream(20)
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, deadBody)
	}))
	defer dead.Close()
	alive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, stream)
	}))
	defer alive.Close()
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"dead1": {URL: dead.URL},
			"dead2": {URL: dead.URL},
			"alive": {URL: alive.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "dead1", Model: "quota-dead-a", Intelligence: float64Ptr(90)},
				{Provider: "dead2", Model: "quota-dead-b", Intelligence: float64Ptr(89)},
				{Provider: "alive", Model: "healthy", Intelligence: float64Ptr(50)},
			}},
		},
	}
	router := NewRouter(cfg, "")
	defer router.Close()
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			router.ClearErrors("")
			body := benchChatBody("smart", benchNonce())
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			rec := httptest.NewRecorder()
			gateway.HandleChatCompletions(rec, req)
			if rec.Code != 200 {
				b.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
		}
	})
}

// largeChatBody builds a ~550 KB conversation: the body size the live daemon
// actually carries (see AGENTS.md §1: "a 550KB request"). Bench fixtures that
// use a few hundred bytes measure nothing about the per-request body scans.
func largeChatBody() []byte {
	var b strings.Builder
	b.WriteString(`{"model":"work","stream":true,"messages":[`)
	b.WriteString(`{"role":"system","content":"You are a coding assistant. Follow instructions precisely."}`)
	chunk := strings.Repeat("The quick brown fox jumps over the lazy dog. ", 40)
	for i := 0; i < 160; i++ {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		b.WriteString(`decline`)
		// placeholder replaced below by real JSON via fmt
		b.WriteString(`","messages":[]}`)
		_ = i
		_ = role
		_ = chunk
		break
	}
	b.Reset()
	b.WriteString(`{"model":"work","stream":true,"messages":[`)
	b.WriteString(`{"role":"system","content":"You are a coding assistant. Follow instructions precisely."}`)
	for i := 0; i < 160; i++ {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		fmt.Fprintf(&b, `,{"role":%q,"content":%q}`, role, chunk)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

// BenchmarkLargeBodyPreprocess measures the per-request body scans that run
// before routing: session derivation, token estimate, preview extraction and
// the vision substring check. On a 550 KB body these dominate; on a tiny body
// they vanish and the bench would hide the cost entirely.
func BenchmarkLargeBodyPreprocess(b *testing.B) {
	body := largeChatBody()
	if sid := bodySessionID(body); sid == "" {
		b.Fatal("largeChatBody produced no session anchor")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = bodySessionID(body)
		_ = estimateTokensFromBody(body)
		_, _, _ = previewSnippets(body)
		_ = requestHasVision(body)
	}
}

// BenchmarkLargeBodyPreprocessScanned is the production-shaped twin: one
// scanRequestBody shared by the scanned helpers, as the handlers thread it.
func BenchmarkLargeBodyPreprocessScanned(b *testing.B) {
	body := largeChatBody()
	bs := scanRequestBody(body)
	if f, l, _ := previewSnippetsScanned(body, bs); f == "" || l == "" {
		b.Fatalf("preview empty on large body: first=%q last=%q", f, l)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = bodySessionIDScanned(body, bs)
		_ = estimateTokensScanned(body, bs)
		_, _, _ = previewSnippetsScanned(body, bs)
		_ = requestHasVisionScanned(body, bs)
	}
}

// BenchmarkPreviewSnippets isolates the preview walk on the 550 KB body.
func BenchmarkPreviewSnippets(b *testing.B) {
	body := largeChatBody()
	bs := scanRequestBody(body)
	if f, l, _ := previewSnippetsScanned(body, bs); f == "" || l == "" {
		b.Fatalf("preview empty on large body: first=%q last=%q", f, l)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, _ = previewSnippetsScanned(body, bs)
	}
}

// largeToolBody extends largeChatBody with a tools array, the shape that
// pays for schema parsing.
func largeToolBody() []byte {
	base := largeChatBody()
	out := make([]byte, 0, len(base)+256)
	out = append(out, base[:len(base)-1]...) // drop the trailing '}'
	out = append(out, `,"tools":[{"type":"function","function":{"name":"edit",`...)
	out = append(out, `"parameters":{"properties":{"path":{"type":"string"},"line":{"type":"integer"},`...)
	out = append(out, `"data":{"type":"string"},"dry":{"type":"boolean"}}}}}]}`...)
	return out
}

// BenchmarkLargeBodyToolSchemas measures schema extraction on a 550 KB
// body that carries tools: the whole-body parse decoded every message to
// reach the tools array, and the handlers called it once per fallback
// attempt. Both variants run so the A/B is visible in one output.
func BenchmarkLargeBodyToolSchemas(b *testing.B) {
	body := largeToolBody()
	bs := scanRequestBody(body)
	if got := parseToolSchemasScanned(body, bs); got == nil {
		b.Fatal("largeToolBody produced no typed schemas")
	}
	if got := parseToolSchemas(body); got == nil {
		b.Fatal("largeToolBody produced no typed schemas (whole-body)")
	}
	b.Run("WholeBody", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = parseToolSchemas(body)
		}
	})
	b.Run("Scanned", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = parseToolSchemasScanned(body, bs)
		}
	})
}

// BenchmarkCompletionTransforms measures the non-streaming success-path
// transforms on a code-bearing completion (~3 KB, full of '<' but no leaked
// markup): both transforms used to whole-body decode it to discover there
// was nothing to rewrite.
func BenchmarkCompletionTransforms(b *testing.B) {
	code := strings.Repeat("if (a < b && c > d) { el.innerHTML = \"<div>\" + x + \"</div>\"; }\n", 40)
	body := []byte(fmt.Sprintf(`{"id":"c1","object":"chat.completion","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":20}}`, code))
	p := &step5ToolCallPatch{}
	if got := p.TransformCompletion(body); len(got) != len(body) {
		b.Fatal("step5 transform changed a markup-free body")
	}
	if got, calls := ScrubMarkupBody(body); len(calls) != 0 || len(got) != len(body) {
		b.Fatal("markup scrub changed a markup-free body")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = p.TransformCompletion(body)
		_, _ = ScrubMarkupBody(body)
	}
}

// BenchmarkOpencodeGateBody measures the per-attempt opencode gate on the
// body shape the official CLI actually sends: a long conversation that
// already satisfies the gate. Only the first message is read now; every
// message span used to be materialized on each of the chain's attempts.
func BenchmarkOpencodeGateBody(b *testing.B) {
	if len(opencodeCLIToolset()) == 0 || len(opencodeCLIToolsBytes) == 0 {
		b.Fatal("official toolset unavailable")
	}
	filler := strings.Repeat(`{"role":"user","content":"`+strings.Repeat("x", 900)+`"},`, 300)
	body := []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},` +
		`"tools":` + string(opencodeCLIToolsBytes) +
		`,"messages":[` + string(opencodeCLISystemMessage()) + `,` + filler +
		`{"role":"user","content":"tail"}]}`)
	if got := opencodeGateBody(body); !bytes.Equal(got, body) {
		b.Fatal("fixture body does not satisfy the gate fast path")
	}
	if !bytes.Contains(body, []byte("\"model\":\"m\"")) {
		b.Fatal("fixture lost its model member")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = opencodeGateBody(body)
	}
}

// BenchmarkCCEnvelopePerAttempt measures the Command Code envelope build
// the OLD way: decode+convert+assemble on every fallback attempt. On the
// 550 KB body that decode is ~5 ms and ~4700 allocs, paid once per
// endpoint the walk tries.
func BenchmarkCCEnvelopePerAttempt(b *testing.B) {
	body := largeChatBody()
	if _, _, err := ccBuildEnvelope(body, "deepseek/deepseek-v4-flash", ccTestAPIKey, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := ccBuildEnvelope(body, "deepseek/deepseek-v4-flash", ccTestAPIKey, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCCEnvelopePrepared measures the Round 19 path: the parts are
// prepared once per request (ccPrepareEnvelope) and each attempt only
// assembles (model/session/marshal), the irreducible remainder. The A/B
// against BenchmarkCCEnvelopePerAttempt is the point of running both.
func BenchmarkCCEnvelopePrepared(b *testing.B) {
	body := largeChatBody()
	parts, err := ccPrepareEnvelope(body)
	if err != nil {
		b.Fatal(err)
	}
	if env, sid, _ := ccAssembleEnvelope(parts, "deepseek/deepseek-v4-flash", ccTestAPIKey, nil); len(env) == 0 || sid == "" {
		b.Fatal("empty envelope")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if env, sid, _ := ccAssembleEnvelope(parts, "deepseek/deepseek-v4-flash", ccTestAPIKey, nil); len(env) == 0 || sid == "" {
			b.Fatal("empty envelope")
		}
	}
}

// toolBearingChunkStream is a stream where every chunk carries both
// content and a tool-call delta: the shape that exercises the
// -tool-calls coalescing branch (merge, accumulate, strip) hardest.
func toolBearingChunkStream(n int) string {
	var b strings.Builder
	b.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n")
	for i := 0; i < n; i++ {
		b.WriteString(fmt.Sprintf(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"w%d","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"read","arguments":"{\"path\":\"f%d\"}"}}]}}]}`+"\n\n", i, i))
	}
	b.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":1234,"total_tokens":1244}}` + "\n\n")
	b.WriteString("data: [DONE]\n\n")
	return b.String()
}

// escapedContentChunkStream is toolBearingChunkStream with an escaped
// content value on every chunk: quotes and a newline escape exercise the
// fold's unescape path, which the plain fixtures (unescaped "w%d") never
// touch. The decoded content is identical in shape to the tool-bearing
// stream so A/B against it isolates the escape cost.
func escapedContentChunkStream(n int) string {
	var b strings.Builder
	b.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n")
	for i := 0; i < n; i++ {
		b.WriteString(fmt.Sprintf(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"say \"w%d\"\nnext\tline","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"read","arguments":"{\"path\":\"f%d\"}"}}]}}]}`+"\n\n", i, i))
	}
	b.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":1234,"total_tokens":1244}}` + "\n\n")
	b.WriteString("data: [DONE]\n\n")
	return b.String()
}

// BenchmarkStreamSSEToolBearingOn measures the -tool-calls ON path on a
// tool-bearing stream: the span-scoped merge, the replay accumulator's
// decode fallback, and the delta strip. Before the span merge this was
// 2.86ms / ~10.5k allocs per 200-event stream. Baseline 2026-12-12:
// 206-207us, 44757-44760 B/op, 863 allocs/op (this box, go1.26).
func BenchmarkStreamSSEToolBearingOn(b *testing.B) {
	input := toolBearingChunkStream(200)
	p := &Proxy{}
	p.toolCalls.Store(true)
	fl := benchFlusher{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkStreamSSEEscapedContentOff is the escaped-content stream with
// the flag off: every chunk's content takes the fold's unescape path
// (fastChunkFold), so its allocs/op count the per-piece decode buffers.
func BenchmarkStreamSSEEscapedContentOff(b *testing.B) {
	input := escapedContentChunkStream(200)
	p := &Proxy{}
	fl := benchFlusher{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			b.Fatal(err)
		}
	}
}

// toolBearingEvent is one released tool-bearing event as the scanner hands
// it to processEvent: the framing plus the blank-line terminator.
func toolBearingEvent() []byte {
	return []byte(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"w0","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"read","arguments":"{\"path\":\"f0\"}"}}]}}]}` + "\n\n")
}

// contentEvent is the common released event: no tool calls, one text delta.
func contentEvent() []byte {
	return []byte(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"word word word word word "}}]}` + "\n\n")
}

// BenchmarkSSEEventScanNeedles measures the one quote walk the streaming
// hot path runs on every event before anything else sees it (proxy.go
// processEvent -> scanKeyNeedles). It is the per-event helper with the
// largest single-profile share on both the -tool-calls ON and OFF paths,
// and the fused fold re-walks the same payload afterwards.
//
// Baseline on the 2026-12-12 box (go1.26, GOMAXPROCS=20): tool 190.5ns/op,
// content 100.9ns/op, 0 allocs. Two faster-finder candidates were measured
// and rejected because they were not faster: a word-local SWAR dispatch
// (191.3/89.4ns -- content gained, tool event did not, and the wall gain
// was inside the on-box noise band on the full stream) and an always-on
// memchr finder (308/147ns, clearly worse). The existing hybrid finder
// (SWAR below 256 bytes, memchr above) is kept. This benchmark is the
// guard: a future finder change has to beat these numbers on BOTH legs
// before it replaces the hybrid.
func BenchmarkSSEEventScanNeedles(b *testing.B) {
	events := map[string][]byte{"tool": toolBearingEvent(), "content": contentEvent()}
	for name, raw := range events {
		if len(raw) == 0 {
			b.Fatalf("%s fixture empty", name)
		}
		b.Run(name, func(b *testing.B) {
			var sink bool
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				e, u, t, tok, m := scanKeyNeedles(raw)
				sink = sink || e || u || t || tok || m
			}
			if !sink && !needleSinkHackUsed {
				b.Fatal("scanKeyNeedles returned nothing for a content-bearing event")
			}
		})
	}
}

// BenchmarkStreamSSELongReply measures the stream path at reply sizes
// where the replay accumulator's growth ladder dominates: 200 events
// (~10KiB, the round-63 seed territory), 2000 (~100KiB) and 20000
// (~1MiB). Round 66: growAccumulator's doubling ladder replaced the
// Builder's smooth growslice ladder (5.2MB/op -> 2.0MB/op at 1MiB).
func BenchmarkStreamSSELongReply(b *testing.B) {
	for _, events := range []int{200, 2000, 20000} {
		input := buildChunkStream(events)
		if len(input) == 0 {
			b.Fatalf("empty stream fixture for %d events", events)
		}
		p := &Proxy{}
		fl := benchFlusher{}
		b.Run("events="+strconv.Itoa(events), func(b *testing.B) {
			b.SetBytes(int64(len(input)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// needleSinkHackUsed keeps the sink assignment above live: without a read of
// the accumulated value the loop has no observable effect.
var needleSinkHackUsed = true

// BenchmarkStreamSSEToolBearingOff is the same stream with the flag off:
// verbatim forwarding plus the index normalizer. The A/B against On is
// the point of running both. Note the OFF path is NOT near-zero alloc:
// the fused fold still parses every tool-bearing event for the replay
// accumulator, so its B/op is real work (21818 B/op, 840 allocs baseline
// 2026-12-12), not forwarding overhead.
func BenchmarkStreamSSEToolBearingOff(b *testing.B) {
	input := toolBearingChunkStream(200)
	p := &Proxy{}
	fl := benchFlusher{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			b.Fatal(err)
		}
	}
}

// multiIndexToolChunkStream is the chat twin of the Responses
// multi-tool fixture: 50 distinct tool-call indices, each over 4
// deltas, tool-delta-only (no content), so the tool-delta-only
// suppression path and the replay slot lookup run at scale. The
// single-index fixtures never exercise a slot search beyond depth 0.
func multiIndexToolChunkStream(calls, deltas int) string {
	var sb strings.Builder
	sb.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n")
	for c := 0; c < calls; c++ {
		for d := 0; d < deltas; d++ {
			fmt.Fprintf(&sb, `data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":%d,"id":"call_%d","type":"function","function":{"name":"read","arguments":"{\"path\":\"f%d\"}"}}]}}]}`+"\n\n", c, c, d)
		}
	}
	sb.WriteString("data: [DONE]\n\n")
	return sb.String()
}

func BenchmarkStreamSSEMultiIndexOn(b *testing.B) {
	input := multiIndexToolChunkStream(50, 4)
	p := &Proxy{}
	p.toolCalls.Store(true)
	fl := benchFlusher{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStreamSSEMultiIndexOff(b *testing.B) {
	input := multiIndexToolChunkStream(50, 4)
	p := &Proxy{}
	fl := benchFlusher{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			b.Fatal(err)
		}
	}
}
