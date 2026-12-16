package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// loadCooldownsTestConfig builds a minimal config with one provider and one
// logical model, enough for NewRouter to construct a router whose cooldown
// file we can point at a temp dir.
func loadCooldownsTestConfig(t *testing.T) *Config {
	t.Helper()
	raw := `
providers:
  test:
    url: https://example.invalid/v1
    api_key_env: TEST_KEY
models:
  smart:
    chain:
      - provider: test
        model: m1
`
	var cfg Config
	if err := yaml.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("parse config: %v", err)
	}
	return &cfg
}

// TestLoadCooldownsSurvivesMalformedCircuit is a regression test for a real
// operational incident: a hand-edited cooldowns.json carried a circuits entry
// with "state":"open" (a string) where CircuitState is an int. The
// merged-envelope json.Unmarshal is all-or-nothing, so that single bad value
// aborted the parse and dropped EVERY cooldown on disk.
//
// The result was that a manual cooldown edit silently reset all error state,
// and the router re-hammered every failing endpoint from a cold start. Circuit
// breakers are gone from routing (priority.go), but the legacy envelope is
// still decoded section by section, so a bad circuit must cost only itself.
func TestLoadCooldownsSurvivesMalformedCircuit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cooldowns.json")

	expiry := time.Now().Add(time.Hour).Format(time.RFC3339Nano)
	// "state":"open" is a string where the decoder expects a number — the exact
	// shape that used to wipe the whole file.
	content := `{
  "cooldowns": {
    "test:good-1": {"expiry":"` + expiry + `","status_code":429,"error_count":3,"last_error":"rate limited"},
    "test:good-2": {"expiry":"` + expiry + `","status_code":500,"error_count":2,"last_error":"boom"}
  },
  "circuits": {
    "test:bad-circuit": {"state":"open","opened_at":"` + expiry + `","probes_sent":0}
  }
}`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write cooldowns: %v", err)
	}

	r := NewRouter(loadCooldownsTestConfig(t), path)
	defer r.Close()

	got := r.GetAllCooldowns()
	if len(got) != 2 {
		t.Fatalf("malformed circuit discarded cooldowns: got %d, want 2 (%v)", len(got), keysOf(got))
	}
	for _, k := range []string{"test:good-1", "test:good-2"} {
		if _, ok := got[k]; !ok {
			t.Errorf("cooldown %s lost to a malformed sibling circuit", k)
		}
	}
	// What the malformed circuit cost is itself, and nothing else: with the
	// breaker gone from routing there is no circuit state to read back here,
	// so the surviving cooldowns ARE the whole contract.
}

// TestLoadCooldownsValidFileUnchanged guards the fix: a well-formed file must
// still restore cooldowns and error counts exactly as before.
func TestLoadCooldownsValidFileUnchanged(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cooldowns.json")

	expiry := time.Now().Add(time.Hour).Format(time.RFC3339Nano)
	content := `{
  "cooldowns": {
    "test:good-1": {"expiry":"` + expiry + `","status_code":429,"error_count":3,"last_error":"rate limited"}
  },
  "circuits": {
    "test:good-1": {"state":1,"opened_at":"` + expiry + `","probes_sent":0}
  }
}`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write cooldowns: %v", err)
	}

	r := NewRouter(loadCooldownsTestConfig(t), path)
	defer r.Close()

	if got := len(r.GetAllCooldowns()); got != 1 {
		t.Errorf("cooldowns: got %d, want 1", got)
	}
	cd := r.GetAllCooldowns()["test:good-1"]
	if cd.ErrorCount != 3 {
		t.Errorf("error count: got %d, want 3", cd.ErrorCount)
	}
}

func keysOf(m map[string]CooldownEntry) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// --- DELETE /admin/cooldowns -------------------------------------------------

// TestAdminCooldownsDeleteOne verifies the operator can clear a single
// endpoint's backoff state without restarting the daemon, which is the whole
// point of the endpoint: hand-editing cooldowns.json under a running router
// gets silently overwritten from its in-memory copy.
func TestAdminCooldownsDeleteOne(t *testing.T) {
	cfg := loadTestConfig(t)
	cfg.Preferences = &Preferences{
		TopKJitter: intPtr(1),
	}
	router := NewRouter(cfg, "")
	gateway := NewGatewayContext(router, NewProxy(cfg), cfg, "", "secret-key")

	bad := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	good := &ModelEndpoint{Provider: "openai", Model: "gpt-4o"}
	for _, ep := range []*ModelEndpoint{bad, good} {
		router.RecordError(ep, 500, "server error")
		router.RecordError(ep, 500, "server error")
	}
	if len(router.GetAllCooldowns()) != 2 {
		t.Fatalf("setup: want 2 error entries, got %d", len(router.GetAllCooldowns()))
	}

	req := httptest.NewRequest(http.MethodDelete, "/admin/cooldowns?model="+bad.Key(), nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec := httptest.NewRecorder()
	gateway.HandleAdminCooldowns(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Cleared int      `json:"cleared"`
		Model   string   `json:"model"`
		Models  []string `json:"models"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Cleared == 0 {
		t.Error("expected cleared > 0")
	}
	if resp.Model != "" {
		t.Errorf("model: got %q, want \"\" (single-model clears now report under models)", resp.Model)
	}
	if len(resp.Models) != 1 || resp.Models[0] != bad.Key() {
		t.Errorf("models: got %v, want [%q]", resp.Models, bad.Key())
	}

	// The named endpoint is gone; the untouched one must survive.
	got := router.GetAllCooldowns()
	if _, ok := got[bad.Key()]; ok {
		t.Error("targeted endpoint error state was not cleared")
	}
	if _, ok := got[good.Key()]; !ok {
		t.Error("clearing one model also cleared an unrelated one")
	}
}

// TestAdminCooldownsDeleteMultiple verifies the operator can clear several
// endpoints in one request, which is the shape the dashboard's Cooldowns card
// uses: a checkbox list whose "Clear selected" button builds ?model=a&model=b.
// The response reports the models that were actually cleared, not the ones
// asked for, so a request that names a non-existent model still succeeds.
func TestAdminCooldownsDeleteMultiple(t *testing.T) {
	cfg := loadTestConfig(t)
	cfg.Preferences = &Preferences{
		TopKJitter: intPtr(1),
	}
	router := NewRouter(cfg, "")
	gateway := NewGatewayContext(router, NewProxy(cfg), cfg, "", "secret-key")

	for _, m := range []string{"gpt-4", "gpt-4o", "o3"} {
		ep := &ModelEndpoint{Provider: "openai", Model: m}
		router.RecordError(ep, 500, "server error")
	}

	// Clear two of the three; the third survives.
	req := httptest.NewRequest(http.MethodDelete, "/admin/cooldowns?model=openai:gpt-4&model=openai:o3", nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec := httptest.NewRecorder()
	gateway.HandleAdminCooldowns(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Cleared int      `json:"cleared"`
		Models  []string `json:"models"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Cleared != 2 {
		t.Errorf("cleared: got %d, want 2 (one error entry per model)", resp.Cleared)
	}
	if len(resp.Models) != 2 {
		t.Fatalf("models: got %v, want 2 entries", resp.Models)
	}
	if resp.Models[0] != "openai:gpt-4" || resp.Models[1] != "openai:o3" {
		t.Errorf("models: got %v, want [openai:gpt-4 openai:o3]", resp.Models)
	}

	// The untouched one must survive, and the cleared ones must be gone.
	got := router.GetAllCooldowns()
	if len(got) != 1 {
		t.Fatalf("cooldowns after clear: got %d, want 1", len(got))
	}
	if _, ok := got["openai:gpt-4o"]; !ok {
		t.Error("the model that was NOT asked for was cleared")
	}
	if _, ok := got["openai:gpt-4"]; ok {
		t.Error("openai:gpt-4 was not cleared")
	}
	if _, ok := got["openai:o3"]; ok {
		t.Error("openai:o3 was not cleared")
	}
}

// TestAdminCooldownsDeleteAll covers the bulk path: no model= clears
// everything, which is the operation that most needs to be correct because it
// drops all backoff protection at once.
func TestAdminCooldownsDeleteAll(t *testing.T) {
	cfg := loadTestConfig(t)
	cfg.Preferences = &Preferences{
		TopKJitter: intPtr(1),
	}
	router := NewRouter(cfg, "")
	gateway := NewGatewayContext(router, NewProxy(cfg), cfg, "", "secret-key")

	for _, m := range []string{"gpt-4", "gpt-4o", "o3"} {
		ep := &ModelEndpoint{Provider: "openai", Model: m}
		router.RecordError(ep, 500, "server error")
		router.RecordError(ep, 500, "server error")
	}

	req := httptest.NewRequest(http.MethodDelete, "/admin/cooldowns", nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec := httptest.NewRecorder()
	gateway.HandleAdminCooldowns(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if n := len(router.GetAllCooldowns()); n != 0 {
		t.Errorf("error state after clear-all: got %d, want 0", n)
	}
}

// TestAdminCooldownsDeleteRequiresAuth: the endpoint clears backoff state and
// therefore exposes which endpoints are failing, and it lets an attacker force
// traffic back at a rate-limited provider. It must be behind the same auth as
// the GET it shares a route with.
func TestAdminCooldownsDeleteRequiresAuth(t *testing.T) {
	cfg := loadTestConfig(t)
	cfg.Preferences = &Preferences{TopKJitter: intPtr(1)}
	router := NewRouter(cfg, "")
	gateway := NewGatewayContext(router, NewProxy(cfg), cfg, "", "secret-key")

	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	router.RecordError(ep, 500, "server error")

	req := httptest.NewRequest(http.MethodDelete, "/admin/cooldowns", nil)
	rec := httptest.NewRecorder()
	gateway.HandleAdminCooldowns(rec, req)

	if rec.Code != 401 {
		t.Fatalf("unauthenticated DELETE: expected 401, got %d", rec.Code)
	}
	if n := len(router.GetAllCooldowns()); n != 1 {
		t.Errorf("unauthenticated DELETE still cleared state (%d left)", n)
	}
}

// TestAdminCooldownsDeleteUnknownModelIs404 keeps a typo from looking like a
// successful clear — the operator needs to know nothing was reset.
func TestAdminCooldownsDeleteUnknownModelIs404(t *testing.T) {
	cfg := loadTestConfig(t)
	cfg.Preferences = &Preferences{TopKJitter: intPtr(1)}
	router := NewRouter(cfg, "")
	gateway := NewGatewayContext(router, NewProxy(cfg), cfg, "", "secret-key")

	req := httptest.NewRequest(http.MethodDelete, "/admin/cooldowns?model=nope%3Anope", nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec := httptest.NewRecorder()
	gateway.HandleAdminCooldowns(rec, req)

	if rec.Code != 404 {
		t.Fatalf("expected 404 for unknown model, got %d: %s", rec.Code, rec.Body.String())
	}
}

// --- fallback wall-clock bound -----------------------------------------------

// TestFallbackWallClockBoundIsSane guards the per-request fallback budget.
//
// maxAttempts is chainLen*3+1, which for the shipped config is 82 (smart),
// 145 (work) and 115 (large). At the 5s per-attempt timeout that applies to a
// small request, the loop could in principle run for minutes. A 4-token `smart`
// request was measured taking 62.6s on 2026-09-29, walking 20+ nvidia
// endpoints at 5s apiece. The wall-clock bound caps that.
func TestFallbackWallClockBoundIsSane(t *testing.T) {
	if maxFallbackWallClock <= 0 {
		t.Fatal("maxFallbackWallClock must be positive")
	}
	// A client must never be left without output for longer than this. The
	// fallback walk and the attempt timeouts share the same ceiling.
	if maxFallbackWallClock != maxSessionInterruption {
		t.Errorf("maxFallbackWallClock = %v, want the session interruption ceiling %v", maxFallbackWallClock, maxSessionInterruption)
	}
	if maxFallbackWallClock > 60*time.Second {
		t.Errorf("maxFallbackWallClock = %v, want <= 60s", maxFallbackWallClock)
	}
}

// TestFallbackBudgetScalesWithRequestSize: the budget follows the request's
// own size, but never below two minimum-length attempts.
//
// The old size tiers (12s for a small request, 20s for a mid-size one) are
// gone: they were scaled to a 5s per-attempt timeout that no longer exists.
// Every attempt now lasts at least minContextTimeout, so a budget shorter
// than two of them is not a budget at all. What is left is the flat
// maxFallbackWallClock for a normal request and the size-derived budget for a
// large context, whose prefill legitimately takes minutes.
func TestFallbackBudgetScalesWithRequestSize(t *testing.T) {
	small := fallbackBudget(requestAttemptTimeout(4))      // 30s per attempt -> 60s
	medium := fallbackBudget(requestAttemptTimeout(25000)) // 33s per attempt -> 60s
	large := fallbackBudget(requestAttemptTimeout(200000)) // 90s per attempt -> 190s

	if small != maxFallbackWallClock {
		t.Errorf("small-request budget = %v, want the hard ceiling %v", small, maxFallbackWallClock)
	}
	if small != medium {
		t.Errorf("medium-request budget %v should match the small-request budget %v: both are one 30s attempt's worth of interruption window", medium, small)
	}
	if large <= small {
		t.Errorf("large-request budget %v should be longer than the small-request budget %v", large, small)
	}
	// Every budget must hold TWO minimum-length attempts, so a transient
	// failure still leaves room for a fallback.
	for name, budget := range map[string]time.Duration{"small": small, "medium": medium, "large": large} {
		if budget < 2*minContextTimeout {
			t.Errorf("%s-request budget %v cannot hold two %v attempts", name, budget, minContextTimeout)
		}
	}
}

// TestFallbackBudgetAlwaysAllowsTwoAttempts: whenever two attempts actually
// fit inside the hard ceiling, the budget must cover both, so a single
// transient failure never ends a request.
//
// For a very large context a single attempt can itself approach the 45s
// ceiling; there the ceiling wins deliberately (see fallbackBudget) rather
// than letting the effective budget drift back to minutes.
func TestFallbackBudgetAlwaysAllowsTwoAttempts(t *testing.T) {
	for _, tokens := range []int{0, 4, 1000, 10_000, 100_000, 500_000, 2_000_000} {
		timeout := requestTimeout(tokens)
		budget := fallbackBudget(timeout)
		if budget <= 0 {
			t.Fatalf("tokens=%d: non-positive budget %v", tokens, budget)
		}
		if budget > maxFallbackWallClock {
			t.Errorf("tokens=%d: budget %v exceeds hard ceiling %v", tokens, budget, maxFallbackWallClock)
		}
		if 2*timeout <= maxFallbackWallClock && budget < 2*timeout {
			t.Errorf("tokens=%d: budget %v < 2 x per-attempt timeout %v, but both fit "+
				"inside the %v ceiling", tokens, budget, timeout, maxFallbackWallClock)
		}
	}
}

// TestStreamSSE_DoneIsAlwaysLastAndEmittedOnce guards the SSE termination
// contract. A client stops parsing at the first `data: [DONE]`, so a stream
// that starts with one loses every real chunk that follows.
//
// The failure mode this pins: a provider whose deltas carry nothing the
// client treats as content (kilocode/dots-studio sends role-only deltas with
// `content:""` and a `reasoning` field) never satisfies the release
// condition in sseEventIsRelease, so [DONE] is the event that first sets
// released=true. The old code then buffered the sentinel, and the post-loop
// flush emitted that buffer ahead of its own [DONE] — [DONE] first, real
// chunks after, then a duplicate. Observed live 2026-09-29 on `work` and
// `smart` against dots-studio, where upstream's own stream is well-formed
// ([DONE] last), confirming the fault was ours.
//
// Both tool-call modes are covered: with coalescing on, [DONE] is held back
// for synthesized tool calls; with it off (the daemon default), [DONE] used
// to flow straight through the buffer.
func TestStreamSSE_DoneIsAlwaysLastAndEmittedOnce(t *testing.T) {
	// A reasoning-only stream: every delta is role-only with empty content,
	// so nothing releases until [DONE].
	const reasoningOnly = `data: {"id":"gen-1","object":"chat.completion.chunk","model":"dots-studio/dots-3-note-preview:free","choices":[{"index":0,"delta":{"role":"assistant","content":"","reasoning":"The user"}}]}

data: {"id":"gen-1","object":"chat.completion.chunk","model":"dots-studio/dots-3-note-preview:free","choices":[{"index":0,"delta":{"content":"","reasoning":" wants"}}]}

data: {"id":"gen-1","object":"chat.completion.chunk","model":"dots-studio/dots-3-note-preview:free","choices":[{"index":0,"delta":{"content":"","role":"assistant"}}]}

data: [DONE]

`

	for _, tc := range []struct {
		name      string
		toolCalls bool
	}{
		{"toolCallsDisabled", false}, // the daemon's shipped default
		{"toolCallsEnabled", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := &bytes.Buffer{}
			flusher := &testFlusher{buf}
			p := &Proxy{}
			p.SetToolCalls(tc.toolCalls)

			if _, _, _, err := p.streamSSE(flusher, flusher, strings.NewReader(reasoningOnly), "", nil); err != nil {
				t.Fatalf("streamSSE returned error: %v", err)
			}

			out := buf.String()
			// The content chunks must be flushed BEFORE the sentinel. A
			// client stops parsing at the first [DONE], so a sentinel that
			// appears ahead of any chunk truncates the response.
			firstChunk := strings.Index(out, "data: {")
			firstDone := strings.Index(out, "data: [DONE]")
			if firstDone < firstChunk {
				t.Errorf("[DONE] at byte %d precedes the first chunk at byte %d in:\n%s",
					firstDone, firstChunk, out)
			}
			if n := strings.Count(out, "data: [DONE]"); n != 1 {
				t.Errorf("want exactly 1 [DONE] sentinel, got %d in:\n%s", n, out)
			}
			if !strings.HasSuffix(strings.TrimRight(out, "\n"), "data: [DONE]") {
				t.Errorf("[DONE] must be the final event; stream ended with:\n%s", out)
			}
			// The real chunks must survive: they are what the client is after.
			if !strings.Contains(out, `"gen-1"`) {
				t.Errorf("stream lost its content chunks; got:\n%s", out)
			}
			if strings.TrimSpace(out) == "" {
				t.Error("stream produced no output at all")
			}
		})
	}
}

// TestStreamSSE_EmitsDoneWhenUpstreamOmitsIt covers an upstream that closes the
// connection without sending [DONE]. Since the sentinel is now emitted
// unconditionally at the end of streamSSE, the client still gets a properly
// terminated stream instead of hanging until the connection drops.
func TestStreamSSE_EmitsDoneWhenUpstreamOmitsIt(t *testing.T) {
	const noSentinel = `data: {"id":"gen-2","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"hello"}}]}

`
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(false)

	if _, _, _, err := p.streamSSE(flusher, flusher, strings.NewReader(noSentinel), "", nil); err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}
	out := buf.String()
	if n := strings.Count(out, "data: [DONE]"); n != 1 {
		t.Errorf("want exactly 1 [DONE] sentinel, got %d in:\n%s", n, out)
	}
	if !strings.HasSuffix(strings.TrimRight(out, "\n"), "data: [DONE]") {
		t.Errorf("[DONE] must be the final event; stream ended with:\n%s", out)
	}
	if !strings.Contains(out, "hello") {
		t.Errorf("stream lost its content chunk; got:\n%s", out)
	}
}

// TestStreamSSE_IgnoresSSECommentLines covers upstreams that interleave `:`
// comment lines (keepalives) with data events — commandcode2's relay does
// this. A comment line is not a data event: the SSE spec says to ignore it.
//
// The old scanner appended every non-blank line to eventBuf, so a ": keepalive"
// became a pseudo-event dispatched on the next blank line. sseEventIsRelease
// cannot JSON-parse it and fails open, so a comment would release the stream
// and flush the buffer at an arbitrary point, and the comment itself was
// forwarded to the client. Observed live 2026-09-29 as `fast` streams where a
// keepalive mid-stream produced a [DONE] ahead of the remaining chunks.
func TestStreamSSE_IgnoresSSECommentLines(t *testing.T) {
	const withKeepalives = `: keepalive

data: {"id":"chatcmpl-1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"he"}}]}

: keepalive

data: {"id":"chatcmpl-1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"llo"}}]}

: keepalive

data: [DONE]

`
	for _, toolCalls := range []bool{false, true} {
		buf := &bytes.Buffer{}
		flusher := &testFlusher{buf}
		p := &Proxy{}
		p.SetToolCalls(toolCalls)

		acc, _, _, err := p.streamSSE(flusher, flusher, strings.NewReader(withKeepalives), "", nil)
		if err != nil {
			t.Fatalf("toolCalls=%v: streamSSE returned error: %v", toolCalls, err)
		}
		out := buf.String()

		if strings.Contains(out, ": keepalive") {
			t.Errorf("toolCalls=%v: SSE comment line leaked to the client:\n%s", toolCalls, out)
		}
		if n := strings.Count(out, "data: [DONE]"); n != 1 {
			t.Errorf("toolCalls=%v: want exactly 1 [DONE], got %d in:\n%s", toolCalls, n, out)
		}
		if !strings.HasSuffix(strings.TrimRight(out, "\n"), "data: [DONE]") {
			t.Errorf("toolCalls=%v: [DONE] must be last; stream ended with:\n%s", toolCalls, out)
		}
		if acc != "hello" {
			t.Errorf("toolCalls=%v: accumulated content = %q, want %q", toolCalls, acc, "hello")
		}
		// The chunks must appear before the sentinel, in order.
		hi, lo := strings.Index(out, `"he"`), strings.Index(out, `"llo"`)
		done := strings.Index(out, "data: [DONE]")
		if hi < 0 || lo < 0 || !(hi < lo && lo < done) {
			t.Errorf("toolCalls=%v: chunks out of order (he=%d llo=%d done=%d):\n%s",
				toolCalls, hi, lo, done, out)
		}
	}
}

// The comment-drop path is the fix for the "[DONE] released ahead of the real
// chunks" bug, so it is worth pinning that dropped comments are actually
// counted: the counter is the only signal that a provider started interleaving
// keepalives again, and a silently broken counter would remove the early
// warning without failing anything.
func TestStreamSSE_CountsCommentLinesRoutedOut(t *testing.T) {
	const withKeepalives = `: keepalive

data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"hi"}}]}

: keepalive

: another comment

data: [DONE]

`
	m := NewMetrics()
	p := &Proxy{}
	p.SetMetrics(m)
	p.SetToolCalls(false)

	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	if _, _, _, err := p.streamSSE(flusher, flusher, strings.NewReader(withKeepalives), "", nil); err != nil {
		t.Fatalf("streamSSE: %v", err)
	}
	if got := m.sseCommentsRoutedOut.Load(); got != 3 {
		t.Errorf("comment counter = %d, want 3 (the three ':' lines)", got)
	}

	// A stream with no comments must not move the counter.
	if _, _, _, err := p.streamSSE(flusher, flusher,
		strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\ndata: [DONE]\n\n"), "", nil); err != nil {
		t.Fatalf("streamSSE (no comments): %v", err)
	}
	if got := m.sseCommentsRoutedOut.Load(); got != 3 {
		t.Errorf("comment counter = %d after a comment-free stream, want 3", got)
	}

	// The counter must also survive the error path: a mid-stream upstream error
	// is exactly the case where the chatter matters.
	m2 := NewMetrics()
	p2 := &Proxy{}
	p2.SetMetrics(m2)
	errStream := ": keepalive\n\ndata: {\"error\":{\"message\":\"boom\"}}\n\n"
	if _, _, _, err := p2.streamSSE(flusher, flusher, strings.NewReader(errStream), "", nil); err == nil {
		t.Fatal("want an error from an upstream SSE error event")
	}
	if got := m2.sseCommentsRoutedOut.Load(); got != 1 {
		t.Errorf("comment counter on the error path = %d, want 1", got)
	}
}

// A pre-release event (role-only, empty content) must reach the client BEFORE
// the content chunks, in its original position in the stream.
//
// The release heuristic exists so an early upstream error can be discarded
// instead of shown to the client, which means events before the first
// content-bearing delta are held in `buffered`. But the event that triggers
// the release is itself held: processEvent sets released=true and only then
// checks `if released`, so a role-only delta arriving just before the first
// real content token is written *after* it. The client then sees content
// first and a stray role marker last, which violates SSE delta ordering
// (role is expected to open the assistant turn) and confuses clients that
// treat a late `role` as a new message.
func TestStreamSSE_BuffersPreReleaseEventsUntilReleasePoint(t *testing.T) {
	const roleFirst = `data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}

data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"hello"}}]}

data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":" world"}}]}

data: [DONE]

`
	for _, toolCalls := range []bool{false, true} {
		buf := &bytes.Buffer{}
		flusher := &testFlusher{buf}
		p := &Proxy{}
		p.SetToolCalls(toolCalls)

		if _, _, _, err := p.streamSSE(flusher, flusher, strings.NewReader(roleFirst), "", nil); err != nil {
			t.Fatalf("toolCalls=%v: streamSSE: %v", toolCalls, err)
		}
		out := buf.String()

		role := strings.Index(out, `"role":"assistant"`)
		firstContent := strings.Index(out, `"content":"hello"`)
		if role < 0 {
			t.Errorf("toolCalls=%v: the role-only delta was dropped entirely:\n%s", toolCalls, out)
		} else if firstContent < 0 {
			t.Errorf("toolCalls=%v: content chunk missing:\n%s", toolCalls, out)
		} else if role > firstContent {
			t.Errorf("toolCalls=%v: role delta emitted at byte %d, AFTER the first content chunk at byte %d; the buffered prefix must be flushed before the releasing event:\n%s",
				toolCalls, role, firstContent, out)
		}
	}
}

// sseDeltaAtKind is a structural, implementation-independent view of a
// forwarded SSE stream: for each data chunk, what kind of delta it carried.
// The ordering test below asserts on this rather than on byte offsets in the
// raw body, so it keeps working no matter how the buffering is refactored.
type sseDeltaKind struct {
	role      string // "assistant" if the delta opens the turn
	content   string // delta.content, "" when absent
	hasFinish bool   // delta carries a non-null finish_reason
	toolCalls int    // len(delta.tool_calls)
}

// parseSSEKinds decodes a captured client-visible SSE body into the ordered
// list of delta kinds it delivered. It deliberately fails the test on
// unparseable payloads rather than skipping them: a chunk the gateway cannot
// round-trip is itself a contract violation.
func parseSSEKinds(t *testing.T, out string) []sseDeltaKind {
	t.Helper()
	var kinds []sseDeltaKind
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
		if payload == "[DONE]" {
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Role      string            `json:"role"`
					Content   string            `json:"content"`
					ToolCalls []json.RawMessage `json:"tool_calls"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			t.Fatalf("gateway forwarded an unparseable chunk to the client: %v\n%s", err, payload)
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		k := sseDeltaKind{
			role:      chunk.Choices[0].Delta.Role,
			content:   chunk.Choices[0].Delta.Content,
			hasFinish: chunk.Choices[0].FinishReason != nil,
			toolCalls: len(chunk.Choices[0].Delta.ToolCalls),
		}
		kinds = append(kinds, k)
	}
	return kinds
}

// TestStreamSSE_WireLevelDeltaOrdering asserts the client-visible ordering
// invariant directly, with no reference to how the proxy buffers internally:
//
//  1. the delta that opens the assistant turn (role=assistant) must come
//     BEFORE the first content-bearing delta, not after it;
//  2. reassembling the content deltas in delivery order must reproduce the
//     upstream text exactly, with no chunk duplicated, reordered or dropped.
//
// This is deliberately stronger than TestStreamSSE_BuffersPreReleaseEventsUntil
// ReleasePoint, which pins the specific processEvent bug. That test asserts a
// byte relationship in one input; this one asserts the contract on the parsed
// stream, so a future refactor that reorders the hold-and-release machinery is
// caught here even if the old byte relationship no longer holds. Ordering
// between event *kinds* is the thing clients depend on, and it is exactly what
// a [DONE]-position check cannot see.
func TestStreamSSE_WireLevelDeltaOrdering(t *testing.T) {
	const upstream = `data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}

data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"The"}}]}

data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":" quick"}}]}

data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":" brown"}}]}

data: {"id":"c1","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]

`
	const want = "The quick brown"
	for _, toolCalls := range []bool{false, true} {
		buf := &bytes.Buffer{}
		flusher := &testFlusher{buf}
		p := &Proxy{}
		p.SetToolCalls(toolCalls)

		if _, _, _, err := p.streamSSE(flusher, flusher, strings.NewReader(upstream), "", nil); err != nil {
			t.Fatalf("toolCalls=%v: streamSSE: %v", toolCalls, err)
		}
		kinds := parseSSEKinds(t, buf.String())

		// Invariant 2 first: content must survive intact. If the content is
		// wrong, the ordering assertions below would be reporting on garbage.
		var rebuilt strings.Builder
		for _, k := range kinds {
			rebuilt.WriteString(k.content)
		}
		if got := rebuilt.String(); got != want {
			t.Errorf("toolCalls=%v: reassembled content = %q, want %q (chunks duplicated, reordered or dropped)\ndeltas: %+v",
				toolCalls, got, want, kinds)
		}

		// Invariant 1: the opening role delta must precede all content.
		roleIdx, firstContentIdx := -1, -1
		for i, k := range kinds {
			if roleIdx < 0 && k.role == "assistant" {
				roleIdx = i
			}
			if firstContentIdx < 0 && k.content != "" {
				firstContentIdx = i
			}
		}
		if roleIdx < 0 {
			t.Errorf("toolCalls=%v: no role=assistant delta reached the client; the assistant turn is never opened\n%+v", toolCalls, kinds)
		} else if firstContentIdx >= 0 && roleIdx > firstContentIdx {
			t.Errorf("toolCalls=%v: role delta at index %d arrives AFTER the first content delta at index %d; a client that opens a turn on role will treat this as a second message\n%+v",
				toolCalls, roleIdx, firstContentIdx, kinds)
		}

		// The terminal chunk must remain last, before [DONE].
		if n := len(kinds); n == 0 || !kinds[n-1].hasFinish {
			t.Errorf("toolCalls=%v: the finish_reason chunk must be the final delta; got %+v", toolCalls, kinds)
		}
	}
}

// assertSSEWellFormed checks the termination contract on a captured stream
// body: exactly one [DONE], it is the final data event, and it comes after
// every content chunk. Shared by the fallback tests below.
func assertSSEWellFormed(t *testing.T, out string) {
	t.Helper()
	if n := strings.Count(out, "data: [DONE]"); n != 1 {
		t.Errorf("want exactly 1 [DONE] sentinel, got %d in:\n%s", n, out)
	}
	firstChunk := strings.Index(out, "data: {")
	firstDone := strings.Index(out, "data: [DONE]")
	if firstDone < firstChunk {
		t.Errorf("[DONE] at byte %d precedes the first chunk at byte %d — the client "+
			"would drop everything after it:\n%s", firstDone, firstChunk, out)
	}
	if !strings.HasSuffix(strings.TrimRight(out, "\n"), "data: [DONE]") {
		t.Errorf("[DONE] must be the final event; stream ended with:\n%s", out)
	}
}

// TestHandleStream_MidStreamFallbackEmitsDoneOnce covers the fallback path at
// the gateway level, not just inside streamSSE.
//
// A failed attempt writes a terminal [DONE] from its own streamSSE post-loop
// before the caller decides to fall back. If the resumed attempt then writes
// its own [DONE] — or if handleStream's deferred sendDone() adds a third —
// the client sees more than one sentinel. A conforming client stops parsing at
// the first one, so the resumed content that follows is discarded and the
// response is silently truncated even though the gateway "succeeded".
//
// This goes through the real HandleChatCompletions -> handleStream path (the
// sibling test TestProviderProxyStreamingMidStreamResume drives the proxy loop
// by hand and so never exercises the deferred sendDone()).
func TestHandleStream_MidStreamFallbackEmitsDoneOnce(t *testing.T) {

	// backend1 flushes one content chunk, then an SSE error. It never reaches
	// [DONE] itself — the error event terminates the attempt.
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"b1","object":"chat.completion.chunk","created":1,"model":"m1","choices":[{"index":0,"delta":{"role":"assistant","content":"Hello "},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		fmt.Fprint(w, `data: {"error":{"message":"upstream died","type":"server_error"}}`+"\n\n")
		flusher.Flush()
	}))
	defer backend1.Close()

	// backend2 completes normally and sends the real [DONE].
	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"b2","object":"chat.completion.chunk","created":2,"model":"m2","choices":[{"index":0,"delta":{"role":"assistant","content":"World"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		fmt.Fprint(w, `data: {"id":"b2","object":"chat.completion.chunk","created":2,"model":"m2","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\n")
		flusher.Flush()
	}))
	defer backend2.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "m1"},
				{Provider: "backend2", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	out := rec.Body.String()

	// The resume must actually have happened, or this proves nothing.
	if !strings.Contains(out, "Hello ") || !strings.Contains(out, "World") {
		t.Fatalf("expected content from both the failed and resumed attempts, got:\n%s", out)
	}
	assertSSEWellFormed(t, out)
}

// TestHandleStream_UpstreamClosesWithoutDoneAcrossFallback is the same
// invariant for the abrupt-death path: backend1 is killed mid-stream (no [DONE]
// at all), and the gateway resumes on backend2. Each streamSSE call emits its
// own sentinel unconditionally, so the question is whether handleStream's
// deferred sendDone() stacks a further one on top.
func TestHandleStream_UpstreamClosesWithoutDoneAcrossFallback(t *testing.T) {

	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"b1","object":"chat.completion.chunk","created":1,"model":"m1","choices":[{"index":0,"delta":{"role":"assistant","content":"Hello "},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		// Die without [DONE] and without an error event.
		if hj, ok := w.(http.Hijacker); ok {
			conn, _, _ := hj.Hijack()
			conn.Close()
			return
		}
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"b2","object":"chat.completion.chunk","created":2,"model":"m2","choices":[{"index":0,"delta":{"role":"assistant","content":"World"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
	}))
	defer backend2.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "m1"},
				{Provider: "backend2", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", errCode(rec))
	}
	out := rec.Body.String()
	if !strings.Contains(out, "World") {
		t.Fatalf("expected resumed content from backend2, got:\n%s", out)
	}
	assertSSEWellFormed(t, out)
}

func errCode(rec *httptest.ResponseRecorder) int { return rec.Code }

// TestSSEEventIsRelease_FailOpen pins the deliberate fail-open behaviour of the
// release predicate.
//
// sseEventIsRelease returns true for anything it cannot JSON-parse. That is
// intentional: if the predicate stalled on an unrecognised event shape, the
// stream would never be released and the client would hang until the
// connection dropped. Failing open trades a possible premature flush for
// never hanging.
//
// It is worth pinning because fail-open is exactly what made the `: keepalive`
// bug destructive: a keepalive comment is not JSON, so it released the stream
// and flushed the buffer at a moment dictated by a comment rather than by
// content. The real fix was to never route comments into the event path at
// all (see TestStreamSSE_IgnoresSSECommentLines), NOT to make this predicate
// fail-closed. A future change that "tightens" this to return false on parse
// errors would reintroduce silent truncation.
func TestSSEEventIsRelease_FailOpen(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want bool
	}{
		{"doneSentinel", "data: [DONE]\n", true},
		{"realContent", `data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n", true},
		{"toolCallDelta", `data: {"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}` + "\n", true},
		{"roleOnlyDelta", `data: {"choices":[{"delta":{"role":"assistant","content":""}}]}` + "\n", false},
		{"reasoningOnlyDelta", `data: {"choices":[{"delta":{"reasoning":"thinking","content":""}}]}` + "\n", false},
		{"emptyChoices", `data: {"choices":[]}` + "\n", false},

		// Fail-open cases: unparseable payloads must still release.
		{"unparseable", "data: {not json at all\n", true},
		{"emptyPayload", "data: \n", true},
		{"bareCommentShape", ": keepalive\n", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sseEventIsRelease([]byte(tc.raw)); got != tc.want {
				t.Errorf("sseEventIsRelease(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}

// TestAllFallbackLoopsAreBudgetBounded guards the invariant that every fallback
// walk in the gateway is wall-clock bounded.
//
// This is a structural test, not a behavioural one. It parses the source and
// requires that any function which loops on `maxAttempts = chainLen*3+1` also
// constructs a budgetState. The reason is history: the budget was added to the
// two chat loops, and the two Responses loops in responses_api.go were simply
// missed. Nothing failed — they just held a client open for 2m30s while the
// chat path capped out at 12s. A behavioural test cannot catch that, because
// each loop is individually correct; only a whole-codebase check can.
//
// If you add a fifth fallback loop, this test fails until it constructs a
// budget. That is the intended friction.
func TestAllFallbackLoopsAreBudgetBounded(t *testing.T) {
	sources := map[string]string{
		"api.go":           "api.go",
		"responses_api.go": "responses_api.go",
		"responses_ws.go":  "responses_ws.go",
		"proxy.go":         "proxy.go",
	}
	found := 0
	for name, path := range sources {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		src := string(data)
		if !strings.Contains(src, "chainLen*3 + 1") && !strings.Contains(src, "chainLen*3+1") {
			continue
		}
		found++
		if !strings.Contains(src, "newBudgetState(") {
			t.Errorf("%s runs a fallback loop (chainLen*3+1) but never calls "+
				"newBudgetState — its walk is unbounded in wall-clock terms. "+
				"Construct a budgetState and gate the loop on it.", name)
		}
	}
	if found == 0 {
		t.Fatal("no fallback loops found — the source layout changed, so this " +
			"test is no longer checking what it claims to check")
	}
	t.Logf("checked %d files containing a fallback loop", found)
}

// TestBudgetStateAllowsFirstAttempt pins the one behaviour every loop depends
// on: a request is never failed before it has been tried at least once.
// Without it, a slow first endpoint could trip the budget and return an error
// without the gateway ever trying anything.
func TestBudgetStateAllowsFirstAttempt(t *testing.T) {
	// A start far in the past, so the budget is already spent.
	walk := newBudgetState(time.Now().Add(-time.Hour), time.Second, 0)
	if walk.exhaustedNow() {
		t.Error("a request must be allowed one attempt even with no time left")
	}
	walk.next()
	// With per-model max_interruption reset, moving to a new model gives that
	// model its own fresh interruption window, so exhaustedNow must not report
	// exhausted just because a previous model already spent the global budget.
	if walk.exhaustedNow() {
		t.Error("new model after fallback gets its own max_interruption window")
	}
	// exhaustedNow must be idempotent so callers can call it in a loop.
	if walk.exhaustedNow() {
		t.Error("exhaustedNow must be idempotent when not exhausted")
	}
	if walk.attempts != 1 {
		t.Errorf("attempts = %d, want 1", walk.attempts)
	}
}

// TestBudgetStateScaledByRequestSize checks the state carries the same scaled
// budget as fallbackBudget, so routing a loop through it cannot change
// behaviour relative to calling the function directly.
func TestBudgetStateScaledByRequestSize(t *testing.T) {
	for _, tokens := range []int{0, 4, 25_000, 200_000} {
		timeout := requestTimeout(tokens)
		walk := newBudgetState(time.Now(), timeout, 0)
		if walk.budget != fallbackBudget(timeout) {
			t.Errorf("tokens=%d: budgetState budget %v != fallbackBudget %v",
				tokens, walk.budget, fallbackBudget(timeout))
		}
		if walk.budget > maxFallbackWallClock {
			t.Errorf("tokens=%d: budget %v exceeds hard ceiling %v", tokens, walk.budget, maxFallbackWallClock)
		}
	}
}

// TestRequestTimeoutIsCappedByTheInterruptionBudget pins the context-size
// calculation at its most important edge: a very large prompt may receive a
// larger allowance, but never one that can consume the whole client-visible
// interruption budget by itself.
func TestRequestTimeoutIsCappedByTheInterruptionBudget(t *testing.T) {
	if got := requestTimeout(600_000); got != maxRequestAttemptTimeout {
		t.Errorf("600k-token timeout = %v, want the capped %v", got, maxRequestAttemptTimeout)
	}
	if got := requestTimeout(2_000_000); got != maxRequestAttemptTimeout {
		t.Errorf("2M-token timeout = %v, want the capped %v", got, maxRequestAttemptTimeout)
	}
	if maxRequestAttemptTimeout >= maxSessionInterruption {
		t.Errorf("per-attempt timeout %v must leave room inside the %v interruption budget", maxRequestAttemptTimeout, maxSessionInterruption)
	}
}

// TestBudgetAttemptTimeoutUsesTheRemainingInterruption proves that a failed
// first attempt cannot spend the same full timeout again. The production case
// is a 30s first attempt followed by a 30s second attempt: without this clamp
// the client would be silent for 60s.
//
// The 30s floor is NOT applied here: it lives in the gateway's own default
// attempt budget (requestTimeout), so an attempt the gateway sizes itself is
// always at least 30s. A provider's explicit ceiling (max_interruption) is
// honored as configured, and what is left of the window clamps whatever the
// attempt was sized at.
func TestBudgetAttemptTimeoutUsesTheRemainingInterruption(t *testing.T) {
	walk := newBudgetState(time.Now(), 18*time.Second, 0)
	if walk.budget != maxSessionInterruption {
		t.Fatalf("budget = %v, want %v", walk.budget, maxSessionInterruption)
	}
	// The first attempt may not spend the whole window: a third of it is
	// reserved for a fallback.
	fresh := newBudgetState(time.Now(), 18*time.Second, 0)
	if got := fresh.attemptTimeout(60 * time.Second); got != 40*time.Second {
		t.Fatalf("first attempt timeout = %v, want 40s (two thirds of the 60s budget)", got)
	}
	// An explicit provider ceiling is honored as configured.
	walk.lastProgress = time.Now().Add(-20 * time.Second)
	if got := walk.attemptTimeout(18 * time.Second); got != 18*time.Second {
		t.Fatalf("attempt timeout = %v, want the requested 18s", got)
	}
	// What is left of the window clamps the attempt.
	walk.lastProgress = time.Now().Add(-31 * time.Second)
	if got := walk.attemptTimeout(45 * time.Second); got.Round(time.Second) != 29*time.Second {
		t.Fatalf("attempt timeout with 29s left = %v, want 29s", got)
	}
	walk.lastProgress = time.Now().Add(-61 * time.Second)
	if got := walk.attemptTimeout(18 * time.Second); got != 0 {
		t.Fatalf("attempt timeout with no budget left = %v, want 0", got)
	}
}

// TestBudgetProgressStartsAFreshInterruptionWindow proves that output already
// delivered to the client is not charged against the resume budget. A long
// generation may legitimately run for minutes; what must stay bounded is the
// silence after it breaks.
func TestBudgetProgressStartsAFreshInterruptionWindow(t *testing.T) {
	walk := newBudgetState(time.Now(), 18*time.Second, 0)
	walk.next()
	walk.lastProgress = time.Now().Add(-time.Minute)
	if !walk.exhaustedNow() {
		t.Fatal("an interruption older than the budget must be exhausted")
	}
	walk.markProgress()
	if walk.exhaustedNow() {
		t.Fatal("client-visible progress must start a fresh interruption window")
	}
	if remaining := walk.remaining(); remaining <= 29*time.Second || remaining > maxSessionInterruption {
		t.Fatalf("remaining after progress = %v, want a fresh ~30s window", remaining)
	}
}

// --- SQLite state store -----------------------------------------------------

// TestCooldownDBPragmas pins the durability/throughput settings. They are the
// difference between a busy gateway that rewrites a JSON file on every failure
// and one that appends a few WAL frames: journal_mode=WAL keeps readers
// (the model-sync job, a dashboard query) from blocking the writer,
// synchronous=NORMAL avoids an fsync per commit, and the checkpoint threshold
// keeps checkpoints from interfering with request-path writes.
func TestCooldownDBPragmas(t *testing.T) {
	store, err := openCooldownStore(filepath.Join(t.TempDir(), defaultCooldownDBName))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.close()

	cases := []struct {
		pragma string
		want   string
	}{
		{"journal_mode", "wal"},
		{"synchronous", "1"}, // NORMAL
		{"wal_autocheckpoint", "4000"},
		{"journal_size_limit", "16777216"},
		{"cache_size", "-8000"}, // 8MB, in KiB units
		{"temp_store", "1"},     // FILE
	}
	for _, tc := range cases {
		var got string
		if err := store.db.QueryRow("PRAGMA " + tc.pragma).Scan(&got); err != nil {
			t.Fatalf("PRAGMA %s: %v", tc.pragma, err)
		}
		if got != tc.want {
			t.Errorf("PRAGMA %s = %q, want %q", tc.pragma, got, tc.want)
		}
	}
}

// TestCooldownDBMigratesLegacyJSONAndPriorities proves an upgrade keeps the
// backoff and the observed TPS instead of starting cold. The legacy files are
// imported once and renamed, so a later start cannot re-import a stale ban.
func TestCooldownDBMigratesLegacyJSONAndPriorities(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, defaultCooldownDBName)
	ep := &ModelEndpoint{Provider: "test", Model: "m1"}
	expiry := time.Now().Add(time.Hour)

	cooldowns := map[string]CooldownEntry{
		ep.Key(): {Expiry: expiry, StatusCode: 429, ErrorCount: 2, LastError: "rate limited"},
	}
	cdData, err := json.Marshal(map[string]any{
		"cooldowns": cooldowns,
		"circuits": map[string]CircuitBreaker{
			ep.Key(): {State: CircuitOpen, OpenedAt: time.Now(), ProbesSent: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cooldowns.json"), cdData, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cooldowns.priority.json"),
		[]byte(`{"`+ep.Key()+`":42.5}`), 0600); err != nil {
		t.Fatal(err)
	}

	router := NewRouter(loadCooldownsTestConfig(t), dbPath)
	defer router.Close()

	if got, ok := router.GetAllCooldowns()[ep.Key()]; !ok {
		t.Fatal("legacy cooldown was not imported")
	} else if got.ErrorCount != 2 {
		t.Errorf("legacy error count = %d, want 2", got.ErrorCount)
	}
	router.tpsMu.Lock()
	gotTPS := router.tps[ep.Key()]
	router.tpsMu.Unlock()
	if gotTPS != 42.5 {
		t.Errorf("legacy TPS = %v, want 42.5", gotTPS)
	}

	for _, name := range []string{"cooldowns.json", "cooldowns.priority.json"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("legacy %s was not archived after import (err=%v)", name, err)
		}
		if _, err := os.Stat(filepath.Join(dir, name+".migrated")); err != nil {
			t.Errorf("legacy %s.migrated missing: %v", name, err)
		}
	}
}

// TestCooldownDBCloseCheckpointsWAL verifies that shutdown folds the WAL into
// the database. A large -wal left behind is the state a naive backup copies
// without the newest rows; truncating on close makes the database file a
// complete snapshot again.
func TestCooldownDBCloseCheckpointsWAL(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, defaultCooldownDBName)
	router := NewRouter(loadCooldownsTestConfig(t), dbPath)
	router.RecordError(&ModelEndpoint{Provider: "test", Model: "m1"}, 429, "rate limited")
	router.saveCooldowns()
	router.Close()

	wal := dbPath + "-wal"
	if fi, err := os.Stat(wal); err == nil && fi.Size() > 0 {
		t.Errorf("WAL still holds %d bytes after Close; checkpoint did not run", fi.Size())
	}
	// The committed row must still be readable without any -wal sidecar.
	store, err := openCooldownStore(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer store.close()
	cds, _, err := store.loadCooldowns(time.Now())
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(cds) != 1 {
		t.Errorf("expected 1 cooldown after checkpointed close, got %d", len(cds))
	}
}

// TestLegacyErrorCountRowStillDemotesAfterReload covers a row written before
// the error_events column existed (or before the router recorded events): the
// database carries a durable error count with an empty history.
//
// rankEndpointsLocked divides the score by (1 + len(ErrorEvents)), so a count
// with no events demoted NOTHING: 23 of the 38 rows in the live cooldowns.db
// looked exactly like that (counts up to 100, error_events '[]'), and every one
// of those endpoints scored at full base — the ranking ignored its failures
// and a restart silently restored it to the head of the chain. The dashboard
// then painted "err 100" next to a score whose divisor was 1.
//
// The count is durable ranking state, so the load path must rebuild the event
// history behind it. The events are seeded at the row's expiry (the last
// failure the row remembers), so the demotion is real from the first selection
// and one success clears it.
func TestLegacyErrorCountRowStillDemotesAfterReload(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, defaultCooldownDBName)
	ep := &ModelEndpoint{Provider: "test", Model: "m1"}

	// Write the row the way a pre-event build did: a count and no history.
	store, err := openCooldownStore(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.apply(cooldownDiff{
		upsertCooldowns: map[string]CooldownEntry{
			ep.Key(): {Expiry: time.Now().Add(time.Hour), StatusCode: 500, ErrorCount: 8, LastError: "boom"},
		},
	}, time.Now()); err != nil {
		t.Fatalf("apply: %v", err)
	}
	store.close()

	reopened, err := openCooldownStore(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.close()
	cds, _, err := reopened.loadCooldowns(time.Now())
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	cd := cds[ep.Key()]
	if cd.ErrorCount != 8 {
		t.Fatalf("ErrorCount = %d, want the durable 8", cd.ErrorCount)
	}
	if len(cd.ErrorEvents) != 8 {
		t.Fatalf("len(ErrorEvents) = %d, want 8: the durable count must demote the endpoint", len(cd.ErrorEvents))
	}
}

// TestDurableErrorCountSurvivesRestartAsDemotion is the router-level half: a
// gateway restarted on a legacy row must rank the endpoint by its durable
// failures, not at full score. Without the synthesized events the endpoint
// came back clean and every new session was pinned to it again.
func TestDurableErrorCountSurvivesRestartAsDemotion(t *testing.T) {
	cfg := loadCooldownsTestConfig(t)
	cfg.Preferences = &Preferences{TopKJitter: intPtr(1)}
	cfg.Models["smart"] = ModelConfig{Chain: []ModelEndpoint{
		{Provider: "test", Model: "m1", Intelligence: floatPtr(100)},
		{Provider: "test", Model: "m2", Intelligence: floatPtr(100)},
	}}
	dir := t.TempDir()
	dbPath := filepath.Join(dir, defaultCooldownDBName)
	ep := &ModelEndpoint{Provider: "test", Model: "m1"}

	store, err := openCooldownStore(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.apply(cooldownDiff{
		upsertCooldowns: map[string]CooldownEntry{
			ep.Key(): {Expiry: time.Now().Add(time.Hour), StatusCode: 500, ErrorCount: 9, LastError: "boom"},
		},
	}, time.Now()); err != nil {
		t.Fatalf("apply: %v", err)
	}
	store.close()

	router := NewRouter(cfg, dbPath)
	defer router.Close()

	clean := 100.0 * (1.0 + defaultTPS*tpsWeight)
	if got := router.PriorityScore(ep); got >= clean/2 {
		t.Fatalf("PriorityScore = %v, want the durable count to divide it below %v (len(ErrorEvents) demotion)", got, clean/2)
	}
	// Still routed to: demotion only ever changes the rank.
	pick, _ := router.SelectEndpoint("smart", "restart-session", false, nil)
	if pick == nil {
		t.Fatal("a demoted endpoint must stay selectable")
	}
	if pick.Equal(*ep) {
		t.Error("9 durable failures must not outrank the clean sibling")
	}
}

// TestFirstAttemptCannotSpendTheWholeBudget pins the reservation that keeps one
// slow attempt from turning every other provider into dead weight. Command
// Code's max_interruption (30s) used to equal the whole 30s budget, so a
// timeout left zero room for a fallback and the request 503'd after a single
// attempt (measured 2026-11-04).
//
// max_interruption is now per-model: every fallback model gets its own fresh
// interruption window instead of inheriting whatever time is left from
// previous models. The first attempt is still capped at two thirds of the
// budget to reserve room for a fallback, but subsequent models get their own
// full per-model window.
func TestFirstAttemptCannotSpendTheWholeBudget(t *testing.T) {
	walk := newBudgetState(time.Now(), 25*time.Second, 0) // budget 60s
	walk.next()
	if got := walk.attemptTimeout(60 * time.Second); got != 40*time.Second {
		t.Fatalf("first attempt timeout = %v, want 40s (two thirds of the 60s budget)", got)
	}

	// After falling back to a new model, that model gets its own full
	// per-model max_interruption window — it is not starved by the time the
	// previous model spent.
	walk.next()
	if got := walk.attemptTimeout(60 * time.Second); got.Round(time.Second) != 60*time.Second {
		t.Fatalf("fallback timeout = %v, want full per-model max_interruption window 60s", got)
	}

	// The floor lives in the gateway's own default attempt budget, not in the
	// walk: requestTimeout never returns less than minContextTimeout, so an
	// attempt the gateway sizes itself is always at least 30s long.
	if got := requestTimeout(4); got < minContextTimeout {
		t.Fatalf("small-request timeout = %v, want at least the %v floor", got, minContextTimeout)
	}
}

// TestLargeContextAttemptAndBudget scales out of the 30s contract above the
// threshold. A prompt that cannot prefill inside 30s used to get only a 20-25s
// attempt and a 30s walk, so the first timeout exhausted the budget and the
// client got a 503 with the healthy providers untried.
func TestLargeContextAttemptAndBudget(t *testing.T) {
	if got, want := requestAttemptTimeout(4), requestTimeout(4); got != want {
		t.Fatalf("small prompt timeout = %v, want the unchanged %v", got, want)
	}
	if got, want := requestAttemptTimeout(350_000), 2*time.Minute; got != want {
		t.Fatalf("350k-token attempt timeout = %v, want %v", got, want)
	}
	if got, want := fallbackBudget(requestAttemptTimeout(350_000)), 4*time.Minute+10*time.Second; got != want {
		t.Fatalf("350k-token walk budget = %v, want %v", got, want)
	}
	walk := newBudgetState(time.Now(), requestAttemptTimeout(350_000), 0)
	walk.next()
	if got := walk.attemptTimeout(2 * time.Minute); got != 2*time.Minute {
		t.Fatalf("first large-context attempt = %v, want the full 2m", got)
	}
	if got := requestAttemptTimeout(10_000_000); got != maxLargeContextAttemptTimeout {
		t.Fatalf("huge prompt timeout = %v, want the %v ceiling", got, maxLargeContextAttemptTimeout)
	}
}
