package main

// Context-window eligibility tests.
//
// The router used to hand any endpoint to any request, whatever its advertised
// window. A prompt larger than the chain head's window then produced exactly
// the failure mode the fallback machinery exists to prevent: the upstream
// accepted the connection and stayed silent, the attempt timeout fired, the
// interruption budget was spent on one or two attempts that could never
// succeed, and the client got an error while endpoints that COULD hold the
// prompt sat lower in the chain untouched.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestContextFits(t *testing.T) {
	ep := func(ctx int) *ModelEndpoint { return &ModelEndpoint{Provider: "p", Model: "m", ContextLength: ctx} }
	cases := []struct {
		name   string
		window int
		tokens int
		want   bool
	}{
		{"unknown request size fits", 131072, 0, true},
		{"unknown window stays eligible", 0, 1_000_000, true},
		{"window exactly the prompt", 131072, 131072, true},
		{"prompt past the window", 131072, 131073, false},
		{"prompt inside the window", 1_000_000, 340000, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := contextFits(ep(tc.window), tc.tokens); got != tc.want {
				t.Fatalf("contextFits(window=%d, tokens=%d) = %v, want %v", tc.window, tc.tokens, got, tc.want)
			}
		})
	}
}

// contextTestRouter builds a router over chains with a deterministic first pick
// (top-K jitter width 1 is strictly best-first), so a test that asserts a
// specific endpoint keeps exercising strict ranked order. Jitter itself is
// covered by the priority tests.
func contextTestRouter(t *testing.T, chains map[string][]ModelEndpoint) *Router {
	t.Helper()
	return contextTestRouterPrefs(t, chains, &Preferences{TopKJitter: intPtr(1)})
}

func contextTestRouterPrefs(t *testing.T, chains map[string][]ModelEndpoint, prefs *Preferences) *Router {
	t.Helper()
	cfg := &Config{Preferences: prefs, Providers: map[string]ProviderConfig{}, Models: map[string]ModelConfig{}}
	for name, chain := range chains {
		cfg.Models[name] = ModelConfig{Chain: chain}
	}
	for _, chain := range chains {
		for _, ep := range chain {
			if _, ok := cfg.Providers[ep.Provider]; !ok {
				cfg.Providers[ep.Provider] = ProviderConfig{URL: "http://127.0.0.1:1"}
			}
		}
	}
	r := NewRouter(cfg, "")
	t.Cleanup(r.Close)
	return r
}

// The head of the chain must be skipped when its window cannot hold the prompt,
// and the first endpoint that CAN hold it must be chosen instead.
func TestSelectEndpointSkipsTooSmallContext(t *testing.T) {
	small := ModelEndpoint{Provider: "p", Model: "small", ContextLength: 131072}
	big := ModelEndpoint{Provider: "p", Model: "big", ContextLength: 1000000}
	r := contextTestRouter(t, map[string][]ModelEndpoint{
		"smart": {small, big},
	})

	// A small request still prefers the head of the chain.
	got, _ := r.SelectEndpointForTokens("smart", "s-small", false, map[string]bool{}, 1000)
	if got == nil || got.Model != "small" {
		t.Fatalf("small request chose %+v, want the chain head (small)", got)
	}

	got, _ = r.SelectEndpointForTokens("smart", "s-big", false, map[string]bool{}, 340000)
	if got == nil || got.Model != "big" {
		t.Fatalf("large request chose %+v, want big (the only window that fits)", got)
	}
}

// An endpoint with no advertised window cannot be proven too small, so it stays
// eligible: dropping it would silently remove every model the fetcher has no
// metadata for.
func TestSelectEndpointUnknownWindowStaysEligible(t *testing.T) {
	unknown := ModelEndpoint{Provider: "p", Model: "unknown"}
	big := ModelEndpoint{Provider: "p", Model: "big", ContextLength: 1000000}
	r := contextTestRouter(t, map[string][]ModelEndpoint{"smart": {unknown, big}})

	got, _ := r.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 5_000_000)
	if got == nil || got.Model != "unknown" {
		t.Fatalf("chose %+v, want the head (unknown window is not a verdict)", got)
	}
}

// When the requested chain cannot hold the prompt, the request is rejected
// rather than substituting another chain. The client request is never
// switched to a different profile.
func TestSelectEndpointStaysInsideTheRequestedChain(t *testing.T) {
	small := ModelEndpoint{Provider: "p", Model: "work-only-131k", ContextLength: 131072}
	big := ModelEndpoint{Provider: "p", Model: "large-1m", ContextLength: 1000000}
	r := contextTestRouter(t, map[string][]ModelEndpoint{
		"work":  {small},
		"large": {big},
	})

	// work chain only has 131k context window; 340k prompt doesn't fit.
	// The walk never leaves the requested chain; it returns nil.
	got, _ := r.SelectEndpointForTokens("work", "s", false, map[string]bool{}, 340000)
	if got != nil {
		t.Fatalf("chose %+v, want nil (the walk stays inside the requested chain)", got)
	}
}

// ContextCapacity answers "is this request possible here at all", across every
// chain the walk may substitute into, and does not care about error state.
func TestContextCapacity(t *testing.T) {
	small := ModelEndpoint{Provider: "p", Model: "small", ContextLength: 131072}
	r := contextTestRouter(t, map[string][]ModelEndpoint{
		"work": {small},
	})

	if fits, largest := r.ContextCapacity("work", 340000); fits || largest != 131072 {
		t.Fatalf("ContextCapacity(work, 340k) = (%v, %d), want (false, 131072) for the requested chain alone", fits, largest)
	}
	if fits, largest := r.ContextCapacity("work", 50000); !fits || largest != 131072 {
		t.Fatalf("ContextCapacity(work, 50k) = (%v, %d), want (true, 131072)", fits, largest)
	}
}

// A request nobody can hold is rejected up front with a 400 that names the
// largest window, instead of spending the interruption budget and failing.
func TestChatRejectsOversizedContext(t *testing.T) {
	var upstreamCalls int
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls++
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"))
	}))
	t.Cleanup(backend.Close)

	cfg := &Config{
		Providers: map[string]ProviderConfig{"p": {URL: backend.URL, APIKeyEnv: "TEST_KEY"}},
		Models: map[string]ModelConfig{
			"work": {Chain: []ModelEndpoint{
				{Provider: "p", Model: "m", ContextLength: 131072},
			}},
		},
	}
	t.Setenv("TEST_KEY", "sk-test")
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	proxy := NewProxy(cfg)
	proxy.SetProtocolResolver(router.ProtocolFor)
	g := NewGatewayContext(router, proxy, cfg, "", testGatewayKey, false)

	srv := httptest.NewServer(http.HandlerFunc(g.HandleChatCompletions))
	t.Cleanup(srv.Close)

	// 600k characters of prompt: about 200k estimated tokens (charsPerToken
	// = 3), past the only window in the config (131072).
	body, err := json.Marshal(map[string]any{
		"model":    "work",
		"stream":   true,
		"messages": []map[string]string{{"role": "user", "content": strings.Repeat("x", 600000)}},
	})
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}
	req, _ := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer "+testGatewayKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", resp.StatusCode, out)
	}
	if !strings.Contains(string(out), "context_length_exceeded") {
		t.Fatalf("error code missing: %s", out)
	}
	if !strings.Contains(string(out), "131072") {
		t.Fatalf("error should name the largest available window: %s", out)
	}
	if upstreamCalls != 0 {
		t.Fatalf("upstream was called %d times; an impossible request must not be sent", upstreamCalls)
	}
}

// The guard must not fire for a request that fits: the same config with a short
// prompt has to reach the upstream normally.
func TestChatAcceptsRequestThatFits(t *testing.T) {
	var upstreamCalls int
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`))
	}))
	t.Cleanup(backend.Close)

	cfg := &Config{
		Providers: map[string]ProviderConfig{"p": {URL: backend.URL, APIKeyEnv: "TEST_KEY"}},
		Models: map[string]ModelConfig{
			"work": {Chain: []ModelEndpoint{{Provider: "p", Model: "m", ContextLength: 131072}}},
		},
	}
	t.Setenv("TEST_KEY", "sk-test")
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	proxy := NewProxy(cfg)
	proxy.SetProtocolResolver(router.ProtocolFor)
	g := NewGatewayContext(router, proxy, cfg, "", testGatewayKey, false)

	srv := httptest.NewServer(http.HandlerFunc(g.HandleChatCompletions))
	t.Cleanup(srv.Close)

	req, _ := http.NewRequest(http.MethodPost, srv.URL,
		strings.NewReader(`{"model":"work","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+testGatewayKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		out, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200: %s", resp.StatusCode, out)
	}
	if upstreamCalls != 1 {
		t.Fatalf("upstream calls = %d, want 1", upstreamCalls)
	}
}

// A session that starts on a small-window endpoint and then grows past that
// window must move to an endpoint that fits. This is the shape of a long
// conversation outgrowing the chain head mid-session, and it is why the sticky
// fast path has to consult the window too.
func TestStickySessionMovesWhenPromptOutgrowsWindow(t *testing.T) {
	small := ModelEndpoint{Provider: "p", Model: "small", ContextLength: 131072}
	big := ModelEndpoint{Provider: "p", Model: "big", ContextLength: 1000000}
	r := contextTestRouter(t, map[string][]ModelEndpoint{"smart": {small, big}})

	first, _ := r.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 1000)
	if first == nil || first.Model != "small" {
		t.Fatalf("initial pick = %+v, want the chain head (small)", first)
	}
	got, _ := r.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 340000)
	if got == nil || got.Model != "big" {
		t.Fatalf("grown session chose %+v, want big (the pinned head no longer fits)", got)
	}
	pinned, ok := r.GetSession("s")
	if !ok || pinned.Model != "big" {
		t.Fatalf("session still pinned to %+v (found=%v), want big", pinned, ok)
	}
}

// A grown conversation must not fall back to a model whose window no longer
// fits it. The floor is the peak size the session has presented: once a turn
// grew past the small model's window, later (smaller) turns of the same
// conversation still have to go to the big model, instead of oscillating
// between window classes on every turn.
func TestSessionPromptFloorPreventsReturnToSmallWindow(t *testing.T) {
	small := ModelEndpoint{Provider: "p", Model: "small", ContextLength: 131072}
	big := ModelEndpoint{Provider: "p", Model: "big", ContextLength: 1000000}
	r := contextTestRouter(t, map[string][]ModelEndpoint{"smart": {small, big}})

	first, _ := r.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 1000)
	if first == nil || first.Model != "small" {
		t.Fatalf("initial pick = %+v, want the chain head (small)", first)
	}
	// The conversation grows past the small window and moves to the big model.
	grown, _ := r.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 340000)
	if grown == nil || grown.Model != "big" {
		t.Fatalf("grown session chose %+v, want big", grown)
	}
	// The next turn is SMALLER again (the client trimmed its history, or the
	// estimate dipped). The session must stay on the big model: falling back
	// to the small one is the oscillation the floor exists to prevent.
	shrunk, _ := r.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 1000)
	if shrunk == nil || shrunk.Model != "big" {
		t.Fatalf("shrunk session chose %+v, want big (the floor holds the window class)", shrunk)
	}
	pinned, ok := r.GetSession("s")
	if !ok || pinned.Model != "big" {
		t.Fatalf("session = %+v (found=%v), want it still pinned to big", pinned, ok)
	}
}

// The floor is bounded by the largest window the chain advertises: a peak
// larger than every window must not make the chain unservable, it must only
// narrow the walk to the models that could still hold the conversation.
func TestSessionPromptFloorIsBoundedByLargestWindow(t *testing.T) {
	small := ModelEndpoint{Provider: "p", Model: "small", ContextLength: 131072}
	big := ModelEndpoint{Provider: "p", Model: "big", ContextLength: 1000000}
	r := contextTestRouter(t, map[string][]ModelEndpoint{"smart": {small, big}})

	// A peak past every window on offer (a stale row, or a mis-estimated
	// turn): it is stored as-is and clamped when it is read.
	r.mu.Lock()
	se := r.sessions["s"]
	se.maxPromptTokens = 5_000_000
	r.sessions["s"] = se
	r.mu.Unlock()

	got, _ := r.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 1000)
	if got == nil {
		t.Fatal("no endpoint selected: a floor past every window must not empty the chain")
	}
	if got.Model != "big" {
		t.Fatalf("chose %+v, want big (the only window that fits the clamped floor)", got)
	}
	// And the chain still serves a request that fits.
	again, _ := r.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 1000)
	if again == nil || again.Model != "big" {
		t.Fatalf("second selection = %+v, want big", again)
	}
}

// The floor is durable: a restart must not drop it, or the conversation
// oscillates back to the small model on the first turn after the restart.
func TestSessionPromptFloorSurvivesRestart(t *testing.T) {
	small := ModelEndpoint{Provider: "p", Model: "small", ContextLength: 131072}
	big := ModelEndpoint{Provider: "p", Model: "big", ContextLength: 1000000}
	chains := map[string][]ModelEndpoint{"smart": {small, big}}

	db := filepath.Join(t.TempDir(), "cooldowns.db")
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"p": {URL: "http://127.0.0.1:1"}},
		Models:      map[string]ModelConfig{"smart": {Chain: chains["smart"]}},
	}
	r := NewRouter(cfg, db)
	if got, _ := r.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 340000); got == nil || got.Model != "big" {
		t.Fatalf("first pick = %+v, want big", got)
	}
	r.Close()

	r2 := NewRouter(cfg, db)
	t.Cleanup(r2.Close)
	got, _ := r2.SelectEndpointForTokens("smart", "s", false, map[string]bool{}, 1000)
	if got == nil || got.Model != "big" {
		t.Fatalf("after restart the session chose %+v, want big (the floor must be durable)", got)
	}
}

// A brand-new session's first pick is jittered across the top of the ranked
// chain, so a prompt that only one endpoint can hold must still be handed to
// that endpoint for EVERY session: an eligibility filter that ignored the
// window would let the jitter send some sessions straight to the too-small
// head.
func TestRotationNeverPicksTooSmallHead(t *testing.T) {
	small := ModelEndpoint{Provider: "p", Model: "small", ContextLength: 131072}
	big := ModelEndpoint{Provider: "p", Model: "big", ContextLength: 1000000}
	// No jitter override: the live default tier width must survive the filter.
	r := contextTestRouterPrefs(t, map[string][]ModelEndpoint{"smart": {small, big}}, nil)

	for i := 0; i < 128; i++ {
		id := fmt.Sprintf("rot-%d", i)
		got, _ := r.SelectEndpointForTokens("smart", id, false, map[string]bool{}, 340000)
		if got == nil || got.Model != "big" {
			t.Fatalf("session %s chose %+v, want big", id, got)
		}
	}
}

// The Responses surface must reject an impossible prompt the same way the chat
// surface does, before any upstream call.
func TestResponsesRejectsOversizedContext(t *testing.T) {
	var upstreamCalls int32
	srv := responsesGatewayWith(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&upstreamCalls, 1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"r","object":"response","status":"completed","output":[]}`))
	}, nil, ModelEndpoint{Provider: "openai", Model: "m", ContextLength: 131072})

	body := `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"` +
		strings.Repeat("x", 600000) + `"}]}]}`
	resp := postResponses(t, srv, body)
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", resp.StatusCode, out)
	}
	if !strings.Contains(string(out), "context_length_exceeded") {
		t.Fatalf("error code missing: %s", out)
	}
	if !strings.Contains(string(out), "131072") {
		t.Fatalf("error should name the largest available window: %s", out)
	}
	if n := atomic.LoadInt32(&upstreamCalls); n != 0 {
		t.Fatalf("upstream was called %d times; an impossible request must not be sent", n)
	}
}

// The estimator must not over-size a request by so much that the context filter
// removes the best-ranked endpoints from the walk.
//
// Measured live 2026-12-05: a 550KB request was estimated at ~264k tokens
// (chars/2) and was therefore refused for nvidia:moonshotai/kimi-k3.1-pro
// (262144 window) by a margin of 2k tokens, while the real prompt was ~150k.
// The `smart` walk was left with the six 1M-window endpoints, every one of
// which was answering 429 free-tier refusals, so the ranking never got a say
// and the client timed out. A realistic ratio (chars/3) keeps the same
// endpoint eligible, which is the whole point of the filter.
func TestEstimateTokensFromBodyKeepsRealisticModelsEligible(t *testing.T) {
	text := strings.Repeat("The router should keep the best-ranked endpoint eligible. ", 11000)
	body := []byte(`{"model":"smart","messages":[{"role":"user","content":"` + text + `"}]}`)

	got := estimateTokensFromBody(body)
	// chars/5 .. chars/3 is the realistic band. The old chars/2 estimator
	// answered ~275k for this body, far above the upper bound.
	if lo, hi := len(body)/5, len(body)/3; got < lo || got > hi {
		t.Fatalf("estimateTokensFromBody(%d bytes) = %d, want within [%d,%d] (realistic BPE ratio)", len(body), got, lo, hi)
	}
	if !contextFits(&ModelEndpoint{Provider: "nvidia", Model: "kimi-k3.1-pro", ContextLength: 262144}, got) {
		t.Fatalf("estimate %d tokens excludes a 262144-window endpoint; the walk is left with free-tier models only", got)
	}

	req := &ChatCompletionRequest{Messages: []ChatCompletionMessage{{Role: "user", Content: text}}}
	// The body path measures the whole "messages" span, so it includes the
	// JSON structural overhead and can only be slightly larger -- never
	// smaller, and never by more than a rounding error.
	parsed := estimateTokens(req)
	if parsed > got || float64(got-parsed)/float64(parsed) > 0.01 {
		t.Fatalf("parsed estimate %d vs body estimate %d; the body path must stay within 1%% of the parsed one", parsed, got)
	}
}

// A request that had to leave its pinned endpoint re-pins the session onto the
// endpoint that actually answered, so the next request does not re-trip the
// model that just failed.
func TestRebindSessionOnSuccessMovesTheStickySession(t *testing.T) {
	head := ModelEndpoint{Provider: "p", Model: "head", ContextLength: 262144}
	alt := ModelEndpoint{Provider: "p", Model: "alt", ContextLength: 262144}
	r := contextTestRouter(t, map[string][]ModelEndpoint{"smart": {head, alt}})

	if got, _ := r.SelectEndpointForTokens("smart", "sess", false, map[string]bool{}, 1000); got == nil || got.Model != "head" {
		t.Fatalf("first pick = %+v, want the chain head", got)
	}

	// The walk had to leave the head: the session moves to the endpoint that
	// answered, and the next request starts there instead of on the head.
	r.RebindSessionOnSuccess("sess", alt, map[string]bool{head.Key(): true})
	if got, ok := r.GetSession("sess"); !ok || got.Key() != alt.Key() {
		t.Fatalf("session = %+v, want it re-pinned to alt", got)
	}
	if got, _ := r.SelectEndpointForTokens("smart", "sess", false, map[string]bool{}, 1000); got == nil || got.Model != "alt" {
		t.Fatalf("next selection = %+v, want alt (the endpoint that answered)", got)
	}

	// No fallback means no rebind: a concurrent same-session request must not
	// be dragged off the pinned endpoint by a request that never left it.
	r.RebindSessionOnSuccess("sess", head, map[string]bool{})
	if got, _ := r.GetSession("sess"); got.Key() != alt.Key() {
		t.Fatalf("session = %+v, want alt unchanged when the request never fell back", got)
	}
}
