package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func xcChain(provider string, n int) []ModelEndpoint {
	chain := make([]ModelEndpoint, 0, n)
	for i := 0; i < n; i++ {
		chain = append(chain, ModelEndpoint{
			Provider: provider,
			Model:    fmt.Sprintf("%s-%d", provider, i),
		})
	}
	return chain
}

const xcOKBody = `{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`

// TestExhaustedSessionCyclesItsOwnChain pins the two halves of the contract
// that replaced the old session retry budget:
//
//  1. a session is NEVER migrated to a substitute profile — the client asked
//     for `smart` and every attempt stays inside `smart`; and
//  2. a failed pass of the chain does not produce a degraded 200 — the chain
//     is cycled until an endpoint actually answers.
//
// The old per-session retry counter broke both: after 20 requests it degraded
// every further request from that session, healthy upstreams included, and a
// degraded answer is precisely what makes a client retry the same body forever.
func TestExhaustedSessionCyclesItsOwnChain(t *testing.T) {
	var smartHits, workHits int32
	smart := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Fail the first full pass of the smart chain, then answer.
		if atomic.AddInt32(&smartHits, 1) <= 2 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(429)
			fmt.Fprint(w, `{"error":{"message":"rate limited"}}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		fmt.Fprint(w, xcOKBody)
	}))
	defer smart.Close()
	work := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&workHits, 1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		fmt.Fprint(w, xcOKBody)
	}))
	defer work.Close()

	cfg := &Config{
		// k=1 keeps the first pick on the configured head, so the fallback
		// walk is strictly ranked order.
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"smart": {URL: smart.URL},
			"work":  {URL: work.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: xcChain("smart", 2)},
			"work":  {Chain: xcChain("work", 2)},
		},
	}
	gateway := NewGatewayContext(NewRouter(cfg, ""), NewProxy(cfg), cfg, "", "", true)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200 from the cycled smart chain, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("expected the real completion after cycling, got: %s", rec.Body.String())
	}
	if got := atomic.LoadInt32(&smartHits); got < 3 {
		t.Errorf("expected the smart chain to be walked past its first failed pass (>=3 hits), got %d", got)
	}
	if got := atomic.LoadInt32(&workHits); got != 0 {
		t.Errorf("the work chain was contacted %d times; a smart request must never switch profile", got)
	}
}

// TestRepeatedIdenticalRequestsNeverDegrade pins the exact defect the session
// retry budget caused: the session id is derived from the request body, so a
// client that sends the same body repeatedly lands on one session. That
// session must never accumulate a debt that degrades later requests while
// every upstream is healthy.
func TestRepeatedIdenticalRequestsNeverDegrade(t *testing.T) {
	var hits int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		fmt.Fprint(w, xcOKBody)
	}))
	defer backend.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"smart": {URL: backend.URL}},
		Models: map[string]ModelConfig{
			"smart": {Chain: xcChain("smart", 1)},
		},
	}
	gateway := NewGatewayContext(NewRouter(cfg, ""), NewProxy(cfg), cfg, "", "", true)

	// Far past the old DefaultSessionRetryBudget of 20.
	for i := 0; i < 40; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()
		gateway.HandleChatCompletions(rec, req)
		if rec.Code != 200 {
			t.Fatalf("request %d: expected 200, got %d: %s", i, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"content":"ok"`) {
			t.Fatalf("request %d: expected the healthy completion, got: %s", i, rec.Body.String())
		}
	}
	if got := atomic.LoadInt32(&hits); got != 40 {
		t.Errorf("expected every one of the 40 requests to reach the upstream, got %d hits", got)
	}
}

// TestAuthRefusalRotatesToTheProvidersOtherKey pins the API-key half of the
// retry contract: an expired key on one of a provider's sibling keys is a KEY
// fault, not a request fault, so the walk continues to the provider's other
// keys for the same model instead of telling the client to try again.
func TestAuthRefusalRotatesToTheProvidersOtherKey(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != "Bearer live-key" {
			w.WriteHeader(401)
			fmt.Fprint(w, `{"error":{"message":"invalid api key"}}`)
			return
		}
		w.WriteHeader(200)
		fmt.Fprint(w, xcOKBody)
	}))
	defer backend.Close()

	t.Setenv("DEAD_KEY", "dead-key")
	t.Setenv("LIVE_KEY", "live-key")
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"nvidia":  {URL: backend.URL, APIKeyEnv: "DEAD_KEY"},
			"nvidia2": {URL: backend.URL, APIKeyEnv: "LIVE_KEY"},
		},
		Models: map[string]ModelConfig{
			// The same model on two of the provider's API keys, emitted
			// consecutively like the shipped nvidia/nvidia2/nvidia3 trio.
			"smart": {Chain: []ModelEndpoint{
				{Provider: "nvidia", Model: "m"},
				{Provider: "nvidia2", Model: "m"},
			}},
		},
	}
	gateway := NewGatewayContext(NewRouter(cfg, ""), NewProxy(cfg), cfg, "", "", true)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("expected the completion from the live key, got: %s", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "Please try your request again") {
		t.Fatalf("the walk surfaced a client error instead of rotating keys: %s", rec.Body.String())
	}
}
