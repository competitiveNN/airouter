//go:build opencode_serve

package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// capturedRequest is what the fake upstream saw.
type capturedRequest struct {
	Tools  []string
	Header http.Header
	Body   map[string]any
}

type upstreamRecorder struct {
	mu       sync.Mutex
	requests []capturedRequest
}

func (r *upstreamRecorder) record(req *http.Request, body map[string]any) {
	tools := []string{}
	for _, raw := range reqTools(body) {
		tools = append(tools, raw)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, capturedRequest{
		Tools:  tools,
		Header: req.Header.Clone(),
		Body:   body,
	})
}

// reqTools returns the tool names from a chat-completions body. The gate
// nests them under "function"; the responses shape keeps them flat.
func reqTools(body map[string]any) []string {
	out := []string{}
	raw, ok := body["tools"].([]any)
	if !ok {
		return out
	}
	for _, item := range raw {
		tool, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if fn, ok := tool["function"].(map[string]any); ok {
			if name, ok := fn["name"].(string); ok {
				out = append(out, name)
			}
			continue
		}
		if name, ok := tool["name"].(string); ok {
			out = append(out, name)
		}
	}
	return out
}

func (r *upstreamRecorder) last() (capturedRequest, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.requests) == 0 {
		return capturedRequest{}, false
	}
	return r.requests[len(r.requests)-1], true
}

// newProviderServer starts a fake upstream and returns a provider server
// wired to it, plus the recorder of what the upstream saw.
func newProviderServer(t *testing.T, providers map[string]ProviderConfig, models map[string]ModelConfig) (*osProviderServer, *upstreamRecorder) {
	t.Helper()
	rec := &upstreamRecorder{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body := map[string]any{}
		_ = json.Unmarshal(raw, &body)
		rec.record(r, body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"hi"}}]}`))
	}))
	t.Cleanup(upstream.Close)

	for name, pc := range providers {
		pc.URL = upstream.URL
		providers[name] = pc
	}
	cfg := &Config{Providers: providers, Models: models}
	srv := newOSProviderServer(cfg, 2)
	return srv, rec
}

// TestProviderServerResolvesProviderModelIDs pins that a provider/model id
// is split into its provider and the upstream model, and that anything else
// is refused instead of being forwarded.
func TestProviderServerResolvesProviderModelIDs(t *testing.T) {
	providers := map[string]ProviderConfig{
		"fake": {URL: "http://127.0.0.1:1"},
	}
	models := map[string]ModelConfig{
		"fast": {Chain: []ModelEndpoint{{Provider: "fake", Model: "fake-model"}}},
	}
	srv, _ := newProviderServer(t, providers, models)

	provider, upstreamModel, ok := srv.resolveModel("fake/fake-model")
	if !ok || provider != "fake" || upstreamModel != "fake-model" {
		t.Fatalf("resolveModel = (%q, %q, %v), want (fake, fake-model, true)", provider, upstreamModel, ok)
	}
	for _, id := range []string{"fake-model", "unknown/fake-model", "fake/", "/fake-model"} {
		if _, _, ok := srv.resolveModel(id); ok {
			t.Errorf("resolveModel(%q) accepted the id, want it refused", id)
		}
	}

	rr := httptest.NewRecorder()
	srv.handleModels(rr, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /v1/models status = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), `"fake/fake-model"`) {
		t.Errorf("GET /v1/models = %s, want it to advertise fake/fake-model", rr.Body.String())
	}
}

// TestProviderServerRefusesUnknownModel pins that an id the config does not
// cover is refused with 404 and never reaches an upstream.
func TestProviderServerRefusesUnknownModel(t *testing.T) {
	providers := map[string]ProviderConfig{"fake": {URL: "http://127.0.0.1:1"}}
	models := map[string]ModelConfig{
		"fast": {Chain: []ModelEndpoint{{Provider: "fake", Model: "fake-model"}}},
	}
	srv, rec := newProviderServer(t, providers, models)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"nope/nope","messages":[{"role":"user","content":"ping"}]}`))
	srv.handleChatCompletions(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404: %s", rr.Code, rr.Body.String())
	}
	if _, seen := rec.last(); seen {
		t.Errorf("the upstream saw a request for an unknown model")
	}
}

// TestProviderServerCallsKeylessProvider pins that a provider without
// configured API keys is still called once: the key resolves to the empty
// string and the provider's auth style decides what to send. Counting zero
// keys would skip the upstream and answer 502.
func TestProviderServerCallsKeylessProvider(t *testing.T) {
	providers := map[string]ProviderConfig{"fake": {URL: "http://127.0.0.1:1"}}
	models := map[string]ModelConfig{
		"fast": {Chain: []ModelEndpoint{{Provider: "fake", Model: "fake-model"}}},
	}
	srv, rec := newProviderServer(t, providers, models)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"fake/fake-model","messages":[{"role":"user","content":"ping"}]}`))
	srv.handleChatCompletions(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	seen, ok := rec.last()
	if !ok {
		t.Fatalf("the upstream saw no request")
	}
	if seen.Body["model"] != "fake-model" {
		t.Errorf("the upstream saw model %v, want the upstream id fake-model", seen.Body["model"])
	}
}

// TestProviderServerAppliesOpencodeGate pins that the opencode free-tier
// contract is applied to what leaves for an opencode provider: stream forced
// on, the official CLI toolset attached, the system prompt injected and the
// client-attribution headers set. The gateway refuses free models without
// exactly that shape.
func TestProviderServerAppliesOpencodeGate(t *testing.T) {
	t.Setenv("OPENCODE_API_KEY", "test-key")
	providers := map[string]ProviderConfig{
		"opencode": {URL: "http://127.0.0.1:1", APIKeyEnvs: []string{"OPENCODE_API_KEY"}},
	}
	models := map[string]ModelConfig{
		"work": {Chain: []ModelEndpoint{{Provider: "opencode", Model: "big-pickle"}}},
	}
	srv, rec := newProviderServer(t, providers, models)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"opencode/big-pickle","messages":[{"role":"user","content":"ping"}]}`))
	srv.handleChatCompletions(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rr.Code, rr.Body.String())
	}

	seen, ok := rec.last()
	if !ok {
		t.Fatalf("the upstream saw no request")
	}
	if seen.Body["stream"] != true {
		t.Errorf("the upstream saw stream=%v, want the gate to force it on", seen.Body["stream"])
	}
	for name := range opencodeCLINames() {
		found := false
		for _, got := range seen.Tools {
			if got == name {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("the gate did not attach the %q tool", name)
		}
	}
	messages, _ := seen.Body["messages"].([]any)
	if len(messages) < 2 {
		t.Errorf("the upstream saw %d messages, want the system prompt prepended", len(messages))
	} else if first, _ := messages[0].(map[string]any); first == nil || first["role"] != "system" {
		t.Errorf("the first upstream message is %v, want the injected system prompt", messages[0])
	}
	if ses := seen.Header.Get("x-opencode-session"); !strings.HasPrefix(ses, "ses_") {
		t.Errorf("x-opencode-session = %q, want the canonical ses_ form", ses)
	}
	if auth := seen.Header.Get("Authorization"); auth != "Bearer test-key" {
		t.Errorf("Authorization = %q, want the provider key", auth)
	}
}

// TestProviderServerRotatesKeys pins that a provider with several keys is
// tried key by key when one is refused.
func TestProviderServerRotatesKeys(t *testing.T) {
	t.Setenv("PROVIDER_KEY_1", "bad-key")
	t.Setenv("PROVIDER_KEY_2", "good-key")

	var attempts []string
	var mu sync.Mutex
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts = append(attempts, r.Header.Get("Authorization"))
		mu.Unlock()
		if r.Header.Get("Authorization") == "Bearer bad-key" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"invalid key"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"hi"}}]}`))
	}))
	defer upstream.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"fake": {URL: upstream.URL, APIKeyEnvs: []string{"PROVIDER_KEY_1", "PROVIDER_KEY_2"}},
		},
		Models: map[string]ModelConfig{
			"fast": {Chain: []ModelEndpoint{{Provider: "fake", Model: "fake-model"}}},
		},
	}
	srv := newOSProviderServer(cfg, 2)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"fake/fake-model","messages":[{"role":"user","content":"ping"}]}`))
	srv.handleChatCompletions(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(attempts) != 2 {
		t.Fatalf("the upstream saw %d attempts (%v), want the refused key and then the next one", len(attempts), attempts)
	}
	if attempts[0] != "Bearer bad-key" || attempts[1] != "Bearer good-key" {
		t.Errorf("attempts = %v, want the keys in configured order", attempts)
	}
}

// TestForwardChatOversizedUpstreamBodyIsNotTruncated pins the response-body
// cap: an upstream answer larger than maxUpstreamBodyBytes must fail the
// attempt with a 502, never be silently truncated and forwarded as a valid
// completion. io.ReadAll on a bare LimitReader reports EOF at the cap, so
// without the +1 read and the length check the overflow is invisible and the
// client receives a truncated body with a 200.
func TestForwardChatOversizedUpstreamBodyIsNotTruncated(t *testing.T) {
	oversized := make([]byte, maxUpstreamBodyBytes+1)
	for i := range oversized {
		oversized[i] = 'x'
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(oversized)
	}))
	defer upstream.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{"fake": {URL: upstream.URL}},
		Models:    map[string]ModelConfig{},
	}
	srv := newOSProviderServer(cfg, 1)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"fake/fake-model","messages":[{"role":"user","content":"hi"}]}`))
	srv.handleChatCompletions(rr, req)
	if rr.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502; body = %d bytes", rr.Code, rr.Body.Len())
	}
	if rr.Body.Len() != 0 {
		t.Fatalf("failure body = %d bytes, want the oversized body dropped, not forwarded", rr.Body.Len())
	}
}

// TestProviderServerRejectsNonPost pins that the chat endpoint only accepts
// POST.
func TestProviderServerRejectsNonPost(t *testing.T) {
	providers := map[string]ProviderConfig{"fake": {URL: "http://127.0.0.1:1"}}
	srv, _ := newProviderServer(t, providers, map[string]ModelConfig{})

	rr := httptest.NewRecorder()
	srv.handleChatCompletions(rr, httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil))
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rr.Code)
	}
}
