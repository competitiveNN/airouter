//go:build opencode_serve

package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestUpstreamHeadersAreNotCopiedVerbatim pins that the headers Go's
// transport already consumed do not reach the client.
//
// Go's transport decodes gzip and removes the chunked framing before the body
// is read, so forwarding Content-Encoding or Transfer-Encoding tells the
// client the body is still framed when it is plain bytes: the client either
// fails to parse it or waits for a chunk that is not there.
func TestUpstreamHeadersAreNotCopiedVerbatim(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		body := `{"choices":[{"message":{"role":"assistant","content":"hi"}}]}`
		_, _ = w.Write([]byte(body))
	}))
	defer upstream.Close()

	// A transport that re-injects the hop-by-hop / framing headers Go's
	// standard transport would have stripped, so the skip logic has something
	// to catch.
	transport := &headerInjectingTransport{base: http.DefaultTransport}
	llmHTTPClient = &http.Client{Transport: transport}
	defer func() { llmHTTPClient = nil }()

	llmUpstream = upstream.URL
	llmModel = "m"
	initLLMServing()

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"ping"}]}`))
	handleChatCompletions(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rr.Code, rr.Body.String())
	}
	for _, h := range []string{"Content-Encoding", "Transfer-Encoding", "Connection", "Content-Length"} {
		if got := rr.Header().Get(h); got != "" {
			t.Errorf("response carried %s: %q, want it stripped", h, got)
		}
	}
	if !strings.Contains(rr.Body.String(), `"content":"hi"`) {
		t.Errorf("body = %q, want the completion", rr.Body.String())
	}
}

type headerInjectingTransport struct {
	base http.RoundTripper
}

func (t headerInjectingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(r)
	if err != nil || resp == nil {
		return resp, err
	}
	resp.Header.Set("Content-Encoding", "gzip")
	resp.Header.Set("Transfer-Encoding", "chunked")
	resp.Header.Set("Connection", "close")
	resp.Header.Set("Content-Length", "999")
	return resp, nil
}

func TestLLMHealthEndpoint(t *testing.T) {
	llmModel = "m"
	llmUpstream = ""
	initLLMServing()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	handleHealthLLM(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status=%d", rr.Code)
	}
}

func TestLLMModelsEndpoint(t *testing.T) {
	llmModel = "m"
	llmUpstream = ""
	initLLMServing()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	handleModels(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status=%d", rr.Code)
	}
}

func TestLLMMetricsEndpoint(t *testing.T) {
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	handleMetrics(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status=%d", rr.Code)
	}
}

func TestLLMChatCompletionsNoUpstream(t *testing.T) {
	llmUpstream = ""
	initLLMServing()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	handleChatCompletions(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status=%d want 400", rr.Code)
	}
}
