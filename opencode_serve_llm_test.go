//go:build opencode_serve

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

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
