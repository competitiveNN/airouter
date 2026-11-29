package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHandleAdminChainsGetAndPut(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4"},
				},
			},
		},
	}
	g := dashboardTestGateway(t, cfg)

	// GET /admin/chains
	req := httptest.NewRequest(http.MethodGet, "/admin/chains?api_key=secret", nil)
	w := httptest.NewRecorder()
	g.HandleAdminChains(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("GET /admin/chains status = %d, want 200", w.Code)
	}

	var chains map[string][]ModelEndpoint
	if err := json.NewDecoder(w.Body).Decode(&chains); err != nil {
		t.Fatal(err)
	}
	if len(chains["smart"]) != 1 || chains["smart"][0].Model != "gpt-4" {
		t.Fatalf("unexpected chains GET response: %+v", chains)
	}

	// PUT /admin/chains
	newChains := map[string][]ModelEndpoint{
		"smart": {
			{Provider: "openai", Model: "gpt-4-turbo"},
			{Provider: "openai", Model: "gpt-4"},
		},
	}
	bodyBytes, _ := json.Marshal(newChains)
	putReq := httptest.NewRequest(http.MethodPut, "/admin/chains?api_key=secret", bytes.NewReader(bodyBytes))
	putReq.Header.Set("Content-Type", "application/json")
	putW := httptest.NewRecorder()
	g.HandleAdminChains(putW, putReq)

	if putW.Code != http.StatusOK {
		t.Fatalf("PUT /admin/chains status = %d, want 200 (resp: %s)", putW.Code, putW.Body.String())
	}

	// Verify update took effect
	getReq2 := httptest.NewRequest(http.MethodGet, "/admin/chains?api_key=secret", nil)
	getW2 := httptest.NewRecorder()
	g.HandleAdminChains(getW2, getReq2)
	json.NewDecoder(getW2.Body).Decode(&chains)
	if len(chains["smart"]) != 2 || chains["smart"][0].Model != "gpt-4-turbo" {
		t.Fatalf("chain update failed to persist: %+v", chains)
	}
}

func TestHandleAdminChainsRequiresAuth(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)

	req := httptest.NewRequest(http.MethodGet, "/admin/chains", nil)
	w := httptest.NewRecorder()
	g.HandleAdminChains(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

func TestHandleAdminChainsRejectsEmptyChain(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4"},
				},
			},
		},
	}
	g := dashboardTestGateway(t, cfg)

	emptyChains := map[string][]ModelEndpoint{
		"smart": {},
	}
	bodyBytes, _ := json.Marshal(emptyChains)
	putReq := httptest.NewRequest(http.MethodPut, "/admin/chains?api_key=secret", bytes.NewReader(bodyBytes))
	putReq.Header.Set("Content-Type", "application/json")
	putW := httptest.NewRecorder()
	g.HandleAdminChains(putW, putReq)

	if putW.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", putW.Code)
	}
}
