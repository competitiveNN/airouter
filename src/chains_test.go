package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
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

// TestHandleAdminChainsPutNeverTouchesRepoConfig is the regression guard for
// the live config.yaml being clobbered by `go test`: dashboardTestGateway used
// to pass the relative path "config.yaml" as configPath, so a successful PUT
// /admin/chains persisted the test's 2-model stub over the repo-root config.
// The PUT must persist only to the gateway's own (temp) config path.
func TestHandleAdminChainsPutNeverTouchesRepoConfig(t *testing.T) {
	const repoConfig = "../config.yaml"
	before, beforeErr := os.ReadFile(repoConfig)

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "openai", Model: "gpt-4"}}},
		},
	}
	g := dashboardTestGateway(t, cfg)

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

	after, afterErr := os.ReadFile(repoConfig)
	if beforeErr == nil {
		if afterErr != nil {
			t.Fatalf("repo-root %s existed before the PUT but is gone after", repoConfig)
		}
		if !bytes.Equal(before, after) {
			t.Fatalf("repo-root %s changed by PUT /admin/chains: was %d bytes, now %d bytes", repoConfig, len(before), len(after))
		}
	} else if afterErr == nil {
		t.Fatalf("PUT /admin/chains created repo-root %s that did not exist before", repoConfig)
	}
}
