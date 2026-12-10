package main

// Tests for the config-driven direct API exposure: a provider with
// `api_port` gets its own listener, and providers without it do not.

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestProviderAPIPortParses(t *testing.T) {
	data := []byte(`
providers:
  commandcode:
    url: https://api.commandcode.ai
    api_key_env: FOO
    api_port: 3055
models:
  smart:
    chain:
      - provider: commandcode
        model: cc/one
`)
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		t.Fatalf("parse config: %v", err)
	}
	p, ok := cfg.Providers["commandcode"]
	if !ok {
		t.Fatal("provider commandcode missing")
	}
	if p.APIPort != 3055 {
		t.Errorf("api_port = %d, want 3055", p.APIPort)
	}
}

func directAPITestConfig() *Config {
	return &Config{
		Providers: map[string]ProviderConfig{
			"commandcode": {URL: "https://api.commandcode.ai", APIKeyEnv: "testGatewayKey", APIPort: 3055},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "commandcode", Model: "cc/one", Protocol: "commandcode"}}},
		},
	}
}

func TestDirectAPIServersBuildsListenerPerApiPort(t *testing.T) {
	cfg := directAPITestConfig()
	router := NewRouter(cfg, "")
	g := NewGatewayContext(router, NewProxy(cfg), cfg, "", testGatewayKey, false)
	servers := directAPIServers(cfg, g)
	if len(servers) != 1 {
		t.Fatalf("len(servers) = %d, want 1", len(servers))
	}
	if servers[0].Addr != ":3055" {
		t.Errorf("addr = %s, want :3055", servers[0].Addr)
	}
	if servers[0].Handler == nil {
		t.Error("server has nil handler")
	}
}

func TestDirectAPIServersSkipsProvidersWithoutApiPort(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"commandcode": {URL: "https://api.commandcode.ai", APIKeyEnv: "testGatewayKey"},
		},
		Models: map[string]ModelConfig{},
	}
	router := NewRouter(cfg, "")
	g := NewGatewayContext(router, NewProxy(cfg), cfg, "", testGatewayKey, false)
	if servers := directAPIServers(cfg, g); len(servers) != 0 {
		t.Errorf("len(servers) = %d, want 0", len(servers))
	}
}

func TestDirectAPIServersServesChatCompletions(t *testing.T) {
	up := &ccShimUpstream{respond: func(w http.ResponseWriter, r *http.Request, gen int) {
		_, _ = io.WriteString(w, ccShimNDJSON)
	}}
	ups := httptest.NewServer(up.handler())
	t.Cleanup(ups.Close)

	t.Setenv("testGatewayKey", testGatewayKey)

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"commandcode": {URL: ups.URL, APIKeyEnv: "testGatewayKey", APIPort: 3055},
		},
		Models: map[string]ModelConfig{},
	}
	router := NewRouter(cfg, "")
	g := NewGatewayContext(router, NewProxy(cfg), cfg, "", testGatewayKey, false)

	servers := directAPIServers(cfg, g)
	if len(servers) != 1 {
		t.Fatalf("len(servers) = %d, want 1", len(servers))
	}
	srv := httptest.NewServer(servers[0].Handler)
	t.Cleanup(srv.Close)

	resp := ccShimPost(t, srv, "/v1/chat/completions",
		`{"model":"cc/one","messages":[{"role":"user","content":"hi"}]}`, true)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", resp.StatusCode, out)
	}
	if !strings.Contains(string(out), "Hello") {
		t.Fatalf("completion body missing upstream text: %s", out)
	}
	if !up.sawGenerate() {
		t.Fatal("the fake upstream never saw /alpha/generate: the request was not translated")
	}
}
