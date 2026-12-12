package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The Kilo Code gateway (api.kilo.ai) does NOT speak the OpenAI auth shape.
// Measured live on 2026-12-01 with a valid key and one identical request:
//
//	Authorization: Bearer <key>  -> 401 {"error":{"code":"INVALID_TOKEN",
//	                                  "message":"Your authentication token is
//	                                  invalid. Please sign in again."}}
//	Authorization: <key>          -> 200 {"id":"gen-...","object":"chat.completion"}
//
// The key was never dead. The gateway reported a wrong header shape as a dead
// credential, which demoted every kilocode endpoint in every chain and sent
// real traffic to the fallback providers instead.

// kiloGatewayStub answers exactly like the real Kilo gateway: the bare token
// is served, `Bearer <token>` is refused with INVALID_TOKEN.
func kiloGatewayStub(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if auth == "Bearer "+testKiloKey {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"code":"INVALID_TOKEN","message":"Your authentication token is invalid. Please sign in again."},"error_type":"authentication_required"}`))
			return
		}
		if auth != testKiloKey {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"code":"INVALID_TOKEN"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"gen-test","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
}

const testKiloKey = "test-kilo-token"

func TestKilocodeAuthHeaderShape(t *testing.T) {
	ctx := context.Background()
	body := []byte(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`)

	buildAuth := func(t *testing.T, pc ProviderConfig, provider string) string {
		t.Helper()
		t.Setenv("TEST_KILO_KEY", testKiloKey)
		pc.APIKeyEnv = "TEST_KILO_KEY"
		proxy := NewProxy(&Config{Providers: map[string]ProviderConfig{provider: pc}})
		req, err := proxy.buildRequest(ctx, body,
			ModelEndpoint{Provider: provider, Model: "some/model:free"},
			&pc, false, "ctx:test", nil)
		if err != nil {
			t.Fatalf("buildRequest: %v", err)
		}
		return req.Header.Get("Authorization")
	}

	t.Run("kilo gateway host gets the bare token", func(t *testing.T) {
		got := buildAuth(t, ProviderConfig{URL: "https://api.kilo.ai/api/gateway/v1"}, "kilocode")
		if got != testKiloKey {
			t.Errorf("Authorization = %q, want the bare token %q (a Bearer prefix is answered with 401 INVALID_TOKEN)", got, testKiloKey)
		}
	})

	t.Run("explicit raw style on a custom host", func(t *testing.T) {
		got := buildAuth(t, ProviderConfig{URL: "https://kilo.example.com/v1", AuthStyle: "raw"}, "kilocode-custom")
		if got != testKiloKey {
			t.Errorf("Authorization = %q, want the bare token %q", got, testKiloKey)
		}
	})

	t.Run("explicit bearer style overrides the kilo host", func(t *testing.T) {
		got := buildAuth(t, ProviderConfig{URL: "https://api.kilo.ai/api/gateway/v1", AuthStyle: "bearer"}, "kilocode")
		if got != "Bearer "+testKiloKey {
			t.Errorf("Authorization = %q, want %q", got, "Bearer "+testKiloKey)
		}
	})

	t.Run("every other provider keeps the bearer scheme", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			url  string
		}{
			{"nvidia", "https://integrate.api.nvidia.com/v1"},
			{"openai", "https://api.openai.com/v1"},
			{"gemini", "https://generativelanguage.googleapis.com/v1beta/openai"},
			{"opencode", "https://opencode.ai/inference/openai/v1"},
			{"commandcode", "https://api.commandcode.ai"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got := buildAuth(t, ProviderConfig{URL: tc.url}, tc.name)
				if got != "Bearer "+testKiloKey {
					t.Errorf("Authorization = %q, want %q", got, "Bearer "+testKiloKey)
				}
			})
		}
	})
}

// TestKilocodeAuthOnTheWire drives a full upstream attempt through the proxy
// against a stub that behaves like the real gateway, so the assertion is on
// the bytes that leave the process, not on a helper's return value.
func TestKilocodeAuthOnTheWire(t *testing.T) {
	srv := kiloGatewayStub(t)
	defer srv.Close()

	t.Setenv("TEST_KILO_KEY", testKiloKey)
	// The stub is on 127.0.0.1, so the Kilo host detection cannot see it; the
	// explicit style is what the deployed kilocode provider carries.
	pc := ProviderConfig{URL: srv.URL + "/v1", APIKeyEnv: "TEST_KILO_KEY", AuthStyle: "raw"}
	cfg := &Config{Providers: map[string]ProviderConfig{"kilocode": pc}}
	proxy := NewProxy(cfg)

	body := []byte(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`)
	resp, cancel, err := proxy.Forward(context.Background(), body,
		ModelEndpoint{Provider: "kilocode", Model: "some/model:free"}, "ctx:test", nil)
	if err != nil {
		t.Fatalf("Forward: %v", err)
	}
	defer cancel()
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", resp.StatusCode, raw)
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode body: %v (%s)", err, raw)
	}
	if len(out.Choices) == 0 || out.Choices[0].Message.Content != "ok" {
		t.Errorf("body = %s, want the stub's answer", raw)
	}
}

// TestKilocodeAuthStyleRejected pins the config-time refusal: an unknown
// auth_style must fail loudly instead of silently reverting to the bearer
// default, which is how a typo would reintroduce INVALID_TOKEN.
func TestKilocodeAuthStyleRejected(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://example.com/v1", APIKeyEnv: "K", AuthStyle: "tokn"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}},
		},
	}
	if err := cfg.validate(); err == nil {
		t.Fatal("validate() accepted an unknown auth_style, want an error")
	} else if !strings.Contains(err.Error(), "auth_style") {
		t.Errorf("validate() error = %v, want it to name auth_style", err)
	}
}

// TestRealConfigKilocodeUsesRawAuth pins the deployed config: the kilocode
// provider must present its key the way the Kilo gateway accepts it, whether
// that comes from the explicit auth_style or from the URL.
func TestRealConfigKilocodeUsesRawAuth(t *testing.T) {
	raw, err := os.ReadFile("config.yaml")
	if err != nil {
		t.Skipf("config.yaml not available: %v", err)
	}
	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("parse config.yaml: %v", err)
	}
	pc, ok := cfg.Providers["kilocode"]
	if !ok {
		t.Skip("config.yaml has no kilocode provider")
	}
	if got := pc.authStyle(); got != authStyleRaw {
		t.Errorf("kilocode auth style = %q, want %q (the Kilo gateway answers a Bearer prefix with 401 INVALID_TOKEN)", got, authStyleRaw)
	}
	if got := pc.AuthHeader("secret-key"); got != "secret-key" {
		t.Errorf("kilocode Authorization = %q, want the bare token", got)
	}
}

func TestIsKiloGatewayURL(t *testing.T) {
	cases := map[string]bool{
		"https://api.kilo.ai/api/gateway/v1":                      true,
		"https://kilo.ai/v1":                                      true,
		"https://api.kilocode.ai/v1":                              true,
		"https://gateway.kilo.ai/v1":                              true,
		"https://api.kilo.ai.evil.example/v1":                     false,
		"https://notkilo.ai/v1":                                   false,
		"https://integrate.api.nvidia.com/v1":                     false,
		"https://opencode.ai/inference/openai/v1":                 false,
		"https://generativelanguage.googleapis.com/v1beta/openai": false,
	}
	for raw, want := range cases {
		if got := isKiloGatewayURL(raw); got != want {
			t.Errorf("isKiloGatewayURL(%q) = %v, want %v", raw, got, want)
		}
	}
}
