package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The Kilo Code gateway (api.kilo.ai) does NOT speak the OpenAI auth shape.
// Measured live on 2026-12-12 with the configured key and one identical
// request per variant:
//
//	no Authorization header        -> 200 (free models; paid need x-api-key)
//	x-api-key: <key>               -> 200
//	Authorization: <key> (bare)    -> 401 {"error":"invalid_token","success":false}
//	Authorization: Bearer <key>    -> 401 INVALID_TOKEN (historical body)
//	Authorization: <empty>         -> 401 {"error":"invalid_token",...}
//
// The Dec-1 reading ("bare token works") inverted: the gateway now treats
// the PRESENCE of an Authorization header as a dead credential. The key
// was never dead. Sending Authorization demoted every kilocode endpoint in
// every chain (10 models at error counts 11-100, zero successes, all with
// the invalid_token body) and sent real traffic to the fallback providers.

// kiloGatewayStub answers exactly like the real Kilo gateway measured
// 2026-12-12: any Authorization header is refused with invalid_token; the
// token in x-api-key (or no credential on a free model) is served.
func kiloGatewayStub(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, present := r.Header["Authorization"]; present {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_token","success":false}`))
			return
		}
		if key := r.Header.Get("X-Api-Key"); key != "" && key != testKiloKey {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_token","success":false}`))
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

	buildReq := func(t *testing.T, pc ProviderConfig, provider string) *http.Request {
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
		return req
	}

	t.Run("kilo gateway host gets x-api-key and no Authorization", func(t *testing.T) {
		req := buildReq(t, ProviderConfig{URL: "https://api.kilo.ai/api/gateway/v1"}, "kilocode")
		if got := req.Header.Get("Authorization"); got != "" {
			t.Errorf("Authorization = %q, want absent (any Authorization is answered 401 invalid_token)", got)
		}
		if _, present := req.Header["Authorization"]; present {
			t.Error("Authorization header present on a kilo request, want absent entirely")
		}
		if got := req.Header.Get("X-Api-Key"); got != testKiloKey {
			t.Errorf("X-Api-Key = %q, want %q", got, testKiloKey)
		}
	})

	t.Run("explicit x-api-key style on a custom host", func(t *testing.T) {
		req := buildReq(t, ProviderConfig{URL: "https://kilo.example.com/v1", AuthStyle: "x-api-key"}, "kilocode-custom")
		if got := req.Header.Get("Authorization"); got != "" {
			t.Errorf("Authorization = %q, want absent", got)
		}
		if got := req.Header.Get("X-Api-Key"); got != testKiloKey {
			t.Errorf("X-Api-Key = %q, want %q", got, testKiloKey)
		}
	})

	t.Run("explicit raw style still sends the bare token", func(t *testing.T) {
		req := buildReq(t, ProviderConfig{URL: "https://kilo.example.com/v1", AuthStyle: "raw"}, "kilocode-custom")
		if got := req.Header.Get("Authorization"); got != testKiloKey {
			t.Errorf("Authorization = %q, want the bare token %q", got, testKiloKey)
		}
	})

	t.Run("explicit bearer style overrides the kilo host", func(t *testing.T) {
		req := buildReq(t, ProviderConfig{URL: "https://api.kilo.ai/api/gateway/v1", AuthStyle: "bearer"}, "kilocode")
		if got := req.Header.Get("Authorization"); got != "Bearer "+testKiloKey {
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
				req := buildReq(t, ProviderConfig{URL: tc.url}, tc.name)
				if got := req.Header.Get("Authorization"); got != "Bearer "+testKiloKey {
					t.Errorf("Authorization = %q, want %q", got, "Bearer "+testKiloKey)
				}
			})
		}
	})

	t.Run("provider header overrides cannot reintroduce Authorization on kilo", func(t *testing.T) {
		pc := ProviderConfig{
			URL:     "https://api.kilo.ai/api/gateway/v1",
			Headers: map[string]string{"Authorization": "Bearer poison", "X-Api-Key": "poison"},
		}
		req := buildReq(t, pc, "kilocode")
		if _, present := req.Header["Authorization"]; present {
			t.Errorf("Authorization reintroduced by provider headers: %q", req.Header.Get("Authorization"))
		}
		if got := req.Header.Get("X-Api-Key"); got != testKiloKey {
			t.Errorf("X-Api-Key = %q, want %q (the style re-applies after overrides)", got, testKiloKey)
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
	pc := ProviderConfig{URL: srv.URL + "/v1", APIKeyEnv: "TEST_KILO_KEY", AuthStyle: "x-api-key"}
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

// TestAuthShapeRetryResendsWithXAPIKey pins the recovery path: a request
// built with a stale shape (bare/Bearer Authorization) that meets Kilo's
// invalid_token is resent ONCE with x-api-key and no Authorization, and the
// caller sees the retry's answer -- not the refusal. A genuine dead key
// (x-api-key correct, still 401 invalid_token) is NOT blessed: the walk
// sees the 401 and the key rotation proceeds.
func TestAuthShapeRetryResendsWithXAPIKey(t *testing.T) {
	t.Setenv("TEST_KILO_KEY", testKiloKey)

	t.Run("stale raw shape recovers on the retry", func(t *testing.T) {
		srv := kiloGatewayStub(t)
		defer srv.Close()
		// The pre-fix deployed shape: bare token in Authorization.
		pc := ProviderConfig{URL: srv.URL + "/v1", APIKeyEnv: "TEST_KILO_KEY", AuthStyle: "raw"}
		proxy := NewProxy(&Config{Providers: map[string]ProviderConfig{"kilocode": pc}})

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
			t.Fatalf("status = %d, want 200 after the shape retry; body = %s", resp.StatusCode, raw)
		}
	})

	t.Run("stale bearer shape recovers on the retry", func(t *testing.T) {
		srv := kiloGatewayStub(t)
		defer srv.Close()
		pc := ProviderConfig{URL: srv.URL + "/v1", APIKeyEnv: "TEST_KILO_KEY", AuthStyle: "bearer"}
		proxy := NewProxy(&Config{Providers: map[string]ProviderConfig{"kilocode": pc}})

		body := []byte(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`)
		resp, cancel, err := proxy.Forward(context.Background(), body,
			ModelEndpoint{Provider: "kilocode", Model: "some/model:free"}, "ctx:test", nil)
		if err != nil {
			t.Fatalf("Forward: %v", err)
		}
		defer cancel()
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200 after the shape retry", resp.StatusCode)
		}
	})

	t.Run("a dead key stays a 401 after the retry", func(t *testing.T) {
		srv := kiloGatewayStub(t)
		defer srv.Close()
		t.Setenv("TEST_DEAD_KEY", "not-the-token")
		pc := ProviderConfig{URL: srv.URL + "/v1", APIKeyEnv: "TEST_DEAD_KEY"}
		proxy := NewProxy(&Config{Providers: map[string]ProviderConfig{"kilocode": pc}})

		body := []byte(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`)
		resp, cancel, err := proxy.Forward(context.Background(), body,
			ModelEndpoint{Provider: "kilocode", Model: "some/model:free"}, "ctx:test", nil)
		if err != nil {
			t.Fatalf("Forward: %v", err)
		}
		defer cancel()
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401 for a genuinely dead key; body = %s", resp.StatusCode, raw)
		}
	})
}

func TestIsAuthShapeFailure(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{"kilo lowercase", 401, `{"error":"invalid_token","success":false}`, true},
		{"kilo historical", 401, `{"error":{"code":"INVALID_TOKEN","message":"Your authentication token is invalid. Please sign in again."},"error_type":"authentication_required"}`, true},
		{"403 variant", 403, `{"error":"invalid_token"}`, true},
		{"generic 401", 401, `{"error":{"message":"Invalid API key"}}`, false},
		{"bare unauthorized", 401, `unauthorized`, false},
		{"200 with the words", 200, `{"error":"invalid_token"}`, false},
		{"429", 429, `invalid_token`, false},
		{"empty body", 401, ``, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isAuthShapeFailure(tc.status, []byte(tc.body)); got != tc.want {
				t.Errorf("isAuthShapeFailure(%d, %q) = %v, want %v", tc.status, tc.body, got, tc.want)
			}
		})
	}
}

// TestAuthShapeErrorSkipsDemotion pins the accounting half of the fix: a
// ProviderError carrying an auth-shape refusal is recognised by every
// surface's demotion guard, so the endpoint keeps its rank. A different
// 401 (dead key) still demotes.
func TestAuthShapeErrorSkipsDemotion(t *testing.T) {
	shape := &ProviderError{StatusCode: 401, Body: []byte(`{"error":"invalid_token","success":false}`)}
	if !isAuthShapeError(shape) {
		t.Error("isAuthShapeError(kilo 401) = false, want true")
	}
	deadKey := &ProviderError{StatusCode: 401, Body: []byte(`{"error":{"message":"Invalid API key"}}`)}
	if isAuthShapeError(deadKey) {
		t.Error("isAuthShapeError(generic 401) = true, want false (a dead key must still demote)")
	}
	if isAuthShapeError(errors.New("boom")) {
		t.Error("isAuthShapeError(bare error) = true, want false")
	}
	if isAuthShapeError(nil) {
		t.Error("isAuthShapeError(nil) = true, want false")
	}
	if got := failoverReasonOf(shape, 0, ""); got != FailoverAuthShape {
		t.Errorf("failover reason = %q, want %q", got, FailoverAuthShape)
	}
}

// TestKilocodeAuthStyleRejected pins the config-time refusal: an unknown
// auth_style must fail loudly instead of silently reverting to the bearer
// default, which is how a typo would reintroduce invalid_token.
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

// TestRealConfigKilocodeUsesXAPIKeyAuth pins the deployed config: the
// kilocode provider must present its key the way the Kilo gateway accepts
// it, whether that comes from the explicit auth_style or from the URL.
func TestRealConfigKilocodeUsesXAPIKeyAuth(t *testing.T) {
	raw, err := os.ReadFile("../config.yaml")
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
	if got := pc.authStyle(); got != authStyleXAPIKey {
		t.Errorf("kilocode auth style = %q, want %q (the Kilo gateway answers any Authorization header with 401 invalid_token)", got, authStyleXAPIKey)
	}
	if got := pc.AuthHeader("secret-key"); got != "" {
		t.Errorf("kilocode Authorization = %q, want empty (the key travels in x-api-key)", got)
	}
	req, _ := http.NewRequest(http.MethodPost, pc.URL+"/chat/completions", nil)
	pc.ApplyAuth(req, "secret-key")
	if got := req.Header.Get("X-Api-Key"); got != "secret-key" {
		t.Errorf("kilocode X-Api-Key = %q, want the bare token", got)
	}
	if _, present := req.Header["Authorization"]; present {
		t.Errorf("kilocode Authorization present (%q), want absent", req.Header.Get("Authorization"))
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
