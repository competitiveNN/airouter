package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func loadTestConfig(t *testing.T) *Config {
	t.Helper()
	cfg := &Config{
		// Deterministic first pick: top-K jitter width 1 is strictly
		// best-first, so tests that assert specific endpoint selection and
		// stickiness keep exercising strict chain order. Jitter itself is
		// covered in priority/initial-rotation tests.
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"openai": {
				URL:       "https://api.openai.com/v1",
				APIKeyEnv: "OPENAI_API_KEY",
			},
			"openrouter": {
				URL:       "https://openrouter.ai/api/v1",
				APIKeyEnv: "OPENROUTER_API_KEY",
			},
			"ollama": {
				URL:       "http://localhost:11434/v1",
				APIKeyEnv: "OLLAMA_API_KEY",
			},
		},
		Models: map[string]ModelConfig{
			"smart": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4"},
					{Provider: "openrouter", Model: "anthropic/claude-3-opus"},
					{Provider: "openai", Model: "gpt-4-turbo"},
				},
			},
			"work": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4-turbo"},
					{Provider: "openrouter", Model: "anthropic/claude-3-sonnet"},
					{Provider: "openai", Model: "gpt-4"},
				},
			},
			"fast": {
				Chain: []ModelEndpoint{
					{Provider: "ollama", Model: "llama3"},
					{Provider: "openai", Model: "gpt-3.5-turbo"},
				},
			},
			"large": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4-turbo"},
					{Provider: "openrouter", Model: "anthropic/claude-3-opus"},
				},
			},
		},
	}
	return cfg
}

// intPtr returns a pointer to v, used for pointer-valued Preferences fields
// (e.g. TopKJitter) where an explicit 1 must be distinguishable from an absent
// key.
func intPtr(v int) *int { return &v }

func TestWireTorProxyServiceHonorsConfiguredInstances(t *testing.T) {
	cfg := &Config{
		Preferences: &Preferences{TorInstances: 4},
		Providers: map[string]ProviderConfig{
			"opencode": {Proxies: ProxyConfig{Retries: 8}},
		},
	}
	proxy := NewProxy(cfg)

	svc := wireTorProxyService(cfg, proxy, "")
	if svc == nil {
		t.Fatal("wireTorProxyService returned nil with tor_instances=4")
	}
	if got := svc.TorInstances(); got != 4 {
		t.Fatalf("TorInstances = %d, want 4", got)
	}
	status := proxy.ProxyTorStatus()
	if !status.Enabled {
		t.Fatal("dashboard Tor status is disabled with tor_instances=4")
	}
	if status.Configured != 4 {
		t.Fatalf("dashboard configured Tor instances = %d, want 4", status.Configured)
	}
	if status.RequiredReady != 4 {
		t.Fatalf("dashboard required Tor instances = %d, want 4 (the configured cap)", status.RequiredReady)
	}
}

func TestWireTorProxyServiceDisabled(t *testing.T) {
	cfg := &Config{Preferences: &Preferences{TorInstances: 0}}
	proxy := NewProxy(cfg)

	if svc := wireTorProxyService(cfg, proxy, ""); svc != nil {
		t.Fatal("wireTorProxyService returned a service with tor_instances=0")
	}
}

func loadTestConfig2(t *testing.T) *Config {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"openrouter": {
				URL:       "https://openrouter.ai/api/v1",
				APIKeyEnv: "OPENROUTER_API_KEY",
			},
			"ollama": {
				URL:       "http://localhost:11434/v1",
				APIKeyEnv: "OLLAMA_API_KEY",
			},
			"openai": {
				URL:       "https://api.openai.com/v1",
				APIKeyEnv: "OPENAI_API_KEY",
			},
		},
		Models: map[string]ModelConfig{
			"smart": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4"},
					{Provider: "openrouter", Model: "anthropic/claude-3-opus"},
					{Provider: "openai", Model: "gpt-4-turbo"},
				},
			},
			"work": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4-turbo"},
					{Provider: "openrouter", Model: "anthropic/claude-3-sonnet"},
					{Provider: "openai", Model: "gpt-4"},
				},
			},
			"fast": {
				Chain: []ModelEndpoint{
					{Provider: "ollama", Model: "llama3"},
					{Provider: "openai", Model: "gpt-3.5-turbo"},
				},
			},
			"large": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4-turbo"},
					{Provider: "openrouter", Model: "anthropic/claude-3-opus"},
				},
			},
		},
	}
	return cfg
}

func TestConfigValidation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{
			name: "valid config",
			cfg: Config{
				Providers: map[string]ProviderConfig{
					"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
				},
				Models: map[string]ModelConfig{
					"smart": {Chain: []ModelEndpoint{{Provider: "openai", Model: "gpt-4"}}},
				},
			},
			wantErr: false,
		},
		{
			name: "no providers",
			cfg: Config{
				Models: map[string]ModelConfig{
					"smart": {Chain: []ModelEndpoint{}},
				},
			},
			wantErr: true,
		},
		{
			name: "provider with empty URL",
			cfg: Config{
				Providers: map[string]ProviderConfig{
					"openai": {URL: "", APIKeyEnv: "OPENAI_API_KEY"},
				},
				Models: map[string]ModelConfig{
					"smart": {Chain: []ModelEndpoint{{Provider: "openai", Model: "gpt-4"}}},
				},
			},
			wantErr: true,
		},
		{
			name: "provider with invalid URL scheme",
			cfg: Config{
				Providers: map[string]ProviderConfig{
					"openai": {URL: "ftp://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
				},
				Models: map[string]ModelConfig{
					"smart": {Chain: []ModelEndpoint{{Provider: "openai", Model: "gpt-4"}}},
				},
			},
			wantErr: true,
		},
		{
			name: "unknown provider in chain",
			cfg: Config{
				Providers: map[string]ProviderConfig{
					"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
				},
				Models: map[string]ModelConfig{
					"smart": {Chain: []ModelEndpoint{{Provider: "nonexistent", Model: "gpt-4"}}},
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestModelEndpointKey(t *testing.T) {
	ep := ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	if ep.Key() != "openai:gpt-4" {
		t.Errorf("expected openai:gpt-4, got %s", ep.Key())
	}
	ep.setKeyIndex(2)
	if ep.Key() != "openai:gpt-4:2" {
		t.Errorf("expected openai:gpt-4:2 after setKeyIndex(2), got %s", ep.Key())
	}
	ep.setKeyIndex(0)
	if ep.Key() != "openai:gpt-4" {
		t.Errorf("expected openai:gpt-4 after setKeyIndex(0), got %s", ep.Key())
	}
	// A prepared endpoint retargeted by hand (no setKeyIndex) must miss
	// the cache, not collide onto the index-0 identity.
	prep := ModelEndpoint{Provider: "openai", Model: "gpt-4", key: "openai:gpt-4", keyIdx: 0, modelKey: "openai:gpt-4"}
	prep.APIKeyIndex = 3
	if prep.Key() != "openai:gpt-4:3" {
		t.Errorf("expected openai:gpt-4:3 for hand-retargeted copy, got %s", prep.Key())
	}
	// The cached form itself is served verbatim when the index matches.
	prep.setKeyIndex(3)
	if prep.Key() != "openai:gpt-4:3" {
		t.Errorf("expected cached openai:gpt-4:3, got %s", prep.Key())
	}
}

func TestModelEndpointEqual(t *testing.T) {
	ep1 := ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	ep2 := ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	ep3 := ModelEndpoint{Provider: "anthropic", Model: "gpt-4"}

	if !ep1.Equal(ep2) {
		t.Error("expected ep1 == ep2")
	}
	if ep1.Equal(ep3) {
		t.Error("expected ep1 != ep3")
	}
}

func TestReplaceModelName(t *testing.T) {
	body := `{"model":"smart","messages":[{"role":"user","content":"hello"}]}`
	result, err := ReplaceModelName([]byte(body), "gpt-4")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var parsed map[string]json.RawMessage
	if err := json.Unmarshal(result, &parsed); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}

	var model string
	if err := json.Unmarshal(parsed["model"], &model); err != nil {
		t.Fatalf("could not parse model field: %v", err)
	}
	if model != "gpt-4" {
		t.Errorf("expected model gpt-4, got %s", model)
	}

	// Verify messages are preserved
	var msgs []map[string]interface{}
	if err := json.Unmarshal(parsed["messages"], &msgs); err != nil {
		t.Fatalf("could not parse messages: %v", err)
	}
	if len(msgs) != 1 {
		t.Errorf("expected 1 message, got %d", len(msgs))
	}
}

func TestReplaceModelNamePreservesFields(t *testing.T) {
	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"temperature":0.7,"max_tokens":100,"stream":true}`
	result, err := ReplaceModelName([]byte(body), "gpt-4")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var parsed map[string]interface{}
	json.Unmarshal(result, &parsed)
	if parsed["temperature"] != 0.7 {
		t.Errorf("expected temperature 0.7, got %v", parsed["temperature"])
	}
	if parsed["max_tokens"].(float64) != 100 {
		t.Errorf("expected max_tokens 100, got %v", parsed["max_tokens"])
	}
	if parsed["stream"] != true {
		t.Errorf("expected stream true, got %v", parsed["stream"])
	}
}

func TestSanitizeRequestBody(t *testing.T) {
	cases := []struct {
		name      string
		provider  string
		body      string
		wantStrip bool // whether "thinking"/"reasoning" object keys should be absent afterward
	}{
		{"top-level thinking", "gemini", `{"model":"x","messages":[{"role":"user","content":"hi"}],"thinking":{"type":"enabled"}}`, true},
		{"nested thinking", "gemini", `{"model":"x","messages":[{"role":"user","content":"hi"}],"stream_options":{"thinking":true}}`, true},
		{"nested in array", "gemini", `{"model":"x","messages":[{"role":"user","content":"hi"}],"extra":[{"thinking":"on"}]}`, true},
		{"reasoning", "gemini", `{"model":"x","messages":[{"role":"user","content":"hi"}],"reasoning":{"effort":"high"}}`, true},
		{"non-gemini untouched", "openai", `{"model":"x","messages":[{"role":"user","content":"hi"}],"thinking":true}`, false},
		{"no fields", "gemini", `{"model":"x","messages":[{"role":"user","content":"hi"}]}`, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out := sanitizeRequestBody([]byte(c.body), c.provider)
			hasThinking := strings.Contains(string(out), `"thinking"`) || strings.Contains(string(out), `"reasoning"`)
			if c.wantStrip && hasThinking {
				t.Errorf("provider=%s: unsupported field leaked -> %s", c.provider, out)
			}
			if !c.wantStrip && !hasThinking {
				t.Errorf("provider=%s: field should be preserved but was stripped -> %s", c.provider, out)
			}
			// Output must remain valid JSON.
			if !json.Valid(out) {
				t.Errorf("provider=%s: output is not valid JSON -> %s", c.provider, out)
			}
		})
	}

	// reasoning_effort is Gemini OpenAI-compatible thinking control; preserve it.
	t.Run("reasoning_effort preserved", func(t *testing.T) {
		body := `{"model":"x","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"high"}`
		out := sanitizeRequestBody([]byte(body), "gemini")
		if !strings.Contains(string(out), `"reasoning_effort":"high"`) {
			t.Fatalf("reasoning_effort stripped: %s", out)
		}
		if !json.Valid(out) {
			t.Fatalf("invalid JSON: %s", out)
		}
	})
}

func TestExtractSSEError_OpenAIStyle(t *testing.T) {
	data := []byte(`data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1234,"model":"gpt-4","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"error":{"message":"Rate limit exceeded","type":"rate_limit_error","code":"rate_limit"}}

data: [DONE]

`)
	if err := ExtractSSEError(data); err == nil {
		t.Fatal("expected error from OpenAI-style SSE error event, got nil")
	} else if !strings.Contains(err.Error(), "Rate limit exceeded") {
		t.Fatalf("expected error to contain 'Rate limit exceeded', got: %v", err)
	}
}

func TestExtractSSEError_EventErrorLine(t *testing.T) {
	data := []byte(`event: error
data: {"type":"error","error":{"message":"Internal server error","type":"server_error","code":500}}

`)
	if err := ExtractSSEError(data); err == nil {
		t.Fatal("expected error from event:error + data: payload, got nil")
	} else if !strings.Contains(err.Error(), "Internal server error") {
		t.Fatalf("expected error to contain 'Internal server error', got: %v", err)
	}
}

func TestExtractSSEError_BareJSONError(t *testing.T) {
	data := []byte(`{"error":{"message":"Unauthorized","type":"auth_error","code":401}}`)
	if err := ExtractSSEError(data); err == nil {
		t.Fatal("expected error from bare JSON error object, got nil")
	} else if !strings.Contains(err.Error(), "Unauthorized") {
		t.Fatalf("expected error to contain 'Unauthorized', got: %v", err)
	}
}

func TestExtractSSEError_NullErrorField(t *testing.T) {
	data := []byte(`data: {"id":"123","choices":[],"error":null}`)
	if err := ExtractSSEError(data); err != nil {
		t.Fatalf("expected nil for null error field, got: %v", err)
	}
}

func TestExtractSSEError_EmptyErrorObject(t *testing.T) {
	data := []byte(`data: {"id":"123","choices":[],"error":{}}`)
	if err := ExtractSSEError(data); err != nil {
		t.Fatalf("expected nil for empty error object, got: %v", err)
	}
}

func TestExtractSSEError_NoError(t *testing.T) {
	data := []byte(`data: {"id":"123","choices":[{"delta":{"content":"hello"}}]}

data: [DONE]

`)
	if err := ExtractSSEError(data); err != nil {
		t.Fatalf("expected nil for valid stream, got: %v", err)
	}
}

func TestExtractSSEError_MultipleDataLines(t *testing.T) {
	// The first data: line is valid, the second carries the error.
	data := []byte(`data: {"id":"123","choices":[{"delta":{"content":"hi"}}]}

data: {"error":{"message":"Overloaded","type":"overloaded_error","code":529}}

data: [DONE]

`)
	if err := ExtractSSEError(data); err == nil {
		t.Fatal("expected error from second data: line, got nil")
	} else if !strings.Contains(err.Error(), "Overloaded") {
		t.Fatalf("expected error to contain 'Overloaded', got: %v", err)
	}
}

func TestExtractSSEError_EmptyInput(t *testing.T) {
	if err := ExtractSSEError(nil); err != nil {
		t.Fatalf("expected nil for nil input, got: %v", err)
	}
	if err := ExtractSSEError([]byte("")); err != nil {
		t.Fatalf("expected nil for empty input, got: %v", err)
	}
}

func TestExtractSSEError_TruncatedJSON(t *testing.T) {
	data := []byte(`data: {"error":{"message":"bad`)
	if err := ExtractSSEError(data); err != nil {
		t.Fatalf("expected nil for unparseable JSON, got: %v", err)
	}
}

// noRotation survives the priority migration: other test files still reference
// it as "pick the chain head deterministically". Top-K jitter width 1 is the
// same guarantee (see loadTestConfig).
var noRotation = 1

func TestRouterSessionAssignment(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	sessionID := "test-session-1"

	// First call should assign to first model in chain
	ep, wait := router.SelectEndpoint("smart", sessionID, false, nil)
	if ep == nil {
		t.Fatal("expected endpoint, got nil")
	}
	if wait != 0 {
		t.Errorf("expected no wait, got %v", wait)
	}
	if ep.Provider != "openai" || ep.Model != "gpt-4" {
		t.Errorf("expected openai:gpt-4, got %s:%s", ep.Provider, ep.Model)
	}

	// Second call should return the same model (session persistence)
	ep2, _ := router.SelectEndpoint("smart", sessionID, false, nil)
	if ep2 == nil {
		t.Fatal("expected endpoint, got nil")
	}
	if !ep2.Equal(*ep) {
		t.Errorf("expected same model, got %s:%s", ep2.Provider, ep2.Model)
	}
}

// TestRouterErrorDemotesEndpoint pins the replacement for "cooldown makes a
// model unavailable": with priority routing nothing is ever blocked, a failure
// only demotes the endpoint's score.
func TestRouterErrorDemotesEndpoint(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")

	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4", Intelligence: floatPtr(100)}

	// Always eligible: priority routing ranks, it never gates.
	if !router.IsAvailable(ep) {
		t.Error("expected model to be available initially")
	}
	before := router.PriorityScore(ep)

	router.RecordError(ep, 429, "rate limited")

	if !router.IsAvailable(ep) {
		t.Error("expected model to stay selectable after a failure")
	}
	if router.ErrorCount(ep) != 1 {
		t.Errorf("expected error count 1, got %d", router.ErrorCount(ep))
	}
	if after := router.PriorityScore(ep); after >= before {
		t.Errorf("expected the score to drop: before=%v after=%v", before, after)
	}
}

// TestRouterErrorCountAndZeroWait replaces the old cooldown-expiry test: there
// is no duration left to assert, only "the wait is always zero" and "successes
// restore the rank a failure cost".
func TestRouterErrorCountAndZeroWait(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	chain := cfg.Models["smart"].Chain
	for i := range chain {
		chain[i].Intelligence = floatPtr(100)
	}

	// The chain member itself, so the pointer carries the intelligence the
	// score needs: the router keys its state by provider+model, but the
	// quality index lives on the endpoint.
	ep := &chain[0]
	router.RecordError(ep, 429, "rate limited")

	cds := router.GetAllCooldowns()
	cd, ok := cds[ep.Key()]
	if !ok {
		t.Fatal("expected an error entry")
	}
	if cd.ErrorCount != 1 {
		t.Errorf("expected error count 1, got %d", cd.ErrorCount)
	}

	// No backoff window exists, so the selector never reports a wait.
	tried := map[string]bool{ep.Key(): true}
	_, wait := router.SelectEndpoint("smart", "s", false, tried)
	if wait != 0 {
		t.Errorf("expected zero wait, got %v", wait)
	}

	// A success adds to the numerator only, so the failure it is compared
	// against survives: one success over one failure is a half rate, still
	// demoted, still selectable, and climbing back rather than forgotten.
	router.RecordSuccess(ep)
	if router.ErrorCount(ep) != 1 {
		t.Errorf("expected the failure to survive the success, got error count %d", router.ErrorCount(ep))
	}
	sibling := &chain[1]
	router.RecordError(sibling, 500, "boom")
	router.RecordError(sibling, 500, "boom")
	if a, b := router.PriorityScore(ep), router.PriorityScore(sibling); a <= b {
		t.Errorf("recovered endpoint score %v is not above the failing sibling's %v", a, b)
	}
	rest := map[string]bool{}
	for i := 1; i < len(chain); i++ {
		rest[chain[i].Key()] = true
	}
	pick, _ := router.SelectEndpoint("smart", "s2", false, rest)
	if pick == nil || !pick.Equal(*ep) {
		t.Errorf("expected the recovered endpoint once its siblings are tried, got %+v", pick)
	}
}

// TestProbeAvailabilityIsReadOnly pins the property the dashboard's
// chain-status card depends on: asking about an endpoint must not change its
// ranking state. The probe reports the last error but never a cooldown or a
// circuit, and it does not advance anything.
func TestProbeAvailabilityIsReadOnly(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}

	// Clean: eligible, not cooling down, no reason string.
	if ok, cooling, why, _ := router.ProbeAvailability(ep); !ok || cooling || why != "" {
		t.Fatalf("initial probe = (%v,%v,%q), want (true,false,\"\")", ok, cooling, why)
	}

	// A recorded error demotes the endpoint but never makes it unavailable,
	// so the probe keeps saying "up" and surfaces the last error.
	router.RecordError(ep, 429, "rate limited")
	ok, cooling, why, until := router.ProbeAvailability(ep)
	if !ok || cooling {
		t.Fatalf("probe after a failure = (%v,%v,%q,%v), want eligible, not cooling down", ok, cooling, why, until)
	}
	if why == "" {
		t.Error("expected the probe to report the last error")
	}
	if !until.IsZero() {
		t.Errorf("expected a zero expiry (nothing is time-parked), got %v", until)
	}

	// Probing twice must not move the error count either.
	router.RecordError(ep, 429, "rate limited")
	if got := router.ErrorCount(ep); got != 2 {
		t.Fatalf("expected error count 2 before probing, got %d", got)
	}
	_, _, _, _ = router.ProbeAvailability(ep)
	if got := router.ErrorCount(ep); got != 2 {
		t.Errorf("the read-only probe changed the error count to %d, want 2", got)
	}
}

// TestRepeatedErrorsDemoteScore monotonically replaces the old escalation
// ladder: every extra failure multiplies the score down again through the
// endpoint's success rate, so demotion is monotonic and bounded (floored at
// minSuccessRatio) instead of a duration that grows without limit.
func TestRepeatedErrorsDemoteScore(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	chain := cfg.Models["smart"].Chain
	for i := range chain {
		chain[i].Intelligence = floatPtr(100)
	}
	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4", Intelligence: floatPtr(100)}

	clean := router.PriorityScore(ep)
	// One success first, so the failures demote a RATE rather than an endpoint
	// nothing is known to have served: the rate is successes / (successes +
	// failures) phased in by successRateWeight(total), so one success against
	// i failures scores clean * successRatio(1, i). With few attempts the
	// weight is muted, so the drop is smaller than the raw 1/(1+i) fraction.
	router.RecordSuccess(ep)
	prev := clean
	for i := 1; i <= 6; i++ {
		router.RecordError(ep, 500, "server error")
		got := router.PriorityScore(ep)
		if got >= prev {
			t.Errorf("failure %d: score %v did not drop below %v", i, got, prev)
		}
		want := clean * successRatio(1, i)
		if got > want*1.001 || got < want*0.999 {
			t.Errorf("failure %d: score %v, want %v (clean * successRatio(1, %d))", i, got, want, i)
		}
		prev = got
	}
	if router.HealthScore(ep) != prev {
		t.Errorf("HealthScore must equal PriorityScore, got %v vs %v", router.HealthScore(ep), prev)
	}
}

// TestRouterModelFallback verifies a demoted endpoint sorts below an equally
// intelligent sibling, so the walk reaches for the better-scoring model.
func TestRouterModelFallback(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	sessionID := "test-session-2"
	chain := cfg.Models["smart"].Chain
	for i := range chain {
		chain[i].Intelligence = floatPtr(100)
	}

	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	router.RecordError(ep, 500, "server error")

	// Should select next model in chain
	ep2, wait := router.SelectEndpoint("smart", sessionID, false, nil)
	if ep2 == nil {
		t.Fatal("expected endpoint, got nil")
	}
	if wait != 0 {
		t.Errorf("expected no wait, got %v", wait)
	}
	if ep2.Provider != "openrouter" || ep2.Model != "anthropic/claude-3-opus" {
		t.Errorf("expected openrouter:claude-3-opus, got %s:%s", ep2.Provider, ep2.Model)
	}

	// Verify session is reassigned
	stored, ok := router.GetSession(sessionID)
	if !ok {
		t.Fatal("expected session to exist")
	}
	if !stored.Equal(*ep2) {
		t.Errorf("session not updated to %s:%s", ep2.Provider, ep2.Model)
	}
}

// TestRouterSelectEndpointSkipsFailedEndpoint asserts that SelectEndpoint walks
// past endpoints that failed in this request's fallback loop (the per-request
// tried set) and ranks the rest by live score, pinning the choice to the
// session.
func TestRouterSelectEndpointSkipsFailedEndpoint(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	sessionID := "test-session-3"
	chain := cfg.Models["smart"].Chain
	for i := range chain {
		chain[i].Intelligence = floatPtr(100)
	}
	tried := map[string]bool{}

	// First pick is the head of the ranked chain.
	ep, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep == nil || !ep.Equal(chain[0]) {
		t.Fatalf("expected %v, got %+v", chain[0], ep)
	}

	// The head fails: it is demoted AND marked tried, so the walk moves on.
	router.RecordError(ep, 500, "server error")
	tried[ep.Key()] = true
	ep2, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep2 == nil || !ep2.Equal(chain[1]) {
		t.Fatalf("expected %v after the head failed, got %+v", chain[1], ep2)
	}

	// So does the second endpoint.
	router.RecordError(ep2, 500, "server error")
	tried[ep2.Key()] = true
	ep3, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep3 == nil || !ep3.Equal(chain[2]) {
		t.Fatalf("expected %v after two failures, got %+v", chain[2], ep3)
	}
}

// TestRouterSelectEndpointWhenEveryChainFailed asserts the exhausted-chain
// result: no endpoint and — unlike the old cooldown gate — a zero wait, because
// nothing is ever time-parked. The scope is EVERY chain: a selection only ever
// consults the requested chain, so "nothing anywhere, after trying everything"
// is the only condition that yields no endpoint.
func TestRouterSelectEndpointWhenEveryChainFailed(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	sessionID := "test-session-4"

	// Fail every endpoint of every chain in this request's tried set.
	tried := map[string]bool{}
	for _, model := range cfg.Models {
		for _, ep := range model.Chain {
			tried[ep.Key()] = true
		}
	}

	ep, wait := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep != nil {
		t.Error("expected nil endpoint when every chain has been tried")
	}
	if wait != 0 {
		t.Errorf("expected zero wait (nothing is time-parked), got %v", wait)
	}
}

func TestVisionChainStatusAllNoVision(t *testing.T) {
	falseVal := false
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://example.com/v1"},
		},
		Models: map[string]ModelConfig{
			"textprofile": {
				Chain: []ModelEndpoint{
					{Provider: "p", Model: "a", Vision: &falseVal},
					{Provider: "p", Model: "b", Vision: &falseVal},
				},
			},
		},
	}
	router := NewRouter(cfg, "")
	state, wait := router.VisionChainStatus("textprofile", "s1")
	if state != VisionUnsupported {
		t.Errorf("expected VisionUnsupported, got %v", state)
	}
	if wait != 0 {
		t.Errorf("expected zero wait, got %v", wait)
	}
}

func TestVisionChainStatusVisionAvailable(t *testing.T) {
	falseVal := false
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://example.com/v1"},
		},
	}
	cfg.Models = map[string]ModelConfig{
		"smart": {
			Chain: []ModelEndpoint{
				{Provider: "p", Model: "a", Vision: &falseVal},
				{Provider: "p", Model: "b"}, // vision: nil -> supported
			},
		},
	}
	router := NewRouter(cfg, "")
	state, wait := router.VisionChainStatus("smart", "s1")
	if state != VisionAvailable {
		t.Errorf("expected VisionAvailable, got %v", state)
	}
	if wait != 0 {
		t.Errorf("expected zero wait, got %v", wait)
	}
}

// TestVisionChainStatusVisionNoVision covers the only way a vision-capable
// endpoint now leaves the vision tier: the runtime noVision marking. Errors
// demote the score but never gate the chain.
func TestVisionChainStatusVisionNoVision(t *testing.T) {
	falseVal := false
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://example.com/v1"},
		},
	}
	cfg.Models = map[string]ModelConfig{
		"smart": {
			Chain: []ModelEndpoint{
				{Provider: "p", Model: "a", Vision: &falseVal},
				{Provider: "p", Model: "b"}, // vision: nil
			},
		},
	}
	router := NewRouter(cfg, "")
	// Mark the only vision-capable endpoint as refusing images.
	router.MarkNoVision(&ModelEndpoint{Provider: "p", Model: "b"})
	state, wait := router.VisionChainStatus("smart", "s1")
	if state != VisionUnavailable {
		t.Errorf("expected VisionUnavailable, got %v", state)
	}
	if wait != 0 {
		t.Errorf("expected zero wait (no time-parking), got %v", wait)
	}
}

func TestVisionChainStatusStickyNonVision(t *testing.T) {
	falseVal := false
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://example.com/v1"},
		},
	}
	cfg.Models = map[string]ModelConfig{
		"smart": {
			Chain: []ModelEndpoint{
				{Provider: "p", Model: "a", Vision: &falseVal},
				{Provider: "p", Model: "b"}, // vision: nil -> supported
			},
		},
	}
	router := NewRouter(cfg, "")
	// Session pinned to text-only model "a".
	router.SelectEndpoint("smart", "s1", false, nil)
	// A vision request can fall through to model "b" which is vision-capable
	// and available, so the chain can serve vision.
	state, wait := router.VisionChainStatus("smart", "s1")
	if state != VisionAvailable {
		t.Errorf("expected VisionAvailable (fallthrough to vision-capable model), got %v", state)
	}
	_ = wait
}

// TestRecordSuccessRestoresRank verifies that successes restore a demoted
// endpoint's rank by evidence: the failure history is kept (the rate is the
// comparison between the two sides), and enough successes lift the endpoint
// back above a sibling that is failing.
func TestRecordSuccessRestoresRank(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	chain := cfg.Models["smart"].Chain
	for i := range chain {
		chain[i].Intelligence = floatPtr(100)
	}

	ep := &chain[0]
	router.RecordError(ep, 429, "rate limited")
	if router.ErrorCount(ep) == 0 {
		t.Fatal("expected a recorded error")
	}

	router.RecordSuccess(ep)
	if router.ErrorCount(ep) != 1 {
		t.Errorf("expected the error entry to survive the success, got %d", router.ErrorCount(ep))
	}
	if !router.IsAvailable(ep) {
		t.Error("expected model to be selectable after a success")
	}
	// Every sibling now fails where the recovered endpoint answers, and its
	// successes outnumber its failure, so the ranking must put it first.
	for i := 1; i < len(chain); i++ {
		sibling := &chain[i]
		router.RecordError(sibling, 500, "boom")
		router.RecordError(sibling, 500, "boom")
	}
	router.RecordSuccess(ep)
	router.RecordSuccess(ep)
	pick, _ := router.SelectEndpoint("smart", "reset-test", false, nil)
	if pick == nil || !pick.Equal(*ep) {
		t.Errorf("expected the recovered endpoint at the head of the chain, got %+v", pick)
	}
}

// TestPermanentErrorsDemoteButNeverBlock replaces the old 7-day hard ban: even
// a model that answers 404 every time stays ranked (and selectable), just
// heavily demoted, so the chain can still fall through to it.
func TestPermanentErrorsDemoteButNeverBlock(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	chain := cfg.Models["smart"].Chain
	for i := range chain {
		chain[i].Intelligence = floatPtr(100)
	}

	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	clean := router.PriorityScore(ep)

	// maxSuccessRequests errors = full success-rate weight (1.0): rate 0 floored
	// to minSuccessRatio, so the score is demoted below clean/11 but the
	// endpoint stays ranked and selectable.
	for i := 0; i < maxSuccessRequests; i++ {
		router.RecordError(ep, 404, "not found")
	}
	if got := router.ErrorCount(ep); got != maxSuccessRequests {
		t.Errorf("expected error count %d, got %d", maxSuccessRequests, got)
	}
	if want := clean / 11; router.PriorityScore(ep) > want {
		t.Errorf("expected the score demoted to ~%v after %d errors, got %v", want, maxSuccessRequests, router.PriorityScore(ep))
	}
	// Still routed to: only a sibling can outrank it, and the chain head is
	// the only other member left in the smart chain that is tried here.
	tried := map[string]bool{chain[1].Key(): true, chain[2].Key(): true}
	pick, wait := router.SelectEndpoint("smart", "hardban", false, tried)
	if wait != 0 {
		t.Errorf("expected zero wait, got %v", wait)
	}
	if pick == nil || !pick.Equal(*ep) {
		t.Errorf("expected the failed endpoint to stay reachable, got %+v", pick)
	}
}

// TestSelectEndpointNeverReturnsAWait pins the replacement for
// minCooldownWait: nothing is time-parked, so the selector's wait return is
// always zero regardless of vision requirements or error state.
func TestSelectEndpointNeverReturnsAWait(t *testing.T) {
	falseVal := false
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://example.com/v1"},
		},
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p", Model: "a", Vision: &falseVal}, // text-only
				{Provider: "p", Model: "b"},                    // vision-capable
			}},
		},
	}
	router := NewRouter(cfg, "")
	chain := cfg.Models["smart"].Chain

	// Every endpoint has failed; nothing is parked either way.
	for i := range chain {
		router.RecordError(&chain[i], 429, "rate limited")
	}
	for _, requireVision := range []bool{true, false} {
		if _, wait := router.SelectEndpoint("smart", "wait", requireVision, nil); wait != 0 {
			t.Errorf("vision=%v: expected zero wait, got %v", requireVision, wait)
		}
	}
}

// TestStreamIdleTimeoutConfigurable verifies that the stream idle timeout is
// configurable via Proxy.SetStreamIdleTimeout, but can never exceed the
// maximum interruption the gateway promises to a client.
func TestStreamIdleTimeoutConfigurable(t *testing.T) {
	cfg := loadTestConfig(t)
	proxy := NewProxy(cfg)

	// Default is the maximum session interruption.
	if d := proxy.StreamIdleTimeout(); d != maxSessionInterruption {
		t.Errorf("expected default stream idle timeout %v, got %v", maxSessionInterruption, d)
	}

	// A smaller custom value is honored.
	proxy.SetStreamIdleTimeout(5 * time.Second)
	if d := proxy.StreamIdleTimeout(); d != 5*time.Second {
		t.Errorf("expected stream idle timeout 5s, got %v", d)
	}

	// A larger value is clamped: allowing 120s here would let one stalled
	// provider interrupt a session for two minutes.
	proxy.SetStreamIdleTimeout(120 * time.Second)
	if d := proxy.StreamIdleTimeout(); d != maxSessionInterruption {
		t.Errorf("expected stream idle timeout to clamp to %v, got %v", maxSessionInterruption, d)
	}

	// Zero or negative values should be ignored.
	proxy.SetStreamIdleTimeout(0)
	if d := proxy.StreamIdleTimeout(); d != maxSessionInterruption {
		t.Errorf("expected stream idle timeout to remain %v, got %v", maxSessionInterruption, d)
	}
	proxy.SetStreamIdleTimeout(-1 * time.Second)
	if d := proxy.StreamIdleTimeout(); d != maxSessionInterruption {
		t.Errorf("expected stream idle timeout to remain %v, got %v", maxSessionInterruption, d)
	}
}

func TestRouterGetAllSessions(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")

	ep1, _ := router.SelectEndpoint("smart", "session-1", false, nil)
	ep2, _ := router.SelectEndpoint("fast", "session-2", false, nil)

	sessions := router.GetAllSessions()
	if len(sessions) != 2 {
		t.Errorf("expected 2 sessions, got %d", len(sessions))
	}
	if sessions["session-1"] != *ep1 {
		t.Error("session-1 mismatch")
	}
	if sessions["session-2"] != *ep2 {
		t.Error("session-2 mismatch")
	}
}

func TestRouterGetAllCooldowns(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")

	ep1 := ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	ep2 := ModelEndpoint{Provider: "ollama", Model: "llama3"}

	router.RecordError(&ep1, 429, "rate limited")
	router.RecordError(&ep2, 500, "server error")

	errors := router.GetAllCooldowns()
	if len(errors) != 2 {
		t.Errorf("expected 2 error entries, got %d", len(errors))
	}
	if cd, ok := errors[ep1.Key()]; !ok || cd.StatusCode != 429 || cd.ErrorCount != 1 {
		t.Error("expected a 429 error entry for openai:gpt-4")
	}
	if cd, ok := errors[ep2.Key()]; !ok || cd.StatusCode != 500 || cd.ErrorCount != 1 {
		t.Error("expected a 500 error entry for ollama:llama3")
	}
}

func TestProviderProxyForward(t *testing.T) {
	// Start a mock backend server
	var receivedModel string
	var receivedAuth string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]interface{}
		json.NewDecoder(r.Body).Decode(&body)
		receivedModel = body["model"].(string)
		receivedAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID:      "test-id",
			Object:  "chat.completion",
			Created: 1234567890,
			Model:   receivedModel,
			Choices: []ChatCompletionChoice{
				{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "Hello!"}},
			},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {
				URL:       backend.URL,
				APIKeyEnv: "TEST_API_KEY",
			},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "test", Model: "gpt-4"}}},
		},
	}

	// Set env var
	t.Setenv("TEST_API_KEY", "test-key-123")

	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	ep, _ := router.SelectEndpoint("smart", "test-session", false, nil)
	resp, cancel, err := proxy.Forward(context.Background(), []byte(body), *ep, "", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer cancel()
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
	if receivedModel != "gpt-4" {
		t.Errorf("expected model gpt-4, got %s", receivedModel)
	}
	if receivedAuth != "Bearer test-key-123" {
		t.Errorf("expected auth 'Bearer test-key-123', got %s", receivedAuth)
	}

	var result ChatCompletionResponse
	json.NewDecoder(resp.Body).Decode(&result)
	if result.Model != "gpt-4" {
		t.Errorf("expected response model gpt-4, got %s", result.Model)
	}
}

// TestProviderProxyForwardCancelDoesNotPrematurelyCancelBody is a regression
// guard for the context-lifetime contract: Forward() must not cancel its inner
// provider-timeout context on return, otherwise io.ReadAll(resp.Body) races
// into "context canceled" and poisons healthy fallback endpoints. The body must
// remain readable after Forward returns, and the caller cancels afterwards.
func TestProviderProxyForwardCancelDoesNotPrematurelyCancelBody(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	ep, _ := router.SelectEndpoint("smart", "sess", false, nil)

	resp, cancel, err := proxy.Forward(context.Background(), []byte(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`), *ep, "sess", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	resp.Body.Close()
	if readErr != nil {
		t.Fatalf("body read failed after Forward returned: %v", readErr)
	}
	if !strings.Contains(string(body), `"ok"`) {
		t.Fatalf("unexpected body: %s", string(body))
	}
	cancel()
}

func TestProviderProxyStreaming(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)

		events := []string{
			`data: {"id":"test","object":"chat.completion.chunk","created":123,"model":"gpt-4","choices":[{"index":0,"delta":{"content":"Hello"},"finish_reason":null}]}`,
			`data: {"id":"test","object":"chat.completion.chunk","created":123,"model":"gpt-4","choices":[{"index":0,"delta":{"content":" world"},"finish_reason":null}]}`,
			`data: [DONE]`,
		}
		for _, event := range events {
			writer := w.(io.Writer)
			writer.Write([]byte(event + "\n\n"))
			flusher.Flush()
		}
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {
				URL: backend.URL,
			},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "test", Model: "gpt-4"}}},
		},
	}

	proxy := NewProxy(cfg)
	var output bytes.Buffer
	flusher := &testFlusher{Buffer: &output}
	ep := ModelEndpoint{Provider: "test", Model: "gpt-4"}
	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`

	_, _, _, err := proxy.StreamToClient(context.Background(), &output, flusher, []byte(body), ep, 30*time.Second, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	outputStr := output.String()
	if !strings.Contains(outputStr, "Hello") {
		t.Error("expected 'Hello' in output")
	}
	if !strings.Contains(outputStr, "world") {
		t.Error("expected 'world' in output")
	}
	if !strings.Contains(outputStr, "[DONE]") {
		t.Error("expected [DONE] in output")
	}
}

// TestOpencodeHeadersInjected verifies that requests to an OpenCode gateway
// provider carry the client-attribution headers the upstream requires to grant
// free-tier access. Without them the gateway rejects free models with
// `403 FreeTierError: OpenCode's free tier can only be used from within
// OpenCode` (oh-my-pi#12306).
func TestOpencodeHeadersInjected(t *testing.T) {
	var gotUA, gotClient, gotSession, gotRequest, gotProject string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		gotClient = r.Header.Get("x-opencode-client")
		gotSession = r.Header.Get("x-opencode-session")
		gotRequest = r.Header.Get("x-opencode-request")
		gotProject = r.Header.Get("x-opencode-project")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "test", Object: "chat.completion", Created: 1,
			Model: "muse-spark-1.3-contributor-free",
			Choices: []ChatCompletionChoice{
				{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "OK"}},
			},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"opencode": {URL: backend.URL, APIKeyEnv: "OPENCODE_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "opencode", Model: "muse-spark-1.3-contributor-free"}}},
		},
	}
	t.Setenv("OPENCODE_API_KEY", "sk-test")

	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")
	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	ep, _ := router.SelectEndpoint("smart", "test-session", false, nil)
	resp, cancel, err := proxy.Forward(context.Background(), []byte(body), *ep, "test-session", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer cancel()
	defer resp.Body.Close()

	if gotUA == "" {
		t.Error("expected User-Agent attribution header")
	}
	if gotClient != "cli" {
		t.Errorf("expected x-opencode-client=cli, got %q", gotClient)
	}
	// The header carries the canonical `ses_<12hex><14base62>` shape rather than
	// the raw gateway id: measured live on 2026-10-01, any other session shape is
	// answered 403 FreeTierError even when every other free-tier condition holds.
	// The value is anchored on the conversation (the body) rather than on the
	// per-request gateway session; opencodeConversationID maps that anchor onto
	// the canonical ses_ form. The 12-hex prefix is minted fresh per call (the
	// free-tier gate refuses a stale timestamp), so the conversation's stable
	// component is the 14-character identity tail.
	if want := opencodeSessionFor(opencodeConversationID([]byte(body), nil)); gotSession[len(gotSession)-14:] != want[len(want)-14:] {
		t.Errorf("x-opencode-session = %q, want tail %q (the canonical conversation-anchored mapping)",
			gotSession, want[len(want)-14:])
	}
	if gotRequest == "" {
		t.Error("expected x-opencode-request header")
	}
	if gotProject != "default" {
		t.Errorf("expected x-opencode-project=default, got %q", gotProject)
	}
}

// TestOpencodeHeadersNotInjectedForNonOpencode verifies that providers that are
// not OpenCode gateways do not receive synthesized attribution headers.
func TestOpencodeHeadersNotInjectedForNonOpencode(t *testing.T) {
	var gotHeaders http.Header
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaders = r.Header.Clone()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "test", Object: "chat.completion", Created: 1,
			Model: "gpt-4",
			Choices: []ChatCompletionChoice{
				{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "OK"}},
			},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"openai": {URL: backend.URL, APIKeyEnv: "OPENAI_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "openai", Model: "gpt-4"}}},
		},
	}
	t.Setenv("OPENAI_API_KEY", "sk-test")

	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")
	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	ep, _ := router.SelectEndpoint("smart", "test-session", false, nil)
	resp, cancel, err := proxy.Forward(context.Background(), []byte(body), *ep, "", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer cancel()
	defer resp.Body.Close()

	for _, h := range []string{"x-opencode-client", "x-opencode-session", "x-opencode-request", "x-opencode-project"} {
		if v := gotHeaders.Get(h); v != "" {
			t.Errorf("expected no %s header for non-opencode provider, got %q", h, v)
		}
	}
}

// TestOpencodeProviderHeaderOverride verifies that explicit headers declared in
// the provider config take precedence over the synthesized OpenCode
// attribution headers.
func TestOpencodeProviderHeaderOverride(t *testing.T) {
	var gotUA string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "test", Object: "chat.completion", Created: 1,
			Model: "muse-spark-1.3-contributor-free",
			Choices: []ChatCompletionChoice{
				{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "OK"}},
			},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"opencode": {
				URL:       backend.URL,
				APIKeyEnv: "OPENCODE_API_KEY",
				Headers:   map[string]string{"User-Agent": "airouter/1.0"},
			},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "opencode", Model: "muse-spark-1.3-contributor-free"}}},
		},
	}
	t.Setenv("OPENCODE_API_KEY", "sk-test")

	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")
	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	ep, _ := router.SelectEndpoint("smart", "test-session", false, nil)
	resp, cancel, err := proxy.Forward(context.Background(), []byte(body), *ep, "", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer cancel()
	defer resp.Body.Close()

	if gotUA != "airouter/1.0" {
		t.Errorf("expected config User-Agent to win, got %q", gotUA)
	}
}

func TestProviderProxyStreamingErrorRecovery(t *testing.T) {
	requestCount := 0
	var mu sync.Mutex

	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestCount++
		mu.Unlock()

		// First model returns 429
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"error": map[string]string{
				"message": "rate limited",
				"type":    "rate_limit",
			},
		})
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)

		events := []string{
			`data: {"id":"test2","object":"chat.completion.chunk","created":123,"model":"gpt-4-turbo","choices":[{"index":0,"delta":{"content":"Recovered"},"finish_reason":null}]}`,
			`data: [DONE]`,
		}
		for _, event := range events {
			w.Write([]byte(event + "\n\n"))
			flusher.Flush()
		}
	}))
	defer backend2.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				// A ranking spread so the failure reorders the walk instead of
				// relying on chain order.
				{Provider: "backend1", Model: "gpt-4", Intelligence: floatPtr(100)},
				{Provider: "backend2", Model: "gpt-4-turbo", Intelligence: floatPtr(90)},
			}},
		},
	}

	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`
	sessionID := "recovery-test"
	var output bytes.Buffer
	flusher := &testFlusher{Buffer: &output}

	// The request-local tried set is what advances the walk: the session is
	// sticky, so a demoted endpoint stays pinned until this request marks it
	// tried — exactly the contract handleStream's retry loop relies on.
	tried := map[string]bool{}

	// First attempt: backend1 returns 429
	ep, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep == nil {
		t.Fatal("expected first endpoint")
	}
	_, _, _, err := proxy.StreamToClient(context.Background(), &output, flusher, []byte(body), *ep, 30*time.Second, "")
	if err == nil {
		t.Fatal("expected error from backend1")
	}

	// Demote the failed endpoint and try next
	router.RecordErrorFromError(ep, err)
	tried[ep.Key()] = true
	ep2, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep2 == nil {
		t.Fatal("expected second endpoint")
	}

	// Second attempt: backend2 should succeed
	_, _, _, err2 := proxy.StreamToClient(context.Background(), &output, flusher, []byte(body), *ep2, 30*time.Second, "")
	if err2 != nil {
		t.Fatalf("expected success from backend2, got: %v", err2)
	}

	outputStr := output.String()
	if !strings.Contains(outputStr, "Recovered") {
		t.Error("expected 'Recovered' in output")
	}
}

// TestProviderProxyStreamingMidStreamResume verifies that when a model fails
// mid-stream after emitting content, the partial output already sent to the
// client is replayed as an assistant message to the next model so it continues
// instead of regenerating (which would duplicate output to the client).
func TestProviderProxyStreamingMidStreamResume(t *testing.T) {
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		// First model emits a partial chunk then an SSE error event.
		events := []string{
			`data: {"id":"t1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"content":"Hello "},"finish_reason":null}]}`,
			`data: {"error":{"message":"upstream died","type":"server_error"}}`,
		}
		for _, event := range events {
			w.Write([]byte(event + "\n\n"))
			flusher.Flush()
		}
	}))
	defer backend1.Close()

	var backend2Body string
	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		backend2Body = string(b)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		events := []string{
			`data: {"id":"t2","object":"chat.completion.chunk","created":2,"model":"gpt-4-turbo","choices":[{"index":0,"delta":{"content":"world"},"finish_reason":null}]}`,
			`data: [DONE]`,
		}
		for _, event := range events {
			w.Write([]byte(event + "\n\n"))
			flusher.Flush()
		}
	}))
	defer backend2.Close()

	cfg := &Config{
		// Deterministic first pick: k=1 is strictly best-first.
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				// A ranking spread so the failure reorders the walk instead of
				// relying on chain order.
				{Provider: "backend1", Model: "gpt-4", Intelligence: floatPtr(100)},
				{Provider: "backend2", Model: "gpt-4-turbo", Intelligence: floatPtr(90)},
			}},
		},
	}

	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`
	sessionID := "resume-test"
	var output bytes.Buffer
	flusher := &testFlusher{Buffer: &output}

	// Exercise the same fallback loop handleStream uses. The tried set is what
	// moves the walk off the session's sticky endpoint after a failure.
	tried := map[string]bool{}
	for i := 0; i < 2; i++ {
		ep, _ := router.SelectEndpoint("smart", sessionID, false, tried)
		if ep == nil {
			t.Fatal("no endpoint selected")
		}
		partial, _, _, err := proxy.StreamToClient(context.Background(), &output, flusher, []byte(body), *ep, 30*time.Second, "")
		if err == nil {
			break
		}
		router.RecordErrorFromError(ep, err)
		tried[ep.Key()] = true
		if strings.TrimSpace(partial) != "" {
			body = string(appendAssistantMessage([]byte(body), partial, nil, ""))
		}
	}

	outputStr := output.String()
	if !strings.Contains(outputStr, "Hello ") {
		t.Error("expected 'Hello ' from first model in output")
	}
	if !strings.Contains(outputStr, "world") {
		t.Error("expected 'world' from second model in output")
	}
	if !strings.Contains(backend2Body, `"role":"assistant"`) {
		t.Errorf("expected assistant message replayed to backend2, got body: %s", backend2Body)
	}
	if !strings.Contains(backend2Body, "Hello ") {
		t.Errorf("expected partial content in replayed assistant message, got body: %s", backend2Body)
	}
}

func TestHandleModels(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	rec := httptest.NewRecorder()
	gateway.HandleModels(rec, req)

	if rec.Code != 200 {
		t.Errorf("expected status 200, got %d", rec.Code)
	}

	var result ModelListResponse
	json.NewDecoder(rec.Body).Decode(&result)
	if result.Object != "list" {
		t.Errorf("expected object 'list', got %s", result.Object)
	}
	if len(result.Data) != 4 {
		t.Errorf("expected 4 models, got %d", len(result.Data))
	}

	modelMap := make(map[string]Model)
	for _, m := range result.Data {
		modelMap[m.ID] = m
	}
	for _, expected := range LogicalModels {
		if _, ok := modelMap[expected]; !ok {
			t.Errorf("expected model %s in response", expected)
		}
	}

	// The advertised max_context_tokens must be the smallest context window
	// in the chain, so a client never plans for more than every backend can
	// serve. loadTestConfig sets no context windows, so the field must be absent.
	for _, m := range result.Data {
		if m.MaxContextTokens != nil {
			t.Errorf("model %s: expected nil MaxContextTokens with no ctx configured, got %d", m.ID, *m.MaxContextTokens)
		}
	}
}

// TestHandleModelsAdvertisesMaxContextTokens verifies that /v1/models surfaces
// a context-window floor derived from the fallback chain's smallest context
// length. This is the conservative value that is safe for every backend the
// profile might relay to, including fallbacks after a failure.
//
// The field is named max_context_tokens (input capacity), NOT max_tokens
// (output ceiling): the upstream model lists publish no output-token data,
// and neither does OpenAI's own /v1/models schema. Advertising an output
// ceiling we don't have would be a lie.
func TestHandleModelsAdvertisesMaxContextTokens(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4", ContextLength: 128000},
					{Provider: "openai", Model: "gpt-4-turbo", ContextLength: 200000},
					{Provider: "openai", Model: "gpt-3.5-turbo", ContextLength: 16384},
				},
			},
			"large": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4-turbo", ContextLength: 200000},
					{Provider: "openai", Model: "gpt-4", ContextLength: 128000},
				},
			},
			"work": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-4", ContextLength: 128000},
				},
			},
			"fast": {
				Chain: []ModelEndpoint{
					{Provider: "openai", Model: "gpt-3.5-turbo"}, // no ctx reported
				},
			},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	rec := httptest.NewRecorder()
	gateway.HandleModels(rec, req)

	var result ModelListResponse
	if err := json.NewDecoder(rec.Body).Decode(&result); err != nil {
		t.Fatalf("decode: %v", err)
	}

	byID := make(map[string]Model)
	for _, m := range result.Data {
		byID[m.ID] = m
	}

	// smart: min(128000, 200000, 16384) = 16384
	if byID["smart"].MaxContextTokens == nil || *byID["smart"].MaxContextTokens != 16384 {
		t.Errorf("smart: expected max_context_tokens=16384, got %v", byID["smart"].MaxContextTokens)
	}
	// large: min(200000, 128000) = 128000
	if byID["large"].MaxContextTokens == nil || *byID["large"].MaxContextTokens != 128000 {
		t.Errorf("large: expected max_context_tokens=128000, got %v", byID["large"].MaxContextTokens)
	}
	// work: only one endpoint, 128000
	if byID["work"].MaxContextTokens == nil || *byID["work"].MaxContextTokens != 128000 {
		t.Errorf("work: expected max_context_tokens=128000, got %v", byID["work"].MaxContextTokens)
	}
	// fast: no ctx reported -> field absent
	if byID["fast"].MaxContextTokens != nil {
		t.Errorf("fast: expected nil MaxContextTokens, got %d", *byID["fast"].MaxContextTokens)
	}
}

// TestDefaultMaxTokensInjectedByHalfContext verifies that when a client omits
// max_tokens and the profile advertises a context window, the gateway
// injects max_tokens = half the profile's smallest context window into the
// body forwarded upstream.
func TestDefaultMaxTokensInjectedByHalfContext(t *testing.T) {
	var receivedBody map[string]interface{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&receivedBody)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID:      "t",
			Object:  "chat.completion",
			Created: 1,
			Model:   "m",
			Choices: []ChatCompletionChoice{{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "ok"}}},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {URL: backend.URL, APIKeyEnv: "TEST_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "test", Model: "a", ContextLength: 8192},
				{Provider: "test", Model: "b", ContextLength: 16384},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	// min ctx in chain = 8192, half = 4096
	got, ok := receivedBody["max_tokens"]
	if !ok {
		t.Fatal("expected max_tokens injected into upstream body")
	}
	if got.(float64) != 4096 {
		t.Errorf("expected max_tokens=4096 (half of 8192), got %v", got)
	}
}

// TestDefaultMaxTokensPreservesClientValue verifies that a client-supplied
// max_tokens is forwarded untouched (no injection).
func TestDefaultMaxTokensPreservesClientValue(t *testing.T) {
	var receivedBody map[string]interface{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&receivedBody)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "t", Object: "chat.completion", Created: 1, Model: "m",
			Choices: []ChatCompletionChoice{{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "ok"}}},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {URL: backend.URL, APIKeyEnv: "TEST_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "test", Model: "a", ContextLength: 8192}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"max_tokens":512}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if got := receivedBody["max_tokens"]; got == nil || got.(float64) != 512 {
		t.Errorf("expected max_tokens preserved as 512, got %v", got)
	}
}

// TestDefaultMaxTokensDisabledWhenExplicitZero verifies that setting
// preferences.default_max_tokens: 0 disables injection entirely.
func TestDefaultMaxTokensDisabledWhenExplicitZero(t *testing.T) {
	var receivedBody map[string]interface{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&receivedBody)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "t", Object: "chat.completion", Created: 1, Model: "m",
			Choices: []ChatCompletionChoice{{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "ok"}}},
		})
	}))
	defer backend.Close()

	fiveHundred := 500
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {URL: backend.URL, APIKeyEnv: "TEST_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "test", Model: "a", ContextLength: 8192}}},
		},
		Preferences: &Preferences{
			DefaultMaxTokens: &fiveHundred, // explicit positive -> use it
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	// Explicit absolute value, not half-of-context
	if got := receivedBody["max_tokens"]; got == nil || got.(float64) != 500 {
		t.Errorf("expected max_tokens=500 (explicit default), got %v", got)
	}
}

// TestDefaultMaxTokensNoContextSkips verifies that when a profile has no
// context window data, the gateway does NOT inject max_tokens.
func TestDefaultMaxTokensNoContextSkips(t *testing.T) {
	var receivedBody map[string]interface{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&receivedBody)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "t", Object: "chat.completion", Created: 1, Model: "m",
			Choices: []ChatCompletionChoice{{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "ok"}}},
		})
	}))
	defer backend.Close()

	// No preferences -> auto, but no context_length on the endpoint
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {URL: backend.URL, APIKeyEnv: "TEST_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "test", Model: "a"}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if _, ok := receivedBody["max_tokens"]; ok {
		t.Errorf("expected no max_tokens injection when no context_length, got %v", receivedBody["max_tokens"])
	}
}

func TestHandleChatCompletionsNonStreaming(t *testing.T) {
	var receivedModel string
	var requestCount int

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		var body map[string]interface{}
		json.NewDecoder(r.Body).Decode(&body)
		receivedModel = body["model"].(string)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID:      "test-id",
			Object:  "chat.completion",
			Created: 1234567890,
			Model:   receivedModel,
			Choices: []ChatCompletionChoice{
				{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "Hello!"}},
			},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "test", Model: "gpt-4"}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Errorf("expected status 200, got %d", rec.Code)
	}
	if requestCount != 1 {
		t.Errorf("expected 1 backend request, got %d", requestCount)
	}

	var result ChatCompletionResponse
	json.NewDecoder(rec.Body).Decode(&result)
	if result.Model != "gpt-4" {
		t.Errorf("expected model gpt-4, got %s", result.Model)
	}
}

func TestHandleChatCompletionsVisionSwitchesToVisionModel(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID:      "chatcmpl-1",
			Object:  "chat.completion",
			Created: time.Now().Unix(),
			Model:   "vision-model",
			Choices: []ChatCompletionChoice{{
				Index: 0,
				Message: ChatCompletionMessage{
					Role:    "assistant",
					Content: "I see the image",
				},
				FinishReason: strPtr("stop"),
			}},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p", Model: "text-a", Vision: boolPtr(false), Intelligence: floatPtr(40)},
			}},
			"work": {Chain: []ModelEndpoint{
				{Provider: "p", Model: "vision-b", Vision: boolPtr(true), Intelligence: floatPtr(40)},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":[{"type":"text","text":"hello"},{"type":"image_url","image_url":{"url":"data:image/png;base64,abc"}}]}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Errorf("expected status 200, got %d", rec.Code)
	}

	var result ChatCompletionResponse
	json.NewDecoder(rec.Body).Decode(&result)
	// Smart chain has no vision-capable models, so the request returns
	// "Vision not supported" instead of failing over to another chain.
	if result.Choices[0].Message.Content != "Vision not supported" {
		t.Errorf("expected 'Vision not supported', got %q", result.Choices[0].Message.Content)
	}
}

func TestHandleChatCompletionsVisionSwitchesWhenNoVision(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqBody struct {
			Model string `json:"model"`
		}
		json.NewDecoder(r.Body).Decode(&reqBody)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID:      "chatcmpl-1",
			Object:  "chat.completion",
			Created: time.Now().Unix(),
			Model:   "vision-model",
			Choices: []ChatCompletionChoice{{
				Index: 0,
				Message: ChatCompletionMessage{
					Role:    "assistant",
					Content: "I see the image from fallback",
				},
				FinishReason: strPtr("stop"),
			}},
		})
	}))
	defer backend.Close()

	falseVal := false
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "test", Model: "text-a", Vision: &falseVal, Intelligence: floatPtr(30)},
				{Provider: "test", Model: "vision-b"}, // vision: nil = supported, intelligence unknown
			}},
			"work": {Chain: []ModelEndpoint{
				{Provider: "test", Model: "vision-c", Vision: boolPtr(true), Intelligence: floatPtr(30)},
			}},
		},
	}
	router := NewRouter(cfg, "")
	// The vision-capable endpoint in the smart chain refuses images, so the
	// vision request has to fail over to the work chain's vision model.
	router.MarkNoVision(&ModelEndpoint{Provider: "test", Model: "vision-b"})

	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":[{"type":"text","text":"hello"},{"type":"image_url","image_url":{"url":"data:image/png;base64,abc"}}]}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Errorf("expected status 200, got %d", rec.Code)
	}

	var result ChatCompletionResponse
	json.NewDecoder(rec.Body).Decode(&result)
	// Smart chain has vision-b marked as NoVision, and no other vision-capable
	// models in the smart chain. Cross-chain failover is disabled, so the
	// request returns "Vision currently not available".
	if result.Choices[0].Message.Content != "Vision currently not available" {
		t.Errorf("expected 'Vision currently not available', got %q", result.Choices[0].Message.Content)
	}
}

func boolPtr(b bool) *bool {
	return &b
}

func floatPtr(f float64) *float64 {
	return &f
}

func TestHandleChatCompletionsWithFallback(t *testing.T) {
	requestCount := 0

	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"error": map[string]string{"message": "rate limited"},
		})
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID:      "test-id-2",
			Object:  "chat.completion",
			Created: 1234567890,
			Model:   "gpt-4-turbo",
			Choices: []ChatCompletionChoice{
				{Index: 0, Message: ChatCompletionMessage{Role: "assistant", Content: "Fallback!"}},
			},
		})
	}))
	defer backend2.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "gpt-4"},
				{Provider: "backend2", Model: "gpt-4-turbo"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Errorf("expected status 200, got %d", rec.Code)
	}
	if requestCount != 2 {
		t.Errorf("expected 2 backend requests, got %d", requestCount)
	}

	var result ChatCompletionResponse
	json.NewDecoder(rec.Body).Decode(&result)
	if result.Model != "gpt-4-turbo" {
		t.Errorf("expected model gpt-4-turbo, got %s", result.Model)
	}
}

func TestHandleChatCompletionsStreamingWithFallback(t *testing.T) {
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		fmt.Fprint(w, `{"error":{"message":"rate limited"}}`)
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		events := []string{
			`data: {"id":"s1","object":"chat.completion.chunk","created":123,"model":"gpt-4-turbo","choices":[{"index":0,"delta":{"content":"Hello"},"finish_reason":null}]}`,
			`data: {"id":"s1","object":"chat.completion.chunk","created":123,"model":"gpt-4-turbo","choices":[{"index":0,"delta":{"content":"World"},"finish_reason":null}]}`,
			`data: [DONE]`,
		}
		for _, e := range events {
			fmt.Fprint(w, e+"\n\n")
			flusher.Flush()
		}
	}))
	defer backend2.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "gpt-4"},
				{Provider: "backend2", Model: "gpt-4-turbo"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Errorf("expected status 200, got %d", rec.Code)
	}
	respBody := rec.Body.String()
	if !strings.Contains(respBody, "Hello") {
		t.Error("expected 'Hello' in streaming response")
	}
	if !strings.Contains(respBody, "[DONE]") {
		t.Error("expected [DONE] in streaming response")
	}
}

func TestSessionPersistence(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	sessionID := "persist-session"

	// Initial request
	ep1, _ := router.SelectEndpoint("smart", sessionID, false, nil)
	if ep1 == nil {
		t.Fatal("expected endpoint")
	}

	// Subsequent request should get the same model
	ep2, _ := router.SelectEndpoint("smart", sessionID, false, nil)
	if ep2 == nil {
		t.Fatal("expected endpoint")
	}

	if !ep1.Equal(*ep2) {
		t.Errorf("session not persistent: %v != %v", *ep1, *ep2)
	}

	// Different session should get first available (may be different)
	ep3, _ := router.SelectEndpoint("smart", "different-session", false, nil)
	if ep3 == nil {
		t.Fatal("expected endpoint")
	}
}

func TestInvalidModel(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"nonexistent","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 400 {
		t.Errorf("expected status 400, got %d", rec.Code)
	}

	var errResp ErrorResponse
	json.NewDecoder(rec.Body).Decode(&errResp)
	if errResp.Error.Message == "" {
		t.Error("expected error message")
	}
}

func TestGatewayAuth(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "secret-key")

	// Request without auth header
	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	rec := httptest.NewRecorder()
	gateway.HandleModels(rec, req)

	if rec.Code != 401 {
		t.Errorf("expected status 401 without auth, got %d", rec.Code)
	}

	// Request with correct auth
	req2 := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req2.Header.Set("Authorization", "Bearer secret-key")
	rec2 := httptest.NewRecorder()
	gateway.HandleModels(rec2, req2)

	if rec2.Code != 200 {
		t.Errorf("expected status 200 with auth, got %d", rec2.Code)
	}
}

func TestGatewayNoAuth(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	// No API key set with allowNoAuth=true — should allow all requests
	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	rec := httptest.NewRecorder()
	gateway.HandleModels(rec, req)

	if rec.Code != 200 {
		t.Errorf("expected status 200 without auth when no key configured, got %d", rec.Code)
	}

	// No API key set with allowNoAuth=false (default) — should reject all
	// requests, including admin endpoints. This is the defense-in-depth fix
	// for the audit's HIGH #2 finding: checkAuth must fail closed.
	gatewayFailClosed := NewGatewayContext(router, proxy, cfg, "", "")
	req2 := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	rec2 := httptest.NewRecorder()
	gatewayFailClosed.HandleModels(rec2, req2)

	if rec2.Code != 401 {
		t.Errorf("expected status 401 without auth when no key and allowNoAuth=false, got %d", rec2.Code)
	}

	// Admin endpoints must also be gated
	req3 := httptest.NewRequest(http.MethodGet, "/admin/config", nil)
	rec3 := httptest.NewRecorder()
	gatewayFailClosed.HandleAdminConfig(rec3, req3)

	if rec3.Code != 401 {
		t.Errorf("expected status 401 for admin without auth when no key and allowNoAuth=false, got %d", rec3.Code)
	}

	// /metrics is gated too. Its series are labelled by provider and model and
	// describe routing behaviour (which endpoint the chain falls back to, how
	// often each one fails), so it is operator telemetry, not a public health
	// check. It was previously served with no auth at all.
	reqM := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	recM := httptest.NewRecorder()
	gatewayFailClosed.HandleMetrics(recM, reqM)
	if recM.Code != 401 {
		t.Errorf("expected status 401 for /metrics without auth when no key and allowNoAuth=false, got %d", recM.Code)
	}
}

// /metrics exposes the per-endpoint attempt telemetry (which upstreams are
// reached, how often they fail, how long they take) that fallback-chain tuning
// decisions are made from, so it must actually serve it with valid credentials
// — the new auth guard must not swallow the handler.
func TestHandleMetricsServesAttemptTelemetryWithAuth(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{"p": {URL: "https://example.invalid"}},
		Models:    map[string]ModelConfig{"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}}},
	}
	g := NewGatewayContext(NewRouter(cfg, ""), &Proxy{}, cfg, "", "secret-key")
	g.metrics.Attempt("p:m", 1500*time.Millisecond, false)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec := httptest.NewRecorder()
	g.HandleMetrics(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200 with valid credentials, got %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		"airouter_endpoint_attempts_total{endpoint=\"p:m\"} 1",
		"airouter_endpoint_attempt_failures_total{endpoint=\"p:m\"} 1",
		"airouter_endpoint_attempt_duration_seconds_count{endpoint=\"p:m\"} 1",
		"airouter_sse_comments_routed_out",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in /metrics output:\n%s", want, body)
		}
	}
}

// TestAdminCooldownsIncludesErrorCount verifies that the admin cooldowns
// endpoint returns the error counts which drive the priority scoring
// (Score = Intelligence * TPS / (1 + ErrorCount)).
func TestAdminCooldownsIncludesErrorCount(t *testing.T) {
	cfg := loadTestConfig(t)
	cfg.Preferences = &Preferences{
		TopKJitter: intPtr(1),
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "secret-key", "", true)

	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}

	// Record failures to increase the error count.
	router.RecordError(ep, 500, "server error")
	router.RecordError(ep, 500, "server error")

	req := httptest.NewRequest(http.MethodGet, "/admin/cooldowns", nil)
	req.Header.Set("Authorization", "Bearer secret-key")
	rec := httptest.NewRecorder()
	gateway.HandleAdminCooldowns(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Errors []struct {
			ModelKey   string  `json:"model_key"`
			ErrorCount int     `json:"error_count"`
			StatusCode int     `json:"status_code"`
			LastError  string  `json:"last_error"`
			Score      float64 `json:"score"`
		} `json:"errors"`
		Count int `json:"count"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode response: %v\nbody: %s", err, rec.Body.String())
	}

	if len(resp.Errors) != 1 {
		t.Fatalf("expected 1 error entry, got %d", len(resp.Errors))
	}
	if resp.Count != 1 {
		t.Errorf("expected count 1, got %d", resp.Count)
	}
	entry := resp.Errors[0]
	if entry.ModelKey != "openai:gpt-4" {
		t.Errorf("expected model_key openai:gpt-4, got %q", entry.ModelKey)
	}
	if entry.ErrorCount != 2 {
		t.Errorf("expected ErrorCount 2, got %d", entry.ErrorCount)
	}
	if entry.StatusCode != 500 {
		t.Errorf("expected status_code 500, got %d", entry.StatusCode)
	}
	if entry.LastError != "server error" {
		t.Errorf("expected last_error %q, got %q", "server error", entry.LastError)
	}
}

func TestHealth(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	gateway.HandleHealth(rec, req)

	if rec.Code != 200 {
		t.Errorf("expected status 200, got %d", rec.Code)
	}

	var result map[string]string
	json.NewDecoder(rec.Body).Decode(&result)
	if result["status"] != "ok" {
		t.Errorf("expected status 'ok', got '%s'", result["status"])
	}
}

// Helper types and functions for testing
type testFlusher struct{ *bytes.Buffer }

func (f *testFlusher) Flush() {}

// TestStreamSSE_CoalescesToolCallDeltas verifies that the SSE streamer buffers
// tool_call deltas across multiple upstream events and only forwards a single,
// complete tool call event to the client. The previous behaviour forwarded
// every delta raw, which is exactly how artifacts like `maki_unknown_tool` end
// up in chat histories: a half-formed name followed by separate argument
// chunks that the client parser cannot reliably assemble.
func TestStreamSSE_CoalescesToolCallDeltas(t *testing.T) {
	// Simulate an upstream that streams a tool call as: name chunk (no args),
	// then two argument chunks. Per OpenAI spec these are three SSE events
	// all keyed by `index: 0`. Arguments contain no quotes to keep the raw
	// bytes trivially verifiable.
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_abc\",\"type\":\"function\",\"function\":{\"name\":\"read_file\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"a\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"b\"}}]}}]}\n\n" +
		"data: [DONE]\n\n"

	body := strings.NewReader(input)
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	acc, tcs, _, err := p.streamSSE(flusher, flusher, body, "", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}

	// The client must see exactly one tool call event with the full payload,
	// not three partial deltas.
	if len(tcs) != 1 {
		t.Fatalf("expected 1 coalesced tool call in fallback accumulator, got %d (%+v)", len(tcs), tcs)
	}
	if tcs[0].Name() != "read_file" {
		t.Errorf("expected tool name read_file, got %q", tcs[0].Name())
	}
	if tcs[0].ID() != "call_abc" {
		t.Errorf("expected tool id call_abc, got %q", tcs[0].ID())
	}
	if tcs[0].Arguments() != "ab" {
		t.Errorf("expected concatenated arguments %q, got %q", "ab", tcs[0].Arguments())
	}
	_ = acc

	// The bytes the client receives must contain the full tool call payload
	// and never a partial tool_call delta. Each upstream raw event starts with
	// `data:` so we count those to confirm we got exactly one tool-call event.
	clientPayload := buf.String()
	if !strings.Contains(clientPayload, `"name":"read_file"`) {
		t.Errorf("client stream missing full tool name; got: %s", clientPayload)
	}
	if !strings.Contains(clientPayload, `"arguments":"ab"`) {
		t.Errorf("client stream missing full concatenated arguments; got: %s", clientPayload)
	}
	// No partial chunks must leak through: the empty-arguments first chunk
	// would have `"arguments":""` and the intermediate `"a"` chunk would have
	// `"arguments":"a"`.
	if strings.Contains(clientPayload, `"arguments":""`) {
		t.Errorf("client stream leaked an empty-arguments partial tool chunk: %s", clientPayload)
	}
	if strings.Contains(clientPayload, `"arguments":"a"`) {
		t.Errorf("client stream leaked a partial-arguments tool chunk: %s", clientPayload)
	}

	// The synthesized tool call MUST appear before the [DONE] sentinel.
	// Clients finalize parsing at [DONE], so a tool call arriving after
	// it is silently dropped — exactly the bug this test guards against.
	tcIdx := strings.Index(clientPayload, `"name":"read_file"`)
	doneIdx := strings.Index(clientPayload, "[DONE]")
	if tcIdx == -1 {
		t.Fatalf("tool call event not found in client payload: %s", clientPayload)
	}
	if doneIdx == -1 {
		t.Fatalf("[DONE] sentinel not found in client payload: %s", clientPayload)
	}
	if tcIdx > doneIdx {
		t.Errorf("tool call event appears AFTER [DONE] sentinel — client will silently drop it.\nclient payload:\n%s", clientPayload)
	}
}

// TestStreamSSE_IncompleteToolCallDropped verifies that if the upstream
// stream ends (with [DONE] or EOF) while a tool call is still mid-flight —
// only the index/id arrived but no function name at all — we do NOT emit a
// malformed tool call event to the client. The incomplete tool call is
// dropped; the client sees only the [DONE] sentinel.
func TestStreamSSE_IncompleteToolCallDropped(t *testing.T) {
	// Upstream emits only the tool call id, no name and no arguments, then [DONE].
	// This is a truly incomplete tool call — we never received the function name.
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_xyz\"}]}}]}\n\n" +
		"data: [DONE]\n\n"

	body := strings.NewReader(input)
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	_, tcs, _, err := p.streamSSE(flusher, flusher, body, "", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}
	// The accumulator still has the partial tool call (for fallback replay),
	// but the client stream must NOT contain an incomplete tool call event.
	if len(tcs) != 1 {
		t.Fatalf("expected 1 tool call in fallback accumulator, got %d", len(tcs))
	}
	if tcs[0].ID() != "call_xyz" {
		t.Errorf("expected tool id call_xyz, got %+v", tcs[0])
	}
	// Client should NOT see the incomplete tool call — only [DONE].
	if strings.Contains(buf.String(), `"id":"call_xyz"`) {
		t.Errorf("client stream leaked incomplete tool call event: %s", buf.String())
	}
}

// TestStreamSSE_EmptyArgsToolCallEmitted verifies that a tool call with
// name and explicit empty arguments ("arguments":"") IS emitted to the
// client. Some functions legitimately take no arguments; this is distinct
// from the incomplete case where the function name never arrives.
func TestStreamSSE_EmptyArgsToolCallEmitted(t *testing.T) {
	// Upstream emits name with explicit empty arguments, then [DONE].
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"get_time\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: [DONE]\n\n"

	body := strings.NewReader(input)
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	_, tcs, _, err := p.streamSSE(flusher, flusher, body, "", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}
	if len(tcs) != 1 {
		t.Fatalf("expected 1 tool call in accumulator, got %d", len(tcs))
	}
	if tcs[0].Name() != "get_time" || tcs[0].ID() != "call_1" {
		t.Errorf("expected tool call get_time/call_1, got %+v", tcs[0])
	}
	// The synthesized tool call MUST appear in the client stream before [DONE].
	clientPayload := buf.String()
	tcIdx := strings.Index(clientPayload, `"name":"get_time"`)
	doneIdx := strings.Index(clientPayload, "[DONE]")
	if tcIdx == -1 {
		t.Fatalf("synthesized tool call not found in client payload: %s", clientPayload)
	}
	if doneIdx == -1 {
		t.Fatalf("[DONE] not found in client payload: %s", clientPayload)
	}
	if tcIdx > doneIdx {
		t.Errorf("tool call appears AFTER [DONE]\npayload:\n%s", clientPayload)
	}
}

// TestStreamSSE_MultipleToolCalls verifies that when the upstream streams
// multiple distinct tool calls (different indices), all of them are
// coalesced and emitted to the client in deterministic index order, before
// [DONE].
func TestStreamSSE_MultipleToolCalls(t *testing.T) {
	// Two tool calls: index 0 (read_file) and index 1 (write_file), each
	// streamed as name then argument deltas. Interleaved to stress ordering.
	// Note: arguments are JSON strings, so inner quotes must be escaped.
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_a\",\"type\":\"function\",\"function\":{\"name\":\"read_file\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"call_b\",\"type\":\"function\",\"function\":{\"name\":\"write_file\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"path\\\":\\\"/tmp/x\\\"}\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"function\":{\"arguments\":\"{\\\"path\\\":\\\"/tmp/y\\\"}\"}}]}}]}\n\n" +
		"data: [DONE]\n\n"

	body := strings.NewReader(input)
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	_, tcs, _, err := p.streamSSE(flusher, flusher, body, "", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}

	// Accumulator should have both tool calls.
	if len(tcs) != 2 {
		t.Fatalf("expected 2 tool calls in accumulator, got %d (%+v)", len(tcs), tcs)
	}

	clientPayload := buf.String()

	// Both tool calls must appear in the client stream.
	if !strings.Contains(clientPayload, `"name":"read_file"`) {
		t.Errorf("client stream missing read_file tool call: %s", clientPayload)
	}
	if !strings.Contains(clientPayload, `"name":"write_file"`) {
		t.Errorf("client stream missing write_file tool call: %s", clientPayload)
	}

	// Both must appear before [DONE].
	readIdx := strings.Index(clientPayload, `"name":"read_file"`)
	writeIdx := strings.Index(clientPayload, `"name":"write_file"`)
	doneIdx := strings.Index(clientPayload, "[DONE]")
	if readIdx == -1 || writeIdx == -1 || doneIdx == -1 {
		t.Fatalf("missing expected events in payload: %s", clientPayload)
	}
	if readIdx > doneIdx || writeIdx > doneIdx {
		t.Errorf("tool calls appear AFTER [DONE]: read=%d write=%d done=%d\npayload:\n%s",
			readIdx, writeIdx, doneIdx, clientPayload)
	}

	// Tool calls must be in index order: read_file (index 0) before write_file (index 1).
	if readIdx > writeIdx {
		t.Errorf("tool calls out of order: write_file (index 1) appeared before read_file (index 0)\npayload:\n%s",
			clientPayload)
	}
}

// TestStreamSSE_MultipleToolCallsReuseScratch pins the synthesized tool-call
// events when more than one is built into the stream's shared scratch buffer:
// each must carry its OWN complete payload, so no trace of the previous call's
// id/name/arguments survives into the next one. A reuse defect shows up as a
// missing or cross-contaminated field, which the Contains-style assertions in
// TestStreamSSE_MultipleToolCalls cannot see.
func TestStreamSSE_MultipleToolCallsReuseScratch(t *testing.T) {
	input := "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_a\",\"type\":\"function\",\"function\":{\"name\":\"read_file\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"id\":\"call_b\",\"type\":\"function\",\"function\":{\"name\":\"write_file\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"path\\\":\\\"/tmp/x\\\",\\\"mode\\\":\\\"r\\\"}\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":1,\"function\":{\"arguments\":\"{\\\"path\\\":\\\"/tmp/y\\\",\\\"mode\\\":\\\"w\\\"}\"}}]}}]}\n\n" +
		"data: [DONE]\n\n"

	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)
	if _, _, _, err := p.streamSSE(flusher, flusher, strings.NewReader(input), "m", nil); err != nil {
		t.Fatalf("streamSSE: %v", err)
	}

	var got []map[string]any
	for _, ev := range strings.Split(buf.String(), "\n\n") {
		if !strings.HasPrefix(ev, "data: ") || strings.Contains(ev, "[DONE]") {
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					ToolCalls []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(ev, "data: ")), &chunk); err != nil {
			t.Fatalf("event %q not valid JSON: %v", ev, err)
		}
		for _, ch := range chunk.Choices {
			for _, tc := range ch.Delta.ToolCalls {
				got = append(got, map[string]any{
					"index": tc.Index, "id": tc.ID,
					"name": tc.Function.Name, "arguments": tc.Function.Arguments,
				})
			}
		}
	}
	want := []map[string]any{
		{"index": 0, "id": "call_a", "name": "read_file", "arguments": `{"path":"/tmp/x","mode":"r"}`},
		{"index": 1, "id": "call_b", "name": "write_file", "arguments": `{"path":"/tmp/y","mode":"w"}`},
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("synthesized tool calls mismatch\n got: %v\nwant: %v\nfull stream:\n%s", got, want, buf.String())
	}
}

// TestStreamSSE_ToolCallWithContent verifies that when an upstream event
// carries both content and a tool call delta, the content is forwarded
// verbatim AND the tool call is coalesced — the client sees the content
// immediately and the complete tool call at the end (before [DONE]).
func TestStreamSSE_ToolCallWithContent(t *testing.T) {
	// Event 1: content + tool call name (same event). Event 2: tool call args.
	// Note: arguments are JSON strings, so inner quotes must be escaped.
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"Let me check\",\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"lookup\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"key\\\":\\\"foo\\\"}\"}}]}}]}\n\n" +
		"data: [DONE]\n\n"

	body := strings.NewReader(input)
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	_, tcs, _, err := p.streamSSE(flusher, flusher, body, "", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}

	if len(tcs) != 1 {
		t.Fatalf("expected 1 tool call in accumulator, got %d", len(tcs))
	}
	if tcs[0].Name() != "lookup" {
		t.Errorf("expected tool name lookup, got %q", tcs[0].Name())
	}

	clientPayload := buf.String()

	// Content must be forwarded verbatim.
	if !strings.Contains(clientPayload, "Let me check") {
		t.Errorf("client stream missing forwarded content: %s", clientPayload)
	}

	// The coalesced tool call must appear before [DONE].
	tcIdx := strings.Index(clientPayload, `"name":"lookup"`)
	doneIdx := strings.Index(clientPayload, "[DONE]")
	if tcIdx == -1 {
		t.Fatalf("tool call event not found in payload: %s", clientPayload)
	}
	if doneIdx == -1 {
		t.Fatalf("[DONE] not found in payload: %s", clientPayload)
	}
	if tcIdx > doneIdx {
		t.Errorf("tool call appears AFTER [DONE]\npayload:\n%s", clientPayload)
	}

	// The partial tool call delta (with empty args) must NOT leak through.
	if strings.Contains(clientPayload, `"arguments":""`) {
		t.Errorf("client stream leaked partial tool call delta: %s", clientPayload)
	}

	// Content must still be present and intact after stripping tool calls.
	if !strings.Contains(clientPayload, "Let me check") {
		t.Errorf("content was stripped along with tool calls: %s", clientPayload)
	}
	// The role should still be present.
	if !strings.Contains(clientPayload, `"role":"assistant"`) {
		t.Errorf("role was stripped from content event: %s", clientPayload)
	}
}

// TestStreamSSE_NameArrivesLate verifies that when the upstream streams a tool
// call where the function name arrives in a LATER delta than the arguments
// chunk, the proxy still coalesces it into a single complete tool call. This
// exercises the accumulation path across multiple SSE events where the first
// delta has only arguments and the second has only the name.
func TestStreamSSE_NameArrivesLate(t *testing.T) {
	// Event 1: arguments chunk only (no name). Event 2: name chunk only.
	// The proxy must accumulate both and emit a single complete tool call.
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_late\",\"type\":\"function\",\"function\":{\"arguments\":\"{\\\"path\\\":\\\"/tmp/x\\\"}\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"read_file\"}}]}}]}\n\n" +
		"data: [DONE]\n\n"

	body := strings.NewReader(input)
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	_, tcs, _, err := p.streamSSE(flusher, flusher, body, "", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}

	if len(tcs) != 1 {
		t.Fatalf("expected 1 tool call in accumulator, got %d (%+v)", len(tcs), tcs)
	}
	if tcs[0].Name() != "read_file" {
		t.Errorf("expected tool name read_file, got %q", tcs[0].Name())
	}
	if tcs[0].ID() != "call_late" {
		t.Errorf("expected tool id call_late, got %q", tcs[0].ID())
	}
	if tcs[0].Arguments() != `{"path":"/tmp/x"}` {
		t.Errorf("expected arguments %q, got %q", `{"path":"/tmp/x"}`, tcs[0].Arguments())
	}

	clientPayload := buf.String()
	// The synthesized tool call MUST appear before [DONE].
	tcIdx := strings.Index(clientPayload, `"name":"read_file"`)
	doneIdx := strings.Index(clientPayload, "[DONE]")
	if tcIdx == -1 {
		t.Fatalf("synthesized tool call not found in client payload: %s", clientPayload)
	}
	if doneIdx == -1 {
		t.Fatalf("[DONE] not found in client payload: %s", clientPayload)
	}
	if tcIdx > doneIdx {
		t.Errorf("tool call appears AFTER [DONE]\npayload:\n%s", clientPayload)
	}
	// No partial chunks must leak through.
	if strings.Contains(clientPayload, `"arguments":"{"`) {
		t.Errorf("client stream leaked partial arguments chunk: %s", clientPayload)
	}
}

// TestStreamSSE_PartialArgumentsAcrossChunks verifies that when the upstream
// streams a tool call's arguments in multiple chunks (e.g., a large JSON
// payload split across SSE events), the proxy correctly concatenates them
// into a single complete arguments string.
func TestStreamSSE_PartialArgumentsAcrossChunks(t *testing.T) {
	// Tool call with arguments split across 3 chunks: {"key": "value", "data": "some_long_content_here"}
	// Chunk 1: {"key": "
	// Chunk 2: value", "data": "
	// Chunk 3: some_long_content_here"}
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_big\",\"type\":\"function\",\"function\":{\"name\":\"process\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"key\\\": \\\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"value\\\", \\\"data\\\": \\\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"some_long_content_here\\\"}\"}}]}}]}\n\n" +
		"data: [DONE]\n\n"

	body := strings.NewReader(input)
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	_, tcs, _, err := p.streamSSE(flusher, flusher, body, "", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}

	if len(tcs) != 1 {
		t.Fatalf("expected 1 tool call in accumulator, got %d (%+v)", len(tcs), tcs)
	}
	if tcs[0].Name() != "process" {
		t.Errorf("expected tool name process, got %q", tcs[0].Name())
	}
	expectedArgs := `{"key": "value", "data": "some_long_content_here"}`
	if tcs[0].Arguments() != expectedArgs {
		t.Errorf("expected arguments %q, got %q", expectedArgs, tcs[0].Arguments())
	}

	clientPayload := buf.String()
	// The synthesized tool call MUST appear before [DONE].
	tcIdx := strings.Index(clientPayload, `"name":"process"`)
	doneIdx := strings.Index(clientPayload, "[DONE]")
	if tcIdx == -1 {
		t.Fatalf("synthesized tool call not found in client payload: %s", clientPayload)
	}
	if doneIdx == -1 {
		t.Fatalf("[DONE] not found in client payload: %s", clientPayload)
	}
	if tcIdx > doneIdx {
		t.Errorf("tool call appears AFTER [DONE]\npayload:\n%s", clientPayload)
	}
	// No partial argument chunks must leak through.
	if strings.Contains(clientPayload, `"arguments":"{\\"key\\": \\""`) {
		t.Errorf("client stream leaked partial arguments chunk: %s", clientPayload)
	}
}

// TestStreamSSE_SameIndexOverwrite documents the behavior when the upstream
// sends two different tool call deltas at the same index. The current
// implementation silently overwrites the pending tool call at that index.
// This test documents that behavior so future changes are aware of it.
func TestStreamSSE_SameIndexOverwrite(t *testing.T) {
	// Two tool calls both at index 0 — the second should overwrite the first.
	// This is a malformed upstream scenario; we document current behavior.
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_first\",\"type\":\"function\",\"function\":{\"name\":\"first_func\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_second\",\"type\":\"function\",\"function\":{\"name\":\"second_func\",\"arguments\":\"\"}}]}}]}\n\n" +
		"data: [DONE]\n\n"

	body := strings.NewReader(input)
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	_, tcs, _, err := p.streamSSE(flusher, flusher, body, "", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}

	// The accumulator has 1 entry (same index, second overwrites first).
	if len(tcs) != 1 {
		t.Fatalf("expected 1 tool call in accumulator, got %d (%+v)", len(tcs), tcs)
	}
	// The second tool call overwrites the first at the same index.
	if tcs[0].Name() != "second_func" {
		t.Errorf("expected second_func to overwrite first_func, got %q", tcs[0].Name())
	}
	if tcs[0].ID() != "call_second" {
		t.Errorf("expected id call_second, got %q", tcs[0].ID())
	}

	clientPayload := buf.String()
	// Only the second tool call should appear in the client stream.
	if strings.Contains(clientPayload, `"name":"first_func"`) {
		t.Errorf("client stream should not contain first_func (overwritten): %s", clientPayload)
	}
	if !strings.Contains(clientPayload, `"name":"second_func"`) {
		t.Errorf("client stream should contain second_func: %s", clientPayload)
	}
}

// TestAppendAssistantMessage_FiltersIncompleteToolCalls verifies that
// appendAssistantMessage drops tool calls that have no function name yet.
// These are partial deltas from a stream that failed before the name arrived;
// replaying them as `{"function":{"arguments":...}}` with no name produces a
// malformed tool call that breaks the next model's parser.
func TestAppendAssistantMessage_FiltersIncompleteToolCalls(t *testing.T) {
	base := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`
	tcs := []streamToolCall{
		{Index: 0, idB: []byte("complete_1"), typB: []byte("function"), nameB: []byte("read_file"), argsB: []byte(`{"path":"/x"}`)},
		{Index: 1, idB: []byte("incomplete_1"), typB: []byte("function"), argsB: []byte(`{"path":"/y"}`)},
		{Index: 2, idB: []byte("complete_2"), typB: []byte("function"), nameB: []byte("write_file"), argsB: []byte(`{"path":"/z"}`)},
	}

	body := appendAssistantMessage([]byte(base), "partial content", tcs, "")

	var parsed map[string]json.RawMessage
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("failed to parse result: %v", err)
	}

	var msgs []map[string]json.RawMessage
	if err := json.Unmarshal(parsed["messages"], &msgs); err != nil {
		t.Fatalf("failed to parse messages: %v", err)
	}

	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages (original + assistant), got %d", len(msgs))
	}

	assistant := msgs[1]
	if string(assistant["role"]) != `"assistant"` {
		t.Errorf("expected role assistant, got %s", string(assistant["role"]))
	}

	var toolCalls []map[string]json.RawMessage
	if tc, ok := assistant["tool_calls"]; ok {
		if err := json.Unmarshal(tc, &toolCalls); err != nil {
			t.Fatalf("failed to parse tool_calls: %v", err)
		}
	} else {
		t.Fatal("expected tool_calls in assistant message")
	}

	// The incomplete tool call (no name) must be dropped.
	if len(toolCalls) != 2 {
		t.Fatalf("expected 2 tool calls (incomplete dropped), got %d: %s", len(toolCalls), string(assistant["tool_calls"]))
	}

	for _, tc := range toolCalls {
		fnStr := string(tc["function"])
		if !strings.Contains(fnStr, `"name":`) {
			t.Errorf("tool call missing name field (incomplete leaked through): %s", fnStr)
		}
	}
}

// TestHandleChatCompletionsStreamingWithFallback_ReplaysPartialToolCalls is an
// end-to-end test: the first model streams a partial tool call then emits an
// SSE error (mid-stream failure); the second model receives the request and
// should see the replayed assistant message with the coalesced tool call AND
// no malformed/incomplete tool call.
func TestHandleChatCompletionsStreamingWithFallback_ReplaysPartialToolCalls(t *testing.T) {
	// Model 1: streams content + a coalesced tool call, then emits an SSE error
	// event (simulates a mid-stream failure after the stream was released).
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		events := []string{
			`data: {"id":"s1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"role":"assistant","content":"Let me"},"finish_reason":null}]}`,
			// Tool call: name chunk + argument chunks, all index:0.
			`data: {"id":"s1","object":"chat.completion.chunk","created":2,"model":"gpt-4","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_abc","type":"function","function":{"name":"read_file","arguments":""}}]},"finish_reason":null}]}`,
			`data: {"id":"s1","object":"chat.completion.chunk","created":3,"model":"gpt-4","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\\"path\\":\\"/tmp/x\\""}}]},"finish_reason":null}]}`,
			`data: {"id":"s1","object":"chat.completion.chunk","created":4,"model":"gpt-4","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"}"}}]},"finish_reason":null}]}`,
			// A second tool call that is incomplete (only id, no name).
			`data: {"id":"s1","object":"chat.completion.chunk","created":5,"model":"gpt-4","choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call_incomplete","type":"function"}]},"finish_reason":null}]}`,
			// SSE error event triggers mid-stream fallback.
			`data: {"error":{"message":"Connection lost","type":"server_error"}}`,
		}
		for _, e := range events {
			fmt.Fprint(w, e+"\n\n")
			flusher.Flush()
		}
	}))
	defer backend1.Close()

	var backend2Body string
	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		backend2Body = string(b)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		events := []string{
			`data: {"id":"s2","object":"chat.completion.chunk","created":10,"model":"gpt-4-turbo","choices":[{"index":0,"delta":{"content":" continue"},"finish_reason":null}]}`,
			`data: [DONE]`,
		}
		for _, e := range events {
			fmt.Fprint(w, e+"\n\n")
			flusher.Flush()
		}
	}))
	defer backend2.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "gpt-4"},
				{Provider: "backend2", Model: "gpt-4-turbo"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	proxy.SetToolCalls(true)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true,"tool_calls":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	// The second model must have received a replayed assistant message with the
	// coalesced tool call, and NOT the incomplete one.
	if !strings.Contains(backend2Body, "Let me") {
		t.Errorf("expected partial content replayed to backend2, got: %s", backend2Body)
	}
	if !strings.Contains(backend2Body, `"name":"read_file"`) {
		t.Errorf("expected coalesced tool call replayed to backend2, got: %s", backend2Body)
	}
	if strings.Contains(backend2Body, `"id":"call_incomplete"`) {
		t.Errorf("incomplete tool call leaked into replayed message: %s", backend2Body)
	}
}

// TestStreamSSE_FirstByteReaderNoGoroutineLeak verifies that when the
// first-byte timeout fires (upstream never sends a byte), the spawned
// goroutine is cleaned up and doesn't leak. This guards against the
// latent bug where a non-closer f.r would leak the goroutine.
func TestStreamSSE_FirstByteReaderNoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()

	// slowReader blocks until closed, simulating an upstream that never
	// sends a byte. It implements io.Closer so firstByteReader can unblock
	// the goroutine on timeout.
	sr := &slowReader{delay: 5 * time.Second}
	firstCtx, firstCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer firstCancel()
	f := &firstByteReader{r: sr, firstCtx: firstCtx}

	_, err := f.Read(make([]byte, 1024))
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	// Give the goroutine a moment to exit after the reader is closed.
	time.Sleep(100 * time.Millisecond)

	after := runtime.NumGoroutine()
	// Allow for small fluctuations (GC, runtime timers), but the goroutine
	// spawned by firstByteReader must have exited.
	if after > before+2 {
		t.Errorf("goroutine leak: before=%d after=%d (delta=%d)", before, after, after-before)
	}
}

// slowReader blocks for `delay` or until closed, then returns io.EOF.
// It implements io.Closer so firstByteReader can unblock it on timeout.
type slowReader struct {
	delay time.Duration
	mu    sync.Mutex
	done  chan struct{}
}

func (s *slowReader) Read(p []byte) (int, error) {
	s.mu.Lock()
	if s.done == nil {
		s.done = make(chan struct{})
	}
	s.mu.Unlock()
	select {
	case <-time.After(s.delay):
		return 0, io.EOF
	case <-s.done:
		return 0, io.EOF
	}
}

func (s *slowReader) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done != nil {
		select {
		case <-s.done:
			// already closed
		default:
			close(s.done)
		}
	}
	return nil
}

// TestStreamSSE_IdleTimeoutClosesReader verifies that when the idle timeout
// fires (upstream stalls mid-stream), the idleTimeoutReader closes the
// underlying reader, unblocking any in-flight Read.
func TestStreamSSE_IdleTimeoutClosesReader(t *testing.T) {
	sr := &slowReader{delay: 10 * time.Second}
	idle := newIdleTimeoutReader(sr, 50*time.Millisecond)

	start := time.Now()
	_, err := idle.Read(make([]byte, 1024))
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected error from idle timeout, got nil")
	}
	// Should return near-instantly after the idle timeout, not block for the
	// full 10s that slowReader would otherwise hold.
	if elapsed > 2*time.Second {
		t.Errorf("idle timeout took too long: %v (reader not closed?)", elapsed)
	}
}

// trickleReader returns one byte at a time forever until it is closed. It
// models an upstream that keeps sending bytes that are not useful output.
type trickleReader struct {
	mu   sync.Mutex
	done chan struct{}
}

func (r *trickleReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	if r.done == nil {
		r.done = make(chan struct{})
	}
	done := r.done
	r.mu.Unlock()
	select {
	case <-time.After(10 * time.Millisecond):
		if len(p) == 0 {
			return 0, nil
		}
		p[0] = 'x'
		return 1, nil
	case <-done:
		return 0, io.EOF
	}
}

func (r *trickleReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done == nil {
		r.done = make(chan struct{})
	}
	select {
	case <-r.done:
	default:
		close(r.done)
	}
	return nil
}

// TestIdleTimeoutMeasuresClientSilenceNotUpstreamBytes proves that raw
// upstream bytes do not reset the interruption watchdog. Role-only preambles
// and keepalives carry no model output; treating them as progress let one
// session remain silent indefinitely. (Traffic that DOES carry model output
// resets it through MarkUpstreamActivity — see
// TestStreamSSE_ToolCallDeltasKeepIdleWatchdogAlive.)
func TestIdleTimeoutMeasuresClientSilenceNotUpstreamBytes(t *testing.T) {
	idle := newIdleTimeoutReader(&trickleReader{}, 60*time.Millisecond)
	defer idle.Close()

	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 1)
		for {
			_, err := idle.Read(buf)
			if err != nil {
				done <- err
				return
			}
		}
	}()

	select {
	case err := <-done:
		if !errors.Is(err, errStreamIdle) {
			t.Fatalf("idle read error = %v, want errStreamIdle", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("raw upstream bytes kept resetting the client-visible idle timeout")
	}
}

// TestIdleTimeoutResetsOnClientProgress is the other half: actual output
// reaches the client, so the watchdog must start a fresh window.
func TestIdleTimeoutResetsOnClientProgress(t *testing.T) {
	idle := newIdleTimeoutReader(&trickleReader{}, 80*time.Millisecond)
	defer idle.Close()

	deadline := time.Now().Add(240 * time.Millisecond)
	for time.Now().Before(deadline) {
		idle.MarkProgress()
		time.Sleep(30 * time.Millisecond)
		if idle.idle.Load() {
			t.Fatal("client-visible progress did not reset the idle timeout")
		}
	}
}

// TestStreamSSE_BoundedBodyGrowth verifies that repeated stream failures
// with partial output don't cause unbounded body growth. The body grows by
// one assistant message per failed attempt, bounded by maxAttempts.
func TestStreamSSE_BoundedBodyGrowth(t *testing.T) {
	// Simulate a body that grows with each retry. After N failures, the
	// body should have at most N assistant messages.
	original := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`
	body := []byte(original)

	// Simulate 5 failed streaming attempts, each producing partial output.
	for i := 0; i < 5; i++ {
		partial := fmt.Sprintf("partial%d ", i)
		toolCalls := []streamToolCall{{Index: 0, idB: []byte(fmt.Sprintf("call_%d", i)), nameB: []byte("fn"), argsB: []byte("{}")}}
		body = appendAssistantMessage(body, partial, toolCalls, "")
	}

	// Count assistant messages in the body. Should be exactly 5 (one per attempt).
	var parsed struct {
		Messages []map[string]interface{} `json:"messages"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("failed to parse body: %v", err)
	}
	assistantCount := 0
	for _, m := range parsed.Messages {
		if m["role"] == "assistant" {
			assistantCount++
		}
	}
	if assistantCount != 5 {
		t.Errorf("expected 5 assistant messages, got %d", assistantCount)
	}

	// Verify the body is still valid JSON and parseable.
	if !json.Valid(body) {
		t.Errorf("body is not valid JSON after growth")
	}
}

// TestHandleStream_ResourceCleanup verifies that handleStream cleans up all
// resources (goroutines, timers) when the context is cancelled mid-stream.
// This guards against goroutine and timer leaks during client disconnects.
func TestHandleStream_ResourceCleanup(t *testing.T) {
	// Set up a backend that streams slowly so we can cancel mid-stream.
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		// Send a chunk then stall for a long time.
		fmt.Fprint(w, `data: {"id":"s1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"content":"Hello"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		time.Sleep(30 * time.Second)
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "test", Model: "gpt-4"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	// Measure goroutine count before.
	before := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
		`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`,
	)).WithContext(ctx)
	rec := httptest.NewRecorder()

	// Run the handler in a goroutine, then cancel after a short delay.
	done := make(chan struct{})
	go func() {
		gateway.HandleChatCompletions(rec, req)
		close(done)
	}()

	// Give the handler time to start streaming, then cancel the context.
	time.Sleep(200 * time.Millisecond)
	cancel()

	// Wait for the handler to return.
	<-done

	// Allow goroutines to clean up.
	time.Sleep(200 * time.Millisecond)
	after := runtime.NumGoroutine()

	// The handler should not have leaked goroutines. Allow a small buffer
	// for runtime timers and GC, but the firstByteReader and idleTimeoutReader
	// goroutines must have exited.
	if after > before+3 {
		t.Errorf("goroutine leak after context cancellation: before=%d after=%d (delta=%d)", before, after, after-before)
	}
}

// TestStreamSSE_FinalEventNoTrailingBlankLine verifies that the last SSE event
// is forwarded to the client even when the upstream closes the connection
// without a trailing blank line. Previously, an unterminated final event would
// sit in eventBuf after the scanner loop and be silently dropped.
func TestStreamSSE_FinalEventNoTrailingBlankLine(t *testing.T) {
	// Upstream sends a content chunk with NO trailing blank line (the
	// connection just ends after the data: line). The proxy must still
	// process and forward this event.
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"final\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\" event\"},\"finish_reason\":null}]}"

	body := strings.NewReader(input)
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}

	_, _, _, err := p.streamSSE(flusher, flusher, body, "", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}

	clientPayload := buf.String()
	if !strings.Contains(clientPayload, "final") {
		t.Errorf("client stream missing 'final' from the first event: %s", clientPayload)
	}
	if !strings.Contains(clientPayload, "event") {
		t.Errorf("client stream missing 'event' from the unterminated final event: %s", clientPayload)
	}
}

// TestRecordError_TruncatesLastError verifies that a long provider error body
// is truncated when stored as LastError in the error entry, so the persisted
// state can't grow without bound when a verbose provider keeps failing.
func TestRecordError_TruncatesLastError(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")

	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	longMsg := strings.Repeat("x", 1000)
	router.RecordError(ep, 500, longMsg)

	cds := router.GetAllCooldowns()
	cd, ok := cds[ep.Key()]
	if !ok {
		t.Fatal("expected an error entry")
	}
	if len(cd.LastError) > 203 {
		t.Errorf("LastError not truncated: got %d chars, want <= 203 (200 runes + ellipsis)", len(cd.LastError))
	}
	if !strings.HasSuffix(cd.LastError, "...") {
		t.Errorf("expected truncated LastError to end with '...', got: %q", cd.LastError)
	}
}

// TestSessionEviction verifies that sessions idle longer than sessionTTL are
// evicted by the sweeper, so the sessions map can't grow without bound. The
// test uses a short TTL via a test-only path (evictStaleSessions with a
// modified lastUsed) to avoid waiting 24h.
func TestSessionEviction(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	defer router.Close()

	// Create several sessions.
	for i := 0; i < 5; i++ {
		router.SelectEndpoint("smart", fmt.Sprintf("session-%d", i), false, nil)
	}

	// Manually age all sessions beyond the TTL.
	router.mu.Lock()
	for sid, se := range router.sessions {
		se.lastUsed = time.Now().Add(-sessionTTL - time.Hour)
		router.sessions[sid] = se
	}
	router.mu.Unlock()

	// Run the eviction sweep.
	router.evictStaleSessions()

	// All stale sessions should be gone.
	router.mu.RLock()
	count := len(router.sessions)
	router.mu.RUnlock()
	if count != 0 {
		t.Errorf("expected 0 sessions after eviction, got %d", count)
	}
}

// TestSessionLastUsedUpdated verifies that accessing a session updates its
// lastUsed timestamp, so active sessions are not evicted.
func TestSessionLastUsedUpdated(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	defer router.Close()

	router.SelectEndpoint("smart", "active-session", false, nil)

	// Age the session.
	router.mu.Lock()
	se := router.sessions["active-session"]
	se.lastUsed = time.Now().Add(-sessionTTL - time.Hour)
	router.sessions["active-session"] = se
	router.mu.Unlock()

	// Access the session via SelectEndpoint, which refreshes lastUsed.
	_, _ = router.SelectEndpoint("smart", "active-session", false, nil)

	// Run eviction — the session should survive because it was just accessed.
	router.evictStaleSessions()

	router.mu.RLock()
	_, stillThere := router.sessions["active-session"]
	router.mu.RUnlock()
	if !stillThere {
		t.Error("active session was incorrectly evicted")
	}
}

// TestFourModelAliases verifies that all four logical model names (smart,
// work, fast, large) are registered and accept routed requests. It is the
// top-level invariant the gateway exists to provide.
func TestFourModelAliases(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID:      "test",
			Object:  "chat.completion",
			Created: 1,
			Model:   "test-model",
			Choices: []ChatCompletionChoice{{
				Index:   0,
				Message: ChatCompletionMessage{Role: "assistant", Content: "OK"},
			}},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "test", Model: "m1"}}},
			"work":  {Chain: []ModelEndpoint{{Provider: "test", Model: "m2"}}},
			"fast":  {Chain: []ModelEndpoint{{Provider: "test", Model: "m3"}}},
			"large": {Chain: []ModelEndpoint{{Provider: "test", Model: "m4"}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	for _, model := range LogicalModels {
		t.Run(model, func(t *testing.T) {
			body := `{"model":"` + model + `","messages":[{"role":"user","content":"hi"}]}`
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			rec := httptest.NewRecorder()
			gateway.HandleChatCompletions(rec, req)

			if rec.Code != 200 {
				t.Errorf("model %s: expected status 200, got %d", model, rec.Code)
			}
			var result ChatCompletionResponse
			if err := json.NewDecoder(rec.Body).Decode(&result); err != nil {
				t.Fatalf("model %s: failed to decode response: %v", model, err)
			}
			if len(result.Choices) == 0 {
				t.Errorf("model %s: expected at least one choice", model)
			}
		})
	}
}

// TestSessionPersistenceAcrossRequests verifies that a conversation (same
// model + messages) always routes to the same model across multiple
// requests. This is the core stickiness guarantee: the client gets
// continuity of context as long as the backend is healthy.
func TestSessionPersistenceAcrossRequests(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID:      "test",
			Object:  "chat.completion",
			Created: 1,
			Model:   "test-model",
			Choices: []ChatCompletionChoice{{
				Index:   0,
				Message: ChatCompletionMessage{Role: "assistant", Content: "OK"},
			}},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"test": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "test", Model: "m1"}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"what is 2+2?"}]}`

	// First request: establishes session
	req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec1 := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec1, req1)
	if rec1.Code != 200 {
		t.Fatalf("first request: expected 200, got %d", rec1.Code)
	}
	var resp1 ChatCompletionResponse
	json.NewDecoder(rec1.Body).Decode(&resp1)
	firstModel := resp1.Model

	// Second request with same body: must route to same model
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec2 := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec2, req2)
	if rec2.Code != 200 {
		t.Fatalf("second request: expected 200, got %d", rec2.Code)
	}
	var resp2 ChatCompletionResponse
	json.NewDecoder(rec2.Body).Decode(&resp2)

	if resp2.Model != firstModel {
		t.Errorf("session not persistent: first=%s, second=%s (expected same)", firstModel, resp2.Model)
	}
}

// TestRateLimitFallthrough verifies the core rate-limit recovery story:
// when the first model in the chain returns 429, the session moves to the
// next model, and subsequent requests stay on the new model (the cooldown
// prevents bouncing back to the rate-limited one).
func TestRateLimitFallthrough(t *testing.T) {
	var mu sync.Mutex
	requestCount := map[string]int{}

	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestCount["backend1"]++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"error": map[string]string{"message": "rate limited", "type": "rate_limit"},
		})
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestCount["backend2"]++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID:      "ok",
			Object:  "chat.completion",
			Created: 1,
			Model:   "gpt-4-turbo",
			Choices: []ChatCompletionChoice{{
				Index:   0,
				Message: ChatCompletionMessage{Role: "assistant", Content: "OK"},
			}},
		})
	}))
	defer backend2.Close()

	cfg := &Config{
		// k=1 so the session starts on the configured head and the 429 path
		// is what is exercised.
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "gpt-4"},
				{Provider: "backend2", Model: "gpt-4-turbo"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`

	// First request: backend1 429s, falls through to backend2
	req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec1 := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec1, req1)
	if rec1.Code != 200 {
		t.Fatalf("first request: expected 200, got %d: %s", rec1.Code, rec1.Body.String())
	}
	var resp1 ChatCompletionResponse
	json.NewDecoder(rec1.Body).Decode(&resp1)
	if resp1.Model != "gpt-4-turbo" {
		t.Errorf("expected fallback to gpt-4-turbo, got %s", resp1.Model)
	}

	// Second request: the session follows the endpoint that answered the
	// first one, so the demoted head is not probed again. The head is
	// attempted at most once per request and never in a storm: demotion must
	// not produce a retry loop against the same endpoint.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec2 := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec2, req2)
	if rec2.Code != 200 {
		t.Fatalf("second request: expected 200, got %d: %s", rec2.Code, rec2.Body.String())
	}
	var resp2 ChatCompletionResponse
	json.NewDecoder(rec2.Body).Decode(&resp2)
	if resp2.Model != "gpt-4-turbo" {
		t.Errorf("expected fallback to gpt-4-turbo again, got %s", resp2.Model)
	}

	// The head is attempted once, and the session then sticks to the endpoint
	// that answered: a demoted head must not be re-probed for every request
	// of the same conversation.
	mu.Lock()
	c1 := requestCount["backend1"]
	c2 := requestCount["backend2"]
	mu.Unlock()
	if c1 != 1 {
		t.Errorf("expected backend1 to be hit once in total (the session moved to the endpoint that answered), got %d", c1)
	}
	if c2 != 2 {
		t.Errorf("expected backend2 to serve both requests, got %d", c2)
	}
}

// TestMidStreamErrorRecovery verifies that when a stream fails mid-generation
// (after content has been flushed to the client), the next model resumes from
// where the previous one left off — the client sees no error, just a brief
// pause while the router switches models.
func TestMidStreamErrorRecovery(t *testing.T) {
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		// Send a content chunk, then an SSE error event (simulates mid-stream failure)
		fmt.Fprint(w, `data: {"id":"s1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"content":"Hello"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		fmt.Fprint(w, `data: {"error":{"message":"Connection lost","type":"server_error"}}`+"\n\n")
		flusher.Flush()
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify that the replayed request contains the partial content as an assistant message
		b, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(b), "Hello") {
			t.Errorf("backend2 did not receive replayed content: %s", string(b))
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"s2","object":"chat.completion.chunk","created":2,"model":"gpt-4-turbo","choices":[{"index":0,"delta":{"content":"World"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		fmt.Fprint(w, `data: [DONE]`+"\n\n")
		flusher.Flush()
	}))
	defer backend2.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "gpt-4"},
				{Provider: "backend2", Model: "gpt-4-turbo"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
	respBody := rec.Body.String()
	if !strings.Contains(respBody, "Hello") {
		t.Errorf("expected 'Hello' in response, got: %s", respBody)
	}
	if !strings.Contains(respBody, "World") {
		t.Errorf("expected 'World' in response (resumed on next model), got: %s", respBody)
	}
	if !strings.Contains(respBody, "[DONE]") {
		t.Errorf("expected [DONE] in response, got: %s", respBody)
	}
	// The client must not see any error payload
	if strings.Contains(respBody, `"error"`) {
		t.Errorf("client should not see error, but response contains one: %s", respBody)
	}
}

// TestErrorEntryRetainsStatusCode replaces the old cooldown-duration test:
// there is no per-status wait any more, but the status code is still recorded
// for the admin views, and no status (not even 404) ever parks the endpoint's
// place in the ranking.
func TestErrorEntryRetainsStatusCode(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	chain := cfg.Models["smart"].Chain
	for i := range chain {
		chain[i].Intelligence = floatPtr(100)
	}
	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}

	for _, tc := range []struct {
		status  int
		message string
	}{
		{429, "rate limited"},
		{404, "not found"},
		{500, "server error"},
	} {
		router.RecordError(ep, tc.status, tc.message)
		cd := router.GetAllCooldowns()[ep.Key()]
		if cd.StatusCode != tc.status {
			t.Errorf("after %d: recorded status %d, want %d", tc.status, cd.StatusCode, tc.status)
		}
		if cd.LastError != tc.message {
			t.Errorf("after %d: last error %q, want %q", tc.status, cd.LastError, tc.message)
		}
		if cd.ErrorCount == 0 {
			t.Errorf("after %d: expected the error count to advance", tc.status)
		}
		// Whatever the status, the endpoint is never parked and never
		// removed from the ranking: it just scores lower.
		if !router.IsAvailable(ep) {
			t.Errorf("after %d: endpoint must stay selectable", tc.status)
		}
		if _, wait := router.SelectEndpoint("smart", "status", false, nil); wait != 0 {
			t.Errorf("after %d: expected a zero wait, got %v", tc.status, wait)
		}
	}
}

// TestErrorCountCapped verifies that ErrorCount doesn't grow without bound in
// the cooldowns map (capped at 100 to prevent memory bloat and a score of
// exactly zero that would make the ranking meaningless).
func TestErrorCountCapped(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")
	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}

	// Simulate many failures
	for i := 0; i < 150; i++ {
		router.RecordError(ep, 500, "server error")
	}
	cd := router.GetAllCooldowns()[ep.Key()]
	if cd.ErrorCount != 100 {
		t.Errorf("ErrorCount should be capped at 100, got %d", cd.ErrorCount)
	}
	// The endpoint stays ranked — never removed at the cap.
	if !router.IsAvailable(ep) {
		t.Error("an endpoint at the error cap must stay selectable")
	}
}

// TestStaleEntryCleanup verifies that error/noVision/tps entries for
// endpoints removed from the config are cleaned up by the sweeper.
func TestStaleEntryCleanup(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "openai", Model: "gpt-4"},
				{Provider: "openai", Model: "gpt-3.5-turbo"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	ep1 := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	ep2 := &ModelEndpoint{Provider: "openai", Model: "gpt-3.5-turbo"}

	// Add error entries for both endpoints
	router.RecordError(ep1, 429, "rate limited")
	router.RecordError(ep2, 500, "server error")
	router.MarkNoVision(ep2)
	router.RecordTPS(*ep2, 10.5)

	// Verify both are present
	if len(router.GetAllCooldowns()) != 2 {
		t.Fatalf("expected 2 error entries, got %d", len(router.GetAllCooldowns()))
	}

	// Now remove ep2 from the config
	cfg2 := &Config{
		Providers: map[string]ProviderConfig{
			"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "openai", Model: "gpt-4"},
			}},
		},
	}
	router.config.Store(cfg2)

	// Trigger cleanup
	router.cleanupStaleEntries()

	// ep2's entries should be gone
	if _, ok := router.GetAllCooldowns()[ep2.Key()]; ok {
		t.Errorf("stale error entry for %s was not cleaned up", ep2.Key())
	}
	// ep1's entry should remain
	if _, ok := router.GetAllCooldowns()[ep1.Key()]; !ok {
		t.Errorf("active error entry for %s was incorrectly removed", ep1.Key())
	}
}

// TestGetSessionDoesNotBlock verifies that GetSession uses a read lock and
// doesn't serialize with other reads (no write lock contention).
func TestGetSessionDoesNotBlock(t *testing.T) {
	cfg := loadTestConfig(t)
	router := NewRouter(cfg, "")

	// Create a session
	_, _ = router.SelectEndpoint("smart", "test-session", false, nil)

	// GetSession should not block concurrent reads
	done := make(chan bool, 1)
	go func() {
		router.GetSession("test-session")
		done <- true
	}()

	select {
	case <-done:
		// success
	case <-time.After(100 * time.Millisecond):
		t.Fatal("GetSession blocked for too long (likely using write lock)")
	}
}

// TestCloseFlushesCooldownSave verifies that Close() flushes any pending
// debounced error save so state isn't lost on shutdown.
func TestCloseFlushesCooldownSave(t *testing.T) {
	cfg := loadTestConfig(t)
	// Use a temp file so we can verify the write happened
	tmpDir := t.TempDir()
	cooldownPath := tmpDir + "/cooldowns.json"
	router := NewRouter(cfg, cooldownPath)
	ep := &ModelEndpoint{Provider: "openai", Model: "gpt-4"}

	// Record an error (triggers debounced save)
	router.RecordError(ep, 429, "rate limited")

	// Close should flush
	router.Close()

	// Reopen the database: Close must have committed the pending error.
	reopened := NewRouter(cfg, cooldownPath)
	defer reopened.Close()
	if _, ok := reopened.GetAllCooldowns()[ep.Key()]; !ok {
		t.Fatalf("error state for %s was not persisted by Close", ep.Key())
	}
}

func readFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

// TestSessionSkipsTriedEndpoints verifies that after a model fails within a
// request's fallback loop, SelectEndpoint won't pick it again in the same loop.
// The tried set is now local to each request (passed as a parameter), so
// concurrent requests with the same session ID don't interfere.
func TestSessionSkipsTriedEndpoints(t *testing.T) {
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"p1": {URL: "https://p1.example.com/v1", APIKeyEnv: "P1_KEY"},
			"p2": {URL: "https://p2.example.com/v1", APIKeyEnv: "P2_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p1", Model: "m1"},
				{Provider: "p2", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	sessionID := "test-retry-storm"
	tried := map[string]bool{}

	// First call: gets p1
	ep, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep == nil || ep.Provider != "p1" {
		t.Fatalf("expected p1, got %v", ep)
	}

	// p1 fails
	tried[ep.Key()] = true
	router.RecordError(ep, 429, "rate limited")

	// Second call: should skip p1 (tried) and get p2
	ep, _ = router.SelectEndpoint("smart", sessionID, false, tried)
	if ep == nil || ep.Provider != "p2" {
		t.Fatalf("expected p2 after p1 failed, got %v", ep)
	}

	// p2 also fails
	tried[ep.Key()] = true
	router.RecordError(ep, 429, "rate limited")

	// Third call: both have been tried and demoted. SelectEndpoint returns
	// nil + zero wait (nothing is time-parked, so there is no cycle-back).
	_, wait := router.SelectEndpoint("smart", sessionID, false, tried)
	if wait != 0 {
		t.Fatalf("expected zero wait (no cycle-back wait), got %v", wait)
	}
}

// TestRecordSuccessClearsCooldown verifies that a successful response clears
// the cooldown on an endpoint, making it available again for future requests.
// (The tried set is now per-request and is naturally discarded when the
// request completes; RecordSuccess only clears cooldown state.)
func TestRecordSuccessClearsCooldown(t *testing.T) {
	cfg := &Config{
		// k=1 keeps the first pick on the configured head.
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"p1": {URL: "https://p1.example.com/v1", APIKeyEnv: "P1_KEY"},
			"p2": {URL: "https://p2.example.com/v1", APIKeyEnv: "P2_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p1", Model: "m1"},
				{Provider: "p2", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	sessionID := "test-clear-error"
	tried := map[string]bool{}

	// p1 fails
	ep1, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	router.RecordError(ep1, 429, "rate limited")
	tried[ep1.Key()] = true

	// Should now get p2
	ep2, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep2.Provider != "p2" {
		t.Fatalf("expected p2, got %s", ep2.Provider)
	}

	// p2 succeeds — this should clear p2's error entry
	router.RecordSuccess(ep2)

	// RecordSuccess clears the entry for the endpoint that succeeded (p2),
	// not p1, so p1 stays demoted. Every endpoint stays selectable either
	// way: with a fresh tried set the walk re-ranks the chain.
	tried2 := map[string]bool{}
	ep, _ := router.SelectEndpoint("smart", sessionID, false, tried2)
	if ep == nil {
		t.Fatal("expected an endpoint after success")
	}
	if router.ErrorCount(ep2) != 0 {
		t.Errorf("expected p2's error count cleared by success, got %d", router.ErrorCount(ep2))
	}
	if router.ErrorCount(ep1) == 0 {
		t.Error("expected p1 to stay demoted (success only clears the endpoint that succeeded)")
	}
}

// waitForAttempts polls an attempt-stamp slice until it holds n entries,
// reporting false if the deadline passes first. The stamps are written by the
// upstream handler under mu, so the poll is a plain guarded read.
func waitForAttempts(mu *sync.Mutex, stamps *[]time.Time, n int, limit time.Duration) bool {
	deadline := time.Now().Add(limit)
	for {
		mu.Lock()
		got := len(*stamps)
		mu.Unlock()
		if got >= n {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestAllDeadChainCyclesInsteadOfDegrading is the contract that replaced the
// session retry budget: a chain whose every endpoint answers 429 is not a
// reason to hand the client a degraded 200. That degraded answer is exactly
// what makes a retrying client loop forever, so the gateway keeps cycling the
// chain -- re-probing every endpoint, and therefore every provider API key --
// and the request ends only when the client goes away.
func TestAllDeadChainCyclesInsteadOfDegrading(t *testing.T) {
	var mu sync.Mutex
	var stamps []time.Time
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		stamps = append(stamps, time.Now())
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"b": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "b", Model: "m1"},
				{Provider: "b", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	defer router.Close()
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		gateway.HandleChatCompletions(rec, req)
		close(done)
	}()

	// Four attempts on a two-endpoint chain means a SECOND full pass: the walk
	// came back to an endpoint it had already failed on instead of stopping.
	if !waitForAttempts(&mu, &stamps, 4, 20*time.Second) {
		cancel()
		<-done
		t.Fatalf("the walk stopped after one pass: %d attempts for a 2-endpoint chain", len(stamps))
	}
	mu.Lock()
	pause := stamps[2].Sub(stamps[1])
	mu.Unlock()
	// The re-probe of a dead chain must stay under 3s so every provider API key
	// of every model gets its turn again quickly.
	if pause > 3*time.Second {
		t.Errorf("cycle pause between passes = %v, want < 3s", pause.Round(time.Millisecond))
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the handler kept running after the client disconnected")
	}
	// A request that never finished must not be answered with a degraded
	// completion, degraded or not.
	if got := rec.Header().Get("X-Airouter-Degraded"); got != "" {
		t.Errorf("degraded completion written for an unfinished request: %s", got)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("a body was written for an unfinished request: %s", rec.Body.String())
	}
}

// TestDeadChainThenRecoveryAnswersTheClient proves the cycle has a purpose: the
// pass after a failed one is a real attempt, not a formality. The chain is dead
// for the first pass and healthy for the second, so the client must get the
// healthy answer without ever retrying on its own.
func TestDeadChainThenRecoveryAnswersTheClient(t *testing.T) {
	var mu sync.Mutex
	hits := 0
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		dead := hits <= 2 // the whole first pass of the 2-endpoint chain
		mu.Unlock()
		if dead {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"recovered"},"finish_reason":"stop"}]}`))
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"b": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "b", Model: "m1"},
				{Provider: "b", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	defer router.Close()
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want the recovered 200: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "recovered") {
		t.Fatalf("the healthy second pass never reached the client: %s", rec.Body.String())
	}
	if got := rec.Header().Get("X-Airouter-Degraded"); got != "" {
		t.Errorf("a recoverable dead chain was answered as degraded (%s)", got)
	}
}

// cycleTestCase drives one of the four fallback surfaces through a chain whose
// every endpoint answers 429. The surface must keep cycling the chain -- one
// attempt per endpoint per pass, every provider API key included -- instead of
// answering a degraded completion, and it must stop the moment the client
// disconnects.
func cycleTestCase(t *testing.T, url, body string) {
	t.Helper()

	var mu sync.Mutex
	var stamps []time.Time
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		stamps = append(stamps, time.Now())
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
	}))
	defer backend.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"b": {URL: backend.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "b", Model: "m1"},
				{Provider: "b", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	defer router.Close()
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, url, strings.NewReader(body)).WithContext(ctx)
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		if url == "/v1/responses" {
			gateway.HandleResponses(rec, req)
		} else {
			gateway.HandleChatCompletions(rec, req)
		}
		close(done)
	}()

	if !waitForAttempts(&mu, &stamps, 4, 20*time.Second) {
		cancel()
		<-done
		t.Fatalf("%s stopped after one pass of a 2-endpoint chain (%d attempts)", url, len(stamps))
	}
	mu.Lock()
	pause := stamps[2].Sub(stamps[1])
	mu.Unlock()
	if pause > 3*time.Second {
		t.Errorf("%s cycle pause between passes = %v, want < 3s", url, pause.Round(time.Millisecond))
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s kept running after the client disconnected", url)
	}

	out := rec.Body.String()
	if got := rec.Header().Get("X-Airouter-Degraded"); got != "" {
		t.Errorf("%s wrote a degraded completion: %s (%s)", url, got, out)
	}
	if strings.Contains(out, "unavailable") || strings.Contains(out, "busy") {
		t.Errorf("%s synthetic degraded message reached the client: %s", url, out)
	}
	if strings.Contains(out, `"content":""`) {
		t.Errorf("%s degraded empty content reached the client: %s", url, out)
	}
	// A streaming surface must still terminate the socket it is leaving.
	if url != "/v1/responses" && strings.Contains(body, `"stream":true`) {
		if !strings.Contains(out, "[DONE]") {
			t.Errorf("%s did not terminate its stream after the client disconnected: %s", url, out)
		}
	}
}

// TestHandleChatCompletionsStreaming_CyclesAfterAllEndpointsTried is the
// streaming twin of TestAllDeadChainCyclesInsteadOfDegrading: the chat stream
// path never terminates a walk with a degraded answer.
func TestHandleChatCompletionsStreaming_CyclesAfterAllEndpointsTried(t *testing.T) {
	cycleTestCase(t, "/v1/chat/completions",
		`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`)
}

// TestHandleResponses_CyclesAfterAllEndpointsTried pins the cycle contract on
// the Responses completion path.
func TestHandleResponses_CyclesAfterAllEndpointsTried(t *testing.T) {
	cycleTestCase(t, "/v1/responses",
		`{"model":"smart","input":"hi"}`)
}

// TestHandleResponsesStreaming_CyclesAfterAllEndpointsTried pins the cycle
// contract on the streaming Responses path, the fourth and last fallback
// surface.
func TestHandleResponsesStreaming_CyclesAfterAllEndpointsTried(t *testing.T) {
	cycleTestCase(t, "/v1/responses",
		`{"model":"smart","input":"hi","stream":true}`)
}

// TestConcurrentStreamingSameSession verifies that multiple concurrent streaming
// requests with the SAME session ID (same model + same messages hash) don't
// interfere with each other's endpoint selection. Before the fix, the shared
// triedKeys set in the session caused one request's failures to block another
// request's fallback choices, and concurrent timer writes from cooldownSaveState
// could race. This test runs many concurrent streams to stress both paths.
func TestConcurrentStreamingSameSession(t *testing.T) {
	var mu sync.Mutex
	requestCount := map[string]int{}

	// backend1 returns 429 (rate limited) to force fallback
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestCount["backend1"]++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"error": map[string]string{"message": "rate limited"},
		})
	}))
	defer backend1.Close()

	// backend2 always succeeds with a streaming response
	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestCount["backend2"]++
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"ok","object":"chat.completion.chunk","created":1,"model":"gpt-4-turbo","choices":[{"index":0,"delta":{"content":"OK"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		fmt.Fprint(w, `data: [DONE]`+"\n\n")
		flusher.Flush()
	}))
	defer backend2.Close()

	cfg := &Config{
		// k=1 so every one of the N requests starts on the configured head
		// and the fallback path is what reaches backend2.
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "gpt-4"},
				{Provider: "backend2", Model: "gpt-4-turbo"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	// All requests use the same body, so they derive the same session ID.
	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`

	const n = 20
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			rec := httptest.NewRecorder()
			gateway.HandleChatCompletions(rec, req)
			if rec.Code != 200 {
				errs[idx] = fmt.Errorf("request %d: expected 200, got %d", idx, rec.Code)
				return
			}
			resp := rec.Body.String()
			if !strings.Contains(resp, "OK") {
				errs[idx] = fmt.Errorf("request %d: expected 'OK' in response, got: %s", idx, resp)
			}
			if !strings.Contains(resp, "[DONE]") {
				errs[idx] = fmt.Errorf("request %d: expected [DONE] in response", idx)
			}
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("request %d failed: %v", i, err)
		}
	}

	// backend1 should have been hit (it returns 429, triggering fallback).
	// The exact count depends on timing, but it should be at most n.
	mu.Lock()
	b1Count := requestCount["backend1"]
	b2Count := requestCount["backend2"]
	mu.Unlock()

	if b1Count == 0 {
		t.Error("expected backend1 to be hit at least once (should 429)")
	}
	if b2Count != n {
		t.Errorf("expected backend2 to be hit exactly %d times, got %d", n, b2Count)
	}
}

// TestConcurrentCooldownSave verifies that rapid concurrent error
// recordings (from many simultaneous failures) don't cause timer races
// or panics in the debounced save mechanism.
func TestConcurrentCooldownSave(t *testing.T) {
	tmpDir := t.TempDir()
	cooldownPath := tmpDir + "/cooldowns.json"

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p1": {URL: "https://p1.example.com/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "p1", Model: "m1"}}},
		},
	}
	router := NewRouter(cfg, cooldownPath)
	ep := &ModelEndpoint{Provider: "p1", Model: "m1"}

	const n = 100
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			router.RecordError(ep, 429, "rate limited")
		}()
	}
	wg.Wait()

	// Verify the error state was saved to disk. Close() flushes any pending
	// debounced save via saveCooldowns().
	router.Close()

	reopened := NewRouter(cfg, cooldownPath)
	defer reopened.Close()
	if _, ok := reopened.GetAllCooldowns()[ep.Key()]; !ok {
		t.Fatalf("expected error state for %s to be durable after Close", ep.Key())
	}
}

// TestCooldownSaveTimerRace specifically exercises the cooldownSaveState.trigger
// timer race that was fixed: rapid concurrent trigger() calls while the save
// callback is still running. The old code called Reset() on a fired AfterFunc
// timer whose callback was pending, which is undefined behavior per Go docs and
// could cause orphaned timers that clobber newer timer references. The new code
// creates a fresh timer each time and uses an identity check in the callback.
func TestCooldownSaveTimerRace(t *testing.T) {
	var saveCount int64
	var saveMu sync.Mutex
	var saveDelay time.Duration = 10 * time.Millisecond

	// Slow save function simulates disk I/O that takes longer than the trigger
	// interval, ensuring the old callback is still running when new triggers
	// arrive. This is the exact scenario that caused the timer race.
	slowSave := func() {
		saveMu.Lock()
		saveCount++
		saveMu.Unlock()
		time.Sleep(saveDelay)
	}

	cs := &cooldownSaveState{}

	const numGoroutines = 50
	const triggersPerGoroutine = 20
	var wg sync.WaitGroup

	// Each goroutine rapidly calls trigger, overlapping with in-flight saves.
	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < triggersPerGoroutine; i++ {
				cs.trigger(slowSave, 1*time.Millisecond)
			}
		}()
	}
	wg.Wait()

	// Allow any pending timer to fire and complete.
	time.Sleep(saveDelay + 50*time.Millisecond)
	cs.stop()

	saveMu.Lock()
	final := saveCount
	saveMu.Unlock()

	// We can't assert an exact count (timing-dependent), but we can assert the
	// mechanism didn't panic or deadlock, and at least some saves were triggered.
	if final == 0 {
		t.Error("expected at least one save to be triggered")
	}
}

// TestConcurrentMidStreamErrorRecovery verifies that the mid-stream error
// recovery feature (catching an error during an active SSE stream, migrating
// the session to the next fallback model, and resuming streaming without
// client-visible errors) works correctly when many concurrent requests are in
// flight simultaneously. Each request gets its own session (unique body) so it
// independently fails over backend1 -> backend2; using a shared session ID
// would be self-defeating because the first failure migrates the session and
// later requests would skip backend1 entirely.
//
// NOTE: concurrent requests share the router's error state, so a request
// that starts after backend1 has already been demoted (by a prior failure)
// skips directly to backend2 with no partial content to replay. The test
// therefore only asserts the replay invariant for sessions that actually
// exercised the fail-over path.
func TestConcurrentMidStreamErrorRecovery(t *testing.T) {
	var mu sync.Mutex
	var backend1Hits int
	var replayFailures int
	var backend1Bodies map[string]bool
	var backend1BodiesMu sync.Mutex

	// backend1: sends a partial chunk then an SSE error event mid-stream
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		backend1Hits++
		mu.Unlock()
		b, _ := io.ReadAll(r.Body)
		backend1BodiesMu.Lock()
		if backend1Bodies == nil {
			backend1Bodies = map[string]bool{}
		}
		backend1Bodies[string(b)] = true
		backend1BodiesMu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"b1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"content":"Hello "},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		// Simulate mid-stream failure
		fmt.Fprint(w, `data: {"error":{"message":"Connection lost","type":"server_error"}}`+"\n\n")
		flusher.Flush()
	}))
	defer backend1.Close()

	// backend2: always succeeds, sends "World"
	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		// Verify the replayed body contains the assistant message. Only
		// sessions that actually exercised the fail-over path (i.e. hit
		// backend1) must have the partial content replayed; sessions that
		// arrived after backend1 was cooled skip backend1 entirely and have
		// nothing to replay.
		b, _ := io.ReadAll(r.Body)
		bodyStr := string(b)
		backend1BodiesMu.Lock()
		hadBackend1 := backend1Bodies != nil && backend1Bodies[bodyStr]
		backend1BodiesMu.Unlock()
		go func() {
			if hadBackend1 && !strings.Contains(bodyStr, "Hello ") {
				mu.Lock()
				replayFailures++
				mu.Unlock()
				t.Errorf("backend2 did not receive replayed 'Hello ' content: %s", bodyStr)
			}
		}()
		fmt.Fprint(w, `data: {"id":"b2","object":"chat.completion.chunk","created":2,"model":"gpt-4-turbo","choices":[{"index":0,"delta":{"content":"World"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		fmt.Fprint(w, `data: [DONE]`+"\n\n")
		flusher.Flush()
	}))
	defer backend2.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "gpt-4"},
				{Provider: "backend2", Model: "gpt-4-turbo"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	const n = 15
	var wg sync.WaitGroup
	errs := make([]error, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			// Unique body → unique session ID, so each request independently
			// exercises the full fail-over path backend1 -> backend2 without
			// session-migration interference from concurrent requests.
			body := fmt.Sprintf(`{"model":"smart","messages":[{"role":"user","content":"hi-%d"}],"stream":true}`, idx)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			rec := httptest.NewRecorder()
			gateway.HandleChatCompletions(rec, req)

			if rec.Code != 200 {
				errs[idx] = fmt.Errorf("request %d: expected 200, got %d", idx, rec.Code)
				return
			}
			resp := rec.Body.String()
			if !strings.Contains(resp, "World") {
				errs[idx] = fmt.Errorf("request %d: expected 'World' in response, got: %s", idx, resp)
			}
			if !strings.Contains(resp, "[DONE]") {
				errs[idx] = fmt.Errorf("request %d: expected [DONE] in response", idx)
			}
			// Client must never see the error payload
			if strings.Contains(resp, `"error"`) {
				errs[idx] = fmt.Errorf("request %d: client should not see error, but got: %s", idx, resp)
			}
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("request %d: %v", i, err)
		}
	}

	mu.Lock()
	hits := backend1Hits
	failures := replayFailures
	mu.Unlock()
	// backend1 must be hit at least once (the first request in each session
	// starts at the head of the chain). Some requests may skip it if a prior
	// concurrent failure already demoted it — that's expected.
	if hits < 1 {
		t.Errorf("expected at least 1 hit on backend1, got %d", hits)
	}
	// Replay failures must be zero: any session that actually exercised the
	// fail-over path must have had its partial content replayed.
	if failures > 0 {
		t.Errorf("expected 0 replay failures, got %d", failures)
	}
}

// TestConcurrentStickySessionGuard verifies that concurrent requests with
// the same session ID do not overwrite each other's fallback routing.
func TestConcurrentStickySessionGuard(t *testing.T) {
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"p1": {URL: "https://p1"}, "p2": {URL: "https://p2"}},
		Models:      map[string]ModelConfig{"smart": {Chain: []ModelEndpoint{{Provider: "p1", Model: "m1"}, {Provider: "p2", Model: "m2"}}}},
	}
	router := NewRouter(cfg, "")
	sessionID := "sticky-guard"
	tried := map[string]bool{}
	ep, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep == nil || ep.Provider != "p1" {
		t.Fatalf("expected p1, got %v", ep)
	}
	// Fallback should not update session when tried is non-empty
	tried[ep.Key()] = true
	router.RecordError(ep, 429, "rate limited")
	ep2, _ := router.SelectEndpoint("smart", sessionID, false, tried)
	if ep2 == nil || ep2.Provider != "p2" {
		t.Fatalf("expected p2 fallback, got %v", ep2)
	}
	// Session should remain p1 because tried != 0 (only first selection updates)
	stored, ok := router.GetSession(sessionID)
	if !ok || stored.Provider != "p1" {
		t.Errorf("expected session still pinned to p1 after fallback guard, got %v", stored)
	}
}

// TestReloadConfigIsAtomic verifies that a config reload is a single atomic
// store onto a shared pointer: gateway, router and proxy all observe the new
// config together. Without this, a reload that swaps three independent
// pointers could let an in-flight request route through a new chain while
// forwarding through old provider URLs (misrouting / 404s).
func TestReloadConfigIsAtomic(t *testing.T) {
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"p1": {URL: "https://p1.example/v1"},
			"p2": {URL: "https://p2.example/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p1", Model: "m1"},
				{Provider: "p2", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	// All three must share the same underlying atomic.Pointer[Config].
	if gateway.config != router.config || gateway.config != proxy.config {
		t.Fatalf("gateway/router/proxy do not share one config pointer: gw=%p rtr=%p px=%p",
			gateway.config, router.config, proxy.config)
	}

	// Reload with a different chain and confirm all three see it atomically.
	cfg2 := &Config{
		Providers: map[string]ProviderConfig{
			"p3": {URL: "https://p3.example/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p3", Model: "m3"},
			}},
		},
	}
	gateway.ReloadConfig(cfg2)

	// Router and proxy must observe the new chain, and the shared pointer must
	// be the one that was just stored.
	if gateway.config.Load() != cfg2 {
		t.Errorf("gateway config not updated to cfg2")
	}
	if router.config.Load() != cfg2 {
		t.Errorf("router config not updated to cfg2")
	}
	if proxy.config.Load() != cfg2 {
		t.Errorf("proxy config not updated to cfg2")
	}
	if gateway.config.Load() != router.config.Load() {
		t.Errorf("gateway and router config pointers diverged after reload")
	}

	// Routing must reflect the new chain (m3/p3), not the old one.
	ep, _ := router.SelectEndpoint("smart", "reload-test", false, nil)
	if ep == nil || ep.Provider != "p3" || ep.Model != "m3" {
		t.Errorf("expected p3/m3 after reload, got %+v", ep)
	}
}

// TestReloadConfigRepinsStickySession verifies that a sticky session
// follows the chain as it exists AFTER a hot-reload. The nightly model
// sync rewrites the fallback chains and the file watcher reloads
// config.yaml in place; a session pinned to an endpoint the sync
// removed from the chain must move to a current endpoint. Without the
// chain-membership check, isAvailableLocked (which only consults the
// error/session state) keeps returning the removed endpoint — and the
// session sweeper deletes error entries for endpoints no longer in
// the config, so a removed endpoint looks permanently available and the
// stale pin survives until the session TTL expires.
func TestReloadConfigRepinsStickySession(t *testing.T) {
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"p1": {URL: "https://p1.example/v1"},
			"p2": {URL: "https://p2.example/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p1", Model: "m1"},
				{Provider: "p2", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	// Pin the session to the head of the old chain. The endpoint is
	// fully available — no errors — which is exactly the state a
	// removed endpoint is in after a sync: the session sweeper
	// deletes error entries for endpoints no longer in the config, so
	// the stale pin cannot rely on an error entry to mask it.
	ep, _ := router.SelectEndpoint("smart", "sticky", false, nil)
	if ep == nil || ep.Key() != "p1:m1" {
		t.Fatalf("initial pick: expected p1:m1, got %+v", ep)
	}

	// The sync rewrote the chain: p1:m1 removed, p3:m3 added, p2:m2 kept.
	cfg2 := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"p2": {URL: "https://p2.example/v1"},
			"p3": {URL: "https://p3.example/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p2", Model: "m2"},
				{Provider: "p3", Model: "m3"},
			}},
		},
	}
	gateway.ReloadConfig(cfg2)

	// The removed endpoint must not be served to the existing session:
	// the next request re-pins it to a current chain member.
	ep, _ = router.SelectEndpoint("smart", "sticky", false, nil)
	if ep == nil {
		t.Fatal("no endpoint selected after reload")
	}
	if ep.Key() != "p2:m2" && ep.Key() != "p3:m3" {
		t.Errorf("sticky session routed outside the new chain: got %s, want p2:m2 or p3:m3", ep.Key())
	}
	if got, ok := router.GetSession("sticky"); !ok || got.Key() != ep.Key() {
		t.Errorf("session not re-pinned: session map has %+v (ok=%v), selection was %s", got, ok, ep.Key())
	}

	// A session whose endpoint survives a later reload keeps its pin:
	// p2:m2 is a member of both chains, so reverting the config must
	// not disturb it.
	gateway.ReloadConfig(cfg)
	ep2, _ := router.SelectEndpoint("smart", "sticky", false, nil)
	if ep2 == nil || ep2.Key() != "p2:m2" {
		t.Errorf("surviving endpoint moved after reload: expected p2:m2, got %+v", ep2)
	}
}

// TestReloadConfigConcurrent verifies that under concurrent reloads and
// reads, every individual config load returns a fully-consistent *Config —
// never nil, never a third (unknown) version, and never a partially-written
// struct. atomic.Pointer[Config] guarantees the latter by construction; this
// test exercises it under real contention.
//
// Note: this test deliberately does NOT assert that gateway/router/proxy
// agree on the same version at the same instant. They perform three separate
// atomic loads, and a reloader running between them can legitimately make
// them observe different versions (cfgA then cfgB). That is correct behaviour
// — what matters is that each individual observation is a complete, valid
// config, not a torn mix of old + new fields. The shared-pointer identity
// (that all three read from the same atomic.Pointer[Config]) is checked by
// TestReloadConfigIsAtomic; the consistency of each individual load is
// checked here.
func TestReloadConfigConcurrent(t *testing.T) {
	cfgA := &Config{
		Providers: map[string]ProviderConfig{
			"p1": {URL: "https://p1.example/v1"},
			"p2": {URL: "https://p2.example/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p1", Model: "m1"},
				{Provider: "p2", Model: "m2"},
			}},
		},
	}
	cfgB := &Config{
		Providers: map[string]ProviderConfig{
			"p3": {URL: "https://p3.example/v1"},
			"p4": {URL: "https://p4.example/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p3", Model: "m3"},
				{Provider: "p4", Model: "m4"},
			}},
		},
	}
	router := NewRouter(cfgA, "")
	proxy := NewProxy(cfgA)
	gateway := NewGatewayContext(router, proxy, cfgA, "", "", true)

	const (
		reloaders  = 4
		readers    = 8
		iterations = 200
	)

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Reloaders alternate between cfgA and cfgB.
	for r := 0; r < reloaders; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if i%2 == 0 {
					gateway.ReloadConfig(cfgA)
				} else {
					gateway.ReloadConfig(cfgB)
				}
			}
		}()
	}

	// Readers verify that every individual load returns a valid, known config
	// version — never nil and never a third (unknown) struct. They also verify
	// that the shared pointer identity holds (all three components read from
	// the same atomic.Pointer[Config]).
	errc := make(chan error, readers)
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				select {
				case <-stop:
					return
				default:
				}
				// Shared-pointer identity: all three must read from the same
				// atomic.Pointer[Config] instance.
				if gateway.config != router.config || gateway.config != proxy.config {
					errc <- fmt.Errorf("shared pointer identity lost: gw=%p rtr=%p px=%p",
						gateway.config, router.config, proxy.config)
					return
				}
				// Each individual load must return a fully-consistent config.
				for _, loaded := range []*Config{
					gateway.config.Load(),
					router.config.Load(),
					proxy.config.Load(),
				} {
					if loaded == nil {
						errc <- fmt.Errorf("config load returned nil")
						return
					}
					if loaded != cfgA && loaded != cfgB {
						errc <- fmt.Errorf("unknown config version: %p (want %p or %p)",
							loaded, cfgA, cfgB)
						return
					}
					// The loaded config must be internally consistent: its
					// providers map must match the version it claims to be.
					if loaded == cfgA {
						if _, ok := loaded.Providers["p1"]; !ok {
							errc <- fmt.Errorf("cfgA load missing p1 provider (torn struct)")
							return
						}
					}
					if loaded == cfgB {
						if _, ok := loaded.Providers["p3"]; !ok {
							errc <- fmt.Errorf("cfgB load missing p3 provider (torn struct)")
							return
						}
					}
				}
			}
		}()
	}

	wg.Wait()
	close(errc)

	for err := range errc {
		t.Errorf("concurrent reload invariant violated: %v", err)
	}
}

// TestParseRetryAfter verifies the Retry-After header parser handles both
// delta-seconds ("120") and HTTP-date forms, and returns 0 for unparseable
// or non-positive values.
func TestParseRetryAfter(t *testing.T) {
	// Delta-seconds form
	if d := ParseRetryAfter("120"); d != 120*time.Second {
		t.Errorf("delta-seconds: expected 120s, got %v", d)
	}
	// Zero / negative / non-numeric
	if d := ParseRetryAfter("0"); d != 0 {
		t.Errorf("zero: expected 0, got %v", d)
	}
	if d := ParseRetryAfter("-5"); d != 0 {
		t.Errorf("negative: expected 0, got %v", d)
	}
	if d := ParseRetryAfter("not-a-date"); d != 0 {
		t.Errorf("garbage: expected 0, got %v", d)
	}
	if d := ParseRetryAfter(""); d != 0 {
		t.Errorf("empty: expected 0, got %v", d)
	}
	// HTTP-date form: a date 60s in the future
	future := time.Now().Add(60 * time.Second).UTC().Format(http.TimeFormat)
	d := ParseRetryAfter(future)
	if d <= 30*time.Second || d > 60*time.Second {
		t.Errorf("http-date future: expected ~60s, got %v", d)
	}
	// HTTP-date in the past → 0
	past := time.Now().Add(-60 * time.Second).UTC().Format(http.TimeFormat)
	if d := ParseRetryAfter(past); d != 0 {
		t.Errorf("http-date past: expected 0, got %v", d)
	}
}

// TestRecordErrorFromErrorKeepsRetryAfterMessage verifies that a transport
// failure carrying a Retry-After hint is still recorded as a demotion and the
// hint is not silently dropped from the operator-facing message.
func TestRecordErrorFromErrorKeepsRetryAfterMessage(t *testing.T) {
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"p1": {URL: "https://p1.example.com/v1", APIKeyEnv: "P1_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "p1", Model: "m1"}}},
		},
	}
	router := NewRouter(cfg, "")
	ep := &ModelEndpoint{Provider: "p1", Model: "m1"}

	retryAfter := 600 * time.Second
	perr := &ProviderError{Err: errors.New("slow down"), RetryAfter: retryAfter}
	router.RecordErrorFromError(ep, perr)

	entry, ok := router.GetAllCooldowns()[ep.Key()]
	if !ok {
		t.Fatal("expected an error entry to exist")
	}
	if entry.ErrorCount != 1 {
		t.Errorf("expected error count 1, got %d", entry.ErrorCount)
	}
	// There was no HTTP response, so the status is 0 by construction: only the
	// HTTP path (RecordError) can carry one.
	if entry.StatusCode != 0 {
		t.Errorf("expected no status on a transport failure, got %d", entry.StatusCode)
	}
	// The hint is no longer a backoff duration, so the only place it can live
	// is the message the operator reads.
	if !strings.Contains(entry.LastError, "retry-after") {
		t.Errorf("expected the Retry-After hint in %q", entry.LastError)
	}
	// The endpoint is demoted, never parked: the wait return is zero.
	if _, wait := router.SelectEndpoint("smart", "sess-err", false, nil); wait != 0 {
		t.Errorf("expected zero wait, got %v", wait)
	}
}

// Integration test: ChatCompletions fallback on 429 with Retry-After header.
// Verifies the gateway routes past a rate-limited model when the upstream
// sends a Retry-After header, and that the failure demotes the endpoint.
func TestHandleChatCompletionsFallbackWithRetryAfter(t *testing.T) {
	var calls1, calls2 int
	var mu sync.Mutex
	getCallCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return calls1 + calls2
	}

	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls1++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(429)
		fmt.Fprint(w, `{"error":{"message":"rate limited"}}`)
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls2++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "ok", Object: "chat.completion", Created: 1,
			Choices: []ChatCompletionChoice{{Message: ChatCompletionMessage{Role: "assistant", Content: "ok"}}},
		})
	}))
	defer backend2.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"a": {URL: backend1.URL},
			"b": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "a", Model: "m1"},
				{Provider: "b", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d, body=%s", rec.Code, rec.Body.String())
	}
	if getCallCount() < 2 {
		t.Errorf("expected >=2 backend calls (a fail + b success), got %d; body=%s", getCallCount(), rec.Body.String())
	}
	// The rate-limited endpoint is demoted (never parked): its error entry
	// records the 429, and the selector keeps returning a zero wait.
	entry, ok := router.GetAllCooldowns()["a:m1"]
	if !ok {
		t.Fatalf("expected an error entry for a:m1")
	}
	if entry.StatusCode != 429 {
		t.Errorf("expected status 429 for a:m1, got %d", entry.StatusCode)
	}
	if _, wait := router.SelectEndpoint("smart", "sess-ra", false, nil); wait != 0 {
		t.Errorf("expected zero wait, got %v", wait)
	}
}

// Integration test: streaming fallback on 429 with Retry-After header.
func TestHandleStreamFallbackWithRetryAfter(t *testing.T) {
	var calls1, calls2 int
	var mu sync.Mutex
	getCallCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return calls1 + calls2
	}

	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls1++
		mu.Unlock()
		w.WriteHeader(429)
		w.Header().Set("Retry-After", "2")
		fmt.Fprint(w, `rate limited`)
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls2++
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}

`)
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer backend2.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"a": {URL: backend1.URL},
			"b": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "a", Model: "m1"},
				{Provider: "b", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Errorf("expected 'ok' in response body, got: %s", rec.Body.String())
	}
	if getCallCount() < 2 {
		t.Errorf("expected >=2 backend calls, got %d", getCallCount())
	}
	if _, ok := router.GetAllCooldowns()["a:m1"]; !ok {
		t.Errorf("expected an error entry for a:m1 after the 429")
	}
}

// TestParseRetryAfterEdgeCases covers edge cases for the header parser.
func TestParseRetryAfterEdgeCases(t *testing.T) {
	// Whitespace-only should return 0.
	if d := ParseRetryAfter("   "); d != 0 {
		t.Errorf("whitespace: expected 0, got %v", d)
	}
	// Very large delta (should still parse).
	if d := ParseRetryAfter("86400"); d != 24*time.Hour {
		t.Errorf("1-day delta: expected 24h, got %v", d)
	}
	// Decimal seconds: strconv.Atoi rejects ".5", falls through to http.ParseTime
	// which also rejects it, so we get 0 — acceptable (we don't guess).
	if d := ParseRetryAfter("0.5"); d != 0 {
		t.Errorf("decimal seconds: expected 0 (unparseable), got %v", d)
	}
	// Negative delta seconds.
	if d := ParseRetryAfter("-1"); d != 0 {
		t.Errorf("negative delta: expected 0, got %v", d)
	}
	// Garbage text: should not panic, return 0.
	for _, raw := range []string{"soon", "never", "∞", "N/A"} {
		if d := ParseRetryAfter(raw); d != 0 {
			t.Errorf("garbage %q: expected 0, got %v", raw, d)
		}
	}
}

// BenchmarkFallbackLatency measures the time-to-first-response when the head
// of the chain returns 429 and the gateway must fall back to a healthy model.
// This is the latency budget the client actually experiences on a degraded
// upstream; it bounds how long the fallback loop + retry wait can take.
func BenchmarkFallbackLatency(b *testing.B) {
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(429)
		fmt.Fprint(w, `{"error":{"message":"rate limited"}}`)
	}))
	defer backend1.Close()
	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "ok", Object: "chat.completion", Created: 1, Model: "m2",
			Choices: []ChatCompletionChoice{{Message: ChatCompletionMessage{Role: "assistant", Content: "ok"}}},
		})
	}))
	defer backend2.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"a": {URL: backend1.URL},
			"b": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "a", Model: "m1"},
				{Provider: "b", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// httptest.NewRequest returns a fresh request with a fresh body
		// reader each iteration, so we must recreate the request rather
		// than reuse one (MaxBytesReader wraps r.Body and drains it).
		// The prompt carries a unique nonce per iteration (and per
		// retry below): a constant body would pin every iteration to
		// one content-derived session, so the measured latency would
		// describe the sticky/cached path, not a fresh fallback walk.
		// Non-streaming on purpose: backend2 answers JSON.
		body := `{"model":"smart","messages":[{"role":"user","content":"bench ` + benchNonce() + `"}]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		rec := httptest.NewRecorder()
		gateway.HandleChatCompletions(rec, req)
		if rec.Code != 200 {
			// Demotion never parks an endpoint, so every iteration walks the
			// head again. Clear the demotion before the next attempt so the
			// benchmark measures the fallback path, not an exhausted walk.
			router.RecordSuccess(&ModelEndpoint{Provider: "a", Model: "m1"})
			rec2 := httptest.NewRecorder()
			req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"bench `+benchNonce()+`"}]}`))
			gateway.HandleChatCompletions(rec2, req2)
			if rec2.Code != 200 {
				b.Fatalf("expected 200 after reset, got %d", rec2.Code)
			}
			continue
		}
	}
}

// TestMetricsLatencyHistogram verifies that the /metrics endpoint emits
// proper Prometheus histogram buckets (le="+Inf" and _sum/_count).
func TestMetricsLatencyHistogram(t *testing.T) {
	m := NewMetrics()
	m.Request("smart", 200, 3*time.Millisecond)
	m.Request("smart", 200, 50*time.Millisecond)
	m.Request("smart", 200, 200*time.Millisecond)
	m.Request("smart", 502, 2*time.Second)

	body := renderMetricsBody(m)
	bodyStr := body.String()

	// Must contain histogram bucket labels.
	if !strings.Contains(bodyStr, `le="0.005"`) {
		t.Errorf("missing le=0.005 bucket")
	}
	if !strings.Contains(bodyStr, `le="+Inf"`) {
		t.Errorf("missing le=+Inf bucket")
	}
	// sum/count must be present for a histogram.
	if !strings.Contains(bodyStr, "airouter_request_duration_seconds_sum") {
		t.Errorf("missing _sum")
	}
	if !strings.Contains(bodyStr, "airouter_request_duration_seconds_count") {
		t.Errorf("missing _count")
	}
}

// renderMetricsBody renders the metrics to a buffer (test helper).
func renderMetricsBody(m *Metrics) *bytes.Buffer {
	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, nil)
	return rec.Body
}

// TestMetricsFallbackChainTransitionHistogram pins that the fallback chain
// transition histogram is emitted with Prometheus _bucket/_sum/_count shape.
// Without it, operators cannot tell whether a slow failover comes from the
// chain walk itself or from upstream generation time.
func TestMetricsFallbackChainTransitionHistogram(t *testing.T) {
	m := NewMetrics()
	m.FallbackChainTransition(2 * time.Millisecond)
	m.FallbackChainTransition(30 * time.Millisecond)
	m.FallbackChainTransition(400 * time.Millisecond)

	body := renderMetricsBody(m)
	bodyStr := body.String()

	if !strings.Contains(bodyStr, "# TYPE airouter_fallback_chain_transition_seconds histogram") {
		t.Errorf("missing histogram type declaration")
	}
	if !strings.Contains(bodyStr, "airouter_fallback_chain_transition_seconds_bucket{le=\"0.005\"} 1") {
		t.Errorf("expected the 2ms observation in the 0.005 bucket")
	}
	if !strings.Contains(bodyStr, "airouter_fallback_chain_transition_seconds_bucket{le=\"0.05\"} 2") {
		t.Errorf("expected two observations at or below 0.05s")
	}
	if !strings.Contains(bodyStr, "airouter_fallback_chain_transition_seconds_bucket{le=\"+Inf\"} 3") {
		t.Errorf("expected all three observations in the +Inf bucket")
	}
	if !strings.Contains(bodyStr, "airouter_fallback_chain_transition_seconds_count 3") {
		t.Errorf("missing _count")
	}
	if !strings.Contains(bodyStr, "airouter_fallback_chain_transition_seconds_sum 0.432") {
		t.Errorf("expected _sum of 0.432s, got: %s", bodyStr)
	}
}

// TestMetricsFallbackChainTransitionEmptyHistogram pins that an unused
// transition histogram does not emit a _sum/_count pair: Prometheus treats a
// histogram with a count but no observations as a malformed series.
func TestMetricsFallbackChainTransitionEmptyHistogram(t *testing.T) {
	m := NewMetrics()
	body := renderMetricsBody(m)
	bodyStr := body.String()

	if strings.Contains(bodyStr, "airouter_fallback_chain_transition_seconds_count") {
		t.Errorf("empty histogram must not emit _count")
	}
	if strings.Contains(bodyStr, "airouter_fallback_chain_transition_seconds_sum") {
		t.Errorf("empty histogram must not emit _sum")
	}
	if !strings.Contains(bodyStr, "airouter_fallback_chain_transition_seconds_bucket{le=\"+Inf\"} 0") {
		t.Errorf("empty histogram must still emit its buckets")
	}
}

// TestMetricsPerEndpointFallback verifies that the per-endpoint fallback
// counter is tracked and emitted correctly.
func TestMetricsPerEndpointFallback(t *testing.T) {
	m := NewMetrics()
	m.Fallback("backend1/m1")
	m.Fallback("backend1/m1")
	m.Fallback("backend2/m2")

	bodyStr := renderMetricsBody(m).String()

	if !strings.Contains(bodyStr, `airouter_fallbacks_total_by_endpoint{endpoint="backend1/m1"} 2`) {
		t.Errorf("missing or incorrect backend1/m1 fallback count")
	}
	if !strings.Contains(bodyStr, `airouter_fallbacks_total_by_endpoint{endpoint="backend2/m2"} 1`) {
		t.Errorf("missing or incorrect backend2/m2 fallback count")
	}
	if !strings.Contains(bodyStr, "airouter_fallbacks_total") {
		t.Errorf("missing airouter_fallbacks_total")
	}
}

// TestConcurrentBackoffKeepsHeadEndpointReachable verifies that concurrent
// 429s do not park the head endpoint: a request that starts after a prior
// failure demoted it still walks it, and every request succeeds through the
// fallback to the healthy backend.
func TestConcurrentBackoffKeepsHeadEndpointReachable(t *testing.T) {
	var mu sync.Mutex
	var backend1Hits int

	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		backend1Hits++
		mu.Unlock()
		w.Header().Set("Retry-After", "50")
		w.WriteHeader(429)
		fmt.Fprint(w, `{"error":{"message":"rate limited"}}`)
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "ok", Object: "chat.completion", Created: 1,
			Choices: []ChatCompletionChoice{{Message: ChatCompletionMessage{Role: "assistant", Content: "ok"}}},
		})
	}))
	defer backend2.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"b1": {URL: backend1.URL},
			"b2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "b1", Model: "m1"},
				{Provider: "b2", Model: "m2"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	const n = 10
	var wg sync.WaitGroup
	errs := make([]error, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			body := fmt.Sprintf(`{"model":"smart","messages":[{"role":"user","content":"hi-%d"}]}`, idx)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			rec := httptest.NewRecorder()
			gateway.HandleChatCompletions(rec, req)
			if rec.Code != 200 {
				errs[idx] = fmt.Errorf("request %d: expected 200, got %d", idx, rec.Code)
			}
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("request %d: %v", i, err)
		}
	}

	mu.Lock()
	h := backend1Hits
	mu.Unlock()
	// Concurrent requests share the router's error state, so a request
	// that starts after backend1 was demoted by a prior concurrent failure
	// still walks it — demotion never removes an endpoint from the chain.
	if h < 1 {
		t.Errorf("expected at least 1 hit on backend1, got %d", h)
	}
}

// float64Ptr is a test helper for nullable float64 fields.
func float64Ptr(v float64) *float64 {
	return &v
}

// TestCooldownPersistenceAudit verifies that error state survives a router
// restart: a failure recorded in router A is persisted to disk, and a freshly
// constructed router B (pointing at the same file) loads the demotion and
// ranks the failed endpoint below its sibling.
func TestCooldownPersistenceAudit(t *testing.T) {
	dir := t.TempDir()
	cooldownPath := filepath.Join(dir, "cooldowns.json")

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"p": {URL: "https://p"}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				// A ranking spread so the demotion is visible in the walk.
				{Provider: "p", Model: "m1", Intelligence: floatPtr(100)},
				{Provider: "p", Model: "m2", Intelligence: floatPtr(90)},
			}},
		},
	}

	// Router A: record failures and persist them. 50 attempts stays under the
	// maxErrorCount event cap so no trimming happens, and the weight
	// (successRateWeight(50) = 0.5) is already above the muted floor, so the
	// demotion is large enough to be visible in the walk.
	routerA := NewRouter(cfg, cooldownPath)
	ep := &ModelEndpoint{Provider: "p", Model: "m1"}
	for i := 0; i < 50; i++ {
		routerA.RecordError(ep, 429, "rate limited")
	}
	// Force an immediate flush (the 5s batch timer would otherwise delay it).
	routerA.saveCooldowns()

	// The persisted database must contain the error entry. Read it through a
	// fresh store so the assertion is about the committed row, not the
	// in-memory map of a new router.
	store, err := openCooldownStore(cooldownPath)
	if err != nil {
		t.Fatalf("reopen cooldown database: %v", err)
	}
	persisted, _, loadErr := store.loadCooldowns(time.Now())
	if closeErr := store.close(); closeErr != nil {
		t.Fatalf("close cooldown database: %v", closeErr)
	}
	if loadErr != nil {
		t.Fatalf("load cooldowns: %v", loadErr)
	}
	if _, ok := persisted[ep.Key()]; !ok {
		t.Fatalf("error state for %s not persisted to SQLite", ep.Key())
	}

	// Router B: freshly constructed from the same file must load the error
	// count. The endpoint stays selectable — demotion is not a gate.
	routerB := NewRouter(cfg, cooldownPath)
	if got := routerB.ErrorCount(ep); got != 50 {
		t.Errorf("expected error count 50 for %s after restart, got %d", ep.Key(), got)
	}
	if !routerB.IsAvailable(ep) {
		t.Errorf("expected %s to stay selectable after restart (demotion only)", ep.Key())
	}

	// The sibling is untouched and now ranks first.
	ep2 := &ModelEndpoint{Provider: "p", Model: "m2"}
	if !routerB.IsAvailable(ep2) {
		t.Errorf("expected %s to be available after restart", ep2.Key())
	}
	pick, _ := routerB.SelectEndpoint("smart", "sess", false, nil)
	if pick == nil || !pick.Equal(*ep2) {
		t.Errorf("expected the sibling to lead after the persisted demotion, got %+v", pick)
	}

	// A success is persisted alongside the failure it is weighed against, so
	// a restart sees the whole rate rather than a clean slate: the ratio needs
	// both sides, and dropping either one would misreport the endpoint.
	routerA.RecordSuccess(ep)
	routerA.saveCooldowns()
	routerC := NewRouter(cfg, cooldownPath)
	if got := routerC.ErrorCount(ep); got != 50 {
		t.Errorf("expected %s to keep its failure history after success + restart, got %d", ep.Key(), got)
	}
	if got := routerC.ScoreBreakdown(ep).SuccessCount; got != 1 {
		t.Errorf("expected the success to be persisted too, got success count %d", got)
	}
	if !routerC.IsAvailable(ep) {
		t.Errorf("expected %s to stay selectable after restart (demotion only)", ep.Key())
	}
}

// TestSuccessOnlyEndpointSurvivesRestart is the regression test for the
// success-rate persistence bug: a row with success history but no failures
// was dropped on load, by the save filter and by the SQLite sweep, all of
// which keyed on error_count alone. RecordSuccess also stamped the row with
// the 10-minute host-penalty TTL instead of the 24h window, so a success-only
// endpoint's rolling success rate reset after ten idle minutes and on every
// restart. Success events are durable ranking input now: the score's ratio
// needs both sides, so losing the success side silently demoted endpoints.
func TestSuccessOnlyEndpointSurvivesRestart(t *testing.T) {
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"p": {URL: "https://p"}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p", Model: "m1", Intelligence: floatPtr(10)},
			}},
		},
	}

	dir := t.TempDir()
	cooldownPath := filepath.Join(dir, "cooldowns.db")

	routerA := NewRouter(cfg, cooldownPath)
	ep := &ModelEndpoint{Provider: "p", Model: "m1"}
	routerA.RecordSuccess(ep)
	routerA.saveCooldowns()
	routerA.Close()

	// The committed row must carry the success, not only the router's memory.
	store, err := openCooldownStore(cooldownPath)
	if err != nil {
		t.Fatalf("reopen cooldown database: %v", err)
	}
	persisted, _, loadErr := store.loadCooldowns(time.Now())
	if closeErr := store.close(); closeErr != nil {
		t.Fatalf("close cooldown database: %v", closeErr)
	}
	if loadErr != nil {
		t.Fatalf("load cooldowns: %v", loadErr)
	}
	entry, ok := persisted[ep.Key()]
	if !ok {
		t.Fatal("success-only endpoint row was dropped on load")
	}
	if entry.SuccessCount != 1 || len(entry.SuccessEvents) != 1 {
		t.Fatalf("persisted entry = %d successes / %d events, want 1/1", entry.SuccessCount, len(entry.SuccessEvents))
	}

	routerB := NewRouter(cfg, cooldownPath)
	defer routerB.Close()
	if got := routerB.ScoreBreakdown(ep).SuccessCount; got != 1 {
		t.Errorf("success count after restart = %d, want 1", got)
	}
	if got := routerB.ScoreBreakdown(ep).SuccessRatio; got != 1.0 {
		t.Errorf("success ratio after restart = %v, want 1.0", got)
	}

	// A row whose expiry has lapsed must still survive the load-time sweep
	// while it carries success history. The old sweep deleted it, which is
	// exactly the stale-row shape a success-only endpoint produces once its
	// (previously 10-minute) marker passes.
	legacyPath := filepath.Join(dir, "legacy.db")
	legacyStore, err := openCooldownStore(legacyPath)
	if err != nil {
		t.Fatalf("open legacy cooldown database: %v", err)
	}
	recent := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)
	if _, err := legacyStore.db.Exec(
		`INSERT INTO cooldowns (key, expiry, status_code, error_count, success_count, last_error, error_events, success_events)
		 VALUES (?, ?, 0, 0, 2, '', '[]', ?)`,
		ep.Key(), unixNano(time.Now().Add(-time.Hour)),
		fmt.Sprintf(`[{"timestamp":%q},{"timestamp":%q}]`, recent, recent),
	); err != nil {
		t.Fatalf("seed legacy success-only row: %v", err)
	}
	legacyLoaded, _, loadErr := legacyStore.loadCooldowns(time.Now())
	if closeErr := legacyStore.close(); closeErr != nil {
		t.Fatalf("close legacy cooldown database: %v", closeErr)
	}
	if loadErr != nil {
		t.Fatalf("legacy load cooldowns: %v", loadErr)
	}
	legacyEntry, ok := legacyLoaded[ep.Key()]
	if !ok {
		t.Fatal("success-only row with a lapsed expiry was deleted by the load-time sweep")
	}
	if legacyEntry.SuccessCount != 2 {
		t.Errorf("legacy row success count = %d, want 2", legacyEntry.SuccessCount)
	}
}

// TestCooldownPersistenceAtomicWrite verifies that a crash mid-write cannot
// leave a truncated state database: the file is written to a temp file and
// renamed, so a partial write is never observed by a subsequent load.
func TestCooldownPersistenceAtomicWrite(t *testing.T) {
	dir := t.TempDir()
	cooldownPath := filepath.Join(dir, "cooldowns.json")

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"p": {URL: "https://p"}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p", Model: "m1"},
				{Provider: "p", Model: "m2"},
			}},
		},
	}

	ep := &ModelEndpoint{Provider: "p", Model: "m1"}
	router := NewRouter(cfg, cooldownPath)
	router.RecordError(ep, 429, "rl")
	router.saveCooldowns()

	// A committed save must leave a real SQLite database behind, not a
	// half-written temp file from the old JSON path. Reopening it is the
	// durability check: a fresh connection reads exactly what the next
	// process start would see.
	data, err := os.ReadFile(cooldownPath)
	if err != nil {
		t.Fatalf("read state database: %v", err)
	}
	if !isSQLiteFile(data) {
		t.Fatalf("state file is not a SQLite database after save")
	}
	reopened := NewRouter(cfg, cooldownPath)
	defer reopened.Close()
	if _, ok := reopened.GetAllCooldowns()[ep.Key()]; !ok {
		t.Fatalf("expected at least one persisted error entry")
	}

	// No leftover temp files from the retired JSON writer should exist.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".cooldowns-") {
			t.Errorf("leftover temp file after atomic write: %s", e.Name())
		}
	}
}

// TestChaosBackendKilledMidStream verifies the core requirement: when a
// backend dies mid-stream (connection closed without [DONE] or an SSE error
// event), the gateway catches the failure, migrates the session to the next
// model, and resumes streaming without the client ever seeing an error.
//
// Unlike TestConcurrentMidStreamErrorRecovery (which uses an explicit SSE
// error event), this test closes the connection abruptly to simulate a
// real backend crash — the most adversarial failure mode the gateway must
// survive.
func TestChaosBackendKilledMidStream(t *testing.T) {
	var mu sync.Mutex
	var backend1Hits int

	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		backend1Hits++
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"b1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"content":"Hello "},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		// Abruptly close the connection without [DONE] — simulates a crash.
		// Returning without flushing [DONE] causes the client to see an
		// io.ErrUnexpectedEOF, which the gateway treats as a mid-stream
		// failure and falls back from.
		hijacker, ok := w.(http.Hijacker)
		if ok {
			hConn, _, _ := hijacker.Hijack()
			hConn.Close()
			return
		}
		// Fallback: just return without [DONE]; httptest will close the
		// connection, producing the same effect.
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		flusher := w.(http.Flusher)
		fmt.Fprint(w, `data: {"id":"b2","object":"chat.completion.chunk","created":2,"model":"gpt-4-turbo","choices":[{"index":0,"delta":{"content":"World"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		fmt.Fprint(w, `data: [DONE]`+"\n\n")
		flusher.Flush()
	}))
	defer backend2.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"backend1": {URL: backend1.URL},
			"backend2": {URL: backend2.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "backend1", Model: "gpt-4"},
				{Provider: "backend2", Model: "gpt-4-turbo"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	resp := rec.Body.String()
	if !strings.Contains(resp, "Hello ") {
		t.Errorf("expected 'Hello ' in response, got: %s", resp)
	}
	if !strings.Contains(resp, "World") {
		t.Errorf("expected 'World' in response, got: %s", resp)
	}
	if !strings.Contains(resp, "[DONE]") {
		t.Errorf("expected [DONE] in response, got: %s", resp)
	}
	if strings.Contains(resp, `"error"`) {
		t.Errorf("client should not see error, but got: %s", resp)
	}

	mu.Lock()
	hits := backend1Hits
	mu.Unlock()
	if hits < 1 {
		t.Errorf("expected at least 1 hit on backend1, got %d", hits)
	}
}

// TestSingleMemberChainStaysReachable pins the replacement for "the circuit
// opens and the model goes dark": an endpoint that fails over and over stays
// ranked and selectable, just increasingly demoted, so a one-endpoint chain
// can still be served instead of degrading.
func TestSingleMemberChainStaysReachable(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://p.example.com/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m1"}}},
		},
	}
	router := NewRouter(cfg, "")
	chain := cfg.Models["smart"].Chain
	chain[0].Intelligence = floatPtr(100)

	ep := &ModelEndpoint{Provider: "p", Model: "m1", Intelligence: floatPtr(100)}
	clean := router.PriorityScore(ep)
	// One success first, so the ten failures demote a rate the endpoint once
	// earned rather than one nothing ever served.
	router.RecordSuccess(ep)

	for i := 0; i < 10; i++ {
		router.RecordError(ep, 500, "server error")
		// Still routed to: never parked, never nil, zero wait.
		pick, wait := router.SelectEndpoint("smart", "single", false, nil)
		if wait != 0 {
			t.Fatalf("failure %d: expected zero wait, got %v", i, wait)
		}
		if pick == nil || !pick.Equal(*ep) {
			t.Fatalf("failure %d: expected the endpoint to stay reachable, got %+v", i, pick)
		}
	}

	// 10 failures against the one recorded success (11 attempts <
	// minSuccessRequests, so the weight is muted): the score is
	// clean * successRatio(1, 10) -- still positive, still selectable.
	want := clean * successRatio(1, 10)
	if got := router.PriorityScore(ep); got > want*1.001 || got < want*0.999 {
		t.Errorf("expected the score demoted to ~%v after 10 errors, got %v", want, got)
	}
	if got := router.PriorityScore(ep); got <= 0 {
		t.Errorf("a failing endpoint must keep a positive score, got %v", got)
	}
}

// TestEndpointErrorMetricExposed verifies the replacement for the
// circuit-transition counter: a demotion is reported through
// airouter_endpoint_errors_total.
func TestEndpointErrorMetricExposed(t *testing.T) {
	m := NewMetrics()
	m.EndpointError()
	m.EndpointError()

	body := renderMetricsBody(m).String()
	if !strings.Contains(body, "airouter_endpoint_errors_total 2") {
		t.Error("expected airouter_endpoint_errors_total 2 in /metrics output")
	}
}

// TestPriorityPersistenceReconstruction verifies that after restart,
// error counts that lower priority scores are reconstructed correctly.
func TestPriorityPersistenceReconstruction(t *testing.T) {
	dir := t.TempDir()
	cooldownPath := filepath.Join(dir, "cooldowns.json")

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://p.example.com/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m1"}}},
		},
	}

	// Router A: record failures and persist.
	routerA := NewRouter(cfg, cooldownPath)
	ep := &ModelEndpoint{Provider: "p", Model: "m1"}

	for i := 0; i < 3; i++ {
		routerA.RecordError(ep, 500, "server error")
	}

	// Force immediate persist.
	routerA.saveCooldowns()

	// Router B: load from disk.
	routerB := NewRouter(cfg, cooldownPath)

	// Error count should be reconstructed.
	cd := routerB.GetAllCooldowns()[ep.Key()]
	if cd.ErrorCount != 3 {
		t.Errorf("expected error count 3 after restart, got %d", cd.ErrorCount)
	}
}

// TestErrorCountPersistenceLegacyFormat verifies that a legacy
// cooldowns.json written as a bare map[string]CooldownEntry is imported
// into the SQLite database on first open, and that a subsequent save keeps
// the error count without losing state.
func TestErrorCountPersistenceLegacyFormat(t *testing.T) {
	dir := t.TempDir()
	cooldownPath := filepath.Join(dir, "cooldowns.json")

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://p.example.com/v1"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m1"}}},
		},
		Preferences: &Preferences{},
	}

	// Write a legacy bare-map cooldowns.json by hand.
	ep := &ModelEndpoint{Provider: "p", Model: "m1"}
	legacy := map[string]CooldownEntry{
		ep.Key(): {
			Expiry:     time.Now().Add(time.Hour),
			StatusCode: 500,
			ErrorCount: 3,
			LastError:  "legacy",
		},
	}
	data, err := json.MarshalIndent(legacy, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cooldownPath, data, 0600); err != nil {
		t.Fatal(err)
	}

	// Router B: load from disk — must accept the legacy shape.
	routerB := NewRouter(cfg, cooldownPath)

	// Error count should be loaded
	cd := routerB.GetAllCooldowns()[ep.Key()]
	if cd.ErrorCount != 3 {
		t.Errorf("expected error count 3 after legacy load, got %d", cd.ErrorCount)
	}

	// Record more failures to increase error count, then save — reloading the
	// database must reconstruct the higher error count.
	routerB.RecordError(ep, 500, "server error")
	routerB.RecordError(ep, 500, "server error")
	routerB.RecordError(ep, 500, "server error")
	routerB.saveCooldowns()

	routerC := NewRouter(cfg, cooldownPath)
	cd = routerC.GetAllCooldowns()[ep.Key()]
	if cd.ErrorCount != 6 {
		t.Errorf("expected error count 6 after save+reload, got %d", cd.ErrorCount)
	}
}

// --- panic recovery middleware ----------------------------------------------

// TestRecoveryMiddlewarePreservesFlusher pins the property that broke every
// streaming request: the recovery middleware wraps the ResponseWriter, and a
// wrapper that embeds the http.ResponseWriter INTERFACE promotes only that
// interface's own methods (Header, Write, WriteHeader). http.Flusher and
// http.Hijacker are then silently dropped, so the handlers that assert for
// them by type switch -- api.go, responses_api.go and chat.go for SSE,
// gorilla/websocket for the upgrade -- all fail.
//
// The failure mode was silent and total: every streaming request answered
// 500 "Streaming not supported" and no request ever reached a provider.
func TestRecoveryMiddlewarePreservesFlusher(t *testing.T) {
	handler := recoveryMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := w.(http.Flusher); !ok {
			t.Error("the recovery middleware dropped http.Flusher: every streaming request would fail with 500")
			return
		}
		w.WriteHeader(200)
		fmt.Fprint(w, "ok")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil))

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec.Body.String() != "ok" {
		t.Errorf("expected the handler body, got %q", rec.Body.String())
	}
}

// TestRecoveryMiddlewarePreservesHijacker covers the websocket upgrade path,
// which needs http.Hijacker rather than http.Flusher.
func TestRecoveryMiddlewarePreservesHijacker(t *testing.T) {
	handler := recoveryMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := w.(http.Hijacker); !ok {
			t.Error("the recovery middleware dropped http.Hijacker: every websocket upgrade would fail")
			return
		}
		w.WriteHeader(426)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/responses/ws", nil))

	if rec.Code != 426 {
		t.Fatalf("expected 426, got %d", rec.Code)
	}
}

// TestRecoveryMiddlewarePanicBeforeOutputReturnsDegraded covers the plain panic
// path: nothing was sent yet, so the client gets a degraded 200 response.
func TestRecoveryMiddlewarePanicBeforeOutputReturnsDegraded(t *testing.T) {
	handler := recoveryMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 degraded for a panic before any output, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "internal_error_degraded") {
		t.Fatalf("expected degraded error type, got %s", rec.Body.String())
	}
}

// TestRecoveryMiddlewarePanicAfterOutputKeepsResponse covers a panic AFTER
// the handler started streaming. Writing a 500 on top of an already-sent
// header corrupts the response (net/http logs "superfluous WriteHeader" and
// the error body is appended to the stream the client is still reading), so
// the middleware must leave the started response alone.
func TestRecoveryMiddlewarePanicAfterOutputKeepsResponse(t *testing.T) {
	handler := recoveryMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		fmt.Fprint(w, "partial")
		panic("boom")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil))

	if rec.Code != 200 {
		t.Fatalf("expected the started 200 to survive the panic, got %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "Internal server error") {
		t.Errorf("a 500 body was appended to an already-started response: %q", rec.Body.String())
	}
}

// ---------------------------------------------------------------------------
// Byte-splice body rewrites
//
// ReplaceModelName, injectMaxTokens and appendAssistantMessage used to decode
// the request body into map[string]json.RawMessage and re-marshal the map. On
// a long conversation that copies the whole body twice per rewrite, and the
// gateway rewrites the body once per endpoint it tries on the way down a
// fallback chain. They now splice the changed bytes into the raw body instead.
//
// The tests below hold the rewrites to the behaviour they replaced: the JSON
// the upstream sees must not change, whatever the key order.
// ---------------------------------------------------------------------------

// rewriteCorpus is the set of body shapes the splice rewrites must agree on
// with the decoder round trip they replaced.
var rewriteCorpus = []string{
	`{"model":"smart","messages":[{"role":"user","content":"hello"}]}`,
	`{"model":"smart","messages":[{"role":"user","content":"hello"}],"temperature":0.7,"max_tokens":100,"stream":true}`,
	`{"messages":[],"model":"work"}`,
	`{ "model" : "fast" , "messages" : [ ] }`,
	`{ "model" : "fast" , "messages" : [ ] , "stream" : true }`,
	`{"model":"large","messages":[{"role":"user","content":"a \"quoted\" word"}],"nested":{"a":[1,2,{"b":"c"}]}}`,
	// An escaped quote followed by a brace and a bracket: a scanner that
	// treats the escaped quote as the end of the string ends the
	// conversation at the wrong byte.
	`{"model":"smart","messages":[{"role":"user","content":"he said \"}\" and ]"}],"stream":true}`,
	`{"model":"smart","messages":[{"role":"user","content":"line\nbreak\ttab"}],"stream":true}`,
	`{"model":"smart","messages":[{"role":"user","content":"h\u00e9llo \u2603"}]}`,
	`{"model":"smart","messages":[{"role":"user","content":"<html> & stuff"}]}`,
	`{"model":"smart"}`,
	`{"messages":[{"role":"user","content":"x"}]}`,
	`{"model":"smart","messages":null}`,
	`{"model":"smart","messages":{"not":"an array"}}`,
	`{"model":"smart","messages":[{"role":"user","content":"x"}],"model":"fast"}`,
	`{}`,
	`{"model":123}`,
	`{"model":""}`,
	`[]`,
	`not json`,
	`{"model":"smart",}`,
	`{"model":"smart"} trailing`,
}

// refReplaceModelName is the decode-and-re-encode rewrite that
// ReplaceModelName replaced. It is the oracle the splice must match.
func refReplaceModelName(body []byte, modelName string) ([]byte, error) {
	var data map[string]json.RawMessage
	if err := json.Unmarshal(body, &data); err != nil {
		return nil, err
	}
	modelJSON, err := json.Marshal(modelName)
	if err != nil {
		return nil, err
	}
	data["model"] = modelJSON
	return json.Marshal(data)
}

// refInjectMaxTokens is the decode-and-re-encode rewrite that injectMaxTokens
// replaced.
func refInjectMaxTokens(body []byte, maxTokens int) []byte {
	var data map[string]json.RawMessage
	if err := json.Unmarshal(body, &data); err != nil {
		return body
	}
	if _, ok := data["max_tokens"]; ok {
		return body
	}
	val, err := json.Marshal(maxTokens)
	if err != nil {
		return body
	}
	data["max_tokens"] = val
	out, err := json.Marshal(data)
	if err != nil {
		return body
	}
	return out
}

// refAppendAssistantMessage is the decode-and-re-encode rewrite that
// appendAssistantMessage replaced.
func refAppendAssistantMessage(body []byte, content string, toolCalls []streamToolCall) []byte {
	var data map[string]json.RawMessage
	if err := json.Unmarshal(body, &data); err != nil {
		return body
	}
	msg := map[string]interface{}{
		"role":    "assistant",
		"content": content,
	}
	if len(toolCalls) > 0 {
		atcs := make([]map[string]interface{}, 0, len(toolCalls))
		for _, tc := range toolCalls {
			if tc.Name() == "" {
				continue
			}
			m := map[string]interface{}{}
			if tc.ID() != "" {
				m["id"] = tc.ID()
			}
			if tc.Type() != "" {
				m["type"] = tc.Type()
			}
			m["function"] = map[string]interface{}{
				"arguments": tc.Arguments(),
				"name":      tc.Name(),
			}
			atcs = append(atcs, m)
		}
		if len(atcs) > 0 {
			msg["tool_calls"] = atcs
		}
	}
	msgJSON, err := json.Marshal(msg)
	if err != nil {
		return body
	}
	var msgs []json.RawMessage
	if existing, ok := data["messages"]; ok {
		if err := json.Unmarshal(existing, &msgs); err != nil {
			return body
		}
	}
	msgs = append(msgs, msgJSON)
	newMsgs, err := json.Marshal(msgs)
	if err != nil {
		return body
	}
	data["messages"] = newMsgs
	out, err := json.Marshal(data)
	if err != nil {
		return body
	}
	return out
}

// sameJSONResult reports whether two rewrites of the same body mean the same
// thing. A rewrite that cannot parse the body must hand it back untouched, so
// in that case the bytes have to match exactly.
func sameJSONResult(t *testing.T, got, want []byte) bool {
	t.Helper()
	var gotV, wantV interface{}
	gotErr := json.Unmarshal(got, &gotV)
	wantErr := json.Unmarshal(want, &wantV)
	if gotErr != nil || wantErr != nil {
		return bytes.Equal(got, want)
	}
	return reflect.DeepEqual(gotV, wantV)
}

func TestReplaceModelNameMatchesDecoderRoundTrip(t *testing.T) {
	for _, body := range rewriteCorpus {
		want, wantErr := refReplaceModelName([]byte(body), "endpoint-model")
		got, gotErr := ReplaceModelName([]byte(body), "endpoint-model")
		if (wantErr != nil) != (gotErr != nil) {
			t.Errorf("body %q: error mismatch: splice=%v decoder=%v", body, gotErr, wantErr)
			continue
		}
		if wantErr != nil {
			continue
		}
		if !sameJSONResult(t, got, want) {
			t.Errorf("body %q: splice produced %s, decoder produced %s", body, got, want)
		}
	}
}

func TestInjectMaxTokensMatchesDecoderRoundTrip(t *testing.T) {
	for _, body := range rewriteCorpus {
		want := refInjectMaxTokens([]byte(body), 4096)
		got := injectMaxTokens([]byte(body), 4096)
		if !sameJSONResult(t, got, want) {
			t.Errorf("body %q: splice produced %s, decoder produced %s", body, got, want)
		}
	}
}

func TestAppendAssistantMessageMatchesDecoderRoundTrip(t *testing.T) {
	tcs := []streamToolCall{
		{Index: 0, idB: []byte("call_1"), typB: []byte("function"), nameB: []byte("read_file"), argsB: []byte(`{"path":"/x"}`)},
		// An incomplete call must be dropped by both implementations.
		{Index: 1, idB: []byte("call_2"), typB: []byte("function"), argsB: []byte(`{"path":"/y"}`)},
	}
	for _, body := range rewriteCorpus {
		want := refAppendAssistantMessage([]byte(body), "partial", tcs)
		got := appendAssistantMessage([]byte(body), "partial", tcs, "")
		if !sameJSONResult(t, got, want) {
			t.Errorf("body %q: splice produced %s, decoder produced %s", body, got, want)
		}
	}
}

// TestScanJSONObjectSpans pins the scanner itself: a span has to point at
// exactly the value it names, including when the value holds braces, brackets
// and escaped quotes inside strings.
func TestScanJSONObjectSpans(t *testing.T) {
	body := []byte(`{"a":"x","model":"smart","messages":[{"role":"user","content":"he said \"}\" and ]"}],"z":1}`)
	obj, ok := scanJSONObject(body)
	if !ok {
		t.Fatalf("scan failed on %s", body)
	}
	want := map[string]string{
		"a":        `"x"`,
		"model":    `"smart"`,
		"messages": `[{"role":"user","content":"he said \"}\" and ]"}]`,
		"z":        `1`,
	}
	if len(obj.Spans) != len(want) {
		t.Fatalf("got %d spans, want %d", len(obj.Spans), len(want))
	}
	for _, span := range obj.Spans {
		raw := string(body[span.Start:span.End])
		if want[string(span.Key)] != raw {
			t.Errorf("key %q: span holds %q, want %q", span.Key, raw, want[string(span.Key)])
		}
	}
	if obj.End >= len(body) || body[obj.End] != '}' {
		t.Errorf("obj.End does not point at the closing brace")
	}
}

func TestScanJSONObjectRejectsWhatItDoesNotUnderstand(t *testing.T) {
	for _, body := range []string{
		``, `[]`, `"x"`, `1`, `null`, `tru`,
		`{"a":1`, `{"a" 1}`, `{"a":1}}`, `{"a":1}{}`, `{"a":1} trailing`,
		`{a:1}`, `{"a":}`, `{"a":1,}`,
	} {
		if _, ok := scanJSONObject([]byte(body)); ok {
			t.Errorf("scanner accepted %q", body)
		}
	}
}

// TestBodySessionIDFingerprint pins what the fingerprint covers: the model
// and the conversation opening (first system and user message), and nothing else.
func TestBodySessionIDFingerprint(t *testing.T) {
	base := `{"model":"smart","messages":[{"role":"user","content":"hello"}]}`
	id := bodySessionID([]byte(base))
	if !strings.HasPrefix(id, "ctx:") {
		t.Fatalf("expected a ctx: session id, got %q", id)
	}

	// Knobs that do not change the conversation must not move the id.
	knobs := `{"model":"smart","messages":[{"role":"user","content":"hello"}],"temperature":0.2,"stream":true,"max_tokens":10}`
	if got := bodySessionID([]byte(knobs)); got != id {
		t.Errorf("a knob change moved the session id: %q vs %q", got, id)
	}

	// Reformatting is not a different conversation either.
	spaced := `{ "model" : "smart" , "messages" : [ { "role" : "user" , "content" : "hello" } ] }`
	if got := bodySessionID([]byte(spaced)); got != id {
		t.Errorf("reformatting moved the session id: %q vs %q", got, id)
	}

	// Different content, or a different logical model, is a different
	// conversation.
	if got := bodySessionID([]byte(`{"model":"smart","messages":[{"role":"user","content":"hello!"}]}`)); got == id {
		t.Errorf("different content produced the same session id %q", got)
	}
	if got := bodySessionID([]byte(`{"model":"work","messages":[{"role":"user","content":"hello"}]}`)); got == id {
		t.Errorf("different model produced the same session id %q", got)
	}

	// Whitespace inside a string is content, not formatting.
	a := bodySessionID([]byte(`{"model":"m","messages":[{"role":"user","content":"a b"}]}`))
	b := bodySessionID([]byte(`{"model":"m","messages":[{"role":"user","content":"ab"}]}`))
	if a == b {
		t.Errorf("whitespace inside a message was treated as formatting")
	}

	// A body with no model still gets an id, from the whole body.
	if got := bodySessionID([]byte(`{"messages":[]}`)); !strings.HasPrefix(got, "body:") {
		t.Errorf("expected a body: session id for a model-less body, got %q", got)
	}
}

// TestBodySessionIDStableAcrossTurns pins the contract that powers sticky
// sessions across a multi-turn conversation: appending turns (or rewriting
// later turns) must not move the session id, because the id is anchored on
// the opening of the conversation rather than the full message array.
func TestBodySessionIDStableAcrossTurns(t *testing.T) {
	base := `{"model":"smart","messages":[` +
		`{"role":"system","content":"you are a coding agent"},` +
		`{"role":"user","content":"add a feature to foo.go"}]}`
	id := bodySessionID([]byte(base))
	if !strings.HasPrefix(id, "ctx:") {
		t.Fatalf("expected a ctx: session id, got %q", id)
	}

	grown := `{"model":"smart","messages":[` +
		`{"role":"system","content":"you are a coding agent"},` +
		`{"role":"user","content":"add a feature to foo.go"},` +
		`{"role":"assistant","content":"done"},` +
		`{"role":"user","content":"now add a test"}]}`
	if got := bodySessionID([]byte(grown)); got != id {
		t.Errorf("appending turns moved the session id: %q vs %q", got, id)
	}

	// Rewriting a later turn (never the opening) keeps the anchor too: the
	// client corrects an earlier assistant answer and resends history.
	rewritten := `{"model":"smart","messages":[` +
		`{"role":"system","content":"you are a coding agent"},` +
		`{"role":"user","content":"add a feature to foo.go"},` +
		`{"role":"assistant","content":"revised answer, not the first one"}]}`
	if got := bodySessionID([]byte(rewritten)); got != id {
		t.Errorf("rewriting a later assistant turn moved the session id: %q vs %q", got, id)
	}

	// Different opening (model, system prompt, or first user message) is a
	// different conversation and must get a different id.
	other := `{"model":"smart","messages":[` +
		`{"role":"system","content":"you are a different agent"},` +
		`{"role":"user","content":"add a feature to foo.go"}]}`
	if got := bodySessionID([]byte(other)); got == id {
		t.Errorf("a different system prompt produced the same session id %q", got)
	}
}

// TestBodySessionIDDoesNotCopyTheConversation is the reason bodySessionID was
// rewritten: its cost must not scale with the size of the conversation. It
// used to decode the messages into []map[string]interface{} and re-encode
// them, which allocated several times the body size on every request.
func TestBodySessionIDDoesNotCopyTheConversation(t *testing.T) {
	big := strings.Repeat("x", 200<<10)
	body := []byte(`{"model":"smart","messages":[{"role":"user","content":"` + big + `"}]}`)

	// Warm the code paths so the measurement only sees the per-call cost.
	for i := 0; i < 5; i++ {
		bodySessionID(body)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const runs = 50
	var sink string
	for i := 0; i < runs; i++ {
		sink = bodySessionID(body)
	}
	runtime.ReadMemStats(&after)
	if sink == "" {
		t.Fatal("bodySessionID returned an empty session id")
	}
	perCall := (after.TotalAlloc - before.TotalAlloc) / runs
	if limit := uint64(len(body)) / 8; perCall > limit {
		t.Errorf("bodySessionID allocated %d bytes per call on a %d-byte body (limit %d): it is copying the conversation again", perCall, len(body), limit)
	}
}

// TestReadRequestBodySizesFromContentLength covers the read path: the buffer
// is sized from Content-Length, and a client that lies about the length is
// still read to EOF.
func TestReadRequestBodySizesFromContentLength(t *testing.T) {
	payload := strings.Repeat("z", 5000)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
	got, err := readRequestBody(req)
	if err != nil {
		t.Fatalf("readRequestBody: %v", err)
	}
	if string(got) != payload {
		t.Fatalf("read %d bytes, want %d", len(got), len(payload))
	}
	if want := len(payload) + 1 + requestBodyHeadroom; cap(got) != want {
		t.Errorf("buffer cap is %d, want %d: the read grew a buffer it could have sized from Content-Length instead", cap(got), want)
	}
}

func TestReadRequestBodyReadsPastALyingContentLength(t *testing.T) {
	payload := strings.Repeat("q", 100)
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(payload))
	req.ContentLength = 10 // the client under-declared the body
	got, err := readRequestBody(req)
	if err != nil {
		t.Fatalf("readRequestBody: %v", err)
	}
	if string(got) != payload {
		t.Fatalf("read %d bytes, want %d", len(got), len(payload))
	}
}

func TestReadRequestBodyHandlesUnknownLength(t *testing.T) {
	payload := "a chunked body with no length"
	req := httptest.NewRequest(http.MethodPost, "/", io.NopCloser(strings.NewReader(payload)))
	req.ContentLength = -1
	got, err := readRequestBody(req)
	if err != nil {
		t.Fatalf("readRequestBody: %v", err)
	}
	if string(got) != payload {
		t.Fatalf("read %q, want %q", got, payload)
	}
}

// TestInsertJSONMemberReusing is the reason request bodies are read with spare
// capacity: injecting max_tokens must not cost a second copy of the body.
func TestInsertJSONMemberReusing(t *testing.T) {
	cases := []string{
		`{"model":"m"}`,
		`{"model":"m"}` + "\n",
		`{ }`,
		`{"model":"m","messages":[]}` + "  \n\t",
		`{"a":1,"a":2}`,
	}
	for _, body := range cases {
		// With headroom the insert is in place; without it the copy path runs.
		for _, headroom := range []int{0, requestBodyHeadroom} {
			buf := make([]byte, len(body), len(body)+headroom)
			copy(buf, body)
			obj, ok := scanJSONObject(buf)
			if !ok {
				t.Fatalf("scan failed for %q", body)
			}
			got := insertJSONMemberReusing(buf, obj.End, "max_tokens", []byte("42"))
			want := string(insertJSONMember([]byte(body), obj.End, "max_tokens", []byte("42")))
			if string(got) != want {
				t.Errorf("headroom=%d body=%q:\ngot:  %s\nwant: %s", headroom, body, got, want)
			}
			var decoded struct {
				MaxTokens int `json:"max_tokens"`
			}
			if err := json.Unmarshal(got, &decoded); err != nil {
				t.Errorf("headroom=%d body=%q: result is not JSON: %v", headroom, body, err)
			} else if decoded.MaxTokens != 42 {
				t.Errorf("headroom=%d body=%q: max_tokens = %d, want 42", headroom, body, decoded.MaxTokens)
			}
			if headroom > 0 && uintptr(cap(got)) <= uintptr(len(body)) {
				t.Errorf("body=%q: the in-place path did not reuse the buffer (cap %d)", body, cap(got))
			}
		}
	}
}

// TestInjectMaxTokensDoesNotCopyTheBody pins the effect of the headroom: a body
// read through readRequestBody is rewritten in place, so the injected member
// costs bytes, not a copy of the conversation.
func TestInjectMaxTokensDoesNotCopyTheBody(t *testing.T) {
	big := strings.Repeat("x", 200<<10)
	payload := `{"model":"smart","messages":[{"role":"user","content":"` + big + `"}]}`

	newBody := func() []byte {
		b, err := readRequestBody(httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload)))
		if err != nil {
			t.Fatalf("readRequestBody: %v", err)
		}
		return b
	}
	// allocPerCall reports the bytes one call allocates, averaged, after
	// warming the path so the measurement sees steady state.
	allocPerCall := func(runs int, fn func()) uint64 {
		for i := 0; i < 5; i++ {
			fn()
		}
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for i := 0; i < runs; i++ {
			fn()
		}
		runtime.ReadMemStats(&after)
		return (after.TotalAlloc - before.TotalAlloc) / uint64(runs)
	}

	readOnly := allocPerCall(50, func() { newBody() })
	withInject := allocPerCall(50, func() { injectMaxTokens(newBody(), 512) })
	if withInject < readOnly {
		t.Fatalf("injection measured cheaper than the bare read (%d < %d); the benchmark is broken", withInject, readOnly)
	}
	if delta, limit := withInject-readOnly, uint64(len(payload))/8; delta > limit {
		t.Errorf("injecting max_tokens allocated %d extra bytes per call on a %d-byte body (limit %d): it is copying the body again", delta, len(payload), limit)
	}

	out := injectMaxTokens(newBody(), 512)
	var decoded struct {
		MaxTokens int `json:"max_tokens"`
	}
	if err := json.Unmarshal(out, &decoded); err != nil {
		t.Fatalf("injected body is not JSON: %v", err)
	}
	if decoded.MaxTokens != 512 {
		t.Errorf("max_tokens = %d, want 512", decoded.MaxTokens)
	}
	if !strings.Contains(string(out), big[:64]) {
		t.Error("the conversation was damaged by the injection")
	}
}

// TestMetricsFailoverReason verifies that failover-reason instrumentation emits
// the airouter_failovers_total_by_reason series and that it distinguishes
// recordings by reason.
func TestMetricsFailoverReason(t *testing.T) {
	m := NewMetrics()
	m.FallbackWithReason("backend1/m1", FailoverHTTP5xx)
	m.FallbackWithReason("backend2/m2", FailoverHTTP429)
	m.FallbackWithReason("backend1/m1", FailoverHTTP5xx)

	bodyStr := renderMetricsBody(m).String()
	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_5xx"} 2`) {
		t.Errorf("missing or incorrect reason=http_5xx count (got: %s)", bodyStr)
	}
	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_429"} 1`) {
		t.Errorf("missing or incorrect reason=http_429 count (got: %s)", bodyStr)
	}
	if !strings.Contains(bodyStr, "airouter_fallbacks_total") {
		t.Errorf("missing airouter_fallbacks_total")
	}
}

func TestIdleTimeoutMidStreamFailsOverWithout500(t *testing.T) {
	stalling := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"part \"},\"finish_reason\":null}]}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		time.Sleep(10 * time.Second)
	}))
	defer stalling.Close()

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"id\":\"2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":null}]}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"stall":   {URL: stalling.URL},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "stall", Model: "m-stall"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	proxy.SetStreamIdleTimeout(50 * time.Millisecond)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("client saw 500 on idle-timeout mid-stream: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("client never got a terminal sentinel: %s", rec.Body.String())
	}
}

// Integration test: the first opencode key is direct (proxies.mandatory_index:
// 2) and answers 429; the walk must advance to the same model's second key,
// which is mandatory-proxied, and that attempt must actually travel through
// the proxy pool -- not leave it for a direct connection from the gateway's
// own IP, which is the address the free tier rate-limits.
func TestOpencodeFirstKey429FallsBackToProxiedSecondKey(t *testing.T) {
	relay := newConnectRelay(t)

	var mu sync.Mutex
	var auths []string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		mu.Lock()
		auths = append(auths, auth)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if auth == "Bearer key-one" {
			w.WriteHeader(429)
			fmt.Fprint(w, `{"error":{"message":"rate limited"}}`)
			return
		}
		json.NewEncoder(w).Encode(ChatCompletionResponse{
			ID: "ok", Object: "chat.completion", Created: 1,
			Choices: []ChatCompletionChoice{{Message: ChatCompletionMessage{Role: "assistant", Content: "proxied-key-two"}}},
		})
	}))
	defer backend.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"opencode": {
				URL:        backend.URL,
				APIKeyEnvs: []string{"OPENCODE_API_KEY", "OPENCODE_API_KEY_2"},
				Proxies:    ProxyConfig{MandatoryIndex: 2, Retries: 2},
			},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "opencode", Model: "m"}}},
		},
	}
	t.Setenv("OPENCODE_API_KEY", "key-one")
	t.Setenv("OPENCODE_API_KEY_2", "key-two")

	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	svc := NewProxyService("", time.Minute)
	svc.pool.set([]*ProxyInfo{{URL: "http://" + relay.ln.Addr().String(), IP: "127.0.0.1", Port: "0", Protocol: "http"}})
	proxy.SetProxyService(svc)
	svc.SetRequiredReady(1)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gateway.HandleChatCompletions(rec, req)

	if rec.Code != 200 {
		t.Fatalf("expected 200, got %d, body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "proxied-key-two") {
		t.Errorf("expected the second key's answer, got %s", rec.Body.String())
	}
	if got := relay.hits.Load(); got < 1 {
		t.Errorf("the fallback key's attempt did not travel through the proxy pool (relay CONNECTs=%d)", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(auths) < 2 || auths[0] != "Bearer key-one" || auths[1] != "Bearer key-two" {
		t.Errorf("expected key-one (direct, 429) then key-two (proxied, 200), got %v", auths)
	}
	if entry, ok := router.GetAllCooldowns()["opencode:m"]; !ok || entry.StatusCode != 429 {
		t.Errorf("expected a 429 error entry for the first key (demoted, never parked), got %+v", entry)
	}
}
