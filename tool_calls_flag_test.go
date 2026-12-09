package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const dotsModel = "dots-studio/dots-3-note-preview:free"

// dotsPatchGateway wires one dots-studio endpoint against a backend serving
// the reported thinking-block completion shape, with tool-call handling set
// to enabled. The chat completions surface is mounted at /v1/chat/completions.
func dotsPatchGateway(t *testing.T, toolCalls bool, backend http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"openai": {URL: srv.URL, APIKeyEnv: "TEST_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "openai", Model: dotsModel},
			}},
		},
	}
	t.Setenv("TEST_KEY", "sk-test")

	proxy := NewProxy(cfg)
	proxy.SetToolCalls(toolCalls)
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, proxy, cfg, "", "", true)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", g.HandleChatCompletions)
	gw := httptest.NewServer(mux)
	t.Cleanup(gw.Close)
	return gw
}

func postCompletion(t *testing.T, gw *httptest.Server, stream bool) (int, string) {
	t.Helper()
	body := `{"model":"smart","messages":[{"role":"user","content":"hi"}]`
	if stream {
		body += `,"stream":true`
	}
	body += `}`
	req, err := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := gw.Client().Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	var sb strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		sb.Write(buf[:n])
		if err != nil {
			break
		}
	}
	return resp.StatusCode, sb.String()
}

// TestToolCallsFlagGatesEveryRewrite is the flag's whole contract on the
// non-streaming and streaming chat surfaces: with it off the upstream body
// reaches the client exactly as the model produced it, and with it on the
// dots patch rescues the call it traps inside the thinking block.
func TestToolCallsFlagGatesEveryRewrite(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{"off forwards verbatim", false},
		{"on rescues the call", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gw := dotsPatchGateway(t, tc.enabled, dotsBackend())
			status, body := postCompletion(t, gw, false)
			if status != 200 {
				t.Fatalf("status = %d, want 200: %s", status, body)
			}
			if !tc.enabled {
				// The upstream's own thinking field survives untouched (in
				// its JSON-string spelling): the disabled flag does not
				// rewrite the body.
				if !strings.Contains(body, jsonString(dotsSampleReasoning)) {
					t.Errorf("client body was rewritten:\n%s", body)
				}
				if strings.Contains(body, `"tool_calls"`) {
					t.Errorf("a disabled gateway synthesized tool calls:\n%s", body)
				}
				return
			}
			if !strings.Contains(body, `"tool_calls"`) {
				t.Errorf("client body lost the rescued call:\n%s", body)
			}
		})
	}
}

// TestToolCallsFlagGatesTheStream is the same contract on the streaming
// surface: without the flag every upstream event is forwarded verbatim, and
// with it the patch's call is synthesized before the single [DONE].
func TestToolCallsFlagGatesTheStream(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{"off forwards verbatim", false},
		{"on rescues the call", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gw := dotsPatchGateway(t, tc.enabled, dotsStreamBackend())
			status, body := postCompletion(t, gw, true)
			if status != 200 {
				t.Fatalf("status = %d, want 200: %s", status, body)
			}
			if n := strings.Count(body, "[DONE]"); n != 1 {
				t.Fatalf("client stream carries %d sentinels, want exactly one:\n%s", n, body)
			}
			if !tc.enabled {
				if strings.Contains(body, `"name":"bg_status"`) {
					t.Errorf("a disabled gateway synthesized a tool call:\n%s", body)
				}
				if !strings.HasSuffix(strings.TrimRight(body, "\n"), "data: [DONE]") {
					t.Errorf("client stream does not end on the sentinel:\n%s", body)
				}
				return
			}
			if !strings.Contains(body, `"name":"bg_status"`) {
				t.Errorf("client stream lost the rescued call:\n%s", body)
			}
		})
	}
}

// dotsBackend serves the reported non-streaming dots-studio shape: a tool
// call trapped inside the thinking block, which only the model patch can
// rescue out of the completion body.
func dotsBackend() http.HandlerFunc {
	body := dotsCompletion(dotsSampleReasoning)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(body))
	}
}

// dotsStreamBackend streams the same thinking block split across two deltas,
// the way a provider delivers it, so the patch's stream state machine sees
// the same fragments it sees live.
func dotsStreamBackend() http.HandlerFunc {
	delta := func(reasoning string) []byte {
		var b bytes.Buffer
		b.WriteString("data: ")
		enc := json.NewEncoder(&b)
		// Providers stream the tags literally; Go's encoder would escape
		// them and the patch reads the raw payload.
		enc.SetEscapeHTML(false)
		_ = enc.Encode(map[string]any{
			"id":     "gen-1",
			"object": "chat.completion.chunk",
			"model":  dotsModel,
			"choices": []map[string]any{{
				"index": 0,
				"delta": map[string]any{"role": "assistant", "content": "", "reasoning": reasoning},
			}},
		})
		b.WriteString("\n")
		return b.Bytes()
	}
	half := len(dotsSampleReasoning) / 2
	first, rest := dotsSampleReasoning[:half], dotsSampleReasoning[half:]
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(delta(first))
		_, _ = w.Write(delta(rest))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}
}
