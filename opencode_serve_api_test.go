//go:build opencode_serve

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fakeChatUpstream serves the OpenAI-compatible chat-completions contract the
// native opencode API drives: an SSE stream when the request asks for one,
// a JSON body otherwise.
func fakeChatUpstream(t *testing.T, content string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"object":"list","data":[]}`)
			return
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req["stream"] == true {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			for _, part := range strings.Split(content, " ") {
				chunk := map[string]any{
					"id":      "chatcmpl-fake",
					"object":  "chat.completion.chunk",
					"created": 1700000000,
					"model":   "fake-model",
					"choices": []any{map[string]any{
						"index": 0,
						"delta": map[string]any{"content": part + " "},
					}},
				}
				data, _ := json.Marshal(chunk)
				_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
				if flusher != nil {
					flusher.Flush()
				}
			}
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"chatcmpl-fake","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}]}`, content)
	}))
}

func newTestOCServer(t *testing.T, upstream string) (*osProviderServer, *ocAPI) {
	t.Helper()
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"fake": {URL: upstream + "/v1", APIKeyEnvs: []string{"OC_TEST_KEY"}},
		},
		Models: map[string]ModelConfig{
			"fast": {Chain: []ModelEndpoint{{Provider: "fake", Model: "fake-model"}}},
		},
	}
	srv := newOSProviderServer(cfg, 2)
	return srv, newOCAPI(srv)
}

func doRequest(t *testing.T, mux *http.ServeMux, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *strings.Reader
	if body == "" {
		reader = strings.NewReader("")
	} else {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)
	return rr
}

// TestOCSessionFlowRunsTheProvider proves the native opencode API drives the
// same provider path as the OpenAI-compatible one: a session is created, a
// prompt is queued, the wait route returns 204 when the agent is done, and
// the message list carries the assistant's answer.
func TestOCSessionFlowRunsTheProvider(t *testing.T) {
	upstream := fakeChatUpstream(t, "PING OK")
	defer upstream.Close()
	srv, api := newTestOCServer(t, upstream.URL)
	mux := http.NewServeMux()
	registerOCRoutes(mux, api)

	rr := doRequest(t, mux, http.MethodPost, "/api/session", `{"model":{"providerID":"fake","id":"fake-model"},"title":"t"}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("create session: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var created struct {
		Data ocSessionInfo `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &created); err != nil {
		t.Fatalf("create session body: %v (%s)", err, rr.Body.String())
	}
	if !strings.HasPrefix(created.Data.ID, "ses_") {
		t.Fatalf("session id %q does not use the official shape", created.Data.ID)
	}
	if created.Data.Model == nil || created.Data.Model.ProviderID != "fake" {
		t.Fatalf("session model was not recorded: %+v", created.Data.Model)
	}

	rr = doRequest(t, mux, http.MethodPost, "/api/session/"+created.Data.ID+"/prompt", `{"text":"ping"}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("prompt: status=%d body=%s", rr.Code, rr.Body.String())
	}

	rr = doRequest(t, mux, http.MethodPost, "/api/experimental/session/"+created.Data.ID+"/wait", "")
	if rr.Code != http.StatusNoContent {
		t.Fatalf("wait: status=%d want 204 body=%s", rr.Code, rr.Body.String())
	}

	rr = doRequest(t, mux, http.MethodGet, "/api/session/"+created.Data.ID+"/message", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("messages: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var msgs struct {
		Data []ocMessage `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &msgs); err != nil {
		t.Fatalf("messages body: %v (%s)", err, rr.Body.String())
	}
	if len(msgs.Data) < 2 {
		t.Fatalf("expected the user and assistant messages, got %d", len(msgs.Data))
	}
	// The official server returns the newest message first.
	if msgs.Data[0].Type != "assistant" {
		t.Fatalf("first message is %q, want assistant", msgs.Data[0].Type)
	}
	text := ""
	for _, part := range msgs.Data[0].Content {
		if part.Type == "text" {
			text += part.Text
		}
	}
	if !strings.Contains(text, "PING OK") {
		t.Fatalf("assistant text %q does not carry the upstream content", text)
	}
	_ = srv
}

// TestOCSessionCreateIsIdempotent pins the official server's retry safety:
// creating a session with an id that already exists returns it unchanged.
func TestOCSessionCreateIsIdempotent(t *testing.T) {
	upstream := fakeChatUpstream(t, "PING OK")
	defer upstream.Close()
	_, api := newTestOCServer(t, upstream.URL)
	mux := http.NewServeMux()
	registerOCRoutes(mux, api)

	rr := doRequest(t, mux, http.MethodPost, "/api/session", `{"id":"ses_fixed","model":{"providerID":"fake","id":"fake-model"}}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("create session: status=%d body=%s", rr.Code, rr.Body.String())
	}
	rr = doRequest(t, mux, http.MethodPost, "/api/session", `{"id":"ses_fixed","model":{"providerID":"fake","id":"fake-model"}}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("re-create session: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var created struct {
		Data ocSessionInfo `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &created); err != nil {
		t.Fatalf("create session body: %v", err)
	}
	if created.Data.ID != "ses_fixed" {
		t.Fatalf("session id %q, want ses_fixed", created.Data.ID)
	}
	rr = doRequest(t, mux, http.MethodGet, "/api/session", "")
	var list struct {
		Data []ocSessionInfo `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &list); err != nil {
		t.Fatalf("session list body: %v", err)
	}
	if len(list.Data) != 1 {
		t.Fatalf("session list has %d sessions, want 1", len(list.Data))
	}
}

// TestOCSessionDeleteRemovesTheSession pins the delete contract: 204 on the
// way out, 404 afterwards.
func TestOCSessionDeleteRemovesTheSession(t *testing.T) {
	upstream := fakeChatUpstream(t, "PING OK")
	defer upstream.Close()
	_, api := newTestOCServer(t, upstream.URL)
	mux := http.NewServeMux()
	registerOCRoutes(mux, api)

	rr := doRequest(t, mux, http.MethodPost, "/api/session", `{"id":"ses_gone","model":{"providerID":"fake","id":"fake-model"}}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("create session: status=%d", rr.Code)
	}
	rr = doRequest(t, mux, http.MethodDelete, "/api/session/ses_gone", "")
	if rr.Code != http.StatusNoContent {
		t.Fatalf("delete: status=%d want 204", rr.Code)
	}
	rr = doRequest(t, mux, http.MethodGet, "/api/session/ses_gone", "")
	if rr.Code != http.StatusNotFound {
		t.Fatalf("get after delete: status=%d want 404", rr.Code)
	}
}

// TestOCInfoMatchesTheOfficialShape pins the server-info envelope: the
// official client reads version, pid, urls and paths.
func TestOCInfoMatchesTheOfficialShape(t *testing.T) {
	upstream := fakeChatUpstream(t, "PING OK")
	defer upstream.Close()
	_, api := newTestOCServer(t, upstream.URL)
	mux := http.NewServeMux()
	registerOCRoutes(mux, api)

	rr := doRequest(t, mux, http.MethodGet, "/api/info", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("info: status=%d", rr.Code)
	}
	var info map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &info); err != nil {
		t.Fatalf("info body: %v (%s)", err, rr.Body.String())
	}
	for _, key := range []string{"version", "pid", "urls", "paths"} {
		if _, ok := info[key]; !ok {
			t.Fatalf("info is missing %q: %s", key, rr.Body.String())
		}
	}
}

// TestOCModelListsProviderModelPairs pins that the model list advertises the
// provider/model pairs the config knows, in the official envelope.
func TestOCModelListsProviderModelPairs(t *testing.T) {
	upstream := fakeChatUpstream(t, "PING OK")
	defer upstream.Close()
	_, api := newTestOCServer(t, upstream.URL)
	mux := http.NewServeMux()
	registerOCRoutes(mux, api)

	rr := doRequest(t, mux, http.MethodGet, "/api/model", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("model: status=%d", rr.Code)
	}
	var payload struct {
		Location ocLocation    `json:"location"`
		Data     []ocModelInfo `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &payload); err != nil {
		t.Fatalf("model body: %v (%s)", err, rr.Body.String())
	}
	if len(payload.Data) != 1 {
		t.Fatalf("model list has %d entries, want 1: %s", len(payload.Data), rr.Body.String())
	}
	if payload.Data[0].ProviderID != "fake" || payload.Data[0].ModelID != "fake-model" {
		t.Fatalf("model entry is %+v, want fake/fake-model", payload.Data[0])
	}
	if payload.Location.Directory == "" {
		t.Fatal("model list carries no location")
	}
}

// TestOCEventStreamCarriesTheRunEvents pins the event stream: a
// server.connected frame, then the session lifecycle events, each as one
// `data: {json}` frame.
func TestOCEventStreamCarriesTheRunEvents(t *testing.T) {
	upstream := fakeChatUpstream(t, "PING OK")
	defer upstream.Close()
	_, api := newTestOCServer(t, upstream.URL)
	mux := http.NewServeMux()
	registerOCRoutes(mux, api)

	srv := httptest.NewServer(mux)
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/api/event", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	// Give the subscription time to register before the run starts.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(api.subs) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	sessionID := "ses_events"
	rr := doRequest(t, mux, http.MethodPost, "/api/session", `{"id":"`+sessionID+`","model":{"providerID":"fake","id":"fake-model"}}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("create session: status=%d body=%s", rr.Code, rr.Body.String())
	}
	rr = doRequest(t, mux, http.MethodPost, "/api/session/"+sessionID+"/prompt", `{"text":"ping"}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("prompt: status=%d body=%s", rr.Code, rr.Body.String())
	}
	doRequest(t, mux, http.MethodPost, "/api/experimental/session/"+sessionID+"/wait", "")

	seen := map[string]bool{}
	buf := make([]byte, 4096)
	deadline = time.Now().Add(3 * time.Second)
	var acc strings.Builder
	for time.Now().Before(deadline) {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			acc.Write(buf[:n])
			for _, line := range strings.Split(acc.String(), "\n") {
				line = strings.TrimSpace(line)
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				var ev ocEvent
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
					continue
				}
				seen[ev.Type] = true
			}
		}
		if err != nil {
			break
		}
	}
	for _, want := range []string{"server.connected", "session.created", "session.execution.started", "session.text.delta", "session.text.ended", "session.execution.succeeded", "session.idle"} {
		if !seen[want] {
			t.Fatalf("event stream never carried %q; saw %v", want, seen)
		}
	}
}

// TestOCFailedTurnReportsTheUpstreamError proves a turn that produced no
// answer still TELLS the client why, in the official server's own shape: an
// assistant message whose `error` field carries the upstream's type, status
// and message.
//
// Before this, failTurn only logged and emitted an event. A client that
// waited for the session to go idle and then read the message list -- which
// is what scripts/ask-opencode.py does -- saw the user message and nothing
// else. The 429 FreeUsageLimitError therefore arrived as 200 OK, no content,
// no reason: an invisible failure, indistinguishable from a model that chose
// to answer with nothing.
func TestOCFailedTurnReportsTheUpstreamError(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"object":"list","data":[]}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = fmt.Fprint(w, `{"error":{"type":"FreeUsageLimitError","message":"Free usage limit reached"}}`)
	}))
	defer upstream.Close()
	_, api := newTestOCServer(t, upstream.URL)
	mux := http.NewServeMux()
	registerOCRoutes(mux, api)

	rr := doRequest(t, mux, http.MethodPost, "/api/session", `{"model":{"providerID":"fake","id":"fake-model"}}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("create session: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var created struct {
		Data ocSessionInfo `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &created); err != nil {
		t.Fatalf("create session body: %v (%s)", err, rr.Body.String())
	}

	rr = doRequest(t, mux, http.MethodPost, "/api/session/"+created.Data.ID+"/prompt", `{"text":"ping"}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("prompt: status=%d body=%s", rr.Code, rr.Body.String())
	}
	rr = doRequest(t, mux, http.MethodPost, "/api/experimental/session/"+created.Data.ID+"/wait", "")
	if rr.Code != http.StatusNoContent {
		t.Fatalf("wait: status=%d want 204 body=%s", rr.Code, rr.Body.String())
	}

	rr = doRequest(t, mux, http.MethodGet, "/api/session/"+created.Data.ID+"/message", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("messages: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var msgs struct {
		Data []ocMessage `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &msgs); err != nil {
		t.Fatalf("messages body: %v (%s)", err, rr.Body.String())
	}
	if len(msgs.Data) == 0 || msgs.Data[0].Type != "assistant" {
		t.Fatalf("a failed turn left no assistant message for the client to read: %+v", msgs.Data)
	}
	got := msgs.Data[0].Error
	if got == nil {
		t.Fatalf("assistant message carries no error; the refusal is invisible: %s", rr.Body.String())
	}
	if got.Type != "FreeUsageLimitError" {
		t.Errorf("error type = %q, want the upstream's own FreeUsageLimitError", got.Type)
	}
	if got.Status != http.StatusTooManyRequests {
		t.Errorf("error status = %d, want 429", got.Status)
	}
	if !strings.Contains(got.Message, "Free usage limit reached") {
		t.Errorf("error message = %q, want the upstream's message", got.Message)
	}
}
