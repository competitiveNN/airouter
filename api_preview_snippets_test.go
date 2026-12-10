package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// buildLongPrompt constructs a chat body whose conversation contains the
// given number of whitespace words, spread over three messages, so the
// extractor's first/last 30-token windows can be observed at both ends.
func buildLongPrompt(wordCount int) []byte {
	var sb strings.Builder
	sb.WriteString(`{"model":"smart","messages":[`)
	sb.WriteString(`{"role":"system","content":"system prompt "},`)
	sb.WriteString(`{"role":"user","content":"`)
	for i := 0; i < wordCount; i++ {
		if i > 0 {
			sb.WriteByte(' ')
		}
		fmt.Fprintf(&sb, "w%d", i)
	}
	sb.WriteString(`"},`)
	sb.WriteString(`{"role":"assistant","content":"tail end answer"}`)
	sb.WriteString(`]}`)
	return []byte(sb.String())
}

func TestExtractPreviewSnippetsFirstAndLast30(t *testing.T) {
	body := buildLongPrompt(100)
	f30, l30 := extractPreviewSnippets(body)
	if f30 == "" || l30 == "" {
		t.Fatalf("empty preview: first=%q last=%q", f30, l30)
	}
	if wantWords := 30; len(strings.Fields(f30)) != wantWords {
		t.Errorf("first 30 returned %d words (%q)", len(strings.Fields(f30)), f30)
	}
	if wantWords := 30; len(strings.Fields(l30)) != wantWords {
		t.Errorf("last 30 returned %d words (%q)", len(strings.Fields(l30)), l30)
	}
	if !strings.HasPrefix(f30, "system prompt w0 w1") {
		t.Errorf("first 30 does not begin at the conversation opening: %q", f30)
	}
	if !strings.HasSuffix(l30, "tail end answer") {
		t.Errorf("last 30 does not end at the conversation tail: %q", l30)
	}
}

func TestExtractPreviewSnippetsMultimodalContentArray(t *testing.T) {
	body := []byte(`{"model":"work","messages":[
		{"role":"system","content":"be concise"},
		{"role":"user","content":[
			{"type":"text","text":"opening words of the user turn"},
			{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}},
			{"type":"text","text":"closing words of user turn"}
		]},
		{"role":"assistant","content":"final assistant answer"}
	]}`)
	f30, l30 := extractPreviewSnippets(body)
	if !strings.Contains(f30, "opening words") {
		t.Errorf("first 30 should carry the opening text part: %q", f30)
	}
	if !strings.Contains(l30, "closing words") {
		t.Errorf("last 30 should carry the closing text part: %q", l30)
	}
	if strings.Contains(l30, "base64") {
		t.Errorf("image payload leaked into the preview: %q", l30)
	}
}

// TestRequestPopulatesSessionPreviewMetadata is the end-to-end contract: a
// real request through the gateway must leave its first and last 30 tokens on
// the inflight session, so the dashboard identifies the conversation without
// any second bookkeeping step.
func TestRequestPopulatesSessionPreviewMetadata(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer backend.Close()

	// A conversation long enough for the 30-token windows to be observable.
	words := make([]string, 0, 50)
	for i := 0; i < 50; i++ {
		words = append(words, fmt.Sprintf("tok%d", i))
	}
	body := fmt.Sprintf(`{"model":"smart","messages":[{"role":"system","content":"be concise"},{"role":"user","content":"%s"},{"role":"assistant","content":"final words"}]}`,
		strings.Join(words, " "))

	cfg := &Config{
		Providers: map[string]ProviderConfig{"p": {URL: backend.URL}},
		Models:    map[string]ModelConfig{"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}}},
	}
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContextWithProxy(router, NewProxy(cfg), cfg, "", "", false, true)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	g.HandleChatCompletions(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("handled request status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}

	snap := g.inflight.Snapshot()
	if len(snap) != 1 {
		t.Fatalf("inflight rows = %d, want 1", len(snap))
	}
	details := snap[0].SessionsDetail
	if len(details) != 1 {
		t.Fatalf("session detail rows = %d, want 1", len(details))
	}
	f30, l30 := details[0].First30Tokens, details[0].Last30Tokens
	if want := "be concise tok0 tok1"; !strings.HasPrefix(f30, want) {
		t.Errorf("first 30 = %q, want prefix %q", f30, want)
	}
	if want := "final words"; !strings.HasSuffix(l30, want) {
		t.Errorf("last 30 = %q, want suffix %q", l30, want)
	}
	if len(strings.Fields(l30)) != 30 {
		t.Errorf("last 30 carried %d words (%q), want exactly 30", len(strings.Fields(l30)), l30)
	}
}

func TestExtractPreviewSnippetsMalformedBodyNeverPanics(t *testing.T) {
	cases := []string{
		``,
		`{`,
		`not json at all`,
		`{"model":"smart","messages":"not an array"}`,
		`{"messages":42}`,
		`{"model":"smart","messages":[{"role":"user"}]}`,
	}
	for _, c := range cases {
		f30, l30 := extractPreviewSnippets([]byte(c))
		if f30 != "" || l30 != "" {
			t.Errorf("body %q: expected empty preview, got (%q,%q)", c, f30, l30)
		}
	}
}
