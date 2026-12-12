package main

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
)

// markupChunkJSON wraps a content string in a chat SSE payload.
func markupChunkJSON(content string) string {
	return `{"choices":[{"delta":{"content":` + strconv.Quote(content) + `}}]}`
}

// deltaContentOf decodes the content field of a chat SSE payload.
func deltaContentOf(payload []byte) string {
	var doc struct {
		Choices []struct {
			Delta struct {
				Content string `json:"content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(payload, &doc); err != nil {
		return ""
	}
	if len(doc.Choices) == 0 {
		return ""
	}
	return doc.Choices[0].Delta.Content
}

// reasoningContentOf decodes the reasoning_content field of a chat payload.
func reasoningContentOf(payload []byte) string {
	var doc struct {
		Choices []struct {
			Delta struct {
				ReasoningContent string `json:"reasoning_content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(payload, &doc); err != nil {
		return ""
	}
	if len(doc.Choices) == 0 {
		return ""
	}
	return doc.Choices[0].Delta.ReasoningContent
}

// messageOf decodes the content and tool_calls of a completion's first choice.
func messageOf(body []byte) (content string, calls []map[string]any) {
	var doc struct {
		Choices []struct {
			Message struct {
				Content          string           `json:"content"`
				ReasoningContent string           `json:"reasoning_content"`
				ToolCalls        []map[string]any `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return "", nil
	}
	if len(doc.Choices) == 0 {
		return "", nil
	}
	return doc.Choices[0].Message.Content, doc.Choices[0].Message.ToolCalls
}

// TestScrubMarkupStreamRescuesACompleteBlock: a complete, parseable block is
// dropped from the content and re-emitted as a tool call. Only the call
// survives: the tags themselves are garbage to the client either way.
func TestScrubMarkupStreamRescuesACompleteBlock(t *testing.T) {
	st := newMarkupStreamState()
	text := "<tool_call>" + "<function=get_weather>" + "<parameter=city>Berlin<" + "/parameter><" + "/function><" + "/tool_call>"
	got := st.scrubMarkupStream(text)
	if got != "" {
		t.Errorf("scrubMarkupStream left markup in the content: %q", got)
	}
	calls := st.takeCalls()
	if len(calls) != 1 {
		t.Fatalf("rescued %d calls, want 1", len(calls))
	}
	c := calls[0]
	if c.Name != "get_weather" {
		t.Errorf("call name = %q, want get_weather", c.Name)
	}
	if c.ID == "" {
		t.Error("call has no id")
	}
	if !strings.Contains(c.Arguments, `"city":"Berlin"`) {
		t.Errorf("arguments = %s, want the city parameter", c.Arguments)
	}
}

// TestScrubMarkupStreamRescuesAParameterlessBlock: a block that names a
// function and carries no parameter tag is a complete call, not a broken
// one. Dropping it lost the call and left the client with nothing at all,
// while the dots patch has always emitted an empty argument object.
func TestScrubMarkupStreamRescuesAParameterlessBlock(t *testing.T) {
	st := newMarkupStreamState()
	text := "<tool_call>" + "<function=list_files>" + "<" + "/function><" + "/tool_call>"
	got := st.scrubMarkupStream(text)
	if got != "" {
		t.Errorf("scrubMarkupStream left markup in the content: %q", got)
	}
	calls := st.takeCalls()
	if len(calls) != 1 {
		t.Fatalf("rescued %d calls, want 1", len(calls))
	}
	if calls[0].Name != "list_files" {
		t.Errorf("call name = %q, want list_files", calls[0].Name)
	}
	if calls[0].Arguments != "{}" {
		t.Errorf("arguments = %q, want {}", calls[0].Arguments)
	}
}

// TestScrubMarkupStreamReadsBothAttributeSpellings: the openers admit the
// short <parameter=key> spelling and the long <parameter name=key> one, so
// the reader must accept both. Only the long form used to parse, which
// dropped every short-form block as unparseable.
func TestScrubMarkupStreamReadsBothAttributeSpellings(t *testing.T) {
	pc := "<" + "/parameter>"
	fnc := "<" + "/function>"
	tcc := "<" + "/tool_call>"
	cases := []struct{ tag, key string }{
		{`<parameter=city>`, "city"},
		{`<parameter name="city">`, "city"},
		{`<parameter name=city>`, "city"},
	}
	for _, tc := range cases {
		st := newMarkupStreamState()
		text := "<tool_call>" + "<function=get_weather>" + tc.tag + "Berlin" + pc + fnc + tcc
		if got := st.scrubMarkupStream(text); got != "" {
			t.Errorf("scrubMarkupStream(%q) left %q in the content", tc.tag, got)
		}
		calls := st.takeCalls()
		if len(calls) != 1 || calls[0].Name != "get_weather" {
			t.Fatalf("%s: rescued %+v, want one call named get_weather", tc.tag, calls)
		}
		if !strings.Contains(calls[0].Arguments, `"`+tc.key+`":"Berlin"`) {
			t.Errorf("%s: arguments = %s, want the %s parameter", tc.tag, calls[0].Arguments, tc.key)
		}
	}
}

// TestScrubMarkupStreamLeavesOrdinaryTextAlone: the vocabulary is narrow on
// purpose. Prose and code keep every character, while any vocabulary tag --
// including a stray closer, which closes nothing -- is dropped silently.
func TestScrubMarkupStreamLeavesOrdinaryTextAlone(t *testing.T) {
	pc := "<" + "/parameter>"
	fnc := "<" + "/function>"
	tcc := "<" + "/tool_call>"
	cases := []struct{ text, want string }{
		{"Here is the plan: first x < y, then compare a<b<c.", "Here is the plan: first x < y, then compare a<b<c."},
		{"if (x < 10 && y > 2) { return x }", "if (x < 10 && y > 2) { return x }"},
		{"```html\n<div class=\"x\">text</div>\n```", "```html\n<div class=\"x\">text</div>\n```"},
		{"An orphaned closer <" + "/invoke> in prose stays", "An orphaned closer <" + "/invoke> in prose stays"},
		{"a lonely <" + "/function> too", "a lonely <" + "/function> too"},
		{"a stray " + pc + " or " + fnc + " or " + tcc + " dropped", "a stray " + pc + " or " + fnc + " or " + tcc + " dropped"},
	}
	for _, tc := range cases {
		st := newMarkupStreamState()
		if got := st.scrubMarkupStream(tc.text); got != tc.want {
			t.Errorf("scrubMarkupStream(%q) = %q, want %q", tc.text, got, tc.want)
		}
		if calls := st.takeCalls(); calls != nil {
			t.Errorf("scrubMarkupStream(%q) rescued %d calls, want none", tc.text, len(calls))
		}
	}
}

// TestScrubMarkupStreamHoldsAPartialTagUntilItResolves: a delta that ends
// inside a possible opener holds the fragment back, so a tag split across
// chunks never leaks its opening characters to the client.
func TestScrubMarkupStreamHoldsAPartialTagUntilItResolves(t *testing.T) {
	st := newMarkupStreamState()
	if got := st.scrubMarkupStream("Working on <tool"); got != "Working on " {
		t.Errorf("held-back delta produced %q, want only the settled text", got)
	}
	if got := st.scrubMarkupStream("_call"); got != "" {
		t.Errorf("completing the opener produced %q, want nothing visible", got)
	}
	// The held <tool_call fragment is now known not to be a tag, so it
	// resolves as literal text: only the block that follows is suppressed.
	if got := st.scrubMarkupStream("<function=f><parameter=q>hi"); got != "<tool_call" {
		t.Errorf("in-block delta produced %q, want the resolved literal %q", got, "<tool_call")
	}
	if got := st.scrubMarkupStream("<" + "/function><" + "/tool_call>"); got != "<"+"/tool_call>" {
		t.Errorf("closers after the block produced %q, want the unopened closer kept", got)
	}
	calls := st.takeCalls()
	if len(calls) != 1 || calls[0].Name != "f" {
		t.Fatalf("rescued %+v, want one call named f", calls)
	}
}

// TestScrubMarkupStreamProseAroundABlockSurvives: text before and after the
// block reaches the client; only the markup region is suppressed.
func TestScrubMarkupStreamProseAroundABlockSurvives(t *testing.T) {
	st := newMarkupStreamState()
	text := "Morning! " + "<tool_call>" + "<function=ping>" + "<parameter=host>a<" + "/parameter><" + "/function><" + "/tool_call>" + " Done."
	got := st.scrubMarkupStream(text)
	if got != "Morning!  Done." {
		t.Errorf("content = %q, want the prose only", got)
	}
	if calls := st.takeCalls(); len(calls) != 1 || calls[0].Name != "ping" {
		t.Errorf("rescued %+v, want one call named ping", calls)
	}
}

// TestScrubMarkupStreamHeldBackTailFlushes: a fragment that never resolves
// into a tag is plain text, and the end-of-stream flush must not lose it.
func TestScrubMarkupStreamHeldBackTailFlushes(t *testing.T) {
	st := newMarkupStreamState()
	const text = "2 < 3 and 4 > 1"
	var out string
	for _, r := range text {
		out += st.scrubMarkupStream(string(r))
	}
	st.scrubMarkupTail()
	if out != text {
		t.Errorf("streamed = %q, want %q", out, text)
	}
}

// TestScrubMarkupStreamTailDeliversAHeldFragment: a stream whose last text
// ends in a fragment that could still have become a tag holds that fragment
// back until the next delta resolves it. No next delta comes, so the tail
// flush must hand it over: dropping it truncates the answer.
func TestScrubMarkupStreamTailDeliversAHeldFragment(t *testing.T) {
	st := newMarkupStreamState()
	out := st.scrubMarkupStream("answer: 2 <")
	if out != "answer: 2 " {
		t.Errorf("streamed = %q, want the fragment held back", out)
	}
	tail := st.scrubMarkupTail()
	if tail.content != "<" {
		t.Errorf("tail = %q, want the held fragment delivered", tail.content)
	}
	if out+tail.content != "answer: 2 <" {
		t.Errorf("streamed + tail = %q, want the whole text", out+tail.content)
	}
}

// TestScrubMarkupStreamTailDropsABlockFragment: text held inside an
// unterminated block is markup, so the tail flush drops it with the block
// instead of leaking it to the client.
func TestScrubMarkupStreamTailDropsABlockFragment(t *testing.T) {
	st := newMarkupStreamState()
	out := st.scrubMarkupStream("<tool_call><function=f>")
	if out != "" {
		t.Errorf("streamed = %q, want the block suppressed", out)
	}
	tail := st.scrubMarkupTail()
	if tail.content != "" {
		t.Errorf("tail = %q, want the block fragment dropped", tail.content)
	}
}

// TestScrubMarkupStreamNamesTheCallAndKeepsProseIDsDistinct: two blocks in
// one field yield two calls with distinct ids, in arrival order.
func TestScrubMarkupStreamNamesTheCallAndKeepsProseIDsDistinct(t *testing.T) {
	st := newMarkupStreamState()
	text := "a " + "<tool_call>" + "<function=one>" + "<parameter=x>1<" + "/parameter><" + "/function><" + "/tool_call>" +
		"b " + "<tool_call>" + "<function=two>" + "<parameter=x>2<" + "/parameter><" + "/function><" + "/tool_call>" + "c"
	got := st.scrubMarkupStream(text)
	if got != "a b c" {
		t.Errorf("content = %q, want %q", got, "a b c")
	}
	calls := st.takeCalls()
	if len(calls) != 2 {
		t.Fatalf("rescued %d calls, want 2", len(calls))
	}
	if calls[0].Name != "one" || calls[1].Name != "two" {
		t.Errorf("call names = %q,%q, want one,two", calls[0].Name, calls[1].Name)
	}
	if calls[0].ID == calls[1].ID {
		t.Errorf("both calls share the id %q", calls[0].ID)
	}
}

// TestScrubMarkupChunkDropsMarkupAndRescues: the SSE-level scrubber rewrites
// the data payload and reports the rescued call.
func TestScrubMarkupChunkDropsMarkupAndRescues(t *testing.T) {
	st := newMarkupStreamState()
	leak := "Sure " + "<tool_call>" + "<function=lookup>" + "<parameter=term>go<" + "/parameter><" + "/function><" + "/tool_call>" + " ok"
	raw := []byte("data: " + markupChunkJSON(leak) + "\n\n")
	payload := sseDataPayload(raw)
	cleanedPayload, calls := scrubMarkupChunk(st, payload)
	if len(calls) != 1 || calls[0].Name != "lookup" {
		t.Fatalf("rescued %+v, want one call named lookup", calls)
	}
	cleaned := string(rewriteSSEEventData(raw, cleanedPayload))
	if strings.Contains(cleaned, "<tool_call>") {
		t.Errorf("rewritten event still carries markup: %s", cleaned)
	}
	if got := deltaContentOf(sseDataPayload([]byte(cleaned))); got != "Sure  ok" {
		t.Errorf("rewritten content = %q, want %q", got, "Sure  ok")
	}
	if calls := st.takeCalls(); calls != nil {
		t.Errorf("calls were not drained by the caller, got %d", len(calls))
	}
}

// TestScrubMarkupChunkLeavesCleanPayloadsUntouched: the hot path is every
// streamed event, so a payload with no possible marker must come back as the
// very same bytes.
func TestScrubMarkupChunkLeavesCleanPayloadsUntouched(t *testing.T) {
	st := newMarkupStreamState()
	payloads := []string{
		markupChunkJSON("hello world"),
		markupChunkJSON(""),
		`{"choices":[{"delta":{"role":"assistant"}}]}`,
		`{"usage":{"completion_tokens":3}}`,
		"not json at all",
	}
	for _, p := range payloads {
		got, calls := scrubMarkupChunk(st, []byte(p))
		if string(got) != p {
			t.Errorf("scrubMarkupChunk(%q) = %q, want unchanged", p, got)
		}
		if calls != nil {
			t.Errorf("scrubMarkupChunk(%q) rescued %d calls, want none", p, len(calls))
		}
	}
}

// TestScrubMarkupBodyRescuesFromACompletion: the non-streaming path must do
// exactly what the stream path does: scrub the markup AND re-emit the call on
// the message. Scrubbing alone loses the call, which is worse than the leak.
func TestScrubMarkupBodyRescuesFromACompletion(t *testing.T) {
	leak := "Let me check " + "<tool_call>" + "<function=get_time>" + "<parameter=zone>UTC<" + "/parameter><" + "/function><" + "/tool_call>" + " now"
	body := []byte(`{"choices":[{"message":{"role":"assistant","content":"` + leak + `"}}]}`)
	cleaned, calls := ScrubMarkupBody(body)
	if len(calls) != 1 || calls[0].Name != "get_time" {
		t.Fatalf("rescued %+v, want one call named get_time", calls)
	}
	content, toolCalls := messageOf(cleaned)
	if content != "Let me check  now" {
		t.Errorf("content = %q, want the markup gone", content)
	}
	if len(toolCalls) != 1 {
		t.Fatalf("message carries %d tool_calls, want 1", len(toolCalls))
	}
	fn, _ := toolCalls[0]["function"].(map[string]any)
	if fn == nil {
		t.Fatalf("tool call has no function object: %v", toolCalls[0])
	}
	if fn["name"] != "get_time" {
		t.Errorf("function name = %v, want get_time", fn["name"])
	}
	args, _ := fn["arguments"].(string)
	if !strings.Contains(args, `"zone":"UTC"`) {
		t.Errorf("arguments = %s, want the zone parameter", args)
	}
}

// TestScrubMarkupBodyRescuesAParameterlessBlock: the completion path
// rescues a parameterless block the same way the stream path does, with an
// empty argument object on the message's tool_calls.
func TestScrubMarkupBodyRescuesAParameterlessBlock(t *testing.T) {
	leak := "<tool_call>" + "<function=list_files>" + "<" + "/function><" + "/tool_call>"
	body := []byte(`{"choices":[{"message":{"role":"assistant","content":"` + leak + `"}}]}`)
	cleaned, calls := ScrubMarkupBody(body)
	if len(calls) != 1 || calls[0].Name != "list_files" {
		t.Fatalf("rescued %+v, want one call named list_files", calls)
	}
	content, toolCalls := messageOf(cleaned)
	if content != "" {
		t.Errorf("content = %q, want the markup gone", content)
	}
	if len(toolCalls) != 1 {
		t.Fatalf("message carries %d tool_calls, want 1", len(toolCalls))
	}
	fn, _ := toolCalls[0]["function"].(map[string]any)
	if fn == nil {
		t.Fatalf("tool call has no function object: %v", toolCalls[0])
	}
	if fn["arguments"] != "{}" {
		t.Errorf("arguments = %v, want {}", fn["arguments"])
	}
}

// TestScrubMarkupBodyMergesWithExistingToolCalls: a message that already
// carries real structured tool calls keeps them, with the rescued one after.
func TestScrubMarkupBodyMergesWithExistingToolCalls(t *testing.T) {
	leak := "x " + "<tool_call>" + "<function=fetch>" + "<parameter=id>7<" + "/parameter><" + "/function><" + "/tool_call>"
	body := []byte(`{"choices":[{"message":{"content":"` + leak + `","tool_calls":[{"id":"call_real","type":"function","function":{"name":"real","arguments":"{}"}}]}}]}`)
	cleaned, _ := ScrubMarkupBody(body)
	_, toolCalls := messageOf(cleaned)
	if len(toolCalls) != 2 {
		t.Fatalf("message carries %d tool_calls, want 2", len(toolCalls))
	}
	fn, _ := toolCalls[0]["function"].(map[string]any)
	if fn == nil || fn["name"] != "real" {
		t.Errorf("existing call lost: %v", toolCalls[0])
	}
	fn, _ = toolCalls[1]["function"].(map[string]any)
	if fn == nil || fn["name"] != "fetch" {
		t.Errorf("rescued call missing or out of order: %v", toolCalls[1])
	}
}

// TestScrubMarkupBodyNumbersCallsAcrossChoices: each choice scrubs with its
// own stream state, so the body's call ids must not collide on call_hermes_1.
func TestScrubMarkupBodyNumbersCallsAcrossChoices(t *testing.T) {
	one := "<tool_call>" + "<function=one>" + "<parameter=x>1<" + "/parameter><" + "/function><" + "/tool_call>"
	two := "<tool_call>" + "<function=two>" + "<parameter=x>2<" + "/parameter><" + "/function><" + "/tool_call>"
	body := []byte(`{"choices":[{"message":{"content":"a ` + one + `"}},{"message":{"content":"b ` + two + `"}}]}`)
	cleaned, calls := ScrubMarkupBody(body)
	if len(calls) != 2 {
		t.Fatalf("rescued %d calls, want 2", len(calls))
	}
	if calls[0].ID == calls[1].ID {
		t.Errorf("both calls share the id %q", calls[0].ID)
	}
	var doc struct {
		Choices []struct {
			Message struct {
				ToolCalls []map[string]any `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(cleaned, &doc); err != nil {
		t.Fatalf("cleaned body is not JSON: %v", err)
	}
	for i, ch := range doc.Choices {
		if len(ch.Message.ToolCalls) != 1 {
			t.Errorf("choice %d carries %d tool_calls, want 1", i, len(ch.Message.ToolCalls))
		}
	}
}

// TestScrubMarkupBodyLeavesCleanBodiesUntouched: the same hot-path rule as
// the stream scrubber, on the completed response.
func TestScrubMarkupBodyLeavesCleanBodiesUntouched(t *testing.T) {
	bodies := []string{
		`{"choices":[{"message":{"role":"assistant","content":"all good, no tags"}}]}`,
		`{"choices":[{"message":{"role":"assistant","content":"2 < 3"}}]}`,
		"not json",
	}
	for _, b := range bodies {
		got, calls := ScrubMarkupBody([]byte(b))
		if string(got) != b {
			t.Errorf("ScrubMarkupBody(%q) = %q, want unchanged", b, got)
		}
		if calls != nil {
			t.Errorf("ScrubMarkupBody(%q) rescued %d calls, want none", b, len(calls))
		}
	}
}

// TestScrubMarkupBodyScrubsReasoningContent: a leak in the reasoning field
// is rescued there too, the same rescue the dots patch performs.
func TestScrubMarkupBodyScrubsReasoningContent(t *testing.T) {
	leak := "thinking " + "<tool_call>" + "<function=plan>" + "<parameter=s>fast<" + "/parameter><" + "/function><" + "/tool_call>" + " done"
	body := []byte(`{"choices":[{"message":{"content":"","reasoning_content":"` + leak + `"}}]}`)
	cleaned, calls := ScrubMarkupBody(body)
	if len(calls) != 1 || calls[0].Name != "plan" {
		t.Fatalf("rescued %+v, want one call named plan", calls)
	}
	var doc struct {
		Choices []struct {
			Message struct {
				ReasoningContent string           `json:"reasoning_content"`
				ToolCalls        []map[string]any `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(cleaned, &doc); err != nil {
		t.Fatalf("cleaned body is not JSON: %v", err)
	}
	if got := doc.Choices[0].Message.ReasoningContent; got != "thinking  done" {
		t.Errorf("reasoning_content = %q, want the markup gone", got)
	}
	if len(doc.Choices[0].Message.ToolCalls) != 1 {
		t.Error("rescued call not re-emitted on the message")
	}
}

// TestScrubMarkupChunkAdmitsABareOpener: the gate is the mere '<'. A chunk
// carrying only the opener reaches the scrubber, which holds it back as a
// possible tag start instead of leaking it as text; the next chunk resolves
// it. A narrower gate list passed this chunk straight through.
func TestScrubMarkupChunkAdmitsABareOpener(t *testing.T) {
	st := newMarkupStreamState()
	raw := []byte("data: " + markupChunkJSON("<tool_call>") + "\n\n")
	cleanedPayload, calls := scrubMarkupChunk(st, sseDataPayload(raw))
	if calls != nil {
		t.Errorf("rescued %+v from a bare opener, want none", calls)
	}
	if got := deltaContentOf(cleanedPayload); got != "" {
		t.Errorf("content = %q, want the opener held back, not leaked", got)
	}
	next := []byte("data: " + markupChunkJSON("<function=a><parameter=q>v<"+"/parameter><"+"/function><"+"/tool_call>") + "\n\n")
	cleanedPayload, calls = scrubMarkupChunk(st, sseDataPayload(next))
	if len(calls) != 1 || calls[0].Name != "a" {
		t.Fatalf("rescued %+v, want one call named a", calls)
	}
	if got := deltaContentOf(cleanedPayload); got != "" {
		t.Errorf("content = %q, want the block suppressed", got)
	}
}

// TestScrubMarkupChunkScrubsReasoningContent: the reasoning field leaks the
// same markup and reaches the client just the same, so the chunk scrubber
// must cover it too. The body scrubber already did.
func TestScrubMarkupChunkScrubsReasoningContent(t *testing.T) {
	st := newMarkupStreamState()
	leak := "thinking <tool_call>" + "<function=lookup>" + "<parameter=term>go<" + "/parameter><" + "/function><" + "/tool_call>" + " done"
	payload := `{"choices":[{"delta":{"content":"","reasoning_content":"` + leak + `"}}]}`
	cleaned, calls := scrubMarkupChunk(st, []byte(payload))
	if strings.Contains(string(cleaned), "<tool_call>") {
		t.Fatalf("rewritten payload still carries markup: %s", cleaned)
	}
	if strings.Contains(string(cleaned), "function=") {
		t.Fatalf("rewritten payload still carries a function tag: %s", cleaned)
	}
	if got := reasoningContentOf(cleaned); got != "thinking  done" {
		t.Errorf("reasoning_content = %q, want the markup gone", got)
	}
	if len(calls) != 1 || calls[0].Name != "lookup" {
		t.Fatalf("rescued %+v, want one call named lookup", calls)
	}
}

// TestScrubMarkupFieldsStayIndependent: a fragment the content field is
// holding back is resolved by the content field's next text, never by the
// reasoning field's. Sharing one buffer let reasoning text finish -- and
// drop -- a content field's partial tag.
func TestScrubMarkupFieldsStayIndependent(t *testing.T) {
	st := newMarkupStreamState()
	first := `{"choices":[{"delta":{"content":"a <to","reasoning_content":"mind <b>bold</b> text"}}]}`
	cleaned, _ := scrubMarkupChunk(st, []byte(first))
	if got := reasoningContentOf(cleaned); got != "mind <b>bold</b> text" {
		t.Errorf("reasoning_content = %q, want untouched prose (a held content fragment bled into it)", got)
	}
	if got := deltaContentOf(cleaned); got != "a " {
		t.Errorf("content = %q, want the partial tag held back", got)
	}
	second := `{"choices":[{"delta":{"content":"ol_call><function=a><parameter=q>v<` +
		`/parameter></function></tool_call>tail","reasoning_content":"more <i>reasoning</i>"}}]}`
	cleaned, calls := scrubMarkupChunk(st, []byte(second))
	if got := deltaContentOf(cleaned); got != "tail" {
		t.Errorf("content = %q, want the resolved block dropped and only the tail kept", got)
	}
	if len(calls) != 1 || calls[0].Name != "a" {
		t.Errorf("rescued %+v, want the call the held-back opener began", calls)
	}
	if got := reasoningContentOf(cleaned); got != "more <i>reasoning</i>" {
		t.Errorf("reasoning_content = %q, want untouched prose", got)
	}
}

// unpatchedLeakStream is a chat SSE stream whose content field carries leaked
// Hermes markup, split across chunks the way a provider streams it.
func unpatchedLeakStream() string {
	parts := []string{
		`{"choices":[{"delta":{"role":"assistant","content":"Sure "}}]}`,
		`{"choices":[{"delta":{"content":"<tool_call>"}}]}`,
		`{"choices":[{"delta":{"content":"<function=lookup>"}}]}`,
		`{"choices":[{"delta":{"content":"<parameter=term>go<"}}]}`,
		`{"choices":[{"delta":{"content":"/parameter>"}}]}`,
		`{"choices":[{"delta":{"content":"</function></tool_call> ok"}}]}`,
		`[DONE]`,
	}
	var b strings.Builder
	for _, part := range parts {
		b.WriteString("data: ")
		b.WriteString(part)
		b.WriteString("\n\n")
	}
	return b.String()
}

// TestStreamSSE_ScrubsLeakedMarkupWithoutAPatch: a model with no registered
// patch leaks the same markup into the content field, so the chat stream
// scrubber must run outside the model-patch branch. Its own comment said so;
// the code answered only for the patched ones.
//
// The scrubber is part of tool-call handling, so it runs only while
// -tool-calls is enabled: TestStreamSSE_ForwardsVerbatimWhenToolCallsDisabled
// pins the surface the disabled flag owes the client.
func TestStreamSSE_ScrubsLeakedMarkupWithoutAPatch(t *testing.T) {
	buf := &bytes.Buffer{}
	p := &Proxy{}
	p.SetToolCalls(true)
	_, tcs, _, err := p.streamSSE(&testFlusher{buf}, &testFlusher{buf},
		strings.NewReader(unpatchedLeakStream()), "vendor/plain-model:free", nil)
	if err != nil {
		t.Fatalf("streamSSE returned error: %v", err)
	}
	client := buf.String()
	for _, marker := range markersNeverLeakedToClient() {
		if strings.Contains(client, marker) {
			t.Errorf("client stream leaked %s:\n%s", marker, client)
		}
	}
	if !strings.Contains(client, `"name":"lookup"`) {
		t.Errorf("client stream missing the rescued call:\n%s", client)
	}
	if !strings.Contains(client, `"arguments":"{\"term\":\"go\"}"`) {
		t.Errorf("client stream missing the rescued arguments:\n%s", client)
	}
	if len(tcs) != 1 || tcs[0].Name() != "lookup" {
		t.Errorf("fallback accumulator = %+v, want one lookup call", tcs)
	}
}

// markersNeverLeakedToClient is the leaked-markup shape one scrubber pass
// must not let through, spelled without writing the markup out literal by
// literal (a literal in this file would itself read as markup).
func markersNeverLeakedToClient() []string {
	lt := string([]byte{'<'})
	gt := string([]byte{'>'})
	return []string{
		lt + "tool_call" + gt,
		lt + "function=",
		lt + "/function" + gt,
		lt + "/tool_call" + gt,
		lt + "parameter=",
	}
}

// TestStreamSSE_ForwardsVerbatimWhenToolCallsDisabled: tool-call handling is
// one feature behind -tool-calls. With it off the upstream stream must reach
// the client exactly as the model produced it: no synthesized call, no
// scrubbed markup, no patched field, and the one terminating sentinel the
// close still owes the client.
func TestStreamSSE_ForwardsVerbatimWhenToolCallsDisabled(t *testing.T) {
	for _, tc := range []struct {
		name  string
		model string
		body  string
	}{
		{"unpatched markup leak", "vendor/plain-model:free", unpatchedLeakStream()},
		{"patched model thinking block", "dots-studio/dots-3-note-preview:free", dotsThinkingLeakStream()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := &bytes.Buffer{}
			p := &Proxy{}
			p.SetToolCalls(false)
			_, tcs, _, err := p.streamSSE(&testFlusher{buf}, &testFlusher{buf},
				strings.NewReader(tc.body), tc.model, nil)
			if err != nil {
				t.Fatalf("streamSSE returned error: %v", err)
			}
			client := buf.String()
			// Every upstream event is forwarded, in order, and nothing is
			// invented: only the close's own sentinel is added.
			for _, line := range strings.Split(tc.body, "\n") {
				if line == "" || line == "data: [DONE]" {
					continue
				}
				if !strings.Contains(client, line) {
					t.Errorf("client stream dropped %s:\n%s", line, client)
				}
			}
			if !strings.HasSuffix(client, "data: [DONE]\n\n") {
				t.Errorf("client stream does not end on the single sentinel:\n%s", client)
			}
			if n := strings.Count(client, "[DONE]"); n != 1 {
				t.Errorf("client stream carries %d sentinels, want exactly one:\n%s", n, client)
			}
			if strings.Contains(client, `"name":"lookup"`) || strings.Contains(client, `"name":"bg_status"`) {
				t.Errorf("a disabled gateway synthesized a tool call:\n%s", client)
			}
			if len(tcs) != 0 {
				t.Errorf("fallback accumulator = %+v, want no tool calls", tcs)
			}
		})
	}
}

// dotsThinkingLeakStream is the reported dots-studio failure shape: a reply
// that is only a thinking block with the tool call trapped inside it, and an
// empty content message. Unpatched it is one uninterrupted upstream stream.
func dotsThinkingLeakStream() string {
	var b strings.Builder
	for _, reasoning := range []string{"thinking> <dots_function_call>\n", "_function_call>\n<invoke name=\"bg_status\">\n<parameter name=\"read\">true</parameter></invoke>\n</dots_function_call>"} {
		b.WriteString("data: ")
		b.WriteString(`{"id":"gen-1","object":"chat.completion.chunk","model":"dots-studio/dots-3-note-preview:free","choices":[{"index":0,"delta":{"content":"","reasoning":"` + reasoning + `"}}]}}

`)
	}
	return b.String()
}

// TestTranslateChatSSE_DeliversAHeldMarkupTailFragment: the Responses
// surface drops the same held fragment as the chat surface, so the tail
// flush must deliver it there too.
func TestTranslateChatSSE_DeliversAHeldMarkupTailFragment(t *testing.T) {
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"answer: 2 <\"}}]}\n\n" +
		"data: [DONE]\n\n"
	buf := &bytes.Buffer{}
	sw := newResponsesStreamWriter(buf, nopFlusher{}, "smart")
	acc, _, err := translateChatSSE(strings.NewReader(input), sw, "vendor/plain-model:free", true, nil)
	if err != nil {
		t.Fatalf("translateChatSSE returned error: %v", err)
	}
	if acc != "answer: 2 <" {
		t.Errorf("translated text = %q, want the held fragment delivered", acc)
	}
	// The Responses writer emits '<' raw (HTML escaping off, like the
	// span splices), so the fragment reaches the client in that spelling.
	if !strings.Contains(buf.String(), "answer: 2 <") {
		t.Errorf("client stream lost the held fragment:\n%s", buf.String())
	}
}

// clientContentOf concatenates the content deltas of a chat SSE stream, so
// a test can assert on the text the client assembles rather than on one
// event's payload.
func clientContentOf(payload string) string {
	var b strings.Builder
	for _, line := range strings.Split(payload, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		body := strings.TrimPrefix(line, "data: ")
		if body == "[DONE]" {
			continue
		}
		b.WriteString(deltaContentOf([]byte(body)))
	}
	return b.String()
}

// TestStreamSSE_DeliversAHeldMarkupTailFragment: the scrubber holds back a
// trailing fragment that could still have become a tag. No next delta
// resolves it, so the end-of-stream flush must hand it to the client: the
// answer arrived truncated while the fragment was dropped.
func TestStreamSSE_DeliversAHeldMarkupTailFragment(t *testing.T) {
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"answer: 2 <\"}}]}\n\n" +
		"data: [DONE]\n\n"
	for _, toolCalls := range []bool{true, false} {
		buf := &bytes.Buffer{}
		p := &Proxy{}
		p.SetToolCalls(toolCalls)
		acc, _, _, err := p.streamSSE(&testFlusher{buf}, &testFlusher{buf},
			strings.NewReader(input), "vendor/plain-model:free", nil)
		if err != nil {
			t.Fatalf("toolCalls=%v: streamSSE returned error: %v", toolCalls, err)
		}
		if got := clientContentOf(buf.String()); got != "answer: 2 <" {
			t.Errorf("toolCalls=%v: client content = %q, want the held fragment delivered", toolCalls, got)
		}
		if acc != "answer: 2 <" {
			t.Errorf("toolCalls=%v: fallback accumulator = %q, want the whole text", toolCalls, acc)
		}
	}
}

// TestScrubMarkupStreamPassesAStrayCloserThrough: a closer with nothing open
// closes nothing, so it is not markup the scrubber may remove. Deleting it
// left the opener it was written to close dangling in the client's view, and
// a client-side parser saw a broken tool call through a gateway that removed
// text the model had written.
func TestScrubMarkupStreamPassesAStrayCloserThrough(t *testing.T) {
	pc := "<" + "/parameter>"
	fnc := "<" + "/function>"
	tcc := "<" + "/tool_call>"
	for _, stray := range []string{pc, fnc, tcc} {
		st := newMarkupStreamState()
		text := "before " + stray + " after"
		got := st.scrubMarkupStream(text)
		if got != text {
			t.Errorf("scrubMarkupStream(%q) = %q, want the stray closer untouched", text, got)
		}
		if calls := st.takeCalls(); calls != nil {
			t.Errorf("rescued %+v from a stray closer, want none", calls)
		}
	}
}

// TestScrubMarkupStreamRestoresABlockThatIsNotACall: a complete block that
// names no function is prose the client is owed, not a tool call. Its text
// goes back verbatim instead of vanishing into the scrubber.
func TestScrubMarkupStreamRestoresABlockThatIsNotACall(t *testing.T) {
	tcc := "<" + "/tool_call>"
	block := "<tool_call>" + "<parameter=q>value<" + "/parameter>" + tcc
	st := newMarkupStreamState()
	text := "before " + block + " after"
	got := st.scrubMarkupStream(text)
	if got != text {
		t.Errorf("scrubMarkupStream = %q, want the block restored verbatim", got)
	}
	if calls := st.takeCalls(); calls != nil {
		t.Errorf("rescued %+v from a call-less block, want none", calls)
	}
}

// TestScrubMarkupBodyRestoresWhatItDidNotRescue: the completed-response path
// keeps the same contract: text it cannot turn into a call is left alone, and
// the body is byte-identical when nothing was rescued.
func TestScrubMarkupBodyRestoresWhatItDidNotRescue(t *testing.T) {
	tcc := "<" + "/tool_call>"
	block := "<tool_call>" + "<parameter=q>value<" + "/parameter>" + tcc
	body := []byte(`{"choices":[{"message":{"role":"assistant","content":"a ` + block + ` b"}}]}`)
	cleaned, calls := ScrubMarkupBody(body)
	if calls != nil {
		t.Errorf("rescued %+v from a call-less block, want none", calls)
	}
	if !bytes.Equal(cleaned, body) {
		t.Errorf("body rewritten to %s, want the original bytes", cleaned)
	}
}

// TestScrubMarkupStreamStillRescuesAParseableBlock: the fix above must not
// cost the rescue. A complete block that names a function and carries
// parameters is still converted into a real tool call and dropped.
func TestScrubMarkupStreamStillRescuesAParseableBlock(t *testing.T) {
	tcc := "<" + "/tool_call>"
	pc := "<" + "/parameter>"
	fnc := "<" + "/function>"
	block := "<tool_call>" + "<function=get_weather>" + "<parameter=city>Berlin" + pc + fnc + tcc
	st := newMarkupStreamState()
	text := "before " + block + " after"
	got := st.scrubMarkupStream(text)
	if got != "before  after" {
		t.Errorf("content = %q, want the rescued block gone", got)
	}
	calls := st.takeCalls()
	if len(calls) != 1 || calls[0].Name != "get_weather" {
		t.Fatalf("rescued %+v, want one call named get_weather", calls)
	}
	if !strings.Contains(calls[0].Arguments, `"city":"Berlin"`) {
		t.Errorf("arguments = %s, want the city parameter", calls[0].Arguments)
	}
}

// TestScrubMarkupStreamClosesOnTheOpenersCloser: the vocabulary nests, so the
// block ends at the closer that matches its opener -- an inner parameter or
// function closer is block text, not the end. Closing on the first closer to
// arrive truncated the parse at the parameter tag and left the opener's own
// closer behind as stray text, which is the leaked tag the client saw.
func TestScrubMarkupStreamClosesOnTheOpenersCloser(t *testing.T) {
	pc := "<" + "/parameter>"
	fnc := "<" + "/function>"
	tcc := "<" + "/tool_call>"
	block := "<tool_call>" + "<function=get_weather>" + "<parameter=city>Berlin" + pc + fnc + tcc
	st := newMarkupStreamState()
	text := "before " + block + " after"
	got := st.scrubMarkupStream(text)
	if got != "before  after" {
		t.Errorf("content = %q, want the whole block dropped, no stray tags", got)
	}
	calls := st.takeCalls()
	if len(calls) != 1 || calls[0].Name != "get_weather" {
		t.Fatalf("rescued %+v, want one call named get_weather", calls)
	}
	if !strings.Contains(calls[0].Arguments, `"city":"Berlin"`) {
		t.Errorf("arguments = %s, want the city parameter", calls[0].Arguments)
	}
	// The tail is empty: nothing was left hanging for the flush to find.
	tail := st.scrubMarkupTail()
	if tail.content != "" {
		t.Errorf("tail content = %q, want nothing held back", tail.content)
	}
}

// TestScrubMarkupStreamRescuesAnAttributeBearingInvoke: dots-style invoke
// markup (<invoke name="..."><parameter name="...">...</parameter></invoke>)
// reaching the plain content field used to leak through whole: no opener in
// the vocabulary matched an attribute-bearing invoke tag, so the tag -- and
// the call inside it -- reached the client as ordinary text.
func TestScrubMarkupStreamRescuesAnAttributeBearingInvoke(t *testing.T) {
	ic := "<" + "/invoke>"
	pc := "<" + "/parameter>"
	cases := []struct{ name, block, wantName, wantArg string }{
		{"quoted name", `<invoke name="background"><parameter name="task">sleep` + pc + ic, "background", `"task":"sleep"`},
		{"bare name", `<invoke name=background><parameter=task>sleep` + pc + ic, "background", `"task":"sleep"`},
		{"parameterless", `<invoke name="list_files">` + ic, "list_files", "{}"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := newMarkupStreamState()
			got := st.scrubMarkupStream("before " + tc.block + " after")
			if got != "before  after" {
				t.Errorf("content = %q, want the invoke block gone", got)
			}
			calls := st.takeCalls()
			if len(calls) != 1 || calls[0].Name != tc.wantName {
				t.Fatalf("rescued %+v, want one call named %s", calls, tc.wantName)
			}
			if !strings.Contains(calls[0].Arguments, tc.wantArg) {
				t.Errorf("arguments = %s, want %s", calls[0].Arguments, tc.wantArg)
			}
		})
	}
}

// TestScrubMarkupStreamHoldsAnAttributeBearingInvokeAcrossChunks: a delta
// ending inside the invoke opener must be held back until the rest of the
// tag arrives, or its opening characters leak to the client.
func TestScrubMarkupStreamHoldsAnAttributeBearingInvokeAcrossChunks(t *testing.T) {
	ic := "<" + "/invoke>"
	pc := "<" + "/parameter>"
	st := newMarkupStreamState()
	if got := st.scrubMarkupStream("run <invoke na"); got != "run " {
		t.Errorf("first delta = %q, want only the settled text", got)
	}
	rest := `me="background"><parameter name="read">true` + pc + ic + " done"
	if got := st.scrubMarkupStream(rest); got != " done" {
		t.Errorf("second delta = %q, want only the prose after the block", got)
	}
	calls := st.takeCalls()
	if len(calls) != 1 || calls[0].Name != "background" {
		t.Fatalf("rescued %+v, want one call named background", calls)
	}
	if !strings.Contains(calls[0].Arguments, `"read":"true"`) {
		t.Errorf("arguments = %s, want the read parameter", calls[0].Arguments)
	}
}

// TestScrubMarkupBodyRescuesAnAttributeBearingInvoke: the completed-response
// path rescues the same invoke shape and re-emits it on the message.
func TestScrubMarkupBodyRescuesAnAttributeBearingInvoke(t *testing.T) {
	ic := "<" + "/invoke>"
	pc := "<" + "/parameter>"
	leak := "checking " + `<invoke name="bg_status"><parameter name="read">true` + pc + ic + " now"
	body := []byte(`{"choices":[{"message":{"role":"assistant","content":` + strconv.Quote(leak) + `}}]}`)
	cleaned, calls := ScrubMarkupBody(body)
	if len(calls) != 1 || calls[0].Name != "bg_status" {
		t.Fatalf("rescued %+v, want one call named bg_status", calls)
	}
	content, toolCalls := messageOf(cleaned)
	if content != "checking  now" {
		t.Errorf("content = %q, want the invoke block gone", content)
	}
	if len(toolCalls) != 1 {
		t.Fatalf("message carries %d tool_calls, want 1", len(toolCalls))
	}
	fn, _ := toolCalls[0]["function"].(map[string]any)
	if fn == nil || fn["name"] != "bg_status" {
		t.Fatalf("tool call = %v, want bg_status", toolCalls[0])
	}
}
