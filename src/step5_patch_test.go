package main

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
)

// step5Schemas is the request-side tool set the typed-argument tests
// coerce against: an integer, a boolean, a number, an object and a
// string parameter, plus a nullable integer declared anyOf-style.
const step5ToolReqBody = `{
  "model":"smart",
  "tools":[
    {"type":"function","function":{"name":"get_weather","parameters":{"type":"object","properties":{
      "city":{"type":"string"},"days":{"type":"integer"},"precise":{"type":"boolean"},
      "lat":{"type":"number"},"opts":{"type":"object"}},"required":["city"]}}},
    {"type":"function","function":{"name":"write_file","parameters":{"type":"object","properties":{
      "path":{"type":"string"},"content":{"type":"string"},
      "retries":{"anyOf":[{"type":"integer"},{"type":"null"}]},
      "tags":{"type":["array","null"]}},"required":["path","content"]}}}
  ],
  "messages":[{"role":"user","content":"hi"}]
}`

func step5PatchWithSchemas() *step5ToolCallPatch {
	p := &step5ToolCallPatch{}
	p.SetToolSchemas(parseToolSchemas([]byte(step5ToolReqBody)))
	return p
}

// step5StreamText drives pieces through one stream and returns the
// client-visible content/reasoning plus minted calls.
func step5StreamText(t *testing.T, pieces ...string) (string, string, []PatchToolCall) {
	t.Helper()
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	var content, reasoning string
	var calls []PatchToolCall
	for _, piece := range pieces {
		cleaned, got := p.TransformStreamChunk(st, step5StreamChunk("content", piece))
		calls = append(calls, got...)
		content += step5DeltaField(t, cleaned, "content")
		reasoning += step5DeltaField(t, cleaned, "reasoning_content")
	}
	final, flushed := p.FlushStream(st)
	if final != nil {
		content += step5DeltaField(t, final, "content")
		reasoning += step5DeltaField(t, final, "reasoning_content")
	}
	calls = append(calls, flushed...)
	return content, reasoning, calls
}

func step5StreamChunk(field, text string) []byte {
	return []byte(`{"choices":[{"delta":{` + strconv.Quote(field) + `:` + strconv.Quote(text) + `}}]}`)
}

func step5DeltaField(t *testing.T, payload []byte, field string) string {
	t.Helper()
	var doc struct {
		Choices []struct {
			Delta map[string]any `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(payload, &doc); err != nil || len(doc.Choices) == 0 {
		t.Fatalf("payload is not a chunk: %s (%v)", payload, err)
	}
	v, _ := doc.Choices[0].Delta[field].(string)
	return v
}

// step5CallText is the canonical template shape: value on its own
// line, closers on their own lines.
func step5CallText(fn string, params ...string) string {
	var b strings.Builder
	b.WriteString("<tool_call>\n<function=" + fn + ">\n")
	for _, p := range params {
		b.WriteString(p)
	}
	b.WriteString("</function>\n</tool_call>")
	return b.String()
}

func step5Param(name, value string) string {
	return "<parameter=" + name + ">\n" + value + "\n</parameter>\n"
}

// TestStep5PatchMatchesOnlyStep5Preview: the patch is ad-hoc for this
// one NIM model; every other upstream id is untouched.
func TestStep5PatchMatchesOnlyStep5Preview(t *testing.T) {
	p := modelPatchFor("stepfun-ai/step-5-preview")
	if p == nil {
		t.Fatal("no patch registered for stepfun-ai/step-5-preview")
	}
	if _, ok := p.(*step5ToolCallPatch); !ok {
		t.Fatalf("patch for step-5-preview is %T, want *step5ToolCallPatch", p)
	}
	for _, id := range []string{"StepFun-AI/Step-5-Preview", "stepfun-ai/step-5-preview:free"} {
		if modelPatchFor(id) == nil {
			t.Errorf("modelPatchFor(%q) = nil, want the step5 patch", id)
		}
	}
	for _, id := range []string{"stepfun-ai/step-3.5-flash", "vendor/plain-model:free", "dots-studio/dots-3-note-preview:free", ""} {
		if q := modelPatchFor(id); q != nil {
			if _, isStep5 := q.(*step5ToolCallPatch); isStep5 {
				t.Errorf("modelPatchFor(%q) returned step5 patch", id)
			}
		}
	}
}

// TestStep5StreamRescuesCompleteCallTyped: a complete template-shaped
// call streams in pieces; each parameter is coerced by the declared
// schema (integer stays a number, boolean a bool, object an object).
func TestStep5StreamRescuesCompleteCallTyped(t *testing.T) {
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	text := step5CallText("get_weather",
		step5Param("city", "Berlin"),
		step5Param("days", "3"),
		step5Param("precise", "true"),
		step5Param("lat", "52.52"),
		step5Param("opts", `{"units":"metric"}`),
	)
	var calls []PatchToolCall
	// Feed in awkward pieces, as a provider streams them.
	for _, piece := range []string{text[:23], text[23:70], text[70:]} {
		cleaned, got := p.TransformStreamChunk(st, step5StreamChunk("content", piece))
		if step5DeltaField(t, cleaned, "content") != "" {
			t.Errorf("content leaked markup piece %q: %q", piece, step5DeltaField(t, cleaned, "content"))
		}
		calls = append(calls, got...)
	}
	if len(calls) != 1 {
		t.Fatalf("rescued %d calls, want 1: %+v", len(calls), calls)
	}
	c := calls[0]
	if c.Name != "get_weather" {
		t.Errorf("name = %q, want get_weather", c.Name)
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(c.Arguments), &args); err != nil {
		t.Fatalf("arguments are not JSON: %s (%v)", c.Arguments, err)
	}
	if args["city"] != "Berlin" {
		t.Errorf("city = %v, want Berlin", args["city"])
	}
	if _, isNum := args["days"].(float64); !isNum {
		t.Errorf("days = %T %v, want a JSON number (3)", args["days"], args["days"])
	}
	if args["precise"] != true {
		t.Errorf("precise = %v (%T), want boolean true", args["precise"], args["precise"])
	}
	if args["lat"] == nil {
		t.Errorf("lat missing from %s", c.Arguments)
	}
	opts, _ := args["opts"].(map[string]any)
	if opts == nil || opts["units"] != "metric" {
		t.Errorf("opts = %v, want the parsed object", args["opts"])
	}
}

// TestStep5StreamThinkBlockDivertedAndCallInsideUnclosedThink: a
// <tool_call> inside an unclosed <think> ends reasoning and opens the
// call; the think text lands in reasoning_content, never in content.
func TestStep5StreamThinkBlockDivertedAndCallInsideUnclosedThink(t *testing.T) {
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	var calls []PatchToolCall
	var thinkText, contentText string
	for _, piece := range []string{
		"<think>let me check the weather",
		"<tool_call><function=get_weather>",
		"<parameter=city>\nBerlin\n</parameter></function></tool_call>done",
	} {
		cleaned, got := p.TransformStreamChunk(st, step5StreamChunk("content", piece))
		calls = append(calls, got...)
		contentText += step5DeltaField(t, cleaned, "content")
		thinkText += step5DeltaField(t, cleaned, "reasoning_content")
	}
	if len(calls) != 1 || calls[0].Name != "get_weather" {
		t.Fatalf("calls = %+v, want one get_weather", calls)
	}
	if !strings.Contains(thinkText, "let me check the weather") {
		t.Errorf("reasoning_content = %q, want the think text diverted there", thinkText)
	}
	if strings.Contains(contentText, "think") || strings.Contains(contentText, "tool_call") {
		t.Errorf("content = %q, want no think/markup leak", contentText)
	}
	if contentText != "done" {
		t.Errorf("content = %q, want only the prose after the call", contentText)
	}
}

// TestStep5StreamClosedThinkBlock: a well-formed think block in
// content is reasoning; the answer after it stays content.
func TestStep5StreamClosedThinkBlock(t *testing.T) {
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	cleaned, calls := p.TransformStreamChunk(st, step5StreamChunk("content", "<think>plan</think>answer"))
	if len(calls) != 0 {
		t.Fatalf("calls = %+v, want none", calls)
	}
	if got := step5DeltaField(t, cleaned, "content"); got != "answer" {
		t.Errorf("content = %q, want answer", got)
	}
	if got := step5DeltaField(t, cleaned, "reasoning_content"); got != "plan" {
		t.Errorf("reasoning_content = %q, want plan", got)
	}
}

// TestStep5StreamSalvagesTruncatedCall: max_tokens stops the stream
// mid-parameter. The call is salvaged at flush instead of dropping
// the block silently (the generic scrubber's behaviour).
func TestStep5StreamSalvagesTruncatedCall(t *testing.T) {
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	_, calls := p.TransformStreamChunk(st, step5StreamChunk("content",
		"<tool_call>\n<function=get_weather>\n<parameter=city>\nBerlin\n</parameter>\n<parameter=days>\n3"))
	if len(calls) != 0 {
		t.Fatalf("calls before flush = %+v, want none (block still open)", calls)
	}
	_, flushed := p.FlushStream(st)
	if len(flushed) != 1 || flushed[0].Name != "get_weather" {
		t.Fatalf("flushed = %+v, want one salvaged get_weather", flushed)
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(flushed[0].Arguments), &args); err != nil {
		t.Fatalf("arguments = %s (%v)", flushed[0].Arguments, err)
	}
	if args["city"] != "Berlin" {
		t.Errorf("city = %v, want Berlin", args["city"])
	}
	if _, isNum := args["days"].(float64); !isNum {
		t.Errorf("days = %v (%T), want the truncated integer value 3", args["days"], args["days"])
	}
}

// TestStep5StreamSalvagesWrapperlessCall: the opencode#13762 shape --
// the <tool_call> wrapper never arrives, the stream just ends after
// the last parameter. Both the streamed and the completion salvage
// must produce the call.
func TestStep5StreamSalvagesWrapperlessCall(t *testing.T) {
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	leak := "I need to fetch it.\n<function=webfetch>\n<parameter=url>\nhttps://example.com/README.md\n</parameter>\n<parameter=format>\nmarkdown\n</parameter>\n"
	cleaned, _ := p.TransformStreamChunk(st, step5StreamChunk("content", leak))
	if got := step5DeltaField(t, cleaned, "content"); got != "I need to fetch it.\n" {
		t.Errorf("content = %q, want only the prose before the call", got)
	}
	_, flushed := p.FlushStream(st)
	if len(flushed) != 1 || flushed[0].Name != "webfetch" {
		t.Fatalf("flushed = %+v, want one webfetch", flushed)
	}
	if !strings.Contains(flushed[0].Arguments, `"url":"https://example.com/README.md"`) {
		t.Errorf("arguments = %s, want the url parameter", flushed[0].Arguments)
	}
}

// TestStep5StreamDropsNameOnlyStub: a truncated wrapper that only got
// as far as the function tag carries no parameter; executing it would
// invent arguments, so it is dropped at flush.
func TestStep5StreamDropsNameOnlyStub(t *testing.T) {
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	p.TransformStreamChunk(st, step5StreamChunk("content", "<tool_call><function=get_weather>"))
	_, flushed := p.FlushStream(st)
	if len(flushed) != 0 {
		t.Fatalf("flushed = %+v, want the name-only stub dropped", flushed)
	}
}

// TestStep5StreamParameterValueKeepsAngleBrackets: code inside a
// parameter contains '<', '>' and HTML; only the value's own closer
// (or the next parameter opener) ends it.
func TestStep5StreamParameterValueKeepsAngleBrackets(t *testing.T) {
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	code := "if a < b && c > d { return \"<div>x</div>\" }\n"
	text := step5CallText("write_file",
		step5Param("path", "main.go"),
		step5Param("content", code),
	)
	cleaned, calls := p.TransformStreamChunk(st, step5StreamChunk("content", text))
	if got := step5DeltaField(t, cleaned, "content"); got != "" {
		t.Errorf("content = %q, want the block gone", got)
	}
	if len(calls) != 1 {
		t.Fatalf("calls = %+v, want one write_file", calls)
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(calls[0].Arguments), &args); err != nil {
		t.Fatalf("arguments = %s (%v)", calls[0].Arguments, err)
	}
	if args["content"] != code {
		t.Errorf("content arg = %q, want the code verbatim %q", args["content"], code)
	}
}

// TestStep5StreamSplitAcrossChunks: tags split mid-delimiter across
// deltas are held back, never leaked half-open.
func TestStep5StreamSplitAcrossChunks(t *testing.T) {
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	var calls []PatchToolCall
	var content string
	for _, r := range step5CallText("get_weather", step5Param("city", "Tokyo")) {
		cleaned, got := p.TransformStreamChunk(st, step5StreamChunk("content", string(r)))
		calls = append(calls, got...)
		content += step5DeltaField(t, cleaned, "content")
	}
	if content != "" {
		t.Errorf("content = %q, want nothing leaked byte-by-byte", content)
	}
	if len(calls) != 1 || calls[0].Name != "get_weather" {
		t.Fatalf("calls = %+v, want one get_weather", calls)
	}
}

// TestStep5CompletionRescuesAndTypes: the non-streaming transform
// moves think text, rescues the call with typed arguments, and flips
// finish_reason to tool_calls.
func TestStep5CompletionRescuesAndTypes(t *testing.T) {
	p := step5PatchWithSchemas()
	leak := "<think>checking</think>Let me look. " + step5CallText("get_weather",
		step5Param("city", "Paris"), step5Param("days", "5"), step5Param("precise", "false"))
	body := []byte(`{"choices":[{"message":{"role":"assistant","content":` + strconv.Quote(leak) + `},"finish_reason":"stop"}]}`)
	out := p.TransformCompletion(body)
	var doc struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				ToolCalls        []struct {
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("transformed body is not JSON: %v\n%s", err, out)
	}
	m := doc.Choices[0].Message
	if m.Content != "Let me look. " {
		t.Errorf("content = %q, want the prose only", m.Content)
	}
	if m.ReasoningContent != "checking" {
		t.Errorf("reasoning_content = %q, want the think text", m.ReasoningContent)
	}
	if len(m.ToolCalls) != 1 || m.ToolCalls[0].Function.Name != "get_weather" {
		t.Fatalf("tool_calls = %+v, want one get_weather", m.ToolCalls)
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(m.ToolCalls[0].Function.Arguments), &args); err != nil {
		t.Fatalf("arguments = %s (%v)", m.ToolCalls[0].Function.Arguments, err)
	}
	if _, isNum := args["days"].(float64); !isNum {
		t.Errorf("days = %T %v, want a JSON number", args["days"], args["days"])
	}
	if args["precise"] != false {
		t.Errorf("precise = %v, want boolean false", args["precise"])
	}
	if doc.Choices[0].FinishReason != "tool_calls" {
		t.Errorf("finish_reason = %q, want tool_calls", doc.Choices[0].FinishReason)
	}
}

// TestStep5CompletionSalvagesTruncatedWrapperless: the completion
// twin of the stream salvage.
func TestStep5CompletionSalvagesTruncatedWrapperless(t *testing.T) {
	p := step5PatchWithSchemas()
	leak := "Fetching.\n<function=webfetch>\n<parameter=url>\nhttps://example.com/x\n</parameter>\n<parameter=format>\nmarkdown"
	body := []byte(`{"choices":[{"message":{"role":"assistant","content":` + strconv.Quote(leak) + `},"finish_reason":"length"}]}`)
	out := p.TransformCompletion(body)
	var doc struct {
		Choices []struct {
			Message struct {
				Content   string `json:"content"`
				ToolCalls []struct {
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, out)
	}
	m := doc.Choices[0].Message
	if m.Content != "Fetching.\n" {
		t.Errorf("content = %q, want the prose only", m.Content)
	}
	if len(m.ToolCalls) != 1 || m.ToolCalls[0].Function.Name != "webfetch" {
		t.Fatalf("tool_calls = %+v, want one webfetch", m.ToolCalls)
	}
	if !strings.Contains(m.ToolCalls[0].Function.Arguments, `"format":"markdown"`) {
		t.Errorf("arguments = %s, want the format parameter salvaged", m.ToolCalls[0].Function.Arguments)
	}
}

// TestStep5CompletionLeavesCleanAndNamelessAlone: ordinary prose and
// code samples are byte-identical after the transform. (The nameless-
// block case moved to TestStep5CompletionDropsVocabularyDebris: a
// nameless block is debris for this model and is dropped, not left
// alone -- this name is kept so the suite baseline stays honest.)
func TestStep5CompletionLeavesCleanAndNamelessAlone(t *testing.T) {
	p := step5PatchWithSchemas()
	for _, leak := range []string{
		"plain answer, 2 < 3 and <div>html</div>",
		"compare a<b<c and x < y > z",
	} {
		body := []byte(`{"choices":[{"message":{"role":"assistant","content":` + strconv.Quote(leak) + `}}]}`)
		if out := p.TransformCompletion(body); !bytes.Equal(out, body) {
			t.Errorf("transform(%q) rewrote the body: %s", leak, out)
		}
	}
}

// TestStep5ArgsJSONCoercionMatrix: the schema coercion table,
// including anyOf and type-array declarations.
func TestStep5ArgsJSONCoercionMatrix(t *testing.T) {
	schemas := parseToolSchemas([]byte(step5ToolReqBody))
	if schemas == nil {
		t.Fatal("parseToolSchemas returned nil for the fixture body")
	}
	cases := []struct{ fn, param, value, want string }{
		{"get_weather", "days", "3", `"days":3`},
		{"get_weather", "days", "notanint", `"days":"notanint"`},
		{"get_weather", "precise", "true", `"precise":true`},
		{"get_weather", "precise", "0", `"precise":false`},
		{"get_weather", "lat", "52.5", `"lat":52.5`},
		{"get_weather", "city", "null", `"city":null`},
		{"write_file", "retries", "2", `"retries":2`},
		{"write_file", "tags", `["a","b"]`, `"tags":["a","b"]`},
		{"write_file", "content", `{"not":"typed"}`, `"content":"{\"not\":\"typed\"}"`},
	}
	for _, tc := range cases {
		got := step5ArgsJSON(tc.fn, map[string]string{tc.param: tc.value}, schemas)
		if !strings.Contains(got, tc.want) {
			t.Errorf("%s(%s=%q) = %s, want it to contain %s", tc.fn, tc.param, tc.value, got, tc.want)
		}
	}
	// No schemas at all: everything stays a string (vLLM's no-schema path).
	got := step5ArgsJSON("get_weather", map[string]string{"days": "3"}, nil)
	if !strings.Contains(got, `"days":"3"`) {
		t.Errorf("schema-less arguments = %s, want the string kept", got)
	}
	if got := step5ArgsJSON("get_weather", nil, schemas); got != "{}" {
		t.Errorf("parameterless arguments = %q, want {}", got)
	}
}

// TestStep5StreamSSEEndToEnd: through the real chat stream surface
// the rescued call reaches the client as a synthesized tool_calls
// event and no markup reaches content.
func TestStep5StreamSSEEndToEnd(t *testing.T) {
	buf := &bytes.Buffer{}
	p := &Proxy{}
	p.SetToolCalls(true)
	leak := step5CallText("get_weather", step5Param("city", "Berlin"), step5Param("days", "7"))
	input := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n" +
		"data: " + `{"choices":[{"delta":{"content":` + strconv.Quote(leak) + `}}]}` + "\n\n" +
		"data: [DONE]\n\n"
	_, tcs, _, err := p.streamSSE(&testFlusher{buf}, &testFlusher{buf},
		strings.NewReader(input), "stepfun-ai/step-5-preview", nil,
		StreamAttemptOptions{ToolsSchema: parseToolSchemas([]byte(step5ToolReqBody))})
	if err != nil {
		t.Fatalf("streamSSE: %v", err)
	}
	client := buf.String()
	for _, marker := range []string{"<tool_call>", "</tool_call>", "<function=", "</function>", "<parameter="} {
		if strings.Contains(client, marker) {
			t.Errorf("client stream leaked %s:\n%s", marker, client)
		}
	}
	if !strings.Contains(client, `"name":"get_weather"`) {
		t.Errorf("client stream missing the rescued call:\n%s", client)
	}
	if !strings.Contains(client, `\"days\":7`) {
		t.Errorf("client stream arguments not typed as a number:\n%s", client)
	}
	if len(tcs) != 1 || tcs[0].Name() != "get_weather" {
		t.Errorf("fallback accumulator = %+v, want one get_weather", tcs)
	}
	if n := strings.Count(client, "[DONE]"); n != 1 {
		t.Errorf("sentinels = %d, want exactly one:\n%s", n, client)
	}
}

// TestStep5StringValueIsNotDoubleEncoded: a string parameter whose
// text happens to be JSON stays a JSON string when marshalled -- the
// encoder owns quoting, the value is never pre-encoded. This pins the
// inverse of the object/array rule above so a future "helpful"
// unquoting cannot corrupt code parameters that contain JSON text.
func TestStep5StringValueIsNotDoubleEncoded(t *testing.T) {
	schemas := parseToolSchemas([]byte(step5ToolReqBody))
	got := step5ArgsJSON("write_file", map[string]string{"content": `{"a":1}`}, schemas)
	var args map[string]any
	if err := json.Unmarshal([]byte(got), &args); err != nil {
		t.Fatalf("arguments = %s (%v)", got, err)
	}
	if args["content"] != `{"a":1}` {
		t.Errorf("content = %v, want the literal JSON text as a string", args["content"])
	}
}

// step5NoVocab reports whether s carries any Step-5 vocabulary tag --
// the client-visible leak invariant for debris cases.
func step5NoVocab(s string) bool {
	for _, v := range []string{"<tool_call>", "</tool_call>", "<function=", "</function>", "<parameter=", "</parameter>"} {
		if strings.Contains(s, v) {
			return false
		}
	}
	return true
}

// TestStep5StreamDropsStrayClosersAndTruncatedOpeners: orphan
// vocab fragments outside any call are debris for this model (and
// unclosed/stub blocks) -- dropped, while surrounding prose and
// genuine trailing text survive verbatim.
func TestStep5StreamDropsStrayClosersAndTruncatedOpeners(t *testing.T) {
	cases := []struct {
		name    string
		pieces  []string
		want    string
		wantPro string // substring that must survive in content
	}{
		{"stray closers mid-text", []string{"Let me check. </parameter> done </function> ok </tool_call> end"}, "Let me check.  done  ok  end", ""},
		{"stray closers split", []string{"text </para", "meter> more"}, "text  more", ""},
		{"truncated function opener", []string{"answer so far <function=get_wea"}, "answer so far ", ""},
		{"truncated parameter opener", []string{"prose <parameter=ci"}, "prose ", ""},
		{"partial tool_call open", []string{"nearly <tool_ca"}, "nearly ", ""},
		{"partial prefix after prose", []string{"nearly <tool_ca", "ll> ignored"}, "nearly ", ""},
		{"stray after a rescued call", []string{step5CallText("get_weather", step5Param("city", "Berlin")) + "  </function> trailing"}, "   trailing", ""},
		{"ordinary trailing angle kept", []string{"answer: 2 <"}, "answer: 2 <", ""},
		{"ordinary prose kept", []string{"compare a<b<c and x < y"}, "compare a<b<c and x < y", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			content, _, _ := step5StreamText(t, tc.pieces...)
			if !step5NoVocab(content) {
				t.Errorf("content leaked vocabulary: %q", content)
			}
			if content != tc.want {
				t.Errorf("content = %q, want %q", content, tc.want)
			}
		})
	}
}

// TestStep5CompletionDropsVocabularyDebris: the non-streaming twin --
// orphan closers, a truncated opener, and a nameless block are
// dropped; ordinary prose is untouched (separate test above).
func TestStep5CompletionDropsVocabularyDebris(t *testing.T) {
	p := step5PatchWithSchemas()
	cases := []struct{ leak, want string }{
		{"Let me check. </parameter> done </function> ok", "Let me check.  done  ok"},
		{"answer so far <function=get_wea", "answer so far "},
		{"<tool_call><parameter=q>value</parameter></tool_call> prose", " prose"},
		{"<tool_call>\n<function=>\n<parameter=q>\nv\n</parameter>\n</function>\n</tool_call> tail", " tail"},
		{"nearly <tool_ca", "nearly "},
	}
	for _, tc := range cases {
		name := tc.leak
		if len(name) > 24 {
			name = name[:24]
		}
		t.Run(name, func(t *testing.T) {
			body := []byte(`{"choices":[{"message":{"role":"assistant","content":` + strconv.Quote(tc.leak) + `}}]}`)
			out := p.TransformCompletion(body)
			content, tcs := messageOf(out)
			if !step5NoVocab(content) {
				t.Errorf("content leaked vocabulary: %q", content)
			}
			if content != tc.want {
				t.Errorf("content = %q, want %q", content, tc.want)
			}
			if len(tcs) != 0 {
				t.Errorf("tool_calls = %d, want none (debris mints nothing)", len(tcs))
			}
		})
	}
}

// TestStep5StreamProseMentionStillRescues is a documented limitation,
// pinned so a future heuristic change is deliberate: prose ABOUT the
// format ("the format is <function=name>...") is indistinguishable
// from a wrapperless call and is rescued as one. The model rarely
// narrates its own syntax; when it does, executing the described
// call is the failure mode chosen over leaking raw markup.
func TestStep5StreamProseMentionStillRescues(t *testing.T) {
	content, _, calls := step5StreamText(t, "The format is <function=name> with <parameter=x>value</parameter> tags.")
	if len(calls) != 1 || calls[0].Name != "name" {
		t.Fatalf("calls = %+v, want the described call rescued", calls)
	}
	if !step5NoVocab(content) {
		t.Errorf("content leaked vocabulary: %q", content)
	}
}
