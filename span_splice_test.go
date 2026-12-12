package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// spanSpliceChunk decodes a chunk payload into the generic shape both
// the span path and the map oracle produce.
func spanSpliceChunk(t *testing.T, payload []byte) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(payload, &doc); err != nil {
		t.Fatalf("payload is not JSON: %s (%v)", payload, err)
	}
	return doc
}

// TestSSEFramingMatchesPayloadOracle pins sseFraming (the one-walk
// framing processEvent now derives its payload from) to sseDataPayload
// over the shapes the framing walk meets: extra lines, leading and
// trailing whitespace, wide colon gaps, CRLF, unicode edge bytes, no
// data line, and a data line whose payload is empty.
func TestSSEFramingMatchesPayloadOracle(t *testing.T) {
	cases := []string{
		"data: {\"choices\":[]}\n\n",
		"id: 9\ndata: {\"choices\":[]}\n\n",
		"  data: {\"choices\":[]}\n\n",
		"\tdata:  {\"choices\":[]} \n\n",
		"data:\t{\"choices\":[]}\r\n\r\n",
		"data: {\"choices\":[]} \n",
		"data: \n\n",
		"data:\n\n",
		"data: {\"x\":\"é\"}\n\n",
		"data: \u00a0{\"x\":1}\n\n",
		"data: {\"x\":1}\u00a0\n\n",
		"event: message\ndata: [DONE]\n\n",
		"data: first\ndata: second\n\n",
		"nope\n\n",
		"  {\"choices\":[]}  \n\n",
		"",
		"\n",
		"   \n\n",
		"data: {\"a\":1}",
		"data:{\"a\":1}\n",
	}
	for _, tc := range cases {
		raw := []byte(tc)
		want := sseDataPayload(raw)
		got, ds, de, _, _, _, ok := sseFraming(raw)
		if !bytes.Equal(got, want) {
			t.Errorf("sseFraming(%q) payload = %q, sseDataPayload = %q", tc, got, want)
		}
		if ok && !bytes.Equal(raw[ds:de], want) {
			t.Errorf("sseFraming(%q) span = %q, sseDataPayload = %q", tc, raw[ds:de], want)
		}
		if !ok && !bytes.Equal(got, want) {
			t.Errorf("sseFraming(%q) fallback = %q, sseDataPayload = %q", tc, got, want)
		}
	}
}

// deltaOf returns choices[0].delta (or delta.message) as a map.
func deltaOf(t *testing.T, payload []byte) map[string]any {
	t.Helper()
	doc := spanSpliceChunk(t, payload)
	choices, _ := doc["choices"].([]any)
	if len(choices) == 0 {
		t.Fatalf("no choices in %s", payload)
	}
	choice, _ := choices[0].(map[string]any)
	delta, _ := choice["delta"].(map[string]any)
	if delta == nil {
		t.Fatalf("no delta object in %s", payload)
	}
	if msg, ok := delta["message"].(map[string]any); ok {
		return msg
	}
	return delta
}

// TestScrubMarkupChunkSpanMatchesDecode: the span splice must produce
// the same decoded payload and the same rescued calls as the map decode
// it replaced, over the leak shapes the scrubber exists for.
func TestScrubMarkupChunkSpanMatchesDecode(t *testing.T) {
	leak := "Sure <tool_call><function=lookup><parameter=term>go</parameter></function></tool_call> ok"
	cases := []string{
		`{"choices":[{"delta":{"content":"` + leak + `"}}]}`,
		`{"choices":[{"delta":{"reasoning_content":"think <tool_call><function=plan><parameter=s>x</parameter></function></tool_call> done"}}]}`,
		`{"choices":[{"delta":{"content":"a < b and <div>html</div> stays"}}]}`,
		`{"choices":[{"delta":{"content":"unterminated <tool_call"}}]}`,
		`{"choices":[{"delta":{"content":null,"reasoning_content":"r"}}]}`,
		`{"choices":[{"delta":{"content":123}}]}`,
		`{"choices":[{"delta":{"content":"x"},"delta":{"content":"y <tool_call><function=f><parameter=q>v</parameter></function></tool_call>"}}]}`,
		`{"choices":[{"delta":{"message":{"content":"` + leak + `"}}}]}`,
		`{"choices":[{"delta":{"content":"pre" }} ,{"delta":{"content":"second choice"}}]}`,
		"not json",
		`{"choices":[]}`,
		`{"usage":{"completion_tokens":3}}`,
	}
	for _, payload := range cases {
		stSpan := newMarkupStreamState()
		got, gotCalls := scrubMarkupChunk(stSpan, []byte(payload))
		stDec := newMarkupStreamState()
		want, wantCalls := scrubMarkupChunkDecode(stDec, []byte(payload))
		if !reflect.DeepEqual(gotCalls, wantCalls) {
			t.Errorf("payload %s: calls span=%+v decode=%+v", payload, gotCalls, wantCalls)
		}
		if bytes.Equal(got, []byte(payload)) && bytes.Equal(want, []byte(payload)) {
			continue
		}
		if !reflect.DeepEqual(spanSpliceChunk(t, got), spanSpliceChunk(t, want)) {
			t.Errorf("payload %s:\n span: %s\ndecode: %s", payload, got, want)
		}
		// Untouched members keep their exact bytes: the id/object/model
		// members outside the delta must survive verbatim.
	}
}

// TestScrubMarkupChunkSpanPreservesOtherBytes: a rewritten chunk differs
// from the input only inside the scrubbed string values.
func TestScrubMarkupChunkSpanPreservesOtherBytes(t *testing.T) {
	st := newMarkupStreamState()
	payload := []byte(`{"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"hi <tool_call><function=f><parameter=q>v</parameter></function></tool_call> bye","tool_calls":null},"finish_reason":null}],"usage":null}`)
	cleaned, calls := scrubMarkupChunk(st, payload)
	if len(calls) != 1 {
		t.Fatalf("calls = %+v, want one f call", calls)
	}
	for _, frag := range []string{`"id":"x"`, `"model":"m"`, `"role":"assistant"`, `"tool_calls":null`, `"finish_reason":null`, `"usage":null`, `"index":0`} {
		if !bytes.Contains(cleaned, []byte(frag)) {
			t.Errorf("cleaned lost untouched member %s: %s", frag, cleaned)
		}
	}
	if got := deltaOf(t, cleaned)["content"]; got != "hi  bye" {
		t.Errorf("content = %v, want %q", got, "hi  bye")
	}
}

// TestDotsPatchSpanMatchesDecode pins the dots streaming splice against
// its map oracle over split-tag, ordinary-angle and absent-field shapes.
func TestDotsPatchSpanMatchesDecode(t *testing.T) {
	p := &dotsFunctionCallPatch{}
	cases := [][]string{
		{`{"choices":[{"delta":{"reasoning":"think <dots_function_call><invoke name=\"bg_status\"><parameter name=\"read\">true</parameter></invoke></dots_function_call> done."}}]}`},
		{`{"choices":[{"delta":{"reasoning":"a < b"}}]}`, `{"choices":[{"delta":{"reasoning":"c <dots are cool"}}]}`},
		{`{"choices":[{"delta":{"content":"","reasoning":"<dots"}}]}`, `{"choices":[{"delta":{"content":"","reasoning":"_function_call>\n<invoke name=\"bg_status\">"}}]}`, `{"choices":[{"delta":{"content":"","reasoning":"</invoke></dots_function_call> done"}}]}`},
		{`{"choices":[{"delta":{"reasoning":null}}]}`},
		{`{"choices":[{"delta":{"x":1}}]}`},
	}
	for ci, chunks := range cases {
		stSpan, _ := p.BeginStream().(*dotsStreamState)
		stDec, _ := p.BeginStream().(*dotsStreamState)
		var gotCalls, wantCalls []PatchToolCall
		for _, c := range chunks {
			got, gc := p.TransformStreamChunk(stSpan, []byte(c))
			want, wc := p.transformStreamChunkDecode(stDec, []byte(c))
			gotCalls = append(gotCalls, gc...)
			wantCalls = append(wantCalls, wc...)
			if !reflect.DeepEqual(spanSpliceChunk(t, got), spanSpliceChunk(t, want)) {
				t.Errorf("case %d chunk %s:\n span: %s\ndecode: %s", ci, c, got, want)
			}
		}
		if len(gotCalls) != len(wantCalls) {
			t.Errorf("case %d: span calls %d, decode calls %d", ci, len(gotCalls), len(wantCalls))
		}
		for i := range gotCalls {
			if gotCalls[i].Name != wantCalls[i].Name || gotCalls[i].Arguments != wantCalls[i].Arguments {
				t.Errorf("case %d call %d: span %+v, decode %+v", ci, i, gotCalls[i], wantCalls[i])
			}
		}
	}
}

// TestStep5PatchSpanMatchesDecode pins the step5 streaming splice
// against its map oracle, including the think-diversion insert into an
// absent reasoning_content member.
func TestStep5PatchSpanMatchesDecode(t *testing.T) {
	p := step5PatchWithSchemas()
	cases := [][]string{
		{step5StreamChunkStr("content", "<think>plan</think>answer")},
		{step5StreamChunkStr("content", "<tool_call><function=get_weather><parameter=city>\nBerlin\n</parameter></function></tool_call>done")},
		{step5StreamChunkStr("content", "<think>let me check"), step5StreamChunkStr("content", "<tool_call><function=get_weather><parameter=city>\nBerlin\n</parameter></function></tool_call>done")},
		{step5StreamChunkStr("reasoning_content", "plain reasoning, no tags")},
		{`{"choices":[{"delta":{"content":null}}]}`},
		{`{"choices":[{"delta":{"content":["array"]}}]}`},
	}
	for ci, chunks := range cases {
		stSpan, _ := p.BeginStream().(*step5StreamState)
		stDec, _ := p.BeginStream().(*step5StreamState)
		// Both states must carry the same schemas pointer the patch holds.
		stSpan.schemas = p.schemas
		stDec.schemas = p.schemas
		var gotCalls, wantCalls []PatchToolCall
		for _, c := range chunks {
			got, gc := p.TransformStreamChunk(stSpan, []byte(c))
			want, wc := p.transformStreamChunkDecode(stDec, []byte(c))
			gotCalls = append(gotCalls, gc...)
			wantCalls = append(wantCalls, wc...)
			if !reflect.DeepEqual(spanSpliceChunk(t, got), spanSpliceChunk(t, want)) {
				t.Errorf("case %d chunk %+q:\n span: %s\ndecode: %s", ci, c, got, want)
			}
		}
		if len(gotCalls) != len(wantCalls) {
			t.Errorf("case %d: span calls %d, decode calls %d", ci, len(gotCalls), len(wantCalls))
		}
		for i := range gotCalls {
			if gotCalls[i].Name != wantCalls[i].Name || gotCalls[i].Arguments != wantCalls[i].Arguments {
				t.Errorf("case %d call %d: span %+v, decode %+v", ci, i, gotCalls[i], wantCalls[i])
			}
		}
	}
}

func step5StreamChunkStr(field, text string) string {
	return string(step5StreamChunk(field, text))
}

// BenchmarkScrubMarkupChunkSpan measures the span splice against the
// decode oracle on a leak-bearing chunk.
func BenchmarkScrubMarkupChunkSpan(b *testing.B) {
	payload := []byte(`{"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"Sure <tool_call><function=lookup><parameter=term>go</parameter></function></tool_call> ok"}}]}`)
	if _, calls := scrubMarkupChunk(newMarkupStreamState(), payload); len(calls) != 1 {
		b.Fatal("fixture does not rescue one call")
	}
	st := newMarkupStreamState()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st2 := newMarkupStreamState()
		_ = st2
		_, _ = scrubMarkupChunk(st, payload)
		st = newMarkupStreamState()
	}
}

func BenchmarkScrubMarkupChunkDecode(b *testing.B) {
	payload := []byte(`{"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"Sure <tool_call><function=lookup><parameter=term>go</parameter></function></tool_call> ok"}}]}`)
	if _, calls := scrubMarkupChunkDecode(newMarkupStreamState(), payload); len(calls) != 1 {
		b.Fatal("fixture does not rescue one call")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st := newMarkupStreamState()
		_, _ = scrubMarkupChunkDecode(st, payload)
	}
}

// BenchmarkDotsTransformSpan measures the dots patch splice on a
// tag-bearing thinking chunk.
func BenchmarkDotsTransformSpan(b *testing.B) {
	p := &dotsFunctionCallPatch{}
	payload := []byte(`{"choices":[{"delta":{"content":"","reasoning":"thinking <dots_function_call><invoke name=\"bg_status\"><parameter name=\"read\">true</parameter></invoke></dots_function_call> done."}}]}`)
	st, _ := p.BeginStream().(*dotsStreamState)
	{
		_, calls := p.TransformStreamChunk(st, payload)
		if len(calls) != 1 {
			b.Fatal("fixture does not extract one call")
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, _ := p.BeginStream().(*dotsStreamState)
		_, _ = p.TransformStreamChunk(st, payload)
	}
}

func BenchmarkDotsTransformDecode(b *testing.B) {
	p := &dotsFunctionCallPatch{}
	payload := []byte(`{"choices":[{"delta":{"content":"","reasoning":"thinking <dots_function_call><invoke name=\"bg_status\"><parameter name=\"read\">true</parameter></invoke></dots_function_call> done."}}]}`)
	st, _ := p.BeginStream().(*dotsStreamState)
	{
		_, calls := p.transformStreamChunkDecode(st, payload)
		if len(calls) != 1 {
			b.Fatal("fixture does not extract one call")
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, _ := p.BeginStream().(*dotsStreamState)
		_, _ = p.transformStreamChunkDecode(st, payload)
	}
}

// BenchmarkStep5TransformSpan measures the step5 splice on a
// think-bearing content chunk.
func BenchmarkStep5TransformSpan(b *testing.B) {
	p := step5PatchWithSchemas()
	payload := step5StreamChunk("content", "<think>plan a < b</think>answer with <tool_call><function=get_weather><parameter=city>\nBerlin\n</parameter></function></tool_call> tail")
	st, _ := p.BeginStream().(*step5StreamState)
	{
		st.schemas = p.schemas
		_, calls := p.TransformStreamChunk(st, payload)
		if len(calls) != 1 {
			b.Fatal("fixture does not extract one call")
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, _ := p.BeginStream().(*step5StreamState)
		st.schemas = p.schemas
		_, _ = p.TransformStreamChunk(st, payload)
	}
}

func BenchmarkStep5TransformDecode(b *testing.B) {
	p := step5PatchWithSchemas()
	payload := step5StreamChunk("content", "<think>plan a < b</think>answer with <tool_call><function=get_weather><parameter=city>\nBerlin\n</parameter></function></tool_call> tail")
	st, _ := p.BeginStream().(*step5StreamState)
	{
		st.schemas = p.schemas
		_, calls := p.transformStreamChunkDecode(st, payload)
		if len(calls) != 1 {
			b.Fatal("fixture does not extract one call")
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, _ := p.BeginStream().(*step5StreamState)
		st.schemas = p.schemas
		_, _ = p.transformStreamChunkDecode(st, payload)
	}
}

// TestScanJSONStringFactMatchesOracle pins scanJSONStringFact's escape
// fact (and fastJSONString, which consumes it) to a direct backslash
// scan over the string interior, including even-run backslashes before
// the closing quote and control-byte rejections.
func TestScanJSONStringFactMatchesOracle(t *testing.T) {
	cases := []string{
		`""`, `"a"`, `"choices"`, `"user"`, `"reasoning_content"`,
		`"a\"b"`, `"a\\b"`, `"a\\"`, `"\\\\"`, `"x\\\\\""`,
		`"a` + "\x01" + `b"`, "\"a\tb\"", `"unterminated`,
		`"` + strings.Repeat("x", 100) + `"`,
		`"` + strings.Repeat("word ", 10) + `"`,
		`"esc\"aped"`, `"back\\slash"`, `"ctrl\x1f"`,
		"\"é\"",
		`"\n"`, `"\u0041"`, `"a\nb\"c"`,
	}
	for _, s := range cases {
		body := []byte(s)
		end, esc, ok := scanJSONStringFact(body, 0)
		wantEnd, wantOK := scanJSONString(body, 0)
		if end != wantEnd || ok != wantOK {
			t.Errorf("scanJSONStringFact(%q) = (%d,%v,%v), scanJSONString = (%d,%v)", s, end, esc, ok, wantEnd, wantOK)
			continue
		}
		if ok {
			wantEsc := bytes.IndexByte(body[1:len(body)-1], '\\') >= 0
			if esc != wantEsc {
				t.Errorf("scanJSONStringFact(%q) escaped=%v, direct=%v", s, esc, wantEsc)
			}
			raw, gotEsc, gotEnd, gotOK := fastJSONString(body, 0)
			if gotEnd != end || gotOK != ok || gotEsc != esc || !bytes.Equal(raw, body[1:len(body)-1]) {
				t.Errorf("fastJSONString(%q) = (%q,%v,%d,%v)", s, raw, gotEsc, gotEnd, gotOK)
			}
		}
	}
}
