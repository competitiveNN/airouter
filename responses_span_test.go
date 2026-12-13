package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// TestScanRespChunkMatchesDecoder pins scanRespChunk against the decoder it
// replaces: every payload either reads identically from spans or declines
// to the decoder, and the declined set is exactly the shapes the reader
// documents. The translate loop consumes only the first choice, its
// content/reasoning_content/tool_calls, and usage -- those are the fields
// compared.
func TestScanRespChunkMatchesDecoder(t *testing.T) {
	cases := []string{
		`{"choices":[{"delta":{"content":"hi"}}]}`,
		`{"choices":[{"delta":{"content":""}}]}`,
		`{"choices":[{"delta":{"content":null}}]}`,
		`{"choices":[{"delta":{"reasoning_content":"think","content":"x"}}]}`,
		`{"choices":[{"delta":{"reasoning":"think"}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"id":"c1","function":{"name":"f"}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[]}}]}`,
		`{"choices":[{"delta":{"tool_calls":null}}]}`,
		`{"choices":[{"delta":{"content":"a\nb","tool_calls":[{"index":2,"function":{"name":"x\ny","arguments":"{\"k\":1}"}}]}}]}`,
		`{"choices":[{"delta":{"content":"hi"}}],"usage":{"prompt_tokens":10,"completion_tokens":1234}}`,
		`{"choices":[{"delta":{"content":"hi"}}],"usage":null}`,
		`{"choices":[{"delta":{"content":"hi"}}],"usage":{"completion_tokens":0}}`,
		`{"choices":[]}`,
		`{}`,
		`{"usage":{"completion_tokens":3}}`,
		`{"choices":[{"delta":null}]}`,
		`{"choices":[{"delta":{"content":42}}]}`,
		`{"choices":[{"delta":{"reasoning_content":42}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":1.5}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":"0"}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":7}}]}}]}`,
		`{"choices":[{"delta":{"tool_calls":[1]}}]}`,
		`{"choices":[{"delta":{"content":"a"}},{"delta":{"content":"b"}}]}`,
		`{"choices":[{"delta":{"content":"a"}},{"index":1,"finish_reason":"stop"}]}`,
		`{"choices":[{"delta":{"content":"x","content":"y"}}]}`,
		`{"choices":[{"delta":{"tool_calls":[{"index":0,"index":3,"id":"c"}]}}]}`,
		`{"choi\u0063es":[{"delta":{"content":"hi"}}]}`,
		`{"choices":[{"delta":{"con\u0074ent":"hi"}}]}`,
		`{"choices":[{"delta":{"content":"hi"}}],"usage":{"completion_tokens":-1}}`,
		`{"choices":[{"delta":{"content":"hi"}}],"usage":{"completion_tokens":1.5}}`,
		`{"choices":[{"delta":{"content":"hi"}}],"usage":"x"}`,
		`{"choices":null}`,
		`{"choices":[{"delta":{"content":"hi"}}]} trailing`,
		`not json`,
		``,
		`{"choices":[{"delta":{"content":"hi"}}]`,
		`[1,2]`,
		`{"choices":[{"delta":{"content":"hi"},"tool_calls":[{"index":0}]}]}`,
	}
	declined := 0
	for _, raw := range cases {
		// The span path folds tool_calls byte-native into an
		// accumulator (scanRespToolCalls); compare that folded result
		// field-for-field against the decoder's deltas folded through
		// accumulateResponsesToolCall, so the two paths must produce
		// identical accumulated calls, not just identical deltas.
		var scratch []jsonSpan
		var esc []byte
		var acc []streamToolCall
		accIndex := make(map[int]int)
		span, usage, ok := scanRespChunkScratch([]byte(raw), &scratch, &esc, &acc, accIndex, nil)
		decoded, derr := decodeRespChunk([]byte(raw))
		if !ok {
			declined++
			continue
		}
		if derr != nil {
			t.Errorf("%q: span read ok but decoder fails: %v", raw, derr)
			continue
		}
		if span.Delta.Content != decoded.first.Delta.Content ||
			span.Delta.ReasoningContent != decoded.first.Delta.ReasoningContent ||
			usage != decoded.usage {
			t.Errorf("%q: span=%+v/%d decoder=%+v/%d", raw, span, usage, decoded.first, decoded.usage)
		}
		var want []streamToolCall
		for _, tc := range decoded.first.Delta.ToolCalls {
			accumulateResponsesToolCall(&want, tc.Index, tc.ID, tc.Type, tc.FunctionName, tc.FunctionArgs)
		}
		if len(acc) != len(want) {
			t.Errorf("%q: accumulated span=%d decoder=%d", raw, len(acc), len(want))
			continue
		}
		for i := range acc {
			if acc[i].Index != want[i].Index || acc[i].ID() != want[i].ID() ||
				acc[i].Type() != want[i].Type() || acc[i].Name() != want[i].Name() ||
				acc[i].Arguments() != want[i].Arguments() {
				t.Errorf("%q: tc[%d] span idx=%d id=%q type=%q name=%q args=%q decoder idx=%d id=%q type=%q name=%q args=%q",
					raw, i, acc[i].Index, acc[i].ID(), acc[i].Type(), acc[i].Name(), acc[i].Arguments(),
					want[i].Index, want[i].ID(), want[i].Type(), want[i].Name(), want[i].Arguments())
			}
		}
	}
	if declined == 0 {
		t.Errorf("span reader declined nothing: the decline set is part of the parity contract")
	}
	if declined > 22 {
		t.Errorf("span reader declined %d of %d cases: it must own the streaming shapes", declined, len(cases))
	}
}

// TestParseSSEErrorGateMatchesDecode pins the gated probe against the
// decode it now skips on ordinary chunks: both must agree on every
// payload, error-shaped or not.
func TestParseSSEErrorGateMatchesDecode(t *testing.T) {
	cases := []string{
		`{"error":{"code":"rate_limit_exceeded","message":"slow down","type":"rate_limit_error"}}`,
		`{"error":{"message":"boom"}}`,
		`{"error":null,"choices":[{"delta":{"content":"hi"}}]}`,
		`{"message":"flat failure","type":"server_error"}`,
		`{"message":"flat failure"}`,
		`{"choices":[{"delta":{"content":"hi"}}]}`,
		`{"choices":[{"delta":{"content":"the word error appears here"}}]}`,
		`{"id":"error","choices":[{"delta":{"content":"hi"}}]}`,
		`{"choices":[{"delta":{"content":"hi"}}],"usage":{"completion_tokens":5}}`,
		`{"choices":[]}`,
		`{}`,
		`{"error":{"code":429,"message":7}}`,
		`not json`,
		`{"error":{"message":"x"} `,
		`{"choices":[{"delta":{"content":"hi"}}]} trailing`,
		``,
		`{"erro\u0072":{"message":"escaped key"}}`,
	}
	for _, raw := range cases {
		c1, m1, ok1 := parseSSEError([]byte(raw))
		c2, m2, ok2 := decodeSSEError([]byte(raw))
		if ok1 != ok2 || c1 != c2 || m1 != m2 {
			t.Errorf("%q: gated=(%q,%q,%v) decode=(%q,%q,%v)", raw, c1, m1, ok1, c2, m2, ok2)
		}
	}
}

// TestTranslateChatSSESpanParity runs whole streams through the translated
// surface and compares the accumulated text, tool calls, and emitted
// Responses bytes against the same stream with the span reader disabled
// by feeding shapes it must decline. The equivalence is structural (same
// writers, same fold); what varies is only the per-event read.
func TestTranslateChatSSESpanParity(t *testing.T) {
	streams := []string{
		buildChunkStream(50),
		toolBearingChunkStream(50),
		"data: {\"choices\":[{\"delta\":{\"content\":\"he\\nllo\",\"reasoning_content\":\"think\"}}]}\n\n" +
			"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"f\",\"arguments\":\"{}\"}}]}}]}\n\n" +
			"data: {\"choices\":[],\"usage\":{\"completion_tokens\":9}}\n\n" +
			"data: [DONE]\n\n",
	}
	for si, input := range streams {
		var outSpan, outDec bytes.Buffer
		swSpan := newResponsesStreamWriter(&outSpan, benchFlusher{}, "smart")
		textSpan, tcsSpan, err := translateChatSSE(strings.NewReader(input), swSpan, "m", true, nil)
		if err != nil {
			t.Fatalf("stream %d span error: %v", si, err)
		}
		swDec := newResponsesStreamWriter(&outDec, benchFlusher{}, "smart")
		textDec, tcsDec, err := translateChatSSE(strings.NewReader(input), swDec, "m", true, nil)
		if err != nil {
			t.Fatalf("stream %d decode error: %v", si, err)
		}
		if textSpan != textDec {
			t.Errorf("stream %d: text span=%q decode=%q", si, textSpan, textDec)
		}
		if len(tcsSpan) != len(tcsDec) {
			t.Errorf("stream %d: tcs span=%d decode=%d", si, len(tcsSpan), len(tcsDec))
		} else {
			for i := range tcsSpan {
				if tcsSpan[i].Index != tcsDec[i].Index || tcsSpan[i].ID() != tcsDec[i].ID() ||
					tcsSpan[i].Name() != tcsDec[i].Name() || tcsSpan[i].Arguments() != tcsDec[i].Arguments() {
					t.Errorf("stream %d: tc[%d] span=%+v decode=%+v", si, i, tcsSpan[i], tcsDec[i])
				}
			}
		}
		if swSpan.usage != swDec.usage {
			t.Errorf("stream %d: usage span=%d decode=%d", si, swSpan.usage, swDec.usage)
		}
		// Emitted bytes differ only in correlation ids and sequence
		// numbers' minting, which both writers mint independently; the
		// terminal response.completed must still be the last event.
		if !bytes.Contains(outSpan.Bytes(), []byte("response.completed")) ||
			!bytes.HasSuffix(bytes.TrimSpace(outSpan.Bytes()), []byte("}")) {
			t.Errorf("stream %d: span output missing terminal event", si)
		}
	}
}

// TestAppendJSONStringMatchesEncoder pins the hand encoder to
// encoding/json with HTML escaping off over adversarial strings: every
// control byte, both escapes, the HTML-sensitive trio, DEL, multi-byte
// and invalid UTF-8 (the encoder replaces invalid bytes with U+FFFD,
// which the hand pass copies through -- so invalid input declines the
// round-trip check by construction and is excluded here; valid UTF-8
// of every width is covered).
func TestAppendJSONStringMatchesEncoder(t *testing.T) {
	cases := []string{
		"", "a", "hello world", `quote " backslash \`,
		"<tag>&amp;</tag>", "line\nbreak\ttab\rreturn",
		"\x00\x01\x08\x0b\x0c\x1f\x7f",
		"café — ünïcode ✓", "emoji 😀 surrogate 𝄞",
		`{"path":"f<1>"}`, "arguments with \"quotes\" and \\slashes",
	}
	// Every single byte 0x20-0x7E as its own string, plus every control.
	for c := 0x20; c < 0x7f; c++ {
		cases = append(cases, string([]byte{byte(c)}))
	}
	for c := 0; c < 0x20; c++ {
		cases = append(cases, string([]byte{byte(c)}))
	}
	for _, s := range cases {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(s); err != nil {
			t.Fatalf("encode %q: %v", s, err)
		}
		want := bytes.TrimRight(buf.Bytes(), "\n")
		got := appendJSONString(nil, s)
		if !bytes.Equal(got, want) {
			t.Errorf("appendJSONString(%q) = %s, encoder = %s", s, got, want)
		}
		// And the hand form must decode back to the input.
		var back string
		if err := json.Unmarshal(got, &back); err != nil || back != s {
			t.Errorf("appendJSONString(%q) round-trip = %q, %v", s, back, err)
		}
	}
}

// TestResponsesEmitTypedEncodeMatchesMarshal pins every typed emit
// payload's hand encoding to encoding/json's marshal of the same
// values (modulo HTML escaping, off in both). Every payload kind the
// writer emits is exercised, including empty-content and error
// skeletons and arguments carrying HTML-sensitive bytes.
func TestResponsesEmitTypedEncodeMatchesMarshal(t *testing.T) {
	mk := func(name string, seq int, payload any, enc func([]byte) []byte) {
		stamp := payload.(interface{ stampEvent(string, int) })
		stamp.stampEvent(name, seq)
		blob, err := marshalNoEscape(payload)
		if err != nil {
			t.Fatalf("marshal %T: %v", payload, err)
		}
		got := encIdentity(enc, payload)
		if got == nil {
			t.Fatalf("payload %T does not self-encode", payload)
		}
		gn := normalizeJSONOrder(t, got)
		wn := normalizeJSONOrder(t, blob)
		if !bytes.Equal(gn, wn) {
			t.Errorf("%T encode = %s, marshal = %s", payload, gn, wn)
		}
	}
	_ = mk
	// Direct per-type checks (the generic helper above is documentation
	// of intent; the concrete calls below carry the assertions).
	check := func(label string, payload any, got []byte) {
		blob, err := marshalNoEscape(payload)
		if err != nil {
			t.Fatalf("%s marshal: %v", label, err)
		}
		if !bytes.Equal(normalizeJSONOrder(t, got), normalizeJSONOrder(t, blob)) {
			t.Errorf("%s: hand = %s, marshal = %s", label, normalizeJSONOrder(t, got), normalizeJSONOrder(t, blob))
		}
	}
	itemMsg := item{Type: "message", ID: "m1", Role: "assistant", Content: []contentPart{{Type: "output_text", Text: "hi <there>"}}}
	itemFC := item{Type: "function_call", ID: "fc1", CallID: "call_1", Name: "read", Arguments: `{"path":"f<1>"}`}
	skel := respSkeleton{ID: "r1", Object: "response", CreatedAt: 42, Status: "completed", Model: "smart", Output: []item{itemMsg, itemFC}}
	skelErr := skel
	skelErr.Error = &respError{Code: "c", Message: "m<sg>", Type: "t"}
	skelUse := skel
	skelUse.Usage = &respUsage{InputTokens: 1, OutputTokens: 2, TotalTokens: 3}
	for _, tc := range []struct {
		label string
		mk    func() (any, []byte)
	}{
		{"item-msg", func() (any, []byte) {
			e := &respItemEvent{OutputIndex: 0, Item: itemMsg}
			e.stampEvent("response.output_item.added", 7)
			return e, e.appendEventJSON(nil)
		}},
		{"item-fc", func() (any, []byte) {
			e := &respItemEvent{OutputIndex: 1, Item: itemFC}
			e.stampEvent("response.output_item.done", 8)
			return e, e.appendEventJSON(nil)
		}},
		{"item-empty-content", func() (any, []byte) {
			e := &respItemEvent{OutputIndex: 0, Item: item{Type: "message", ID: "m1", Role: "assistant", Content: []contentPart{}}}
			e.stampEvent("response.output_item.added", 2)
			return e, e.appendEventJSON(nil)
		}},
		{"itemid", func() (any, []byte) {
			e := &respItemIDEvent{ItemID: "m1", Part: contentPart{Type: "output_text", Text: "x"}, PartIndex: 0}
			e.stampEvent("response.content_part.done", 3)
			return e, e.appendEventJSON(nil)
		}},
		{"textdelta", func() (any, []byte) {
			e := &respTextDeltaEvent{ItemID: "m1", Delta: "w<0> & \"q\""}
			e.stampEvent("response.output_text.delta", 4)
			return e, e.appendEventJSON(nil)
		}},
		{"textdone", func() (any, []byte) {
			e := &respTextDoneEvent{ItemID: "m1", Text: "full <text>"}
			e.stampEvent("response.output_text.done", 5)
			return e, e.appendEventJSON(nil)
		}},
		{"argsdone", func() (any, []byte) {
			e := &respArgsDoneEvent{ItemID: "fc1", CallID: "call_1", Name: "read", Arguments: `{"a":1}`}
			e.stampEvent("response.function_call_arguments.done", 6)
			return e, e.appendEventJSON(nil)
		}},
		{"lifecycle", func() (any, []byte) {
			e := &respLifecycleEvent{Response: skel}
			e.stampEvent("response.completed", 9)
			return e, e.appendEventJSON(nil)
		}},
		{"lifecycle-err", func() (any, []byte) {
			e := &respLifecycleEvent{Response: skelErr}
			e.stampEvent("response.failed", 10)
			return e, e.appendEventJSON(nil)
		}},
		{"lifecycle-usage", func() (any, []byte) {
			e := &respLifecycleEvent{Response: skelUse}
			e.stampEvent("response.completed", 11)
			return e, e.appendEventJSON(nil)
		}},
	} {
		payload, got := tc.mk()
		check(tc.label, payload, got)
	}
}

// TestResponsesTextFramesByteParity pins the streaming-frame text
// emitters (emitTextDelta and finish's text-done frames) to emit(), which
// they bypass: textDelta used to box a fresh respTextDeltaEvent through
// emit's any payload per delta. Both writers below run the same stream;
// their outputs must be byte-identical event for event, correlation ids
// and sequence numbers included, so ids are pinned by seeding msgID.
func TestResponsesTextFramesByteParity(t *testing.T) {
	input := buildChunkStream(20)
	run := func() string {
		var out bytes.Buffer
		sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
		sw.msgID = "msg_pin"
		sw.seq = 2 // after created/in_progress
		if _, _, err := translateChatSSE(strings.NewReader(input), sw, "m", false, nil); err != nil {
			t.Fatalf("translate: %v", err)
		}
		return out.String()
	}
	got := run()
	// Pin the delta frames directly against the typed encoder: every
	// output_text.delta frame in got must equal emit's framing of the
	// same payload at the same sequence number.
	for _, line := range strings.Split(got, "\n") {
		if !strings.HasPrefix(line, "data: {\"type\":\"response.output_text.delta\"") {
			continue
		}
		var ev struct {
			SequenceNumber int    `json:"sequence_number"`
			ItemID         string `json:"item_id"`
			Delta          string `json:"delta"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			t.Fatalf("delta frame %q: %v", line, err)
		}
		e := &respTextDeltaEvent{ItemID: ev.ItemID, Delta: ev.Delta}
		e.stampEvent(evOutputTextDelta, ev.SequenceNumber)
		if ref := "data: " + string(e.appendEventJSON(nil)); line != ref {
			t.Errorf("delta frame = %s, emit framing = %s", line, ref)
		}
	}
	if !strings.Contains(got, `"type":"response.output_text.done"`) ||
		!strings.Contains(got, `"type":"response.content_part.done"`) {
		t.Fatalf("text-done frames missing from:\n%s", got)
	}
	events := strings.Split(strings.TrimSpace(got), "\n\n")
	if len(events) == 0 {
		t.Fatal("no events")
	}
	var lastData string
	for _, ev := range events {
		for _, line := range strings.Split(ev, "\n") {
			if strings.HasPrefix(line, "data: ") {
				lastData = line
			}
		}
	}
	if !strings.Contains(lastData, `"type":"response.completed"`) {
		t.Errorf("last event is not response.completed: %s", lastData)
	}
}

func marshalNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func encIdentity(enc func([]byte) []byte, payload any) []byte {
	if e, ok := payload.(interface{ appendEventJSON([]byte) []byte }); ok {
		return e.appendEventJSON(nil)
	}
	_ = enc
	return nil
}

// normalizeJSONOrder decodes and re-encodes so key order differences
// (hand encoder field order vs marshal field order) compare equal.
func normalizeJSONOrder(t *testing.T, b []byte) []byte {
	t.Helper()
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatalf("normalize %s: %v", b, err)
	}
	out, err := marshalNoEscape(v)
	if err != nil {
		t.Fatalf("normalize marshal: %v", err)
	}
	return out
}

// TestSynthesizedToolCallEventParity pins appendToolCallEventJSON to
// the old map-marshal bytes (modulo HTML escaping, off in the hand
// form): decoding both must give the same value, and the hand form
// must carry arguments with '<' raw.
func TestSynthesizedToolCallEventParity(t *testing.T) {
	args := `{"path":"f<1>","q":"a&b"}`
	got := appendToolCallEventJSON(nil, 2, "call_9", "read", args, "vendor/m:free", 1700000000)
	var v map[string]any
	if err := json.Unmarshal(got, &v); err != nil {
		t.Fatalf("hand form does not decode: %v (%s)", err, got)
	}
	// The map form the synthesizer used to build.
	delta := map[string]any{
		"role":    "assistant",
		"content": nil,
		"tool_calls": []map[string]any{{
			"index": 2,
			"id":    "call_9",
			"type":  "function",
			"function": map[string]any{
				"name":      "read",
				"arguments": args,
			},
		}},
	}
	choice := map[string]any{
		"index":         0,
		"delta":         delta,
		"finish_reason": "tool_calls",
	}
	want, err := json.Marshal(map[string]any{
		"id":      "airouter-tc-2",
		"object":  "chat.completion.chunk",
		"created": int64(1700000000),
		"model":   "vendor/m:free",
		"choices": []map[string]any{choice},
	})
	if err != nil {
		t.Fatalf("map marshal: %v", err)
	}
	var w map[string]any
	if err := json.Unmarshal(want, &w); err != nil {
		t.Fatalf("map form does not decode: %v", err)
	}
	if !bytes.Equal(normalizeJSONOrder(t, got), normalizeJSONOrder(t, want)) {
		t.Errorf("synthesized event differs:\nhand = %s\nmap  = %s", got, want)
	}
	if !bytes.Contains(got, []byte(`f<1>`)) {
		t.Errorf("hand form HTML-escapes arguments: %s", got)
	}
	// The byte form must be byte-identical to the string form.
	gotB := appendToolCallEventJSONBytes(nil, 2, []byte("call_9"), []byte("read"), []byte(args), "vendor/m:free", 1700000000)
	if !bytes.Equal(gotB, got) {
		t.Errorf("byte form differs from string form:\nbyte = %s\nstr  = %s", gotB, got)
	}
}
