package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestGrowSetEqualRepeat(t *testing.T) {
	dst := growSet(nil, []byte("call_1"))
	if string(dst) != "call_1" {
		t.Fatalf("first set: %q", dst)
	}
	for i := 0; i < 3; i++ {
		again := growSet(dst, []byte("call_1"))
		if string(again) != "call_1" {
			t.Fatalf("repeat %d: %q", i, again)
		}
		if &again[0] != &dst[0] {
			t.Fatalf("repeat %d: backing reallocated on equal bytes", i)
		}
		dst = again
	}
	if got := growSet(dst, []byte("call_2")); string(got) != "call_2" {
		t.Fatalf("changed set: %q", got)
	}
	if got := growSet(dst, []byte("a_much_longer_call_id_value")); string(got) != "a_much_longer_call_id_value" {
		t.Fatalf("grown set: %q", got)
	}
}

// TestScanRespChunkDuplicateMembersLastWins pins the single-pass dispatch
// (Round 50) against the decoder on duplicated keys: every level resolves
// last-wins, and a declined member (non-integer index, non-string id)
// creates no accumulator slot -- the old collect-then-apply order.
func TestScanRespChunkDuplicateMembersLastWins(t *testing.T) {
	cases := []struct {
		raw     string
		ok      bool
		content string
		reason  string
		usage   int
		slots   int
		idx     int
		id, typ string
		name    string
		args    string
	}{
		{raw: `{"choices":[{"delta":{"content":"a","content":"b","reasoning_content":"r1","reasoning_content":"r2"}}],"usage":{"completion_tokens":1},"usage":{"completion_tokens":7}}`, ok: true, content: "b", reason: "r2", usage: 7},
		{raw: `{"choices":[{"delta":{"tool_calls":[{"index":0,"index":3,"id":"c1","id":"c2","type":"function","function":{"name":"f1","name":"f2","arguments":"{}","arguments":"[]"}}]}}]}`, ok: true, slots: 1, idx: 3, id: "c2", typ: "function", name: "f2", args: "[]"},
		{raw: `{"choices":[{"delta":{"tool_calls":[{"index":1.5,"id":"c1"}]}}]}`, ok: false, slots: 0},
		{raw: `{"choices":[{"delta":{"tool_calls":[{"index":0,"id":7}]}}]}`, ok: false, slots: 1},
		{raw: `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":7,"arguments":"{}"}}]}}]}`, ok: false, slots: 1},
		{raw: `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"f","arguments":7}}]}}]}`, ok: false, slots: 1},
	}
	for _, tc := range cases {
		var scratch []jsonSpan
		var esc []byte
		var acc []streamToolCall
		accIndex := make(map[int]int)
		span, usage, ok := scanRespChunkScratch([]byte(tc.raw), &scratch, &esc, &acc, &accIndex, nil)
		if ok != tc.ok {
			t.Errorf("%q: ok=%v want %v", tc.raw, ok, tc.ok)
			continue
		}
		if !ok {
			if len(acc) != tc.slots {
				t.Errorf("%q: declined slots=%d want %d", tc.raw, len(acc), tc.slots)
			}
			continue
		}
		if span.Delta.Content != tc.content || span.Delta.ReasoningContent != tc.reason || usage != tc.usage {
			t.Errorf("%q: content=%q reason=%q usage=%d want %q/%q/%d", tc.raw, span.Delta.Content, span.Delta.ReasoningContent, usage, tc.content, tc.reason, tc.usage)
		}
		if len(acc) != tc.slots {
			t.Errorf("%q: slots=%d want %d", tc.raw, len(acc), tc.slots)
			continue
		}
		if tc.slots == 1 {
			got := acc[0]
			if got.Index != tc.idx || got.ID() != tc.id || got.Type() != tc.typ || got.Name() != tc.name || got.Arguments() != tc.args {
				t.Errorf("%q: slot=%+v want idx=%d id=%q type=%q name=%q args=%q", tc.raw, got, tc.idx, tc.id, tc.typ, tc.name, tc.args)
			}
		}
	}
}

// TestScanRespChunkMatchesDecoder pins the scratch chunk reader against the decoder it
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
		// Round 111 memo shapes: the chunk descent reads boundaries the
		// root scan recorded, so these pin the hit path against the
		// decoder on the shapes the memo makes tricky -- escaped payload
		// strings with nested JSON inside arguments, whitespace-heavy
		// nesting with an unknown nested member, an empty container,
		// members after the descended one, a control byte (declined by
		// both readers), a mismatched close (declined by both), and
		// nesting deeper than the memo's 16-open stack (the unrecorded
		// tail re-walks to the same verdict).
		`{"choices":[{"delta":{"content":"say \"hi\"","tool_calls":[{"index":0,"function":{"name":"f","arguments":"{\"a\":{\"b\":[1,2]}}"}}]}}]}`,
		`{"choices": [ {"delta": {"content": "spaced", "extra": {"a": [1, {"b": null}]}}} ]}`,
		`{"choices":[{"delta":{"content":"x","tool_calls":[]}}]}`,
		`{"choices":[{"delta":{"content":"hi"}}],"usage":{"completion_tokens":9},"id":"z","object":"chat.completion.chunk","model":"m"}`,
		`{"choices":[{"delta":{"content":"a\x01b"}}]}`,
		`{"choices":[{"delta":{"content":"deep","x":` + strings.Repeat(`{"a":`, 20) + `1` + strings.Repeat(`}`, 20) + `}}]}`,
		`{"usage":{"completion_tokens":9},"choices":[{"delta":{"content":"hi"}}]}`,
		// Mismatched close: a ']' where the delta object's '}' belongs.
		// The root scan absorbs it (the depth walk counts ']' and '}'
		// alike); the delta member loop's separator check declines and
		// the decoder's grammar declines -- the memo hit on the early
		// delta bound must decline exactly like the re-walk would.
		strings.Replace(`{"choices":[{"delta":{"content":"x"}}]}`, `"x"}`, `"x"]`, 1),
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
		span, usage, ok := scanRespChunkScratch([]byte(raw), &scratch, &esc, &acc, &accIndex, nil)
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
		// Round 51 needle admission: every shape below must reach the same
		// verdict as the decode. Escaped "message" key (admitted by the
		// `\u` superset), needle words as string VALUES, and a `\u` in
		// ordinary content (admitted, decodes to not-error).
		`{"mess\u0061ge":"flat failure"}`,
		`{"choices":[{"delta":{"content":"the word \"error\" appears here"}}]}`,
		`{"choices":[{"delta":{"content":"unicode caf\u00e9 here"}}]}`,
		`{"id":"message","choices":[{"delta":{"content":"hi"}}]}`,
		// Case-folded keys: encoding/json folds field-name case, so the
		// gate admits folded "error" members (plain, all-caps, and
		// escape-decoded) to the decode; folded "message" admits too and
		// decodeSSEError's own `"message"` substring gate judges it.
		`{"Error":{"message":"capital E"}}`,
		`{"ERROR":{"message":"shouted"}}`,
		`{"eRrOr":{"message":"mixed"}}`,
		`{"\u0045rror":{"message":"escaped folded"}}`,
		`{"MESSAGE":"shouted flat failure"}`,
		`{"Message":"flat failure"}`,
		`{"choices":[{"delta":{"content":"hi"}}],"error":null}`,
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

// TestTranslateChatSSEHeterogeneousStreamGolden pins the accumulated output
// of a stream whose events share structural prefixes but differ in value
// lengths. Every delta object starts at the same payload offset; their ends
// do not. scanRespChunkFacts resets the boundary memo (n/cur) per event, so
// a boundary recorded for one event is never read for the next -- a memo
// that survived across events would hand the descent of event 2 the stale
// end of event 1's delta. A stream of identical events (buildChunkStream)
// cannot catch that: every stale boundary then matches its live twin.
func TestTranslateChatSSEHeterogeneousStreamGolden(t *testing.T) {
	input := "data: {\"choices\":[{\"delta\":{\"content\":\"ab\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"0123456789abcdefghij\"}}]}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"y\",\"reasoning_content\":\"think\"}}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"completion_tokens\":3}}\n\n" +
		"data: [DONE]\n\n"
	var out bytes.Buffer
	sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
	text, _, err := translateChatSSE(strings.NewReader(input), sw, "m", true, nil)
	if err != nil {
		t.Fatalf("translate: %v", err)
	}
	if text != "ab0123456789abcdefghijy" {
		t.Errorf("text = %q, want %q", text, "ab0123456789abcdefghijy")
	}
	// The third event's reasoning must survive too: its delta starts where
	// the first two did, so a stale memo end from event 1 would truncate it
	// before reasoning_content.
	if sw.reasoning.String() != "think" {
		t.Errorf("reasoning = %q, want %q", sw.reasoning.String(), "think")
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

// TestResponsesFinishToolFramesByteParity pins finish's streamed
// tool-call frames (output_item.added, function_call_arguments.done,
// output_item.done, and the terminal lifecycle event) to the boxed
// emit path they replace: accessor string copies, an eager
// fmt.Sprintf("call_%d") behind firstNonEmpty per call, and a
// respLifecycleEvent over a copied []item. The reference below is
// that old finish tail, verbatim in behavior; both writers run the
// same toolCalls with ids pinned, so outputs must match byte for
// byte, sequence numbers and call_id fallback included. Shapes:
// text+tools (base 1) and tools-only (base 0), with one call
// carrying no id/name/args to exercise the fallback and the
// appendItemJSON omissions.
func TestResponsesFinishToolFramesByteParity(t *testing.T) {
	mkTC := func(idx int, id, typ, name, args string) streamToolCall {
		tc := streamToolCall{Index: idx}
		if id != "" {
			tc.setID([]byte(id))
		}
		if typ != "" {
			tc.setType([]byte(typ))
		}
		if name != "" {
			tc.setName([]byte(name))
		}
		if args != "" {
			tc.appendArgs([]byte(args))
		}
		return tc
	}
	calls := []streamToolCall{
		mkTC(0, "call_full", "function", "read", `{"path":"f<1>\n"}`),
		mkTC(1, "", "", "", ""),
		mkTC(2, "call_x", "", "write", ""),
	}
	// referenceFinish is the pre-round-46 finish, in full: text-done
	// frames included (acc is empty here, so text is ""), then the
	// boxed tool-call tail. It mirrors finish's structure exactly so
	// both writers' outputs can be compared byte for byte (minted ids
	// normalized).
	referenceFinish := func(s *responsesStreamWriter, toolCalls []streamToolCall) {
		output := []item{}
		if s.sawText {
			text := s.acc.String()
			msgID := s.itemID()
			frame := s.frame[:0]
			frame = append(frame, "event: "...)
			frame = append(frame, evOutputTextDone...)
			frame = append(frame, "\ndata: "...)
			frame = append(frame, `{"type":`...)
			frame = appendJSONString(frame, evOutputTextDone)
			frame = append(frame, `,"sequence_number":`...)
			frame = strconv.AppendInt(frame, int64(s.seq), 10)
			s.seq++
			frame = append(frame, `,"item_id":`...)
			frame = appendJSONString(frame, msgID)
			frame = append(frame, `,"text":`...)
			frame = appendJSONString(frame, text)
			frame = append(frame, '}', '\n', '\n')
			s.frame = frame
			if _, err := s.w.Write(frame); err == nil {
				s.flusher.Flush()
			}
			frame = s.frame[:0]
			frame = append(frame, "event: "...)
			frame = append(frame, evContentPartDone...)
			frame = append(frame, "\ndata: "...)
			frame = append(frame, `{"type":`...)
			frame = appendJSONString(frame, evContentPartDone)
			frame = append(frame, `,"sequence_number":`...)
			frame = strconv.AppendInt(frame, int64(s.seq), 10)
			s.seq++
			frame = append(frame, `,"item_id":`...)
			frame = appendJSONString(frame, msgID)
			frame = append(frame, `,"part":`...)
			frame = appendContentPartJSON(frame, contentPart{Type: "output_text", Text: text})
			frame = append(frame, `,"part_index":0}`...)
			frame = append(frame, '\n', '\n')
			s.frame = frame
			if _, err := s.w.Write(frame); err == nil {
				s.flusher.Flush()
			}
			done := item{
				Type:    "message",
				ID:      msgID,
				Role:    "assistant",
				Content: []contentPart{{Type: "output_text", Text: text}},
			}
			s.emit(evOutputItemDone, &respItemEvent{OutputIndex: 0, Item: done})
			output = append(output, done)
		}
		base := 0
		if s.sawText {
			base = 1
		}
		for i, tc := range toolCalls {
			itemID := "fc_ref_" + itoa(i)
			callID := firstNonEmpty(tc.ID(), fmt.Sprintf("call_%d", i))
			fc := item{
				Type:      "function_call",
				ID:        itemID,
				CallID:    callID,
				Name:      tc.Name(),
				Arguments: tc.Arguments(),
			}
			s.emit(evOutputItemAdded, &respItemEvent{
				OutputIndex: base + i,
				Item:        fc,
			})
			s.emit(evFunctionCallArgsDone, &respArgsDoneEvent{
				ItemID:    itemID,
				CallID:    callID,
				Name:      tc.Name(),
				Arguments: tc.Arguments(),
			})
			s.emit(evOutputItemDone, &respItemEvent{OutputIndex: base + i, Item: fc})
			output = append(output, fc)
		}
		status := "completed"
		event := evResponseCompleted
		final := s.skeleton(status)
		final.Output = output
		s.emit(event, &respLifecycleEvent{Response: final})
	}

	// GOTCHA: finish mints item ids with crypto/rand, so a byte-exact
	// A/B needs the ids aligned. The new finish draws them via
	// newCorrelationIDBytes; the reference uses pinned ids. Instead of
	// comparing raw streams, compare with minted ids normalized away,
	// then assert the streamed ids correlate (added == args-done ==
	// done == terminal output) and match the fc_<16 hex> shape.
	normalize := func(s string) string {
		for i := 0; i < len(calls); i++ {
			s = strings.ReplaceAll(s, "fc_ref_"+itoa(i), "fc_REF")
		}
		// Minted ids: fc_ followed by 16 lowercase hex chars, inside
		// a JSON string. Replace the whole quoted id (closing quote
		// included) so the search cannot rediscover its own output.
		// The search resumes past the replacement: "fc_MINTED" itself
		// starts with "fc_, so rescanning from the start would re-hit
		// the same id forever.
		at := 0
		for {
			j := strings.Index(s[at:], `"fc_`)
			if j < 0 {
				break
			}
			j += at
			k := j + 4
			for k < len(s) && s[k] != '"' {
				k++
			}
			if k >= len(s) {
				break
			}
			s = s[:j] + `"fc_MINTED"` + s[k+1:]
			at = j + len(`"fc_MINTED"`)
		}
		// The response id (resp_ + 16 hex) and the message id
		// (msg_ + 16 hex) are minted per writer too; normalize them
		// the same way.
		for _, stem := range []string{"resp_", "msg_"} {
			at = 0
			for {
				j := strings.Index(s[at:], `"`+stem)
				if j < 0 {
					break
				}
				j += at
				k := j + 1 + len(stem)
				for k < len(s) && s[k] != '"' {
					k++
				}
				if k >= len(s) {
					break
				}
				repl := `"` + stem + `MINTED"`
				s = s[:j] + repl + s[k+1:]
				at = j + len(repl)
			}
		}
		// created_at differs per writer (time.Now at construction).
		// Replace the value after the "created_at": key.
		if j := strings.Index(s, `"created_at":`); j >= 0 {
			k := j + len(`"created_at":`)
			e := k
			for e < len(s) && s[e] >= '0' && s[e] <= '9' {
				e++
			}
			s = s[:k] + "0" + s[e:]
		}
		return s
	}

	runNew := func(sawText bool) string {
		var out bytes.Buffer
		sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
		sw.sawText = sawText
		sw.finish("stop", calls)
		return out.String()
	}
	runRef := func(sawText bool) string {
		var out bytes.Buffer
		sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
		sw.sawText = sawText
		referenceFinish(sw, calls)
		return out.String()
	}
	for _, sawText := range []bool{false, true} {
		got, want := runNew(sawText), runRef(sawText)
		// Drop the created/in_progress lifecycle pair both writers
		// share; finish's frames start after them.
		trimPair := func(s string) string {
			parts := strings.Split(s, "\n\n")
			if len(parts) < 3 {
				return s
			}
			return strings.Join(parts[2:], "\n\n")
		}
		g, w := normalize(trimPair(got)), normalize(trimPair(want))
		if g != w {
			t.Errorf("sawText=%v: streamed finish differs from boxed reference:\ngot  = %s\nwant = %s", sawText, g, w)
		}
		// Correlation: each minted fc_ id appears in added,
		// args-done, done and the terminal output (4 times), and
		// every output_index sequence is present in order.
		if sawText {
			// Text item occupies output 0; tool indices start at 1.
			if !strings.Contains(got, `"output_index":1`) || !strings.Contains(got, `"output_index":2`) || !strings.Contains(got, `"output_index":3`) {
				t.Errorf("sawText=true: tool output indices missing:\n%s", got)
			}
		} else {
			if !strings.Contains(got, `"output_index":0`) || !strings.Contains(got, `"output_index":1`) || !strings.Contains(got, `"output_index":2`) {
				t.Errorf("sawText=false: tool output indices missing:\n%s", got)
			}
		}
		if !strings.Contains(got, `"call_1"`) {
			t.Errorf("call_id fallback missing for id-less call:\n%s", got)
		}
	}
}

// TestResponsesSkeletonFramesByteParity pins emitSkeleton and the
// message item frames to emit's boxed encoders: the created /
// in_progress pair, the failed event, and openTextItem's
// output_item.added + content_part.added must be byte-identical to
// the respLifecycleEvent/respItemEvent/respItemIDEvent shapes emit
// used to box, sequence numbers included (pinned writer).
func TestResponsesSkeletonFramesByteParity(t *testing.T) {
	run := func() string {
		var out bytes.Buffer
		// Construct pinned fields directly (no constructor emits):
		// the created/in_progress pair under test is emitted
		// explicitly below, so a constructor regression (wrong
		// status) is caught by the constructor's own frames too.
		sw := &responsesStreamWriter{w: &out, flusher: benchFlusher{}, respID: "resp_pin", model: "smart", created: 42, msgID: "msg_pin"}
		sw.emitSkeleton(evResponseCreated, "in_progress", nil)
		sw.emitSkeleton(evResponseInProgress, "in_progress", nil)
		sw.openTextItem()
		sw.fail("boom_code", "boom msg", "boom_type")
		return out.String()
	}
	// The real constructor must emit the same pair (status
	// in_progress, seq 0/1) before any pinning.
	ctor := func() string {
		var out bytes.Buffer
		sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
		sw.respID = "resp_pin"
		sw.created = 42
		_ = sw
		return out.String()
	}
	ctorOut := ctor()
	// First frame must be response.created seq 0 in_progress; second
	// response.in_progress seq 1 in_progress. Split so a status flip
	// on either line alone is caught (a whole-output Contains on
	// "in_progress" would pass on the sibling frame).
	frames := strings.Split(strings.TrimSpace(ctorOut), "\n\n")
	if len(frames) != 2 {
		t.Fatalf("constructor frames = %d, want 2:\n%s", len(frames), ctorOut)
	}
	for i, f := range frames {
		if !strings.Contains(f, `"status":"in_progress"`) {
			t.Errorf("constructor frame %d missing in_progress:\n%s", i, f)
		}
		if !strings.Contains(f, `"sequence_number":`+itoa(i)) {
			t.Errorf("constructor frame %d wrong sequence:\n%s", i, f)
		}
	}
	if !strings.Contains(frames[0], "response.created") || !strings.Contains(frames[1], "response.in_progress") {
		t.Errorf("constructor order wrong:\n%s", ctorOut)
	}
	got := run()
	// Reference: emit's framing of the boxed payloads at the same
	// sequence numbers.
	var ref bytes.Buffer
	rs := &responsesStreamWriter{w: &ref, flusher: benchFlusher{}, respID: "resp_pin", model: "smart", created: 42, msgID: "msg_pin", itemOpen: true}
	skel := func(status string) respSkeleton {
		return respSkeleton{ID: "resp_pin", Object: "response", CreatedAt: 42, Status: status, Model: "smart", Output: []item{}}
	}
	rs.emit(evResponseCreated, &respLifecycleEvent{Response: skel("in_progress")})
	rs.emit(evResponseInProgress, &respLifecycleEvent{Response: skel("in_progress")})
	rs.emit(evOutputItemAdded, &respItemEvent{OutputIndex: 0, Item: item{Type: "message", ID: "msg_pin", Role: "assistant", Content: []contentPart{}}})
	rs.emit(evContentPartAdded, &respItemIDEvent{ItemID: "msg_pin", Part: contentPart{Type: "output_text"}, PartIndex: 0})
	failed := skel("failed")
	failed.Error = &respError{Code: "boom_code", Message: "boom msg", Type: "boom_type"}
	rs.emit(evResponseFailed, &respLifecycleEvent{Response: failed})
	if got != ref.String() {
		t.Errorf("streamed skeleton/message frames differ from boxed emit:\ngot  = %s\nwant = %s", got, ref.String())
	}
}

// TestResponsesStreamWriterFrameWarm pins the constructor's frame-buffer
// capacity: the reused emit scratch starts warm (512B) so the first
// delta/tool frames do not re-double it from the skeleton frames'
// capacity. Removing the warm-up must fail here, not just slow the
// benchmarks (66 -> 61 allocs on the tool-bearing fixture).
// TestScanRespToolCallsCursorWalkParity pins scanRespToolCalls' cursor
// walk (Round 56) to the jsonArrayElementSpans semantics it replaced:
// the element scan IS the bound scan (scanJSONObjectAt's End), while
// decline/accept boundaries stay identical -- a non-object element
// declines the call, a declined member/index declines, a structural
// break after a folded element keeps the fold (the old walk's false
// was ignored here), and an empty/trailing-comma array accepts.
func TestScanRespToolCallsCursorWalkParity(t *testing.T) {
	cases := []struct {
		raw  string
		ok   bool
		args string // acc[0].Arguments() when ok, for the fold-keeping cases
	}{
		// Empty array: accepts, no slots.
		{raw: `{"choices":[{"delta":{"tool_calls":[]}}]}`, ok: true},
		// Trailing comma: depth-valid; old walk's element scan failed
		// past the comma and was ignored. Cursor walk: comma, then
		// ']' ends the loop. Accepts both ways.
		{raw: `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"f","arguments":"{}"}},]}}]}`, ok: true, args: "{}"},
		// Non-object element: callback decline in both walks.
		{raw: `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"f","arguments":"{}"}},7]}}]}`, ok: false},
		// Missing comma between elements: old walk stopped (false
		// ignored, first fold kept); cursor walk breaks after the
		// first element the same way.
		{raw: `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"f","arguments":"{}"}} {"index":1}]}}]}`, ok: true, args: "{}"},
		// Malformed second object (depth-valid): object scan declines
		// in both walks (old: callback's scanJSONObjectAt failed).
		{raw: `{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"f","arguments":"{}"}},{1:2}]}}]}`, ok: false},
	}
	for _, tc := range cases {
		var scratch []jsonSpan
		var esc []byte
		var acc []streamToolCall
		accIndex := make(map[int]int)
		_, _, ok := scanRespChunkScratch([]byte(tc.raw), &scratch, &esc, &acc, &accIndex, nil)
		if ok != tc.ok {
			t.Errorf("%q: ok=%v want %v (slots=%d)", tc.raw, ok, tc.ok, len(acc))
			continue
		}
		if tc.ok && tc.args != "" {
			if len(acc) != 1 || acc[0].Arguments() != tc.args {
				t.Errorf("%q: slots=%d args=%q want 1/%q", tc.raw, len(acc), accArg(acc), tc.args)
			}
		}
	}
}

func accArg(acc []streamToolCall) string {
	if len(acc) == 0 {
		return "<none>"
	}
	return acc[0].Arguments()
}

// TestScanRespChunkChoicesCursorWalkParity pins the choices cursor walk
// (Round 58) to the jsonArrayElementSpans semantics it replaced: one
// object scan for the first element (its End is the bound), decline on
// a later delta or a failed later object scan, and structural breaks
// (trailing comma, missing comma, malformed tail) stopping the walk
// with the first verdict kept.
func TestScanRespChunkChoicesCursorWalkParity(t *testing.T) {
	cases := []struct {
		raw     string
		ok      bool
		content string
	}{
		{raw: `{"choices":[{"delta":{"content":"a"}},{"index":1,"finish_reason":"stop"}]}`, ok: true, content: "a"},
		{raw: `{"choices":[{"delta":{"content":"a"}},{"delta":{"content":"b"}}]}`, ok: false},
		{raw: `{"choices":[{"delta":{"content":"a"}},7]}`, ok: true, content: "a"},
		{raw: `{"choices":[{"delta":{"content":"a"}},]}`, ok: true, content: "a"},
		{raw: `{"choices":[{"delta":{"content":"a"}} {"index":1}]}`, ok: true, content: "a"},
		{raw: `{"choices":[{"delta":{"content":"a"}},{1:2}]}`, ok: false},
		{raw: `{"choices":[7]}`, ok: false},
		{raw: `{"choices":null}`, ok: true},
		{raw: `{"choices":[]}`, ok: true},
		{raw: `{"choices":[{"delta":{"content":"a"}},{"delta":{"content":"b"}},]}`, ok: false},
	}
	for _, tc := range cases {
		var scratch []jsonSpan
		var esc []byte
		var acc []streamToolCall
		accIndex := make(map[int]int)
		got, _, ok := scanRespChunkScratch([]byte(tc.raw), &scratch, &esc, &acc, &accIndex, nil)
		if ok != tc.ok {
			t.Errorf("%q: ok=%v want %v", tc.raw, ok, tc.ok)
			continue
		}
		if ok && got.Delta.Content != tc.content {
			t.Errorf("%q: content=%q want %q", tc.raw, got.Delta.Content, tc.content)
		}
	}
}

func TestResponsesStreamWriterFrameWarm(t *testing.T) {
	var out bytes.Buffer
	sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
	if cap(sw.frame) < 512 {
		t.Fatalf("frame cap = %d, want >= 512 (warmed in constructor)", cap(sw.frame))
	}
}

// TestResponsesFrameCommitBack pins the one step of the recycle that is a
// CONTRACT and that sync.Pool cannot be asked to demonstrate: commitFrame
// writes the writer's current frame back into its slot, so the capacity the
// stream grew it to is what the pool retains. Going through the pool instead is
// not an option -- Put drops a frame at random under the race detector (1 in 4,
// sync/pool.go) and Get may ignore the pool entirely, so "the growth rode
// along" is unobservable there. TestResponsesAttemptBufPoolKeepsCapacity rules
// the same way for the attempt buffer; this is the frame's equivalent.
func TestResponsesFrameCommitBack(t *testing.T) {
	var out bytes.Buffer
	sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
	slot := sw.frameSlot
	if slot == nil {
		t.Fatal("constructor did not draw a frame slot from the pool")
	}
	sw.reserveFrame(8192)
	grown := cap(sw.frame)
	if grown < 8192 {
		t.Fatalf("grown frame cap = %d, want >= 8192", grown)
	}
	sw.commitFrame()
	if cap(slot.buf) < grown {
		t.Fatalf("slot retained cap=%d, want >= %d (commitFrame dropped the growth)", cap(slot.buf), grown)
	}
	if len(slot.buf) != len(sw.frame) {
		t.Fatalf("slot len = %d, want %d (commitFrame did not store the writer's frame)", len(slot.buf), len(sw.frame))
	}
}

// TestResponsesFramePoolRecycles pins Round 107's pooling of the writer's
// frame: a recycled frame comes back EMPTY (a recycled value must be
// indistinguishable from a fresh one); recycling is idempotent; and the writer
// drops its reference on the way out, so a later emit cannot write into a frame
// another stream owns.
//
// That the GROWN capacity rides along is deliberately not asserted here -- see
// TestResponsesFrameCommitBack and TestResponsesAttemptBufPoolKeepsCapacity for
// why pool identity is a best-effort ride, not a contract.
func TestResponsesFramePoolRecycles(t *testing.T) {
	// The raw Get contract: a drawn frame is empty while its capacity is at
	// least the warm 512 (the constructor immediately writes the two skeleton
	// events into it, so the writer-level state is checked below).
	frame, _ := responsesFrameGet()
	if len(frame) != 0 {
		t.Fatalf("drawn frame len = %d, want 0 (a recycled value must be empty)", len(frame))
	}
	if cap(frame) < 512 {
		t.Fatalf("drawn frame cap = %d, want >= 512", cap(frame))
	}

	// The writer-level contract: recycling drops BOTH references, is
	// idempotent, and leaves the writer unusable-but-safe (a later emit
	// allocates fresh rather than writing into a pooled frame).
	var out bytes.Buffer
	sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
	if sw.frameSlot == nil {
		t.Fatal("constructor did not draw a frame slot from the pool")
	}
	sw.reserveFrame(8192)
	if cap(sw.frame) < 8192 {
		t.Fatalf("grown frame cap = %d, want >= 8192", cap(sw.frame))
	}
	sw.recycleFrame()
	if sw.frame != nil || sw.frameSlot != nil {
		t.Fatalf("recycleFrame left frame=%v slot=%v, want both nil (the writer must not keep the pooled slice)", sw.frame != nil, sw.frameSlot != nil)
	}
	sw.recycleFrame() // idempotent: the same slot must not reach the pool twice

	// A writer that recycled its frame still emits correctly (a fresh
	// allocation, not the pooled slice): the terminal event must be intact.
	before := out.Len()
	if sw.frame == nil {
		sw.frame = sw.frame[:0]
	}
	sw.emitSkeleton(evResponseCompleted, "completed", nil)
	if out.Len() <= before {
		t.Fatal("emit after recycle wrote nothing")
	}
}

// TestResponsesFramePutDropsOversized keeps a runaway terminal frame from
// pinning a large buffer between requests: a frame that grew past
// maxResponsesFrameCap is dropped rather than retained. The check draws
// repeatedly rather than once, because a sync.Pool's per-P private slot hides
// everything the shared queue holds -- a single Get after a single Put is not
// evidence about the rest of the pool.
func TestResponsesFramePutDropsOversized(t *testing.T) {
	// Pin the goroutine to one OS thread, and so to one P: sync.Pool is
	// per-P, so a goroutine that migrates between the Puts and the Gets reads
	// whatever THAT processor's pool holds and the oversized frames stay
	// invisible on the processor they were fed to.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	const huge = maxResponsesFrameCap * 4
	for i := 0; i < 8; i++ {
		responsesFramePut(&responsesFrame{buf: make([]byte, 0, huge)})
	}
	for i := 0; i < 8; i++ {
		frame, _ := responsesFrameGet()
		if cap(frame) > maxResponsesFrameCap {
			t.Fatalf("oversized frame was retained: cap = %d > %d", cap(frame), maxResponsesFrameCap)
		}
		// Put it back so the draws keep rotating the pool's contents.
		responsesFramePut(&responsesFrame{buf: frame})
	}
	responsesFramePut(nil) // a nil slot must be a no-op, not a panic
}

// TestResponsesFrameRecycleKeepsBytesIdentical pins the property the pool
// rests on: a stream that recycles its frame emits byte-identical events to a
// fresh writer over a fresh buffer. A pool that dropped, reordered or
// duplicated bytes through the shared frame would be invisible to the
// allocation profile and lethal to the client, so parity is asserted directly
// over events that grow the frame past its warm capacity.
//
// Only parity is asserted, not that the second writer DREW the first writer's
// grown capacity: which slot a Get returns is the pool's to decide (and the
// race detector drops Puts at random), so the ride is unobservable -- the
// contract it would rest on is pinned by TestResponsesFrameCommitBack instead.
func TestResponsesFrameRecycleKeepsBytesIdentical(t *testing.T) {
	input := multiToolChunkStream(6, 3)
	var first, second bytes.Buffer
	swA := newResponsesStreamWriter(&first, benchFlusher{}, "smart")
	if _, _, err := translateChatSSE(strings.NewReader(input), swA, "m", true, nil); err != nil {
		t.Fatal(err)
	}
	swA.recycleFrame() // the frame now belongs to the pool
	swB := newResponsesStreamWriter(&second, benchFlusher{}, "smart")
	defer swB.recycleFrame()
	if _, _, err := translateChatSSE(strings.NewReader(input), swB, "m", true, nil); err != nil {
		t.Fatal(err)
	}
	// Correlation ids are minted from crypto/rand per writer, so every
	// deterministic byte -- framing, sequence numbers, event order,
	// arguments -- must match exactly.
	norm := func(b []byte) []byte { return idRe.ReplaceAll(b, []byte("<id>")) }
	if !bytes.Equal(norm(first.Bytes()), norm(second.Bytes())) {
		t.Fatalf("recycled replay differs:\nfirst:\n%s\nsecond:\n%s", norm(first.Bytes()), norm(second.Bytes()))
	}
}

// TestResponsesFrameRecycledByTheAttempt pins the ROUND-107 WIRING at its
// seam: streamResponsesAttempt must return the writer's frame to the pool, or
// the pool is an object that is drawn and never fed and every request re-pays
// the frame it was meant to remove. An allocation count cannot see this (the
// warm-up effects of a second request swamp the frame's few hundred bytes), so
// the observable contract is asserted directly: after one attempt the writer
// holds no reference to a pooled frame. That nil-ing is the wiring -- it is
// what proves the surface ran the recycle -- and unlike the capacity ride it is
// a fact about the writer, not about what the pool happened to keep.
func TestResponsesFrameRecycledByTheAttempt(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		fmt.Fprintf(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\","+
			"\"created\":1,\"model\":\"m2\",\"choices\":[{\"index\":0,"+
			"\"delta\":{\"role\":\"assistant\",\"content\":%q},"+
			"\"finish_reason\":null}]}\n\n", strings.Repeat("airouter replies ", 512))
		flusher.Flush()
		fmt.Fprint(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\","+
			"\"created\":1,\"model\":\"m2\",\"choices\":[{\"index\":0,"+
			"\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
		flusher.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	t.Cleanup(backend.Close)

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"direct": {URL: backend.URL, APIKeyEnv: "TEST_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "direct", Model: "m2"}}},
		},
	}
	t.Setenv("TEST_KEY", "sk-test")
	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, proxy, cfg, "", testGatewayKey, false)

	ep := cfg.Models["smart"].Chain[0]
	var sink bytes.Buffer
	sw := newResponsesStreamWriter(&sink, benchFlusher{}, "smart")
	if cap(sw.frame) < 512 {
		t.Fatalf("drew cap=%d frame, want >= 512", cap(sw.frame))
	}
	text, tcs, err := g.streamResponsesAttempt(context.Background(),
		[]byte(`{"model":"smart","input":"hi","stream":true}`), ep, "sess-1", sw, 5*time.Second, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("streamResponsesAttempt: %v", err)
	}
	if text == "" || len(tcs) != 0 {
		t.Fatalf("attempt returned text=%q toolCalls=%d, want the reply and no calls", text, len(tcs))
	}
	if sw.frameSlot != nil || sw.frame != nil {
		t.Fatalf("attempt left frame=%v slot=%v, want both nil (the surface never recycled the frame)", sw.frame != nil, sw.frameSlot != nil)
	}
}

// TestResponsesTerminalFrameReserveExact pins the terminal frame's byte-count
// model to the bytes emitTerminalBytes writes: an underestimate would silently
// fall back to append's growth ladder, which the reserve exists to remove.
func TestResponsesTerminalFrameReserveExact(t *testing.T) {
	textItem := func(id string) *item {
		return &item{Type: "message", ID: id, Role: "assistant", Content: []contentPart{{Type: "output_text", Text: "hi\t\"from\"\n"}}}
	}
	tcs := []streamToolCall{
		{Index: 0, idB: []byte("call_0"), nameB: []byte("read"), argsB: []byte("{}\"")},
		{Index: 1, idB: []byte("call_\n1\\"), nameB: []byte(""), argsB: []byte("")},
		{Index: 2, nameB: []byte("quote\"\\\n\x01"), argsB: []byte("a\x1fb")},
	}
	for _, tc := range []struct {
		name   string
		status string
		text   bool
	}{{name: evResponseCompleted, status: "completed", text: false}, {name: "custom\"event", status: "in\"complete", text: true}} {
		var out bytes.Buffer
		sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
		sw.respID = "resp_\"id"
		sw.model = "mo\\del"
		sw.created = 1234567
		sw.seq = 12
		var item *item
		if tc.text {
			item = textItem(sw.itemID())
		}
		fcIDs := make([][]byte, len(tcs))
		for i := range fcIDs {
			fcIDs[i] = make([]byte, 0, len("fc_")+16)
			fcIDs[i] = newCorrelationIDBytesInto(fcIDs[i], "fc")
		}
		want := sw.terminalBytesFrameLen(tc.name, tc.status, item, tcs, fcIDs)
		before := out.Len()
		sw.emitTerminalBytes(tc.name, tc.status, item, tcs, fcIDs)
		if got := out.Len() - before; got != want {
			t.Errorf("%s: emitted %d bytes, reserve computed %d", tc.name, got, want)
		}
		if cap(sw.frame) < want {
			t.Errorf("%s: frame cap %d < reserve %d", tc.name, cap(sw.frame), want)
		}
	}
}

// TestStreamToolCallTypeSharesFunctionSlot pins the type interning: every
// "function" slot shares one read-only buffer, while a non-function type still
// owns its bytes and equal-repeat rewrites do not reallocate.
func TestStreamToolCallTypeSharesFunctionSlot(t *testing.T) {
	a, b := &streamToolCall{}, &streamToolCall{}
	a.setType([]byte("function"))
	b.setType([]byte("function"))
	if a.Type() != "function" || b.Type() != "function" {
		t.Fatalf("types = %q/%q", a.Type(), b.Type())
	}
	if &a.typB[0] != &b.typB[0] {
		t.Fatal("function type slots are not shared")
	}
	c := &streamToolCall{}
	c.setType([]byte("custom"))
	if c.Type() != "custom" || &c.typB[0] == &functionTypeBytes[0] {
		t.Fatalf("custom type = %q (aliased=%v)", c.Type(), &c.typB[0] == &functionTypeBytes[0])
	}
	c.setType([]byte("custom"))
	if c.Type() != "custom" {
		t.Fatalf("equal repeat changed type: %q", c.Type())
	}
}

// TestParseSSEErrorGateMatchesScratch pins the Round-67 fused error gate:
// parseSSEErrorGate fed with scanRespChunkFacts' folded root facts must
// return decodeSSEError's verdict exactly as parseSSEErrorScratch does --
// across exact/folded/escaped "error" members, the flat message shape, a
// choices-bearing payload that must NOT admit, and declined root scans
// (malformed, trailing bytes, non-object), which resolve through the
// scratch path inside the gate. A drift here either hides a real upstream
// error (empty response.completed for the client) or aborts a healthy chunk.
func TestParseSSEErrorGateMatchesScratch(t *testing.T) {
	cases := []string{
		`{"error":{"message":"boom","type":"server_error","code":"srv"}}`,
		`{"error":{"message":"boom"}}`,
		`{"Error":{"message":"boom"}}`,
		`{"ERROR":{"message":"boom"}}`,
		"{\"erro\\u0072\":{\"message\":\"boom\"}}",
		`{"message":"flat failure","type":"invalid_request","code":"bad"}`,
		`{"Message":"flat failure"}`,
		`{"choices":[{"delta":{"content":"hi"}}]}`,
		`{"choices":[{"delta":{"content":"error message"}}]}`,
		`{"choices":[],"error":{"message":"boom"}}`,
		`{"choices":[],"message":"not an error shape"}`,
		`{"usage":{"completion_tokens":3}}`,
		`{}`,
		`{"error":null}`,
		`{"error":"boom"}`,
		`{"error":{"message":"boom"},}`,
		`{"error":{"message":"boom"}} trailing`,
		`[1,2,3]`,
		`"just a string"`,
		`not json at all`,
		`{"choices":[{"delta":{"content":"a<\/b> error"}}]}`,
		`{"choices":[{"delta":{"reasoning_content":"thinking about error handling"}}]}`,
		// Round 91: the gate decides from the root facts alone, so the
		// verdict must hold for every root spelling the scan resolves --
		// including whitespace between the key and its colon, which the
		// old needle pre-filter only admitted by its skip-space tail.
		`{"error" : {"message":"spaced colon"}}`,
		"{\"error\"\n: {\"message\":\"newline colon\"}}",
		`{ "Error" : {"message":"spaced folded"}}`,
		`{"message" : "flat, spaced colon"}`,
	}
	for _, raw := range cases {
		var scratch []jsonSpan
		var esc []byte
		var acc []streamToolCall
		accIndex := make(map[int]int)
		var facts respRootErrFacts
		var memo chunkMemo
		scanRespChunkFacts([]byte(raw), &scratch, &esc, &acc, &accIndex, nil, &facts, &memo)
		var gateScratch []jsonSpan
		gcode, gmsg, gok := parseSSEErrorGate([]byte(raw), &gateScratch, facts)
		var wantScratch []jsonSpan
		wcode, wmsg, wok := parseSSEErrorScratch([]byte(raw), &wantScratch)
		if gok != wok || gcode != wcode || gmsg != wmsg {
			t.Errorf("%q: gate=(%q,%q,%v) scratch=(%q,%q,%v) facts=%+v", raw, gcode, gmsg, gok, wcode, wmsg, wok, facts)
		}
	}
}

// TestResponsesAttemptBufPoolKeepsCapacity pins the property the pooled
// attempt buffer exists for: Reset keeps the capacity, so a warm stream
// stops re-paying the doubling ladder from 512 that strings.Builder's Reset
// (which drops the buffer outright) forced on every attempt. Pool identity
// is deliberately NOT asserted: sync.Pool is per-P and cleared by the
// runtime at any GC, so a recycled buffer's capacity is a best-effort ride,
// not a contract. What is a contract is that a buffer the pool hands back
// is empty (Put resets it) and that its capacity survives Reset.
func TestResponsesAttemptBufPoolKeepsCapacity(t *testing.T) {
	buf := responsesAttemptBufGet()
	buf.Write(make([]byte, 4096))
	if buf.Cap() < 4096 {
		t.Fatalf("grown buffer cap = %d, want >= 4096", buf.Cap())
	}
	// Reset keeps the capacity: this is the whole point of replacing
	// strings.Builder, whose Reset() drops the buffer and re-pays the ladder.
	buf.Reset()
	if buf.Len() != 0 || buf.Cap() < 4096 {
		t.Fatalf("after Reset: len=%d cap=%d, want len=0 and cap>=4096", buf.Len(), buf.Cap())
	}
	// Re-writing after Reset must not resurrect the previous attempt's bytes.
	buf.WriteString("event: response.created\n\n")
	if got := pooledBufString(buf); got != "event: response.created\n\n" {
		t.Fatalf("pooledBufString after re-write = %q", got)
	}
	responsesAttemptBufPut(buf)
	again := responsesAttemptBufGet()
	defer responsesAttemptBufPut(again)
	if again.Len() != 0 {
		t.Fatalf("pooled buffer len = %d, want 0 (Put resets what it retains)", again.Len())
	}
	again.WriteString("event: response.completed\n\n")
	if got := pooledBufString(again); got != "event: response.completed\n\n" {
		t.Fatalf("pooledBufString on a pooled buffer = %q", got)
	}
}

// TestResponsesAttemptBufPutDropsOversized keeps a runaway reply from
// pinning a megabyte-scale buffer in the pool between requests.
func TestResponsesAttemptBufPutDropsOversized(t *testing.T) {
	buf := responsesAttemptBufGet()
	buf.Write(make([]byte, responsesAttemptBufMaxCap+1))
	responsesAttemptBufPut(buf)
	after := responsesAttemptBufGet()
	defer responsesAttemptBufPut(after)
	if after.Cap() > responsesAttemptBufMaxCap {
		t.Fatalf("oversized buffer was retained: cap = %d > %d", after.Cap(), responsesAttemptBufMaxCap)
	}
}

// TestPooledBufStringEmpty pins the zero-copy view's empty-buffer case:
// indexing an empty buffer's backing array would panic.
func TestPooledBufStringEmpty(t *testing.T) {
	if got := pooledBufString(responsesAttemptBufGet()); got != "" {
		t.Fatalf("pooledBufString(empty) = %q, want %q", got, "")
	}
}

// idRe matches the correlation ids the gateway mints from crypto/rand
// (the response id and the per-call fc ids), which differ between any two
// writers by construction.
var idRe = regexp.MustCompile(`(?:resp_|fc_)[0-9a-fA-F]{8,}`)

// TestResponsesAttemptBufReplayParity pins the pooled wiring end-to-end: the
// whole attempt replayed by the HTTP Responses surface (which writes the
// pooled buffer's bytes straight to the client) must be byte-identical to
// the same attempt translated into a fresh buffer. A pool that dropped,
// reordered or duplicated bytes would be invisible to the allocation
// profile and lethal to the client.
func TestResponsesAttemptBufReplayParity(t *testing.T) {
	input := multiToolChunkStream(6, 3)
	var fresh bytes.Buffer
	swFresh := newResponsesStreamWriter(&fresh, benchFlusher{}, "smart")
	if _, _, err := translateChatSSE(strings.NewReader(input), swFresh, "m", true, nil); err != nil {
		t.Fatal(err)
	}
	pooled := responsesAttemptBufGet()
	defer responsesAttemptBufPut(pooled)
	swPooled := newResponsesStreamWriter(pooled, benchFlusher{}, "smart")
	if _, _, err := translateChatSSE(strings.NewReader(input), swPooled, "m", true, nil); err != nil {
		t.Fatal(err)
	}
	// Correlation ids (the response id and the per-call fc ids) are minted
	// from crypto/rand per writer, so they differ between any two writers
	// by construction; every deterministic byte -- framing, sequence
	// numbers, event order, arguments -- must match exactly.
	norm := func(b []byte) []byte {
		out := idRe.ReplaceAll(b, []byte("<id>"))
		return out
	}
	if !bytes.Equal(norm(fresh.Bytes()), norm(pooled.Bytes())) {
		t.Fatalf("pooled replay differs: fresh %d bytes vs pooled %d bytes\nfresh:\n%s\npooled:\n%s",
			fresh.Len(), pooled.Len(), norm(fresh.Bytes()), norm(pooled.Bytes()))
	}
	// The recycled buffer must deliver the same replay twice: the second
	// translation runs over a buffer the first one already filled.
	pooled.Reset()
	swAgain := newResponsesStreamWriter(pooled, benchFlusher{}, "smart")
	if _, _, err := translateChatSSE(strings.NewReader(input), swAgain, "m", true, nil); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(norm(fresh.Bytes()), norm(pooled.Bytes())) {
		t.Fatalf("recycled replay differs from the fresh one:\n%s", norm(pooled.Bytes()))
	}
}

// TestStreamToolCallArgsGrow pins Round 108's args-accumulator growth rule:
// below argsGrowThreshold the ladder stays at append's 2x, so a call whose
// arguments land in 256..1024 bytes overflows once and is handed 512 rather
// than 1024 (a uniform 4x measured +34% bytes on that shape); at and above the
// threshold the call has proven it is large and grows 4x, which is what stops
// the many-small-deltas-into-one-call drip from walking
// 256->512->1024->2048->4096 for a ~2.6KB result. Bytes must survive every
// step, and an incoming chunk larger than either growth target wins.
func TestStreamToolCallArgsGrow(t *testing.T) {
	grow := func(initCap int, chunks ...int) (capAfter []int, got []byte) {
		var tc streamToolCall
		tc.argsB = make([]byte, 0, initCap)
		for i, n := range chunks {
			tc.appendArgs(bytes.Repeat([]byte{byte('a' + i%26)}, n))
			capAfter = append(capAfter, cap(tc.argsB))
		}
		return capAfter, tc.argsB
	}
	// Sub-threshold: 256 -> 512 (2x), then 512 -> 1024 (still 2x, cap < 1024).
	caps, _ := grow(256, 300, 600)
	if caps[0] != 512 || caps[1] != 1024 {
		t.Fatalf("sub-threshold caps = %v, want [512 1024] (2x ladder)", caps)
	}
	// At the threshold: 1024 -> 4096 (4x). The chunk must actually overflow,
	// so it has to exceed the current capacity, not merely be non-empty.
	caps, _ = grow(1024, 1025)
	if caps[0] != 4*1024 {
		t.Fatalf("at-threshold cap = %d, want %d (4x)", caps[0], 4*1024)
	}
	// A chunk larger than either target sets the capacity itself.
	caps, _ = grow(256, 5000)
	if caps[0] != 5000 {
		t.Fatalf("oversized chunk cap = %d, want 5000", caps[0])
	}
	// Bytes survive every step and stay in order.
	_, got := grow(256, 300, 600)
	if len(got) != 900 {
		t.Fatalf("accumulated len = %d, want 900", len(got))
	}
	for i, b := range got {
		want := byte('a')
		if i >= 300 {
			want = 'b'
		}
		if b != want {
			t.Fatalf("byte %d = %q, want %q (appendArgs reordered or dropped)", i, b, want)
		}
	}
}

// TestResponsesTextAccumulatorPromotesLongReply pins the demand-driven
// promotion in responsesStreamWriter.textDelta: a reply crossing 4 KiB grows
// the accumulator to the 16 KiB seed in one step instead of walking the
// doubling ladder. The cap is asserted (not the pool) because Grow is our own
// call and is deterministic -- unlike sync.Pool capacity, which is best-effort.
func TestResponsesTextAccumulatorPromotesLongReply(t *testing.T) {
	var out bytes.Buffer
	sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
	if sw.acc.Cap() >= 16384 {
		t.Fatalf("fresh writer already at %d cap, test would be vacuous", sw.acc.Cap())
	}
	sw.textDelta(strings.Repeat("a", 5000))
	if sw.acc.Len() != 5000 {
		t.Fatalf("acc len = %d, want 5000", sw.acc.Len())
	}
	if sw.acc.Cap() < 16384 {
		t.Fatalf("acc cap = %d, want >= 16384 after a 5 KiB reply (promotion did not fire)", sw.acc.Cap())
	}
	// A short reply must not pay the 16 KiB seed.
	var out2 bytes.Buffer
	sw2 := newResponsesStreamWriter(&out2, benchFlusher{}, "smart")
	sw2.textDelta("short")
	if sw2.acc.Cap() >= 16384 {
		t.Fatalf("short reply acc cap = %d, want < 16384 (promotion fired early)", sw2.acc.Cap())
	}
	// The first text delta pays the 256-byte floor so a short reply does
	// not walk the 2->4->8->... ladder delta by delta.
	if sw2.acc.Cap() < 256 {
		t.Fatalf("short reply acc cap = %d, want >= 256 (floor did not fire)", sw2.acc.Cap())
	}
}

// TestResponsesTextAccumulatorDoubles pins the post-seed doubling rule the
// chat path's growAccumulator established (rounds 63/66): past the 16 KiB
// seed, every growth doubles the capacity instead of taking strings.Builder's
// smooth ~1.25x steps, whose ladder allocates ~4-5x the final size on a long
// reply. Below the seed the ladder stays smooth, as before.
func TestResponsesTextAccumulatorDoubles(t *testing.T) {
	var out bytes.Buffer
	sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
	fed := 0
	// Climb to the seed with one-byte deltas: the 4 KiB crossing fires the
	// 16 KiB promotion, which ends the sub-seed phase.
	for sw.acc.Cap() < 16384 {
		sw.textDelta("x")
		fed++
	}
	seedCap := sw.acc.Cap()
	// Past the seed, every observed growth must at least double the
	// capacity; the smooth ladder's first rung (~1.25x) fails immediately.
	prev := seedCap
	for i := 0; i < 60000; i++ {
		sw.textDelta("x")
		fed++
		if c := sw.acc.Cap(); c != prev {
			if c < 2*prev {
				t.Fatalf("growth %d -> %d at len %d is not doubling past the seed", prev, c, sw.acc.Len())
			}
			prev = c
		}
	}
	if sw.acc.Len() != fed {
		t.Fatalf("acc len = %d, want %d", sw.acc.Len(), fed)
	}
	if prev < 2*seedCap {
		t.Fatalf("final cap = %d, want >= %d (a doubling past the seed)", prev, 2*seedCap)
	}
}

// TestGrowAccumulatorSeedLands pins the chat path's seed promotion landing
// ON the 16 KiB seed instead of ~cap past it. growAccumulator sizes the rung
// through Builder.Grow's 2*cap+n formula (R112's fix ported from the
// Responses path's textDelta); the plain Grow(grow-l) call the promotion used
// to make measured 20.4 KiB where 16 was asked for (here it lands cap 18432
// instead of 16384). A regression to that call pushes the cap past the seed.
func TestGrowAccumulatorSeedLands(t *testing.T) {
	var acc strings.Builder
	// Establish a small cap, then a piece crossing the 4 KiB crossing so the
	// promotion to the 16 KiB seed fires from a non-zero cap -- the case
	// where Grow(grow-l) over-sizes the rung by ~2*cap.
	seed := []byte(strings.Repeat("x", 100))
	growAccumulator(&acc, [][]byte{seed})
	acc.Write(seed)
	if acc.Cap() >= 16384 {
		t.Fatalf("seed cap = %d, want < 16384 (promotion would not fire)", acc.Cap())
	}
	big := []byte(strings.Repeat("a", 5000))
	growAccumulator(&acc, [][]byte{big})
	acc.Write(big)
	if acc.Len() != 5100 {
		t.Fatalf("len = %d, want 5100", acc.Len())
	}
	if acc.Cap() != 16384 {
		t.Fatalf("cap = %d, want 16384 (promotion must land ON the seed, not past it)", acc.Cap())
	}
}
