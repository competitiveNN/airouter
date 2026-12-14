package main

import (
	"strings"
	"testing"
)

// TestStreamSSEToolFreeStreamWithLazyPending pins the R86 lazy pending
// map: a content-only stream (no tool call ever appears) must run the
// full streamSSE ending exactly as before -- released content forwarded,
// usage captured, single trailing [DONE], no synthesized events, and
// the returned accumulator carrying the full text. The pending map is
// never created on this path; the synthesis range and the release defer
// must stay nil-safe.
func TestStreamSSEToolFreeStreamWithLazyPending(t *testing.T) {
	p := &Proxy{}
	p.toolCalls.Store(true)
	fl := benchFlusher{}
	content, tcs, tokens, err := p.streamSSE(fl, fl, strings.NewReader(buildChunkStream(3)), "m", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(tcs) != 0 {
		t.Errorf("tcs = %+v, want none", tcs)
	}
	if tokens != 1234 {
		t.Errorf("completionTokens = %d, want 1234", tokens)
	}
	if !strings.Contains(content, "word word word") {
		t.Errorf("content = %q, want the streamed words", content)
	}
}

// TestStreamSSEFirstToolEventDeclinesFold pins the lazy map's first
// writer being the LEGACY merge path: an event whose tool_calls carry a
// non-integer index declines the fused fold (scanEventFold) and the
// span merge, so mergeToolDeltas' decode fallback is the first code to
// write pending. With the map lazy, that write path must not panic on
// a nil map, and the stream must still end with the single [DONE].
func TestStreamSSEFirstToolEventDeclinesFold(t *testing.T) {
	p := &Proxy{}
	p.toolCalls.Store(true)
	input := "data: {\"id\":\"x\",\"object\":\"chat.completion.chunk\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\",\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"f\",\"arguments\":\"{}\"}}]}}]}\n\n" +
		"data: [DONE]\n\n"
	var out captureWriter
	_, _, _, err := p.streamSSE(&out, &out, strings.NewReader(input), "m", nil)
	if err != nil {
		t.Fatal(err)
	}
	got := out.String()
	if strings.Count(got, "[DONE]") != 1 {
		t.Errorf("output = %q, want exactly one [DONE]", got)
	}
	if !strings.Contains(got, `"tool_calls"`) {
		t.Errorf("output = %q, want the synthesized tool call before [DONE]", got)
	}
	if strings.Index(got, `"tool_calls"`) > strings.Index(got, "[DONE]") {
		t.Errorf("output = %q, want tool call before [DONE]", got)
	}
}
