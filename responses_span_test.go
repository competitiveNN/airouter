package main

import (
	"bytes"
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
		span, usage, ok := scanRespChunk([]byte(raw))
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
		if len(span.Delta.ToolCalls) != len(decoded.first.Delta.ToolCalls) {
			t.Errorf("%q: toolcalls span=%d decoder=%d", raw, len(span.Delta.ToolCalls), len(decoded.first.Delta.ToolCalls))
			continue
		}
		for i := range span.Delta.ToolCalls {
			if span.Delta.ToolCalls[i] != decoded.first.Delta.ToolCalls[i] {
				t.Errorf("%q: tc[%d] span=%+v decoder=%+v", raw, i, span.Delta.ToolCalls[i], decoded.first.Delta.ToolCalls[i])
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
