package main

import (
	"bytes"
	"strings"
	"testing"
)

// BenchmarkTranslateChatSSE measures the Responses surface's per-event
// translation: error probe, patch/scrub gates, full chunk decode, and
// Responses event emission into a discard writer with real flushing.
func BenchmarkTranslateChatSSE(b *testing.B) {
	input := buildChunkStream(200)
	b.SetBytes(int64(len(input)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var out bytes.Buffer
		sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
		if _, _, err := translateChatSSE(strings.NewReader(input), sw, "m", false, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkTranslateChatSSEToolBearing is the same stream through the
// tool-bearing shape with -tool-calls on.
func BenchmarkTranslateChatSSEToolBearing(b *testing.B) {
	input := toolBearingChunkStream(200)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var out bytes.Buffer
		sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
		if _, _, err := translateChatSSE(strings.NewReader(input), sw, "m", true, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkTranslateChatSSEMultiTool is the multi-tool-call shape: 50
// distinct tool-call indices, each accumulated over 4 deltas. It is the
// fixture the fresh-target arguments pre-grow (argsPeak) exists for --
// the single-index ToolBearing stream never creates a second call, so
// its peak is exercised only once and the pre-grow is invisible there.
func BenchmarkTranslateChatSSEMultiTool(b *testing.B) {
	var sb strings.Builder
	sb.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n")
	for c := 0; c < 50; c++ {
		for d := 0; d < 4; d++ {
			sb.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":` +
				itoa(c) + `,"id":"call_` + itoa(c) + `","type":"function","function":{"name":"read","arguments":"{\"path\":\"f` + itoa(d) + `\"}"}}]}}]}` + "\n\n")
		}
	}
	sb.WriteString("data: [DONE]\n\n")
	input := sb.String()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var out bytes.Buffer
		sw := newResponsesStreamWriter(&out, benchFlusher{}, "smart")
		if _, _, err := translateChatSSE(strings.NewReader(input), sw, "m", true, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
