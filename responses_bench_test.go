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
