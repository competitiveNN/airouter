package main

import (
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
	// One pooled attempt buffer for the whole run, Reset per iteration:
	// the production surfaces (responses_api.go, responses_ws.go) draw
	// theirs from responsesAttemptBufPool, so the bench measures the warm
	// buffer a steady-state request pays rather than a cold one per
	// iteration.
	out := responsesAttemptBufGet()
	defer responsesAttemptBufPut(out)
	for i := 0; i < b.N; i++ {
		out.Reset()
		sw := newResponsesStreamWriter(out, benchFlusher{}, "smart")
		if _, _, err := translateChatSSE(strings.NewReader(input), sw, "m", false, nil); err != nil {
			b.Fatal(err)
		}
		// Production recycles the frame at the end of the attempt
		// (streamResponsesAttempt defers sw.recycleFrame), so the bench has to
		// too or it measures a fresh frame per iteration and hides the pool.
		sw.recycleFrame()
	}
}

// BenchmarkTranslateChatSSEToolBearing is the same stream through the
// tool-bearing shape with -tool-calls on.
func BenchmarkTranslateChatSSEToolBearing(b *testing.B) {
	input := toolBearingChunkStream(200)
	b.ReportAllocs()
	b.ResetTimer()
	out := responsesAttemptBufGet()
	defer responsesAttemptBufPut(out)
	for i := 0; i < b.N; i++ {
		out.Reset()
		sw := newResponsesStreamWriter(out, benchFlusher{}, "smart")
		if _, _, err := translateChatSSE(strings.NewReader(input), sw, "m", true, nil); err != nil {
			b.Fatal(err)
		}
		sw.recycleFrame()
	}
}

// multiToolChunkStream is a stream with `calls` distinct tool-call
// indices, each accumulated over `deltas` deltas.
func multiToolChunkStream(calls, deltas int) string {
	var sb strings.Builder
	sb.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n")
	for c := 0; c < calls; c++ {
		for d := 0; d < deltas; d++ {
			sb.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":` +
				itoa(c) + `,"id":"call_` + itoa(c) + `","type":"function","function":{"name":"read","arguments":"{\"path\":\"f` + itoa(d) + `\"}"}}]}}]}` + "\n\n")
		}
	}
	sb.WriteString("data: [DONE]\n\n")
	return sb.String()
}

// BenchmarkTranslateChatSSEMultiTool is the multi-tool-call shape: 5, 20
// and 50 distinct tool-call indices, each accumulated over 4 deltas. It is
// the fixture the fresh-target arguments pre-grow (argsPeak) exists for --
// the single-index ToolBearing stream never creates a second call, so its
// peak is exercised only once and the pre-grow is invisible there.
//
// The call-count variants are the guard for a REJECTED candidate: pre-sizing
// the tool-call accumulator to 64 slots once a stream proves tool-heavy
// (>=4 calls, the chat path's proxy.go R89 bet). Measured A/B on this bench
// (2026-12-15, everything else held constant): calls=5 became 127% more
// bytes/op (4626 -> 10526), calls=20 was flat, calls=50 won 23%. A trade
// that taxes the common parallel-call turn to speed up the 50-call extreme
// is not a trade, so the accumulator keeps its doubling ladder; a future
// change has to beat the LADDER on every shape below before it replaces it.
func BenchmarkTranslateChatSSEMultiTool(b *testing.B) {
	for _, calls := range []int{5, 20, 50} {
		input := multiToolChunkStream(calls, 4)
		b.Run("calls="+itoa(calls), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			out := responsesAttemptBufGet()
			defer responsesAttemptBufPut(out)
			for i := 0; i < b.N; i++ {
				out.Reset()
				sw := newResponsesStreamWriter(out, benchFlusher{}, "smart")
				if _, _, err := translateChatSSE(strings.NewReader(input), sw, "m", true, nil); err != nil {
					b.Fatal(err)
				}
				sw.recycleFrame()
			}
		})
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
