package main

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// manyIndexStream builds a tool-bearing stream with `calls` distinct
// indices, each over `deltas` argument chunks, ids/names/args keyed by
// the index so a slot mix-up is visible in the output bytes.
func manyIndexStream(calls, deltas int) string {
	var sb strings.Builder
	sb.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n")
	for c := 0; c < calls; c++ {
		for d := 0; d < deltas; d++ {
			fmt.Fprintf(&sb, `data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":%d,"id":"call_%d","type":"function","function":{"name":"tool_%d","arguments":"arg%d_%d"}}]}}]}`+"\n\n", c, c, c, c, d)
		}
	}
	sb.WriteString("data: [DONE]\n\n")
	return sb.String()
}

// TestStreamTCIndexPromotedMapResolvesSlots pins the promoted map
// itself: after promotion a lookup must answer the right slot, and a
// lookup miss must still linear-scan. This is the assertion the
// end-to-end equivalence test cannot make — slotFor validates map
// hits against the slice, so a wrong backfill self-heals through
// the scan and no output byte changes; only the map's own contents
// can be pinned here.
func TestStreamTCIndexPromotedMapResolvesSlots(t *testing.T) {
	var tcs []streamToolCall
	for i := 0; i < 6; i++ {
		tcs = append(tcs, streamToolCall{Index: i * 3})
	}
	m := make(streamTCIndex, 16)
	for i := range tcs {
		m[tcs[i].Index] = i
	}
	for i, tc := range tcs {
		pos, fresh := m.slotFor(&tcs, tc.Index)
		if fresh || pos != i {
			t.Fatalf("slotFor(%d) = (%d,%v), want (%d,false)", tc.Index, pos, fresh, i)
		}
		if got, ok := m.lookup(tc.Index); !ok || got != i {
			t.Fatalf("lookup(%d) = (%d,%v), want (%d,true)", tc.Index, got, ok, i)
		}
	}
	// A corrupt entry (wrong slot) must be rejected by the slice
	// validation in slotFor and repaired by the scan.
	m[tcs[2].Index] = 0
	pos, fresh := m.slotFor(&tcs, tcs[2].Index)
	if fresh || pos != 2 {
		t.Fatalf("slotFor(corrupt) = (%d,%v), want (2,false)", pos, fresh)
	}
	if got, ok := m.lookup(tcs[2].Index); !ok || got != 2 {
		t.Fatalf("lookup after repair = (%d,%v), want (2,true)", got, ok)
	}
	// A patch/scrub tail slot appended without observe still resolves.
	tcs = append(tcs, streamToolCall{Index: 99})
	pos, fresh = m.slotFor(&tcs, 99)
	if fresh || pos != len(tcs)-1 {
		t.Fatalf("slotFor(tail 99) = (%d,%v), want (%d,false)", pos, fresh, len(tcs)-1)
	}
	if got, ok := m.lookup(99); !ok || got != len(tcs)-1 {
		t.Fatalf("lookup(99) = (%d,%v), want (%d,true)", got, ok, len(tcs)-1)
	}
}

// TestStreamSSEManyIndicesPromotionEquivalence pins the R78 delayed
// streamTCIndex promotion: streams stay on the nil-map linear scan
// until the fourth slot, then promote. Every stream shape — below,
// at, and far above the threshold, with both flag values — must fold
// into the same accumulator slots and emit the same synthesized
// calls as the pre-R78 eager-map behavior. A promotion defect (a
// stale or unpopulated map) shows up as merged arguments, wrong
// names, or duplicated slots.
func TestStreamSSEManyIndicesPromotionEquivalence(t *testing.T) {
	for _, calls := range []int{1, 3, 4, 5, 50} {
		for _, enabled := range []bool{true, false} {
			input := manyIndexStream(calls, 3)
			p := &Proxy{}
			p.SetToolCalls(enabled)
			buf := &bytes.Buffer{}
			fl := &testFlusher{buf}
			_, tcs, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil)
			if err != nil {
				t.Fatalf("calls=%d enabled=%v: streamSSE: %v", calls, enabled, err)
			}
			if len(tcs) != calls {
				t.Fatalf("calls=%d enabled=%v: got %d slots, want %d (%+v)", calls, enabled, len(tcs), calls, tcs)
			}
			for i, tc := range tcs {
				wantArgs := fmt.Sprintf("arg%d_0arg%d_1arg%d_2", i, i, i)
				if tc.Index != i {
					t.Errorf("calls=%d enabled=%v: slot[%d].Index=%d, want %d", calls, enabled, i, tc.Index, i)
				}
				if tc.Name() != fmt.Sprintf("tool_%d", i) {
					t.Errorf("calls=%d enabled=%v: slot[%d].Name=%q, want tool_%d", calls, enabled, i, tc.Name(), i)
				}
				if tc.Arguments() != wantArgs {
					t.Errorf("calls=%d enabled=%v: slot[%d].Arguments=%q, want %q", calls, enabled, i, tc.Arguments(), wantArgs)
				}
			}
			if enabled {
				out := buf.String()
				for c := 0; c < calls; c++ {
					if !strings.Contains(out, fmt.Sprintf(`"name":"tool_%d"`, c)) {
						t.Errorf("calls=%d: client stream missing tool_%d\n%s", calls, c, out)
					}
				}
				if n := strings.Count(out, "[DONE]"); n != 1 {
					t.Errorf("calls=%d: %d [DONE] sentinels, want exactly 1", calls, n)
				}
			}
		}
	}
}
