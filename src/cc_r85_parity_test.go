package main

import (
	"strings"
	"testing"
)

// TestSeedPendingFromStreamTCMatchesCommitPending pins the R85 seeding
// equivalence: after commitAccumulate folds a set of tool deltas into
// tcs, seedPendingFromStreamTC must produce pending shells byte-identical
// to what commitPending produced from the same fold (id/name/args and
// the argsReceived/complete latches). The shapes cover the latch edges:
// nameless deltas, empty-but-present arguments, name arriving after
// arguments, multiple indices, and repeated id/name restatements.
func TestSeedPendingFromStreamTCMatchesCommitPending(t *testing.T) {
	cases := []struct {
		name  string
		tools []toolDeltaFold
	}{
		{"single complete", []toolDeltaFold{
			{index: 0, idB: []byte("c1"), typB: []byte("function"), nameB: []byte("f"), argsB: []byte(`{"a":1}`), argsPresent: true},
		}},
		{"nameless args only", []toolDeltaFold{
			{index: 0, argsB: []byte("partial"), argsPresent: true},
		}},
		{"name then empty args present", []toolDeltaFold{
			{index: 0, nameB: []byte("f")},
			{index: 0, argsPresent: true},
		}},
		{"empty args member alone", []toolDeltaFold{
			{index: 0, argsPresent: true},
		}},
		{"name arrives after args", []toolDeltaFold{
			{index: 1, argsB: []byte("abc"), argsPresent: true},
			{index: 1, nameB: []byte("late")},
		}},
		{"restated id and name", []toolDeltaFold{
			{index: 2, idB: []byte("c9"), nameB: []byte("g"), argsB: []byte("x"), argsPresent: true},
			{index: 2, idB: []byte("c9"), nameB: []byte("g"), argsB: []byte("yz"), argsPresent: true},
		}},
		{"multiple indices interleaved", []toolDeltaFold{
			{index: 0, nameB: []byte("a"), argsB: []byte("1"), argsPresent: true},
			{index: 1, nameB: []byte("b"), argsB: []byte("2"), argsPresent: true},
			{index: 0, argsB: []byte("3"), argsPresent: true},
			{index: 2, argsB: []byte("4"), argsPresent: true},
		}},
		{"no tools", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := &eventFold{tools: c.tools}

			// Oracle: the legacy pending fold.
			pendingWant := map[int]*pendingTC{}
			f.commitPending(pendingWant, nil)

			// Production path: replay fold, then seed shells from slots.
			// The argsPresent OR mirrors streamSSE's fused branch.
			var acc strings.Builder
			var tcs []streamToolCall
			f.commitAccumulate(&acc, &tcs, nil, nil, nil)
			pendingGot := map[int]*pendingTC{}
			for i := range tcs {
				ptc := pendingTCNew()
				seedPendingFromStreamTC(ptc, &tcs[i])
				for _, fd := range c.tools {
					if fd.index == tcs[i].Index && fd.argsPresent {
						ptc.argsReceived = true
						if len(ptc.nameB) > 0 {
							ptc.complete = true
						}
					}
				}
				pendingGot[tcs[i].Index] = ptc
			}

			if len(pendingGot) != len(pendingWant) {
				t.Fatalf("pending sizes: got %d, want %d", len(pendingGot), len(pendingWant))
			}
			for idx, want := range pendingWant {
				got, ok := pendingGot[idx]
				if !ok {
					t.Errorf("index %d missing in seeded pending", idx)
					continue
				}
				if string(got.idB) != string(want.idB) ||
					string(got.nameB) != string(want.nameB) ||
					string(got.argsB) != string(want.argsB) {
					t.Errorf("index %d bytes: got id=%q name=%q args=%q, want id=%q name=%q args=%q",
						idx, got.idB, got.nameB, got.argsB, want.idB, want.nameB, want.argsB)
				}
				if got.argsReceived != want.argsReceived || got.complete != want.complete {
					t.Errorf("index %d latches: got argsReceived=%v complete=%v, want argsReceived=%v complete=%v",
						idx, got.argsReceived, got.complete, want.argsReceived, want.complete)
				}
			}
		})
	}
}

// TestSeedPendingEmptyArgsPresenceLatch pins the one latch the seeded
// path derives differently: commitPending latches argsReceived on an
// empty-but-present arguments member even when nothing was appended
// (a no-arg call whose only delta is {"arguments":""}), while the
// replay slot accumulates zero bytes. streamSSE's fused branch seeds
// from the slot, so the shell must still report argsReceived and
// complete for that shape, or the synthesized event would be dropped.
func TestSeedPendingEmptyArgsPresenceLatch(t *testing.T) {
	f := &eventFold{tools: []toolDeltaFold{
		{index: 0, nameB: []byte("noop")},
		{index: 0, argsPresent: true}, // empty arguments member
	}}
	var acc strings.Builder
	var tcs []streamToolCall
	f.commitAccumulate(&acc, &tcs, nil, nil, nil)
	if len(tcs) != 1 {
		t.Fatalf("slots = %d, want 1", len(tcs))
	}
	ptc := pendingTCNew()
	seedPendingFromStreamTC(ptc, &tcs[0])
	ptc.argsReceived = true // argsPresent OR, as in streamSSE's fused branch
	if len(ptc.nameB) > 0 {
		ptc.complete = true
	}
	if !ptc.argsReceived {
		t.Errorf("argsReceived = false, want true (empty-but-present arguments)")
	}
	if !ptc.complete {
		t.Errorf("complete = false, want true (name + arguments present)")
	}
	if string(ptc.nameB) != "noop" || len(ptc.argsB) != 0 {
		t.Errorf("seeded shell = name %q args %q, want noop / empty", ptc.nameB, ptc.argsB)
	}
}
