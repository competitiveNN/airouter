package main

import (
	"fmt"
	"testing"
	"time"
	"unsafe"
)

// TestAttemptTickCompactRowSize pins the in-memory representation of a
// dashboard tick to the compact row layout. The ring is the dominant
// long-lived heap consumer (a full 7-day ring is ~10080 ticks), so drifting
// back to seven eagerly-allocated maps per tick would multiply gateway memory
// several-fold. This test fails if the per-row or per-tick structural size
// grows past the budget, or if a tick stops storing its data in the row slice.
//
// The budget counts the struct headers and the rows backing array — the
// memory the tick itself owns. Endpoint/key string bytes are shared with the
// label interning and are not owned by the row, so they are excluded.
func TestAttemptTickCompactRowSize(t *testing.T) {
	const endpoints = 5 // the live journal average is ~5.1 endpoints/tick

	tick := newAttemptTick()
	tick.start = time.Now().Truncate(time.Minute)
	for i := 0; i < endpoints; i++ {
		ep := fmt.Sprintf("prov%d:model-%d", i, i)
		key := singleLabelKey("endpoint", ep)
		idx := tick.ensureRowExists(key, ep)
		tick.rows[idx].attempts = int64(100 + i)
		tick.rows[idx].failures = int64(i)
		tick.rows[idx].tokens = int64(1000 + i)
		tick.rows[idx].latencyNS = int64(50_000_000)
		tick.rows[idx].activeTicks = 1
		tick.rows[idx].hist[0] = int64(100 + i)
	}

	if got := len(tick.rows); got != endpoints {
		t.Fatalf("rows = %d, want %d (data must live in the compact row slice)", got, endpoints)
	}

	// Structural bytes owned by one populated tick: the attemptTick header
	// plus the rows backing array. The index map is built at the threshold
	// and adds a bounded, small overhead; it is not part of this budget.
	rowSize := unsafe.Sizeof(tickRow{})
	tickSize := unsafe.Sizeof(attemptTick{})
	backing := uintptr(endpoints) * rowSize
	structural := tickSize + backing

	const perTickBudget = 2048 // bytes; old seven-map shape was ~3.6 KB for 5 endpoints
	if structural > perTickBudget {
		t.Errorf("populated tick structural size = %d bytes, budget %d; "+
			"the ring may be drifting back to a map-per-counter layout "+
			"(rowSize=%d, tickSize=%d, endpoints=%d)",
			structural, perTickBudget, rowSize, tickSize, endpoints)
	}

	// A full 7-day ring at this density must stay comfortably under the
	// 20 MB gateway memory goal. 10080 ticks * budget is the conservative
	// ceiling; the real number is lower because most ticks are sparse.
	const ringTicks = 10080
	if fullRing := ringTicks * structural; fullRing > 20*1024*1024 {
		t.Errorf("full ring structural estimate = %d bytes, over the 20 MB goal", fullRing)
	}
}

// TestAttemptTickIndexThreshold pins the linear-scan → index transition.
// Small ticks (the common case: ~5 endpoints) stay index-free to avoid a map
// allocation per minute; large pathological ticks build the index once so
// lookup never degrades to a long linear scan.
func TestAttemptTickIndexThreshold(t *testing.T) {
	tick := newAttemptTick()
	if tick.index != nil {
		t.Fatal("new tick must not allocate an index map")
	}

	// Below threshold: linear scan, no index.
	for i := 0; i < tickIndexFrom-1; i++ {
		ep := fmt.Sprintf("prov:model-%d", i)
		key := singleLabelKey("endpoint", ep)
		tick.ensureRowExists(key, ep)
	}
	if tick.index != nil {
		t.Errorf("index built below threshold (%d rows); want nil until %d", len(tick.rows), tickIndexFrom)
	}

	// Reaching the threshold builds the index.
	ep := "prov:model-threshold"
	key := singleLabelKey("endpoint", ep)
	tick.ensureRowExists(key, ep)
	if len(tick.rows) != tickIndexFrom {
		t.Fatalf("rows = %d, want %d", len(tick.rows), tickIndexFrom)
	}
	if tick.index == nil {
		t.Fatalf("index not built at threshold (%d rows)", tickIndexFrom)
	}

	// Lookup through the index returns the same row and updates it.
	idx := tick.ensureRowExists(key, ep)
	if tick.rows[idx].endpoint != ep {
		t.Errorf("index lookup returned wrong row: endpoint = %q, want %q", tick.rows[idx].endpoint, ep)
	}
	tick.rows[idx].attempts++
	if got := tick.rows[idx].attempts; got != 1 {
		t.Errorf("attempts after increment = %d, want 1", got)
	}

	// A brand-new key past the threshold is added to the existing index.
	ep2 := "prov:model-extra"
	key2 := singleLabelKey("endpoint", ep2)
	idx2 := tick.ensureRowExists(key2, ep2)
	if tick.index[key2] != int32(idx2) {
		t.Errorf("new key not added to index: index[%v] = %d, want %d", key2, tick.index[key2], idx2)
	}
}

// TestAttemptTickCloneIsRowBacked ensures clone produces an independent copy
// of the row slice (and index) so the dashboard can aggregate the still-filling
// tick outside the metrics lock without racing request-path writes.
func TestAttemptTickCloneIsRowBacked(t *testing.T) {
	tick := newAttemptTick()
	ep := "prov:model"
	key := singleLabelKey("endpoint", ep)
	idx := tick.ensureRowExists(key, ep)
	tick.rows[idx].attempts = 42

	c := tick.clone()
	if c == nil {
		t.Fatal("clone returned nil")
	}
	if len(c.rows) != len(tick.rows) {
		t.Fatalf("clone rows = %d, want %d", len(c.rows), len(tick.rows))
	}
	// Mutate the original; the clone must not observe it.
	tick.rows[idx].attempts = 99
	if got := c.rows[idx].attempts; got != 42 {
		t.Errorf("clone aliased original rows: got %d, want 42 (deep copy required)", got)
	}
}

// TestAdvanceRingTickFinalizesCompletedTick pins the tick-finalization
// behavior of advanceRingTickLocked: when a tick's rows backing array was
// grown by append (cap > len), advancing the ring compacts it to an exact-
// length slice and releases the lazy index, freeing retained capacity and
// map memory without touching the hot record path.
func TestAdvanceRingTickFinalizesCompletedTick(t *testing.T) {
	m := NewMetrics()
	m.attemptRing = make([]*attemptTick, dashboardRingLen)
	m.attemptRingNow = 0
	m.attemptRing[0] = newAttemptTick()
	m.attemptRing[0].start = time.Now().Truncate(time.Minute)

	ep := "prov:model-finalize"
	key := singleLabelKey("endpoint", ep)

	// Grow rows past the linear-scan threshold so an index map is built,
	// then append a couple more to leave cap > len.
	for i := 0; i < tickIndexFrom+2; i++ {
		k := singleLabelKey("endpoint", fmt.Sprintf("prov:model-%d", i))
		m.recordRingAttemptLocked(k, fmt.Sprintf("prov:model-%d", i), int64(50_000_000), true, 2)
	}
	// Record one more attempt on the existing first key to ensure the tick
	// has an index and append-grown capacity.
	m.recordRingAttemptLocked(key, ep, int64(50_000_000), true, 2)

	completed := m.attemptRing[m.attemptRingNow]
	if completed == nil {
		t.Fatal("current tick is nil")
	}
	if completed.index == nil {
		t.Fatal("index not built; need >= tickIndexFrom rows to test finalization")
	}
	if cap(completed.rows) <= len(completed.rows) {
		t.Fatalf("rows not append-grown: cap=%d len=%d", cap(completed.rows), len(completed.rows))
	}

	m.advanceRingTickLocked()

	if completed.rows == nil {
		t.Fatal("finalized tick rows nilled (journal/rollup still read them)")
	}
	if cap(completed.rows) != len(completed.rows) {
		t.Errorf("completed tick rows not compacted: cap=%d len=%d", cap(completed.rows), len(completed.rows))
	}
	if completed.index != nil {
		t.Errorf("completed tick index not released: %v", completed.index)
	}
}
