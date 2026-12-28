package main

import (
	"fmt"
	"runtime"
	"testing"
	"time"
	"unsafe"
)

// BenchmarkRecordRingAttempt measures the hot record path: one attempt
// observation folded into the current ring tick. Run with -benchmem to see
// allocations per op. The post-loop assertion gives the benchmark teeth: a
// refactor that silently stops counting attempts fails here instead of
// reporting a fast but meaningless number.
func BenchmarkRecordRingAttempt(b *testing.B) {
	m := NewMetrics()
	m.attemptRing = make([]*attemptTick, dashboardRingLen)
	m.attemptRingNow = 0
	ep := "prov:model-bench"
	key := singleLabelKey("endpoint", ep)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		m.recordRingAttemptLocked(key, ep, int64(50_000_000), i%10 != 0, 2)
	}
	b.StopTimer()
	var got int64
	for _, r := range m.attemptRing[0].rows {
		if r.key == key {
			got = int64(r.attempts)
		}
	}
	if got != int64(b.N) {
		b.Fatalf("ring attempts = %d, want %d (record path lost observations)", got, b.N)
	}
}

// BenchmarkRecordDashboardTokens measures the token-record path. It carries
// the same teeth assertion: the accumulated token total must equal the number
// of recorded calls times the fixed per-call amount.
func BenchmarkRecordDashboardTokens(b *testing.B) {
	m := NewMetrics()
	m.attemptRing = make([]*attemptTick, dashboardRingLen)
	m.attemptRingNow = 0
	const tokensPerCall = int64(100)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		m.RecordDashboardTokens("prov:model-bench", tokensPerCall)
	}
	b.StopTimer()
	var got int64
	for _, r := range m.attemptRing[m.attemptRingNow].rows {
		if r.endpoint == "prov:model-bench" {
			got = r.tokens
		}
	}
	if want := int64(b.N) * tokensPerCall; got != want {
		b.Fatalf("ring tokens = %d, want %d (token record path lost updates)", got, want)
	}
}

// ringStructuralBytes analytically sums the memory the populated ticks own:
// each tick header, its rows backing array, and its index map bucket estimate.
// String bytes are shared with label interning and excluded.
func ringStructuralBytes(ring []*attemptTick) (ticks, rows int, bytes uintptr) {
	for _, t := range ring {
		if t == nil {
			continue
		}
		ticks++
		bytes += unsafe.Sizeof(attemptTick{})
		rows += len(t.rows)
		bytes += uintptr(cap(t.rows)) * unsafe.Sizeof(tickRow{})
		if t.index != nil {
			// map[labelKey]int32: hmap header + buckets (8 bytes/key + overhead).
			bytes += 128 // hmap
			bytes += uintptr(len(t.index)) * (unsafe.Sizeof(labelKey("")) + 4 + 8)
		}
	}
	return
}

// TestRingMemoryFullWeek builds a worst-case full 7-day ring (10080 ticks x
// 5 endpoints) through the real record path and reports the retained memory.
// The pass/fail bound uses the analytical structural sum (GC-noise free); the
// runtime heap number is logged for A/B comparison.
func TestRingMemoryFullWeek(t *testing.T) {
	const ticks = 10080
	const endpoints = 5

	m := NewMetrics()
	m.attemptRing = make([]*attemptTick, dashboardRingLen)
	m.attemptRingNow = 0

	eps := make([]string, endpoints)
	keys := make([]labelKey, endpoints)
	for e := 0; e < endpoints; e++ {
		eps[e] = fmt.Sprintf("prov%d:model-%d", e, e)
		keys[e] = singleLabelKey("endpoint", eps[e])
	}

	for minute := 0; minute < ticks; minute++ {
		if minute > 0 {
			m.advanceRingTickLocked()
		}
		for e := 0; e < endpoints; e++ {
			m.recordRingAttemptLocked(keys[e], eps[e], int64(50_000_000), true, 2)
			m.RecordDashboardTokens(eps[e], 100)
		}
	}

	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	gotTicks, gotRows, structural := ringStructuralBytes(m.attemptRing)
	perTick := structural / uintptr(gotTicks)
	t.Logf("full ring: %d populated ticks, %d rows", gotTicks, gotRows)
	t.Logf("structural: %.2f MB total, %d B/tick", float64(structural)/(1024*1024), perTick)
	t.Logf("runtime HeapAlloc after GC: %.2f MB", float64(ms.HeapAlloc)/(1024*1024))

	const goal = 20 * 1024 * 1024
	if structural > goal {
		t.Errorf("full ring structural estimate = %d bytes (%.2f MB), over the 20 MB goal",
			structural, float64(structural)/(1024*1024))
	}
}

// TestRestoreMemory builds a large synthetic journal, restores it, and reports
// the retained ring memory both analytically and from the runtime heap.
func TestRestoreMemory(t *testing.T) {
	const ticks = 3042
	const endpoints = 5

	dir := t.TempDir()
	path := dir + "/journal.jsonl"

	nowMinute := journalMinute(time.Now())
	for i := 0; i < ticks; i++ {
		minute := nowMinute - int64(ticks) + int64(i)
		tick := journalTestTick(minute, fmt.Sprintf("prov%d:model", i%endpoints), 10)
		if err := appendDashboardJournal(path, tick); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	m := NewMetrics()
	m.attemptRing = make([]*attemptTick, dashboardRingLen)
	restored, err := m.restoreDashboardJournalLocked(path)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}

	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	gotTicks, gotRows, structural := ringStructuralBytes(m.attemptRing)
	t.Logf("restored %d ticks (journal lines=%d), %d rows", gotTicks, restored, gotRows)
	t.Logf("structural: %.2f MB", float64(structural)/(1024*1024))
	t.Logf("runtime HeapAlloc after GC: %.2f MB", float64(ms.HeapAlloc)/(1024*1024))
}
