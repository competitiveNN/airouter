package main

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// noonOf is the fixed test "today": 2026-12-15 10:00 UTC.
var noonOf = time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)

// journalSlotMinute maps a tick's start minute onto its ring slot.
func journalSlotMinute(t time.Time) int {
	return journalSlot(journalMinute(t))
}

// newTestUsageRing builds a Metrics with an in-memory minute ring pre-filled
// with ticks at the given minutes. The ticks are constructed directly rather
// than driven by the 60s ticker so tests are deterministic and fast. The ring
// length and the current tick index are set to match the ticks so
// snapshotUsageTicks walks the expected geometry.
//
// The returned Metrics is NOT running telemetry: callers that need a live
// advancing ring use StartDashboardTelemetry instead. These tests exercise the
// query/fold logic, not the ticker.
func newTestUsageRing(t *testing.T, ticks []*attemptTick) *Metrics {
	t.Helper()
	m := NewMetrics()
	m.attemptRing = make([]*attemptTick, dashboardRingLen)
	for i := range m.attemptRing {
		m.attemptRing[i] = nil
	}
	// Place ticks in the slots their start minute maps to, matching the ring
	// geometry the real telemetry goroutine produces (journalSlot).
	for _, tick := range ticks {
		if tick == nil {
			continue
		}
		m.attemptRing[journalSlotMinute(tick.start)] = tick
	}
	// Point the cursor at the newest tick's slot so snapshotUsageTicks walks a
	// contiguous backward window that includes it.
	if len(ticks) > 0 {
		newest := ticks[len(ticks)-1]
		m.attemptRingNow = journalSlotMinute(newest.start)
	}
	return m
}

// makeTick builds a tick carrying one endpoint's counters, stamped at the
// given minute, mirroring what recordRingAttemptLocked would have produced.
func makeTick(minute time.Time, attempts, failures, tokens, latencyNS int64) *attemptTick {
	ep := "prov:model-a"
	// Bounded keys must be stable across the tick so tickEndpointKeys and
	// tickCounters resolve them; using the raw endpoint as the key is exactly
	// what the dashboard sees for a single-series tick.
	k := labelKey(ep)
	return &attemptTick{
		attempts:    map[labelKey]int64{k: attempts},
		failures:    map[labelKey]int64{k: failures},
		tokens:      map[labelKey]int64{k: tokens},
		latencyNS:   map[labelKey]int64{k: latencyNS},
		activeTicks: map[labelKey]int64{k: 1},
		endpoints:   map[labelKey]string{k: ep},
		start:       minute.Truncate(time.Minute),
	}
}

// helpers to read a tick's counters by raw endpoint key.
func tickCountersFor(t *attemptTick, ep string) usageCounters {
	k := labelKey(ep)
	return usageCounters{
		Attempts:    t.attempts[k],
		Failures:    t.failures[k],
		Tokens:      t.tokens[k],
		LatencyNS:   t.latencyNS[k],
		ActiveTicks: t.activeTicks[k],
	}
}

// hourAt builds the UTC minute aligned to a specific hour on a fixed day.
func hourAt(day time.Time, hour, minute int) time.Time {
	return time.Date(day.Year(), day.Month(), day.Day(), hour, minute, 0, 0, time.UTC)
}

// TestUsagePeriodForDefaultsAndValidates covers the period parameter contract:
// empty defaults to daily, known values pass, unknown values error rather than
// silently substituting.
func TestUsagePeriodForDefaultsAndValidates(t *testing.T) {
	cases := []struct {
		raw     string
		want    UsagePeriod
		wantErr bool
	}{
		{"", UsagePeriodDaily, false},
		{"daily", UsagePeriodDaily, false},
		{"WEEKLY", UsagePeriodWeekly, false},
		{" monthly ", UsagePeriodMonthly, false},
		{"hourly", "", true},
		{"", UsagePeriodDaily, false},
		{"week", "", true},
	}
	for _, c := range cases {
		got, err := UsagePeriodFor(c.raw)
		if c.wantErr {
			if err == nil {
				t.Errorf("UsagePeriodFor(%q): expected error, got %q", c.raw, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("UsagePeriodFor(%q): unexpected error %v", c.raw, err)
			continue
		}
		if got != c.want {
			t.Errorf("UsagePeriodFor(%q) = %q, want %q", c.raw, got, c.want)
		}
	}
}

// TestValidateUsageProviderSanitisesAndRejects covers the provider filter: empty/
// all disable, short lowercase slug accepted, uppercase trimmed/lower, and
// injection vectors (spaces, punctuation, slashes) rejected.
func TestValidateUsageProviderSanitisesAndRejects(t *testing.T) {
	if got, err := validateUsageProvider(""); err != nil || got != "" {
		t.Errorf("empty provider: got %q err %v, want \"\" nil", got, err)
	}
	if got, err := validateUsageProvider("all"); err != nil || got != "" {
		t.Errorf("all provider: got %q err %v, want \"\" nil", got, err)
	}
	if got, err := validateUsageProvider("  CommandCode "); err != nil || got != "commandcode" {
		t.Errorf("trim/lower provider: got %q err %v, want \"commandcode\" nil", got, err)
	}
	for _, bad := range []string{"a b", "a/b", "a.b", "a+b", strings.Repeat("x", 33), "abc%00def"} {
		if _, err := validateUsageProvider(bad); err == nil {
			t.Errorf("validateUsageProvider(%q): expected error", bad)
		}
	}
}

// TestUsageProviderMatchesPrefix covers the multi-key group behaviour: the
// base provider name selects commandcode, commandcode2, commandcode3, ... and
// an empty filter matches everything.
func TestUsageProviderMatchesPrefix(t *testing.T) {
	if !usageProviderMatches("commandcode:model", "commandcode") {
		t.Error("base provider should match commandcode:model")
	}
	if !usageProviderMatches("commandcode2:model", "commandcode") {
		t.Error("commandcode2 should be selected by the commandcode filter")
	}
	if usageProviderMatches("commandcode2:model", "nvidia") {
		t.Error("nvidia filter must not select commandcode2")
	}
	if !usageProviderMatches("anything:model", "") {
		t.Error("empty filter should match every endpoint")
	}
}

// TestUsageAnalyticsDailyFromRing drives the daily path with a hand-built ring
// of hourly ticks and asserts the trend, summary and endpoint rows agree with
// the injected ticks.
func TestUsageAnalyticsDailyFromRing(t *testing.T) {
	now := noonOf
	// Current hour (10:00) and two prior hours, with a zero-requests gap in
	// between to prove gaps stay zero rather than being omitted.
	m := newTestUsageRing(t, []*attemptTick{
		makeTick(hourAt(now, 8, 30), 100, 5, 1000, 2000000000),
		makeTick(hourAt(now, 10, 15), 40, 1, 400, 400000000),
	})
	res, err := m.UsageAnalytics("daily", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}
	if res.Period != UsagePeriodDaily {
		t.Errorf("period = %q, want daily", res.Period)
	}
	// 24 hourly buckets.
	if len(res.Trend) != 24 {
		t.Fatalf("trend len = %d, want 24", len(res.Trend))
	}
	// Sum the trend: 100+40 requests, 5+1 failures, 1000+400 tokens.
	var reqs, fails, toks int64
	for _, p := range res.Trend {
		reqs += p.Requests
		fails += p.Failures
		toks += p.Tokens
		if p.Requests > 0 && p.Failures > p.Requests {
			t.Errorf("bucket %s has failures > requests", p.Label)
		}
	}
	if reqs != 140 || fails != 6 || toks != 1400 {
		t.Errorf("trend sums = req %d fail %d tokens %d, want 140/6/1400", reqs, fails, toks)
	}
	// Summary must equal the trend totals (derived from the same counters).
	if res.Summary.Requests != 140 || res.Summary.Failures != 6 || res.Summary.Tokens != 1400 {
		t.Errorf("summary = %+v, want requests 140 failures 6 tokens 1400", res.Summary)
	}
	if res.Summary.ActiveEndpoints != 1 {
		t.Errorf("active endpoints = %d, want 1", res.Summary.ActiveEndpoints)
	}
	if len(res.Endpoints) != 1 {
		t.Fatalf("endpoints = %d, want 1", len(res.Endpoints))
	}
	row := res.Endpoints[0]
	if row.Requests != 140 || row.Failures != 6 || row.Tokens != 1400 {
		t.Errorf("endpoint row = %+v, want 140/6/1400", row)
	}
	// Success rate: 134/140.
	wantRate := clampUsageRate(134.0 / 140.0)
	if row.SuccessRate != wantRate {
		t.Errorf("success rate = %v, want %v", row.SuccessRate, wantRate)
	}
	if res.RollupEnabled {
		t.Error("a bare Metrics has no rollup; RollupEnabled should be false")
	}
	// Validation should note ring-only daily source.
	if len(res.Validation) == 0 || !strings.Contains(res.Validation[0], "live from the minute ring") {
		t.Errorf("daily validation = %v, want a live-ring note", res.Validation)
	}
}

// TestUsageAnalyticsProviderFilter checks the provider filter is applied to
// both the trend and the endpoint table, and that sibling key groups are
// selected by their base name.
func TestUsageAnalyticsProviderFilter(t *testing.T) {
	now := noonOf
	m := newTestUsageRing(t, []*attemptTick{
		makeTickFor("commandcode:model", hourAt(now, 9, 0), 10, 1, 100, 1000000000),
		makeTickFor("commandcode2:model", hourAt(now, 9, 30), 20, 0, 200, 2000000000),
		makeTickFor("nvidia:model", hourAt(now, 9, 45), 999, 0, 9999, 9999999999),
	})
	all, err := m.UsageAnalytics("daily", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}
	if all.Summary.Requests != 10+20+999 {
		t.Errorf("all requests = %d, want 1029", all.Summary.Requests)
	}
	if all.Summary.ActiveEndpoints != 3 {
		t.Errorf("all active endpoints = %d, want 3", all.Summary.ActiveEndpoints)
	}

	filtered, err := m.UsageAnalytics("daily", "commandcode", now)
	if err != nil {
		t.Fatalf("UsageAnalytics filtered: %v", err)
	}
	// commandcode + commandcode2: 10 + 20 requests, and nvidia excluded.
	if filtered.Summary.Requests != 30 {
		t.Errorf("filtered requests = %d, want 30", filtered.Summary.Requests)
	}
	if filtered.Summary.ActiveEndpoints != 2 {
		t.Errorf("filtered active endpoints = %d, want 2", filtered.Summary.ActiveEndpoints)
	}
	if filtered.Summary.Tokens != 100+200 {
		t.Errorf("filtered tokens = %d, want 300", filtered.Summary.Tokens)
	}
	for _, row := range filtered.Endpoints {
		if !strings.HasPrefix(row.Provider, "commandcode") {
			t.Errorf("filtered endpoint %q leaked a non-commandcode provider", row.Endpoint)
		}
	}
}

// makeTickFor builds a tick for a specific endpoint.
func makeTickFor(ep string, minute time.Time, attempts, failures, tokens, latencyNS int64) *attemptTick {
	k := labelKey(ep)
	return &attemptTick{
		attempts:    map[labelKey]int64{k: attempts},
		failures:    map[labelKey]int64{k: failures},
		tokens:      map[labelKey]int64{k: tokens},
		latencyNS:   map[labelKey]int64{k: latencyNS},
		activeTicks: map[labelKey]int64{k: 1},
		endpoints:   map[labelKey]string{k: ep},
		start:       minute.Truncate(time.Minute),
	}
}

// TestUsageAnalyticsWeeklyRollupsAndToday exercises the weekly path with a
// durable rollup: completed days come from the rollup (not the ring) and today
// is live from the ring, with no double counting.
func TestUsageAnalyticsWeeklyRollupsAndToday(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	// Rollup has data for two days: 2026-12-13 and 2026-12-14.
	rollup := newUsageRollupStore(t.TempDir() + "/usage-daily.json")
	rollup.days["2026-12-13"] = map[string]*usageCounters{
		"prov:model-a": {Attempts: 50, Failures: 2, Tokens: 5000, LatencyNS: 100_000_000_000},
		"prov:model-b": {Attempts: 30, Failures: 1, Tokens: 3000, LatencyNS: 50_000_000_000},
	}
	rollup.days["2026-12-14"] = map[string]*usageCounters{
		"prov:model-a": {Attempts: 60, Failures: 0, Tokens: 6000, LatencyNS: 120_000_000_000},
	}
	// The ring has only today (2026-12-15) data — a minute tick.
	ring := newTestUsageRing(t, []*attemptTick{
		makeTick(hourAt(now, 9, 0), 5, 0, 500, 50_000_000_000),
	})
	// Attach the rollup (private field, set directly for a test hook).
	ring.usageRollup = rollup

	res, err := ring.UsageAnalytics("weekly", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}
	if res.Period != UsagePeriodWeekly {
		t.Errorf("period = %q, want weekly", res.Period)
	}
	if len(res.Trend) != 7 {
		t.Fatalf("trend len = %d, want 7", len(res.Trend))
	}
	// Expected totals: rollup 50+30+60 = 140 requests, plus today 5 = 145.
	if res.Summary.Requests != 145 {
		t.Errorf("weekly requests = %d, want 145", res.Summary.Requests)
	}
	if res.Summary.Failures != 3 {
		t.Errorf("weekly failures = %d, want 3", res.Summary.Failures)
	}
	if res.Summary.Tokens != 5000+3000+6000+500 {
		t.Errorf("weekly tokens = %d, want %d", res.Summary.Tokens, 5000+3000+6000+500)
	}
	// The today bucket (last index, 2026-12-15) should carry only the ring's 5
	// requests — the rollup must not have been folded into today.
	todayIdx := len(res.Trend) - 1
	if got := res.Trend[todayIdx].Requests; got != 5 {
		t.Errorf("today bucket requests = %d, want 5 (no double count with rollup)", got)
	}
	// Completed-day buckets should carry the rollup numbers.
	if got := res.Trend[len(res.Trend)-3].Requests; got != 50+30 {
		t.Errorf("2026-12-13 bucket requests = %d, want 80", got)
	}
	if !res.RollupEnabled {
		t.Error("weekly with rollup should report RollupEnabled = true")
	}
	// Validation should mention durable rollups and retention.
	joined := strings.Join(res.Validation, " ")
	if !strings.Contains(joined, "durable daily rollups") {
		t.Errorf("weekly validation = %q, want a durable-rollup note", joined)
	}
}

// TestUsageAnalyticsWeeklyWithoutRollup falls back to ring-only and flags it.
func TestUsageAnalyticsWeeklyWithoutRollup(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	m := newTestUsageRing(t, []*attemptTick{
		makeTick(hourAt(now, 9, 0), 7, 0, 700, 70_000_000_000),
	})
	res, err := m.UsageAnalytics("weekly", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}
	if res.RollupEnabled {
		t.Error("no rollup attached; RollupEnabled should be false")
	}
	if res.Summary.Requests != 7 {
		t.Errorf("weekly requests = %d, want 7 (ring-only)", res.Summary.Requests)
	}
	joined := strings.Join(res.Validation, " ")
	if !strings.Contains(joined, "Daily rollups are disabled") {
		t.Errorf("validation = %q, want a rollups-disabled note", joined)
	}
	if !strings.Contains(joined, "Enable durable usage rollups") {
		t.Errorf("validation = %q, want an enable hint", joined)
	}
}

// TestUsageAnalyticsMonthlyRangeAndEmptyChecks: a monthly report over an empty
// ring yields zeros but still returns a well-formed payload with a full trend.
func TestUsageAnalyticsMonthlyRangeAndEmpty(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	m := newTestUsageRing(t, nil)
	res, err := m.UsageAnalytics("monthly", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}
	if res.Period != UsagePeriodMonthly {
		t.Errorf("period = %q, want monthly", res.Period)
	}
	if len(res.Trend) != 30 {
		t.Fatalf("monthly trend len = %d, want 30", len(res.Trend))
	}
	if res.Summary.Requests != 0 || res.Summary.Tokens != 0 {
		t.Errorf("empty summary = %+v, want zeros", res.Summary)
	}
	// Trend must all be zero-requests, success rate 0 (not NaN).
	for _, p := range res.Trend {
		if p.Requests != 0 || p.SuccessRate != 0 {
			t.Errorf("empty bucket %s = %+v, want zeros", p.Label, p)
		}
	}
	if res.RangeStart.IsZero() || res.RangeEnd.IsZero() {
		t.Errorf("range not set: %v .. %v", res.RangeStart, res.RangeEnd)
	}
}

// TestUsageAnalyticsEndpointSortingAndDedupe: endpoints are ordered by requests
// desc then tokens desc then endpoint asc, and duplicate keys in a single tick
// are not possible (maps) but multiple ticks for the same endpoint aggregate.
func TestUsageAnalyticsEndpointSortingAndDedupe(t *testing.T) {
	now := noonOf
	m := newTestUsageRing(t, []*attemptTick{
		// Endpoint b: one tick with 5 requests.
		makeTickFor("prov:b", hourAt(now, 9, 0), 5, 0, 50, 500_000_000),
		// Endpoint a: two ticks for the same endpoint, 3 and 4 requests.
		makeTickFor("prov:a", hourAt(now, 9, 10), 3, 0, 30, 300_000_000),
		makeTickFor("prov:a", hourAt(now, 9, 20), 4, 0, 40, 400_000_000),
	})
	res, err := m.UsageAnalytics("daily", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}
	// a aggregates to 7 requests, b to 5.
	if res.Summary.Requests != 12 {
		t.Errorf("requests = %d, want 12", res.Summary.Requests)
	}
	if len(res.Endpoints) != 2 {
		t.Fatalf("endpoints = %d, want 2", len(res.Endpoints))
	}
	if res.Endpoints[0].Endpoint != "prov:a" || res.Endpoints[0].Requests != 7 {
		t.Errorf("top endpoint = %+v, want prov:a with 7", res.Endpoints[0])
	}
	if res.Endpoints[1].Endpoint != "prov:b" || res.Endpoints[1].Requests != 5 {
		t.Errorf("second endpoint = %+v, want prov:b with 5", res.Endpoints[1])
	}
	// a's latency averages the sum of latencies / attempts: (300ms+400ms)/7.
	wantAvg := float64(300_000_000+400_000_000) / float64(7) / 1e6
	if res.Endpoints[0].AvgLatencyMS != wantAvg {
		t.Errorf("avg latency = %v, want %v", res.Endpoints[0].AvgLatencyMS, wantAvg)
	}
}

// TestUsageAnalyticsClampsCounts: counters stored with failures > attempts or
// negative values are sanitised so rates stay in [0,1].
func TestUsageAnalyticsClampsCounts(t *testing.T) {
	now := noonOf
	// A tick whose stored counters are inconsistent (failures > attempts).
	ep := "prov:bad"
	k := labelKey(ep)
	tick := &attemptTick{
		attempts:    map[labelKey]int64{k: 10},
		failures:    map[labelKey]int64{k: 25}, // inconsistent: > attempts
		tokens:      map[labelKey]int64{k: 0},
		latencyNS:   map[labelKey]int64{k: 0},
		activeTicks: map[labelKey]int64{k: 1},
		endpoints:   map[labelKey]string{k: ep},
		start:       now.Truncate(time.Minute),
	}
	m := newTestUsageRing(t, []*attemptTick{tick})
	res, err := m.UsageAnalytics("daily", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}
	row := res.Endpoints[0]
	if row.Failures > row.Requests {
		t.Errorf("failures %d > requests %d after sanitisation", row.Failures, row.Requests)
	}
	if row.SuccessRate < 0 || row.SuccessRate > 1 {
		t.Errorf("success rate %v out of [0,1]", row.SuccessRate)
	}
	if res.Summary.Failures > res.Summary.Requests {
		t.Errorf("summary failures %d > requests %d", res.Summary.Failures, res.Summary.Requests)
	}
}

// TestSanitizeUsageCountersNegativeAndRatio covers the sanitiser directly:
// negatives clamp to zero and failures are capped at attempts.
func TestSanitizeUsageCountersNegativeAndRatio(t *testing.T) {
	got := sanitizeUsageCounters(usageCounters{
		Attempts: -3, Failures: -5, Tokens: -1, LatencyNS: -2, ActiveTicks: -4,
	})
	if *got != (usageCounters{}) {
		t.Errorf("all-negative counters = %+v, want zeros", *got)
	}
	got = sanitizeUsageCounters(usageCounters{Attempts: 10, Failures: 20, Tokens: 100})
	if got.Failures != 10 {
		t.Errorf("failures not capped at attempts: got %d, want 10", got.Failures)
	}
	if got.Tokens != 100 {
		t.Errorf("tokens lost: got %d, want 100", got.Tokens)
	}
}

// TestRollupStoreFoldAndDayRange exercises the durable store end to end:
// folding ticks, reading a range, pruning, and atomic save/load round-trip.
func TestRollupStoreFoldAndDayRange(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "usage-daily.json")
	store := newUsageRollupStore(path)

	d1 := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	d2 := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)

	// Fold two minutes across two days.
	store.foldTick(makeTick(hourAt(d1, 10, 0), 10, 1, 1000, 100_000_000_000))
	store.foldTick(makeTick(hourAt(d1, 11, 0), 5, 0, 500, 50_000_000_000))
	store.foldTick(makeTick(hourAt(d2, 9, 0), 7, 2, 700, 70_000_000_000))

	range13 := store.dayRange(d1, time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC))
	if len(range13) != 1 {
		t.Fatalf("dayRange for 12-13 has %d days, want 1", len(range13))
	}
	day13, ok := range13["2026-12-13"]
	if !ok {
		t.Fatalf("day 2026-12-13 missing from range: %v", keys(range13))
	}
	// Two ticks on 12-13, same endpoint, aggregate 15 requests / 1 failure.
	ep := "prov:model-a"
	row, ok := day13[ep]
	if !ok {
		t.Fatalf("endpoint %q missing in day 12-13: %v", ep, day13)
	}
	if row.Attempts != 15 || row.Failures != 1 || row.Tokens != 1500 {
		t.Errorf("day 12-13 counters = %+v, want 15/1/1500", row)
	}

	// endDay exclusive: a range ending at d2 should not include d2.
	range13only := store.dayRange(d1, d2)
	if _, ok := range13only["2026-12-14"]; ok {
		t.Error("exclusive end day 12-14 leaked into range [d1, d2)")
	}

	// Round-trip through disk.
	if err := store.save(); err != nil {
		t.Fatalf("save: %v", err)
	}
	reloaded := newUsageRollupStore(path)
	if err := reloaded.load(); err != nil {
		t.Fatalf("reloaded.load: %v", err)
	}
	back := reloaded.dayRange(d1, d2.AddDate(0, 0, 1))
	if back["2026-12-13"][ep].Attempts != 15 || back["2026-12-14"][ep].Attempts != 7 {
		t.Errorf("round-trip counters lost: %+v / %+v",
			back["2026-12-13"][ep], back["2026-12-14"][ep])
	}
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// TestRollupStoreReplaceDaysFromTicksIsIdempotent verifies the journal-restore
// replace does not double-count a day already in the rollup, and leaves other
// days untouched.
func TestRollupStoreReplaceDaysFromTicksIsIdempotent(t *testing.T) {
	store := newUsageRollupStore(filepath.Join(t.TempDir(), "r.json"))
	d := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)

	// Pre-existing rollup for 12-14 with 100 requests (from before restart).
	store.days["2026-12-14"] = map[string]*usageCounters{
		"prov:model-a": {Attempts: 100, Failures: 0, Tokens: 1000, LatencyNS: 10_000_000_000},
	}
	// A day outside the ticks (e.g. 12-13) must survive untouched.
	store.days["2026-12-13"] = map[string]*usageCounters{
		"prov:model-a": {Attempts: 5, Failures: 0, Tokens: 50, LatencyNS: 1_000_000_000},
	}

	ticks := []*attemptTick{
		makeTick(hourAt(d, 9, 0), 3, 0, 30, 3_000_000_000),
		makeTick(hourAt(d, 10, 0), 4, 1, 40, 4_000_000_000),
	}
	store.replaceDaysFromTicks(ticks)

	// 12-14 is replaced, not appended: 7 requests total, not 107.
	row := store.days["2026-12-14"]["prov:model-a"]
	if row == nil {
		t.Fatal("12-14 disappeared after replace")
	}
	if row.Attempts != 7 || row.Failures != 1 || row.Tokens != 70 {
		t.Errorf("12-14 after replace = %+v, want 7/1/70 (replace, not append)", row)
	}
	// 12-13 untouched.
	old := store.days["2026-12-13"]["prov:model-a"]
	if old == nil || old.Attempts != 5 {
		t.Errorf("12-13 modified by replace: %+v", old)
	}

	// Calling twice with the same ticks is still a replace, so stays 7.
	store.replaceDaysFromTicks(ticks)
	if row := store.days["2026-12-14"]["prov:model-a"]; row.Attempts != 7 {
		t.Errorf("second replace double-counted: %d, want 7", row.Attempts)
	}
}

// TestRollupStorePrunesRetention plants old days and confirms pruning drops
// them but keeps recent ones. The prune cutoff is relative to time.Now(), so we
// plant a day well outside the 400-day window and one well inside.
func TestRollupStorePrunesRetention(t *testing.T) {
	store := newUsageRollupStore(filepath.Join(t.TempDir(), "r.json"))
	now := time.Now()
	old := now.AddDate(0, 0, -500) // beyond 400d retention
	fresh := now.AddDate(0, 0, -30)

	store.days[old.Format("2006-01-02")] = map[string]*usageCounters{
		"prov:a": {Attempts: 1},
	}
	store.days[fresh.Format("2006-01-02")] = map[string]*usageCounters{
		"prov:a": {Attempts: 1},
	}
	store.prune(usageRollupRetentionDays)
	if _, ok := store.days[old.Format("2006-01-02")]; ok {
		t.Errorf("old day %s not pruned", old.Format("2006-01-02"))
	}
	if _, ok := store.days[fresh.Format("2006-01-02")]; !ok {
		t.Errorf("fresh day %s pruned incorrectly", fresh.Format("2006-01-02"))
	}
}

// TestRollupStoreLoadRejectsCorruptAndNegativeDays covers load robustness: a
// bad day key is dropped, a nil endpoint is skipped, and negatives are clamped.
func TestRollupStoreLoadRejectsCorruptAndNegativeDays(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage-daily.json")
	payload := `{
		"version": 1,
		"days": {
			"2026-12-13": {
				"prov:a": {"attempts": 5, "failures": 0, "tokens": 50, "latency_ns": 0, "active_ticks": 1},
				"prov:b": {"attempts": -4, "failures": -1, "tokens": 0, "latency_ns": 0, "active_ticks": 0}
			},
			"not-a-date": {
				"prov:c": {"attempts": 100}
			},
			"2026-12-14": {
				"": {"attempts": 1},
				"prov:d": null
			}
		}
	}`
	if err := os.WriteFile(path, []byte(payload), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	store := newUsageRollupStore(path)
	if err := store.load(); err != nil {
		t.Fatalf("load: %v", err)
	}
	if _, ok := store.days["not-a-date"]; ok {
		t.Error("invalid day key was kept")
	}
	if _, ok := store.days["2026-12-14"]; ok {
		t.Error("day with no usable entries should have been dropped")
	}
	b := store.days["2026-12-13"]["prov:a"]
	if b == nil || b.Attempts != 5 {
		t.Errorf("prov:a = %+v, want 5", b)
	}
	n := store.days["2026-12-13"]["prov:b"]
	if n == nil || n.Attempts != 0 || n.Failures != 0 {
		t.Errorf("prov:b not sanitised: %+v", n)
	}
}

// TestRollupStoreLoadMissingFileIsNotError: a nonexistent file starts empty.
func TestRollupStoreLoadMissingFileIsNotError(t *testing.T) {
	store := newUsageRollupStore(filepath.Join(t.TempDir(), "does-not-exist.json"))
	if err := store.load(); err != nil {
		t.Fatalf("missing file should not error, got %v", err)
	}
	if len(store.days) != 0 {
		t.Errorf("missing file should start empty, got %d days", len(store.days))
	}
}

// TestRollupStoreHasDayAndDayRangeBoundaries checks hasDay and the exclusive
// end of dayRange.
func TestRollupStoreHasDayAndDayRangeBoundaries(t *testing.T) {
	store := newUsageRollupStore(filepath.Join(t.TempDir(), "r.json"))
	d := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	store.days["2026-12-14"] = map[string]*usageCounters{"prov:a": {Attempts: 1}}

	if !store.hasDay(d) {
		t.Error("hasDay(2026-12-14) = false, want true")
	}
	if store.hasDay(d.AddDate(0, 0, 1)) {
		t.Error("hasDay(2026-12-15) = true for a day with no data")
	}
	// dayRange [d, d+1) should include d; [d+1, d+2) should not.
	if len(store.dayRange(d, d.AddDate(0, 0, 1))) != 1 {
		t.Error("range [d, d+1) should include d")
	}
	if len(store.dayRange(d.AddDate(0, 0, 1), d.AddDate(0, 0, 2))) != 0 {
		t.Error("range [d+1, d+2) should be empty")
	}
}

// TestUsageAnalyticsWeekRangeMatchesCalendar pins that a weekly report spans
// exactly 7 calendar days ending today (inclusive of today in the last bucket),
// with range start seven days before today at midnight.
func TestUsageAnalyticsWeekRangeMatchesCalendar(t *testing.T) {
	now := time.Date(2026, 12, 15, 18, 30, 0, 0, time.UTC) // a Tuesday
	m := newTestUsageRing(t, nil)
	res, err := m.UsageAnalytics("weekly", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}
	wantStart := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC) // Mon
	if !res.RangeStart.Equal(wantStart) {
		t.Errorf("weekly RangeStart = %v, want %v", res.RangeStart, wantStart)
	}
	if !res.RangeEnd.Equal(now) {
		t.Errorf("weekly RangeEnd = %v, want %v", res.RangeEnd, now)
	}
	// First and last labels are the period boundaries.
	if res.Trend[0].Start.Day() != 9 || res.Trend[len(res.Trend)-1].Start.Day() != 15 {
		t.Errorf("trend boundaries wrong: %v .. %v", res.Trend[0].Start, res.Trend[len(res.Trend)-1].Start)
	}
}

// TestUsageAnalyticsQuotaRefusalsInRing verifies a quota-window refusal counted
// on an attempt flows through the tick, the daily trend and the summary, and is
// tagged as a separate pressure gauge rather than a failure.
func TestUsageAnalyticsQuotaRefusalsInRing(t *testing.T) {
	now := noonOf
	ep := "prov:model-a"
	k := labelKey(ep)
	tick := makeTick(now.Add(-time.Minute), 3, 1, 300, 60_000_000_000)
	tick.quotaRefusals = map[labelKey]int64{k: 2}
	tick.endpoints[k] = ep

	m := newTestUsageRing(t, []*attemptTick{tick})
	res, err := m.UsageAnalytics("daily", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}

	// The refusal is a pressure gauge: it is NOT a failure, and it is counted
	// per endpoint per day.
	if res.Summary.QuotaRefusals != 2 {
		t.Errorf("summary QuotaRefusals = %d, want 2", res.Summary.QuotaRefusals)
	}
	if res.Summary.Failures != 1 {
		t.Errorf("summary Failures = %d, want 1 (refusals must not inflate failures)", res.Summary.Failures)
	}
	if res.Summary.Requests != 3 {
		t.Errorf("summary Requests = %d, want 3", res.Summary.Requests)
	}
	if len(res.Endpoints) != 1 {
		t.Fatalf("endpoints = %d, want 1", len(res.Endpoints))
	}
	if row := res.Endpoints[0]; row.QuotaRefusals != 2 || row.Requests != 3 || row.Failures != 1 {
		t.Errorf("endpoint row = %+v, want quota_refusals 2 requests 3 failures 1", row)
	}

	// The trend carries the same total.
	var trendRefusals int64
	for _, p := range res.Trend {
		trendRefusals += p.QuotaRefusals
	}
	if trendRefusals != 2 {
		t.Errorf("trend quota_refusals sum = %d, want 2", trendRefusals)
	}
}

// TestUsageAnalyticsQuotaRefusalsAcrossDays verifies the rollup path carries a
// per-day quota_refusals counter so weekly/monthly reports show quota pressure
// history, not just today's live ring.
func TestUsageAnalyticsQuotaRefusalsAcrossDays(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	rollup := newUsageRollupStore(t.TempDir() + "/usage-daily.json")
	rollup.days["2026-12-13"] = map[string]*usageCounters{
		"prov:model-a": {Attempts: 10, Failures: 0, Tokens: 1000, QuotaRefusals: 4},
	}
	rollup.days["2026-12-14"] = map[string]*usageCounters{
		"prov:model-a": {Attempts: 20, Failures: 1, Tokens: 2000, QuotaRefusals: 6},
	}
	m := newTestUsageRing(t, nil)
	m.usageRollup = rollup

	res, err := m.UsageAnalytics("weekly", "", now)
	if err != nil {
		t.Fatalf("UsageAnalytics: %v", err)
	}
	// 4 + 6 completed-day refusals; today contributes nothing.
	if res.Summary.QuotaRefusals != 10 {
		t.Errorf("weekly summary QuotaRefusals = %d, want 10", res.Summary.QuotaRefusals)
	}
	if res.Summary.Requests != 30 {
		t.Errorf("weekly summary Requests = %d, want 30", res.Summary.Requests)
	}
}
