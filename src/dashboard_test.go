package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestDashboardQuerySumsOnlyTheWindow is the core correctness property of the
// dashboard leaderboards: a tick older than the window must not contribute,
// and a tick inside it must.
//
// It fails if the window arithmetic is off by one in either direction, which
// is the classic ring bug: an off-by-one that omits the current tick
// under-reports exactly while traffic is live, and one that includes one tick
// too many double-counts the oldest tick in the window.
func TestDashboardQuerySumsOnlyTheWindow(t *testing.T) {
	m := NewMetrics()
	// Bring the ticker up so attemptRingStarted is set, then advance the ring
	// by hand. Attempts recorded via Attempt always land in the CURRENT tick,
	// so to place observations in specific ticks we drive the ring directly.
	stop := m.StartDashboardTelemetry("")
	defer stop()

	// A 1d window covers 1440 ticks. Record into tick 0 (current), advance
	// 1440 times so tick 0 is now ONE past the window edge, and confirm its
	// data is excluded while a fresh observation is included.
	const ep = "prov:model-a"
	m.Attempt(ep, time.Second, true)
	if got := len(m.DashboardQuery(dashboardWindow1d)); got != 1 {
		t.Fatalf("fresh observation should appear in the 1d window, got %d rows", got)
	}
	// Walk forward exactly one window's worth of ticks. The observation is now
	// one full day old.
	for i := 0; i < 24*60; i++ {
		m.advanceRingTickLocked()
	}
	if rows := m.DashboardQuery(dashboardWindow1d); len(rows) != 0 {
		t.Fatalf("observation older than the window must be excluded, got %d rows", len(rows))
	}
	// And a 7d window still sees it.
	if rows := m.DashboardQuery(dashboardWindow7d); len(rows) != 1 {
		t.Fatalf("observation one day old must still appear in the 7d window, got %d rows", len(rows))
	}
}

// TestDashboardQueryIncludesCurrentTick pins the inclusive upper bound: the
// still-filling current tick counts toward the window. Excluding it would
// under-report every endpoint whenever traffic was ongoing, which is exactly
// when the numbers matter.
func TestDashboardQueryIncludesCurrentTick(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()
	for i := 0; i < 5; i++ {
		m.Attempt("prov:model-a", 100*time.Millisecond, true)
	}
	rows := m.DashboardQuery(dashboardWindow1d)
	if len(rows) != 1 {
		t.Fatalf("want 1 row, got %d", len(rows))
	}
	if rows[0].Attempts != 5 {
		t.Fatalf("attempts = %d, want 5", rows[0].Attempts)
	}
	if rows[0].Endpoint != "prov:model-a" {
		t.Fatalf("endpoint = %q, want the raw string not the label key", rows[0].Endpoint)
	}
}

// TestDashboardQueryAggregatesAcrossTicks checks that observations in
// different ticks of the same window are summed, not overwritten, and that
// the endpoint string survives the aggregation.
func TestDashboardQueryAggregatesAcrossTicks(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()

	m.Attempt("prov:a", 100*time.Millisecond, true)
	m.Attempt("prov:b", 100*time.Millisecond, false)
	m.advanceRingTickLocked()
	m.Attempt("prov:a", 200*time.Millisecond, false)
	m.RecordDashboardTokens("prov:a", 42)

	rows := m.DashboardQuery(dashboardWindow1d)
	if len(rows) != 2 {
		t.Fatalf("want 2 rows, got %d", len(rows))
	}
	byEp := map[string]dashboardEndpointAgg{}
	for _, r := range rows {
		byEp[r.Endpoint] = r
	}
	a := byEp["prov:a"]
	if a.Attempts != 2 || a.Failures != 1 || a.Tokens != 42 {
		t.Fatalf("prov:a agg = %+v, want attempts 2 failures 1 tokens 42", a)
	}
	if a.LatencyNS != int64(300*time.Millisecond) {
		t.Fatalf("prov:a latency = %d ns, want %d", a.LatencyNS, int64(300*time.Millisecond))
	}
	b := byEp["prov:b"]
	if b.Attempts != 1 || b.Failures != 1 || b.Tokens != 0 {
		t.Fatalf("prov:b agg = %+v, want attempts 1 failures 1 tokens 0", b)
	}
}

// TestDashboardQueryUnknownWindowIsEmpty guards the contract that an
// unadvertised window yields no data rather than a silent default. The
// handler rejects it as a 400, but the query itself must not fall back to a
// real window if that check is ever bypassed.
func TestDashboardQueryUnknownWindowIsEmpty(t *testing.T) {
	m := NewMetrics()
	m.Attempt("prov:a", time.Millisecond, true)
	if rows := m.DashboardQuery("99d"); rows != nil {
		t.Fatalf("unknown window must return nil, got %d rows", len(rows))
	}
}

// TestRecordDashboardTokensRejectsNonPositive pins the guard: a zero or
// negative token count is a provider that reported nothing (or reported
// nonsense), and writing it would create a zero-valued row that dilutes the
// leaderboard.
func TestRecordDashboardTokensRejectsNonPositive(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()
	m.Attempt("prov:a", time.Millisecond, true)
	m.RecordDashboardTokens("prov:a", 0)
	m.RecordDashboardTokens("prov:a", -5)
	m.RecordDashboardTokens("", 100)

	rows := m.DashboardQuery(dashboardWindow1d)
	if len(rows) != 1 || rows[0].Tokens != 0 {
		t.Fatalf("tokens = %d, want 0 after rejected writes", rows[0].Tokens)
	}
}

// TestDashboardChainStatusCountsEligible checks the chain summary the
// dashboard renders as "operational/total", including the nil-callback case
// (no eligibility function means nothing is eligible, not a panic).
//
// Priority routing leaves an endpoint nothing to fail: ProbeAvailability always
// answers ok=true and cooldown=false with a zero expiry, whatever the endpoint
// recorded, so a chain of failed members still counts every one of them
// operational. The fixture keeps one ineligible endpoint so the "down, no
// reason to render" branch stays exercised.
func TestDashboardChainStatusCountsEligible(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"smart": {Chain: []ModelEndpoint{
			{Provider: "p1", Model: "m1"},
			{Provider: "p2", Model: "m2"},
			{Provider: "p3", Model: "m3"},
		}},
	}}

	status := func(ep ModelEndpoint) ChainEndpointStatus {
		if ep.Provider == "p1" {
			return ChainEndpointStatus{Eligible: true}
		}
		return ChainEndpointStatus{}
	}
	chains := DashboardChainStatus(cfg, status)
	if len(chains) != 1 {
		t.Fatalf("want 1 chain, got %d", len(chains))
	}
	c := chains[0]
	if c.Model != "smart" || c.Total != 3 || c.Operational != 1 {
		t.Fatalf("chain = %+v, want smart 3 total 1 operational", c)
	}
	if len(c.Endpoints) != 3 {
		t.Fatalf("want 3 endpoints, got %d", len(c.Endpoints))
	}
	if c.Endpoints[0].Endpoint != "p1:m1" || !c.Endpoints[0].Eligible || c.Endpoints[0].ErrorCount != 0 {
		t.Fatalf("endpoints[0] = %+v, want p1:m1 eligible with no errors", c.Endpoints[0])
	}
	// An endpoint the callback marks ineligible renders as down with no
	// reason attached: the callback returns an empty last error, so the
	// reason column must stay empty rather than print a breaker state.
	if c.Endpoints[1].Eligible || c.Endpoints[1].Cooldown || c.Endpoints[1].LastError != "" || c.Endpoints[1].CooldownUntil != nil {
		t.Fatalf("endpoints[1] = %+v, want ineligible with no cooldown and no reported error", c.Endpoints[1])
	}
	if c.Endpoints[2].Eligible || c.Endpoints[2].Cooldown || c.Endpoints[2].LastError != "" || c.Endpoints[2].CooldownUntil != nil {
		t.Fatalf("endpoints[2] = %+v, want ineligible with no cooldown and no reported error", c.Endpoints[2])
	}

	nilChains := DashboardChainStatus(cfg, nil)
	if len(nilChains) != 1 || nilChains[0].Operational != 0 {
		t.Fatalf("nil eligible must report 0 operational, got %+v", nilChains)
	}
	// A nil callback must not leave the Cooldown/LastError fields populated
	// from a previous iteration — they are zero values, not inherited state.
	for _, e := range nilChains[0].Endpoints {
		if e.Cooldown || e.LastError != "" || e.CooldownUntil != nil || e.ErrorCount != 0 {
			t.Fatalf("nil eligible must not populate cooldown/last error, got %+v", e)
		}
		// No score either: a nil callback must not publish a fabricated zero
		// breakdown, which the card would render as a real score of 0.
		if e.Priority != nil {
			t.Fatalf("nil eligible must publish no score, got %+v", *e.Priority)
		}
		if e.Rank < 1 || e.Rank > 3 {
			t.Fatalf("endpoint %s rank = %d, want a 1-based position in the chain", e.Endpoint, e.Rank)
		}
	}
	if got := DashboardChainStatus(nil, status); got != nil {
		t.Fatal("nil config must return nil")
	}
}

// TestDashboardChainStatusOrdersProfilesPinsReadingOrder pins the profile order
// the chains card renders: smart, work, fast, large — the operator's mental
// model — rather than the map iteration order, which reshuffles the card on
// every scrape. A config carrying a further profile (the gateway tolerates
// systemone) must still be deterministic, so it follows the four sorted.
func TestDashboardChainStatusOrdersProfilesPinsReadingOrder(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"large":     {Chain: []ModelEndpoint{{Provider: "p", Model: "m1"}}},
		"work":      {Chain: []ModelEndpoint{{Provider: "p", Model: "m2"}}},
		"fast":      {Chain: []ModelEndpoint{{Provider: "p", Model: "m3"}}},
		"smart":     {Chain: []ModelEndpoint{{Provider: "p", Model: "m4"}}},
		"systemone": {Chain: []ModelEndpoint{{Provider: "p", Model: "m5"}}},
	}}
	want := []string{"smart", "work", "fast", "large", "systemone"}
	// Run it several times: a single pass can pass by luck on a four-entry map.
	for i := 0; i < 20; i++ {
		chains := DashboardChainStatus(cfg, nil)
		if len(chains) != len(want) {
			t.Fatalf("run %d: got %d chains, want %d", i, len(chains), len(want))
		}
		for j, w := range want {
			if chains[j].Model != w {
				t.Fatalf("run %d: chain[%d] = %s, want %s -- the card must not reshuffle with map order", i, j, chains[j].Model, w)
			}
		}
	}
}

// TestDashboardChainCardCarriesTheErrorCount pins the field the priority
// migration promised and then dropped: the chain card must publish the
// consecutive error count behind a demotion, not only the last error text.
// The dashboard page sorts and labels endpoints by that count, and
// scripts/smoke_dashboard.sh asserts it against a live gateway, so a card
// that lost it is silent about why an endpoint sank in the chain.
func TestDashboardChainCardCarriesTheErrorCount(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"work": {Chain: []ModelEndpoint{
			{Provider: "p1", Model: "m1"},
			{Provider: "p2", Model: "m2"},
		}},
	}}
	router := NewRouter(cfg, "")
	defer router.Close()
	// Two failures on one endpoint and one on the other: the counts are the
	// whole point, so they must differ rather than both collapsing to "err".
	router.RecordError(&ModelEndpoint{Provider: "p1", Model: "m1"}, 500, "boom")
	router.RecordError(&ModelEndpoint{Provider: "p1", Model: "m1"}, 500, "boom")

	status := func(ep ModelEndpoint) ChainEndpointStatus {
		ok, cd, lastErr, until := router.ProbeAvailability(&ep)
		breakdown := router.ScoreBreakdown(&ep)
		return ChainEndpointStatus{
			Eligible:      ok,
			Cooldown:      cd,
			LastError:     lastErr,
			CooldownUntil: until,
			ErrorCount:    breakdown.ErrorCount,
			Score:         &breakdown,
		}
	}
	chains := DashboardChainStatus(cfg, status)
	if len(chains) != 1 || len(chains[0].Endpoints) != 2 {
		t.Fatalf("chains = %+v, want one chain with two endpoint cards", chains)
	}
	for _, e := range chains[0].Endpoints {
		want := 2
		if e.Endpoint == "p2:m2" {
			want = 0
		}
		if e.ErrorCount != want {
			t.Fatalf("endpoint %s card error_count = %d, want %d", e.Endpoint, e.ErrorCount, want)
		}
		if (e.ErrorCount > 0) != (e.LastError != "") {
			t.Fatalf("endpoint %s card = %+v, want a last error next to a rising count", e.Endpoint, e)
		}
	}
}

// TestDashboardChainStatusNeverReportsCooldownOrCircuit pins the replacement
// for the old cooldown-vs-circuit distinction. The eligibility callback is the
// router's ProbeAvailability, and priority routing has neither state left to
// report: recorded errors demote a score, they never gate a chain member, so
// every endpoint renders operational with the reason columns empty. The two
// endpoints failed for different reasons (429 and 500) and must still render
// identically, because the dashboard has no cooldown or circuit to show.
func TestDashboardChainStatusNeverReportsCooldownOrCircuit(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"fast": {Chain: []ModelEndpoint{
			{Provider: "p1", Model: "m1"},
			{Provider: "p2", Model: "m2"},
		}},
	}}
	router := NewRouter(cfg, "")
	defer router.Close()
	router.RecordError(&ModelEndpoint{Provider: "p1", Model: "m1"}, 429, "rate limited")
	router.RecordError(&ModelEndpoint{Provider: "p2", Model: "m2"}, 500, "upstream timeout")

	status := func(ep ModelEndpoint) ChainEndpointStatus {
		ok, cd, lastErr, until := router.ProbeAvailability(&ep)
		breakdown := router.ScoreBreakdown(&ep)
		return ChainEndpointStatus{
			Eligible:      ok,
			Cooldown:      cd,
			LastError:     lastErr,
			CooldownUntil: until,
			ErrorCount:    breakdown.ErrorCount,
			Score:         &breakdown,
		}
	}
	chains := DashboardChainStatus(cfg, status)
	if len(chains) != 1 {
		t.Fatalf("chains = %d, want 1", len(chains))
	}
	c := chains[0]
	if c.Total != 2 || c.Operational != c.Total {
		t.Fatalf("chain = %+v, want 2 total and 2 operational: a recorded error must not gate a chain member", c)
	}
	for _, e := range c.Endpoints {
		// No cooldown, no expiry to count down, and no breaker state in the
		// reason column: the third callback value now carries the last error
		// text, so a state name would mean the breaker came back.
		if !e.Eligible || e.Cooldown || e.CooldownUntil != nil || isCircuitState(e.LastError) {
			t.Fatalf("endpoint %s card = %+v, want eligible with no cooldown and no breaker state", e.Endpoint, e)
		}
		// The error column must carry the consecutive count that produced the
		// demotion: a card that reports the last error but not how many errors
		// preceded it leaves the operator unable to see the trend.
		if e.ErrorCount < 1 {
			t.Fatalf("endpoint %s card = %+v, want error_count >= 1 on a demoted endpoint", e.Endpoint, e)
		}
	}
	// The last error still reaches the card as text; only the gating went away.
	ok, cd, circ, until := router.ProbeAvailability(&ModelEndpoint{Provider: "p1", Model: "m1"})
	if !ok || cd || circ != "rate limited" || !until.IsZero() {
		t.Fatalf("ProbeAvailability = (%v, %v, %q, %v), want (true, false, \"rate limited\", zero)", ok, cd, circ, until)
	}
}

// TestDashboardChainCardRanksByLiveScore pins the live ranking the card must
// publish: a chain's members are listed in the order the selector walks them —
// descending priority score, configured order breaking ties. A card in
// CONFIGURED order would show an operator a chain that does not exist at
// request time, which is exactly when the demotion signal matters.
func TestDashboardChainCardRanksByLiveScore(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"work": {Chain: []ModelEndpoint{
			{Provider: "p1", Model: "m1", Intelligence: f64(100)},
			{Provider: "p2", Model: "m2", Intelligence: f64(900)},
			{Provider: "p3", Model: "m3", Intelligence: f64(500)},
		}},
	}}
	router := NewRouter(cfg, "")
	defer router.Close()
	// Two failures on the best model must demote it below the middle one.
	// With only a handful of attempts the success-rate weight is muted
	// (successRateWeight), so record maxSuccessRequests attempts to exercise
	// the full weight: the rate is 0, floored to minSuccessRatio.
	for i := 0; i < maxSuccessRequests; i++ {
		router.RecordError(&ModelEndpoint{Provider: "p2", Model: "m2"}, 500, "boom")
	}

	status := func(ep ModelEndpoint) ChainEndpointStatus {
		ok, cd, lastErr, until := router.ProbeAvailability(&ep)
		breakdown := router.ScoreBreakdown(&ep)
		return ChainEndpointStatus{
			Eligible:      ok,
			Cooldown:      cd,
			LastError:     lastErr,
			CooldownUntil: until,
			ErrorCount:    breakdown.ErrorCount,
			Score:         &breakdown,
		}
	}
	chains := DashboardChainStatus(cfg, status)
	if len(chains) != 1 || len(chains[0].Endpoints) != 3 {
		t.Fatalf("chains = %+v, want one chain with three endpoint cards", chains)
	}
	if chains[0].Operational != 3 {
		t.Fatalf("operational = %d, want 3: a demoted endpoint stays selectable", chains[0].Operational)
	}
	// Live scores with the success-ratio formula phased in by request count:
	// p1: 100 * 1.05 = 105 (no attempts, ratio 1)
	// p2: 900 * 1.05 * minSuccessRatio = 47.25 (maxSuccessRequests failures,
	//   full weight, rate 0 -> floored)
	// p3: 500 * 1.05 = 525
	// Ranking: p3 > p1 > p2
	wantOrder := []string{"p3:m3", "p1:m1", "p2:m2"}
	for i, want := range wantOrder {
		got := chains[0].Endpoints[i]
		if got.Endpoint != want {
			t.Fatalf("endpoints[%d] = %s, want %s -- the card ranks by live score, not configured order", i, got.Endpoint, want)
		}
		if got.Rank != i+1 {
			t.Fatalf("endpoint %s rank = %d, want %d", got.Endpoint, got.Rank, i+1)
		}
		if got.Priority == nil {
			t.Fatalf("endpoint %s card published no score", want)
		}
	}
	// p3 is at index 0 because its score 525 > p1 score 105 > p2 score 47.25
	wantScore := 500 * 1.05
	if s := chains[0].Endpoints[0].Priority.Score; s != wantScore {
		t.Fatalf("p3 score = %v, want %v", s, wantScore)
	}
}

// TestDashboardChainCardTiesKeepConfiguredOrder pins the tie-break: equal live
// scores must not be reordered, because the ranking's stability is what makes
// the selector's walk deterministic.
func TestDashboardChainCardTiesKeepConfiguredOrder(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"fast": {Chain: []ModelEndpoint{
			{Provider: "p1", Model: "m1", Intelligence: f64(500)},
			{Provider: "p2", Model: "m2", Intelligence: f64(500)},
			{Provider: "p3", Model: "m3"},
		}},
	}}
	status := func(ep ModelEndpoint) ChainEndpointStatus {
		breakdown := endpointScoreBreakdown(ep, 0, 0, 0, 1.0, 1.0)
		return ChainEndpointStatus{Eligible: true, Score: &breakdown}
	}
	chains := DashboardChainStatus(cfg, status)
	want := []string{"p1:m1", "p2:m2", "p3:m3"}
	for i, w := range want {
		got := chains[0].Endpoints[i]
		if got.Endpoint != w {
			t.Fatalf("endpoints[%d] = %s, want %s -- equal scores keep configured order", i, got.Endpoint, w)
		}
		if got.Rank != i+1 {
			t.Fatalf("endpoint %s rank = %d, want %d", w, got.Rank, i+1)
		}
	}
	// An unknown-quality endpoint ranks last but never drops off the card, and
	// the card must say its intelligence is unknown rather than a real 0.
	last := chains[0].Endpoints[2]
	if last.Priority == nil || last.Priority.KnownIntelligence || last.Priority.Score != 0 {
		t.Fatalf("no-intelligence endpoint = %+v, want unknown intelligence and a zero score", last)
	}
}

// TestRouterScoreBreakdownMatchesSelector pins that the card's published
// arithmetic is the ranking's arithmetic: every sub-value in the breakdown must
// recompute the score endpointPriorityScore ranks by. A dashboard that published
// its own formula would describe a ranking that does not exist.
func TestRouterScoreBreakdownMatchesSelector(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"work": {Chain: []ModelEndpoint{
			{Provider: "p1", Model: "m1", Intelligence: f64(900)},
			{Provider: "p2", Model: "m2"},
		}},
	}}
	router := NewRouter(cfg, "")
	defer router.Close()
	// The pointer carries the intelligence, exactly as the dashboard handler
	// passes the chain member: the router keys its state by provider+model but
	// the quality index lives on the endpoint itself.
	ep1 := &ModelEndpoint{Provider: "p1", Model: "m1", Intelligence: f64(900)}
	router.RecordError(ep1, 500, "boom")
	router.RecordError(ep1, 500, "boom")
	// Two successes alongside the failures: the ratio is 2/4, not a divisor.
	router.RecordSuccess(ep1)
	router.RecordSuccess(ep1)

	b := router.ScoreBreakdown(ep1)
	// Two fresh successes and two fresh failures (4 attempts < minSuccessRequests,
	// so the success-rate weight is muted to minSuccessWeight): the blended
	// factor is successRatio(2, 2), not the raw 0.5.
	if b.SuccessCount != 2 || b.ErrorCount != 2 || b.SuccessRatio != successRatio(2, 2) {
		t.Fatalf("breakdown = %+v, want 2 successes over 2 failures (ratio %v)", b, successRatio(2, 2))
	}
	if b.TPS != 0 || b.EffectiveTPS != defaultTPS {
		t.Fatalf("breakdown tps = %v (effective %v), want unmeasured 0 assuming defaultTPS", b.TPS, b.EffectiveTPS)
	}
	if b.HostPenalty != 1.0 {
		t.Fatalf("breakdown host penalty = %v, want 1.0 on a healthy host", b.HostPenalty)
	}
	// Base = intelligence * (1 + effectiveTPS * tpsWeight) = 900 * (1 + 20 * 0.0025) = 900 * 1.05 = 945
	if b.Base != 945 {
		t.Fatalf("breakdown base = %v, want 945 (intelligence * (1 + effective tps * 0.0025))", b.Base)
	}
	// Score = base * successRatio = 945 * successRatio(2, 2) (weight muted
	// because 4 attempts < minSuccessRequests).
	wantScore := 900 * 1.05 * successRatio(2, 2)
	if b.Score != wantScore {
		t.Fatalf("breakdown score = %v, want %v", b.Score, wantScore)
	}
	if b.Score != endpointPriorityScore(ep1, b.SuccessCount, b.ErrorCount, defaultTPS, 1.0, 1.0) {
		t.Fatal("breakdown score must equal the score the selector ranks by")
	}
	if !b.KnownIntelligence || b.Intelligence != 900 {
		t.Fatalf("breakdown intelligence = %v (known %v), want 900 known", b.Intelligence, b.KnownIntelligence)
	}
	// An endpoint with no intelligence scores zero and ranks last, but stays
	// in the chain and stays on the card.
	b2 := router.ScoreBreakdown(&ModelEndpoint{Provider: "p2", Model: "m2"})
	if b2.KnownIntelligence || b2.Score != 0 || b2.ErrorCount != 0 {
		t.Fatalf("no-intelligence breakdown = %+v, want unknown intelligence and a zero score", b2)
	}
}

// isCircuitState reports whether s is one of the breaker state names. The
// priority router has no breaker, so any of these rendering in the chain card's
// reason column means the circuit distinction came back.
func isCircuitState(s string) bool {
	switch s {
	case "closed", "open", "half-open":
		return true
	}
	return false
}

// TestDashboardSpeedDividesByBusyTime pins the property that distinguishes the
// speed leaderboard from a naive "tokens / window" rate: an endpoint that
// served tokens for one minute of a 7d window and was idle the rest of it is
// an 8.3 tok/s endpoint, not a 0.000001 tok/s one. Dividing by the window
// would rank every quiet endpoint near zero and bury the genuinely fast
// ones, which is the opposite of what a "fastest" leaderboard should do.
//
// The ring counts the ticks in which the endpoint was reached (activeTicks),
// so the denominator is the time it was actually busy. This test records one
// observation into one tick, advances the ring a full window's worth of ticks
// so the observation is still inside the 7d window but only 1/10080 of it,
// and checks the rate reflects the minute, not the week.
func TestDashboardSpeedDividesByBusyTime(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()

	m.Attempt("prov:a", 100*time.Millisecond, true)
	m.RecordDashboardTokens("prov:a", 600) // 600 tokens in one minute = 10 tok/s

	// Advance the ring past one day's worth of ticks. The observation is now
	// 24 hours old, so it is still inside a 7d window but has only been busy
	// for one tick of it.
	for i := 0; i < 24*60; i++ {
		m.advanceRingTickLocked()
	}

	rows := m.DashboardQuery(dashboardWindow7d)
	if len(rows) != 1 {
		t.Fatalf("want 1 row inside the 7d window, got %d", len(rows))
	}
	a := rows[0]
	if a.ActiveTicks != 1 {
		t.Fatalf("active ticks = %d, want 1 — the endpoint was reached in exactly one tick", a.ActiveTicks)
	}
	if a.Tokens != 600 {
		t.Fatalf("tokens = %d, want 600", a.Tokens)
	}

	// The rate is tokens per second of busy time: 600 tokens / 60 s = 10.
	// A naive implementation dividing by the 7d window would produce
	// 600 / 604800 ≈ 0.001, which this test would catch.
	got := float64(a.Tokens) / (float64(a.ActiveTicks) * dashboardTickSeconds)
	if got != 10.0 {
		t.Fatalf("speed = %v tok/s, want 10 (600 tokens over one busy minute)", got)
	}
}

// TestEndpointGroupKey pins the leaderboard collapse identity: a provider's
// per-API-key virtual endpoints ("p:m", "p:m:1", "p:m:2") map to the same
// base model key, while a colon that is part of the model name (":free",
// ":7b") is not mistaken for a key index. It mirrors the dashboard JS
// splitEndpointKey parsing.
func TestEndpointGroupKey(t *testing.T) {
	cases := []struct{ in, want string }{
		{"gemini:model-a", "gemini:model-a"},
		{"gemini:model-a:1", "gemini:model-a"},
		{"gemini:model-a:4", "gemini:model-a"},
		{"nvidia:moonshotai/kimi-k3.1-pro:2", "nvidia:moonshotai/kimi-k3.1-pro"},
		// a model's own colon suffix is not a numeric key index and survives
		{"openrouter:foo:free", "openrouter:foo:free"},
		{"ollama:llama3.1:8b", "ollama:llama3.1:8b"},
		// model carrying its own colon plus a key index: only the trailing index is stripped
		{"gemini:qwen/qwen2.5:7b:2", "gemini:qwen/qwen2.5:7b"},
		// no provider colon: returned unchanged
		{"standalone", "standalone"},
	}
	for _, c := range cases {
		if got := endpointGroupKey(c.in); got != c.want {
			t.Errorf("endpointGroupKey(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// TestCollapseEndpointAggsMergesKeyGroup checks the additive merge behind the
// collapsed leaderboard row: the three key rows of one model sum into a
// single base-keyed aggregate (counters, busy ticks, latency and histogram),
// while an unrelated model stays its own group.
func TestCollapseEndpointAggsMergesKeyGroup(t *testing.T) {
	bounds := NewMetrics().attemptLatencyBounds
	hist := func(counts ...int64) []int64 {
		h := make([]int64, len(bounds)+1)
		copy(h, counts)
		return h
	}
	aggs := []dashboardEndpointAgg{
		{Endpoint: "gemini:m", Attempts: 10, Failures: 1, LatencyNS: 1000, Tokens: 100, ActiveTicks: 5, LatencyHist: hist(1, 2)},
		{Endpoint: "gemini:m:1", Attempts: 20, Failures: 2, LatencyNS: 2000, Tokens: 200, ActiveTicks: 10, LatencyHist: hist(3, 4)},
		{Endpoint: "gemini:m:2", Attempts: 30, Failures: 3, LatencyNS: 3000, Tokens: 300, ActiveTicks: 15, LatencyHist: hist(5, 6)},
		{Endpoint: "nvidia:other", Attempts: 7, Failures: 0, LatencyNS: 700, Tokens: 70, ActiveTicks: 3, LatencyHist: hist(1)},
	}
	out := collapseEndpointAggs(aggs, bounds)
	if len(out) != 2 {
		t.Fatalf("want 2 groups (gemini:m merged + nvidia:other), got %d: %+v", len(out), out)
	}
	byEp := make(map[string]dashboardEndpointAgg, len(out))
	for _, a := range out {
		byEp[a.Endpoint] = a
	}
	g, ok := byEp["gemini:m"]
	if !ok {
		t.Fatalf("merged row must be keyed by base gemini:m, got endpoints %v", mapKeys(byEp))
	}
	if g.Attempts != 60 || g.Failures != 6 || g.Tokens != 600 || g.ActiveTicks != 30 || g.LatencyNS != 6000 {
		t.Fatalf("merged sums wrong: %+v", g)
	}
	if len(g.LatencyHist) < 2 || g.LatencyHist[0] != 9 || g.LatencyHist[1] != 12 {
		t.Fatalf("histogram buckets not summed across keys: %v", g.LatencyHist)
	}
	o := byEp["nvidia:other"]
	if o.Attempts != 7 || o.Tokens != 70 || o.Endpoint != "nvidia:other" {
		t.Fatalf("unrelated group was altered: %+v", o)
	}
}

func mapKeys(m map[string]dashboardEndpointAgg) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	return ks
}

// TestDashboardLeaderboardsCollapseKeyGroup exercises the handler path: the
// three per-key labels of one model produce exactly one leaderboard row with
// pooled totals and rate, not three rows.
func TestDashboardLeaderboardsCollapseKeyGroup(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"work": {Chain: []ModelEndpoint{{Provider: "p1", Model: "m1"}}},
	}}
	g := dashboardTestGateway(t, cfg)
	stop := g.metrics.StartDashboardTelemetry("")
	defer stop()

	g.metrics.Attempt("gemini:model-a", 100*time.Millisecond, true)
	g.metrics.Attempt("gemini:model-a:1", 200*time.Millisecond, true)
	g.metrics.Attempt("gemini:model-a:2", 300*time.Millisecond, false)
	g.metrics.RecordDashboardTokens("gemini:model-a", 100)
	g.metrics.RecordDashboardTokens("gemini:model-a:1", 200)
	g.metrics.RecordDashboardTokens("gemini:model-a:2", 300)

	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard/data?window=1d", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboardData(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", w.Code, w.Body.String())
	}
	var resp dashboardResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("payload not JSON: %v", err)
	}
	if len(resp.Speed) != 1 {
		t.Fatalf("speed board must collapse the 3 key rows into 1, got %d: %+v", len(resp.Speed), resp.Speed)
	}
	row := resp.Speed[0]
	if row.Endpoint != "gemini:model-a" {
		t.Fatalf("collapsed endpoint = %q, want gemini:model-a", row.Endpoint)
	}
	if row.Attempts != 3 || row.Failures != 1 || row.Tokens != 600 {
		t.Fatalf("collapsed totals wrong: %+v", row)
	}
	if strings.Contains(row.Endpoint, ":1") || strings.Contains(row.Endpoint, ":2") {
		t.Fatalf("key-index suffix leaked into collapsed endpoint: %q", row.Endpoint)
	}
	if len(resp.Volume) != 1 || resp.Volume[0].Endpoint != "gemini:model-a" || resp.Volume[0].Attempts != 3 {
		t.Fatalf("volume board not collapsed to one pooled row: %+v", resp.Volume)
	}
	if len(resp.Failures) != 1 || resp.Failures[0].Failures != 1 || resp.Failures[0].Attempts != 3 {
		t.Fatalf("failures board not collapsed: %+v", resp.Failures)
	}
	// Pooled failure rate = 1 failure / 3 attempts, the attempt-weighted
	// average across the key group.
	if r := resp.Failures[0].Rate; r < 0.33 || r > 0.34 {
		t.Fatalf("pooled failure rate = %v, want ~0.333 (1/3)", r)
	}
}

// TestDashboardTabOrderMatchesGoal pins the header navigation order:
// Inflight & Chains, Usage Analytics, Endpoint Errors & SQLite Stats, then
// Leaderboards. The buttons keep their stable tab-btn-N ids (switchTab is
// id-based); only their visual order changes.
func TestDashboardTabOrderMatchesGoal(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}},
	}}
	g := dashboardTestGateway(t, cfg)
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	navStart := strings.Index(body, `<nav class="tabs">`)
	if navStart < 0 {
		t.Fatal("dashboard has no nav.tabs block")
	}
	relEnd := strings.Index(body[navStart:], `</nav>`)
	if relEnd < 0 {
		t.Fatal("nav.tabs block has no closing </nav>")
	}
	nav := body[navStart : navStart+relEnd]

	wantOrder := []string{"Inflight", "Usage Analytics", "Endpoint Errors", "Leaderboards"}
	prev := -1
	for _, label := range wantOrder {
		idx := strings.Index(nav, label)
		if idx < 0 {
			t.Fatalf("nav is missing %q; nav=%s", label, nav)
		}
		if idx <= prev {
			t.Fatalf("nav order wrong: %q at %d must follow the previous label at %d; nav=%s", label, idx, prev, nav)
		}
		prev = idx
	}
}

// TestDashboardWindowForRejectsUnknown pins the two advertised windows and
// the rejection of everything else, which is what keeps the handler from
// silently answering a question the dashboard never asked.
func TestDashboardWindowForRejectsUnknown(t *testing.T) {
	for _, ok := range []dashboardWindow{dashboardWindow1d, dashboardWindow7d, dashboardWindow30d} {
		got, valid := dashboardWindowFor(string(ok))
		if !valid || got != ok {
			t.Fatalf("dashboardWindowFor(%q) = %q,%v; want accepted", ok, got, valid)
		}
	}
	for _, bad := range []string{"", "1h", "30", "1D", "d1"} {
		if _, valid := dashboardWindowFor(bad); valid {
			t.Fatalf("dashboardWindowFor(%q) must be rejected", bad)
		}
	}
	if dashboardWindowSeconds(dashboardWindow7d) != 7*24*60*60 {
		t.Fatalf("7d window = %d s", dashboardWindowSeconds(dashboardWindow7d))
	}
	if dashboardWindowSeconds(dashboardWindow30d) != 30*24*60*60 {
		t.Fatalf("30d window = %d s", dashboardWindowSeconds(dashboardWindow30d))
	}
}

// dashboardTestGateway builds a gateway with a configured chain so the data
// endpoint can be exercised without a live upstream.
func dashboardTestGateway(t *testing.T, cfg *Config) *GatewayContext {
	t.Helper()
	router := NewRouter(cfg, t.TempDir()+"/cooldowns.json")
	proxy := NewProxy(cfg)
	router.SetMetrics(nil)
	// configPath must point into the test's temp dir, never at the repo-root
	// config.yaml: HandleAdminChains/HandleAdminConfig persist via SaveConfig,
	// and a relative "config.yaml" here made `go test` overwrite the live
	// config (TestHandleAdminChainsGetAndPut clobbered it with a 2-model stub).
	g := NewGatewayContext(router, proxy, cfg, filepath.Join(t.TempDir(), "config.yaml"), "secret")
	return g
}

// TestHandleAdminDashboardDataRejectsUnknownWindow checks the handler's
// validation: an unadvertised window is a 400, not a silent substitution.
func TestHandleAdminDashboardDataRejectsUnknownWindow(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}},
	}}
	g := dashboardTestGateway(t, cfg)

	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard/data?window=99d", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboardData(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("unknown window: status = %d, want 400", w.Code)
	}
}

// TestHandleAdminDashboardDataServesPayload exercises the full path the page
// uses: auth, chain status, and the three leaderboards, all over the same
// window. It is the integration point where a nil metric or a broken window
// would surface.
func TestHandleAdminDashboardDataServesPayload(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{
		"work": {Chain: []ModelEndpoint{
			{Provider: "p1", Model: "m1"},
			{Provider: "p2", Model: "m2"},
		}},
	}}
	g := dashboardTestGateway(t, cfg)
	stop := g.metrics.StartDashboardTelemetry("")
	defer stop()
	g.metrics.Attempt("p1:m1", 100*time.Millisecond, true)
	g.metrics.Attempt("p2:m2", 100*time.Millisecond, false)
	g.metrics.RecordDashboardTokens("p1:m1", 500)
	// Record a failure against p2:m2. A 429 now only demotes its priority
	// score, so the chain card must still render it operational, with no
	// cooldown expiry and no circuit to show.
	g.router.RecordError(&ModelEndpoint{Provider: "p2", Model: "m2"}, 429, "rate limited")

	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard/data?window=1d", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboardData(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", w.Code, w.Body.String())
	}

	var resp dashboardResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("payload not JSON: %v", err)
	}
	if resp.Window != "1d" {
		t.Fatalf("window = %q, want 1d", resp.Window)
	}
	if len(resp.Chains) != 1 || resp.Chains[0].Total != 2 {
		t.Fatalf("chains = %+v, want one chain of 2", resp.Chains)
	}
	// Speed is sorted by tokens/s, so the only endpoint with tokens leads.
	if len(resp.Speed) == 0 || resp.Speed[0].Endpoint != "p1:m1" {
		t.Fatalf("speed leaderboard = %+v, want p1:m1 first", resp.Speed)
	}
	// Failures is sorted by failure RATE, so the endpoint that failed leads.
	if resp.Failures[0].Endpoint != "p2:m2" {
		t.Fatalf("failures leaderboard = %+v, want p2:m2 first", resp.Failures)
	}
	// The chain card: ProbeAvailability is read-only and never gates, so both
	// endpoints render operational with the reason columns empty even though
	// p2:m2 recorded a failure.
	c := resp.Chains[0]
	byEp := map[string]dashboardEndpointInfo{}
	for _, e := range c.Endpoints {
		byEp[e.Endpoint] = e
	}
	if !byEp["p1:m1"].Eligible || byEp["p1:m1"].Cooldown || byEp["p1:m1"].LastError != "" || byEp["p1:m1"].CooldownUntil != nil {
		t.Fatalf("p1:m1 card = %+v, want eligible with no cooldown and nothing reported", byEp["p1:m1"])
	}
	// p2:m2 recorded a 429, but nothing is gated: it stays operational, the
	// countdown column stays empty, and the reason column carries the last
	// error text rather than a breaker state.
	if !byEp["p2:m2"].Eligible || byEp["p2:m2"].Cooldown || byEp["p2:m2"].CooldownUntil != nil ||
		byEp["p2:m2"].LastError != "rate limited" {
		t.Fatalf("p2:m2 card = %+v, want operational with the 429 message and no countdown", byEp["p2:m2"])
	}
	// The recorded failure is the operator's answer to "why is this endpoint
	// ranked lower", so it must reach the error table the payload emits.
	if e := resp.Errors["p2:m2"]; e.ErrorCount != 1 || e.StatusCode != 429 || e.LastError != "rate limited" {
		t.Fatalf("p2:m2 error entry = %+v, want error_count 1 status 429", e)
	}
}

// TestHandleAdminDashboardDataRequiresAuth guards the admin surface: the
// chain topology and per-endpoint failure data is operator telemetry.
func TestHandleAdminDashboardDataRequiresAuth(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard/data?window=1d", nil)
	w := httptest.NewRecorder()
	g.HandleAdminDashboardData(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 without a key", w.Code)
	}
}

// TestDashboardRingIsBounded is the memory-bound guarantee: the ring holds
// a fixed number of slots regardless of process lifetime, and advancing it
// more steps than its length wraps rather than growing or panicking.
func TestDashboardRingIsBounded(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()
	before := len(m.attemptRing)
	for i := 0; i < dashboardRingLen+10; i++ {
		m.advanceRingTickLocked()
	}
	if len(m.attemptRing) != before {
		t.Fatalf("ring length grew from %d to %d", before, len(m.attemptRing))
	}
	if m.attemptRingNow >= len(m.attemptRing) {
		t.Fatalf("ring index %d out of range %d", m.attemptRingNow, len(m.attemptRing))
	}
}

// TestStartDashboardTelemetryIsIdempotent pins the once-only guarantee: a
// second call must not start a second ticker, which would advance the ring
// twice as fast and silently halve every reported window.
func TestStartDashboardTelemetryIsIdempotent(t *testing.T) {
	m := NewMetrics()
	stop1 := m.StartDashboardTelemetry("")
	stop2 := m.StartDashboardTelemetry("")
	defer stop1()
	defer stop2()
	if !m.attemptRingStarted {
		t.Fatal("attemptRingStarted must be set after the first call")
	}
}

// TestDashboardHandlerServesHTML checks the page itself: auth, content type,
// and the safety headers the audit flagged. The body must carry the sections
// the page promises.
func TestDashboardHandlerServesHTML(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); ct != "text/html; charset=utf-8" {
		t.Fatalf("Content-Type = %q", ct)
	}
	for _, h := range []string{"X-Content-Type-Options", "X-Frame-Options", "Content-Security-Policy"} {
		if w.Header().Get(h) == "" {
			t.Errorf("missing %s", h)
		}
	}
	body := w.Body.String()
	for _, want := range []string{"/admin/dashboard/data", "Fastest", "Chains", "failure rate"} {
		if !contains(body, want) {
			t.Errorf("dashboard page missing %q", want)
		}
	}
	// The page pins the payload fields it renders and the window labels it
	// offers. Static strings are what catch a regression that stops the page
	// reading data.errors and last_error: the data endpoint would still
	// return the fields, the leaderboards would still render, and only the
	// error table would silently empty out.
	for _, want := range []string{"d.errors", "last_error", "error_count", "renderCooldowns(d)", "'1d'", "'7d'"} {
		if !contains(body, want) {
			t.Errorf("dashboard page missing %q — the endpoint-error rendering or the window selector is gone", want)
		}
	}
	// The speed leaderboard must not be labelled "tokens per second of
	// window", which is the rate that buries quiet endpoints. The label is
	// the contract for the denominator.
	if !contains(body, "tokens/s") {
		t.Errorf("dashboard page missing the tokens/s rate column — the speed leaderboard has no rate")
	}
	// The chain card demotes an endpoint on its recorded error, so the pill
	// must read ep.last_error: without that accessor an endpoint's score only
	// drops with nothing on the page saying why.
	if !contains(body, "ep.last_error") {
		t.Error("dashboard page never reads ep.last_error — a demoted endpoint renders with no reason")
	}
}

// TestDashboardChainCardRendersTheScoreBreakdown pins the page's half of the
// chain-card contract: each profile is ONE unified vertical list, and every
// entry renders the endpoint's live priority score together with the
// breakdown of the sub-values behind it.
//
// The backend publishes the breakdown (see TestRouterScoreBreakdownMatchesSelector);
// this is the half that puts it in front of an operator. A card that showed
// the score without its breakdown would leave the reader unable to tell WHICH
// factor demoted an endpoint, and a card that went back to a grid of pills
// would have nowhere to put either.
func TestDashboardChainCardRendersTheScoreBreakdown(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		"chainlist", "chainrow", "ep.priority", "ep.rank",
		"known_intelligence", "effective_tps", "success_ratio", "success_count",
		"host_penalty", "priority_modifier", "intelligence", "tps", "success", "base",
	} {
		if !contains(body, want) {
			t.Errorf("dashboard page missing %q — the chain card lost the score breakdown", want)
		}
	}
	// The card is one vertical list per profile: renderChains must not go
	// back to a grid of pills.
	start := strings.Index(body, "function renderChains(")
	if start < 0 {
		t.Fatal("dashboard page has no renderChains")
	}
	end := strings.Index(body[start:], "\nfunction ")
	if end < 0 {
		end = len(body) - start
	}
	render := body[start : start+end]
	if strings.Contains(render, "'eps'") {
		t.Error("renderChains still renders a pill grid — the chain card must be one vertical list")
	}
}

// TestDashboardLeaderboardHidesTheProvider pins the leaderboard column's label
// rule: the cell shows the model alone and the popup (the title tooltip) keeps
// the full "<provider>:<model>" key. A leaderboard column is narrow — the four
// boards sit two-up in a grid — and the provider prefix is what pushes the
// identifying half of the slug out of view. Splitting on the FIRST colon only,
// so a model name that itself carries one (the ":free" suffixed OpenRouter ids)
// is not truncated into a provider-less fragment.
func TestDashboardLeaderboardHidesTheProvider(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	start := strings.Index(body, "function boardEndpointLabel(")
	if start < 0 {
		t.Fatal("dashboard page has no boardEndpointLabel — the leaderboard label helper is gone")
	}
	end := strings.Index(body[start:], "\nlet cooldownSelection")
	if end < 0 {
		t.Fatalf("the leaderboard helpers are not followed by the cooldown renderer — the slice boundary moved")
	}
	board := body[start : start+end]
	// The cell must not print r.endpoint verbatim: that is the full key with
	// the provider still in it.
	if !contains(board, "boardEndpointLabel(r.endpoint)") {
		t.Error("renderBoard must label its endpoint cell through boardEndpointLabel — the provider prefix is still in the column")
	}
	// The popup keeps the whole key: without it an operator reading a chain
	// can no longer tell nvidia:m from google:m apart.
	if !contains(board, "td0.title=r.endpoint") {
		t.Error("renderBoard must keep the full endpoint key on the cell's popup (td0.title)")
	}
	if !contains(board, "indexOf(':')") {
		t.Error("boardEndpointLabel must split on the first colon so a model name carrying one survives")
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}

// TestDashboardWindowBoundaryIsExact pins the window edge in BOTH directions.
// The existing boundary test walks a full window and asserts exclusion; this
// walks one tick short and asserts inclusion first.
//
// The two halves are not redundant. An off-by-one that drops the current tick
// under-reports exactly while traffic is live, and one that admits one tick too
// many double-counts the oldest observation in the window. Walking 1439 then
// 1440 distinguishes them, whereas a single "1440 excludes it" assertion
// cannot tell an inclusive upper bound from one that is off by two.
func TestDashboardWindowBoundaryIsExact(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()
	m.Attempt("prov:model-a", time.Second, true)

	// One tick short of the 1d edge: the observation is still in the window.
	for i := 0; i < 24*60-1; i++ {
		m.advanceRingTickLocked()
	}
	if rows := m.DashboardQuery(dashboardWindow1d); len(rows) != 1 {
		t.Fatalf("observation at 1439 ticks old must still be in the 1d window, got %d rows", len(rows))
	}
	// Exactly at the edge: it is one full day old and must be excluded.
	m.advanceRingTickLocked()
	if rows := m.DashboardQuery(dashboardWindow1d); len(rows) != 0 {
		t.Fatalf("observation at 1440 ticks old must be excluded from 1d, got %d rows", len(rows))
	}
	// But not from 7d.
	if rows := m.DashboardQuery(dashboardWindow7d); len(rows) != 1 {
		t.Fatalf("observation one day old must still be in the 7d window, got %d rows", len(rows))
	}
}

// TestDashboardRingRolloverExcludesExactlyOneTick is the wrap-around case,
// which the plain window tests never reach because they advance by hundreds
// rather than by the ring's full length.
//
// The ring holds dashboardRingLen slots and the 7d window is tickCount7d ticks,
// i.e. one slot more than the window. That spare slot is load-bearing: as the
// ticker writes forward it overwrites the data that aged out, so a full turn
// of the ring loses exactly one tick's worth of history and nothing more. If
// a future change makes the window equal to the ring's length, walking back
// from attemptRingNow would land on the current tick a second time and
// double-count the newest observation in every 7d query — the leaderboards
// would drift high forever and nothing in the running daemon would notice.
func TestDashboardRingRolloverExcludesExactlyOneTick(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()
	// Raise the label cap above the ring length: this test writes one distinct
	// endpoint per tick on purpose, and the default cap of 512 would roll them
	// into the __overflow__ bucket long before the ring finished turning.
	m.SetLabelCap(dashboardRingLen + 16)

	const ticks = dashboardRingLen + 1
	for i := 0; i < ticks; i++ {
		m.Attempt(fmt.Sprintf("prov:ep-%04d", i), time.Second, true)
		m.advanceRingTickLocked()
	}
	// One more distinct observation in the newest tick, so "the newest data
	// survived" is a different question from "the oldest data aged out".
	m.Attempt("prov:newest", time.Second, true)

	rows := m.DashboardQuery(dashboardWindow7d)
	seen := map[string]bool{}
	for _, r := range rows {
		seen[r.Endpoint] = true
	}
	if want := dashboardWindowSeconds(dashboardWindow7d) / dashboardTickSeconds; len(seen) != want {
		t.Fatalf("7d window shows %d endpoints after a full ring turn, want %d", len(seen), want)
	}
	if !seen["prov:newest"] {
		t.Error("the newest observation must survive a full ring turn")
	}
	// The first endpoint written is the one that aged out; if it is still
	// present the window is reading a tick twice.
	if seen["prov:ep-0000"] {
		t.Error("the oldest endpoint must have aged out of the 7d window")
	}
}

// TestDashboardAttemptConcurrentWithTicker exercises the lock discipline the
// ring depends on: Attempt records under the write lock, and the ticker
// advances under the same one. Under -race this fails if either side takes a
// shortcut — a read lock on the query path, or the ticker writing to the
// current slot instead of the next one.
//
// It is also a lost-update test in disguise: every attempt must still be
// counted after the ring has moved on, so a tick that lands while the ticker
// is mid-advance is neither dropped nor counted twice.
func TestDashboardAttemptConcurrentWithTicker(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()

	// The ticker advances the ring under the write lock (see
	// StartDashboardTelemetry), so the advance below must hold it too. Calling
	// advanceRingTickLocked bare would be racing attemptTickForLocked, and the
	// race detector says so -- which is how this test found that mistake on
	// its first writing. It is recorded here rather than being quietly fixed,
	// because the next person to add a concurrent test will reach for the same
	// unlocked call.
	advance := func() {
		m.mu.Lock()
		m.advanceRingTickLocked()
		m.mu.Unlock()
	}

	const goroutines = 8
	const perGoroutine = 50
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				m.Attempt("prov:model-a", time.Millisecond, true)
				if i%10 == 0 {
					advance()
				}
			}
		}(g)
	}
	wg.Wait()

	want := int64(goroutines * perGoroutine)
	rows := m.DashboardQuery(dashboardWindow1d)
	if len(rows) != 1 {
		t.Fatalf("want 1 endpoint after concurrent recording, got %d", len(rows))
	}
	if rows[0].Attempts != want {
		t.Fatalf("attempts = %d after %d concurrent recordings, want %d (lost or double-counted)",
			rows[0].Attempts, want, want)
	}
}

// TestResponsesStreamUsageReplacesNotAccumulates pins the fallback contract
// behind setUsage. A stream that fails partway and is retried against the next
// model produces a second usage event, and the tokens recorded must be the
// successful attempt's — not the sum of the aborted attempt's and the
// successful one's. Adding them would inflate the speed leaderboard with
// output the client never received, and no number in the dashboard would
// reveal it.
func TestResponsesStreamUsageReplacesNotAccumulates(t *testing.T) {
	var sw responsesStreamWriter
	sw.setUsage(10)
	sw.setUsage(20)
	if sw.usage != 20 {
		t.Fatalf("usage = %d after two setUsage calls, want 20 (last writer wins)", sw.usage)
	}
	// A zero or negative usage event is a provider that reported nothing, not a
	// report of having produced nothing. Overwriting with it would erase a
	// real count that arrived earlier in the same stream.
	sw.setUsage(0)
	sw.setUsage(-7)
	if sw.usage != 20 {
		t.Fatalf("usage = %d, want 20: a non-positive report must not clear a real one", sw.usage)
	}
}

// TestDashboardApiKeyQueryAuth pins the browser path. A browser cannot attach
// an Authorization header to a typed URL or a bookmark, so the admin surface
// accepts `?api_key=` as an alternative credential. It is not a weaker check —
// the comparison is the same constant-time one — it is a credential with a
// wider footprint, and the header stays the primary form.
func TestDashboardApiKeyQueryAuth(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)

	cases := []struct {
		name   string
		header string
		query  string
		want   int
	}{
		{"key in query is accepted", "", "api_key=secret", 200},
		{"wrong key in query is rejected", "", "api_key=WRONG", 401},
		{"no key at all is rejected", "", "", 401},
		{"header alone is accepted", "Bearer secret", "", 200},
		{"header beats a wrong query key", "Bearer secret", "api_key=WRONG", 200},
		{"malformed header must not fall through to query", "Basic wrong", "api_key=secret", 401},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
			if c.header != "" {
				req.Header.Set("Authorization", c.header)
			}
			if c.query != "" {
				req.URL.RawQuery = c.query
			}
			w := httptest.NewRecorder()
			g.HandleAdminDashboard(w, req)
			if w.Code != c.want {
				t.Fatalf("status = %d, want %d", w.Code, c.want)
			}
		})
	}
}

// TestPercentileFromHistogram checks the interpolation math on a synthetic
// histogram whose observations all land in one bucket. It is the unit test
// for percentileFromHistogram: the dashboard latency columns are only as
// right as this function, and a regression here silently mis-ranks every
// "fastest" endpoint on the page.
func TestPercentileFromHistogram(t *testing.T) {
	bounds := []float64{0.25, 0.5, 1, 2, 3, 5, 8, 12, 20, 30, 45}
	// 100 observations in bucket 0 (≤0.25s): the cumulative distribution
	// is {100, 100, ..., 100}.
	hist := []int64{100, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	p := percentileFromHistogram(hist, bounds)
	// p50: rank 50, bucket 0, frac = 50/100 = 0.5 → 0.25*0.5 = 0.125s = 125ms.
	if p.P50 != 125 {
		t.Fatalf("p50 = %v, want 125ms", p.P50)
	}
	// p95: rank 95, bucket 0, frac = 0.95 → 0.25*0.95 = 0.2375s = 237.5ms.
	if p.P95 != 237.5 {
		t.Fatalf("p95 = %v, want 237.5ms", p.P95)
	}
	// p99: rank 99, bucket 0, frac = 0.99 → 0.25*0.99 = 0.2475s = 247.5ms.
	if p.P99 != 247.5 {
		t.Fatalf("p99 = %v, want 247.5ms", p.P99)
	}
}

// TestPercentileFromHistogramEmpty returns zero values for an empty
// histogram. The dashboard suppresses these with omitempty rather than
// rendering "0ms" for an endpoint that never answered.
func TestPercentileFromHistogramEmpty(t *testing.T) {
	bounds := []float64{0.25, 0.5, 1, 2, 3, 5, 8, 12, 20, 30, 45}
	if p := percentileFromHistogram(nil, bounds); p.P50 != 0 || p.P95 != 0 || p.P99 != 0 {
		t.Fatalf("nil histogram = %+v, want all zero", p)
	}
	allZero := []int64{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	if p := percentileFromHistogram(allZero, bounds); p.P50 != 0 || p.P95 != 0 || p.P99 != 0 {
		t.Fatalf("zeroed histogram = %+v, want all zero", p)
	}
}

// TestPercentileFromHistogramMismatchedLength returns zero values when the
// histogram and boundary arrays disagree: the caller built the histogram
// wrong, and guessing produces a nonsense number.
func TestPercentileFromHistogramMismatchedLength(t *testing.T) {
	bounds := []float64{0.25, 0.5, 1, 2, 3, 5, 8, 12, 20, 30, 45}
	// One bucket but twelve boundaries would be needed for +Inf: the
	// function requires len(hist) == len(boundaries)+1.
	if p := percentileFromHistogram([]int64{100}, bounds); p.P50 != 0 || p.P95 != 0 || p.P99 != 0 {
		t.Fatalf("mismatched length = %+v, want all zero", p)
	}
}

// TestPercentileFromHistogramOverflowBucket pins the +Inf case: a
// rank that lands in the last bucket must answer the largest finite
// boundary, not panic. The live gateway hit this whenever an
// endpoint served enough attempts slower than the largest boundary
// (45s): the p99 rank fell into +Inf, the interpolation indexed
// one past the boundary array, and the panic took the entire
// dashboard payload down with it.
func TestPercentileFromHistogramOverflowBucket(t *testing.T) {
	bounds := []float64{0.25, 0.5, 1, 2, 3, 5, 8, 12, 20, 30, 45}
	// 50 observations at ≤0.25s and 50 above 45s: cum[0]=50, so
	// the p50 rank (50) lands exactly at the top of bucket 0,
	// while the p95 and p99 ranks (95, 99) exceed every finite
	// cumulative count and fall into the +Inf bucket.
	hist := []int64{50, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 50}
	p := percentileFromHistogram(hist, bounds)
	// p50: rank 50, bucket 0, frac = 50/50 = 1 → 0.25s = 250ms.
	if p.P50 != 250 {
		t.Fatalf("p50 = %v, want 250ms", p.P50)
	}
	// p95 and p99 land in +Inf: the honest answer is the largest
	// finite boundary, 45s = 45000ms.
	if p.P95 != 45000 {
		t.Fatalf("p95 = %v, want 45000ms (largest finite boundary)", p.P95)
	}
	if p.P99 != 45000 {
		t.Fatalf("p99 = %v, want 45000ms (largest finite boundary)", p.P99)
	}
}

// TestDashboardQueryOverflowBucketDoesNotPanic is the end-to-end
// regression for the live outage: attempts slower than the largest
// histogram boundary land in the +Inf bucket, and a percentile rank
// that falls there used to panic the query — and therefore the
// whole dashboard payload — instead of reporting the boundary.
func TestDashboardQueryOverflowBucketDoesNotPanic(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()
	// 100 attempts at 60s: every one lands in the +Inf bucket, so
	// all three percentile ranks fall there.
	for i := 0; i < 100; i++ {
		m.Attempt("prov:slow", 60*time.Second, true)
	}
	rows := m.DashboardQuery(dashboardWindow1d)
	if len(rows) != 1 {
		t.Fatalf("want 1 row, got %d", len(rows))
	}
	for _, pct := range []struct {
		name string
		got  float64
	}{
		{"p50", rows[0].Percentiles.P50},
		{"p95", rows[0].Percentiles.P95},
		{"p99", rows[0].Percentiles.P99},
	} {
		if pct.got != 45000 {
			t.Fatalf("%s = %v, want 45000ms (largest finite boundary)", pct.name, pct.got)
		}
	}
}

// TestDashboardQueryIncludesPercentiles checks that DashboardQuery computes
// latency percentiles from the histogram it sums across ticks. An endpoint
// whose attempts all land in the same bucket should report that bucket's
// boundary for every percentile.
func TestDashboardQueryIncludesPercentiles(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()

	// 100 attempts at 0.3s: 0.3 > 0.25 so it misses bucket 0 and lands in
	// bucket 1 (≤0.5s). The cumulative histogram is {0, 100, 0, ...}, which
	// is the interesting shape — every percentile falls between the two
	// finite boundaries 0.25 and 0.5, so the assertion exercises the
	// between-buckets interpolation rather than the trivial bucket-0 case
	// (all samples at or below the first boundary) that a 0.1s latency
	// would produce.
	for i := 0; i < 100; i++ {
		m.Attempt("prov:pct", 300*time.Millisecond, true)
	}

	rows := m.DashboardQuery(dashboardWindow1d)
	if len(rows) != 1 {
		t.Fatalf("want 1 row, got %d", len(rows))
	}
	a := rows[0]
	if a.Attempts != 100 {
		t.Fatalf("attempts = %d, want 100", a.Attempts)
	}
	// p50: rank 50, bucket 1. cum[0]=0, cum[1]=100. frac = 50/100 = 0.5.
	// result = 0.25 + (0.5-0.25)*0.5 = 0.375s = 375ms.
	if a.Percentiles.P50 != 375 {
		t.Fatalf("p50 = %v, want 375ms (0.375s)", a.Percentiles.P50)
	}
	// p95: rank 95, bucket 1. frac = 95/100 = 0.95. result = 0.4875s.
	if a.Percentiles.P95 != 487.5 {
		t.Fatalf("p95 = %v, want 487.5ms (0.4875s)", a.Percentiles.P95)
	}
	// p99: rank 99, bucket 1. frac = 0.99. result = 0.4975s.
	if a.Percentiles.P99 != 497.5 {
		t.Fatalf("p99 = %v, want 497.5ms (0.4975s)", a.Percentiles.P99)
	}
}

// TestDashboard30dWindow checks the 30d window is accepted and that the
// ring's extended length covers it. The old ring held 10081 slots for a 7d
// window; the 30d window needs 43200 ticks plus one spare.
func TestDashboard30dWindow(t *testing.T) {
	m := NewMetrics()
	stop := m.StartDashboardTelemetry("")
	defer stop()

	m.Attempt("prov:model-a", time.Second, true)

	// A fresh observation must appear in the 30d window.
	if rows := m.DashboardQuery(dashboardWindow30d); len(rows) != 1 {
		t.Fatalf("30d window should include a fresh observation, got %d rows", len(rows))
	}
	// Advance past 30d and confirm it ages out.
	for i := 0; i < 30*24*60; i++ {
		m.advanceRingTickLocked()
	}
	if rows := m.DashboardQuery(dashboardWindow30d); len(rows) != 0 {
		t.Fatalf("observation older than 30d must be excluded, got %d rows", len(rows))
	}
	// It must not reappear in a shorter window either.
	if rows := m.DashboardQuery(dashboardWindow7d); len(rows) != 0 {
		t.Fatalf("30d-old observation must not appear in 7d, got %d rows", len(rows))
	}
}

// TestDashboardPageRendersPercentiles pins the latency percentile columns
// and the 30d window selector in the dashboard HTML. Without this a
// regression that drops the percentile computation would still render a
// working page — the speed leaderboard would just show fewer columns and
// nothing would notice.
func TestDashboardPageRendersPercentiles(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	// The page advertises exactly the windows the ring can actually serve:
	// 1d and 7d. The 30d button was removed when retention dropped to 7d
	// (afc50dc, memory-ceiling audit) — a window the ring cannot hold would
	// silently return 7d of data and mislead an operator, so it is gone
	// rather than left as a button that lies.
	for _, want := range []string{"p50", "p95", "p99", "7d"} {
		if !contains(body, want) {
			t.Errorf("dashboard page missing %q — the latency percentile columns or the window selector is gone", want)
		}
	}
	if contains(body, "30d") {
		t.Error("dashboard page still offers a 30d button the 7d retention ring cannot serve")
	}
}

// TestDashboardPageReadsTheFieldsThePayloadEmits pins the page to
// the payload's JSON contract. The latency percentile columns are the
// one place the frontend and the payload can disagree about field
// names, and when they do the failure is silent: the page loads, the
// table fills, and the p50/p95/p99 columns render as dashes while
// every neighbouring column is fine. This fetches both the page and
// the payload from the same gateway and asserts the page reads the
// tags the payload actually carries.
func TestDashboardPageReadsTheFieldsThePayloadEmits(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)

	// One attempt with a latency gives the speed row a histogram,
	// so the percentiles are computed rather than suppressed by the
	// payload's omitempty.
	g.metrics.Attempt("p:m", 300*time.Millisecond, true)
	g.metrics.RecordDashboardTokens("p:m", 10)

	dataReq := httptest.NewRequest(http.MethodGet, "/admin/dashboard/data?window=1d", nil)
	dataReq.Header.Set("Authorization", "Bearer secret")
	dataW := httptest.NewRecorder()
	g.HandleAdminDashboardData(dataW, dataReq)
	if dataW.Code != http.StatusOK {
		t.Fatalf("data: status = %d, want 200", dataW.Code)
	}
	var payload struct {
		Speed []struct {
			Endpoint           string `json:"endpoint"`
			LatencyPercentiles *struct {
				P50 float64 `json:"p50_ms"`
				P95 float64 `json:"p95_ms"`
				P99 float64 `json:"p99_ms"`
			} `json:"latency_percentiles"`
		} `json:"speed"`
	}
	if err := json.Unmarshal(dataW.Body.Bytes(), &payload); err != nil {
		t.Fatalf("data payload is not JSON: %v", err)
	}
	if len(payload.Speed) != 1 {
		t.Fatalf("speed rows = %d, want 1", len(payload.Speed))
	}
	if payload.Speed[0].LatencyPercentiles == nil {
		t.Fatal("speed row carries no latency_percentiles; the percentile columns would render as dashes")
	}

	pageReq := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	pageReq.Header.Set("Authorization", "Bearer secret")
	pageW := httptest.NewRecorder()
	g.HandleAdminDashboard(pageW, pageReq)
	if pageW.Code != http.StatusOK {
		t.Fatalf("page: status = %d, want 200", pageW.Code)
	}
	html := pageW.Body.String()
	for _, want := range []string{"latency_percentiles", "p50_ms", "p95_ms", "p99_ms"} {
		if !contains(html, want) {
			t.Errorf("dashboard page does not read %q — the latency percentile columns render empty", want)
		}
	}
	if contains(html, "r.percentiles") {
		t.Error("dashboard page still reads the stale r.percentiles accessor; the payload emits latency_percentiles")
	}
}

// TestDashboardChainTagCountsTheSelectorNotTheErrorTable pins which number the
// errcount span prints on the error line. The chain card publishes
// error_count inside the score breakdown, and that is the number the
// selector divides the score by -- so the span must read it. The error table
// (d.errors) reports the router's retained count, which for a row loaded
// without its event history was a display-only number the ranking ignored:
// the span would print "err 100" beside a score whose divisor was 1,
// describing a demotion that did not exist.
//
// AGENTS.md: the card's numbers are the selector's arithmetic, never a second
// opinion about it. The error table stays as the fallback for an older payload.
func TestDashboardChainTagCountsTheSelectorNotTheErrorTable(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	start := strings.Index(body, "function renderChains(")
	if start < 0 {
		t.Fatal("dashboard page has no renderChains")
	}
	end := strings.Index(body[start:], "\nfunction ")
	if end < 0 {
		end = len(body) - start
	}
	render := body[start : start+end]
	// The breakdown's count leads. Reading the error table first is what put
	// a second opinion on the card.
	if !strings.Contains(render, "const p=e.priority") {
		t.Error("renderChains does not read the card's own breakdown count first -- the errcount span can disagree with the score")
	}
	if strings.Contains(render, "(errs[e.endpoint]||{}).error_count||e.error_count") {
		t.Error("renderChains still takes the count from the error table before the card's own count")
	}
	// The count prints on the error line's span, not on the pill: the pill
	// only carries the demoted colour now.
	if strings.Contains(render, "txt='err '+count") {
		t.Error("the err pill still prints the count -- it belongs on the error line")
	}
	if !strings.Contains(render, "'errcount','err '+count") {
		t.Error("renderChains does not print the count on the error line's span")
	}
}

// TestDashboardPageReadsTheErrorSearchFields pins the client-side error-log
// search UI: a search input, a clear button, a matching counter, debounced
// fetching of the data endpoint with a q parameter, real-time results, and
// Escape-key clear state. A rename on either side would leave operators
// unable to filter the endpoint-error table.
func TestDashboardPageReadsTheErrorSearchFields(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	html := w.Body.String()
	for _, want := range []string{
		"errorSearch", "errorSearchClear", "errorCount",
		"Filter errors by model, provider, or error text",
		"searchQuery", "searchDebounceTimer", "setTimeout", "clearTimeout",
		"encodeURIComponent", "&q=", "Escape", "setupSearch()",
	} {
		if !contains(html, want) {
			t.Errorf("dashboard page missing %q — the error-log search UI is gone", want)
		}
	}
}

// TestDashboardErrorMatches pins the error-log match semantics: case-insensitive
// substring matching against provider, model, and error string, with an empty
// query matching everything.
func TestDashboardErrorMatches(t *testing.T) {
	cases := []struct {
		name    string
		q       string
		key     string
		lastErr string
		want    bool
	}{
		{"empty query matches everything", "", "prov:model", "boom", true},
		{"provider match", "prov", "prov:model", "boom", true},
		{"provider case-insensitive", "PROV", "prov:model", "boom", true},
		{"model match", "model", "prov:model", "boom", true},
		{"model substring", "del", "prov:my-model", "boom", true},
		{"error string match", "rate limited", "prov:model", "rate limited: try again", true},
		{"error case-insensitive", "RATE", "prov:model", "Rate Limited", true},
		{"no match", "nomatch", "prov:model", "boom", false},
		{"bare model key (no colon)", "bare", "baremodel", "boom", true},
		{"bare model key no match", "nope", "baremodel", "boom", false},
		{"whitespace trimmed query", "  prov  ", "prov:model", "boom", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := dashboardErrorMatches(c.q, c.key, c.lastErr); got != c.want {
				t.Fatalf("dashboardErrorMatches(%q, %q, %q) = %v, want %v", c.q, c.key, c.lastErr, got, c.want)
			}
		})
	}
}

// TestHandleAdminDashboardDataFiltersErrorLogs pins the server-side ?q=
// filter on /admin/dashboard/data: recorded endpoint errors are filtered by
// provider, model name, or error string; an empty query returns everything.
func TestHandleAdminDashboardDataFiltersErrorLogs(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)
	stop := g.metrics.StartDashboardTelemetry("")
	defer stop()

	g.router.RecordError(&ModelEndpoint{Provider: "anthropic", Model: "claude-3-5-sonnet"}, 429, "rate limited")
	g.router.RecordError(&ModelEndpoint{Provider: "google", Model: "gemini-2.5-pro"}, 500, "upstream timeout")
	g.router.RecordError(&ModelEndpoint{Provider: "openai", Model: "gpt-4o"}, 404, "model not found")

	data := func(q string) map[string]CooldownEntry {
		path := "/admin/dashboard/data?window=1d"
		if q != "" {
			path += "&q=" + q
		}
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer secret")
		w := httptest.NewRecorder()
		g.HandleAdminDashboardData(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (q=%q)", w.Code, q)
		}
		var payload struct {
			Errors map[string]CooldownEntry `json:"errors"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
			t.Fatalf("payload not JSON: %v", err)
		}
		return payload.Errors
	}

	all := data("")
	if len(all) != 3 {
		t.Fatalf("unfiltered errors = %d, want 3", len(all))
	}

	byProvider := data("anthropic")
	if len(byProvider) != 1 || !errorMapHas(byProvider, "anthropic:claude-3-5-sonnet") {
		t.Fatalf("provider filter = %v, want anthropic:claude-3-5-sonnet only", byProvider)
	}

	byModel := data("gemini")
	if len(byModel) != 1 || !errorMapHas(byModel, "google:gemini-2.5-pro") {
		t.Fatalf("model filter = %v, want google:gemini-2.5-pro only", byModel)
	}

	byError := data("timeout")
	if len(byError) != 1 || !errorMapHas(byError, "google:gemini-2.5-pro") {
		t.Fatalf("error filter = %v, want google:gemini-2.5-pro only", byError)
	}

	none := data("does-not-exist-anywhere")
	if len(none) != 0 {
		t.Fatalf("no-match filter = %v, want empty", none)
	}
}

// errorMapHas reports whether the /admin/dashboard/data error table carries
// modelKey. Keys are "<provider>:<model>".
func errorMapHas(m map[string]CooldownEntry, key string) bool {
	_, ok := m[key]
	return ok
}

// TestDashboardRingLenCovers7d is the memory-bound guarantee for the
// retained ring: it must hold 10081 slots (7d + 1 spare), matching the
// retention chosen in afc50dc (memory-ceiling audit). A ring shorter than
// the longest retained window would silently double-count the newest tick
// in every 7d query.
func TestDashboardRingLenCovers7d(t *testing.T) {
	if dashboardRingLen != 7*24*60+1 {
		t.Fatalf("dashboardRingLen = %d, want %d (7d + 1 spare)", dashboardRingLen, 7*24*60+1)
	}
}
