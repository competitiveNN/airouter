package main

import (
	"testing"
	"time"
)

// The success rate is the multiplier the priority score ranks by, so a rate
// that cannot move is a ranking that cannot respond. Both sides of the rate
// used to be capped independently at maxErrorCount, which pinned every endpoint
// with a hundred of each at exactly 100/200 = 0.5 whatever its traffic did
// afterwards: the live cooldowns.db had seven endpoints reading exactly that,
// including ones whose recent attempts were overwhelmingly successful.

// ratioConfig is a one-endpoint chain, so the only thing that can move a score
// is the ratio itself.
func ratioConfig() *Config {
	return &Config{
		Providers: map[string]ProviderConfig{"p": {URL: "https://p"}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p", Model: "m1", Intelligence: floatPtr(100)},
			}},
		},
	}
}

// recordAttempts drives n attempts against ep, failing every failEvery-th one.
func recordAttempts(r *Router, ep *ModelEndpoint, n, failEvery int) {
	for i := 0; i < n; i++ {
		if failEvery > 0 && i%failEvery == 0 {
			r.RecordError(ep, 429, "rate limited")
			continue
		}
		r.RecordSuccess(ep)
	}
}

func TestSuccessRateIsNotPinnedAtHalfByTheEventCap(t *testing.T) {
	r := NewRouter(ratioConfig(), "")
	defer r.Close()
	ep := &ModelEndpoint{Provider: "p", Model: "m1", Intelligence: floatPtr(100)}

	clean := r.PriorityScore(ep)

	// Traffic that saturates BOTH sides of the rate: 400 attempts failing one
	// in four is a 0.75 success rate carried by 100 failures and 300 successes.
	recordAttempts(r, ep, 400, 4)
	b := r.ScoreBreakdown(ep)
	if b.SuccessRatio <= 0.5 {
		t.Fatalf("ratio for a 0.75 success rate = %v, want above 0.5: the symmetric "+
			"per-side cap clamped it to 100/200 (successes=%d errors=%d)",
			b.SuccessRatio, b.SuccessCount, b.ErrorCount)
	}

	// The endpoint recovers: every following attempt is answered. The rate must
	// follow the traffic it is now seeing rather than stay welded to 0.5
	// because both event lists are full.
	before := r.PriorityScore(ep)
	recordAttempts(r, ep, 200, 0)
	if got := r.PriorityScore(ep); got <= before {
		t.Fatalf("score after 200 consecutive successes = %v, want above the stuck %v: "+
			"the ratio is an absorbing state at the cap", got, before)
	}
	if got := r.PriorityScore(ep); got != clean {
		t.Fatalf("recovered score = %v, want the clean %v: an endpoint that answers "+
			"every attempt must rank at full rate again", got, clean)
	}
}

// The empty-history fast path must agree with the window search it
// replaces: no retained events means no successes and no failures, one
// populated side is still counted when the other is empty, and events that
// aged out of the 24h window count on neither side.
func TestAttemptWindowCountsEmptyHistory(t *testing.T) {
	now := time.Now()
	if s, f := attemptWindowCounts(nil, nil, now); s != 0 || f != 0 {
		t.Fatalf("no history = (%d, %d), want (0, 0)", s, f)
	}
	if s, f := attemptWindowCounts([]attemptEvent{}, []attemptEvent{}, now); s != 0 || f != 0 {
		t.Fatalf("empty slices = (%d, %d), want (0, 0)", s, f)
	}
	fresh := []attemptEvent{{Timestamp: now.Add(-time.Hour)}}
	if s, f := attemptWindowCounts(fresh, nil, now); s != 1 || f != 0 {
		t.Fatalf("successes only = (%d, %d), want (1, 0)", s, f)
	}
	if s, f := attemptWindowCounts(nil, fresh, now); s != 0 || f != 1 {
		t.Fatalf("failures only = (%d, %d), want (0, 1)", s, f)
	}
	stale := []attemptEvent{{Timestamp: now.Add(-25 * time.Hour)}}
	if s, f := attemptWindowCounts(stale, stale, now); s != 0 || f != 0 {
		t.Fatalf("stale only = (%d, %d), want (0, 0)", s, f)
	}
	if s, f := attemptWindowCounts(fresh, stale, now); s != 1 || f != 0 {
		t.Fatalf("fresh successes + stale failures = (%d, %d), want (1, 0)", s, f)
	}
}

// The bound survives: the retained attempt history stays capped, so a busy
// endpoint cannot grow it without limit.
func TestAttemptHistoryStaysBounded(t *testing.T) {
	r := NewRouter(ratioConfig(), "")
	defer r.Close()
	ep := &ModelEndpoint{Provider: "p", Model: "m1", Intelligence: floatPtr(100)}

	recordAttempts(r, ep, 1000, 2)
	r.mu.RLock()
	defer r.mu.RUnlock()
	cd := r.cooldowns[ep.Key()]
	total := len(cd.ErrorEvents) + len(cd.SuccessEvents)
	if total > maxErrorCount {
		t.Fatalf("retained %d attempt events, want <= %d: the cap is the memory bound",
			total, maxErrorCount)
	}
	if cd.ErrorCount != len(cd.ErrorEvents) || cd.SuccessCount != len(cd.SuccessEvents) {
		t.Fatalf("counters (%d,%d) disagree with the retained events (%d,%d)",
			cd.ErrorCount, cd.SuccessCount, len(cd.ErrorEvents), len(cd.SuccessEvents))
	}
	// The retained sample is the most recent attempts, not the oldest of each
	// side, so it must still hold today's traffic.
	successes, failures := attemptWindowCounts(cd.SuccessEvents, cd.ErrorEvents, time.Now())
	if successes+failures < total {
		t.Fatalf("only %d of the %d retained events are inside the 24h window",
			successes+failures, total)
	}
}

// A row written while each side was capped on its own (100 errors + 100
// successes) must be normalized on load instead of carrying a pinned 0.5 rate
// into the ranking.
func TestPersistedSaturatedRowIsNormalizedOnLoad(t *testing.T) {
	dir := t.TempDir()
	dbPath := dir + "/cooldowns.db"
	cfg := ratioConfig()

	r := NewRouter(cfg, dbPath)
	ep := &ModelEndpoint{Provider: "p", Model: "m1"}
	// Seed the legacy shape directly: both lists at the cap, the failures older
	// than the successes -- what a recovered endpoint's history looked like
	// once the per-side cap had eaten the difference.
	r.mu.Lock()
	errs := make([]attemptEvent, maxErrorCount)
	old := time.Now().Add(-3 * time.Hour)
	for i := range errs {
		errs[i] = attemptEvent{Timestamp: old}
	}
	succs := make([]attemptEvent, maxErrorCount)
	for i := range succs {
		succs[i] = attemptEvent{Timestamp: time.Now().Add(-time.Duration(i) * time.Second)}
	}
	r.cooldowns[ep.Key()] = CooldownEntry{
		Expiry:        time.Now().Add(errorDecayWindow),
		ErrorEvents:   errs,
		SuccessEvents: succs,
	}
	r.mu.Unlock()
	r.saveCooldowns()
	r.Close()

	loaded := NewRouter(cfg, dbPath)
	defer loaded.Close()
	if got := loaded.ScoreBreakdown(ep).SuccessRatio; got <= 0.5 {
		t.Fatalf("ratio after loading a saturated row = %v, want above 0.5: the "+
			"recovery the newer attempts describe must survive the restart", got)
	}
}
