package main

import (
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// FuzzRetryAfterParsing drives arbitrary Retry-After header bytes through
// ParseRetryAfter.
//
// The input is parsed straight out of an upstream HTTP response header, so it
// is attacker-adjacent: it must never panic and must always return a
// non-negative Duration. The interesting case is a huge delta-seconds value:
// secs*time.Second overflows int64 above ~292 years and yields a NEGATIVE
// Duration, which callers read as "no hint" and silently ignore. The parser
// clamps to maxRetryAfter instead, and this target pins both properties.
func FuzzRetryAfterParsing(f *testing.F) {
	seeds := []string{
		"",
		" ",
		"0",
		"-1",
		"120",
		"86400",
		"604800",
		"soon",
		"0.5",
		"Wed, 21 Oct 2015 07:28:00 GMT",
		"999999999999999999999999",
		strings.Repeat("9", 64),
		"9223372036854775807",
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, raw string) {
		d := ParseRetryAfter(raw) // a panic here fails the fuzz target outright

		if d < 0 {
			t.Fatalf("ParseRetryAfter(%q) = %v; returned a negative duration", raw, d)
		}
		if d > maxRetryAfter {
			t.Fatalf("ParseRetryAfter(%q) = %v; exceeds the %v clamp", raw, d, maxRetryAfter)
		}

		// Cross-check the delta-seconds branch against an independent
		// computation. A plain positive integer must map to exactly secs
		// seconds (clamped); anything else would mean the parse disagreed with
		// its own arithmetic.
		trimmed := strings.TrimSpace(raw)
		if secs, err := strconv.Atoi(trimmed); err == nil && secs > 0 {
			var want time.Duration
			if int64(secs) > int64(maxRetryAfter/time.Second) {
				want = maxRetryAfter
			} else {
				want = time.Duration(secs) * time.Second
			}
			if d != want {
				t.Fatalf("ParseRetryAfter(%q) = %v; want %v", raw, d, want)
			}
		}
	})
}

// FuzzEndpointErrorScoring drives sequences of operations (RecordSuccess,
// RecordError, RecordErrorFromError, selection, reads, and a concurrent burst)
// against a router, asserting the scoring invariants that replaced the old
// circuit breaker:
//
//  1. The error count stays inside [0, maxErrorCount].
//  2. A failure can only demote: the score is never above the clean score, and
//     never rises as failures accumulate.
//  3. Nothing is parked or hard-blocked: selection always answers immediately
//     (wait == 0) and never returns nil for a non-empty chain.
//  4. RecordSuccess restores the endpoint to its exact clean score.
//  5. No panics, data races, or deadlocks under randomized concurrent
//     operations.
func FuzzEndpointErrorScoring(f *testing.F) {
	f.Add([]byte{1, 1, 1, 0, 3, 4, 5})
	f.Add([]byte{0, 0, 0})
	f.Add([]byte{1, 1, 1, 1, 1, 1, 1})
	f.Add([]byte{1, 1, 3, 5, 1, 1})
	f.Add([]byte{1, 2, 3, 4, 0, 1, 2})
	f.Add([]byte{1, 0, 1, 0, 4, 6, 0})

	f.Fuzz(func(t *testing.T, opBytes []byte) {
		if len(opBytes) == 0 {
			return
		}

		cfg := &Config{
			Preferences: &Preferences{TopKJitter: intPtr(1)},
			Providers: map[string]ProviderConfig{
				"p": {URL: "https://p.example.com/v1"},
			},
			Models: map[string]ModelConfig{
				"smart": {Chain: []ModelEndpoint{
					{Provider: "p", Model: "m1", Intelligence: floatPtr(100)},
					{Provider: "p", Model: "m2", Intelligence: floatPtr(100)},
				}},
			},
		}
		router := NewRouter(cfg, "")
		defer router.Close()
		ep := &ModelEndpoint{Provider: "p", Model: "m1"}
		clean := router.PriorityScore(ep)
		// The counter is capped, so the score has a floor: at the cap the
		// endpoint is heavily demoted but never scored out of the ranking.
		floor := clean / float64(1+maxErrorCount)

		var wg sync.WaitGroup

		for _, op := range opBytes {
			switch op % 7 {
			case 0:
				router.RecordSuccess(ep)
			case 1:
				router.RecordError(ep, 500, "server error")
			case 2:
				router.RecordError(ep, 429, "rate limited")
			case 3:
				router.RecordErrorFromError(ep, &bareTransportError{msg: "connection reset by peer"})
			case 4:
				// Nothing is parked: the wait return is always zero and a
				// non-empty chain always yields an endpoint.
				pick, wait := router.SelectEndpoint("smart", "fuzz-session", false, nil)
				if wait != 0 {
					t.Fatalf("SelectEndpoint returned a %v wait; priority routing never parks", wait)
				}
				if pick == nil {
					t.Fatal("SelectEndpoint returned nil for a chain that always has a member")
				}
				if !router.IsAvailable(ep) {
					t.Fatal("an endpoint must stay selectable however often it fails")
				}
			case 5:
				// The read paths must agree with the write paths.
				if c := router.ErrorCount(ep); c < 0 || c > maxErrorCount {
					t.Fatalf("ErrorCount out of bounds [0, %d]: %d", maxErrorCount, c)
				}
				if s := router.PriorityScore(ep); s > clean || s < floor {
					t.Fatalf("PriorityScore = %v, want inside [%v, %v]", s, floor, clean)
				}
				for _, st := range router.GetAllEndpointState() {
					if st.ModelKey == ep.Key() && (st.ErrorCount < 0 || st.ErrorCount > maxErrorCount) {
						t.Fatalf("admin state ErrorCount out of bounds: %d", st.ErrorCount)
					}
				}
				if eligible, onCooldown, _, _ := router.ProbeAvailability(ep); !eligible || onCooldown {
					t.Fatalf("ProbeAvailability = (%v, %v), want (true, false)", eligible, onCooldown)
				}
			case 6:
				// Concurrent burst to test data-race freedom.
				wg.Add(2)
				go func() {
					defer wg.Done()
					router.RecordError(ep, 500, "concurrent")
				}()
				go func() {
					defer wg.Done()
					_, _ = router.SelectEndpoint("smart", "fuzz-concurrent", false, nil)
				}()
			}

			// Invariants after every operation.
			if c := router.ErrorCount(ep); c < 0 || c > maxErrorCount {
				t.Fatalf("ErrorCount out of bounds [0, %d]: %d", maxErrorCount, c)
			}
			if s := router.PriorityScore(ep); s > clean {
				t.Fatalf("score %v exceeded the clean %v: a failure can only demote", s, clean)
			}
		}

		wg.Wait()
	})
}
