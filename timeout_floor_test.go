package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

// This file pins the deadline floor.
//
// The gateway used to size its own upstream deadlines in seconds: a 5s
// per-attempt timeout, a 12s/20s fallback budget, a 10s dial. A provider
// that was healthy but slow -- a cold model, a busy free tier, a first-token
// prefill -- was cut off before it could answer, and the cut produced
// "context deadline exceeded" instead of a clean fallback to the next model
// in the chain.
//
// minContextTimeout is the floor on every deadline the GATEWAY derives by
// itself. It does not override an operator's explicit ceiling
// (max_interruption, a provider's own timeout): that is a deliberate "fail
// over faster" decision, and the deadline it produces stays internal.

// TestGatewayDeadlineFloor proves the deadlines the gateway sizes for itself
// are never shorter than the floor, on any surface.
func TestGatewayDeadlineFloor(t *testing.T) {
	// The per-attempt budget of every request size.
	for _, tokens := range []int{0, 4, 1000, 10_001, 100_000, 600_000, 2_000_000} {
		if got := requestTimeout(tokens); got < minContextTimeout {
			t.Errorf("requestTimeout(%d) = %v, want at least the %v floor", tokens, got, minContextTimeout)
		}
	}
	// The Command Code surface derives its attempt budget from the same
	// function, so it carries the floor too.
	for _, tokens := range []int{0, 1000, 100_000} {
		if got := floorTimeout(commandCodeAttemptTimeout(tokens)); got < minContextTimeout {
			t.Errorf("commandCodeAttemptTimeout(%d) = %v, want at least the %v floor", tokens, got, minContextTimeout)
		}
	}
	// The helper itself: a non-positive duration means "no timeout" and must
	// stay that way, everything else is raised to the floor.
	if got := floorTimeout(0); got != 0 {
		t.Errorf("floorTimeout(0) = %v, want 0 (no timeout is not a short timeout)", got)
	}
	if got := floorTimeout(-5 * time.Second); got != -5*time.Second {
		t.Errorf("floorTimeout(-5s) = %v, want -5s", got)
	}
	if got := floorTimeout(time.Second); got != minContextTimeout {
		t.Errorf("floorTimeout(1s) = %v, want %v", got, minContextTimeout)
	}
	if got := floorTimeout(time.Minute); got != time.Minute {
		t.Errorf("floorTimeout(1m) = %v, want 1m", got)
	}
	// The shared transport's own phases.
	cfg := &Config{Providers: map[string]ProviderConfig{"p": {URL: "https://example.com/v1", APIKeyEnv: "K"}}}
	p := NewProxy(cfg)
	if p.baseTransport.TLSHandshakeTimeout < minContextTimeout {
		t.Errorf("TLS handshake timeout = %v, want at least the %v floor", p.baseTransport.TLSHandshakeTimeout, minContextTimeout)
	}
	if p.baseTransport.ResponseHeaderTimeout < minContextTimeout {
		t.Errorf("response header timeout = %v, want at least the %v floor", p.baseTransport.ResponseHeaderTimeout, minContextTimeout)
	}
}

// TestProviderMaxInterruptionHonorsAnExplicitCeiling proves the floor does
// NOT rewrite an operator's explicit ceiling. max_interruption is documented
// as "how long this provider may leave a client without output", and an
// operator who sets 5s for a local endpoint means it: silently raising it to
// the 30s floor would make the config a lie and would hold the client for
// half a minute on a provider that answers in milliseconds.
func TestProviderMaxInterruptionHonorsAnExplicitCeiling(t *testing.T) {
	cfg := &Config{Providers: map[string]ProviderConfig{
		"fast": {URL: "http://127.0.0.1:1", MaxInterruption: 5 * time.Second},
		"huge": {URL: "http://127.0.0.1:2", MaxInterruption: 10 * time.Minute},
		"none": {URL: "http://127.0.0.1:3"},
	}}
	if got := ProviderMaxInterruption(cfg, "fast"); got != 5*time.Second {
		t.Errorf("explicit ceiling = %v, want the configured 5s", got)
	}
	if got := ProviderMaxInterruption(cfg, "huge"); got != maxSessionInterruption {
		t.Errorf("oversized ceiling = %v, want the %v global cap", got, maxSessionInterruption)
	}
	if got := ProviderMaxInterruption(cfg, "none"); got != maxSessionInterruption {
		t.Errorf("default ceiling = %v, want %v", got, maxSessionInterruption)
	}
	if got := ProviderMaxInterruption(nil, "none"); got != maxSessionInterruption {
		t.Errorf("default ceiling without a config = %v, want %v", got, maxSessionInterruption)
	}
}

// TestUpstreamFailureMessageNeverLeaksADeadline proves a raw "context
// deadline exceeded" never reaches a client. The text reads as "the gateway
// gave up on you"; a timeout is reported as a timeout, and every other
// failure keeps its own message so an operator can debug it.
func TestUpstreamFailureMessageNeverLeaksADeadline(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"deadline", context.DeadlineExceeded, "upstream request timed out"},
		{"wrapped deadline", fmt.Errorf("upstream call: %w", context.DeadlineExceeded), "upstream request timed out"},
		{"timeout", os.ErrDeadlineExceeded, "upstream request timed out"},
		{"other", errors.New("connection reset by peer"), "connection reset by peer"},
	}
	for _, tc := range cases {
		got := upstreamFailureMessage(tc.err)
		if got != tc.want {
			t.Errorf("%s: message = %q, want %q", tc.name, got, tc.want)
		}
		if strings.Contains(strings.ToLower(got), "context deadline exceeded") {
			t.Errorf("%s: message %q still leaks the raw deadline text", tc.name, got)
		}
	}
	if got := upstreamFailureMessage(nil); got != "upstream request failed" {
		t.Errorf("nil error message = %q, want %q", got, "upstream request failed")
	}
}

// TestBudgetDeadTimeCeilingStopsTheWalk proves the walk has a cumulative
// dead-time ceiling. The 30s floor makes maxAttempts a terrible bound on its
// own (82 attempts x 30s is 41 minutes for `smart`), so the time the client
// spends WITHOUT output is bounded separately: a walk that keeps failing is
// one long interruption, and it is answered instead of being held open.
func TestBudgetDeadTimeCeilingStopsTheWalk(t *testing.T) {
	walk := newBudgetState(time.Now(), 30*time.Second, 0)
	if walk.budget != maxSessionInterruption {
		t.Fatalf("budget = %v, want %v", walk.budget, maxSessionInterruption)
	}
	if limit := walk.deadTimeLimit(); limit < walk.budget {
		t.Fatalf("dead-time limit = %v, want at least the %v budget", limit, walk.budget)
	}
	walk.next()
	if walk.spent() {
		t.Fatal("a fresh walk must not be spent")
	}
	// A walk that has been silent for longer than the ceiling is spent, and
	// no further attempt is started.
	walk.interruptedSince = time.Now().Add(-walk.deadTimeLimit() - time.Second)
	if !walk.spent() {
		t.Fatal("a walk past its dead-time ceiling must be spent")
	}
	if got := walk.attemptTimeout(30 * time.Second); got != 0 {
		t.Fatalf("attempt timeout on a spent walk = %v, want 0", got)
	}
	// Output that reached the client ends the interruption: a long
	// generation is never charged against the ceiling.
	walk.markProgress()
	if walk.spent() {
		t.Fatal("output must end the interruption")
	}
	if got := walk.attemptTimeout(30 * time.Second); got <= 0 {
		t.Fatalf("attempt timeout after progress = %v, want a positive budget", got)
	}
}

// TestCycleCeilingStopsTheWalk pins the ceiling that keeps cycling from
// becoming an unbounded loop, and pins that it scales with the chain. A dead
// chain used to be re-probed forever: the request, its goroutine and its
// sockets never closed, and the harness's own client timeout was the only
// thing that ended it (two 121s attempts = 243s against a 150s bound).
// Measured 2026-12-03.
//
// The ceiling is half the chain's endpoints at the 30s per-attempt floor each
// one is allowed, so a 10-endpoint chain gets 5 x 30s = 150s: long enough to
// actually walk the chain, still finite.
func TestCycleCeilingStopsTheWalk(t *testing.T) {
	// A 1s attempt sizes a 2s budget, so the chain-derived floor is what the
	// limit is measured against, without waiting out a real interruption
	// window.
	const chainLen = 10
	walk := newBudgetState(time.Now(), time.Second, chainLen)
	if got, want := walk.cycleLimit(), 150*time.Second; got != want {
		t.Fatalf("cycle limit = %v, want %v (half of %d endpoints at the 30s floor)", got, want, chainLen)
	}
	// Two interruption windows are always allowed, however short the chain.
	if got, want := cycleWallClock(2), maxFallbackWallClock; got != want {
		t.Fatalf("cycle wall clock for a 2-endpoint chain = %v, want the %v floor", got, want)
	}
	if got, want := cycleWallClock(0), maxFallbackWallClock; got != want {
		t.Fatalf("cycle wall clock for an unknown chain = %v, want the %v floor", got, want)
	}
	walk.next()
	if walk.capped() {
		t.Fatal("a fresh walk must not be capped")
	}
	walk.start = time.Now().Add(-walk.cycleLimit() - time.Second)
	if !walk.capped() {
		t.Fatal("a walk past its cycle ceiling must be capped")
	}
	if cycleChain(context.Background(), walk, map[string]bool{}, nil) {
		t.Fatal("cycleChain must refuse a capped walk instead of rolling over again")
	}
	gw := &GatewayContext{}
	if got := gw.cycleOrAnswer(context.Background(), walk, map[string]bool{}, nil); got != cycleDenied {
		t.Fatalf("cycleOrAnswer on a capped walk = %v, want cycleDenied", got)
	}
	if got := gw.cycleOrAnswer(context.Background(), newBudgetState(time.Now(), time.Second, 0), nil, nil); got != cycleAgain {
		t.Fatalf("cycleOrAnswer on a fresh walk = %v, want cycleAgain", got)
	}
}

// TestCycleWallClockScalesWithTheChain pins the formula: half the chain's
// endpoints at the 30s per-attempt floor, never below the fallback wall clock.
// The shipped `smart` chain is 25 endpoints once every provider API key is
// expanded, so its ceiling is 12 x 30s = 360s -- a flat 60s cap stopped that
// walk after two attempts with 23 endpoints it never reached still healthy.
func TestCycleWallClockScalesWithTheChain(t *testing.T) {
	cases := []struct {
		chainLen int
		want     time.Duration
	}{
		{0, maxFallbackWallClock}, // unknown length -> flat floor
		{1, maxFallbackWallClock}, // half of 1 rounds down -> floor
		{2, maxFallbackWallClock}, // 1 x 30s -> floor
		{4, maxFallbackWallClock}, // 2 x 30s = 60s -> floor
		{6, 90 * time.Second},     // 3 x 30s
		{10, 150 * time.Second},   // 5 x 30s
		{25, 360 * time.Second},   // 12 x 30s (smart, keys expanded)
	}
	for _, tc := range cases {
		if got := cycleWallClock(tc.chainLen); got != tc.want {
			t.Errorf("cycleWallClock(%d) = %v, want %v", tc.chainLen, got, tc.want)
		}
	}
	// A long chain's walk is never shorter than two interruption windows, and
	// the dead-time ceiling moves with it: both are what actually stops a walk.
	walk := newBudgetState(time.Now(), 30*time.Second, 25)
	if got, want := walk.cycleLimit(), 360*time.Second; got != want {
		t.Fatalf("25-endpoint cycle limit = %v, want %v", got, want)
	}
	if got, want := walk.deadTimeLimit(), 360*time.Second; got != want {
		t.Fatalf("25-endpoint dead-time limit = %v, want %v", got, want)
	}
}

// TestCappedWalkAnswersAVisibleFailure pins the shape of the capped answer. An
// empty 200 is the defect the whole cycling policy exists to prevent: it is
// invisible to the client, which retries the same body forever, and the session
// id derives from the body so every retry lands on the same exhausted walk.
func TestCappedWalkAnswersAVisibleFailure(t *testing.T) {
	gw := &GatewayContext{}
	rec := httptest.NewRecorder()
	gw.writeCycleExhausted(rec, "s1", 62*time.Second)
	if rec.Code != 503 {
		t.Fatalf("capped chat completion = HTTP %d, want 503", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "5" {
		t.Errorf("Retry-After = %q, want 5", got)
	}
	if got := rec.Header().Get("X-Airouter-Degraded"); got != "cycle-exhausted" {
		t.Errorf("X-Airouter-Degraded = %q, want cycle-exhausted", got)
	}
	var body ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("capped body is not an error envelope: %v (%s)", err, rec.Body.String())
	}
	if body.Error.Message == "" {
		t.Error("the capped answer carries no reason; it must be diagnosable")
	}
	if body.Error.Type != "service_unavailable_error" || body.Error.Code != "503" {
		t.Errorf("error shape = %+v, want service_unavailable_error/503", body.Error)
	}
	if strings.Contains(rec.Body.String(), "choices") {
		t.Errorf("the capped answer must not look like a completion: %s", rec.Body.String())
	}

	// Streaming: an SSE error event, then exactly one terminating sentinel.
	rec2 := httptest.NewRecorder()
	writeCycleExhaustedSSE(rec2, rec2, 62*time.Second)
	out := rec2.Body.String()
	if !strings.Contains(out, "event: error") {
		t.Errorf("capped stream carries no error event: %s", out)
	}
	if n := strings.Count(out, "data: [DONE]"); n != 1 {
		t.Errorf("capped stream has %d [DONE] sentinels, want exactly 1", n)
	}
	if strings.TrimSpace(out)[strings.LastIndex(strings.TrimSpace(out), "\n")+1:] != "data: [DONE]" {
		t.Errorf("capped stream does not end on [DONE]: %s", out)
	}

	// Responses: response.failed is terminal, never a completed empty response.
	rec3 := httptest.NewRecorder()
	writeCycleExhaustedResponsesSSE(rec3, rec3, "smart", 62*time.Second)
	out3 := rec3.Body.String()
	if !strings.Contains(out3, "event: response.failed") {
		t.Errorf("capped Responses stream carries no response.failed: %s", out3)
	}
	if strings.Contains(out3, "response.completed") {
		t.Errorf("capped Responses stream reports a completion the client was never served: %s", out3)
	}
}
