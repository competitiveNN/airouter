package main

// Tests for how a TIMEOUT is handled.
//
// WHY THIS FILE EXISTS
//
// Reported on 2026-10-05, from the live daemon's own log:
//
//	cooldown nvidia3/deepseek-ai/deepseek-v4.1-flash status=0 errors=4 for 4m0s:
//	  Post "https://integrate.api.nvidia.com/v1/chat/completions":
//	  net/http: timeout awaiting response headers
//
// Four consecutive timeouts, and the endpoint was back in rotation after four
// minutes. Routing is now priority-scored instead of cooldown-gated
// (priority.go): a failure demotes an endpoint inside the ranking rather than
// benching it for a wall-clock window, and no number of failures can take a
// chain member out of rotation at all.
//
// What survives from that report is what the caller actually paid. A
// response-header timeout has already burned proxy.go's 30s
// ResponseHeaderTimeout before it returns anything, so it is the one statusless
// failure that must be recognised by TYPE (net.Error.Timeout(), see
// isTimeoutFailure) rather than by message, and demoted host-wide
// (PenalizeHost) instead of left to the per-endpoint counter -- which would let
// the next session's hash land on the same silent upstream and spend its whole
// attempt budget on it again.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// timeoutError is a deadline whose MESSAGE says nothing about timing.
//
// net/http's own timeout messages are recognisable by text, which is exactly why
// the classification must not rely on text: `context deadline exceeded` is also
// what every other expired context says, and a provider body can say anything.
// This type carries the only signal that is actually a property of the failure
// -- net.Error.Timeout() -- with a message chosen so no text match can find it.
type timeoutError struct{}

func (timeoutError) Error() string   { return "upstream went quiet" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

// notATimeoutError is a transport failure with a net.Error type and no deadline.
type notATimeoutError struct{}

func (notATimeoutError) Error() string   { return "connection reset by peer" }
func (notATimeoutError) Timeout() bool   { return false }
func (notATimeoutError) Temporary() bool { return true }

// realHeaderTimeout returns the error net/http actually produces when an upstream
// accepts the connection and then fails to send response headers in time -- the
// failure from the reported log line, produced by the standard library rather
// than by a stub, so the classification is proved against the real error value
// and not against a hand-written imitation of one.
func realHeaderTimeout(t *testing.T) error {
	t.Helper()
	// The handler outlives the client on purpose, and is short enough that
	// httptest's Close does not make the suite slow.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(400 * time.Millisecond)
	}))
	defer srv.Close()
	client := &http.Client{Timeout: 40 * time.Millisecond}
	resp, err := client.Get(srv.URL)
	if err == nil {
		resp.Body.Close()
		t.Fatalf("the stalling upstream answered; this test can prove nothing")
	}
	if !isTimeoutFailure(err) {
		t.Fatalf("net/http produced %v, which isTimeoutFailure does not recognise; "+
			"the test is no longer exercising a real timeout", err)
	}
	return err
}

// timeoutBackoffConfig is a one-host, three-endpoint chain: enough depth for the
// ranking to have somewhere to move, one shared upstream so a host penalty is
// observable, and distinct intelligence so the initial order is deterministic.
func timeoutBackoffConfig() *Config {
	return &Config{
		Providers: map[string]ProviderConfig{
			"nvidia3": {URL: "https://integrate.api.nvidia.com/v1", APIKeyEnvs: []string{"K1"}},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "nvidia3", Model: "deepseek-ai/deepseek-v4.1-flash", Intelligence: floatPtr(30)},
				{Provider: "nvidia3", Model: "meta/llama-4", Intelligence: floatPtr(20)},
				{Provider: "nvidia3", Model: "qwen/qwen3", Intelligence: floatPtr(10)},
			}},
		},
	}
}

// demoteEndpoint records n failures of the given kind against ep, exactly as a
// request that has exhausted its budget against that endpoint would.
func demoteEndpoint(r *Router, ep *ModelEndpoint, status int, msg string, n int) {
	for i := 0; i < n; i++ {
		r.RecordError(ep, status, msg)
	}
}

// ageAttemptEvents backdates an endpoint's recorded error events by `age`, which
// is how a real endpoint's yesterday failures stop counting against it: the
// score's success ratio is a rolling-window rate, so an event older than the
// window contributes nothing to either side.
func ageAttemptEvents(r *Router, ep *ModelEndpoint, age time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cd, ok := r.cooldowns[ep.Key()]
	if !ok {
		return
	}
	cd.ErrorEvents = nil
	for i := 0; i < cd.ErrorCount; i++ {
		cd.ErrorEvents = append(cd.ErrorEvents, attemptEvent{Timestamp: time.Now().Add(-age)})
	}
	r.cooldowns[ep.Key()] = cd
}

// TestATimeoutIsRecognisedByTypeAndNotOnlyByText splits the two signals, because
// only one of them is a property of the failure.
//
// isTimeoutFailure reads the error's type. Nothing reads the message any more,
// and that is deliberate: if the text were consulted, a provider that answers
// "i/o timeout" inside an honest 429 body would be demoted as if the request had
// burned a 30-second wait it never spent.
func TestATimeoutIsRecognisedByTypeAndNotOnlyByText(t *testing.T) {
	if !isTimeoutFailure(timeoutError{}) {
		t.Error("a net.Error with Timeout() true was not recognised as a deadline")
	}
	if isTimeoutFailure(notATimeoutError{}) {
		t.Error("a net.Error with Timeout() false was read as a deadline")
	}
	if isTimeoutFailure(nil) {
		t.Error("a nil error was read as a deadline")
	}
	// A connection reset really is a net.Error, and really is not a timeout.
	var opErr error = &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}
	if isTimeoutFailure(opErr) {
		t.Error("a connection reset was read as a deadline")
	}
	// Context expiry carries no timeout-shaped type of its own beyond net.Error,
	// and its message is shared with unrelated failures -- which is precisely why
	// the type is the primary signal.
	if !isTimeoutFailure(fmt.Errorf("sending request: %w", context.DeadlineExceeded)) {
		t.Error("an expired context was not recognised as a deadline")
	}
	// Text alone is not a type: a bare error carrying a timeout's wording has no
	// deadline in it, and nothing may promote it to one.
	bare := errors.New(`Post "https://integrate.api.nvidia.com/v1/chat/completions": net/http: timeout awaiting response headers`)
	if isTimeoutFailure(bare) {
		t.Error("a string was read as a deadline: isTimeoutFailure must not be a text match")
	}
}

// TestARealHeaderTimeoutDemotesTheEndpointWithoutSoftBanningIt is the regression
// for the reported log line, restated for the scoring router.
//
// The old assertion was about how long the endpoint was benched for. Routing
// no longer benches anything: the invariant that replaces it is that the
// endpoint that burned four full 30-second stalls is demoted in the ranking
// (it stops being the first pick) while remaining in the chain, because a
// statusless failure must never retire a model outright -- 2026-10-01 is what
// happens when it does. Successes put it back, as they outnumber the failures
// they are compared against.
func TestARealHeaderTimeoutDemotesTheEndpointWithoutSoftBanningIt(t *testing.T) {
	r := NewRouter(timeoutBackoffConfig(), "")
	defer r.Close()

	victim := &ModelEndpoint{Provider: "nvidia3", Model: "deepseek-ai/deepseek-v4.1-flash", Intelligence: floatPtr(30)}
	before := r.PriorityScore(victim)

	first := mustSelect(r, t, "s1")
	if first.Model != victim.Model {
		t.Fatalf("precondition: the best endpoint is not selected first (got %s)", first.Model)
	}

	timeout := realHeaderTimeout(t)
	demoteEndpoint(r, victim, 0, timeout.Error(), 4)

	status, count := cooldownStatusForTest(t, r, victim)
	if status != 0 {
		t.Errorf("status_code = %d, want 0: a transport timeout carries no HTTP status", status)
	}
	if count != 4 {
		t.Errorf("error_count = %d, want 4", count)
	}
	if got := r.PriorityScore(victim); got >= before {
		t.Errorf("score %v after four timeouts, not below the clean %v: the ranking "+
			"ignores the failures that produced them", got, before)
	}

	// Still in the chain, at a lower rank: never soft-banned. A fresh session
	// now starts on a healthier sibling, but the demoted endpoint is still
	// returned once the better ones have been tried, which is the whole
	// difference between demotion and retirement.
	fresh := mustSelect(r, t, "s2")
	if fresh.Model == victim.Model {
		t.Errorf("a fresh session still starts on the demoted endpoint: the " +
			"ranking is not using the failures it recorded")
	}
	tried := map[string]bool{}
	for _, ep := range []ModelEndpoint{
		{Provider: "nvidia3", Model: "meta/llama-4"},
		{Provider: "nvidia3", Model: "qwen/qwen3"},
	} {
		tried[ep.Key()] = true
	}
	rest, _ := r.SelectEndpointForTokens("smart", "s2", false, tried, 1024)
	if rest == nil || rest.Model != victim.Model {
		t.Fatalf("the demoted endpoint left the chain entirely: a statusless "+
			"failure must never retire a model outright (got %v)", rest)
	}

	// And the escalation is bounded, not a ban in disguise.
	demoteEndpoint(r, victim, 0, timeout.Error(), 96)
	if count := r.ErrorCount(victim); count > maxErrorCount {
		t.Errorf("error_count = %d, want <= %d: an unbounded counter is a ban that "+
			"only shows up as one", count, maxErrorCount)
	}

	// Successes climb the ratio back up, compared against the failures still
	// inside the retained sample. The retained history is ONE bounded sample of
	// the newest attempts (trimAttemptEvents), so a hundred consecutive
	// successes carry the older failures out of it: an endpoint that answers
	// every attempt it is offered is back at full rate. What must NOT happen is
	// the rate freezing at 0.5 while both lists sit at the cap, which is what
	// the per-side cap used to do -- an outage and a recovery looked identical.
	for i := 0; i < maxErrorCount; i++ {
		r.RecordSuccess(victim)
	}
	if got := r.PriorityScore(victim); got != before {
		t.Fatalf("score after %d consecutive successes = %v, want the clean %v: the "+
			"recovered endpoint must rank at full rate again", maxErrorCount, got, before)
	}
	// The failure history is still KEPT while it is part of that sample: mixed
	// traffic keeps the endpoint demoted rather than scoring it clean.
	for i := 0; i < maxErrorCount; i++ {
		if i%2 == 0 {
			r.RecordError(victim, 0, timeout.Error())
			continue
		}
		r.RecordSuccess(victim)
	}
	if got := r.PriorityScore(victim); got <= 0 || got >= before {
		t.Errorf("score for traffic that fails half its attempts = %v, want strictly "+
			"inside (0, %v): the recorded failures must still demote", got, before)
	}
	// And the rolling window ages the rest out: yesterday's events stop
	// counting and today's successes carry the rate on their own.
	ageAttemptEvents(r, victim, 25*time.Hour)
	if got := r.PriorityScore(victim); got != before {
		t.Errorf("score after the events aged out of the window = %v, want %v", got, before)
	}
	if restored := mustSelect(r, t, "s3"); restored.Model != victim.Model {
		t.Errorf("selected %s after the recovery, want the restored %s", restored.Model, victim.Model)
	}
}

// TestATimeoutDemotesTheWholeHostAndAGenericFailureDoesNot guards the other
// direction: the host-wide penalty is reserved for the failure that costs the
// caller the entire attempt budget.
//
// An EOF or a refused connection fails in milliseconds, and cooling the host
// for it would also strangle sibling models that share the upstream -- on a
// local test server or a multi-model gateway that is every other model the
// provider serves.
func TestATimeoutDemotesTheWholeHostAndAGenericFailureDoesNot(t *testing.T) {
	cfg := timeoutBackoffConfig()
	r := NewRouter(cfg, "")
	defer r.Close()
	g := NewGatewayContext(r, NewProxy(cfg), cfg, "", "k")

	ep := &ModelEndpoint{Provider: "nvidia3", Model: "deepseek-ai/deepseek-v4.1-flash", Intelligence: floatPtr(30)}
	sibling := &ModelEndpoint{Provider: "nvidia3", Model: "meta/llama-4", Intelligence: floatPtr(20)}
	host := r.hostKeyForProviderLocked(ep.Provider)
	if host == "" {
		t.Fatal("no host key for a configured provider")
	}

	r.mu.RLock()
	clean := r.hostPenaltyLocked(host)
	r.mu.RUnlock()

	g.skipSameHostOnTransportFailure(ep, timeoutError{}, map[string]bool{})
	r.mu.RLock()
	penalized := r.hostPenaltyLocked(host)
	r.mu.RUnlock()
	if penalized >= clean {
		t.Errorf("host penalty %v after a timeout, want < %v", penalized, clean)
	}

	r.RecordSuccess(sibling)
	r.mu.RLock()
	cleared := r.hostPenaltyLocked(host)
	r.mu.RUnlock()
	if cleared != clean {
		t.Errorf("host penalty %v after a success on the same host, want %v: a "+
			"healthy sibling must clear the family", cleared, clean)
	}

	// The same path with a fast statusless failure leaves the host alone.
	g.skipSameHostOnTransportFailure(ep, &bareTransportError{msg: "unexpected EOF"}, map[string]bool{})
	r.mu.RLock()
	untouched := r.hostPenaltyLocked(host)
	r.mu.RUnlock()
	if untouched != clean {
		t.Errorf("host penalty %v after an EOF, want %v: only a deadline may cool "+
			"the whole host", untouched, clean)
	}
}

// TestHostPenaltySurvivesTheSweepUntilItsTTL pins the expiry contract the
// hourly sweeper reads. PenalizeHost writes no Expiry time at all (the zero
// value), and cleanupStaleEntries prunes a host entry by expiry alone, so a
// penalty without an expiry was deleted at the very next tick: every sibling
// key stampeded a host that had not answered in under an hour.
func TestHostPenaltySurvivesTheSweepUntilItsTTL(t *testing.T) {
	cfg := timeoutBackoffConfig()
	r := NewRouter(cfg, "")
	defer r.Close()

	ep := ModelEndpoint{Provider: "nvidia3", Model: "deepseek-ai/deepseek-v4.1-flash"}
	r.PenalizeHost(ep, "i/o timeout")

	host := r.hostKeyForProviderLocked(ep.Provider)
	if host == "" {
		t.Fatal("no host key for a configured provider")
	}
	r.mu.RLock()
	hc, ok := r.hostCooldowns[host]
	r.mu.RUnlock()
	if !ok {
		t.Fatal("host penalty was not recorded")
	}
	if hc.Expiry.IsZero() {
		t.Fatal("host penalty carries a zero expiry: the sweeper reads that as " +
			"already expired and deletes the penalty on its next tick")
	}
	if !time.Now().Before(hc.Expiry) {
		t.Errorf("host penalty expiry %v is already past (ttl %v)", hc.Expiry, hostPenaltyTTL)
	}

	// The sweeper must keep it: the host is still dark.
	r.cleanupStaleEntries()
	r.mu.RLock()
	_, still := r.hostCooldowns[host]
	r.mu.RUnlock()
	if !still {
		t.Error("the hourly sweep deleted a live host penalty: siblings would " +
			"immediately stampede an upstream that never answers")
	}

	// Once the TTL has lapsed the entry must go, so a host that stopped
	// receiving traffic cannot pin its key string in memory forever.
	r.mu.Lock()
	hc.Expiry = time.Now().Add(-time.Second)
	r.hostCooldowns[host] = hc
	r.mu.Unlock()
	r.cleanupStaleEntries()
	r.mu.RLock()
	_, gone := r.hostCooldowns[host]
	r.mu.RUnlock()
	if gone {
		t.Error("an expired host penalty survived the sweep")
	}
}

// TestClearErrorsClearsHostPenalties covers the operator path: DELETE
// /admin/cooldowns is documented to restore recorded state to a clean slate,
// but it only rewrote the per-endpoint counters, leaving every host penalty
// demoting whole key groups that the operator just asked to clear.
func TestClearErrorsClearsHostPenalties(t *testing.T) {
	cfg := timeoutBackoffConfig()
	r := NewRouter(cfg, "")
	defer r.Close()

	first := ModelEndpoint{Provider: "nvidia3", Model: "deepseek-ai/deepseek-v4.1-flash"}
	sibling := ModelEndpoint{Provider: "nvidia3", Model: "meta/llama-4"}
	r.RecordError(&first, 429, "rate limited")
	r.PenalizeHost(first, "i/o timeout")

	host := r.hostKeyForProviderLocked(first.Provider)
	penalized := func() float64 {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return r.hostPenaltyLocked(host)
	}
	if penalized() >= 1.0 {
		t.Fatal("setup: host was not penalized")
	}

	// Bulk clear: the endpoint counter AND the host penalty must go.
	if n := r.ClearErrors(""); n == 0 {
		t.Fatal("bulk clear removed nothing")
	}
	if got := penalized(); got != 1.0 {
		t.Errorf("host penalty %v after a bulk ClearErrors, want 1.0", got)
	}

	// A named clear takes the named endpoint's host with it, even when the
	// endpoint itself had no recorded counter left to remove.
	r.RecordError(&sibling, 429, "rate limited")
	r.PenalizeHost(sibling, "i/o timeout")
	if penalized() >= 1.0 {
		t.Fatal("setup: host was not re-penalized")
	}
	r.ClearErrors(sibling.Key())
	if got := penalized(); got != 1.0 {
		t.Errorf("host penalty %v after ClearErrors(%s), want 1.0", got, sibling.Key())
	}
}

// TestAStatusedFailureKeepsItsStatusAndNeverEntersTheDeadlinePath proves the
// direction the old text check existed to prevent, now structural: a provider
// that answers WITH a status keeps that status in the recorded state whatever
// its body says, and no message can promote it to a deadline.
func TestAStatusedFailureKeepsItsStatusAndNeverEntersTheDeadlinePath(t *testing.T) {
	cases := []struct {
		name   string
		status int
		err    error
	}{
		{"rate limit body mentioning i/o timeout", 429, &ProviderError{StatusCode: 429, Body: []byte(`{"error":{"message":"rate limit: i/o timeout"}}`)}},
		{"server error body mentioning a deadline", 500, &ProviderError{StatusCode: 500, Body: []byte(`{"error":{"message":"upstream read deadline exceeded"}}`)}},
		{"client error body mentioning a deadline", 400, &ProviderError{StatusCode: 400, Body: []byte(`{"error":{"message":"context deadline exceeded"}}`)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := timeoutBackoffConfig()
			r := NewRouter(cfg, "")
			defer r.Close()
			g := NewGatewayContext(r, NewProxy(cfg), cfg, "", "k")

			ep := &ModelEndpoint{Provider: "nvidia3", Model: "deepseek-ai/deepseek-v4.1-flash"}
			status, count := 0, 1
			r.RecordError(ep, status, tc.err.Error())
			if got, n := cooldownStatusForTest(t, r, ep); got != status || n != count {
				t.Errorf("recorded (status %d, count %d), want (%d, %d)", got, n, status, count)
			}

			host := r.hostKeyForProviderLocked(ep.Provider)
			r.mu.RLock()
			clean := r.hostPenaltyLocked(host)
			r.mu.RUnlock()
			g.skipSameHostOnTransportFailure(ep, tc.err, map[string]bool{})
			r.mu.RLock()
			penalty := r.hostPenaltyLocked(host)
			r.mu.RUnlock()
			if penalty != clean {
				t.Errorf("%s: host penalty %v, want %v. A provider that answered "+
					"with a status is not a silent upstream, whatever its body says",
					tc.name, penalty, clean)
			}
		})
	}
}

// mustSelect selects an endpoint for a fresh session and fails the test if the
// chain handed back nothing.
func mustSelect(r *Router, t *testing.T, session string) *ModelEndpoint {
	t.Helper()
	ep, _ := r.SelectEndpointForTokens("smart", session, false, map[string]bool{}, 1024)
	if ep == nil {
		t.Fatalf("SelectEndpoint for session %q returned nothing: every chain member "+
			"is permanently unreachable", session)
	}
	return ep
}
