package main

// How a failure is recorded now that routing is priority-scored.
//
// WHY THIS FILE EXISTS
//
// Reported on 2026-10-01: commandcode:stealth/space-bunny-alpha carried
// status_code 0, error_count 3, an injected SSE error event, and a 24-hour
// expiry. The duration logic that produced that ban is gone: RecordError only
// records a failure event that lowers the endpoint's success rate, which
// multiplies its score down, and RecordSuccess adds to the successes those
// failures are weighed against. Nothing is time-parked and no status class
// picks a wait.
//
// What IS still classified is what these tests pin: the statusless/transport
// path (an error with no HTTP status records status 0), the predicates
// api.go still consults (isProtocolUnsupported, isQuotaRefusal), and the
// diagnostic value of the recorded entry (status code + message).

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
)

// A failure that carries no HTTP status at all, like a transport timeout.
type bareTransportError struct{ msg string }

func (e *bareTransportError) Error() string { return e.msg }

// TestSSEErrorIsTreatedAsAnOrdinaryError pins the reverted contract: an upstream
// SSE error event carries no HTTP status and is recorded as the ordinary
// statusless failure it is.
//
// It used to carry Status() 502 so the chat path would agree with
// statusForStreamError on /v1/responses. That made the error TYPE decide its own
// penalty, which is what let one injected fault be treated differently by each
// API surface. If SSEError grows a Status() method again, this fails at the type
// level rather than only at the recorded status.
func TestSSEErrorIsTreatedAsAnOrdinaryError(t *testing.T) {
	sse := &SSEError{Data: `{"message":"injected","type":"upstream_error"}`}

	var statuser interface{ Status() int }
	if errors.As(error(sse), &statuser) {
		t.Fatalf("SSEError exposes Status()=%d; it must be an ordinary error with "+
			"no status of its own, so it takes the ordinary recording path",
			statuser.Status())
	}

	// And the router must not manufacture a status for it either: applied three
	// times it stays status 0, exactly like a transport timeout.
	r := NewRouter(&Config{}, "")
	ep := &ModelEndpoint{Provider: "commandcode", Model: "stealth/space-bunny-alpha"}
	for i := 0; i < 3; i++ {
		r.RecordErrorFromError(ep, error(&SSEError{Data: `{"message":"injected"}`}))
	}
	status, count := cooldownStatusForTest(t, r, ep)
	if status != 0 {
		t.Errorf("status_code = %d, want 0: an SSE error carries no HTTP status", status)
	}
	if count != 3 {
		t.Errorf("error_count = %d, want 3", count)
	}
}

// TestASSEErrorDemotesButNeverBlocks is the end-to-end statement of the 2026-10-01
// bug: the reported error, applied three times, must only demote the endpoint.
// It stays ranked and selectable, with a zero wait, and successes lift it back.
func TestASSEErrorDemotesButNeverBlocks(t *testing.T) {
	cfg := loadTestConfig(t)
	r := NewRouter(cfg, "")
	chain := cfg.Models["smart"].Chain
	for i := range chain {
		chain[i].Intelligence = floatPtr(100)
	}
	ep := &chain[0]
	clean := r.PriorityScore(ep)
	// One success first, so the three failures have something to be compared
	// against: the score's factor is successes / (successes + failures).
	r.RecordSuccess(ep)

	err := error(&SSEError{Data: `{"message":"JSON error injected into SSE stream","type":"upstream_error"}`})
	for i := 0; i < 3; i++ {
		r.RecordErrorFromError(ep, err)
	}

	status, count := cooldownStatusForTest(t, r, ep)
	if status != 0 {
		t.Errorf("status_code = %d, want 0 for an ordinary statusless SSE error", status)
	}
	if count != 3 {
		t.Errorf("error_count = %d, want 3", count)
	}
	// 1 success against 3 failures (4 attempts < minSuccessRequests, so the
	// success-rate weight is muted): the score is clean * successRatio(1, 3),
	// demoted but not zero and never out of the chain.
	if got, want := r.PriorityScore(ep), clean*successRatio(1, 3); got != want {
		t.Errorf("score after 3 SSE error events = %v, want the demoted %v", got, want)
	}
	// Still routed to: the sibling is tried, so only the demoted endpoint is
	// left, and it must still answer rather than fail the request.
	tried := map[string]bool{chain[1].Key(): true, chain[2].Key(): true}
	pick, wait := r.SelectEndpoint("smart", "sse-fault", false, tried)
	if wait != 0 {
		t.Errorf("wait = %v, want 0: nothing is parked any more", wait)
	}
	if pick == nil || !pick.Equal(*ep) {
		t.Errorf("the endpoint that kept failing must stay reachable, got %+v", pick)
	}

	// A success adds to the numerator only: the failure history is KEPT,
	// because the ratio is exactly the comparison between the two sides. Two
	// successes against three failures is a 0.4 rate -- climbing back, but
	// not the clean score again.
	r.RecordSuccess(ep)
	cd, ok := r.GetAllCooldowns()[ep.Key()]
	if !ok || cd.ErrorCount != 3 || cd.SuccessCount != 2 {
		t.Errorf("the entry must survive the success with its whole history, got %+v", cd)
	}
	if got, want := r.PriorityScore(ep), clean*successRatio(2, 3); math.Abs(got-want) > 1e-9 {
		t.Errorf("score after the recovery success = %v, want %v (2 successes over 3 failures)", got, want)
	}
}

// TestATransportTimeoutIsNotAPermanentFailure is the same defect seen in the
// wild: `net/http: timeout awaiting response headers` was serving 24h bans. It
// is a statusless failure, so it is recorded with status 0 and only demotes.
func TestATransportTimeoutIsNotAPermanentFailure(t *testing.T) {
	cfg := loadTestConfig(t)
	r := NewRouter(cfg, "")
	chain := cfg.Models["smart"].Chain
	for i := range chain {
		chain[i].Intelligence = floatPtr(100)
	}
	ep := &chain[0]
	clean := r.PriorityScore(ep)
	// One success first, so the three timeouts demote a rate rather than an
	// endpoint that was never known to work.
	r.RecordSuccess(ep)

	const timeoutMsg = `Post "https://integrate.api.nvidia.com/v1/chat/completions": net/http: timeout awaiting response headers`
	for i := 0; i < 3; i++ {
		r.RecordErrorFromError(ep, &bareTransportError{msg: timeoutMsg})
	}

	cd, ok := r.GetAllCooldowns()[ep.Key()]
	if !ok {
		t.Fatalf("no error entry recorded for %s", ep.Key())
	}
	if cd.StatusCode != 0 {
		t.Errorf("status_code = %d, want 0: a timeout has no HTTP response", cd.StatusCode)
	}
	if cd.ErrorCount != 3 {
		t.Errorf("error_count = %d, want 3", cd.ErrorCount)
	}
	if !strings.Contains(cd.LastError, "timeout awaiting response headers") {
		t.Errorf("last_error = %q, want the transport message kept for the admin views", cd.LastError)
	}
	if got, want := r.PriorityScore(ep), clean*successRatio(1, 3); got != want {
		t.Errorf("score after 3 timeouts = %v, want the demoted %v (1 success over 3 failures)", got, want)
	}
	if !r.IsAvailable(ep) {
		t.Error("a timeout is the most transient failure there is; it must not retire the endpoint")
	}
}

// TestTransportErrorNeverManufacturesAStatus: RecordErrorFromError records status
// 0 even when the error carries one, because the transport path had no HTTP
// response. Only the HTTP path (RecordError) can carry a status.
func TestTransportErrorNeverManufacturesAStatus(t *testing.T) {
	r := NewRouter(&Config{}, "")
	ep := &ModelEndpoint{Provider: "kilocode", Model: "poolside/laguna-s-2.1:free"}
	err := fmt.Errorf("wrapped: %w", &ProviderError{StatusCode: 429, Body: []byte("slow down")})
	r.RecordErrorFromError(ep, err)

	status, count := cooldownStatusForTest(t, r, ep)
	if status != 0 {
		t.Errorf("status_code = %d, want 0 on the transport path", status)
	}
	if count != 1 {
		t.Errorf("error_count = %d, want 1", count)
	}
	cd, ok := r.GetAllCooldowns()[ep.Key()]
	if !ok || cd.LastError == "" {
		t.Error("the message is the only diagnostic a transport failure leaves; it must be kept")
	}
}

// TestAClientErrorIsStillRecorded: a 400 earns no parking, but the recorded
// entry must stay visible for diagnosis (status + message), and the demotion it
// does cause is lifted by each success that follows it.
func TestAClientErrorIsStillRecorded(t *testing.T) {
	r := NewRouter(&Config{}, "")
	ep := &ModelEndpoint{Provider: "opencode", Model: "space-bunny-free"}
	msg := `{"error":{"type":"invalid_request_error","message":"invalid request"}}`
	r.RecordError(ep, 400, msg)

	status, count := cooldownStatusForTest(t, r, ep)
	if status != 400 {
		t.Errorf("status_code = %d, want 400 recorded for diagnosis", status)
	}
	if count != 1 {
		t.Errorf("error_count = %d, want 1", count)
	}
	cd, ok := r.GetAllCooldowns()[ep.Key()]
	if !ok || cd.LastError == "" {
		t.Fatal("last_error is empty; the diagnostic value of the entry is lost")
	}
	// Nothing is parked: the wait return is zero whatever the status.
	if _, wait := r.SelectEndpoint("smart", "client-error", false, nil); wait != 0 {
		t.Errorf("wait = %v, want 0", wait)
	}
	r.RecordSuccess(ep)
	after, ok := r.GetAllCooldowns()[ep.Key()]
	if !ok || after.ErrorCount != 1 || after.SuccessCount != 1 {
		t.Errorf("the entry must survive the success with its whole history, got %+v", after)
	}
}

// TestRouterLearnsTheProtocolAModelActuallySpeaks is the measured behaviour
// this replaces a wrong fix with.
//
// The earlier claim was that ModelProtocolUnsupported was a blanket "this
// endpoint is broken", and the fix cooled it for 24h. Measured against
// opencode.ai on 2026-10-02 with ONE key and identical gate headers:
//
//	muse-spark-1.3-contributor-free   /chat/completions 400 ProtocolUnsupported
//	                                  /responses        200
//	muse-spark-1.2-contributor-free   /chat/completions 400 ProtocolUnsupported
//	                                  /responses        200
//	big-pickle                        /chat/completions 200
//	                                  /responses        400 ProtocolUnsupported
//
// One catalog, chat-only and responses-only models side by side. The refusal
// identifies the SHAPE, not the model, so the handlers flip protocol and retry
// rather than penalising the endpoint.
func TestRouterLearnsTheProtocolAModelActuallySpeaks(t *testing.T) {
	r := NewRouter(&Config{}, "")
	chatOnly := &ModelEndpoint{Provider: "opencode", Model: "big-pickle"}
	respOnly := &ModelEndpoint{Provider: "opencode", Model: "muse-spark-1.3-contributor-free"}

	if got := r.ProtocolFor(chatOnly); got != protocolChatCompletions {
		t.Errorf("an endpoint with no learned protocol must use its configured one, got %q", got)
	}
	r.LearnProtocol(respOnly, protocolResponses)
	if got := r.ProtocolFor(respOnly); got != protocolResponses {
		t.Errorf("a learned responses model resolved to %q, want responses", got)
	}
	// Learning is per-endpoint: the chat-only model is untouched.
	if got := r.ProtocolFor(chatOnly); got != protocolChatCompletions {
		t.Errorf("learning leaked to another endpoint: got %q", got)
	}
}

// TestProtocolRefusalIsAPredicateNotAPolicy pins the decision that matters. A
// single ModelProtocolUnsupported refusal must not be read as a verdict on the
// endpoint: the handlers flip protocol and retry before ever recording an error.
// This pins the predicate's narrowness and leaves the policy to them.
func TestProtocolRefusalIsAPredicateNotAPolicy(t *testing.T) {
	const body = `{"type":"error","error":{"type":"ModelProtocolUnsupported","message":"Model does not support this protocol."}}`

	if !isProtocolUnsupported(400, body) {
		t.Fatal("the refusal was not recognised")
	}
	if isProtocolUnsupported(400, `{"error":{"type":"invalid_request"}}`) {
		t.Error("an ordinary 400 was read as a protocol refusal")
	}
}

// TestProtocolRefusalIsNarrow guards the correction above from over-reaching.
// It changes a "never retry" verdict into a "try the other protocol" one, so a
// false positive would retire a healthy endpoint over an ordinary bad request.
func TestProtocolRefusalIsNarrow(t *testing.T) {
	if !isProtocolUnsupported(400, `{"error":{"type":"ModelProtocolUnsupported","message":"x"}}`) {
		t.Error("the canonical refusal was not recognised")
	}
	if !isProtocolUnsupported(400, `{"error":{"message":"Model does not support this protocol."}}`) {
		t.Error("the message form was not recognised")
	}
	for _, other := range []string{
		`{"error":{"type":"invalid_request","message":"max_tokens is not supported"}}`,
		`{"error":{"message":"rate limited"}}`,
		"garbage",
		"",
	} {
		if isProtocolUnsupported(400, other) {
			t.Errorf("an ordinary 400 body was read as a protocol refusal: %q", other)
		}
	}
	// A refusal status must arrive with a refusal-shaped status; anything else
	// is an ordinary failure that the walk keeps retrying.
	if isProtocolUnsupported(503, `{"error":{"type":"ModelProtocolUnsupported"}}`) {
		t.Error("a 503 carrying the text was read as a protocol refusal")
	}
	if isProtocolUnsupported(429, `{"error":{"type":"ModelProtocolUnsupported"}}`) {
		t.Error("a 429 carrying the text was read as a protocol refusal")
	}
}

// TestScoreNeverImprovesAsErrorsAccumulate replaces the old "the cooldown never
// shrinks as errors accumulate": no status class may make an endpoint look
// healthier the more it fails, so the recorded score is monotonically
// non-increasing while failures accumulate. The failure history is
// deliberately KEPT, so a success only lifts the ratio back toward its clean
// value one success at a time -- it never snapshots straight back to it.
func TestScoreNeverImprovesAsErrorsAccumulate(t *testing.T) {
	for _, status := range []int{400, 401, 402, 404, 409, 418, 422, 429, 500, 502, 503, 504, 0} {
		// One fresh router per status: the ratio compares both sides of the
		// endpoint's own history, so sharing one router would let an earlier
		// status's successes argue with a later status's failures.
		r := NewRouter(&Config{}, "")
		ep := &ModelEndpoint{Provider: "p", Model: "m", Intelligence: floatPtr(100)}
		clean := r.PriorityScore(ep)
		prev := clean
		for n := 1; n <= 30; n++ {
			r.RecordError(ep, status, "failure")
			got := r.PriorityScore(ep)
			if got > prev {
				t.Errorf("status %d: failure %d scored %v, above the previous %v: "+
					"an endpoint must never look healthier the more it fails", status, n, got, prev)
			}
			prev = got
		}
		// A 404 is as demoted as any other status: nothing is hard-blocked, so
		// the chain can still fall through to it. The floor keeps a
		// never-succeeded endpoint above zero instead of burying it.
		if prev <= 0 || prev >= clean {
			t.Errorf("status %d: score after 30 failures = %v, want strictly inside (0, %v)", status, prev, clean)
		}
		// A success can only lift the score: the ratio compares the two sides
		// of the endpoint's history, so one success over 30 failures barely
		// moves it off the floor and never restores the clean score.
		r.RecordSuccess(ep)
		recovered := r.PriorityScore(ep)
		if recovered < prev || recovered >= clean {
			t.Errorf("status %d: score after one success = %v, want in [%v, %v)", status, recovered, prev, clean)
		}
		// Successes accumulate and the endpoint climbs back toward clean: 71
		// successes against the 30 failures is a ~0.70 rate.
		for i := 0; i < 70; i++ {
			r.RecordSuccess(ep)
		}
		if got := r.PriorityScore(ep); got <= prev || got >= clean {
			t.Errorf("status %d: score after 71 successes = %v, want strictly between %v and %v", status, got, prev, clean)
		}
		r.Close()
	}
}

// The Command Code free-tier refusal, measured live 2026-10-12:
//
//	{"error":{"message":"You have insufficient credits to make this request.
//	 Please purchase more credits ..."}}
//
// A 400 wearing those words is not a malformed request — it is the provider
// saying the account's balance is exhausted, an event in the same family as a
// 402 payment-required. api.go and commandcode.go both remap it onto the 429
// family, so this pins that the predicate still recognises it.
func TestAQuotaRefusalIsRecognised(t *testing.T) {
	for _, refusal := range []string{
		`{"error":{"message":"You have insufficient credits to make this request."}}`,
		`{"error":{"message":"You are out of credits."}}`,
		`{"error":{"message":"Not enough credits"}}`,
		`{"error":{"message":"Please purchase more credits to continue."}}`,
		`{"error":{"message":"Insufficient quota"}}`,
		`{"error":{"message":"quota exceeded"}}`,
	} {
		if !isQuotaRefusal(400, refusal) {
			t.Errorf("the credits refusal was not recognised: %q", refusal)
		}
	}
	// Statuses other than 400 are never a "refusal wearing a 400": they already
	// have their own classification.
	if isQuotaRefusal(429, "insufficient credits") {
		t.Error("a 429 is already transient; the predicate must not fire")
	}
	if isQuotaRefusal(404, "insufficient credits") {
		t.Error("a 404 is a permanent endpoint error, not a quota refusal")
	}
	if isQuotaRefusal(0, "insufficient credits") {
		t.Error("a statusless failure is not a quota refusal")
	}
}

// A quota refusal is a narrow exception to treating a 400 as an ordinary
// client-side rejection. An ordinary 400 must NOT be remapped, or a healthy
// endpoint is retired over a bad request.
func TestAQuotaRefusalIsNarrow(t *testing.T) {
	for _, other := range []string{
		`{"error":{"type":"invalid_request_error","message":"invalid request"}}`,
		`{"error":{"message":"max_tokens is not supported"}}`,
		`{"error":{"message":"rate limited"}}`,
		"garbage",
		"",
	} {
		if isQuotaRefusal(400, other) {
			t.Errorf("an ordinary 400 body was read as a quota refusal: %q", other)
		}
	}
}

// cooldownStatusForTest reads back what the router recorded, so the assertions
// are about persisted state rather than about the caller in isolation.
func cooldownStatusForTest(t *testing.T, r *Router, ep *ModelEndpoint) (int, int) {
	t.Helper()
	r.mu.RLock()
	defer r.mu.RUnlock()
	cd, ok := r.cooldowns[ep.Key()]
	if !ok {
		t.Fatalf("no error entry recorded for %s", ep.Key())
	}
	return cd.StatusCode, cd.ErrorCount
}
