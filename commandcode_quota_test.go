package main

// Tests for Command Code quota-window tracking: the refusal parser, the
// per-key tracker, the failover reordering, the ccMapError attachment that
// carries the quota through the streaming path, the admin endpoint, and an
// end-to-end check that a 429 refusal is recorded by the shim.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func hdr(pairs ...string) http.Header {
	h := http.Header{}
	for i := 0; i+1 < len(pairs); i += 2 {
		h.Set(pairs[i], pairs[i+1])
	}
	return h
}

// ── parser ────────────────────────────────────────────────────────────────

// A paid 5-hour window exhaustion: the structured rateLimit object under error
// names the window and the epoch-second reset.
func TestParseCCQuotaRefusalFiveHour(t *testing.T) {
	body := []byte(`{"error":{"message":"You've reached your 5-hour usage limit for your plan.","type":"rate_limit_error","code":"RATE_LIMITED","rateLimit":{"window":"fiveHour","reset":1770000000}}}`)
	r := parseCCQuotaRefusal(429, body, nil, time.Unix(1769999000, 0).UTC())
	if !r.IsQuota {
		t.Fatal("IsQuota = false, want true")
	}
	if r.Window != ccWindowFiveHour {
		t.Errorf("Window = %q, want fiveHour", r.Window)
	}
	if !r.Reset.Equal(time.Unix(1770000000, 0).UTC()) {
		t.Errorf("Reset = %v, want %v", r.Reset, time.Unix(1770000000, 0).UTC())
	}
	if r.Code != "RATE_LIMITED" {
		t.Errorf("Code = %q, want RATE_LIMITED", r.Code)
	}
	if !r.ShouldRetry {
		t.Error("a window exhaustion should be retryable (after reset)")
	}
}

// Some bodies put rateLimit at the top level rather than under error.
func TestParseCCQuotaRefusalTopLevelRateLimit(t *testing.T) {
	body := []byte(`{"rateLimit":{"window":"weekly","reset":1770003600},"error":{"message":"weekly limit reached","code":"RATE_LIMITED"}}`)
	r := parseCCQuotaRefusal(429, body, nil, time.Now())
	if !r.IsQuota || r.Window != ccWindowWeekly {
		t.Fatalf("top-level rateLimit not parsed: %+v", r)
	}
	if !r.Reset.Equal(time.Unix(1770003600, 0).UTC()) {
		t.Errorf("Reset = %v, want %v", r.Reset, time.Unix(1770003600, 0).UTC())
	}
}

// Monthly exhaustion carries code insufficient_quota; it maps to the monthly
// window and is NOT worth an immediate retry.
func TestParseCCQuotaRefusalInsufficientQuota(t *testing.T) {
	body := []byte(`{"error":{"message":"You have exhausted your monthly quota.","type":"rate_limit_error","code":"insufficient_quota"}}`)
	r := parseCCQuotaRefusal(429, body, nil, time.Now())
	if !r.IsQuota {
		t.Fatal("IsQuota = false, want true")
	}
	if r.Window != ccWindowMonthly {
		t.Errorf("Window = %q, want monthly", r.Window)
	}
	if r.ShouldRetry {
		t.Error("insufficient_quota should set ShouldRetry = false")
	}
}

// x-should-retry: false (the header that accompanies monthly exhaustion) is
// honoured even without the code.
func TestParseCCQuotaRefusalShouldRetryHeader(t *testing.T) {
	body := []byte(`{"error":{"message":"quota","code":"RATE_LIMITED"}}`)
	r := parseCCQuotaRefusal(429, body, hdr("x-should-retry", "false"), time.Now())
	if r.ShouldRetry {
		t.Error("x-should-retry: false should set ShouldRetry = false")
	}
	r2 := parseCCQuotaRefusal(429, body, hdr("x-should-retry", "true"), time.Now())
	if !r2.ShouldRetry {
		t.Error("x-should-retry: true should keep ShouldRetry = true")
	}
}

// Free-model daily caps carry the reset ONLY in the message text (an ISO
// instant), with no rateLimit object.
func TestParseCCQuotaRefusalFreeModelMessageReset(t *testing.T) {
	body := []byte(`{"error":{"message":"You've used all 100 free LongCat 2.0 requests for today. Your quota resets at 2026-09-17T00:00:00.000Z. Run /model to pick another model.","type":"rate_limit_error","code":"RATE_LIMITED"}}`)
	r := parseCCQuotaRefusal(429, body, nil, time.Now())
	if !r.IsQuota {
		t.Fatal("IsQuota = false, want true")
	}
	if r.Window != ccWindowDaily {
		t.Errorf("Window = %q, want daily (inferred from 'for today')", r.Window)
	}
	want := time.Date(2026, 9, 17, 0, 0, 0, 0, time.UTC)
	if !r.Reset.Equal(want) {
		t.Errorf("Reset = %v, want %v (parsed from message)", r.Reset, want)
	}
}

// When the structured object is absent the window is inferred from the message.
func TestParseCCQuotaRefusalWindowFromMessage(t *testing.T) {
	cases := []struct {
		msg  string
		want ccQuotaWindow
	}{
		{"You've reached your weekly usage limit", ccWindowWeekly},
		{"Weekly limit reached, resets Monday", ccWindowWeekly},
		{"You've hit your 5-hour cap", ccWindowFiveHour},
		{"monthly quota exhausted", ccWindowMonthly},
		{"daily limit reached for today", ccWindowDaily},
	}
	for _, c := range cases {
		body := []byte(`{"error":{"message":"` + c.msg + `","code":"RATE_LIMITED"}}`)
		r := parseCCQuotaRefusal(429, body, nil, time.Now())
		if r.Window != c.want {
			t.Errorf("message %q: Window = %q, want %q", c.msg, r.Window, c.want)
		}
	}
}

// A per-model limit records the model so it only demotes that model on the key.
func TestParseCCQuotaRefusalModelField(t *testing.T) {
	body := []byte(`{"error":{"message":"today's limit","code":"RATE_LIMITED","rateLimit":{"window":"daily","reset":1770000000,"model":"ling-3.0-flash"}}}`)
	r := parseCCQuotaRefusal(429, body, nil, time.Now())
	if r.Model != "ling-3.0-flash" {
		t.Errorf("Model = %q, want ling-3.0-flash", r.Model)
	}
}

// A 400 malformed request and a 5xx are NOT quota events.
func TestParseCCQuotaRefusalNonQuotaIsNotFlagged(t *testing.T) {
	if r := parseCCQuotaRefusal(400, []byte(`{"error":{"message":"malformed json","type":"invalid_request_error"}}`), nil, time.Now()); r.IsQuota {
		t.Error("a 400 malformed request must not be flagged as quota")
	}
	if r := parseCCQuotaRefusal(500, []byte(`{"error":{"message":"boom"}}`), nil, time.Now()); r.IsQuota {
		t.Error("a 500 must not be flagged as quota")
	}
	// A 400 credit refusal IS quota (the gateway maps it to the 429 family).
	if r := parseCCQuotaRefusal(400, []byte(`{"error":{"message":"Insufficient credits, purchase more credits"}}`), nil, time.Now()); !r.IsQuota {
		t.Error("a 400 credit refusal must be flagged as quota")
	}
}

// With no body reset and no message instant, Retry-After is the fallback.
func TestParseCCQuotaRefusalRetryAfterFallback(t *testing.T) {
	now := time.Unix(1770000000, 0).UTC()
	body := []byte(`{"error":{"message":"You've reached your weekly usage limit","code":"RATE_LIMITED"}}`)
	r := parseCCQuotaRefusal(429, body, hdr("Retry-After", "120"), now)
	if r.IsQuota != true || r.Window != ccWindowWeekly {
		t.Fatalf("parse failed: %+v", r)
	}
	if !r.Reset.Equal(now.Add(120 * time.Second)) {
		t.Errorf("Reset = %v, want %v (now + Retry-After)", r.Reset, now.Add(120*time.Second))
	}
}

// A reset value large enough to be millis is treated defensively as millis.
func TestParseCCQuotaRefusalMillisReset(t *testing.T) {
	body := []byte(`{"error":{"message":"weekly","code":"RATE_LIMITED","rateLimit":{"window":"weekly","reset":1770000000000}}}`)
	r := parseCCQuotaRefusal(429, body, nil, time.Now())
	// 1770000000000 ms == 1770000000 s.
	if !r.Reset.Equal(time.Unix(1770000000, 0).UTC()) {
		t.Errorf("millis reset = %v, want %v", r.Reset, time.Unix(1770000000, 0).UTC())
	}
}

// ── tracker ───────────────────────────────────────────────────────────────

func TestCCQuotaTrackerRecordGetAccumulate(t *testing.T) {
	tr := newCCQuotaTracker()
	now := time.Unix(1770000000, 0).UTC()
	r := &ccQuotaRefusal{IsQuota: true, Window: ccWindowFiveHour, Reset: now.Add(time.Hour), Code: "RATE_LIMITED", ShouldRetry: true}
	tr.Record("commandcode", r, now)
	st, ok := tr.Get("commandcode")
	if !ok {
		t.Fatal("state not recorded")
	}
	if st.Window != ccWindowFiveHour || st.Count != 1 {
		t.Errorf("state = %+v, want fiveHour count 1", st)
	}
	// A second refusal accumulates the count and refreshes the reset.
	r2 := &ccQuotaRefusal{IsQuota: true, Window: ccWindowWeekly, Reset: now.Add(48 * time.Hour)}
	tr.Record("commandcode", r2, now.Add(time.Minute))
	st, _ = tr.Get("commandcode")
	if st.Count != 2 {
		t.Errorf("Count = %d, want 2", st.Count)
	}
	if st.Window != ccWindowWeekly {
		t.Errorf("Window = %q, want the latest (weekly)", st.Window)
	}
}

func TestCCQuotaTrackerRecordNonQuotaNoop(t *testing.T) {
	tr := newCCQuotaTracker()
	tr.Record("commandcode", &ccQuotaRefusal{IsQuota: false}, time.Now())
	tr.Record("commandcode", nil, time.Now())
	if _, ok := tr.Get("commandcode"); ok {
		t.Error("a non-quota / nil refusal must not be recorded")
	}
}

func TestCCQuotaTrackerWindowActive(t *testing.T) {
	tr := newCCQuotaTracker()
	now := time.Unix(1770000000, 0).UTC()
	// Reset in the future -> active.
	tr.Record("k", &ccQuotaRefusal{IsQuota: true, Window: ccWindowFiveHour, Reset: now.Add(time.Hour)}, now)
	if !tr.WindowActive("k", "m", now) {
		t.Error("a future reset should be window-active")
	}
	// Reset in the past -> not active.
	tr.Record("past", &ccQuotaRefusal{IsQuota: true, Window: ccWindowFiveHour, Reset: now.Add(-time.Hour)}, now)
	if tr.WindowActive("past", "m", now) {
		t.Error("a past reset must not be window-active")
	}
	// Unknown reset -> not active (never demote on a guess).
	tr.Record("unknown", &ccQuotaRefusal{IsQuota: true, Window: ccWindowFiveHour}, now)
	if tr.WindowActive("unknown", "m", now) {
		t.Error("an unknown reset must not be window-active")
	}
	// Unknown provider -> not active.
	if tr.WindowActive("nope", "m", now) {
		t.Error("an untracked provider must not be window-active")
	}
}

func TestCCQuotaTrackerPerModelFiltering(t *testing.T) {
	tr := newCCQuotaTracker()
	now := time.Unix(1770000000, 0).UTC()
	reset := now.Add(time.Hour)
	// Per-model refusal: only demotes that exact model (or an empty request model).
	tr.Record("k", &ccQuotaRefusal{IsQuota: true, Window: ccWindowDaily, Reset: reset, Model: "model-x"}, now)
	if !tr.WindowActive("k", "model-x", now) {
		t.Error("the refused model should be window-active")
	}
	if tr.WindowActive("k", "model-y", now) {
		t.Error("a different model must not be demoted by another model's per-model limit")
	}
	if !tr.WindowActive("k", "", now) {
		t.Error("an empty request model matches any per-model limit")
	}
	// Account-level refusal (no model): demotes every model on the key.
	tr.Record("acct", &ccQuotaRefusal{IsQuota: true, Window: ccWindowWeekly, Reset: reset}, now)
	if !tr.WindowActive("acct", "anything", now) || !tr.WindowActive("acct", "", now) {
		t.Error("an account-level refusal should demote every model on the key")
	}
}

func TestCCQuotaTrackerSnapshotAndClear(t *testing.T) {
	tr := newCCQuotaTracker()
	now := time.Unix(1770000000, 0).UTC()
	tr.Record("b", &ccQuotaRefusal{IsQuota: true, Window: ccWindowWeekly, Reset: now.Add(time.Hour), Code: "RATE_LIMITED"}, now)
	tr.Record("a", &ccQuotaRefusal{IsQuota: true, Window: ccWindowFiveHour, Reset: now.Add(-time.Hour)}, now)
	snap := tr.Snapshot(now)
	if len(snap) != 2 {
		t.Fatalf("snapshot len = %d, want 2", len(snap))
	}
	// Sorted by provider.
	if snap[0].Provider != "a" || snap[1].Provider != "b" {
		t.Errorf("snapshot not sorted by provider: %v %v", snap[0].Provider, snap[1].Provider)
	}
	if !snap[1].Active {
		t.Error("b (future reset) should be Active in the snapshot")
	}
	if snap[0].Active {
		t.Error("a (past reset) should not be Active in the snapshot")
	}
	if snap[1].ResetInSec <= 0 {
		t.Errorf("ResetInSec = %d, want > 0 for a future reset", snap[1].ResetInSec)
	}
	tr.Clear()
	if len(tr.Snapshot(now)) != 0 {
		t.Error("Clear did not empty the tracker")
	}
}

// ── ccMapError attachment ─────────────────────────────────────────────────

// ccMapError must carry the parsed quota refusal on the ProviderError so the
// streaming path (which only sees the mapped error) keeps window+reset fidelity.
func TestCCMapErrorAttachesQuotaRefusal(t *testing.T) {
	body := []byte(`{"error":{"message":"You've reached your 5-hour usage limit","type":"rate_limit_error","code":"RATE_LIMITED","rateLimit":{"window":"fiveHour","reset":1770000000}}}`)
	pe := ccMapError(429, body)
	if pe.QuotaRefusal == nil {
		t.Fatal("QuotaRefusal not attached")
	}
	if pe.QuotaRefusal.Window != ccWindowFiveHour {
		t.Errorf("Window = %q, want fiveHour", pe.QuotaRefusal.Window)
	}
	if !pe.QuotaRefusal.Reset.Equal(time.Unix(1770000000, 0).UTC()) {
		t.Errorf("Reset = %v, want %v", pe.QuotaRefusal.Reset, time.Unix(1770000000, 0).UTC())
	}
	// The client-facing body is still the rebuilt OpenAI-shaped error (no rateLimit leak).
	if strings.Contains(string(pe.Body), "rateLimit") {
		t.Errorf("client body must not leak the rateLimit object: %s", pe.Body)
	}
}

func TestCCMapErrorNoQuotaForNonQuotaError(t *testing.T) {
	pe := ccMapError(400, []byte(`{"error":{"message":"malformed","type":"invalid_request_error"}}`))
	if pe.QuotaRefusal != nil {
		t.Errorf("a non-quota error must not carry a QuotaRefusal: %+v", pe.QuotaRefusal)
	}
}

// ── failover ordering ─────────────────────────────────────────────────────

func TestReorderQuotaWindowedLast(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"a": {URL: "http://127.0.0.1:1"},
			"b": {URL: "http://127.0.0.1:1"},
			"c": {URL: "http://127.0.0.1:1"},
		},
		Models: map[string]ModelConfig{},
	}
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, NewProxy(cfg), cfg, "", testGatewayKey, false)
	s := NewCommandCodeShim(g, []string{"a", "b", "c"}, 0)

	eps := []ModelEndpoint{{Provider: "a"}, {Provider: "b"}, {Provider: "c"}}
	// No quota state: order is unchanged.
	if got := s.reorderQuotaWindowed(eps, "m"); got[0].Provider != "a" || got[2].Provider != "c" {
		t.Fatalf("no-quota reorder changed order: %v", got)
	}
	// "b" windowed-out (future reset): it moves to the end, healthy order kept.
	now := time.Now()
	g.ccQuota.Record("b", &ccQuotaRefusal{IsQuota: true, Window: ccWindowFiveHour, Reset: now.Add(time.Hour)}, now)
	got := s.reorderQuotaWindowed(eps, "m")
	if got[0].Provider != "a" || got[1].Provider != "c" || got[2].Provider != "b" {
		t.Fatalf("windowed key not moved last: %v", []string{got[0].Provider, got[1].Provider, got[2].Provider})
	}
	// A windowed-out key is still present (never dropped/parked).
	if len(got) != 3 {
		t.Fatalf("reorder dropped a key: %d", len(got))
	}
}

// endpoints() applies the quota reordering on top of session stickiness: a
// windowed-out sticky key is pushed last while a healthy key answers first.
func TestCommandCodeShimEndpointsQuotaOrdering(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"a": {URL: "http://127.0.0.1:1"},
			"b": {URL: "http://127.0.0.1:1"},
			"c": {URL: "http://127.0.0.1:1"},
		},
		Models: map[string]ModelConfig{},
	}
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, NewProxy(cfg), cfg, "", testGatewayKey, false)
	s := NewCommandCodeShim(g, []string{"a", "b", "c"}, 0)

	// Find a session whose sticky start is "b", then window "b" out: the first
	// candidate must become a healthy key and "b" must be last.
	var sid string
	for i := 0; i < 512; i++ {
		candidate := fmt.Sprintf("ctx:%032d", i)
		if sessionIndex(candidate, 3) == 1 { // index 1 == provider "b"
			sid = candidate
			break
		}
	}
	if sid == "" {
		t.Skip("no session index maps to provider b")
	}
	if got := s.endpoints("m", sid); got[0].Provider != "b" {
		t.Fatalf("precondition: sticky start should be b, got %v", got[0].Provider)
	}
	now := time.Now()
	g.ccQuota.Record("b", &ccQuotaRefusal{IsQuota: true, Window: ccWindowWeekly, Reset: now.Add(time.Hour)}, now)

	got := s.endpoints("m", sid)
	if got[0].Provider == "b" {
		t.Fatalf("windowed-out sticky key b should not be first: %v", providersOf(got))
	}
	if got[len(got)-1].Provider != "b" {
		t.Fatalf("windowed-out key b should be last: %v", providersOf(got))
	}
	// All three still present.
	if len(got) != 3 {
		t.Fatalf("endpoints dropped a key: %v", providersOf(got))
	}
}

func providersOf(eps []ModelEndpoint) []string {
	out := make([]string, 0, len(eps))
	for _, ep := range eps {
		out = append(out, ep.Provider)
	}
	return out
}

// ── admin endpoint ────────────────────────────────────────────────────────

func TestHandleAdminCCQuota(t *testing.T) {
	cfg := &Config{Providers: map[string]ProviderConfig{"commandcode": {URL: "http://127.0.0.1:1"}}, Models: map[string]ModelConfig{}}
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, NewProxy(cfg), cfg, "", testGatewayKey, false)

	now := time.Now()
	g.ccQuota.Record("commandcode", &ccQuotaRefusal{IsQuota: true, Window: ccWindowFiveHour, Reset: now.Add(2 * time.Hour), Code: "RATE_LIMITED", ShouldRetry: true, Message: "5-hour limit"}, now)

	// Unauthenticated -> 401.
	req := httptest.NewRequest(http.MethodGet, "/admin/commandcode/quota", nil)
	w := httptest.NewRecorder()
	g.HandleAdminCCQuota(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Errorf("unauthenticated status = %d, want 401", w.Code)
	}

	// Authenticated -> 200 with the snapshot.
	req = httptest.NewRequest(http.MethodGet, "/admin/commandcode/quota", nil)
	req.Header.Set("Authorization", "Bearer "+testGatewayKey)
	w = httptest.NewRecorder()
	g.HandleAdminCCQuota(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	var out struct {
		Quota []ccQuotaView `json:"quota"`
		Count int           `json:"count"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v\n%s", err, w.Body.String())
	}
	if out.Count != 1 || len(out.Quota) != 1 {
		t.Fatalf("count = %d, want 1: %s", out.Count, w.Body.String())
	}
	q := out.Quota[0]
	if q.Provider != "commandcode" || q.Window != "fiveHour" || !q.Active {
		t.Errorf("view = %+v, want commandcode fiveHour active", q)
	}

	// Non-GET -> 405.
	req = httptest.NewRequest(http.MethodPost, "/admin/commandcode/quota", nil)
	req.Header.Set("Authorization", "Bearer "+testGatewayKey)
	w = httptest.NewRecorder()
	g.HandleAdminCCQuota(w, req)
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST status = %d, want 405", w.Code)
	}
}

// ── end-to-end: a 429 refusal is recorded by the shim ─────────────────────

func TestCommandCodeShimCompleteRecordsQuota(t *testing.T) {
	reset := time.Now().Add(3 * time.Hour).Unix()
	up := &ccShimUpstream{respond: func(w http.ResponseWriter, r *http.Request, gen int) {
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprintf(w, `{"error":{"message":"You've reached your 5-hour usage limit for your plan.","type":"rate_limit_error","code":"RATE_LIMITED","rateLimit":{"window":"fiveHour","reset":%d}}}`, reset)
	}}
	shim, srv := ccShimGateway(t, map[string]*ccShimUpstream{"commandcode": up}, nil)

	body := `{"model":"cc/one","messages":[{"role":"user","content":"hi"}]}`
	resp := ccShimPost(t, srv, "/v1/chat/completions", body, true)
	defer resp.Body.Close()
	// The client sees the mapped 429 (the quota was hidden behind failover that
	// had no other key to fall to).
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", resp.StatusCode)
	}

	st, ok := shim.gateway.ccQuota.Get("commandcode")
	if !ok {
		t.Fatal("quota state not recorded after a 429 refusal")
	}
	if st.Window != ccWindowFiveHour {
		t.Errorf("Window = %q, want fiveHour", st.Window)
	}
	if !st.Reset.Equal(time.Unix(reset, 0).UTC()) {
		t.Errorf("Reset = %v, want %v", st.Reset, time.Unix(reset, 0).UTC())
	}
	if st.Count != 1 {
		t.Errorf("Count = %d, want 1", st.Count)
	}
	// And the recorded window is active, so a subsequent failover would order
	// this key last.
	if !shim.gateway.ccQuota.WindowActive("commandcode", "cc/one", time.Now()) {
		t.Error("the recorded quota window should be active")
	}
}
