package main

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestInflightTrackerAggregatesSessionsPerModel(t *testing.T) {
	tr := newInflightTracker()
	tr.Track("s1", "smart", "fake:smart-a")
	tr.Track("s2", "smart", "fake:smart-b")
	tr.Track("s3", "fast", "fake:fast-a")
	// A session counts as inflight only once it produced output.
	tr.MarkOutput("s1")
	tr.MarkOutput("s2")
	tr.MarkOutput("s3")

	snap := tr.Snapshot()
	if len(snap) != 2 {
		t.Fatalf("snapshot rows = %d, want 2 (smart, fast)", len(snap))
	}
	// Most sessions first.
	if snap[0].Model != "smart" || snap[0].Sessions != 2 {
		t.Fatalf("first row = %+v, want smart with 2 sessions", snap[0])
	}
	if snap[1].Model != "fast" || snap[1].Sessions != 1 {
		t.Fatalf("second row = %+v, want fast with 1 session", snap[1])
	}
	if snap[0].Since.IsZero() {
		t.Error("smart row carries no since timestamp")
	}
	// Endpoint breakdown, most sessions first.
	if len(snap[0].Endpoints) != 2 {
		t.Fatalf("smart endpoints = %d, want 2", len(snap[0].Endpoints))
	}
	for _, e := range snap[0].Endpoints {
		if e.Sessions != 1 {
			t.Errorf("endpoint %s serves %d sessions, want 1", e.Endpoint, e.Sessions)
		}
	}
}

func TestInflightTrackerCountsSessionsNotRequests(t *testing.T) {
	tr := newInflightTracker()
	// A duplicate client retry re-sends the same body, which
	// hashes to the same session ID: two requests, one session.
	// The dashboard counts sessions.
	tr.Track("s1", "smart", "fake:smart-a")
	tr.Track("s1", "smart", "fake:smart-a")
	tr.MarkOutput("s1")
	snap := tr.Snapshot()
	if len(snap) != 1 || snap[0].Sessions != 1 {
		t.Fatalf("snapshot = %+v, want one row with 1 session", snap)
	}
	// One of the two requests finishing must not empty the
	// panel while its sibling still runs.
	tr.Untrack("s1")
	if snap = tr.Snapshot(); len(snap) != 1 || snap[0].Sessions != 1 {
		t.Fatalf("after one of two requests finished: %+v, want the session still tracked", snap)
	}
	tr.Untrack("s1")
	if snap = tr.Snapshot(); len(snap) != 1 || snap[0].Sessions != 1 {
		t.Fatalf("after both requests finished: %+v, want the session still alive until TTL", snap)
	}
}

func TestInflightTrackerUntrackIsIdempotent(t *testing.T) {
	tr := newInflightTracker()
	tr.Track("s1", "smart", "e")
	tr.MarkOutput("s1")
	tr.Untrack("s1")
	// The request path calls this from a defer; a second
	// untrack for a session that is gone must be a no-op.
	tr.Untrack("s1")
	tr.Untrack("never-tracked")
	if snap := tr.Snapshot(); len(snap) != 1 {
		t.Fatalf("snapshot = %+v, want the session still alive until TTL", snap)
	}
}

// TestInflightTrackerReportsCumulativeSessionLifetime pins the difference
// between the oldest session's start (`since`) and the cumulative lifetime:
// the latter is the sum of every live session's age, so two conversations
// that began an hour and two hours ago report three hours of session time
// while `since` reports only the older start. A dashboard that showed the
// oldest age labelled "cumulative" would understate a busy model exactly
// when it has the most work in flight.
func TestInflightTrackerReportsCumulativeSessionLifetime(t *testing.T) {
	tr := newInflightTracker()
	tr.Track("s1", "smart", "fake:smart-a")
	tr.Track("s2", "smart", "fake:smart-a")
	tr.Track("s3", "fast", "fake:fast-a")
	tr.MarkOutput("s1")
	tr.MarkOutput("s2")
	tr.MarkOutput("s3")

	now := time.Now()
	tr.mu.Lock()
	tr.sessions["s1"].since = now.Add(-2 * time.Hour)
	tr.sessions["s2"].since = now.Add(-1 * time.Hour)
	tr.sessions["s3"].since = now.Add(-30 * time.Minute)
	tr.mu.Unlock()

	snap := tr.Snapshot()
	rows := map[string]dashboardInflightModel{}
	for _, m := range snap {
		rows[m.Model] = m
	}
	smart, ok := rows["smart"]
	if !ok {
		t.Fatalf("snapshot = %+v, want a smart row", snap)
	}
	// Two hours + one hour. Allow a couple of seconds for the clock
	// advancing between the fixture and Snapshot.
	if got, want := smart.CumulativeLifetimeSeconds, 3*3600.0; math.Abs(got-want) > 2 {
		t.Errorf("smart cumulative lifetime = %.1fs, want %.1fs", got, want)
	}
	// Since still reports the oldest start, not the sum.
	if age := now.Sub(smart.Since); math.Abs(age.Hours()-2) > 0.01 {
		t.Errorf("smart since is %.2fh old, want the oldest session at 2h", age.Hours())
	}
	fast := rows["fast"]
	if got, want := fast.CumulativeLifetimeSeconds, 30*60.0; math.Abs(got-want) > 2 {
		t.Errorf("fast cumulative lifetime = %.1fs, want %.1fs", got, want)
	}

	// A later request from an already-live session must not reset its
	// lifetime: the conversation did not restart just because it sent
	// another message.
	tr.Track("s1", "smart", "fake:smart-b")
	snap = tr.Snapshot()
	for _, m := range snap {
		if m.Model == "smart" && m.CumulativeLifetimeSeconds < 3*3600-2 {
			t.Errorf("after re-tracking s1, smart cumulative lifetime = %.1fs, want it to keep the session's age",
				m.CumulativeLifetimeSeconds)
		}
	}
}

func TestInflightTrackerUpdateEndpointFollowsFallback(t *testing.T) {
	tr := newInflightTracker()
	tr.Track("s1", "work", "")
	tr.MarkOutput("s1")
	tr.UpdateEndpoint("s1", "fake:broken-model")
	tr.UpdateEndpoint("s1", "fake:fake-model")
	snap := tr.Snapshot()
	if len(snap) != 1 {
		t.Fatalf("snapshot rows = %d, want 1", len(snap))
	}
	eps := snap[0].Endpoints
	if len(eps) != 1 || eps[0].Endpoint != "fake:fake-model" {
		t.Fatalf("endpoints = %+v, want only the endpoint the session moved to", eps)
	}
}

func TestInflightTrackerNilReceiverIsSafe(t *testing.T) {
	var tr *inflightTracker
	tr.Track("s1", "smart", "e")
	tr.UpdateEndpoint("s1", "e2")
	tr.Untrack("s1")
	if snap := tr.Snapshot(); snap == nil || len(snap) != 0 {
		t.Fatalf("nil tracker snapshot = %+v, want an empty non-nil slice", snap)
	}
}

func TestInflightTrackerConcurrentAccess(t *testing.T) {
	tr := newInflightTracker()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// Three shared session IDs across goroutines, so
			// concurrent Track and Untrack calls contend on
			// the same entries, not just on the map.
			sid := "session-" + string(rune('a'+i%3))
			for j := 0; j < 200; j++ {
				tr.Track(sid, "smart", "fake:smart-a")
				tr.MarkOutput(sid)
				tr.UpdateEndpoint(sid, "fake:smart-b")
				tr.Snapshot()
				tr.Untrack(sid)
			}
		}(i)
	}
	wg.Wait()
	// Every track was paired with an untrack, so the panel must
	// be empty: a non-empty result means Track and Untrack are
	// not symmetric, which is the leak that would make the
	// dashboard accumulate dead sessions forever.
	// Sessions stay alive for sessionTTL, so age them past it before
	// checking they are gone.
	tr.mu.Lock()
	for _, se := range tr.sessions {
		se.lastUsed = time.Now().Add(-tr.ttl - time.Hour)
	}
	tr.mu.Unlock()
	if snap := tr.Snapshot(); len(snap) != 0 {
		t.Fatalf("after expiry: %+v, want empty", snap)
	}
}

func TestHandleAdminDashboardDataServesInflight(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)

	g.inflight.Track("session-1", "smart", "fake:smart-a")
	g.inflight.Track("session-2", "smart", "fake:smart-a")
	g.inflight.Track("session-3", "fast", "fake:fast-a")
	g.inflight.MarkOutput("session-1")
	g.inflight.MarkOutput("session-2")
	g.inflight.MarkOutput("session-3")

	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard/data?window=1d", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboardData(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	var payload struct {
		Inflight []dashboardInflightModel `json:"inflight"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
		t.Fatalf("payload is not JSON: %v", err)
	}
	if len(payload.Inflight) != 2 {
		t.Fatalf("inflight rows = %d, want 2", len(payload.Inflight))
	}
	if payload.Inflight[0].Model != "smart" || payload.Inflight[0].Sessions != 2 {
		t.Fatalf("first row = %+v, want smart with 2 sessions", payload.Inflight[0])
	}
	if len(payload.Inflight[0].Endpoints) != 1 ||
		payload.Inflight[0].Endpoints[0].Endpoint != "fake:smart-a" ||
		payload.Inflight[0].Endpoints[0].Sessions != 2 {
		t.Fatalf("smart endpoint breakdown = %+v, want fake:smart-a with 2 sessions",
			payload.Inflight[0].Endpoints)
	}

	// A completed session leaves the set: the panel reflects
	// this instant, not the day's history.
	g.inflight.Untrack("session-1")
	g.inflight.Untrack("session-2")
	g.inflight.Untrack("session-3")
	// Age them past the TTL so the panel empties.
	g.inflight.mu.Lock()
	for _, se := range g.inflight.sessions {
		se.lastUsed = time.Now().Add(-g.inflight.ttl - time.Hour)
	}
	g.inflight.mu.Unlock()
	w = httptest.NewRecorder()
	g.HandleAdminDashboardData(w, req)
	var after struct {
		Inflight []dashboardInflightModel `json:"inflight"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &after); err != nil {
		t.Fatalf("second payload is not JSON: %v", err)
	}
	if len(after.Inflight) != 0 {
		t.Fatalf("inflight after all sessions expired = %+v, want empty", after.Inflight)
	}
}

// TestDashboardPageReadsTheInflightFieldsThePayloadEmits pins
// the inflight section to the payload's JSON contract, the
// TestInflightTrackWithPreviewSurfacesSessionSnippets pins the dashboard's
// session metadata: a session tracked with its first and last 30 tokens must
// carry both snippets into the inflight snapshot, so an operator can identify
// which conversation a live session belongs to without grepping logs.
func TestInflightTrackWithPreviewSurfacesSessionSnippets(t *testing.T) {
	tr := newInflightTracker()
	defer tr.Stop()

	tr.TrackWithPreview("sess-preview", "smart", "fake:smart-a", "first thirty tokens alpha beta", "last thirty tokens omega zeta", []string{"preview", "session"})
	tr.MarkOutput("sess-preview")

	snap := tr.Snapshot()
	if len(snap) != 1 {
		t.Fatalf("snapshot rows = %d, want 1", len(snap))
	}
	details := snap[0].SessionsDetail
	if len(details) != 1 {
		t.Fatalf("session details = %d, want 1", len(details))
	}
	if details[0].First30Tokens != "first thirty tokens alpha beta" {
		t.Errorf("first30 = %q", details[0].First30Tokens)
	}
	if details[0].Last30Tokens != "last thirty tokens omega zeta" {
		t.Errorf("last30 = %q", details[0].Last30Tokens)
	}

	// GetSessionPreview reads the same pair back for the admin sessions endpoint.
	if f, l, tags := tr.GetSessionPreview("sess-preview"); f != "first thirty tokens alpha beta" || l != "last thirty tokens omega zeta" || len(tags) != 2 {
		t.Errorf("GetSessionPreview = (%q,%q,%v)", f, l, tags)
	}
	if f, l, tags := tr.GetSessionPreview("nope"); f != "" || l != "" || len(tags) != 0 {
		t.Errorf("unknown session returned (%q,%q,%v)", f, l, tags)
	}

	// Track refreshes a live session without erasing its snippets: every
	// re-touch of a conversation is a new turn, and the preview survives.
	tr.Track("sess-preview", "smart", "fake:smart-a")
	snap = tr.Snapshot()
	if len(snap) != 1 || len(snap[0].SessionsDetail) != 1 ||
		snap[0].SessionsDetail[0].First30Tokens != "first thirty tokens alpha beta" {
		t.Fatalf("preview lost after Track: %+v", snap)
	}
}

// TestDashboardPageReadsTheInflightSessionSnippetFields pins the inflight panel
// to the two preview fields the payload emits. Without this the expanded
// session rows would render no snippet, which is the whole point of the feature.
func TestDashboardPageReadsTheInflightSessionSnippetFields(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)

	dataReq := httptest.NewRequest(http.MethodGet, "/admin/dashboard/data?window=1d", nil)
	dataReq.Header.Set("Authorization", "Bearer secret")
	dataW := httptest.NewRecorder()
	g.HandleAdminDashboardData(dataW, dataReq)
	var payload struct {
		Inflight []struct {
			SessionsDetail []struct {
				First30Tokens string   `json:"first_30_tokens"`
				Last30Tokens  string   `json:"last_30_tokens"`
				Tags          []string `json:"tags"`
			} `json:"sessions_detail"`
		} `json:"inflight"`
	}
	if err := json.Unmarshal(dataW.Body.Bytes(), &payload); err != nil {
		t.Fatalf("data payload is not JSON: %v", err)
	}

	pageReq := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	pageReq.Header.Set("Authorization", "Bearer secret")
	pageW := httptest.NewRecorder()
	g.HandleAdminDashboard(pageW, pageReq)
	if pageW.Code != http.StatusOK {
		t.Fatalf("page: status = %d, want 200", pageW.Code)
	}
	html := pageW.Body.String()
	for _, want := range []string{"first_30_tokens", "last_30_tokens"} {
		if !contains(html, want) {
			t.Errorf("dashboard page does not read %q — the session snippet rows render empty", want)
		}
	}
}

// TestDashboardSnippetLabelsAreBoldOwnRows pins the readability contract of the
// inflight session preview: first and last message sit on separate rows and
// their labels are bold. A single joined "first: ... | last: ..." string puts
// the boundary between the two snippets out of sight.
func TestDashboardSnippetLabelsAreBoldOwnRows(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)

	pageReq := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	pageReq.Header.Set("Authorization", "Bearer secret")
	pageW := httptest.NewRecorder()
	g.HandleAdminDashboard(pageW, pageReq)
	if pageW.Code != http.StatusOK {
		t.Fatalf("page: status = %d, want 200", pageW.Code)
	}
	html := pageW.Body.String()
	for _, want := range []string{"msgLine('first:'", "msgLine('last:'", "el('b',null,label)"} {
		if !contains(html, want) {
			t.Errorf("dashboard page does not render %q — snippet rows lost their bold separate labels", want)
		}
	}
	if contains(html, "txt+='first: ") {
		t.Errorf("dashboard page still joins the snippets on one row")
	}
}

// same way TestDashboardPageReadsTheFieldsThePayloadEmits
// pins the percentile columns: the page fetches the payload
// and renders m.model, m.sessions and e.endpoint, and a
// rename on either side renders the panel empty while every
// other section stays green.
func TestDashboardPageReadsTheInflightFieldsThePayloadEmits(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)

	dataReq := httptest.NewRequest(http.MethodGet, "/admin/dashboard/data?window=1d", nil)
	dataReq.Header.Set("Authorization", "Bearer secret")
	dataW := httptest.NewRecorder()
	g.HandleAdminDashboardData(dataW, dataReq)
	var payload struct {
		Inflight []struct {
			Model     string `json:"model"`
			Sessions  int    `json:"sessions"`
			Endpoints []struct {
				Endpoint string `json:"endpoint"`
				Sessions int    `json:"sessions"`
			} `json:"endpoints"`
			Since                     time.Time `json:"since"`
			CumulativeLifetimeSeconds float64   `json:"cumulative_lifetime_seconds"`
		} `json:"inflight"`
	}
	if err := json.Unmarshal(dataW.Body.Bytes(), &payload); err != nil {
		t.Fatalf("data payload is not JSON: %v", err)
	}

	pageReq := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	pageReq.Header.Set("Authorization", "Bearer secret")
	pageW := httptest.NewRecorder()
	g.HandleAdminDashboard(pageW, pageReq)
	if pageW.Code != http.StatusOK {
		t.Fatalf("page: status = %d, want 200", pageW.Code)
	}
	html := pageW.Body.String()
	for _, want := range []string{"inflight", "renderInflight", "m.model", "m.sessions", "e.endpoint", "e.sessions", "cumulative_lifetime_seconds", "humanLifetime"} {
		if !contains(html, want) {
			t.Errorf("dashboard page does not read %q — the inflight section renders empty", want)
		}
	}
}

// TestDashboardPageReadsTheErrorFieldsThePayloadEmits is the errors analogue of
// the inflight test: the errors card's checkbox list and clear button must read
// the same fields the payload emits. A rename on either side would leave the
// card rendering nothing and the clear button inert.
//
// The payload key is `errors` (EndpointErrorState entries), not the
// pre-migration `cooldowns`/`circuits` pair.
func TestDashboardPageReadsTheErrorFieldsThePayloadEmits(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)
	g.router.RecordError(&ModelEndpoint{Provider: "p", Model: "m"}, 429, "rate limited")

	dataReq := httptest.NewRequest(http.MethodGet, "/admin/dashboard/data?window=1d", nil)
	dataReq.Header.Set("Authorization", "Bearer secret")
	dataW := httptest.NewRecorder()
	g.HandleAdminDashboardData(dataW, dataReq)
	var payload struct {
		Errors map[string]struct {
			ModelKey   string  `json:"model_key"`
			ErrorCount int     `json:"error_count"`
			StatusCode int     `json:"status_code"`
			LastError  string  `json:"last_error"`
			Score      float64 `json:"score"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(dataW.Body.Bytes(), &payload); err != nil {
		t.Fatalf("data payload is not JSON: %v", err)
	}
	// The errors table must carry the recorded failure, or the card the clear
	// button acts on is empty.
	if len(payload.Errors) != 1 {
		t.Fatalf("errors payload = %+v, want exactly one entry", payload)
	}
	e := payload.Errors["p:m"]
	if e.ErrorCount != 1 || e.StatusCode != 429 || e.LastError != "rate limited" {
		t.Fatalf("error entry = %+v, want error_count 1 status 429", e)
	}

	pageReq := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	pageReq.Header.Set("Authorization", "Bearer secret")
	pageW := httptest.NewRecorder()
	g.HandleAdminDashboard(pageW, pageReq)
	if pageW.Code != http.StatusOK {
		t.Fatalf("page: status = %d, want 200", pageW.Code)
	}
	html := pageW.Body.String()
	for _, want := range []string{"cooldowns", "renderCooldowns", "cooldownSelection", "clearSelectedCooldowns", "model_key", "status_code", "error_count", "last_error", "/admin/cooldowns", "selectAll", "toggleSelectAll"} {
		if !contains(html, want) {
			t.Errorf("dashboard page does not read %q — the errors card renders empty", want)
		}
	}
}

// TestInflightTrackerUpdateServingModelRekeysOnEndpointChange pins the bug
// where a session served by an endpoint outside its requested logical model
// (e.g. smart) stayed grouped under the requested model in the dashboard
// inflight panel. That produced impossible rows like
// "smart / gemini:gemini-flash-lite-latest" when gemini-flash-lite-latest
// only exists in the large chain.
func TestInflightTrackerUpdateServingModelRekeysOnEndpointChange(t *testing.T) {
	tr := newInflightTracker()
	defer tr.Stop()

	tr.Track("s1", "smart", "gemini:gemini-flash-lite-latest")
	tr.MarkOutput("s1")
	tr.UpdateServingModel("s1", "large")

	snap := tr.Snapshot()
	if len(snap) != 1 {
		t.Fatalf("snapshot rows = %d, want 1: %+v", len(snap), snap)
	}
	if snap[0].Model != "large" {
		t.Fatalf("model = %q, want large (re-keyed serving chain)", snap[0].Model)
	}
	if snap[0].Sessions != 1 {
		t.Fatalf("sessions = %d, want 1", snap[0].Sessions)
	}
	if len(snap[0].Endpoints) != 1 || snap[0].Endpoints[0].Endpoint != "gemini:gemini-flash-lite-latest" {
		t.Fatalf("endpoints = %+v, want gemini:gemini-flash-lite-latest", snap[0].Endpoints)
	}

	// No-op / safety: unknown session and empty args must not panic or create rows.
	tr.UpdateServingModel("missing", "smart")
	tr.UpdateServingModel("s1", "")
	tr.UpdateServingModel("", "large")
	snap = tr.Snapshot()
	if len(snap) != 1 || snap[0].Model != "large" {
		t.Fatalf("after no-op updates: %+v", snap)
	}
}

// TestInflightTrackerIgnoresSessionsWithoutOutput pins the operator-visible
// contract of the inflight panel: it lists the models that are PRODUCING
// TOKENS for a live session, not every session that merely walked its
// fallback chain.
//
// The live daemon showed the opposite: a request whose whole chain refused
// it (429 quota refusals, transport errors) left its model on the panel for
// the whole sessionTTL, so an operator saw "smart: 17 sessions" while none of
// those sessions had produced a single token.
func TestInflightTrackerIgnoresSessionsWithoutOutput(t *testing.T) {
	tr := newInflightTracker()
	defer tr.Stop()

	tr.Track("quiet", "smart", "opencode:hy4-flash-free")
	tr.UpdateEndpoint("quiet", "opencode:hy4-flash-free")

	if snap := tr.Snapshot(); len(snap) != 0 {
		t.Fatalf("snapshot = %+v, want empty: a session without output is not inflight", snap)
	}

	// The first token arrives: the model is now producing.
	tr.MarkOutput("quiet")
	snap := tr.Snapshot()
	if len(snap) != 1 || snap[0].Model != "smart" || snap[0].Sessions != 1 {
		t.Fatalf("snapshot = %+v, want one smart row with 1 session", snap)
	}
	if len(snap[0].Endpoints) != 1 || snap[0].Endpoints[0].Endpoint != "opencode:hy4-flash-free" {
		t.Fatalf("endpoints = %+v, want the endpoint the session is on", snap[0].Endpoints)
	}
}

// TestInflightTrackerOutputIsStickyAcrossRequests pins that the output flag
// belongs to the SESSION, not to the request: a conversation that answered
// once stays on the panel while its next request is still prefilling, so the
// panel does not blink empty between the turns of one conversation.
func TestInflightTrackerOutputIsStickyAcrossRequests(t *testing.T) {
	tr := newInflightTracker()
	defer tr.Stop()

	tr.Track("s1", "work", "fake:work-a")
	tr.MarkOutput("s1")
	// The next request for the same conversation starts: it is tracked again
	// but has not produced anything yet.
	tr.Track("s1", "work", "fake:work-b")

	snap := tr.Snapshot()
	if len(snap) != 1 || snap[0].Sessions != 1 {
		t.Fatalf("snapshot = %+v, want the session still counted", snap)
	}
	if len(snap[0].Endpoints) != 1 || snap[0].Endpoints[0].Endpoint != "fake:work-b" {
		t.Fatalf("endpoints = %+v, want the endpoint of the current attempt", snap[0].Endpoints)
	}
}

// TestInflightTrackerMarkOutputIsSafeOnUnknownSessions pins that the output
// hook cannot panic or invent rows: the request path calls it from the
// streaming hot path, and it may fire for a session that was never tracked
// (or after the tracker was stopped).
func TestInflightTrackerMarkOutputIsSafeOnUnknownSessions(t *testing.T) {
	tr := newInflightTracker()
	defer tr.Stop()

	tr.MarkOutput("")
	tr.MarkOutput("never-tracked")
	if snap := tr.Snapshot(); len(snap) != 0 {
		t.Fatalf("snapshot = %+v, want empty", snap)
	}

	var nilTracker *inflightTracker
	nilTracker.MarkOutput("s1")
}

// TestChatStreamWithoutTokensIsNotInflight drives a real streaming request
// whose upstream never produces a token (a role-only preamble and [DONE])
// and pins that the model does NOT show up on the inflight panel.
//
// This is the live defect: the panel listed models whose sessions had only
// ever failed — a 429 quota refusal or a transport error leaves the session
// tracked, and the panel then reported the model as busy for the whole
// sessionTTL.
func TestChatStreamWithoutTokensIsNotInflight(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer upstream.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{"fake": {URL: upstream.URL}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "fake", Model: "m"}}},
		},
	}
	gw := faultGateway(t, cfg)
	defer gw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if snap := gw.inflight.Snapshot(); len(snap) != 0 {
		t.Fatalf("inflight = %+v, want empty: the upstream produced no token", snap)
	}
}

// TestChatStreamWithTokensIsInflight is the counterpart: a stream that
// produces a token must show its model on the panel, with the endpoint that
// produced it.
func TestChatStreamWithTokensIsInflight(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer upstream.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{"fake": {URL: upstream.URL}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "fake", Model: "m"}}},
		},
	}
	gw := faultGateway(t, cfg)
	defer gw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	snap := gw.inflight.Snapshot()
	if len(snap) != 1 || snap[0].Model != "smart" || snap[0].Sessions != 1 {
		t.Fatalf("inflight = %+v, want one smart row with 1 session", snap)
	}
	if len(snap[0].Endpoints) != 1 || snap[0].Endpoints[0].Endpoint != "fake:m" {
		t.Fatalf("endpoints = %+v, want fake:m", snap[0].Endpoints)
	}
}

// TestChatCompletionWithoutOutputIsNotInflight pins the non-streaming side:
// an empty chain answers a degraded 200 without any model producing
// anything, so no model may be reported as inflight.
func TestChatCompletionWithoutOutputIsNotInflight(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{},
		Models: map[string]ModelConfig{
			"smart": {Chain: nil},
		},
	}
	gw := faultGateway(t, cfg)
	defer gw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if snap := gw.inflight.Snapshot(); len(snap) != 0 {
		t.Fatalf("inflight = %+v, want empty: nothing produced a token", snap)
	}
}

// TestChatCompletionWithOutputIsInflight pins that a non-streaming answer
// counts: the upstream produced the completion and the client received it.
func TestChatCompletionWithOutputIsInflight(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer upstream.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{"fake": {URL: upstream.URL}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "fake", Model: "m"}}},
		},
	}
	gw := faultGateway(t, cfg)
	defer gw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	snap := gw.inflight.Snapshot()
	if len(snap) != 1 || snap[0].Model != "smart" || snap[0].Sessions != 1 {
		t.Fatalf("inflight = %+v, want one smart row with 1 session", snap)
	}
}
