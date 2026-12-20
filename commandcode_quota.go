package main

// Command Code quota-window tracking.
//
// Command Code (api.commandcode.ai) meters paid-model usage in credits against
// a monthly pool plus rolling windows. When a window is exhausted the Provider
// API answers with HTTP 429 (and, for a spent monthly pool, 429
// insufficient_quota with `x-should-retry: false`). The refusal body carries a
// `rateLimit` object naming the window and the epoch-second reset:
//
//	{"error":{"code":"RATE_LIMITED","type":"rate_limit_error",
//	 "message":"You've reached your 5-hour usage limit ...",
//	 "rateLimit":{"window":"fiveHour","reset":1734567890,"model":"..."}}}
//
// The API has NO billing surface: /provider/v1/usage, /credits, /me, /account,
// /key and /limits all 404, and responses carry no x-ratelimit-* or cost
// headers. So the ONLY runtime signal that a quota was hit is the 429 refusal
// body. This file parses that signal into a per-key quota state so the shim can
// prefer a key whose window is not exhausted and operators can see which keys
// are windowed-out and when they reopen.
//
// Design notes:
//   - The tracker is keyed by provider (the API key). Command Code windows are
//     account-level (5-hour / weekly / monthly are shared across models); a
//     per-model refusal (rateLimit.model set, e.g. a free model's daily cap) is
//     recorded with its model so it only demotes that model on that key.
//   - Recording NEVER parks a key. Windowed-out keys stay selectable and are
//     merely ordered last on failover, honouring the gateway's "nothing is
//     time-parked, the chain always cycles" invariant.
//   - Window resets are derived from the refusal (rateLimit.reset epoch, or an
//     ISO timestamp in the message, or Retry-After as a fallback). An unknown
//     reset yields WindowActive == false, so the key is not demoted on a guess.

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ccQuotaWindow is a Command Code quota window. Command Code's rolling windows
// are 5-hour and weekly on top of the monthly pool; free models carry a daily
// per-model cap. All four are modelled so a refusal names exactly what closed.
type ccQuotaWindow string

const (
	ccWindowFiveHour ccQuotaWindow = "fiveHour"
	ccWindowDaily    ccQuotaWindow = "daily"
	ccWindowWeekly   ccQuotaWindow = "weekly"
	ccWindowMonthly  ccQuotaWindow = "monthly"
)

// ccQuotaRefusal is one parsed Command Code quota exhaustion. IsQuota is false
// when the upstream error was not a quota/credit event (the caller then ignores
// it), so a generic 429 or a 400 malformed-request never pollutes the tracker.
type ccQuotaRefusal struct {
	IsQuota     bool
	Window      ccQuotaWindow
	Reset       time.Time // zero when the reset could not be determined
	Model       string    // per-model limit, empty for account-level windows
	Code        string    // RATE_LIMITED | insufficient_quota
	ShouldRetry bool      // false when the provider says retrying is pointless
	Message     string
}

// ccQuotaState is the latest quota refusal observed for one key.
type ccQuotaState struct {
	Window      ccQuotaWindow
	Reset       time.Time
	Model       string
	Code        string
	ShouldRetry bool
	LastSeen    time.Time
	Count       int64
	Message     string
}

// View is the JSON shape published by the admin quota endpoint.
type ccQuotaView struct {
	Provider    string     `json:"provider"`
	Window      string     `json:"window,omitempty"`
	Reset       *time.Time `json:"reset,omitempty"`
	ResetInSec  int64      `json:"reset_in_seconds,omitempty"`
	Model       string     `json:"model,omitempty"`
	Code        string     `json:"code,omitempty"`
	ShouldRetry bool       `json:"should_retry"`
	Active      bool       `json:"window_active"`
	LastSeen    time.Time  `json:"last_seen"`
	Count       int64      `json:"count"`
	Message     string     `json:"message,omitempty"`
}

// ccQuotaTracker keeps the latest quota refusal per Command Code key. It is
// safe for concurrent use: the shim records from request goroutines and the
// admin handler + endpoint ordering read from others.
type ccQuotaTracker struct {
	mu     sync.RWMutex
	states map[string]*ccQuotaState
}

func newCCQuotaTracker() *ccQuotaTracker {
	return &ccQuotaTracker{states: make(map[string]*ccQuotaState)}
}

// Record folds one quota refusal into the key's state. The most recent refusal
// wins (a key that re-429s has a fresh reset); Count accumulates so an operator
// can see how often a key is being refused. A non-quota refusal is a no-op.
func (t *ccQuotaTracker) Record(provider string, r *ccQuotaRefusal, now time.Time) {
	if t == nil || provider == "" || r == nil || !r.IsQuota {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.states[provider]
	if st == nil {
		st = &ccQuotaState{}
		t.states[provider] = st
	}
	st.Window = r.Window
	st.Reset = r.Reset
	st.Model = r.Model
	st.Code = r.Code
	st.ShouldRetry = r.ShouldRetry
	st.LastSeen = now
	st.Count++
	st.Message = r.Message
}

// Get returns a copy of the key's latest quota state.
func (t *ccQuotaTracker) Get(provider string) (ccQuotaState, bool) {
	if t == nil {
		return ccQuotaState{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	st, ok := t.states[provider]
	if !ok {
		return ccQuotaState{}, false
	}
	return *st, true
}

// WindowActive reports whether the key has a quota window that is exhausted and
// not yet reset at now. A per-model refusal (Model set) only demotes that same
// model; an account-level refusal (Model empty) demotes every model on the key.
// An unknown reset (Reset zero) is never "active" — the key is not demoted on a
// guess, it stays in rotation.
func (t *ccQuotaTracker) WindowActive(provider, model string, now time.Time) bool {
	st, ok := t.Get(provider)
	if !ok {
		return false
	}
	if st.Reset.IsZero() || !st.Reset.After(now) {
		return false
	}
	if st.Model != "" && model != "" && st.Model != model {
		return false
	}
	return true
}

// Snapshot returns the current state of every tracked key, sorted by provider,
// for the admin/visibility surface.
func (t *ccQuotaTracker) Snapshot(now time.Time) []ccQuotaView {
	if t == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]ccQuotaView, 0, len(t.states))
	for provider, st := range t.states {
		v := ccQuotaView{
			Provider:    provider,
			Window:      string(st.Window),
			Model:       st.Model,
			Code:        st.Code,
			ShouldRetry: st.ShouldRetry,
			LastSeen:    st.LastSeen,
			Count:       st.Count,
			Message:     st.Message,
			Active:      !st.Reset.IsZero() && st.Reset.After(now),
		}
		if !st.Reset.IsZero() {
			r := st.Reset
			v.Reset = &r
			if d := int64(st.Reset.Sub(now).Seconds()); d > 0 {
				v.ResetInSec = d
			}
		}
		out = append(out, v)
	}
	// Sort by provider for a stable payload.
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j-1].Provider > out[j].Provider; j-- {
			out[j-1], out[j] = out[j], out[j-1]
		}
	}
	return out
}

// Clear drops all tracked quota state (admin reset).
func (t *ccQuotaTracker) Clear() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.states = make(map[string]*ccQuotaState)
	t.mu.Unlock()
}

// ── refusal parsing ────────────────────────────────────────────────────────

// ccQuotaResetRe matches an ISO-8601 reset instant in a human message, e.g.
// "Your quota resets at 2026-09-17T00:00:00.000Z." Free-model daily caps carry
// the reset only in the message text, with no rateLimit object.
var ccQuotaResetRe = regexp.MustCompile(`resets? at ([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}:?[0-9]{2})?)`)

// parseCCQuotaRefusal interprets an upstream Command Code error response. It
// returns a refusal with IsQuota=true when the status/body/code is a quota or
// credit exhaustion, and IsQuota=false otherwise (the caller ignores it). headers
// may be nil (the streaming path only has the ProviderError); Retry-After is
// used solely as a reset fallback when the body carries no absolute instant.
func parseCCQuotaRefusal(status int, body []byte, headers http.Header, now time.Time) *ccQuotaRefusal {
	if now.IsZero() {
		now = time.Now()
	}
	r := &ccQuotaRefusal{ShouldRetry: true}

	var envelope struct {
		Error struct {
			Message   string       `json:"message"`
			Type      string       `json:"type"`
			Code      string       `json:"code"`
			RateLimit *ccRateLimit `json:"rateLimit"`
		} `json:"error"`
		Message   string       `json:"message"`
		RateLimit *ccRateLimit `json:"rateLimit"`
	}
	// Cyberine notes some bodies put rateLimit at the top level; accept both the
	// error.rateLimit and the top-level rateLimit placements.
	_ = json.Unmarshal(body, &envelope)

	msg := envelope.Error.Message
	if msg == "" {
		msg = envelope.Message
	}
	code := envelope.Error.Code
	rl := envelope.Error.RateLimit
	if rl == nil {
		rl = envelope.RateLimit
	}

	// x-should-retry: false is the monthly-exhaustion signal (fixed 2026-12-07).
	shouldRetry := true
	if headers != nil {
		if v := strings.TrimSpace(headers.Get("x-should-retry")); v != "" {
			shouldRetry = strings.ToLower(v) != "false"
		}
	}

	// Decide whether this is a quota event at all.
	isQuota := status == http.StatusTooManyRequests ||
		status == http.StatusPaymentRequired ||
		code == "RATE_LIMITED" || code == "insufficient_quota" ||
		isQuotaRefusal(status, string(body))
	r.IsQuota = isQuota
	if !isQuota {
		return r
	}

	r.Code = code
	r.Message = msg
	r.Model = rlModel(rl)

	// Window: prefer the structured rateLimit.window, else infer from the code
	// and the human message.
	if w := ccNormalizeWindow(rlWindow(rl)); w != "" {
		r.Window = w
	} else if code == "insufficient_quota" {
		r.Window = ccWindowMonthly
	} else {
		r.Window = ccInferWindowFromMessage(msg)
	}

	// Reset: rateLimit.reset (epoch seconds; defensive against millis), else an
	// ISO instant in the message, else Retry-After from now.
	if ts := rlReset(rl); !ts.IsZero() {
		r.Reset = ts
	} else if m := ccQuotaResetRe.FindStringSubmatch(msg); m != nil {
		if t, err := parseCCISO(m[1]); err == nil {
			r.Reset = t
		}
	}
	if r.Reset.IsZero() && headers != nil {
		if ra := parseRetryAfterValue(headers.Get("Retry-After")); ra > 0 {
			r.Reset = now.Add(ra)
		}
	}

	// Monthly exhaustion is not worth an immediate retry; the window resets only
	// at the start of the next billing cycle.
	if code == "insufficient_quota" {
		shouldRetry = false
	}
	r.ShouldRetry = shouldRetry
	return r
}

// ccRateLimit is the structured quota object Command Code attaches to a 429.
type ccRateLimit struct {
	Window string `json:"window"`
	Reset  int64  `json:"reset"`
	Model  string `json:"model"`
}

func rlWindow(rl *ccRateLimit) string {
	if rl == nil {
		return ""
	}
	return rl.Window
}

func rlModel(rl *ccRateLimit) string {
	if rl == nil {
		return ""
	}
	return rl.Model
}

// rlReset converts the epoch-seconds reset into a time. The CLI multiplies the
// value by 1000, confirming it is seconds; a value large enough to be millis is
// treated defensively as millis so a future API change cannot yield year-50000.
func rlReset(rl *ccRateLimit) time.Time {
	if rl == nil || rl.Reset <= 0 {
		return time.Time{}
	}
	if rl.Reset > 1_0000_0000_000 { // > ~2001 in seconds; treat as millis
		return time.UnixMilli(rl.Reset).UTC()
	}
	return time.Unix(rl.Reset, 0).UTC()
}

func ccNormalizeWindow(raw string) ccQuotaWindow {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "fivehour", "5hour", "5-hour", "5_hour", "five_hour", "300min":
		return ccWindowFiveHour
	case "daily", "day", "24hour", "24-hour":
		return ccWindowDaily
	case "weekly", "week", "7day", "7-day", "sevenDay":
		return ccWindowWeekly
	case "monthly", "month", "cycle":
		return ccWindowMonthly
	}
	return ""
}

// ccInferWindowFromMessage maps the human refusal text onto a window when the
// structured object is absent (free-model daily caps, monthly exhaustion).
func ccInferWindowFromMessage(msg string) ccQuotaWindow {
	m := strings.ToLower(msg)
	switch {
	case strings.Contains(m, "5-hour"), strings.Contains(m, "5 hour"), strings.Contains(m, "five-hour"), strings.Contains(m, "five hour"):
		return ccWindowFiveHour
	case strings.Contains(m, "weekly"), strings.Contains(m, "week"), strings.Contains(m, "7-day"), strings.Contains(m, "7 day"):
		return ccWindowWeekly
	case strings.Contains(m, "monthly"), strings.Contains(m, "month"), strings.Contains(m, "billing cycle"), strings.Contains(m, "cycle"):
		return ccWindowMonthly
	case strings.Contains(m, "daily"), strings.Contains(m, "today"), strings.Contains(m, "for the day"), strings.Contains(m, "24-hour"), strings.Contains(m, "24 hour"):
		return ccWindowDaily
	}
	return ""
}

// parseCCISO parses an ISO-8601 instant, tolerating a fractional-seconds form
// that time.RFC3339 alone rejects on some inputs.
func parseCCISO(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	return time.Parse("2006-01-02T15:04:05.999999999Z07:00", s)
}

// parseRetryAfterValue reuses the gateway's Retry-After parsing (delta-seconds
// or HTTP-date) but is local so the quota parser does not depend on router
// internals; it clamps to a sane positive duration.
func parseRetryAfterValue(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if n, err := strconv.Atoi(v); err == nil {
		if n < 0 {
			return 0
		}
		return time.Duration(n) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}
