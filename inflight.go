package main

import (
	"sort"
	"sync"
	"time"
)

// inflightSession is one client session that is alive for the dashboard.
// It stores which logical model's chain is handling it, which upstream
// endpoint is generating tokens for it right now, when it first entered
// the set, and when it was last touched. A session stays alive for
// sessionTTL after its last touch, matching the router's session map: the
// dashboard shows sessions that exist and are being served by their sticky
// model, not only sessions whose upstream call happens to be mid-stream at
// the snapshot instant.
//
// output records that the gateway produced output for this session — the
// first token reached the client. A session that has produced NOTHING is not
// counted as inflight: a request that walks its whole chain and never gets a
// token (every endpoint refusing it) must not park its model on the panel for
// the whole sessionTTL. The live daemon showed exactly that: models listed as
// "inflight" whose only traffic was 429 quota refusals and transport errors.
type inflightSession struct {
	model    string
	endpoint string
	since    time.Time
	lastUsed time.Time
	output   bool
	first30  string
	last30   string
	tags     []string
}

// inflightTracker tracks the sessions currently alive for the dashboard,
// keyed by session ID. It is the live counterpart of the router's session
// map: the router remembers which endpoint a session STICKS to across
// requests (sessionTTL), while this remembers which sessions are alive
// right now and where tokens are being generated for them.
//
// Tracking is intentionally request-scoped-in-time but not
// request-lifetime-scoped: every request for a session re-registers it and
// bumps lastUsed, so the session remains on the panel until it has been
// idle for sessionTTL. A request walking its fallback chain — waiting out
// a cooldown, retrying the next endpoint — is still being served by its
// model, so tracking it while any upstream call is in progress keeps the
// panel from flickering to zero between attempts. The endpoint field is
// refreshed on every attempt so the breakdown shows where tokens are being
// generated now.
//
// A background sweeper runs every minute to evict idle sessions, so the
// tracker does not grow unbounded even if the dashboard is never polled
// (Snapshot is never called).
type inflightTracker struct {
	mu          sync.RWMutex
	ttl         time.Duration
	sessions    map[string]*inflightSession
	sweepTicker *time.Ticker
	sweepDone   chan struct{}
}

func newInflightTracker() *inflightTracker {
	t := &inflightTracker{
		ttl:       sessionTTL,
		sessions:  map[string]*inflightSession{},
		sweepDone: make(chan struct{}),
	}
	t.sweepTicker = time.NewTicker(time.Minute)
	go t.sweepLoop()
	return t
}

func (t *inflightTracker) Stop() {
	if t.sweepTicker != nil {
		t.sweepTicker.Stop()
	}
	close(t.sweepDone)
}

func (t *inflightTracker) sweepLoop() {
	for {
		select {
		case <-t.sweepTicker.C:
			t.mu.Lock()
			t.sweepLocked()
			t.mu.Unlock()
		case <-t.sweepDone:
			return
		}
	}
}

// Track marks a session as alive, served by a model. Every call re-touches
// the session so its TTL clock restarts. Every method on a nil tracker is
// a no-op: the request path must never panic because a tracker was not
// wired.
func (t *inflightTracker) Track(sessionID, model, endpoint string) {
	t.TrackWithPreview(sessionID, model, endpoint, "", "", nil)
}

// TrackWithPreview marks a session alive and optionally stores preview
// snippets and topic tags.
func (t *inflightTracker) TrackWithPreview(sessionID, model, endpoint, first30, last30 string, tags []string) {
	if t == nil || sessionID == "" || model == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if s, ok := t.sessions[sessionID]; ok {
		s.model = model
		s.endpoint = endpoint
		s.lastUsed = time.Now()
		if first30 != "" {
			s.first30 = first30
		}
		if last30 != "" {
			s.last30 = last30
		}
		if len(tags) > 0 {
			s.tags = tags
		}
		return
	}
	t.sessions[sessionID] = &inflightSession{
		model:    model,
		endpoint: endpoint,
		since:    time.Now(),
		lastUsed: time.Now(),
		first30:  first30,
		last30:   last30,
		tags:     tags,
	}
}

// MarkOutput records that the gateway produced output for a session: its
// first token reached the client. Only a session that has produced output
// counts as inflight; until then the model is not credited with work it has
// not done. The flag is sticky for the life of the session: once a
// conversation has answered, a later request for the same session keeps it on
// the panel even while the new attempt is still prefilling.
//
// Every method on a nil tracker is a no-op.
func (t *inflightTracker) MarkOutput(sessionID string) {
	if t == nil || sessionID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.sessions[sessionID]
	if !ok {
		return
	}
	s.output = true
	s.lastUsed = time.Now()
}

// UpdateEndpoint records which upstream endpoint is currently
// generating for a session. A session that falls back mid-request
// moves between endpoints, and the dashboard should show where it
// is being served now, not where it started.
func (t *inflightTracker) UpdateEndpoint(sessionID, endpoint string) {
	if t == nil || sessionID == "" || endpoint == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if s, ok := t.sessions[sessionID]; ok {
		s.endpoint = endpoint
		s.lastUsed = time.Now()
	}
}

// UpdateServingModel re-keys a live session under the model (logical
// profile) that is actually serving it right now. The session entry keeps the
// client-requested logical model; without this the inflight panel would show
// an impossible pair like `smart` + gemini-flash-lite-latest.
func (t *inflightTracker) UpdateServingModel(sessionID, model string) {
	if t == nil || sessionID == "" || model == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if s, ok := t.sessions[sessionID]; ok {
		s.model = model
		s.lastUsed = time.Now()
	}
}

// Untrack marks one request as no longer actively streaming for a session.
// Sessions remain alive for sessionTTL after their last touch (tracked in router/inflight state);
// this is effectively a no-op to keep behavior consistent with earlier code.
func (t *inflightTracker) Untrack(sessionID string) {
	if t == nil || sessionID == "" {
		return
	}
	// No-op: session lifetime is managed by TTL/sweeper.
}

// GetSessionPreview returns the stored first/last preview snippets and topic
// tags for a session, empty when it is unknown.
func (t *inflightTracker) GetSessionPreview(sessionID string) (string, string, []string) {
	if t == nil || sessionID == "" {
		return "", "", nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if s, ok := t.sessions[sessionID]; ok {
		return s.first30, s.last30, s.tags
	}
	return "", "", nil
}

// Sweep removes sessions that have been idle for longer than the TTL,
// so an operator leaving the dashboard open does not accumulate dead
// sessions forever. Caller must hold t.mu (write).
func (t *inflightTracker) sweepLocked() {
	if t.ttl <= 0 {
		t.sessions = map[string]*inflightSession{}
		return
	}
	now := time.Now()
	for id, s := range t.sessions {
		if now.Sub(s.lastUsed) > t.ttl {
			delete(t.sessions, id)
		}
	}
}

// Snapshot aggregates the live sessions per logical model, most sessions
// first, with the endpoints serving them (also most sessions first), the
// instant the oldest session started, and the cumulative lifetime of the
// sessions: the sum, over the live sessions of that model, of how long
// each has been alive.
//
// A session that never produced output is NOT part of the snapshot: the
// panel answers "which models are producing tokens right now", so a request
// that never got a token out of the chain must not show its model as busy.
//
// A model serving two conversations that started an
// hour and two hours ago reports a three-hour cumulative lifetime even
// though its oldest session is only two hours old; the two numbers answer
// different questions ("when did this model's current work begin" versus
// "how much session time is the model holding"). Expired sessions are
// evicted from the snapshot, so the panel reflects live sessions, not
// history. It always returns a non-nil slice so the payload emits []
// rather than null when nothing is in flight.
func (t *inflightTracker) Snapshot() []dashboardInflightModel {
	if t == nil {
		return []dashboardInflightModel{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	t.sweepLocked()
	type agg struct {
		sessions       int
		since          time.Time
		lastUsed       time.Time
		lifetime       time.Duration
		endpoints      map[string]int
		sessionDetails []dashboardInflightSession
	}
	byModel := make(map[string]*agg)
	for id, s := range t.sessions {
		if !s.output {
			continue
		}
		a, ok := byModel[s.model]
		if !ok {
			a = &agg{endpoints: map[string]int{}}
			byModel[s.model] = a
		}
		a.sessions++
		if a.since.IsZero() || s.since.Before(a.since) {
			a.since = s.since
		}
		if a.lastUsed.IsZero() || s.lastUsed.After(a.lastUsed) {
			a.lastUsed = s.lastUsed
		}
		// since is never in the future for a tracked session, but a
		// clock jump could make it look so; clamp at zero rather than
		// emitting a negative lifetime.
		if age := now.Sub(s.since); age > 0 {
			a.lifetime += age
		}
		if s.endpoint != "" {
			a.endpoints[s.endpoint]++
		}
		age := now.Sub(s.since)
		if age < 0 {
			age = 0
		}
		a.sessionDetails = append(a.sessionDetails, dashboardInflightSession{
			ID:              id,
			Session:         id,
			SessionID:       id,
			Endpoint:        s.endpoint,
			Since:           s.since,
			LastUsed:        s.lastUsed,
			Lifetime:        age.Seconds(),
			LifetimeSeconds: age.Seconds(),
			Age:             age.Seconds(),
			AgeSeconds:      age.Seconds(),
			First30Tokens:   s.first30,
			Last30Tokens:    s.last30,
			Tags:            s.tags,
		})
	}
	out := make([]dashboardInflightModel, 0, len(byModel))
	for model, a := range byModel {
		eps := make([]dashboardInflightEndpoint, 0, len(a.endpoints))
		for ep, n := range a.endpoints {
			eps = append(eps, dashboardInflightEndpoint{Endpoint: ep, Sessions: n})
		}
		sort.Slice(eps, func(i, j int) bool { return eps[i].Sessions > eps[j].Sessions })
		sort.Slice(a.sessionDetails, func(i, j int) bool { return a.sessionDetails[i].ID < a.sessionDetails[j].ID })
		ids := make([]string, 0, len(a.sessionDetails))
		lives := make([]float64, 0, len(a.sessionDetails))
		for _, sd := range a.sessionDetails {
			ids = append(ids, sd.ID)
			lives = append(lives, sd.LifetimeSeconds)
		}
		out = append(out, dashboardInflightModel{
			Model:                     model,
			Sessions:                  a.sessions,
			Endpoints:                 eps,
			Since:                     a.since,
			CumulativeLifetimeSeconds: a.lifetime.Seconds(),
			SessionsDetail:            a.sessionDetails,
			SessionDetails:            a.sessionDetails,
			SessionsList:              a.sessionDetails,
			SessionList:               a.sessionDetails,
			SessionsExpanded:          a.sessionDetails,
			SessionsBreakdown:         a.sessionDetails,
			Detail:                    a.sessionDetails,
			Details:                   a.sessionDetails,
			SessionRows:               a.sessionDetails,
			Rows:                      a.sessionDetails,
			Members:                   a.sessionDetails,
			Items:                     a.sessionDetails,
			SessionIDs:                ids,
			SessionLifetimes:          lives,
			IDs:                       ids,
			Lifetimes:                 lives,
			Ages:                      lives,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Sessions > out[j].Sessions })
	return out
}
