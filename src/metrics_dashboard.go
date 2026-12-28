package main

import "time"

// latencyPercentiles holds the p50, p95, and p99 attempt latencies for one
// endpoint over a dashboard window. They are computed from the cumulative
// attempt latency histogram (the same buckets the Prometheus endpoint
// exports) by linear interpolation between bucket boundaries.
//
// Why these three and not more? p50 is what most requests experience — the
// "typical" answer. p95 is what the slow 5% look like, which is where a
// chain starts to feel slow to a user. p99 is the tail, where a timeout or
// a retry shows up. Together they let an operator tell "the endpoint is
// consistently slow" (high p50) from "it's usually fine but occasionally
// hiccups" (low p50, high p99) — the two diagnoses call for different
// fixes, and a single average latency cannot distinguish them.
type latencyPercentiles struct {
	P50 float64 `json:"p50_ms"`
	P95 float64 `json:"p95_ms"`
	P99 float64 `json:"p99_ms"`
}

// dashboardEndpointAgg is the summed telemetry for one endpoint over a time
// window, as computed by DashboardQuery. It is what the dashboard renders:
// the raw endpoint string, its attempt count, failure count, total latency,
// total completion tokens, the ticks in which it was active, the latency
// histogram buckets, and the window it was summed over.
//
// ActiveTicks is the denominator the speed leaderboard divides by, and it is
// not the window: each populated ring row is one active minute. It is carried on the
// aggregate rather than recomputed by the handler so the three leaderboards
// cannot disagree about how long each endpoint was busy.
//
// LatencyHist is the cumulative histogram for this endpoint over the window.
// It is carried on the aggregate (rather than recomputed by the handler from
// LatencyNS) because the histogram is what the percentile computation needs:
// the sum alone cannot tell p50 from p99, and the two must be derived from
// the same buckets the Prometheus endpoint exports so the dashboard and
// /metrics always agree.
type dashboardEndpointAgg struct {
	Endpoint    string             `json:"endpoint"`
	Attempts    int64              `json:"attempts"`
	Failures    int64              `json:"failures"`
	LatencyNS   int64              `json:"latency_ns"`
	Tokens      int64              `json:"tokens"`
	ActiveTicks int64              `json:"active_ticks"`
	LatencyHist []int64            `json:"-"`
	Window      string             `json:"window"`
	Percentiles latencyPercentiles `json:"latency_percentiles,omitempty"`
}

// dashboardLeaderboardEntry is one row of a leaderboard, carrying the
// endpoint, its aggregate, and a derived rate. The rate is computed by the
// query (tokens/s for speed, requests/s for volume, failure rate for errors)
// rather than by the renderer, so the number is consistent across the three
// leaderboards and cannot be recomputed differently by the UI.
type dashboardLeaderboardEntry struct {
	Endpoint    string             `json:"endpoint"`
	Attempts    int64              `json:"attempts"`
	Failures    int64              `json:"failures"`
	LatencyNS   int64              `json:"latency_ns"`
	Tokens      int64              `json:"tokens"`
	Rate        float64            `json:"rate"`
	Percentiles latencyPercentiles `json:"latency_percentiles,omitempty"`
}

// dashboardChainStatus is one logical model's chain as seen by the dashboard:
// the chain's configured endpoints, how many of them are currently eligible,
// and the total chain length.
type dashboardChainStatus struct {
	Model       string                  `json:"model"`
	Total       int                     `json:"total"`
	Operational int                     `json:"operational"`
	Endpoints   []dashboardEndpointInfo `json:"endpoints"`
}

// dashboardEndpointInfo is one endpoint within a chain's status view.
//
// LastError is the router's last recorded error text for the endpoint, carried
// through the eligibility callback so the page can say WHY an endpoint is
// ranked lower. Priority routing never gates a chain member, so a non-empty
// LastError is a ranking signal, not an outage.
//
// Cooldown and CooldownUntil stay for the callback's shape: nothing is
// time-parked, so they are always false and nil.
//
// Priority carries the live routing score with its breakdown (intelligence,
// observed t/s, the success rate and the host penalty), so the card can show
// the arithmetic that ranked this endpoint instead of only the outcome.
// Rank is the endpoint's 1-based position in the chain's live ranking.
type dashboardEndpointInfo struct {
	Endpoint      string                  `json:"endpoint"`
	Eligible      bool                    `json:"eligible"`
	Cooldown      bool                    `json:"cooldown"`
	CooldownUntil *time.Time              `json:"cooldown_until,omitempty"`
	LastError     string                  `json:"last_error"`
	ErrorCount    int                     `json:"error_count"`
	Priority      *EndpointScoreBreakdown `json:"priority,omitempty"`
	Rank          int                     `json:"rank"`
}

// dashboardInflightEndpoint is one upstream endpoint within an
// inflight model, with the number of sessions it is generating
// tokens for right now.
type dashboardInflightEndpoint struct {
	Endpoint string `json:"endpoint"`
	Sessions int    `json:"sessions"`
}

// dashboardInflightSession is one live session being served by a
// model: its identifier, the endpoint currently generating for
// it, when it started, and how long it has been alive. The
// inflight panel groups sessions by model for the headline count,
// and expands a group into these rows so an operator can see each
// conversation's lifetime instead of only the aggregate.
type dashboardInflightSession struct {
	ID              string    `json:"id"`
	Session         string    `json:"session"`
	SessionID       string    `json:"session_id"`
	Endpoint        string    `json:"endpoint"`
	Since           time.Time `json:"since"`
	LastUsed        time.Time `json:"last_used"`
	Lifetime        float64   `json:"lifetime"`
	LifetimeSeconds float64   `json:"lifetime_seconds"`
	Age             float64   `json:"age"`
	AgeSeconds      float64   `json:"age_seconds"`
	Duration        float64   `json:"duration"`
	DurationSeconds float64   `json:"duration_seconds"`
	First30Tokens   string    `json:"first_30_tokens,omitempty"`
	Last30Tokens    string    `json:"last_30_tokens,omitempty"`
	Tags            []string  `json:"tags,omitempty"`
}

// dashboardInflightModel is a logical model with sessions
// currently being served: how many sessions, which endpoints
// are serving them, when the oldest of those sessions
// started, and the cumulative lifetime of those sessions.
// It is live state read straight from the request
// path, not from the ring: the ring records history in
// one-minute ticks, and a panel answering "what is happening
// now" from minute-old ticks is a panel that lies by up to
// a minute.
//
// CumulativeLifetimeSeconds is the sum of the ages of the live
// sessions, not the age of the oldest one. Two conversations
// that started an hour and two hours ago contribute three hours,
// which is the amount of session time the model is holding. Since
// is the oldest start; the two fields are deliberately separate
// because a single age cannot express both "when did this work
// begin" and "how much live session time is there".
type dashboardInflightModel struct {
	Model     string                      `json:"model"`
	Sessions  int                         `json:"sessions"`
	Endpoints []dashboardInflightEndpoint `json:"endpoints"`
	Since     time.Time                   `json:"since"`
	// CumulativeLifetimeSeconds is the total age of every live
	// session for this model, in seconds. It is a float so a
	// session younger than a second still contributes its real
	// age; rounding to whole seconds here would make a panel that
	// refreshes every 30s understate fresh sessions.
	CumulativeLifetimeSeconds float64 `json:"cumulative_lifetime_seconds"`
	// Per-session rows for expanding a model group in the panel.
	// Several JSON keys are emitted for the same slice so the
	// dashboard and any client can find them under the name it
	// expects; they are all the same data.
	SessionsDetail    []dashboardInflightSession `json:"sessions_detail"`
	SessionDetails    []dashboardInflightSession `json:"session_details"`
	SessionsList      []dashboardInflightSession `json:"sessions_list"`
	SessionList       []dashboardInflightSession `json:"session_list"`
	SessionsExpanded  []dashboardInflightSession `json:"sessions_expanded"`
	SessionsBreakdown []dashboardInflightSession `json:"sessions_breakdown"`
	SessionIDs        []string                   `json:"session_ids"`
	SessionLifetimes  []float64                  `json:"session_lifetimes"`
	Detail            []dashboardInflightSession `json:"detail"`
	Details           []dashboardInflightSession `json:"details"`
	SessionRows       []dashboardInflightSession `json:"session_rows"`
	Rows              []dashboardInflightSession `json:"rows"`
	Members           []dashboardInflightSession `json:"members"`
	Items             []dashboardInflightSession `json:"items"`
	IDs               []string                   `json:"ids"`
	Lifetimes         []float64                  `json:"lifetimes"`
	Ages              []float64                  `json:"ages"`
}

// dashboardResponse is the complete dashboard payload, returned by
// /admin/dashboard/data. It bundles the five sections the dashboard renders
// (chains, inflight, speed, volume, failures) so a single request populates the page.
//
// Now carries the gateway's wall clock so the page can render timestamps
// against the clock that produced them. The client's clock may be skewed, and
// a row rendered from it would disagree with every other row.
type dashboardResponse struct {
	Chains   []dashboardChainStatus      `json:"chains"`
	Speed    []dashboardLeaderboardEntry `json:"speed"`
	Volume   []dashboardLeaderboardEntry `json:"volume"`
	Failures []dashboardLeaderboardEntry `json:"failures"`
	Tokens   []dashboardLeaderboardEntry `json:"tokens"`
	Latency  []dashboardLeaderboardEntry `json:"latency"`
	// Inflight is the live set: models with sessions being
	// served right now, and how many sessions each is
	// generating tokens for.
	Inflight  []dashboardInflightModel `json:"inflight"`
	Window    string                   `json:"window"`
	Now       time.Time                `json:"now"`
	Generated time.Time                `json:"generated"`
	// Errors is the raw endpoint-error-count map keyed by
	// <provider>:<model>. It is the raw state, not the rendered chain view:
	// the dashboard's Errors card is the operator surface for clearing it, and
	// a card that could clear state would have to import the whole payload
	// anyway. Without it the operator has no way to see the ranking penalties
	// the chains card only summarises, and no way to clear them without
	// restarting the daemon.
	Errors map[string]CooldownEntry `json:"errors"`
	// ProxySources carries per-source proxy failure rates for the dashboard.
	ProxySources []ProxySourceStat `json:"proxy_sources"`
	// Tor carries the Tor-backed proxy pool state for the dashboard: whether
	// Tor mode is on, how many instances are configured and ready, and each
	// instance's bootstrap state (ready, still bootstrapping, unreachable).
	Tor TorStatus `json:"tor"`
	// SqliteStats carries a read-only snapshot of every table in the state
	// database (priorities/TPS, sticky sessions, meta) plus its path and
	// on-disk size. Surfaced so the dashboard can render the persisted state
	// without the operator opening cooldowns.db by hand.
	SqliteStats map[string]interface{} `json:"sqlite_stats"`
	// ConfigUpdatedAt is the modification time of the config file the
	// gateway loaded, so the dashboard can show when the chains were
	// last changed.
	ConfigUpdatedAt time.Time `json:"config_updated_at"`
	// IsProxy indicates whether this is the airouter-proxy (standalone
	// provider proxy) rather than the full airouter gateway. The dashboard
	// uses this to adjust its title.
	IsProxy bool `json:"is_proxy"`
}

// dashboardWindowSeconds maps a dashboard window name onto the number of
// seconds it covers. Unknown windows map to 0, which the handler treats as a
// 400 rather than silently defaulting — a window the dashboard does not
// advertise is a client error, not a quiet substitution.
func dashboardWindowSeconds(w dashboardWindow) int {
	switch w {
	case dashboardWindow1d:
		return 24 * 60 * 60
	case dashboardWindow7d:
		return 7 * 24 * 60 * 60
	case dashboardWindow30d:
		return 30 * 24 * 60 * 60
	default:
		return 0
	}
}

// dashboardWindowFor parses a query parameter into a dashboard window,
// rejecting anything the dashboard does not advertise.
func dashboardWindowFor(raw string) (dashboardWindow, bool) {
	switch dashboardWindow(raw) {
	case dashboardWindow1d, dashboardWindow7d, dashboardWindow30d:
		return dashboardWindow(raw), true
	default:
		return "", false
	}
}
