package main

import (
	"sort"
	"strings"
	"time"
)

// DashboardQuery sums the attempt ring over the given window and returns the
// per-endpoint aggregates. It is the single source the three leaderboards are
// derived from, so they cannot disagree about what happened in the window.
//
// The window is inclusive of the current, still-filling tick: a leaderboard
// that silently omitted the last minute would under-report every endpoint
// whenever traffic was ongoing, and the omission would be largest exactly
// when the numbers mattered.
//
// The ring is read under the write lock because the ticker advances it by
// writing to the next slot while holding the same lock. A read lock would
// race with that write: the query could observe a half-advanced ring where
// the current tick is nil but the previous one has not been cleared, or
// vice versa, and the sums would be off by one tick's worth of data. The lock
// is held only long enough to copy the current tick (the only one still being
// mutated) and to capture pointers to the completed ticks; aggregation then
// runs outside the lock so a dashboard scrape cannot stall the request path.
//
// The latency histogram is summed across ticks alongside the counters, and
// the p50/p95/p99 percentiles are computed from the cumulative distribution
// by percentileFromHistogram. They are carried on the aggregate so the
// dashboard can render "typical latency" and "tail latency" without the
// handler having to re-derive them, and so the three leaderboards cannot
// disagree about what a percentile means.
func (m *Metrics) DashboardQuery(w dashboardWindow) []dashboardEndpointAgg {
	seconds := dashboardWindowSeconds(w)
	if seconds <= 0 {
		return nil
	}

	ticks := seconds / dashboardTickSeconds
	if ticks <= 0 {
		ticks = 1
	}
	if ticks > dashboardRingLen {
		ticks = dashboardRingLen
	}

	// Snapshot the ring under a brief lock, then aggregate OUTSIDE the lock
	// so a dashboard scrape cannot stall behind (or stall) the ticker and
	// other writers. Completed ticks are never mutated after the ring advances
	// past them, so their pointers can be read outside the lock. The CURRENT
	// tick is still receiving observations, so it must be deep-copied under
	// the lock; sharing it would race the request path's map writes.
	m.mu.Lock()
	now := m.attemptRingNow
	snap := make([]*attemptTick, ticks)
	for i := 0; i < ticks; i++ {
		idx := (now - i + dashboardRingLen) % dashboardRingLen
		snap[i] = m.attemptRing[idx]
	}
	if snap[0] != nil {
		snap[0] = snap[0].clone()
	}
	m.mu.Unlock()

	agg := make(map[labelKey]*dashboardEndpointAgg)
	endpoints := make(map[labelKey]string)

	for i := 0; i < ticks; i++ {
		t := snap[i]
		if t == nil {
			continue
		}
		for k, v := range t.attempts {
			a := agg[k]
			if a == nil {
				a = &dashboardEndpointAgg{}
				agg[k] = a
			}
			a.Attempts += v
		}
		for k, v := range t.failures {
			a := agg[k]
			if a == nil {
				a = &dashboardEndpointAgg{}
				agg[k] = a
			}
			a.Failures += v
		}
		for k, v := range t.latencyNS {
			a := agg[k]
			if a == nil {
				a = &dashboardEndpointAgg{}
				agg[k] = a
			}
			a.LatencyNS += v
		}
		for k, v := range t.tokens {
			a := agg[k]
			if a == nil {
				a = &dashboardEndpointAgg{}
				agg[k] = a
			}
			a.Tokens += v
		}
		for k, v := range t.activeTicks {
			a := agg[k]
			if a == nil {
				a = &dashboardEndpointAgg{}
				agg[k] = a
			}
			a.ActiveTicks += v
		}
		for k, v := range t.hist {
			a := agg[k]
			if a == nil {
				a = &dashboardEndpointAgg{}
				agg[k] = a
			}
			if a.LatencyHist == nil {
				a.LatencyHist = make([]int64, len(v))
			}
			for i := range v {
				a.LatencyHist[i] += v[i]
			}
		}
		for k, ep := range t.endpoints {
			if _, exists := endpoints[k]; !exists {
				endpoints[k] = ep
			}
		}
	}

	out := make([]dashboardEndpointAgg, 0, len(agg))
	for k, a := range agg {
		a.Endpoint = endpoints[k]
		if a.Endpoint == "" {
			a.Endpoint = string(k)
		}
		a.Window = string(w)
		// Compute percentiles from the cumulative histogram. If the slice is
		// nil (no observations in the window) the function returns zero
		// values, and the omitempty tag suppresses them in the JSON — which
		// is the right answer: an endpoint with no attempts has no latency
		// distribution to show.
		if len(a.LatencyHist) > 0 {
			a.Percentiles = percentileFromHistogram(a.LatencyHist, m.attemptLatencyBounds)
		}
		out = append(out, *a)
	}
	return out
}

// endpointGroupKey returns the model-level identity of a leaderboard row,
// merging the per-API-key virtual endpoints one provider expands to. The
// router turns a provider with N keys into endpoint keys
// "provider:model", "provider:model:1", ..., "provider:model:N-1" (see
// ModelEndpoint.Key); the leaderboards collapse those back into one row per
// model.
//
// The key index is a trailing ":<digits>" on the MODEL part (after the first
// colon). A model name that itself carries a colon suffix — ":free", ":7b",
// ":key-2" — is not pure trailing digits and is preserved, matching the
// boardEndpointLabel/splitEndpointKey parsing in the dashboard JS. A label
// with no provider colon, or no numeric index suffix, is returned unchanged.
func endpointGroupKey(endpoint string) string {
	first := strings.IndexByte(endpoint, ':')
	if first < 0 {
		return endpoint
	}
	provider := endpoint[:first]
	model := endpoint[first+1:]
	if c := strings.LastIndexByte(model, ':'); c >= 0 {
		suffix := model[c+1:]
		if suffix != "" && isAllDigits(suffix) {
			model = model[:c]
		}
	}
	return provider + ":" + model
}

func isAllDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// collapseEndpointAggs merges per-key aggregate rows that belong to the same
// model (endpointGroupKey) into one row per model, so a multi-key provider
// shows a single leaderboard entry instead of one row per API key.
//
// Additive totals — attempts, failures, latency, tokens, busy ticks and the
// latency histogram — are SUMMED across the key group. The derived rates are
// then recomputed by the caller from those pooled sums, which is the
// traffic/busy-time-weighted average of the per-key rates (a naive
// unweighted mean would let an idle or low-traffic key dilute the result).
// Latency percentiles are recomputed from the pooled histogram, the combined
// distribution, rather than by averaging per-key percentiles. The merged
// Endpoint is the base "provider:model" key (index 0 form), even when only a
// higher index carried traffic in the window.
func collapseEndpointAggs(aggs []dashboardEndpointAgg, bounds []float64) []dashboardEndpointAgg {
	groups := make(map[string]*dashboardEndpointAgg)
	order := make([]string, 0, len(aggs))
	for _, a := range aggs {
		base := endpointGroupKey(a.Endpoint)
		g, ok := groups[base]
		if !ok {
			merged := a
			merged.Endpoint = base
			// Own copy of the histogram so summing later members never
			// mutates the aggregate DashboardQuery returned.
			merged.LatencyHist = append([]int64(nil), a.LatencyHist...)
			groups[base] = &merged
			order = append(order, base)
			continue
		}
		g.Attempts += a.Attempts
		g.Failures += a.Failures
		g.LatencyNS += a.LatencyNS
		g.Tokens += a.Tokens
		g.ActiveTicks += a.ActiveTicks
		if len(a.LatencyHist) > 0 {
			if len(g.LatencyHist) < len(a.LatencyHist) {
				g.LatencyHist = append(g.LatencyHist, make([]int64, len(a.LatencyHist)-len(g.LatencyHist))...)
			}
			for i, v := range a.LatencyHist {
				g.LatencyHist[i] += v
			}
		}
	}
	out := make([]dashboardEndpointAgg, 0, len(order))
	for _, base := range order {
		g := groups[base]
		if len(g.LatencyHist) > 0 {
			g.Percentiles = percentileFromHistogram(g.LatencyHist, bounds)
		} else {
			g.Percentiles = latencyPercentiles{}
		}
		out = append(out, *g)
	}
	return out
}

// ChainEndpointStatus is what the router reports about one chain member for
// the dashboard's chain card: whether the endpoint is eligible, why it was
// demoted, and the live priority score with the breakdown behind it.
//
// The router owns every field: the ring knows nothing about routing state, and
// recomputing the score here would let the card disagree with the ranking.
type ChainEndpointStatus struct {
	Eligible      bool
	Cooldown      bool
	LastError     string
	CooldownUntil time.Time
	ErrorCount    int
	// Score is the live priority score with its breakdown. It is nil when
	// no score is available (no callback), in which case the card shows no
	// score rather than a fabricated zero.
	Score *EndpointScoreBreakdown
}

// DashboardChainStatus reports, for each logical model in cfg, how many of its
// configured endpoints are currently eligible. Eligibility is computed by the
// caller (which owns the router) rather than here, because the ring knows
// nothing about routing state.
//
// The endpoints are returned in the chain's LIVE RANKING — descending priority
// score, with configured order as the tie-break — because that is the order the
// selector walks them in. A card that listed them in configured order would
// show an operator a chain that does not exist at request time.
//
// The callback returns a ChainEndpointStatus because "eligible" alone hides why
// an endpoint is ranked where it is. Priority routing never gates a chain
// member: a recorded error only demotes its live score, so the status carries
// the last error text, the consecutive count behind that demotion, the score
// itself and the breakdown of the sub-values that produced it.
//
// The chains come back in LogicalModels order (smart, work, fast, large), then
// any further profile sorted by name, so the card reads the same way on every
// scrape instead of reshuffling with the map iteration order.
func DashboardChainStatus(
	cfg *Config,
	status func(ep ModelEndpoint) ChainEndpointStatus,
) []dashboardChainStatus {
	if cfg == nil {
		return nil
	}
	out := make([]dashboardChainStatus, 0, len(cfg.Models))
	for _, model := range dashboardChainOrder(cfg) {
		mc := cfg.Models[model]
		cs := dashboardChainStatus{
			Model: model,
			Total: len(mc.Chain),
		}
		infos := make([]dashboardEndpointInfo, 0, len(mc.Chain))
		for _, ep := range mc.Chain {
			st := ChainEndpointStatus{}
			if status != nil {
				st = status(ep)
			}
			if st.Eligible {
				cs.Operational++
			}
			info := dashboardEndpointInfo{
				Endpoint:   ep.Key(),
				Eligible:   st.Eligible,
				Cooldown:   st.Cooldown,
				LastError:  st.LastError,
				ErrorCount: st.ErrorCount,
				Priority:   st.Score,
			}
			// Carry the expiry only when there is an active cooldown. A
			// zero time would serialize as 0001-01-01 and read as a real
			// (if nonsensical) cooldown, so omit it instead.
			if st.Cooldown && !st.CooldownUntil.IsZero() {
				until := st.CooldownUntil
				info.CooldownUntil = &until
			}
			infos = append(infos, info)
		}
		// Rank by the live score, stable: equal scores keep the configured
		// order, so the card shows exactly the order the selector walks.
		sort.SliceStable(infos, func(i, j int) bool {
			return endpointInfoScore(infos[i]) > endpointInfoScore(infos[j])
		})
		for i := range infos {
			infos[i].Rank = i + 1
		}
		cs.Endpoints = infos
		out = append(out, cs)
	}
	return out
}

// dashboardChainOrder lists the profile keys of cfg in the order the dashboard
// renders them: the four logical profiles (smart, work, fast, large) first, then
// any further profile in a config sorted by name. Map iteration alone would hand
// back a different order on every scrape, so an operator reading the chains card
// top-to-bottom would see the profiles reshuffle for no reason.
func dashboardChainOrder(cfg *Config) []string {
	names := make([]string, 0, len(cfg.Models))
	seen := make(map[string]bool, len(cfg.Models))
	for _, name := range LogicalModels {
		if _, ok := cfg.Models[name]; ok {
			names = append(names, name)
			seen[name] = true
		}
	}
	var extra []string
	for name := range cfg.Models {
		if !seen[name] {
			extra = append(extra, name)
		}
	}
	sort.Strings(extra)
	return append(names, extra...)
}

// endpointInfoScore returns the live score published for one chain member, or
// zero when the payload carries none.
func endpointInfoScore(info dashboardEndpointInfo) float64 {
	if info.Priority == nil {
		return 0
	}
	return info.Priority.Score
}

// clone returns a deep copy of a tick suitable for aggregation outside the
// metrics lock. The current ring tick is mutated in place by every recorded
// attempt, so the dashboard must never iterate it after releasing the lock;
// completed ticks are immutable, but cloning the current one is the only way
// to include the still-filling minute in the window without a race.
func (t *attemptTick) clone() *attemptTick {
	if t == nil {
		return nil
	}
	c := &attemptTick{
		attempts:    cloneInt64Map(t.attempts),
		failures:    cloneInt64Map(t.failures),
		latencyNS:   cloneInt64Map(t.latencyNS),
		tokens:      cloneInt64Map(t.tokens),
		activeTicks: cloneInt64Map(t.activeTicks),
		endpoints:   make(map[labelKey]string, len(t.endpoints)),
		start:       t.start,
	}
	for k, v := range t.endpoints {
		c.endpoints[k] = v
	}
	if t.hist != nil {
		c.hist = make(map[labelKey][]int64, len(t.hist))
		for k, v := range t.hist {
			cp := make([]int64, len(v))
			copy(cp, v)
			c.hist[k] = cp
		}
	}
	return c
}

func cloneInt64Map(src map[labelKey]int64) map[labelKey]int64 {
	if src == nil {
		return nil
	}
	dst := make(map[labelKey]int64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
