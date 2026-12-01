package main

import (
	"hash/fnv"
	"io"
	"log"
	"sort"
	"time"
)

// Routing is priority-scored instead of cooldown-gated. Every endpoint in a
// chain carries a live score
//
//	score = intelligence * tps / (1 + errors) * hostPenalty
//
// and selection always takes the best-scoring eligible endpoint. Failures only
// demote an endpoint within the ranking (a success restores it), so there is no
// window in which a chain member is unreachable and no 503 that a wait-and-retry
// loop used to produce.
const (
	// defaultTopK is how many top-ranked endpoints a brand-new session's
	// first pick is spread across. Randomizing inside a small elite tier
	// stops every client from stampeding the single best model at once.
	defaultTopK = 3
	minTopK     = 1
	maxTopK     = 16

	// maxErrorCount caps the error counter so an endpoint can be demoted
	// but never deleted from the ranking.
	maxErrorCount = 100

	// defaultTPS is the throughput assumed for an endpoint that has never
	// been measured. Without it, every fresh endpoint would score zero and
	// rank below every measured one regardless of intelligence.
	defaultTPS = 20.0

	// hostPenaltyTTL is how long one no-HTTP-response failure keeps an upstream
	// host demoted. The hourly sweeper prunes a host entry by expiry, so the
	// entry must carry one: a zero Expiry reads as already expired and the penalty
	// would be deleted at the next tick, letting every sibling key stampede a
	// host that never answered. Each new failure refreshes the expiry, so a host
	// that stays dark stays demoted; a success clears it immediately anyway.
	hostPenaltyTTL = 10 * time.Minute
)

// endpointPriorityScore is the live routing score for one endpoint.
// Intelligence and TPS raise it; consecutive failures divide it down. A zero
// intelligence (nil field) scores zero and ranks last, which keeps
// quality-ranked models ahead of unknowns while still leaving the endpoint in
// the chain as a fallback.
func endpointPriorityScore(ep ModelEndpoint, errCount int, tps float64, hostPenalty float64) float64 {
	intelligence := 0.0
	if ep.Intelligence != nil {
		intelligence = *ep.Intelligence
	}
	effectiveTPS := tps
	if effectiveTPS <= 0 {
		effectiveTPS = defaultTPS
	}
	score := intelligence * effectiveTPS / (1.0 + float64(errCount))
	if hostPenalty > 0 && hostPenalty < 1 {
		score *= hostPenalty
	}
	return score
}

// EndpointScoreBreakdown is an endpoint's live priority score together with
// every sub-value that produced it. The dashboard renders the breakdown so an
// operator can see WHICH factor demoted an endpoint, not merely that it sank:
// a model with no intelligence scores zero, a failing endpoint is divided by
// (1 + errors), and a dark upstream host multiplies the whole thing down.
type EndpointScoreBreakdown struct {
	// Score is the final routing score the selector ranks by.
	Score float64 `json:"score"`
	// Intelligence is the model's quality index. KnownIntelligence is false
	// when the endpoint carries none, in which case the score is zero and
	// the endpoint ranks last while staying in the chain.
	Intelligence      float64 `json:"intelligence"`
	KnownIntelligence bool    `json:"known_intelligence"`
	// TPS is the observed throughput (0 when the endpoint was never
	// measured); EffectiveTPS is what the score actually used, i.e.
	// defaultTPS for an unmeasured endpoint.
	TPS          float64 `json:"tps"`
	EffectiveTPS float64 `json:"effective_tps"`
	// ErrorCount is the consecutive failure count; ErrorDivisor is
	// (1 + ErrorCount), the factor the score is divided by.
	ErrorCount   int     `json:"error_count"`
	ErrorDivisor float64 `json:"error_divisor"`
	// HostPenalty is the multiplier applied while the endpoint's upstream
	// host is penalized (1 when the host is healthy).
	HostPenalty float64 `json:"host_penalty"`
	// Base is Intelligence * EffectiveTPS: the score before the error
	// divisor and the host penalty.
	Base float64 `json:"base"`
}

// endpointScoreBreakdown computes the breakdown of one endpoint's live score.
// It is the single source of the score's inputs, so the dashboard's numbers
// and the selector's ranking can never drift apart.
func endpointScoreBreakdown(ep ModelEndpoint, errCount int, tps float64, hostPenalty float64) EndpointScoreBreakdown {
	b := EndpointScoreBreakdown{
		ErrorCount:  errCount,
		TPS:         tps,
		HostPenalty: hostPenalty,
	}
	if ep.Intelligence != nil {
		b.Intelligence = *ep.Intelligence
		b.KnownIntelligence = true
	}
	b.EffectiveTPS = tps
	if b.EffectiveTPS <= 0 {
		b.EffectiveTPS = defaultTPS
	}
	b.ErrorDivisor = 1.0 + float64(errCount)
	b.Base = b.Intelligence * b.EffectiveTPS
	b.Score = endpointPriorityScore(ep, errCount, tps, hostPenalty)
	return b
}

// rankEndpointsLocked sorts endpoints by descending priority score. The sort is
// stable, so endpoints with equal scores keep their configured order and the
// retry walk stays deterministic. Callers hold r.mu.
func (r *Router) rankEndpointsLocked(endpoints []ModelEndpoint) {
	scores := make(map[string]float64, len(endpoints))
	for i := range endpoints {
		key := endpoints[i].Key()
		var errCount int
		if cd, ok := r.cooldowns[key]; ok {
			errCount = cd.ErrorCount
		}
		hostPenalty := 1.0
		if hk := r.hostKeyForProviderLocked(endpoints[i].Provider); hk != "" {
			hostPenalty = r.hostPenaltyLocked(hk)
		}
		scores[key] = endpointPriorityScore(endpoints[i], errCount, r.tps[key], hostPenalty)
	}
	sort.SliceStable(endpoints, func(i, j int) bool {
		return scores[endpoints[i].Key()] > scores[endpoints[j].Key()]
	})
}

// pickTopKJitteredLocked returns one endpoint from the top k of an already
// ranked AND already eligibility-filtered list. The choice is a pure function
// of the session identity and the candidate keys, so every concurrent request
// sharing a session picks the same endpoint, while distinct sessions spread
// across the elite tier instead of piling onto depth 0.
func pickTopKJitteredLocked(endpoints []ModelEndpoint, logicalModel, sessionID string, k int) *ModelEndpoint {
	if len(endpoints) == 0 {
		return nil
	}
	if k < minTopK {
		k = minTopK
	}
	if k > len(endpoints) {
		k = len(endpoints)
	}
	if k <= 1 {
		ep := endpoints[0]
		return &ep
	}
	candidates := endpoints[:k]
	h := fnv.New64a()
	_, _ = io.WriteString(h, logicalModel)
	_, _ = io.WriteString(h, "\x00")
	_, _ = io.WriteString(h, sessionID)
	for i := range candidates {
		_, _ = io.WriteString(h, "\x00")
		_, _ = io.WriteString(h, candidates[i].Key())
	}
	idx := int(h.Sum64() % uint64(len(candidates)))
	ep := candidates[idx]
	return &ep
}

// RecordError demotes an endpoint in the priority ranking after a failed
// attempt. The error counter is the only feedback signal: there is no expiry
// and no circuit state, so the endpoint stays selectable (at a lower rank)
// and a single success restores it.
//
// statusCode and errMsg are retained for persistence and the admin views; they
// do not gate routing. Vision refusals are also remembered separately via
// MarkNoVision by the callers.
func (r *Router) RecordError(ep *ModelEndpoint, statusCode int, errMsg string) {
	if ep == nil {
		return
	}
	r.mu.Lock()
	key := ep.Key()
	cd, ok := r.cooldowns[key]
	if !ok {
		cd = CooldownEntry{}
	}
	cd.ErrorCount++
	if cd.ErrorCount > maxErrorCount {
		cd.ErrorCount = maxErrorCount
	}
	cd.StatusCode = statusCode
	cd.LastError = truncateErr(errMsg, 200)
	r.cooldowns[key] = cd
	r.mu.Unlock()

	if r.metrics != nil {
		r.metrics.EndpointError()
	}
	r.cooldownSave.trigger(r.saveCooldowns, cooldownSaveInterval)
}

// RecordErrorFromError records a transport-level failure (no HTTP response).
// The status code is 0 because there was none; the message is kept for the
// admin views.
func (r *Router) RecordErrorFromError(ep *ModelEndpoint, err error) {
	if ep == nil {
		return
	}
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	r.RecordError(ep, 0, msg)
}

// RecordSuccess restores an endpoint's full rank after a successful response.
// The error counter is dropped entirely, the host penalty is cleared (whatever
// kept the upstream out of rotation was either wrong or over), and the state is
// persisted immediately so a restart does not resurrect a stale error count.
func (r *Router) RecordSuccess(ep *ModelEndpoint) {
	if ep == nil {
		return
	}
	r.mu.Lock()
	key := ep.Key()
	_, deleted := r.cooldowns[key]
	delete(r.cooldowns, key)
	// The host answered: whatever kept it out of rotation was either wrong or
	// over, and leaving the backoff in place would keep healthy siblings dark.
	delete(r.hostCooldowns, r.hostKeyForProviderLocked(ep.Provider))
	r.mu.Unlock()
	if deleted {
		r.saveCooldowns()
	}
}

// PenalizeHost records that an attempt against the upstream behind ep produced
// no HTTP response at all. Every endpoint on that host is demoted through
// hostPenaltyLocked; any success on the host clears it (see RecordSuccess).
func (r *Router) PenalizeHost(ep ModelEndpoint, errMsg string) {
	r.mu.Lock()
	hk := r.hostKeyForProviderLocked(ep.Provider)
	if hk == "" {
		r.mu.Unlock()
		return
	}
	hc := r.hostCooldowns[hk]
	hc.ErrorCount++
	if hc.ErrorCount > maxErrorCount {
		hc.ErrorCount = maxErrorCount
	}
	hc.StatusCode = 0
	hc.LastError = truncateErr(errMsg, 200)
	// Refresh on every failure: the sweeper prunes by expiry, so this is the
	// only thing keeping a repeatedly-dark host out of the ranking.
	hc.Expiry = time.Now().Add(hostPenaltyTTL)
	r.hostCooldowns[hk] = hc
	r.mu.Unlock()
	log.Printf("[debug] host penalty %s errors=%d: %s", hk, hc.ErrorCount, truncateErr(errMsg, 120))
}

// ErrorCount returns the consecutive error count recorded for an endpoint, or
// 0 when it is clean. Used by the admin/dashboard views and tests.
func (r *Router) ErrorCount(ep *ModelEndpoint) int {
	if ep == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.cooldowns[ep.Key()].ErrorCount
}

// PriorityScore is the live routing score for an endpoint as the selector
// computes it (intelligence * tps / (1+errors), host-penalized). Exposed for
// the admin state endpoint and tests.
func (r *Router) PriorityScore(ep *ModelEndpoint) float64 {
	if ep == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	key := ep.Key()
	var errCount int
	if cd, ok := r.cooldowns[key]; ok {
		errCount = cd.ErrorCount
	}
	hostPenalty := 1.0
	if hk := r.hostKeyForProviderLocked(ep.Provider); hk != "" {
		hostPenalty = r.hostPenaltyLocked(hk)
	}
	return endpointPriorityScore(*ep, errCount, r.tps[key], hostPenalty)
}

// ScoreBreakdown reports the live priority score of an endpoint together with
// every sub-value behind it. It reads the same state the selector ranks by
// (error count, observed t/s, host penalty) under one lock, so the dashboard's
// breakdown is the ranking's arithmetic, not a second opinion about it.
func (r *Router) ScoreBreakdown(ep *ModelEndpoint) EndpointScoreBreakdown {
	if ep == nil {
		return EndpointScoreBreakdown{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	key := ep.Key()
	errCount := r.cooldowns[key].ErrorCount
	hostPenalty := 1.0
	if hk := r.hostKeyForProviderLocked(ep.Provider); hk != "" {
		hostPenalty = r.hostPenaltyLocked(hk)
	}
	return endpointScoreBreakdown(*ep, errCount, r.tps[key], hostPenalty)
}
