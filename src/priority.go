package main

import (
	"log"
	"slices"
	"sort"
	"time"
)

// Routing is priority-scored instead of cooldown-gated. Every endpoint in a
// chain carries a live score
//
// score = intelligence * tps * successRatio * hostPenalty * priorityModifier
//   - priorityBoost
//
// and selection always takes the best-scoring eligible endpoint. Failures only
// lower the endpoint's success ratio (successes lift it back), so there is no
// window in which a chain member is unreachable and no 503 that a
// wait-and-retry loop used to produce.
const (
	// defaultTopK is how many top-ranked endpoints a brand-new session's
	// first pick is spread across. Randomizing inside a small elite tier
	// stops every client from stampeding the single best model at once.
	defaultTopK = 3
	minTopK     = 1
	maxTopK     = 16

	// maxErrorCount caps the attempt EVENTS retained per endpoint: the
	// successes and the failures together, as one sample of the most recent
	// attempts. It bounds the ranking state's memory, so the cap applies to the
	// history as a whole -- capping each SIDE at 100 pinned the success rate at
	// exactly 0.5 for every endpoint that had a hundred of each (see
	// trimAttemptEvents). An endpoint can be demoted but never deleted from
	// the ranking.
	maxErrorCount = 100

	// maxTPSamples caps the observed-throughput samples retained per endpoint.
	// The samples are re-scanned on every ranking and appended to on every
	// answered request, so an unbounded list made the score cost grow with
	// the traffic of the day and kept every measurement in memory.
	maxTPSamples = 100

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

	// Component weights for the priority score.
	//
	//	score = intelligence * intelligenceWeight * (1 + tps * tpsWeight)
	//	            * successRatio * hostPenalty * priorityModifier
	//
	intelligenceWeight = 1.0
	tpsWeight          = 0.0025 // per token per second; 100 tps adds 0.25

	// errorDecayWindow is the rolling window attempt events count inside: the
	// score's success ratio is a 24-hour success rate, and events older than
	// the window contribute nothing. It is shared by the tps rolling average.
	errorDecayWindow = 24 * time.Hour

	// minSuccessRatio is the ranking floor for the success-rate factor. An
	// endpoint that never succeeded still scores above a score-zero endpoint
	// with no intelligence, and stays in the chain as a last resort.
	minSuccessRatio = 0.05

	// minSuccessRequests / maxSuccessRequests bound the request count over
	// which the success-rate component is phased in. Below the floor the
	// measured rate is not trusted enough to move the ranking; above the
	// ceiling it is trusted fully.
	minSuccessRequests = 10
	maxSuccessRequests = 100

	// minSuccessWeight is the weight given to the success-rate factor when an
	// endpoint has fewer than minSuccessRequests attempts: neutral (1.0)
	// dominates so sparse traffic cannot demote or promote an endpoint on thin
	// evidence. maxSuccessWeight is the weight at and above
	// maxSuccessRequests: the measured rate applies in full.
	minSuccessWeight = 0.1
	maxSuccessWeight = 1.0
)

// attemptEvent records one upstream attempt — a failure or a success — with
// its wall-clock timestamp, so both sides of the success ratio age out of the
// rolling window together.
type attemptEvent struct {
	Timestamp time.Time `json:"timestamp"`
}

// tpsSample records one throughput measurement with its wall-clock timestamp
// so the TPS component of the priority score can be computed as a 24h rolling
// average.
type tpsSample struct {
	Timestamp time.Time
	Value     float64
}

// rankPenaltyPair is one provider's contribution to the score that does not
// vary between its endpoints: the static priority modifier and the live
// host penalty. rankEndpointsLocked memoizes it per provider per pass.
type rankPenaltyPair struct {
	penalty  float64
	modifier float64
}

// attemptWindowCounts counts the successes and failures still inside the
// rolling window. Both kinds age out symmetrically, so the ratio is a 24-hour
// success rate rather than a lifetime one.
//
// The events are passed as slices, not as the CooldownEntry: the ranking pass
// reads this once per endpoint of the chain on every selection, and copying
// the whole entry (two slices plus the diagnostic fields) into the call was
// pure overhead. An endpoint with no retained history -- the common case for
// a healthy chain -- returns without setting up the window search at all.
func attemptWindowCounts(successEvents, errorEvents []attemptEvent, now time.Time) (successes, failures int) {
	if len(successEvents) == 0 && len(errorEvents) == 0 {
		return 0, 0
	}
	cutoff := now.Add(-errorDecayWindow)
	// Events are appended in time order and only ever dropped from the
	// front (trimAttemptEvents), so each list is sorted ascending: the
	// in-window entries are a suffix. A binary search for the first entry
	// after the cutoff replaces a linear scan of up to maxErrorCount
	// timestamps per endpoint per ranking pass.
	suffix := func(events []attemptEvent) int {
		i := sort.Search(len(events), func(i int) bool {
			return events[i].Timestamp.After(cutoff)
		})
		return len(events) - i
	}
	successes = suffix(successEvents)
	failures = suffix(errorEvents)
	return successes, failures
}

// successRateWeight returns the weight the priority score gives to an
// endpoint's measured success rate, as a function of how many attempts have
// been processed for it. Sparse evidence is blended toward neutral (1.0) so a
// handful of attempts cannot swing the ranking; the weight rises linearly
// between minSuccessRequests and maxSuccessRequests and is capped at
// maxSuccessWeight above it.
func successRateWeight(totalRequests int) float64 {
	switch {
	case totalRequests < minSuccessRequests:
		return minSuccessWeight
	case totalRequests > maxSuccessRequests:
		return maxSuccessWeight
	default:
		t := float64(totalRequests-minSuccessRequests) / float64(maxSuccessRequests-minSuccessRequests)
		return minSuccessWeight + t*(maxSuccessWeight-minSuccessWeight)
	}
}

// successRatio is the multiplier the score applies for the endpoint's success
// rate: successes / (successes + failures) inside the rolling window, blended
// toward neutral (1.0) in proportion to successRateWeight(total). With few
// attempts the factor stays near 1.0 because the measured rate is thin
// evidence; with many attempts it converges to the measured rate. An endpoint
// with no recorded attempts is neutral (1.0) — no evidence is not evidence of
// failure. The floor keeps an endpoint that never succeeded ranked below every
// scored one without deleting it from the chain.
func successRatio(successes, failures int) float64 {
	total := successes + failures
	if total <= 0 {
		return 1.0
	}
	ratio := float64(successes) / float64(total)
	w := successRateWeight(total)
	blended := 1.0 + w*(ratio-1.0)
	if blended < minSuccessRatio {
		return minSuccessRatio
	}
	return blended
}

// trimAttemptEvents bounds one endpoint's retained attempt history as a single
// sample of the newest maxErrorCount attempts, and refreshes the counters the
// rest of the code reads.
//
// Capping each SIDE at maxErrorCount pinned the success rate at exactly 0.5 for
// every endpoint that had accumulated a hundred of each: both lists were full,
// so one more attempt only evicted the oldest event of its own side and the
// ratio could never move -- not to demote a fresh outage, and not to reward a
// recovered one. The live cooldowns.db carried seven endpoints reading exactly
// 100/200 = 0.5 that way. The cap is a memory bound, so it applies to the
// history as a whole: the newest attempts survive whichever side they are on,
// and the rate describes the traffic that produced them.
func trimAttemptEvents(cd *CooldownEntry) {
	// Both lists are appended in time order, so the oldest event of either
	// side is always at one of the two heads: reslice from the front until the
	// retained history fits. On a tie (same-timestamp burst) drop from the
	// larger side so the retained ratio stays representative instead of
	// collapsing to whichever side the tiebreaker preferred.
	for excess := len(cd.ErrorEvents) + len(cd.SuccessEvents) - maxErrorCount; excess > 0; excess-- {
		switch {
		case len(cd.SuccessEvents) == 0:
			cd.ErrorEvents = cd.ErrorEvents[1:]
		case len(cd.ErrorEvents) == 0:
			cd.SuccessEvents = cd.SuccessEvents[1:]
		case cd.ErrorEvents[0].Timestamp.Before(cd.SuccessEvents[0].Timestamp):
			cd.ErrorEvents = cd.ErrorEvents[1:]
		case cd.SuccessEvents[0].Timestamp.Before(cd.ErrorEvents[0].Timestamp):
			cd.SuccessEvents = cd.SuccessEvents[1:]
		default:
			if len(cd.ErrorEvents) >= len(cd.SuccessEvents) {
				cd.ErrorEvents = cd.ErrorEvents[1:]
			} else {
				cd.SuccessEvents = cd.SuccessEvents[1:]
			}
		}
	}
	cd.ErrorCount = len(cd.ErrorEvents)
	cd.SuccessCount = len(cd.SuccessEvents)
}

// priorityModifierOf resolves an endpoint's static provider multiplier
// from the router's live config. Kept in priority.go so every scoring call
// site resolves it the same way rather than re-deriving it.
func (r *Router) priorityModifierOf(ep ModelEndpoint) float64 {
	return ProviderPriorityModifier(r.config.Load(), ep.Provider)
}

// endpointPriorityScore is the live routing score for one endpoint.
// Intelligence raises the score linearly (weight 1.0); observed TPS nudges it
// higher (weight 0.001 per tps); the endpoint's success RATE multiplies it —
// successes / (successes + failures) over the rolling window, phased in by
// successRateWeight(total) so sparse traffic cannot swing the ranking — so a
// healthier endpoint ranks higher and a flaky one sinks without leaving the
// chain. A zero intelligence (nil field) scores zero and ranks last, which
// keeps quality-ranked models ahead of unknowns while still leaving the
// endpoint in the chain as a fallback.
//
// priorityModifier is the provider's static, operator-set multiplier
// (ProviderConfig.PriorityModifier): like the host penalty it multiplies the
// whole score, but it is configured rather than observed, it never decays or
// clears, and unlike the host penalty it may exceed 1, promoting a provider
// the operator prefers above its equal-intelligence peers. A value <= 0 is
// neutral here; callers pass the resolved value from
// ProviderPriorityModifier, which already maps unset to 1.0.
//
// The endpoint is passed by pointer: the ranking pass scores every endpoint
// of the chain on every selection, and copying the whole struct into the
// call to read two fields of it was a measurable part of that pass.
func endpointPriorityScore(ep *ModelEndpoint, successCount, errCount int, tps float64, hostPenalty, priorityModifier float64) float64 {
	intelligence := 0.0
	if ep.Intelligence != nil {
		intelligence = *ep.Intelligence
	}
	effectiveTPS := tps
	if effectiveTPS <= 0 {
		effectiveTPS = defaultTPS
	}
	score := intelligence * intelligenceWeight * (1.0 + effectiveTPS*tpsWeight) * successRatio(successCount, errCount)
	if hostPenalty > 0 && hostPenalty < 1 {
		score *= hostPenalty
	}
	if priorityModifier > 0 && priorityModifier != 1.0 {
		score *= priorityModifier
	}
	// PriorityBoost is a fixed additive offset applied on top of the dynamic
	// score (see ModelEndpoint.PriorityBoost). Add it last so it shifts the
	// ranking by a constant regardless of the other factors.
	return score + ep.PriorityBoost
}

// EndpointScoreBreakdown is an endpoint's live priority score together with
// every sub-value that produced it. The dashboard renders the breakdown so an
// operator can see WHICH factor demoted an endpoint, not merely that it sank:
// a model with no intelligence scores zero, a weak success rate multiplies the
// score down, and a dark upstream host multiplies the whole thing down.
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
	// SuccessCount and ErrorCount are the attempts inside the 24h rolling
	// window. SuccessRatio is the success-rate factor applied to the score:
	// successes / (successes + ErrorCount) blended toward neutral (1.0) by
	// successRateWeight(total), so sparse traffic cannot swing the ranking.
	// 1.0 with no recorded attempts, floored at minSuccessRatio.
	SuccessCount int     `json:"success_count"`
	ErrorCount   int     `json:"error_count"`
	SuccessRatio float64 `json:"success_ratio"`
	// HostPenalty is the multiplier applied while the endpoint's upstream
	// host is penalized (1 when the host is healthy).
	HostPenalty float64 `json:"host_penalty"`
	// PriorityModifier is the endpoint's provider's static, operator-set
	// score multiplier (1 when priority_modifier is unset): below 1 the
	// operator demoted the provider, above 1 promoted it. It is published
	// separately from HostPenalty so the card never reads a standing
	// preference as a live penalty, or vice versa.
	PriorityModifier float64 `json:"priority_modifier"`
	// PriorityBoost is the fixed number the operator added to this
	// endpoint's score from the dashboard (ModelEndpoint.PriorityBoost):
	// a standing offset applied on top of the dynamic factors, 0 when
	// unset. Published separately so the card can show what the operator
	// pinned versus what the live factors produced.
	PriorityBoost float64 `json:"priority_boost"`
	// Base is Intelligence * (1 + EffectiveTPS * tpsWeight): the score
	// before the success ratio, the host penalty and the priority modifier.
	Base float64 `json:"base"`
}

// endpointScoreBreakdown computes the breakdown of one endpoint's live score.
// It is the single source of the score's inputs, so the dashboard's numbers
// and the selector's ranking can never drift apart.
func endpointScoreBreakdown(ep ModelEndpoint, successCount, errCount int, tps float64, hostPenalty, priorityModifier float64) EndpointScoreBreakdown {
	b := EndpointScoreBreakdown{
		SuccessCount:     successCount,
		ErrorCount:       errCount,
		TPS:              tps,
		HostPenalty:      hostPenalty,
		PriorityModifier: priorityModifier,
		PriorityBoost:    ep.PriorityBoost,
	}
	if ep.Intelligence != nil {
		b.Intelligence = *ep.Intelligence
		b.KnownIntelligence = true
	}
	b.EffectiveTPS = tps
	if b.EffectiveTPS <= 0 {
		b.EffectiveTPS = defaultTPS
	}
	b.SuccessRatio = successRatio(successCount, errCount)
	b.Base = b.Intelligence * intelligenceWeight * (1.0 + b.EffectiveTPS*tpsWeight)
	b.Score = endpointPriorityScore(&ep, successCount, errCount, tps, hostPenalty, priorityModifier)
	return b
}

// rankEndpointsLocked sorts endpoints by descending priority score and returns
// the ranked list. The sort is stable, so endpoints with equal scores keep
// their configured order and the retry walk stays deterministic. Callers hold
// r.mu.
//
// The ranked list is written into the router's own buffer instead of sorting
// the input in place: the input is either the config's chain (the initial pick
// ranks the raw chain) or the expansion buffer, and sorting either in place
// would reorder state other requests read. Returning the ranked copy also
// drops the copy-back the in-place version needed after every pass.
//
// The scores are computed once per endpoint and the sort runs over an index
// permutation: the comparator used to call ModelEndpoint.Key() (a string
// build) on both sides of every comparison, and this runs under the router's
// global lock on every selection of every request.
func (r *Router) rankEndpointsLocked(endpoints []ModelEndpoint) []ModelEndpoint {
	now := time.Now()
	cfg := r.config.Load()
	n := len(endpoints)
	scores := r.rankScores
	if cap(scores) < n {
		scores = make([]float64, n)
		r.rankScores = scores
	}
	scores = scores[:n]
	keyBuf := r.rankKeyBuf[:0]
	// One penalty resolution per distinct provider in this pass: a long
	// chain repeats a provider across its keys and models, and each
	// resolution is two map lookups. The static half (modifier, host key)
	// is config state pinned to this generation; the live host penalty is
	// recomputed per pass below, never across passes.
	if r.rankProviderMemoCfg != cfg {
		r.rankPenaltyMemo = make(map[string]rankPenaltyPair, 16)
		r.rankProviderMemoCfg = cfg
	} else {
		// The builtin clear, not a per-key delete loop: the memo is reset
		// every pass (the live host penalty must be re-resolved, never
		// cached across passes), and clear drops whole bucket groups in
		// the runtime instead of re-hashing each key.
		clear(r.rankPenaltyMemo)
	}
	r.rankPenaltyLastProvider = ""
	// One acquisition for the whole pass: the per-endpoint lock/unlock pair
	// this replaces was ~13% of the selection profile (two tps map reads per
	// endpoint). Nothing called inside the loop takes tpsMu, so holding it
	// across the pass cannot re-enter, and a RecordTPS caller waits at most
	// one bounded pass.
	r.tpsMu.Lock()
	// A daemon that never observed throughput skips the per-endpoint tps
	// reads entirely: endpointPriorityScore falls back to defaultTPS for a
	// non-positive TPS, so an empty sample state scores identically.
	noTpsState := len(r.tpsSamples) == 0 && len(r.tps) == 0
	// Steady state with every provider modifier-neutral: the (host penalty,
	// priority modifier) pair is (1.0, 1.0) for EVERY endpoint, so resolving
	// it per endpoint out of the provider cache is provably wasted work. One
	// check per pass replaces one map lookup per endpoint. A provider absent
	// from the config resolves neutrally too (ProviderPriorityModifier), so
	// the bit covers the whole chain.
	skipStaticResolution := len(r.hostCooldowns) == 0 && r.providerCache(cfg).allModifiersNeutral
	for i := range endpoints {
		ep := &endpoints[i]
		var successEvents, errorEvents []attemptEvent
		var effectiveTPS float64
		if ep.key != "" && ep.keyIdx == ep.APIKeyIndex {
			// A prepared endpoint carries its key precomputed (the config
			// loader and the key expansion both fill it in), and that key is
			// exactly what appendEndpointKey would build. Read it instead of
			// rebuilding the same string for every lookup of every pass.
			key := ep.key
			if v, ok := r.cooldowns[key]; ok {
				successEvents, errorEvents = v.SuccessEvents, v.ErrorEvents
			}
			if !noTpsState {
				effectiveTPS = effectiveTPSFromSamples(r.tpsSamples[key], now)
				if effectiveTPS <= 0 {
					effectiveTPS = r.tps[key]
				}
			}
		} else {
			// An endpoint built outside the config loader has no cached key:
			// build it into the reusable buffer. The map reads use
			// string(bytes) so they do not allocate.
			keyBuf = appendEndpointKey(keyBuf[:0], ep)
			if v, ok := r.cooldowns[string(keyBuf)]; ok {
				successEvents, errorEvents = v.SuccessEvents, v.ErrorEvents
			}
			if !noTpsState {
				effectiveTPS = effectiveTPSFromSamples(r.tpsSamples[string(keyBuf)], now)
				if effectiveTPS <= 0 {
					effectiveTPS = r.tps[string(keyBuf)]
				}
			}
		}
		successCount, errCount := attemptWindowCounts(successEvents, errorEvents, now)
		penalty, modifier := 1.0, 1.0
		if !skipStaticResolution {
			penalty, modifier = r.rankPenaltyLocked(cfg, ep.Provider)
		}
		scores[i] = endpointPriorityScore(ep, successCount, errCount, effectiveTPS, penalty, modifier)
	}
	r.tpsMu.Unlock()
	r.rankKeyBuf = keyBuf
	order := r.rankOrder
	if cap(order) < n {
		order = make([]int, n)
		r.rankOrder = order
	}
	order = order[:n]
	for i := range order {
		order[i] = i
	}
	// slices.SortStableFunc over the index permutation: no reflection
	// swapper allocation per pass (sort.SliceStable builds one), and the
	// comparator reads scores through the permutation.
	slices.SortStableFunc(order, func(a, b int) int {
		sa, sb := scores[a], scores[b]
		switch {
		case sa > sb:
			return -1
		case sa < sb:
			return 1
		default:
			return 0
		}
	})
	if len(order) < 2 {
		// Zero or one endpoint: the ranked order is the identity, so the
		// input IS the ranked list. Returning an empty buffer here would
		// hand the caller a one-endpoint chain with nothing in it.
		return endpoints
	}
	sorted := r.rankSorted
	if cap(sorted) < n {
		sorted = make([]ModelEndpoint, n)
		r.rankSorted = sorted
	}
	sorted = sorted[:n]
	for i, idx := range order {
		sorted[i] = endpoints[idx]
	}
	return sorted
}

// rankPenaltyLocked resolves one provider's (host penalty, priority
// modifier) pair for the current ranking pass, memoizing the result so a
// provider repeated across keys and models pays one lookup per pass.
// Caller holds r.mu; the memo is reset at the top of every pass.
func (r *Router) rankPenaltyLocked(cfg *Config, provider string) (penalty, modifier float64) {
	// Steady state: no host carries errors, so every host penalty is 1.0 and
	// there is no per-provider live value to memoize. The static modifier comes
	// from the per-generation cache in one lookup; the memo (and its per-pass
	// probe + insert) is pure overhead here. hostCooldowns is only mutated under
	// r.mu and never during a ranking pass, so this holds for every endpoint of
	// the pass.
	if len(r.hostCooldowns) == 0 {
		_, modifier := r.providerStaticLocked(cfg, provider)
		return 1.0, modifier
	}
	// Incident case: some host is penalized. Memoize the (penalty, modifier)
	// pair per provider so a provider repeated across keys and models pays one
	// probe per pass instead of re-resolving the live penalty.
	if provider == r.rankPenaltyLastProvider {
		return r.rankPenaltyLast.penalty, r.rankPenaltyLast.modifier
	}
	if pair, ok := r.rankPenaltyMemo[provider]; ok {
		r.rankPenaltyLastProvider = provider
		r.rankPenaltyLast = pair
		return pair.penalty, pair.modifier
	}
	hk, modifier := r.providerStaticLocked(cfg, provider)
	penalty = 1.0
	if hk != "" {
		penalty = r.hostPenaltyLocked(hk)
	}
	if r.rankPenaltyMemo == nil {
		r.rankPenaltyMemo = make(map[string]rankPenaltyPair, 16)
	}
	pair := rankPenaltyPair{penalty: penalty, modifier: modifier}
	r.rankPenaltyMemo[provider] = pair
	r.rankPenaltyLastProvider = provider
	r.rankPenaltyLast = pair
	return penalty, modifier
}

// effectiveTPSFromSamples returns the 24h rolling average of TPS samples, or
// 0 when there are no samples in the window. The caller falls back to
// defaultTPS when this returns 0.
func effectiveTPSFromSamples(samples []tpsSample, now time.Time) float64 {
	cutoff := now.Add(-errorDecayWindow)
	var sum float64
	var count int
	for _, s := range samples {
		if s.Timestamp.Before(cutoff) {
			continue
		}
		sum += s.Value
		count++
	}
	if count == 0 {
		return 0
	}
	return sum / float64(count)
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
	// FNV-1a over the same byte stream fnv.New64a consumed (logicalModel,
	// sessionID, then each candidate key, NUL-separated), inlined so the
	// hash state does not allocate a hash.Hash64 per pick.
	const fnvOffset64 = 14695981039346656037
	const fnvPrime64 = 1099511628211
	h := uint64(fnvOffset64)
	mix := func(s string) {
		for i := 0; i < len(s); i++ {
			h ^= uint64(s[i])
			h *= fnvPrime64
		}
	}
	mix(logicalModel)
	h ^= 0
	h *= fnvPrime64
	mix(sessionID)
	for i := range candidates {
		h ^= 0
		h *= fnvPrime64
		mix(candidates[i].Key())
	}
	idx := int(h % uint64(len(candidates)))
	ep := candidates[idx]
	return &ep
}

// RecordError demotes an endpoint in the priority ranking after a failed
// attempt. The error event is recorded with a timestamp so it ages out of the
// 24h rolling success-rate window. There is no circuit state, so the endpoint
// stays selectable (at a lower rank), and the failure history is durable
// ranking state: successes, not time, restore the ratio.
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
	cd.ErrorEvents = append(cd.ErrorEvents, attemptEvent{Timestamp: time.Now()})
	trimAttemptEvents(&cd)
	cd.StatusCode = statusCode
	cd.LastError = truncateErr(errMsg, 200)
	cd.Expiry = time.Now().Add(errorDecayWindow)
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

// RecordSuccess records one successful attempt for an endpoint after a
// completed response. The success event feeds the success-rate factor of the
// priority score, so the endpoint climbs back toward full rank as successes
// outnumber failures; the failure history is deliberately KEPT, because the
// ratio is exactly the comparison between the two. A host penalty is cleared
// immediately: the host answered, so whatever kept it out of rotation was
// either wrong or over.
func (r *Router) RecordSuccess(ep *ModelEndpoint) {
	if ep == nil {
		return
	}
	r.mu.Lock()
	key := ep.Key()
	cd := r.cooldowns[key]
	cd.SuccessEvents = append(cd.SuccessEvents, attemptEvent{Timestamp: time.Now()})
	trimAttemptEvents(&cd)
	// Refresh the window marker so a success-only row (no failures) survives
	// the load-time expiry sweep for as long as it can still count.
	cd.Expiry = time.Now().Add(errorDecayWindow)
	r.cooldowns[key] = cd
	delete(r.hostCooldowns, r.hostKeyForProviderLocked(ep.Provider))
	r.mu.Unlock()
	r.cooldownSave.trigger(r.saveCooldowns, cooldownSaveInterval)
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
// computes it (intelligence * (1 + tps * 0.001) * the 24h success ratio,
// host-penalized). Exposed for the admin state endpoint and tests.
func (r *Router) PriorityScore(ep *ModelEndpoint) float64 {
	if ep == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	key := ep.Key()
	now := time.Now()
	var successEvents, errorEvents []attemptEvent
	if v, ok := r.cooldowns[key]; ok {
		successEvents, errorEvents = v.SuccessEvents, v.ErrorEvents
	}
	successCount, errCount := attemptWindowCounts(successEvents, errorEvents, now)
	r.tpsMu.Lock()
	effectiveTPS := effectiveTPSFromSamples(r.tpsSamples[key], now)
	if effectiveTPS <= 0 {
		effectiveTPS = r.tps[key]
	}
	r.tpsMu.Unlock()
	hostPenalty := 1.0
	if hk := r.hostKeyForProviderLocked(ep.Provider); hk != "" {
		hostPenalty = r.hostPenaltyLocked(hk)
	}
	return endpointPriorityScore(ep, successCount, errCount, effectiveTPS, hostPenalty, r.priorityModifierOf(*ep))
}

// ScoreBreakdown reports the live priority score of an endpoint together with
// every sub-value behind it. It reads the same state the selector ranks by
// (success and error events, observed t/s, host penalty) under one lock, so
// the dashboard's breakdown is the ranking's arithmetic, not a second opinion
// about it.
func (r *Router) ScoreBreakdown(ep *ModelEndpoint) EndpointScoreBreakdown {
	if ep == nil {
		return EndpointScoreBreakdown{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	key := ep.Key()
	now := time.Now()
	var successEvents, errorEvents []attemptEvent
	if v, ok := r.cooldowns[key]; ok {
		successEvents, errorEvents = v.SuccessEvents, v.ErrorEvents
	}
	successCount, errCount := attemptWindowCounts(successEvents, errorEvents, now)
	r.tpsMu.Lock()
	effectiveTPS := effectiveTPSFromSamples(r.tpsSamples[key], now)
	if effectiveTPS <= 0 {
		effectiveTPS = r.tps[key]
	}
	r.tpsMu.Unlock()
	hostPenalty := 1.0
	if hk := r.hostKeyForProviderLocked(ep.Provider); hk != "" {
		hostPenalty = r.hostPenaltyLocked(hk)
	}
	return endpointScoreBreakdown(*ep, successCount, errCount, effectiveTPS, hostPenalty, r.priorityModifierOf(*ep))
}
