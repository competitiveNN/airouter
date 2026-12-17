package main

import (
	"fmt"
	"sync"
	"testing"
)

func f64(v float64) *float64 { return &v }

// eqChain builds a chain of n endpoints scoring 40.0 each: equal scores, so the
// stable ranking keeps configured order and the only thing that can move a
// first pick is the top-K spread.
func rrChain(n int) []ModelEndpoint {
	chain := make([]ModelEndpoint, 0, n)
	for i := 0; i < n; i++ {
		chain = append(chain, ModelEndpoint{
			Provider:     fmt.Sprintf("p%d", i),
			Model:        "m",
			Intelligence: f64(40),
		})
	}
	return chain
}

func rrRouter(t *testing.T, chain []ModelEndpoint, topK int) *Router {
	t.Helper()
	cfg := &Config{
		Providers:   map[string]ProviderConfig{},
		Preferences: &Preferences{TopKJitter: &topK},
		Models:      map[string]ModelConfig{"work": {Chain: chain}},
	}
	for _, ep := range chain {
		cfg.Providers[ep.Provider] = ProviderConfig{URL: "https://x", APIKeyEnv: "K"}
	}
	r := NewRouter(cfg, "")
	t.Cleanup(r.Close)
	return r
}

// depthCounts sends n new sessions and tallies which chain depth each landed on.
func depthCounts(r *Router, chain []ModelEndpoint, n int) map[int]int {
	counts := map[int]int{}
	for i := 0; i < n; i++ {
		ep, _ := r.SelectEndpoint("work", fmt.Sprintf("s-%d", i), false, map[string]bool{})
		if ep == nil {
			continue
		}
		for d, c := range chain {
			if c.Key() == ep.Key() {
				counts[d]++
				break
			}
		}
	}
	return counts
}

// TestInitialPickSpreadsAcrossTopK is the core requirement: distinct new
// sessions must spread across the elite tier instead of piling onto depth 0,
// which is what leaves the rest of a chain as idle capacity that only gets used
// after a failure.
func TestInitialPickSpreadsAcrossTopK(t *testing.T) {
	const topK = 8
	chain := rrChain(20)
	r := rrRouter(t, chain, topK)

	counts := depthCounts(r, chain, topK*100)
	for d := 0; d < topK; d++ {
		if counts[d] == 0 {
			t.Errorf("depth %d never used; the elite tier is not spreading at all", d)
		}
	}
	// The hash spreads evenly on average, so each depth should take roughly
	// 1/8 of the sessions. Allow a tolerance rather than demanding exactness.
	depths := make([]int, 0, topK)
	for d := 0; d < topK; d++ {
		depths = append(depths, d)
	}
	assertWithinTolerance(t, counts, topK*100, 0.10, depths...)
	// Nothing beyond the tier may be used for a first pick.
	for d := topK; d < 20; d++ {
		if counts[d] != 0 {
			t.Errorf("depth %d got %d sessions, want 0: the spread must stay inside the tier", d, counts[d])
		}
	}
}

// TestInitialPickTopKRespectsChainLength verifies a tier wider than the chain
// degrades to "use the whole chain" rather than misbehaving.
func TestInitialPickTopKRespectsChainLength(t *testing.T) {
	chain := rrChain(3)
	r := rrRouter(t, chain, 8)
	counts := depthCounts(r, chain, 300)
	assertAllDepthsUsed(t, counts, 300, 0, 1, 2)
	assertWithinTolerance(t, counts, 300, 0.15, 0, 1, 2)
}

// TestInitialPickTopKOneIsStrictlyBestFirst verifies a tier of 1 reproduces the
// original "always depth 0" behaviour, which is the compatibility case.
func TestInitialPickTopKOneIsStrictlyBestFirst(t *testing.T) {
	chain := rrChain(5)
	r := rrRouter(t, chain, 1)
	counts := depthCounts(r, chain, 25)
	if counts[0] != 25 {
		t.Errorf("depth 0 got %d, want all 25", counts[0])
	}
}

// TestInitialPickOutOfRangeTopKClampsToOne verifies a zero tier does not disable
// the spread by accident but clamps to the minimum, which is strictly best-first.
// An absent key uses the default instead; an explicit out-of-range value must
// land somewhere defined rather than emptying the tier.
func TestInitialPickOutOfRangeTopKClampsToOne(t *testing.T) {
	chain := rrChain(5)
	r := rrRouter(t, chain, 0)
	counts := depthCounts(r, chain, 25)
	if counts[0] != 25 {
		t.Errorf("out-of-range top-K clamps to 1, so depth 0 got %d, want 25", counts[0])
	}
}

// TestInitialPickDemotedEndpointLeavesTheTier verifies the tier is ranked, not
// anchored to configured depths: an endpoint with errors drops below its
// undamaged siblings, so the sessions it would have taken go to the next best
// live member and the tier stays full.
func TestInitialPickDemotedEndpointLeavesTheTier(t *testing.T) {
	const topK = 4
	chain := rrChain(10)
	r := rrRouter(t, chain, topK)

	// Fail depth 1, which is inside the tier.
	r.RecordError(&chain[1], 429, "rate limited")

	counts := depthCounts(r, chain, 300)
	if counts[1] != 0 {
		t.Errorf("demoted depth 1 got %d sessions, want 0: the ranking must sink it", counts[1])
	}
	// The tier is still four live members: 0, 2, 3 and the endpoint that took
	// the demoted one's place.
	assertAllDepthsUsed(t, counts, 300, 0, 2, 3, 4)
	assertWithinTolerance(t, counts, 300, 0.15, 0, 2, 3, 4)
	// ...and it is exactly one of them, not a widened window.
	if got := counts[4]; got == 0 {
		t.Error("the tier shrank to three: a demoted member's slot must be taken " +
			"by the next best live endpoint, not left empty")
	}
	for d := 5; d < 10; d++ {
		if counts[d] != 0 {
			t.Errorf("depth %d got %d sessions, want 0: the tier width is fixed at %d",
				d, counts[d], topK)
		}
	}
}

// TestInitialPickStickySessionUnaffected verifies the spread applies only to the
// FIRST pick: a pinned session never moves afterwards.
func TestInitialPickStickySessionUnaffected(t *testing.T) {
	chain := rrChain(8)
	r := rrRouter(t, chain, 8)

	ep, _ := r.SelectEndpoint("work", "sticky", false, map[string]bool{})
	first := ep.Key()
	for i := 0; i < 40; i++ {
		e, _ := r.SelectEndpoint("work", "sticky", false, map[string]bool{})
		if e.Key() != first {
			t.Fatalf("sticky session moved after %d requests: %s -> %s", i, first, e.Key())
		}
	}
}

// TestFallbackWithinRequestIsNotSpread verifies that a retrying request does not
// keep sampling the elite tier. This is the safety property: the spread must
// never make a failure escalate more slowly, and a request that has already
// burned its first pick must reach for the best endpoint it has not tried.
func TestFallbackWithinRequestIsNotSpread(t *testing.T) {
	chain := rrChain(8)
	r := rrRouter(t, chain, 8)

	// Walk a session through its first pick, then fail it repeatedly and
	// record the order the fallback visits. Equal scores rank in configured
	// order, so the walk is that order minus what has been tried: never a
	// repeat, and it starts from the top of the chain rather than from
	// wherever the session happened to start.
	ep, _ := r.SelectEndpoint("work", "req", false, map[string]bool{})
	if ep == nil {
		t.Fatal("no first pick")
	}
	firstDepth := depthOf(chain, ep.Key())

	tried := map[string]bool{ep.Key(): true}
	prev := -1
	for step := 0; step < 4; step++ {
		next, _ := r.SelectEndpoint("work", "req", false, tried)
		if next == nil {
			t.Fatal("no fallback selected")
		}
		d := depthOf(chain, next.Key())
		if d <= prev {
			t.Fatalf("fallback depth did not increase: %d -> %d (chain %v)", prev, d, tried)
		}
		if tried[next.Key()] {
			t.Fatalf("fallback returned %s, which this request already tried", next.Key())
		}
		prev = d
		tried[next.Key()] = true
	}
	// Crucially, fallback walks ABOVE the session's starting depth: a request
	// whose first pick was spread to depth 5 still reaches the better models.
	if firstDepth > 0 {
		probe := map[string]bool{ep.Key(): true}
		next, _ := r.SelectEndpoint("work", "req2", false, probe)
		if next == nil || depthOf(chain, next.Key()) != 0 {
			t.Errorf("fallback from spread depth %d went to %v, want depth 0", firstDepth, next)
		}
	}
}

// TestInitialPickRespectsVision verifies a spread pick never hands a new vision
// session a text-only endpoint.
func TestInitialPickRespectsVision(t *testing.T) {
	no := false
	chain := make([]ModelEndpoint, 6)
	for i := range chain {
		chain[i] = ModelEndpoint{Provider: fmt.Sprintf("p%d", i), Model: "m", Intelligence: f64(40)}
	}
	// p0, p2, p4 are text-only.
	chain[0].Vision = &no
	chain[2].Vision = &no
	chain[4].Vision = &no

	r := rrRouter(t, chain, 6)
	seen := map[string]bool{}
	for i := 0; i < 60; i++ {
		ep, _ := r.SelectEndpoint("work", fmt.Sprintf("v-%d", i), true, map[string]bool{})
		if ep == nil {
			t.Fatal("no endpoint for vision request")
		}
		if !ep.SupportsVision() {
			t.Fatalf("vision session routed to text-only %s", ep.Key())
		}
		seen[ep.Key()] = true
	}
	// All three vision-capable endpoints should be in use: the tier is filtered
	// BEFORE it is spread, so a text-only member cannot consume a slot.
	if len(seen) != 3 {
		t.Errorf("vision sessions used %d endpoints (%v), want 3", len(seen), seen)
	}
}

// TestInitialPickReachesPastFailedTier verifies that when the whole tier has
// errors on it, selection continues deeper into the chain rather than returning
// nil: demotion moves an endpoint down the ranking, it never removes it.
func TestInitialPickReachesPastFailedTier(t *testing.T) {
	chain := rrChain(8)
	r := rrRouter(t, chain, 4)

	for i := 0; i < 4; i++ {
		r.RecordError(&chain[i], 500, "down")
	}
	counts := depthCounts(r, chain, 20)
	for d := 0; d < 4; d++ {
		if counts[d] != 0 {
			t.Errorf("demoted depth %d got %d sessions, want 0", d, counts[d])
		}
	}
	if counts[4] == 0 {
		t.Errorf("no sessions reached depth 4+, want the ranking to sink the failed tier")
	}
}

// TestInitialPickDefaultTopKWhenUnset verifies a config with no preferences
// block still spreads, using the default tier width.
func TestInitialPickDefaultTopKWhenUnset(t *testing.T) {
	const topK = defaultTopK
	chain := rrChain(topK)
	cfg := &Config{
		Providers: map[string]ProviderConfig{},
		Models:    map[string]ModelConfig{"work": {Chain: chain}},
	}
	for _, ep := range chain {
		cfg.Providers[ep.Provider] = ProviderConfig{URL: "https://x", APIKeyEnv: "K"}
	}
	r := NewRouter(cfg, "")
	defer r.Close()

	counts := depthCounts(r, chain, topK*5)
	if len(counts) != topK {
		t.Errorf("used %d distinct depths (%v), want %d", len(counts), counts, topK)
	}
}

// TestInitialPickDedupesMultiKeysToOneSlot pins the invariant the raw-chain
// initial pick leans on: a multi-key provider occupies ONE slot in the elite
// tier, not one per API key. Every key of a model is the same endpoint at key
// index 0 (Key() is provider:model), so if the tier were filled with that
// provider's keys, every new session would land on that one model and the
// jitter would spread nothing. The multi-key provider is the head of the tie
// group, so a tier full of its keys crowds both siblings out.
func TestInitialPickDedupesMultiKeysToOneSlot(t *testing.T) {
	topK := 3
	chain := []ModelEndpoint{
		{Provider: "heavy", Model: "mk", Intelligence: f64(40)},
		{Provider: "p0", Model: "m", Intelligence: f64(40)},
		{Provider: "p1", Model: "m", Intelligence: f64(40)},
	}
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"heavy": {URL: "https://x", APIKeyEnvs: []string{"K0", "K1", "K2"}},
			"p0":    {URL: "https://x", APIKeyEnv: "K"},
			"p1":    {URL: "https://x", APIKeyEnv: "K"},
		},
		Preferences: &Preferences{TopKJitter: &topK},
		Models:      map[string]ModelConfig{"work": {Chain: chain}},
	}
	r := NewRouter(cfg, "")
	t.Cleanup(r.Close)

	counts := map[string]int{}
	const n = 300
	for i := 0; i < n; i++ {
		ep, _ := r.SelectEndpoint("work", fmt.Sprintf("s-%d", i), false, map[string]bool{})
		if ep == nil {
			t.Fatal("no endpoint for new session")
		}
		counts[ep.Key()]++
	}
	if counts["heavy:mk"] == 0 {
		t.Error("the multi-key head of the tie group never received a session")
	}
	if counts["p0:m"] == 0 || counts["p1:m"] == 0 {
		t.Errorf("a sibling model got zero sessions; the multi-key provider crowded the tier: %v", counts)
	}
}

// TestInitialPickDedupesRepeatedChainEntry pins the safety net the per-
// generation uniqueness flag must NOT remove: a hand-edited chain that repeats
// a model is still deduped. The repeat carries the highest intelligence, so
// without dedupe it would occupy two elite-tier slots and crowd the third
// distinct model out entirely -- that model then receives zero sessions. The
// flag reports the repeat-free chains as unique and skips the dedupe there; a
// repeated chain must still run it.
func TestInitialPickDedupesRepeatedChainEntry(t *testing.T) {
	topK := 3
	chain := []ModelEndpoint{
		{Provider: "pA", Model: "mA", Intelligence: f64(50)},
		{Provider: "pA", Model: "mA", Intelligence: f64(50)}, // the repeat
		{Provider: "pB", Model: "mB", Intelligence: f64(40)},
		{Provider: "pC", Model: "mC", Intelligence: f64(30)},
	}
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"pA": {URL: "https://x", APIKeyEnv: "K"},
			"pB": {URL: "https://x", APIKeyEnv: "K"},
			"pC": {URL: "https://x", APIKeyEnv: "K"},
		},
		Preferences: &Preferences{TopKJitter: &topK},
		Models:      map[string]ModelConfig{"work": {Chain: chain}},
	}
	r := NewRouter(cfg, "")
	t.Cleanup(r.Close)

	counts := map[string]int{}
	const n = 300
	for i := 0; i < n; i++ {
		ep, _ := r.SelectEndpoint("work", fmt.Sprintf("s-%d", i), false, map[string]bool{})
		if ep == nil {
			t.Fatal("no endpoint for new session")
		}
		counts[ep.Key()]++
	}
	// With dedupe the elite tier is the three DISTINCT models and the jitter
	// spreads over all of them. Without it the pA:mA repeat holds the second
	// slot and pC:mC is crowded out of the tier completely.
	if counts["pC:mC"] == 0 {
		t.Errorf("the crowded-out distinct model got zero sessions; the repeated chain was not deduped: %v", counts)
	}
	if counts["pA:mA"] == 0 || counts["pB:mB"] == 0 {
		t.Errorf("a distinct model got zero sessions: %v", counts)
	}
}

// TestChainUniqueFlagPerGeneration pins the uniqueness flag the dedupe skip
// leans on: a chain repeating a model is not unique (dedupe must run), a
// repeat-free chain is unique (dedupe may be skipped), and the bit is pinned to
// the config generation, so a hot reload recomputes instead of reading the
// previous generation's answer.
func TestChainUniqueFlagPerGeneration(t *testing.T) {
	dup := []ModelEndpoint{
		{Provider: "pA", Model: "mA"},
		{Provider: "pA", Model: "mA"},
	}
	clean := []ModelEndpoint{
		{Provider: "pA", Model: "mA"},
		{Provider: "pB", Model: "mB"},
	}
	// Generation 1: "work" repeats a model -> not unique.
	cfg1 := &Config{Models: map[string]ModelConfig{"work": {Chain: dup}}}
	r := NewRouter(cfg1, "")
	t.Cleanup(r.Close)

	r.mu.Lock()
	if r.chainUniqueLocked(cfg1, "work", dup) {
		t.Error("gen1: a chain with a repeated (provider, model) was reported unique")
	}
	r.mu.Unlock()

	// Generation 2 (hot reload): "work" is now repeat-free -> must recompute to
	// unique, not read generation 1's cached false.
	cfg2 := &Config{Models: map[string]ModelConfig{"work": {Chain: clean}}}
	r.mu.Lock()
	r.config.Store(cfg2)
	if !r.chainUniqueLocked(cfg2, "work", clean) {
		t.Error("gen2: a repeat-free chain was reported non-unique (stale generation bit)")
	}
	r.mu.Unlock()
}

func assertAllDepthsUsed(t *testing.T, counts map[int]int, total int, depths ...int) {
	t.Helper()
	for _, d := range depths {
		if counts[d] == 0 {
			t.Errorf("depth %d never used (counts=%v, total=%d)", d, counts, total)
		}
	}
}

// assertWithinTolerance checks each listed depth took within rel of 1/len of
// the total, which is what a hash-based spread should produce.
func assertWithinTolerance(t *testing.T, counts map[int]int, total int, rel float64, depths ...int) {
	t.Helper()
	want := float64(total) / float64(len(depths))
	for _, d := range depths {
		got := float64(counts[d])
		if got == 0 {
			t.Errorf("depth %d got 0 sessions, want ~%.0f", d, want)
			continue
		}
		if dev := (got - want) / want; dev > rel || dev < -rel {
			t.Errorf("depth %d got %d, want ~%.0f (%.0f%% off, tolerance %.0f%%)", d, counts[d], want, dev*100, rel*100)
		}
	}
}

func depthOf(chain []ModelEndpoint, key string) int {
	for i, c := range chain {
		if c.Key() == key {
			return i
		}
	}
	return -1
}

// TestInitialPickConcurrentSameSessionAgrees is the safety property behind
// hashing the session ID instead of using an arrival counter: concurrent
// requests sharing a session ID must all independently compute the SAME
// starting endpoint, so the first burst of a new session never fans out
// across several models.
func TestInitialPickConcurrentSameSessionAgrees(t *testing.T) {
	const topK = 8
	chain := rrChain(20)
	r := rrRouter(t, chain, topK)

	// Many distinct sessions must spread across the tier...
	spread := map[string]bool{}
	for i := 0; i < 500; i++ {
		ep, _ := r.SelectEndpoint("work", fmt.Sprintf("conv-%d", i), false, map[string]bool{})
		if ep != nil {
			spread[ep.Key()] = true
		}
	}
	if len(spread) != topK {
		t.Errorf("500 distinct sessions used %d endpoints (%v), want %d", len(spread), spread, topK)
	}

	// ...but concurrent requests for ONE session must never disagree.
	for trial := 0; trial < 200; trial++ {
		sid := fmt.Sprintf("racy-%d", trial)
		var mu sync.Mutex
		seen := map[string]bool{}
		var wg sync.WaitGroup
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ep, _ := r.SelectEndpoint("work", sid, false, map[string]bool{})
				if ep == nil {
					return
				}
				mu.Lock()
				seen[ep.Key()] = true
				mu.Unlock()
			}()
		}
		wg.Wait()
		if len(seen) != 1 {
			t.Fatalf("session %s: 16 concurrent first requests picked %d different endpoints: %v",
				sid, len(seen), seen)
		}
	}
}
