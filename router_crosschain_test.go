package main

import (
	"fmt"
	"testing"
	"time"
)

// This file pins the cross-chain session failover: the property that a
// session whose own chain has run dry is MOVED to another chain, and stays
// there, instead of failing on every turn.
//
// The failure it closes is not theoretical. A chain runs dry whenever every
// endpoint in it is on cooldown (a 429 with a Retry-After, a 404 whose
// cooldown is seven days), ineligible for the request (no vision support for
// a vision request), or already tried and failed in the current request. The
// session used to be pinned to that chain for its whole life, so a session
// that happened to start during a provider-wide outage never recovered: every
// turn re-entered the dead chain and failed, even though the other three
// chains in the same config were serving traffic happily.
//
// The chains here cover DISJOINT endpoints on purpose. A chain that shares
// endpoints with another cannot answer "which chain served this", and the
// whole question is which chain served it.

// xcChain builds n endpoints under one provider. The model name carries the
// provider, so every endpoint key is unique across the four chains.
func xcChain(provider string, n int) []ModelEndpoint {
	chain := make([]ModelEndpoint, 0, n)
	for i := 0; i < n; i++ {
		chain = append(chain, ModelEndpoint{
			Provider: provider,
			Model:    fmt.Sprintf("%s-%d", provider, i),
		})
	}
	return chain
}

// xcRouter builds a router whose four logical chains cover disjoint
// endpoints, so a selection can be attributed to the chain that served it.
func xcRouter(t *testing.T) *Router {
	t.Helper()
	cfg := &Config{
		Providers:   map[string]ProviderConfig{},
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Models: map[string]ModelConfig{
			"smart": {Chain: xcChain("smart", 2)},
			"work":  {Chain: xcChain("work", 2)},
			"large": {Chain: xcChain("large", 2)},
			"fast":  {Chain: xcChain("fast", 1)},
		},
	}
	for _, model := range cfg.Models {
		for _, ep := range model.Chain {
			cfg.Providers[ep.Provider] = ProviderConfig{URL: "https://x", APIKeyEnv: "K"}
		}
	}
	r := NewRouter(cfg, "")
	t.Cleanup(r.Close)
	return r
}

// xcExhaust returns a per-request tried set that already contains every
// endpoint of the named chains: the state a real walk leaves behind once those
// chains have failed, which is what now forces a cross-chain failover. There is
// no cooldown to wait out any more, so exhaustion is the only trigger.
func xcExhaust(r *Router, names ...string) map[string]bool {
	tried := map[string]bool{}
	for _, name := range names {
		chain := r.Config().Models[name].Chain
		for i := range chain {
			tried[chain[i].Key()] = true
		}
	}
	return tried
}

// xcChainOf reports which logical chain owns ep.
func xcChainOf(r *Router, ep *ModelEndpoint) string {
	for name, model := range r.Config().Models {
		for _, c := range model.Chain {
			if c.Key() == ep.Key() {
				return name
			}
		}
	}
	return ""
}

// xcSessionChain reports the chain a session is currently pinned to.
func xcSessionChain(r *Router, sessionID string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessions[sessionID].chain
}

// TestChainExhaustionFailsOverToAnotherChain is the core requirement: a
// session whose own chain has no endpoint left to try is served by another
// chain, and is RE-PINNED onto it.
func TestChainExhaustionFailsOverToAnotherChain(t *testing.T) {
	r := xcRouter(t)

	ep, _ := r.SelectEndpoint("smart", "swap", false, xcExhaust(r, "smart"))
	if ep == nil {
		t.Fatal("expected the session to be served by another chain, got no endpoint")
	}
	served := xcChainOf(r, ep)
	if served == "smart" {
		t.Fatalf("expected a substitute chain, got the dead chain %s", served)
	}
	// The swap must be DURABLE: the session is pinned onto the chain that is
	// actually serving it, so the next turn does not re-descend into the dead
	// chain and fail all over again.
	if got := xcSessionChain(r, "swap"); got != served {
		t.Fatalf("session is pinned to chain %q but is served by %q: the swap did not stick", got, served)
	}
}

// TestFailedOverSessionKeepsItsSubstituteChain pins the durability from the
// other side: the NEXT turn of the same session must still be served by the
// substitute chain. A swap that is re-derived on every request would re-enter
// the dead chain each turn and fail indefinitely, which is the exact failure
// this feature exists to remove.
func TestFailedOverSessionKeepsItsSubstituteChain(t *testing.T) {
	r := xcRouter(t)

	first, _ := r.SelectEndpoint("smart", "sticky-swap", false, xcExhaust(r, "smart"))
	if first == nil {
		t.Fatal("expected the session to be served by a substitute chain")
	}
	firstChain := xcChainOf(r, first)

	second, _ := r.SelectEndpoint("smart", "sticky-swap", false, nil)
	if second == nil {
		t.Fatal("expected the session to keep its substitute chain on the next turn")
	}
	if got := xcChainOf(r, second); got != firstChain {
		t.Fatalf("the session moved from %s back to %s: the swap must survive the next turn", firstChain, got)
	}
}

// TestSessionKeepsSwappingChainsUntilOneWorks pins that the failover is not a
// single swap: every chain that runs dry is abandoned in turn, so the session
// keeps moving until it lands on a chain whose models work.
func TestSessionKeepsSwappingChainsUntilOneWorks(t *testing.T) {
	r := xcRouter(t)

	ep, _ := r.SelectEndpoint("smart", "keep-swapping", false, xcExhaust(r, "smart", "work"))
	if ep == nil {
		t.Fatal("expected the session to be served by the next working chain")
	}
	if got := xcChainOf(r, ep); got != "large" {
		t.Fatalf("expected the session to land on `large`, got %s", got)
	}

	// `large` runs dry as well: the session must swap AGAIN rather than
	// stay on a dead chain or fail the request.
	next, _ := r.SelectEndpoint("smart", "keep-swapping", false,
		xcExhaust(r, "smart", "work", "large"))
	if next == nil {
		t.Fatal("expected the session to swap on to the next working chain")
	}
	if got := xcChainOf(r, next); got != "fast" {
		t.Fatalf("expected the session to swap on to `fast`, got %s", got)
	}
}

// TestClientModelChangeWinsOverTheFailedOverChain pins the distinction the
// durable swap depends on: a client that asks for a DIFFERENT model is making
// a new request target, not continuing a stale failover, so the newly
// requested chain must win over the chain the session failed over to.
func TestClientModelChangeWinsOverTheFailedOverChain(t *testing.T) {
	r := xcRouter(t)

	if _, _ = r.SelectEndpoint("smart", "new-target", false, xcExhaust(r, "smart")); false {
		t.Fatal("unreachable")
	}
	// The session must have failed over to a REAL substitute chain first:
	// without a swap there is no durable substitute to override, and the
	// distinction this test is about would not exist.
	switch got := xcSessionChain(r, "new-target"); got {
	case "smart", "":
		t.Fatalf("expected the session to fail over to a substitute chain, it is pinned to %q", got)
	}

	ep, _ := r.SelectEndpoint("fast", "new-target", false, nil)
	if ep == nil {
		t.Fatal("expected an endpoint for the newly requested model")
	}
	if got := xcChainOf(r, ep); got != "fast" {
		t.Fatalf("expected the newly requested chain `fast` to win, got %s", got)
	}
}

// TestLegacySessionEntryWithoutChainStaysSticky pins that a session entry
// written before cross-chain failover existed -- one that carries neither a
// chain nor a model -- keeps its sticky endpoint. A legacy entry is bound to
// the chain the client is asking for now, which is exactly the behaviour
// before the failover existed.
func TestLegacySessionEntryWithoutChainStaysSticky(t *testing.T) {
	r := xcRouter(t)
	chain := r.Config().Models["smart"].Chain

	r.mu.Lock()
	r.sessions["legacy"] = sessionEntry{ep: chain[1], lastUsed: time.Now()}
	r.mu.Unlock()

	ep, _ := r.SelectEndpoint("smart", "legacy", false, nil)
	if ep == nil {
		t.Fatal("expected the legacy session to be served")
	}
	if ep.Key() != chain[1].Key() {
		t.Fatalf("the legacy session moved from %s to %s: a legacy entry must keep its sticky endpoint", chain[1].Key(), ep.Key())
	}
	// The normalised entry must keep serving the same endpoint afterwards.
	ep2, _ := r.SelectEndpoint("smart", "legacy", false, nil)
	if ep2 == nil || ep2.Key() != chain[1].Key() {
		t.Fatalf("the legacy session moved on the next turn: got %v, want %s", ep2, chain[1].Key())
	}
}

// TestAllChainsDemotedStillServeTheBestEndpoint pins what replaced the
// shortest-wait contract: nothing is time-parked any more, so a chain full of
// failures is still served rather than reported as a 503 the caller has to wait
// out. The selector reports a wait of zero because there is no wait to report:
// the request retries, and the retry is bounded by maxAttempts and the shared
// wall-clock budget rather than by a cooldown table.
func TestAllChainsDemotedStillServeTheBestEndpoint(t *testing.T) {
	r := xcRouter(t)
	for _, name := range []string{"smart", "work", "large", "fast"} {
		chain := r.Config().Models[name].Chain
		for i := range chain {
			r.RecordError(&chain[i], 429, "failed")
		}
	}

	ep, wait := r.SelectEndpoint("smart", "shortest", false, nil)
	if ep == nil {
		t.Fatal("expected the best demoted endpoint, got none: demotion must " +
			"never empty a chain")
	}
	if wait != 0 {
		t.Errorf("wait = %v, want 0: there is no cooldown left to report", wait)
	}
	if got := xcChainOf(r, ep); got != "smart" {
		t.Errorf("served from %s, want the requested chain smart", got)
	}
	// Every endpoint has the same error count, so equal scores keep configured
	// order and the walk is deterministic: the session's first failure goes to
	// the chain's second endpoint, not back to the one that just failed.
	tried := map[string]bool{ep.Key(): true}
	next, _ := r.SelectEndpoint("smart", "shortest", false, tried)
	if next == nil {
		t.Fatal("no second endpoint in a chain that still has members")
	}
	if next.Key() == ep.Key() {
		t.Error("the walk returned the endpoint this request already tried")
	}
}

// TestSubstituteChainOrderPutsTheSmallContextChainLast pins the order the
// substitute chains are consulted in. It is a policy, not an implementation
// detail: `fast` holds the smallest models and therefore the smallest context
// windows, so it is reached only after every chain that can carry a large
// prompt is out of the running. `work` leads because it is the broadest
// general pool, and `smart` follows `large` because in the shipped config it
// is a subset of `work` and would be exhausted whenever `work` is.
func TestSubstituteChainOrderPutsTheSmallContextChainLast(t *testing.T) {
	want := []string{"work", "large", "smart", "fast"}
	if len(substituteChains) != len(want) {
		t.Fatalf("substitute chain order is %v, want %v", substituteChains, want)
	}
	for i, name := range want {
		if substituteChains[i] != name {
			t.Fatalf("substitute chain %d is %q, want %q (the whole order is %v)", i, substituteChains[i], name, substituteChains)
		}
	}
}

// TestFailoverDoesNotReEnterTheDeadChainWithinARequest pins that the walk
// inside one request does not come back to the chain that was abandoned: the
// request moves on and stays moved.
func TestFailoverDoesNotReEnterTheDeadChainWithinARequest(t *testing.T) {
	r := xcRouter(t)

	ep, _ := r.SelectEndpoint("smart", "within-request", false, xcExhaust(r, "smart"))
	if ep == nil {
		t.Fatal("expected the session to be served by a substitute chain")
	}
	served := xcChainOf(r, ep)

	// The request's fallback walk continues after the first endpoint failed.
	tried := map[string]bool{ep.Key(): true}
	next, _ := r.SelectEndpoint("smart", "within-request", false, tried)
	if next == nil {
		t.Fatal("expected a further endpoint for the same request")
	}
	if got := xcChainOf(r, next); got == "smart" {
		t.Fatalf("the walk re-entered the abandoned chain %s", got)
	}
	if got := xcChainOf(r, next); got != served {
		t.Fatalf("the walk left the chain the session had moved to: %s -> %s", served, got)
	}
}

// TestCrossChainFailoverPrioritizesSmarterModels pins the requirement that
// when a session fails over from one chain to another, the substitute chain's
// endpoints are tried in intelligence-descending order, regardless of their
// order in config.yaml. Regression: out-of-order entries could cause a lower-
// intelligence model to be tried before a higher-intelligence one.
func TestCrossChainFailoverPrioritizesSmarterModels(t *testing.T) {
	cfg := &Config{
		Providers:   map[string]ProviderConfig{},
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "smart", Model: "smart-0", Intelligence: f64(10.0)},
			}},
			"large": {Chain: []ModelEndpoint{
				{Provider: "large", Model: "low", Intelligence: f64(5.0)},
				{Provider: "large", Model: "high", Intelligence: f64(15.0)},
			}},
		},
	}
	for _, m := range cfg.Models {
		for _, ep := range m.Chain {
			cfg.Providers[ep.Provider] = ProviderConfig{URL: "https://x", APIKeyEnv: "K"}
		}
	}
	r := NewRouter(cfg, "")
	defer r.Close()

	// Run the smart chain dry so the session fails over to large.
	ep, _ := r.SelectEndpoint("smart", "swap-smart", false, xcExhaust(r, "smart"))
	if ep == nil {
		t.Fatal("expected failover to large, got nil")
	}
	if ep.Model != "high" {
		t.Fatalf("expected smarter model 'high' (15.0) to be tried first, got %q (intelligence %.1f)",
			ep.Model, *ep.Intelligence)
	}
}
