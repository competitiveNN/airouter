package main

import (
	"fmt"
	"testing"
	"time"
)

// This file pins the chain-completeness guarantees of the fallback walk, so a
// request can never be trapped in a corner of its chain:
//
//   - A session's fallback is never confined to the depths at or after its
//     starting depth. Whatever depth a session starts at (a new session's
//     first pick is spread across the top-K tier), once its pinned model
//     fails, the walk covers the WHOLE chain, head included.
//   - When every endpoint has been tried in one request, the walk returns
//     nothing rather than cycling back to a model that already failed, and it
//     reports no wait: nothing is time-parked, so the retry loop's own bound
//     is the only thing left.
//   - A new session whose whole elite tier is demoted falls through to the
//     best-scoring model deeper in the chain, rather than failing.
//   - When every endpoint has been tried, the selector returns nil and zero
//     wait so the handler fails fast instead of hammering them again.

// pinSession pins sessionID to ep, the state a session is in after its first
// selection (or after a fallback step re-pinned it).
func pinSession(r *Router, sessionID string, ep ModelEndpoint) {
	r.mu.Lock()
	r.sessions[sessionID] = sessionEntry{ep: ep, lastUsed: time.Now()}
	r.mu.Unlock()
}

// demote records a failure against ep: the state a real 429 or transport error
// leaves behind for the rest of the request's walk.
func demote(r *Router, ep *ModelEndpoint) {
	r.RecordError(ep, 429, "rate limited")
}

// TestFallbackReachesChainHeadFromAnyDepth pins that a session's fallback is
// never confined to a depth-based chunk: whatever depth the session started
// at, once its pinned model fails, the walk reaches the HEAD of the chain --
// including depths the session never tried.
func TestFallbackReachesChainHeadFromAnyDepth(t *testing.T) {
	for d := 0; d < 5; d++ {
		// A fresh router per depth: demotions from an earlier depth must not
		// leak into the next one's expectation.
		chain := rrChain(5)
		r := rrRouter(t, chain, 1) // k=1: deterministic best-first
		sessionID := fmt.Sprintf("session-depth-%d", d)
		pinSession(r, sessionID, chain[d])

		// The pinned model failed in this request's fallback walk, so the
		// request's own tried set retires it and the failure demotes it.
		tried := map[string]bool{chain[d].Key(): true}
		demote(r, &chain[d])

		ep, _ := r.SelectEndpoint("work", sessionID, false, tried)
		if ep == nil {
			t.Fatalf("depth %d: no endpoint after the pinned model failed; the walk must cover the whole chain", d)
		}
		if ep.Key() == chain[d].Key() {
			t.Fatalf("depth %d: fallback returned the failed model %s", d, ep.Key())
		}
		// The walk starts at the head, so depth 0's fallback is the second
		// model and every deeper depth's fallback is the head.
		want := 0
		if d == 0 {
			want = 1
		}
		if ep.Key() != chain[want].Key() {
			t.Fatalf("depth %d: fallback returned %s, want %s -- the walk must reach the head of the chain, not stop at the session's depth", d, ep.Key(), chain[want].Key())
		}
	}
}

// TestFallbackSkipsDemotedHeadToReachTail is the mirror of the elite-tier case
// for an established session: the models at the head of the chain are demoted
// by failures, and the fallback must continue past all of them to the first
// healthy model deeper in the chain.
func TestFallbackSkipsDemotedHeadToReachTail(t *testing.T) {
	chain := rrChain(4)
	r := rrRouter(t, chain, 1)
	sessionID := "head-down"
	pinSession(r, sessionID, chain[0])

	// The first two depths failed and were tried in this request.
	tried := map[string]bool{chain[0].Key(): true, chain[1].Key(): true}
	demote(r, &chain[0])
	demote(r, &chain[1])

	ep, _ := r.SelectEndpoint("work", sessionID, false, tried)
	if ep == nil {
		t.Fatal("no endpoint after the head of the chain went down; the walk must continue past demoted models")
	}
	if ep.Key() != chain[2].Key() {
		t.Fatalf("expected the first model past the demoted head (%s), got %s", chain[2].Key(), ep.Key())
	}
}

// TestFallbackWalkFollowsRankedOrderNotConfiguredOrder pins that the fallback
// walk traverses the LIVE ranked order, not the configured order: an endpoint
// demoted by an earlier request's failure but NOT tried in this request must
// sink below a healthier deeper endpoint, and the walk must pick the healthy
// one. A walk that iterates the configured (or expanded) chain instead of the
// ranked list would return the demoted endpoint here.
func TestFallbackWalkFollowsRankedOrderNotConfiguredOrder(t *testing.T) {
	chain := rrChain(3)
	r := rrRouter(t, chain, 1)
	sessionID := "ranked-walk"
	pinSession(r, sessionID, chain[0])

	// The head failed in this request (tried), and the second endpoint was
	// demoted by an EARLIER request's failure: it is not in this request's
	// tried set, so only the live ranking can sink it below the healthy tail.
	tried := map[string]bool{chain[0].Key(): true}
	demote(r, &chain[1])

	ep, _ := r.SelectEndpoint("work", sessionID, false, tried)
	if ep == nil {
		t.Fatal("no endpoint on the chain")
	}
	if ep.Key() != chain[2].Key() {
		t.Fatalf("expected the healthy deeper model %s, got %s -- the fallback walk must follow the live ranking, not the configured order", chain[2].Key(), ep.Key())
	}
}

// TestSelectEndpointFailsFastAfterAllEndpointsTried pins the
// one-attempt-per-model policy: a session pinned to the LAST model in the
// chain, having tried every endpoint, gets nil (no cycle-back) instead of
// re-trying the first one.
func TestSelectEndpointFailsFastAfterAllEndpointsTried(t *testing.T) {
	chain := rrChain(3)
	r := rrRouter(t, chain, 1)
	sessionID := "no-cycle-back"
	// The session is pinned to the last model in the chain.
	pinSession(r, sessionID, chain[2])

	// Every endpoint has been tried in this request's fallback walk.
	tried := map[string]bool{}
	for i := range chain {
		tried[chain[i].Key()] = true
	}
	demote(r, &chain[1])
	demote(r, &chain[2])

	ep, wait := r.SelectEndpoint("work", sessionID, false, tried)
	if ep != nil {
		t.Fatalf("expected nil (no cycle-back), got %s", ep.Key())
	}
	if wait != 0 {
		t.Fatalf("expected wait=0 (no cycle-back wait), got %v", wait)
	}
}

// TestNewSessionFallsPastTheDemotedTier pins that a request whose elite tier
// (the top-K a new session's first pick is spread across) is fully demoted
// still gets a chance: the initial pick falls through to the best-scoring
// model deeper in the chain instead of failing the request.
func TestNewSessionFallsPastTheDemotedTier(t *testing.T) {
	chain := rrChain(5)
	const k = 2
	r := rrRouter(t, chain, k)

	// The whole elite tier (depths 0 and 1) has failed.
	sessionID := "tier-down"
	demote(r, &chain[0])
	demote(r, &chain[1])

	ep, _ := r.SelectEndpoint("work", sessionID, false, map[string]bool{})
	if ep == nil {
		t.Fatal("expected a deeper model when the elite tier is demoted, got nil")
	}
	if d := depthOf(chain, ep.Key()); d < k || d >= len(chain) {
		t.Fatalf("expected a model past the demoted tier (depth %d+), got depth %d (%s)", k, d, ep.Key())
	}
}

// TestSelectEndpointFullyUnavailableChainIsBounded pins the failure mode when
// every endpoint in the chain has been tried: the router returns nil and zero
// wait (no cycle-back) so the handler fails fast rather than re-hammering
// models that already failed.
func TestSelectEndpointFullyUnavailableChainIsBounded(t *testing.T) {
	chain := rrChain(3)
	r := rrRouter(t, chain, 2)
	sessionID := "all-down"
	for i := range chain {
		demote(r, &chain[i])
	}
	tried := map[string]bool{}
	for i := range chain {
		tried[chain[i].Key()] = true
	}

	ep, wait := r.SelectEndpoint("work", sessionID, false, tried)
	if ep != nil {
		t.Fatalf("expected no endpoint when every endpoint has been tried, got %s", ep.Key())
	}
	if wait != 0 {
		t.Fatalf("expected wait=0 (no cycle-back wait), got %v", wait)
	}
}
