package main

import (
	"testing"
)

// TestRouterSkipSameHostMarksEverySiblingKey pins the mechanism that keeps a
// dead HOST from eating a request's whole fallback budget.
//
// Key groups (nvidia/nvidia2/nvidia3, commandcode/commandcode2) intentionally
// sit next to each other in a chain so a 429 on one key falls through to its
// sibling. They also share one upstream URL, so when the host itself is
// unreachable each sibling is a guaranteed repeat of the same timeout. The
// per-request skip must retire the whole group and leave other providers alone.
func TestRouterSkipSameHostMarksEverySiblingKey(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"nv1":   {URL: "https://integrate.api.nvidia.com/v1"},
			"nv2":   {URL: "https://integrate.api.nvidia.com/v1/"},
			"nv3":   {URL: "https://INTEGRATE.api.nvidia.com/v1"},
			"other": {URL: "https://api.kilocode.ai/v1"},
			"empty": {},
		},
		Models: map[string]ModelConfig{
			"work": {Chain: []ModelEndpoint{
				{Provider: "nv1", Model: "m"},
				{Provider: "nv1", Model: "m-sibling"},
				{Provider: "nv2", Model: "m"},
				{Provider: "nv3", Model: "m"},
				{Provider: "other", Model: "m"},
			}},
			"fast": {Chain: []ModelEndpoint{
				{Provider: "empty", Model: "m"},
				{Provider: "nv2", Model: "m2"},
			}},
		},
	}
	r := NewRouter(cfg, "")
	defer r.Close()

	tried := map[string]bool{}
	r.SkipSameHost(ModelEndpoint{Provider: "nv1", Model: "m"}, tried)

	for _, key := range []string{"nv1:m", "nv1:m-sibling", "nv2:m", "nv3:m", "nv2:m2"} {
		if !tried[key] {
			t.Errorf("%s shares the failing host and must be skipped for this request", key)
		}
	}
	for _, key := range []string{"other:m", "empty:m"} {
		if tried[key] {
			t.Errorf("%s does not share the failing host and must stay eligible", key)
		}
	}
}

// TestRouterSkipSameHostIsANoOpForUnknownProviders keeps the skip from
// panicking or retiring unrelated endpoints when the config has no record of
// the provider (a hot reload can remove one mid-request).
func TestRouterSkipSameHostIsANoOpForUnknownProviders(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"other": {URL: "https://api.kilocode.ai/v1"},
		},
		Models: map[string]ModelConfig{
			"work": {Chain: []ModelEndpoint{{Provider: "other", Model: "m"}}},
		},
	}
	r := NewRouter(cfg, "")
	defer r.Close()

	tried := map[string]bool{}
	r.SkipSameHost(ModelEndpoint{Provider: "gone", Model: "m"}, tried)
	if len(tried) != 0 {
		t.Fatalf("an unknown provider must not skip anything, got %v", tried)
	}
}

// TestRouterPenalizeHostBacksOffTheWholeUpstream pins the persistent half of
// the host-level backoff. SkipSameHost only retires an upstream for the request
// that saw the failure; a NEW request would otherwise pick the same silent host
// again (a fresh session's first pick) and spend its whole budget on one
// attempt timeout.
//
// Every endpoint is equally intelligent here on purpose: the ONLY thing that can
// reorder this chain is the host penalty, so the assertion is about the
// penalty and not about a ranking the config already settled.
func TestRouterPenalizeHostBacksOffTheWholeUpstream(t *testing.T) {
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"nv1":   {URL: "https://integrate.api.nvidia.com/v1"},
			"nv2":   {URL: "https://integrate.api.nvidia.com/v1/"},
			"other": {URL: "https://api.kilo.ai/v1"},
		},
		Models: map[string]ModelConfig{
			"work": {Chain: []ModelEndpoint{
				{Provider: "nv1", Model: "a", Intelligence: floatPtr(100)},
				{Provider: "nv2", Model: "b", Intelligence: floatPtr(100)},
				{Provider: "other", Model: "c", Intelligence: floatPtr(100)},
			}},
		},
	}
	r := NewRouter(cfg, "")
	defer r.Close()

	pick := func(session string, tried map[string]bool) string {
		ep, _ := r.SelectEndpoint("work", session, false, tried)
		if ep == nil {
			return ""
		}
		return ep.Key()
	}

	// Without the host backoff, the adjacent sibling key is the next pick.
	if got := pick("s1", map[string]bool{"nv1:a": true}); got != "nv2:b" {
		t.Fatalf("want the sibling key nv2:b, got %q", got)
	}

	r.PenalizeHost(ModelEndpoint{Provider: "nv1", Model: "a"},
		"upstream attempt timed out after 25s: context deadline exceeded")
	if got := pick("s2", map[string]bool{"nv1:a": true}); got != "other:c" {
		t.Fatalf("a host-level timeout must retire every key on that upstream, got %q", got)
	}

	// Any success on the host lifts the backoff at once.
	r.RecordSuccess(&ModelEndpoint{Provider: "nv2", Model: "b"})
	if got := pick("s3", map[string]bool{"nv1:a": true}); got != "nv2:b" {
		t.Fatalf("a success on the host must clear its backoff, got %q", got)
	}
}

// TestRankPenaltySteadyAndIncidentStates pins rankPenaltyLocked's two paths. In
// the steady state (no host errors) every provider resolves to (1.0, its static
// modifier) and the per-pass memo is bypassed entirely, so a repeated provider
// is stable. In the incident case (a penalized host) every provider on that host
// carries the penalty and resolves identically, other hosts stay neutral, and
// the static modifier still rides through.
func TestRankPenaltySteadyAndIncidentStates(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"nv1":   {URL: "https://integrate.api.nvidia.com/v1", PriorityModifier: 1.5},
			"nv2":   {URL: "https://integrate.api.nvidia.com/v1/", PriorityModifier: 1.5},
			"other": {URL: "https://api.kilo.ai/v1"},
		},
		Models: map[string]ModelConfig{"work": {Chain: []ModelEndpoint{
			{Provider: "nv1", Model: "a"}, {Provider: "nv2", Model: "b"}, {Provider: "other", Model: "c"},
		}}},
	}
	r := NewRouter(cfg, "")
	t.Cleanup(r.Close)

	rank := func(provider string) (float64, float64) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.rankPenaltyLocked(r.config.Load(), provider)
	}

	// Steady state: no host errors. Penalties neutral, modifiers from config.
	if p, m := rank("nv1"); p != 1.0 || m != 1.5 {
		t.Errorf("steady nv1 = (%v, %v), want (1, 1.5)", p, m)
	}
	if p, m := rank("nv2"); p != 1.0 || m != 1.5 {
		t.Errorf("steady nv2 = (%v, %v), want (1, 1.5)", p, m)
	}
	if p, m := rank("other"); p != 1.0 || m != 1.0 {
		t.Errorf("steady other = (%v, %v), want (1, 1)", p, m)
	}

	// Incident case: penalize the nvidia host. PenalizeHost takes the lock
	// itself, so it runs outside the rank helper.
	r.PenalizeHost(ModelEndpoint{Provider: "nv1", Model: "a"}, "i/o timeout")

	p1, m1 := rank("nv1")
	p2, m2 := rank("nv2")
	po, _ := rank("other")
	if p1 >= 1.0 || p2 >= 1.0 {
		t.Errorf("incident: nvidia-host penalties = (%v, %v), want < 1", p1, p2)
	}
	if p1 != p2 {
		t.Errorf("incident: same-host providers diverged (%v vs %v)", p1, p2)
	}
	if po != 1.0 {
		t.Errorf("incident: other-host penalty = %v, want 1", po)
	}
	if m1 != 1.5 || m2 != 1.5 {
		t.Errorf("incident: modifiers = (%v, %v), want (1.5, 1.5)", m1, m2)
	}
}
