package main

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// modifierConfig is the two-provider chain the priority_modifier tests rank:
// pplain and pmod carry the SAME intelligence, so only the static modifier
// can separate them -- which is the whole point of the knob.
func modifierConfig(mod float64) *Config {
	return &Config{
		Providers: map[string]ProviderConfig{
			"pplain": {URL: "https://plain", APIKeyEnv: "K"},
			"pmod":   {URL: "https://mod", APIKeyEnv: "K", PriorityModifier: mod},
		},
		Models: map[string]ModelConfig{
			"work": {Chain: []ModelEndpoint{
				{Provider: "pplain", Model: "m", Intelligence: floatPtr(100)},
				{Provider: "pmod", Model: "m", Intelligence: floatPtr(100)},
			}},
		},
	}
}

func modifierEP(provider string) *ModelEndpoint {
	return &ModelEndpoint{Provider: provider, Model: "m", Intelligence: floatPtr(100)}
}

// A modifier below 1 demotes its provider under an equal peer, one above 1
// promotes it above one, and either way it scales the score exactly.
func TestPriorityModifierScalesTheScore(t *testing.T) {
	for _, tc := range []struct {
		name string
		mod  float64
		want float64 // pmod score relative to pplain
	}{
		{"demote", 0.5, 0.5},
		{"neutral", 1, 1},
		{"promote", 2, 2},
		{"promote hard", 10, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRouter(modifierConfig(tc.mod), "")
			defer r.Close()
			plain := r.PriorityScore(modifierEP("pplain"))
			modded := r.PriorityScore(modifierEP("pmod"))
			if plain == 0 {
				t.Fatal("plain provider scored zero; the fixture is broken")
			}
			if modded != plain*tc.want {
				t.Fatalf("modifier %v: score = %v, want %v (plain %v scaled)",
					tc.mod, modded, plain*tc.want, plain)
			}
			if got := r.ScoreBreakdown(modifierEP("pmod")).PriorityModifier; got != tc.mod {
				t.Fatalf("breakdown priority_modifier = %v, want %v", got, tc.mod)
			}
			if got := r.ScoreBreakdown(modifierEP("pplain")).PriorityModifier; got != 1 {
				t.Fatalf("unconfigured provider's priority_modifier = %v, want neutral 1", got)
			}
		})
	}
}

// The modifier moves the SELECTION, not just the published number: with
// top_k_jitter 1 the first pick is strictly best-first, so a promoted peer
// must win and a demoted one must lose against an equal-intelligence chain.
func TestPriorityModifierDecidesTheFirstPick(t *testing.T) {
	for _, tc := range []struct {
		name string
		mod  float64
		want string
	}{
		{"promoted peer wins", 2, "pmod"},
		{"demoted peer loses", 0.5, "pplain"},
		{"unset keeps configured order", 0, "pplain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := modifierConfig(tc.mod)
			cfg.Preferences = &Preferences{TopKJitter: intPtr(1)}
			r := NewRouter(cfg, "")
			defer r.Close()
			ep, _ := r.SelectEndpoint("work", "brand-new-session", false, map[string]bool{})
			if ep == nil {
				t.Fatal("selection returned nil")
			}
			if ep.Provider != tc.want {
				t.Fatalf("first pick = %v, want %v (modifier %v)", ep.Provider, tc.want, tc.mod)
			}
		})
	}
}

// The modifier composes with the live factors instead of replacing them: a
// promoted provider whose success rate collapses must still sink below the
// plain peer it was promoted above -- it is a standing multiplier, never a
// shield against observed failure.
func TestPriorityModifierDoesNotShieldFailures(t *testing.T) {
	r := NewRouter(modifierConfig(10), "")
	defer r.Close()
	boosted := modifierEP("pmod")
	plain := modifierEP("pplain")
	if r.PriorityScore(boosted) <= r.PriorityScore(plain) {
		t.Fatal("fixture broken: a 10x modifier must outscore the plain peer")
	}
	// maxSuccessRequests failures = full success-rate weight (1.0): the rate
	// is 0, floored to minSuccessRatio, and the promoted provider must still
	// sink below the plain peer.
	for i := 0; i < maxSuccessRequests; i++ {
		r.RecordError(boosted, 500, "boom")
	}
	if got, want := r.PriorityScore(boosted), r.PriorityScore(plain); got >= want {
		t.Fatalf("boosted-but-failing score = %v, want below plain %v: "+
			"the modifier must not shield an endpoint from its own failures", got, want)
	}
}

// An unset modifier leaves the score exactly where it was: byte-for-byte the
// pre-knob arithmetic, host penalty included.
func TestPriorityModifierUnsetIsNeutral(t *testing.T) {
	r := NewRouter(modifierConfig(0), "")
	defer r.Close()
	ep := modifierEP("pmod")
	want := endpointPriorityScore(ep, 3, 1, defaultTPS, 0.8, 1.0)
	if got := endpointPriorityScore(ep, 3, 1, defaultTPS, 0.8, 0); got != want {
		t.Fatalf("score with modifier 0 = %v, want neutral %v", got, want)
	}
	for i := 0; i < 3; i++ {
		r.RecordError(ep, 500, "boom")
	}
	r.RecordSuccess(ep)
	r.RecordSuccess(ep)
	r.RecordSuccess(ep)
	if got := r.PriorityScore(ep); got != endpointPriorityScore(ep, 3, 3, defaultTPS, 1.0, 1.0) {
		t.Fatalf("live score = %v, want the unmodified arithmetic", got)
	}
}

// The resolver is total: it runs inside the ranking on every selection, so
// no config shape -- nil, missing provider, unset, zero, negative, NaN --
// may poison a score or take the router down. Only validate() may refuse a
// config, and it does so for the negative/non-finite/oversized cases.
func TestProviderPriorityModifierResolution(t *testing.T) {
	cfg := func(mod float64) *Config {
		return &Config{Providers: map[string]ProviderConfig{
			"p": {URL: "https://x", APIKeyEnv: "K", PriorityModifier: mod},
		}}
	}
	for _, tc := range []struct {
		name string
		cfg  *Config
		prov string
		want float64
	}{
		{"nil config", nil, "p", 1},
		{"missing provider", cfg(2), "nope", 1},
		{"unset", cfg(0), "p", 1},
		{"negative", cfg(-3), "p", 1},
		{"NaN", cfg(math.NaN()), "p", 1},
		{"+Inf", cfg(math.Inf(1)), "p", 1},
		{"-Inf", cfg(math.Inf(-1)), "p", 1},
		{"at bound", cfg(maxPriorityModifier), "p", maxPriorityModifier},
		{"past bound clamps", cfg(500), "p", maxPriorityModifier},
		{"demote", cfg(0.25), "p", 0.25},
		{"promote", cfg(2.5), "p", 2.5},
	} {
		if got := ProviderPriorityModifier(tc.cfg, tc.prov); got != tc.want {
			t.Errorf("%s: ProviderPriorityModifier = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestProviderStaticCacheMergedResolution pins the merged per-provider static
// cache: the host key and the priority modifier ride in ONE map entry, so a
// lookup must return exactly the pair the two-map cache used to produce. Every
// provider shape must resolve identically -- URL + modifier, EMPTY url +
// modifier (neutral host key, configured modifier kept), URL with no modifier
// (neutral 1.0), a provider absent from the config, and a nil config. It also
// pins URL normalization and the per-generation rebuild: a config swap must not
// read the previous generation's modifier.
func TestProviderStaticCacheMergedResolution(t *testing.T) {
	static := func(r *Router, cfg *Config, provider string) (string, float64) {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return r.providerStaticLocked(cfg, provider)
	}

	// URL normalization: scheme/host/path, trailing slash and case folded.
	cfg := &Config{Providers: map[string]ProviderConfig{
		"pmod":   {URL: "https://Upstage.invalid/API/", APIKeyEnv: "K", PriorityModifier: 2.5},
		"pempty": {URL: "", APIKeyEnv: "K", PriorityModifier: 0.5},
		"pnomod": {URL: "https://plain", APIKeyEnv: "K"},
	}}
	r := NewRouter(cfg, "")
	defer r.Close()

	type want struct {
		host string
		mod  float64
	}
	for _, tc := range []struct {
		name string
		cfg  *Config
		prov string
		w    want
	}{
		{"url + modifier", cfg, "pmod", want{"host:https://upstage.invalid/api", 2.5}},
		{"empty url keeps modifier", cfg, "pempty", want{"", 0.5}},
		{"url without modifier is neutral", cfg, "pnomod", want{"host:https://plain", 1.0}},
		{"absent provider", cfg, "nope", want{"", 1.0}},
		{"nil config", nil, "pmod", want{"", 1.0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, mod := static(r, tc.cfg, tc.prov)
			if host != tc.w.host || mod != tc.w.mod {
				t.Fatalf("providerStaticLocked(%q) = (%q, %v), want (%q, %v)",
					tc.prov, host, mod, tc.w.host, tc.w.mod)
			}
		})
	}

	// Per-generation rebuild: swapping the config pointer must not read the
	// previous generation's modifier.
	old := cfg
	reloaded := &Config{Providers: map[string]ProviderConfig{
		"pmod": {URL: "https://upstage.invalid/api", APIKeyEnv: "K", PriorityModifier: 7.0},
	}}
	r.config.Store(reloaded)
	if host, mod := static(r, reloaded, "pmod"); host != "host:https://upstage.invalid/api" || mod != 7.0 {
		t.Fatalf("after reload: (%q, %v), want (host, 7): stale generation read", host, mod)
	}
	// The old generation's cache must still answer from its own pointer.
	if host, mod := static(r, old, "pmod"); host != "host:https://upstage.invalid/api" || mod != 2.5 {
		t.Fatalf("old generation: (%q, %v), want (host, 2.5)", host, mod)
	}
}

// The steady-state ranking skips the per-provider modifier resolution when
// EVERY provider resolves to the neutral 1.0, so the bit that says so must be
// exactly right: unset, zero, negative and non-finite modifiers all resolve
// neutrally, any real modifier clears the bit, and a config reload rebuilds
// it. A provider absent from the config resolves neutrally too, so the bit
// speaks for the whole chain.
func TestRankStaticsNeutralBit(t *testing.T) {
	neutralCfg := func(mods map[string]float64) *Config {
		providers := map[string]ProviderConfig{}
		for name, m := range mods {
			providers[name] = ProviderConfig{URL: "https://" + name, PriorityModifier: m}
		}
		return &Config{Providers: providers, Models: map[string]ModelConfig{}}
	}
	for _, tc := range []struct {
		name string
		mods map[string]float64
		want bool
	}{
		{"all unset", map[string]float64{"a": 0}, true},
		{"explicit neutral", map[string]float64{"a": 1}, true},
		{"negative is unresolved", map[string]float64{"a": -2}, true},
		{"nan is unresolved", map[string]float64{"a": math.NaN()}, true},
		{"infinite is unresolved", map[string]float64{"a": math.Inf(1)}, true},
		{"no providers at all", map[string]float64{}, true},
		{"promoted", map[string]float64{"a": 2}, false},
		{"demoted", map[string]float64{"a": 0.5}, false},
		{"one of many", map[string]float64{"a": 1, "b": 3}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRouter(neutralCfg(tc.mods), "")
			defer r.Close()
			if got := r.providerCache(r.config.Load()).allModifiersNeutral; got != tc.want {
				t.Fatalf("allModifiersNeutral = %v, want %v", got, tc.want)
			}
		})
	}

	// Per-generation rebuild: swapping the config pointer recomputes the bit,
	// so a promoted provider in the new generation is never read as neutral
	// (and a demoted one is never read as promoted).
	r := NewRouter(neutralCfg(map[string]float64{"a": 0}), "")
	defer r.Close()
	if !r.providerCache(r.config.Load()).allModifiersNeutral {
		t.Fatal("all-neutral config did not set the neutral bit")
	}
	promoted := neutralCfg(map[string]float64{"a": 4})
	r.config.Store(promoted)
	if r.providerCache(r.config.Load()).allModifiersNeutral {
		t.Fatal("a promoted provider in the new generation still reads as neutral")
	}
}

// The ranking's steady state resolves each provider's static modifier once
// per pass. When every provider resolves to the neutral 1.0 the pass skips
// that resolution entirely -- but only when the bit that says so is right.
// This pins the observable consequence: a promoted provider still wins the
// first pick against an equal-intelligence peer, and a demoted one still
// loses.
func TestRankNeutralBitKeepsTheModifierApplied(t *testing.T) {
	for _, tc := range []struct {
		name string
		mod  float64
		want string
	}{
		{"promoted peer wins", 2, "pmod"},
		{"demoted peer loses", 0.5, "pplain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := modifierConfig(tc.mod)
			cfg.Preferences = &Preferences{TopKJitter: intPtr(1)}
			r := NewRouter(cfg, "")
			defer r.Close()
			if r.providerCache(r.config.Load()).allModifiersNeutral {
				t.Fatalf("a %v modifier must not read as neutral", tc.mod)
			}
			ep, _ := r.SelectEndpoint("work", "brand-new-session", false, map[string]bool{})
			if ep == nil {
				t.Fatal("selection returned nil")
			}
			if ep.Provider != tc.want {
				t.Fatalf("first pick = %v, want %v (modifier %v)", ep.Provider, tc.want, tc.mod)
			}
		})
	}
}

func TestPriorityModifierValidation(t *testing.T) {
	base := func(mod float64) *Config {
		return &Config{
			Providers: map[string]ProviderConfig{
				"p": {URL: "https://x", APIKeyEnv: "K", PriorityModifier: mod},
			},
			Models: map[string]ModelConfig{
				"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}},
			},
		}
	}
	for _, mod := range []float64{0, 0.5, 1, 2.5, maxPriorityModifier} {
		if err := base(mod).validate(); err != nil {
			t.Errorf("modifier %v: validate() = %v, want nil", mod, err)
		}
	}
	for _, mod := range []float64{-1, -0.001, math.NaN(), math.Inf(1), math.Inf(-1),
		maxPriorityModifier + 0.001, 1e9} {
		err := base(mod).validate()
		if err == nil {
			t.Errorf("modifier %v: validate() accepted it, want an error", mod)
		} else if !strings.Contains(err.Error(), "priority_modifier") {
			t.Errorf("modifier %v: error %q must name priority_modifier", mod, err)
		}
	}
}

// The knob survives the file: it parses from YAML, is not dropped by a
// load/validate/marshal round trip, and an explicit 1 is the neutral value
// the resolver reports for an unset provider.
func TestPriorityModifierYamlRoundTrip(t *testing.T) {
	raw := `
providers:
  p:
    url: https://x
    api_key_env: K
    priority_modifier: 1.75
models:
  smart:
    chain:
      - provider: p
        model: m
`
	var cfg Config
	if err := yaml.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := cfg.validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if got := ProviderPriorityModifier(&cfg, "p"); got != 1.75 {
		t.Fatalf("loaded priority_modifier resolves to %v, want 1.75", got)
	}
	data, err := yaml.Marshal(&cfg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(data), "priority_modifier: 1.75") {
		t.Fatalf("marshalled config lost priority_modifier:\n%s", data)
	}

	// LoadConfig refuses a config whose modifier is out of range, the same
	// as any other invalid provider field.
	dir := t.TempDir()
	bad := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(bad, []byte(`
providers:
  p:
    url: https://x
    api_key_env: K
    priority_modifier: -2
models:
  smart:
    chain:
      - provider: p
        model: m
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(bad); err == nil {
		t.Fatal("LoadConfig accepted a negative priority_modifier")
	} else if !strings.Contains(err.Error(), "priority_modifier") {
		t.Errorf("LoadConfig error = %v, want it to name priority_modifier", err)
	}
}
