package main

import (
	"fmt"
	"testing"
	"time"
)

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

func TestSessionRetryBudgetExhaustionNoMigration(t *testing.T) {
	cfg := &Config{
		Providers:   map[string]ProviderConfig{},
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Models: map[string]ModelConfig{
			"work":  {Chain: xcChain("work", 1)},
			"large": {Chain: xcChain("large", 1)},
			"smart": {Chain: xcChain("smart", 1)},
			"fast":  {Chain: xcChain("fast", 1)},
		},
	}
	for _, m := range cfg.Models {
		for _, ep := range m.Chain {
			cfg.Providers[ep.Provider] = ProviderConfig{URL: "https://x", APIKeyEnv: "K"}
		}
	}
	r := NewRouter(cfg, "")
	defer r.Close()

	sessionID := "s1"
	logicalModel := "work"

	// Bind session to work chain
	ep := cfg.Models[logicalModel].Chain[0]
	r.mu.Lock()
	r.sessions[sessionID] = sessionEntry{
		ep:       ep,
		chain:    logicalModel,
		model:    logicalModel,
		lastUsed: time.Now(),
	}
	r.sessionRetryBudget[sessionID] = DefaultSessionRetryBudget
	r.mu.Unlock()

	migrated := r.MigrateSessionOnBudgetExhaustion(sessionID, logicalModel)
	if migrated {
		t.Fatalf("expected cross-chain migration to be disabled (never switch profile)")
	}
}
