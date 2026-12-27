package main

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// boostCfg is a two-endpoint chain the priority_boost tests rank: identical
// intelligence, so any ranking difference is the boost alone.
func boostCfg() *Config {
	intel := 50.0
	return &Config{
		Providers: map[string]ProviderConfig{
			"pa": {URL: "https://a.example/v1", APIKeyEnv: "KA"},
			"pb": {URL: "https://b.example/v1", APIKeyEnv: "KB"},
		},
		Models: map[string]ModelConfig{
			"work": {Chain: []ModelEndpoint{
				{Provider: "pa", Model: "ma", Intelligence: &intel},
				{Provider: "pb", Model: "mb", Intelligence: &intel},
			}},
		},
	}
}

func boostEP(cfg *Config, provider, model string) ModelEndpoint {
	for _, ep := range cfg.Models["work"].Chain {
		if ep.Provider == provider && ep.Model == model {
			return ep
		}
	}
	return ModelEndpoint{}
}

// TestPriorityBoostAddsToTheScore pins the arithmetic: the boost is a fixed
// offset on top of the dynamic product, and a negative one subtracts.
func TestPriorityBoostAddsToTheScore(t *testing.T) {
	cfg := boostCfg()
	plain := boostEP(cfg, "pa", "ma")
	boosted := boostEP(cfg, "pb", "mb")
	boosted.PriorityBoost = 7.5
	baseWAN := endpointPriorityScore(&plain, 10, 0, 40, 1.0, 1.0)
	got := endpointPriorityScore(&boosted, 10, 0, 40, 1.0, 1.0)
	if got != baseWAN+7.5 {
		t.Fatalf("score with boost = %v, want dynamic %v + 7.5", got, baseWAN)
	}
	boosted.PriorityBoost = -3
	if got := endpointPriorityScore(&boosted, 10, 0, 40, 1.0, 1.0); got != baseWAN-3 {
		t.Fatalf("negative boost score = %v, want %v", got, baseWAN-3)
	}
	// The breakdown publishes the same offset the selector added.
	b := endpointScoreBreakdown(boosted, 10, 0, 40, 1.0, 1.0)
	if b.PriorityBoost != -3 || b.Score != baseWAN-3 {
		t.Fatalf("breakdown boost/score = %v/%v, want -3/%v", b.PriorityBoost, b.Score, baseWAN-3)
	}
}

// TestPriorityBoostDecidesTheFirstPick: a positive boost on the second
// configured endpoint outranks an equal-intelligence twin, and a negative
// boost sinks the first configured one below it.
func TestPriorityBoostDecidesTheFirstPick(t *testing.T) {
	cfg := boostCfg()
	cfg.Models["work"] = ModelConfig{Chain: []ModelEndpoint{
		cfg.Models["work"].Chain[0], cfg.Models["work"].Chain[1],
	}}
	cfg.Models["work"].Chain[1].PriorityBoost = 25
	r := NewRouter(cfg, t.TempDir()+"/cooldowns.json")
	if got := r.PriorityScore(&ModelEndpoint{Provider: "pb", Model: "mb", Intelligence: cfg.Models["work"].Chain[0].Intelligence, PriorityBoost: 25}); got <= 0 {
		t.Fatalf("boosted endpoint score = %v, want > 0", got)
	}
	ep, _ := r.SelectEndpoint("work", "sess-boost", false, nil)
	if ep == nil || ep.Provider != "pb" {
		t.Fatalf("first pick = %+v, want pb (boosted) ahead of equal pa", ep)
	}
	// Negative boost now: pb sinks below pa.
	cfg.Models["work"].Chain[1].PriorityBoost = -500
	r2 := NewRouter(cfg, t.TempDir()+"/cooldowns.json")
	ep2, _ := r2.SelectEndpoint("work", "sess-boost", false, nil)
	if ep2 == nil || ep2.Provider != "pa" {
		t.Fatalf("first pick with negative boost = %+v, want pa", ep2)
	}
}

// TestPriorityBoostValidation mirrors priority_modifier's: finite and
// bounded, or the config is refused.
func TestPriorityBoostValidation(t *testing.T) {
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), maxPriorityBoost + 0.001, -maxPriorityBoost - 0.001} {
		cfg := boostCfg()
		cfg.Models["work"].Chain[0].PriorityBoost = bad
		if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "priority_boost") {
			t.Fatalf("boost %v: want a priority_boost validation error, got %v", bad, err)
		}
	}
	for _, good := range []float64{0, 1, -1, 7.5, maxPriorityBoost, -maxPriorityBoost} {
		cfg := boostCfg()
		cfg.Models["work"].Chain[0].PriorityBoost = good
		if err := cfg.validate(); err != nil {
			t.Fatalf("boost %v: unexpected validation error %v", good, err)
		}
	}
	// YAML round-trip: the field persists under priority_boost and omitted
	// when zero.
	cfg := boostCfg()
	cfg.Models["work"].Chain[0].PriorityBoost = -12.5
	path := t.TempDir() + "/c.yaml"
	if err := SaveConfig(path, cfg); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	if !strings.Contains(string(raw), "priority_boost: -12.5") {
		t.Fatalf("saved config lost priority_boost:\n%s", raw)
	}
	loaded, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.Models["work"].Chain[0].PriorityBoost; got != -12.5 {
		t.Fatalf("reloaded priority_boost = %v, want -12.5", got)
	}
}

// HandleAdminPriorityBoost: POST persists the boost into config.yaml and the
// live config; DELETE clears it; bad values and unknown endpoints are refused.
func TestHandleAdminPriorityBoostSetClearAndValidate(t *testing.T) {
	g := dashboardTestGateway(t, boostCfg())

	post := func(body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/admin/priority?api_key=secret", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		g.HandleAdminPriorityBoost(w, req)
		return w
	}

	// Set +15 on pb/mb.
	w := post(map[string]any{"model": "work", "provider": "pb", "model_id": "mb", "boost": 15.0})
	if w.Code != http.StatusOK {
		t.Fatalf("POST boost status = %d body %s", w.Code, w.Body.String())
	}
	cfg := g.config.Load()
	if got := boostEP(cfg, "pb", "mb").PriorityBoost; got != 15 {
		t.Fatalf("live config boost = %v, want 15", got)
	}
	// Persisted to disk (config.yaml in the gateway's temp path).
	raw, err := os.ReadFile(g.configPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "priority_boost: 15") {
		t.Fatalf("config.yaml does not carry priority_boost: 15:\n%s", raw)
	}
	// The score the selector sees now includes it.
	ep := boostEP(cfg, "pb", "mb")
	if s := g.router.ScoreBreakdown(&ep).PriorityBoost; s != 15 {
		t.Fatalf("breakdown priority_boost = %v, want 15", s)
	}

	// Unknown endpoint -> 404; out-of-range -> 400; unauthenticated -> 401.
	if w := post(map[string]any{"model": "work", "provider": "pb", "model_id": "nope", "boost": 1.0}); w.Code != http.StatusNotFound {
		t.Fatalf("unknown endpoint status = %d, want 404 (%s)", w.Code, w.Body.String())
	}
	if w := post(map[string]any{"model": "work", "provider": "pb", "model_id": "mb", "boost": maxPriorityBoost + 1}); w.Code != http.StatusBadRequest {
		t.Fatalf("oversized boost status = %d, want 400", w.Code)
	}
	req := httptest.NewRequest(http.MethodPost, "/admin/priority", strings.NewReader(`{"model":"work","provider":"pb","model_id":"mb","boost":1}`))
	w = httptest.NewRecorder()
	g.HandleAdminPriorityBoost(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", w.Code)
	}

	// DELETE clears back to neutral (omitted from YAML).
	b, _ := json.Marshal(map[string]any{"model": "work", "provider": "pb", "model_id": "mb"})
	req = httptest.NewRequest(http.MethodDelete, "/admin/priority?api_key=secret", bytes.NewReader(b))
	w = httptest.NewRecorder()
	g.HandleAdminPriorityBoost(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("DELETE boost status = %d body %s", w.Code, w.Body.String())
	}
	if got := boostEP(g.config.Load(), "pb", "mb").PriorityBoost; got != 0 {
		t.Fatalf("after DELETE boost = %v, want 0", got)
	}
	raw, _ = os.ReadFile(g.configPath)
	if strings.Contains(string(raw), "priority_boost") {
		t.Fatalf("cleared boost still in config.yaml:\n%s", raw)
	}
}

// TestDashboardHasNoRoutingPrioritiesPage pins the removal: no page-4, no
// tab, no editor script — and the boost editor lives on the chain rows.
func TestDashboardHasNoRoutingPrioritiesPage(t *testing.T) {
	g := dashboardTestGateway(t, boostCfg())
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	body := w.Body.String()
	// Routing Priorities must be gone entirely (page, tab, editor scripts,
	// containers).
	for _, gone := range []string{"Routing Priorities", "#priorities", "loadChainsEditorData", "priorityListContainer", "saveChainsChanges", "moveChainItem"} {
		if strings.Contains(body, gone) {
			t.Errorf("dashboard still carries %q — the Routing Priorities page must be gone", gone)
		}
	}
	// The Usage Analytics tab is the new fourth tab; its page and controls must
	// exist. Note the dashboard is now 4 tabs, so tab-btn-4/page-4 are the
	// Usage page, not a stale Routing Priorities page — assert them positively
	// instead of as forbidden literals.
	for _, wantTab := range []string{"tab-btn-4", "page-4", "switchTab(4)", "Usage Analytics", "usageProvider", "refreshUsage", "All providers"} {
		if !strings.Contains(body, wantTab) {
			t.Errorf("dashboard missing %q — the Usage Analytics tab is absent", wantTab)
		}
	}
	for _, gone := range []string{"Command Code Usage Analytics", "value=\"commandcode\"", "usageProviderAll"} {
		if strings.Contains(body, gone) {
			t.Errorf("dashboard still carries %q — usage page should default to all providers with no provider-specific title", gone)
		}
	}
	for _, want := range []string{"buildBoostControl", "/admin/priority", "priority_boost", "boost-apply", "splitEndpointKey"} {
		if !strings.Contains(body, want) {
			t.Errorf("dashboard missing %q — the per-endpoint boost control is gone", want)
		}
	}
}

// TestDashboardChainRowTopLineAndErrorToggle pins the chain-row layout: the
// boost control rides on the .top line right-aligned beside the score (in
// .top's child order it follows .score, and its CSS carries margin-left:auto
// against the flex row), its old full-width row of its own is gone, the error
// count prints as a span on the same line as the last-error message, and the
// error text starts hidden behind the Chains section's toggle.
func TestDashboardChainRowTopLineAndErrorToggle(t *testing.T) {
	g := dashboardTestGateway(t, boostCfg())
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	body := w.Body.String()
	// The boost control is built into the top row, after the score.
	if !strings.Contains(body, "top.appendChild(buildBoostControl(ch.model, ep))") {
		t.Error("the boost control is not built into the .top row")
	}
	if strings.Contains(body, "entry.appendChild(buildBoostControl(ch.model, ep))") {
		t.Error("the boost control still renders as its own row under the breakdown")
	}
	if !strings.Contains(body, ".chainrow .boostctl{margin-left:auto") {
		t.Error("the boost control is not right-aligned on the top line")
	}
	// One error line: count span leads, message follows.
	if !strings.Contains(body, "el('span','errcount','err '+count)") ||
		!strings.Contains(body, "el('span','msg',ep.last_error)") {
		t.Error("the error line does not carry the count span beside the message")
	}
	// Hidden by default behind the section toggle, re-applied each render.
	for _, want := range []string{"id=\"errToggle\"", "aria-pressed=\"false\"", "Hide errors", "Show errors", "function toggleChainErrors()", "showChainErrors?'':'hide-err'", "#chains.hide-err .errmsg{display:none}"} {
		if !strings.Contains(body, want) {
			t.Errorf("dashboard missing %q — the error toggle is gone", want)
		}
	}
}
