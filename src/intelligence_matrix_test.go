package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func intelTestGateway(t *testing.T) (*GatewayContext, string) {
	t.Helper()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	cfg := &Config{Models: map[string]ModelConfig{
		"work": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}},
	}}
	router := NewRouter(cfg, filepath.Join(dir, "cooldowns.json"))
	proxy := NewProxy(cfg)
	g := NewGatewayContext(router, proxy, cfg, cfgPath, "secret")
	return g, dir
}

func intelGet(t *testing.T, g *GatewayContext, path string, authed bool) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if authed {
		req.Header.Set("Authorization", "Bearer secret")
	}
	w := httptest.NewRecorder()
	g.HandleAdminDashboardIntelData(w, req)
	return w
}

// TestIntelligenceMatrixPageServesHTML pins the standalone page route handler:
// authenticated GET returns the self-contained HTML that fetches the shared
// JSON endpoint; unauthenticated requests fail closed.
func TestIntelligenceMatrixPageServesHTML(t *testing.T) {
	g, _ := intelTestGateway(t)

	if w := intelGet(t, g, "/admin/intelligence-matrix", false); w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated page status = %d, want 401", w.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/admin/intelligence-matrix", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminIntelligenceMatrix(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("page status = %d body %s", w.Code, w.Body.String())
	}
	body := w.Body.String()
	if ct := w.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("Content-Type = %q, want text/html", ct)
	}
	for _, want := range []string{
		"Intelligence Matrix",
		"/admin/dashboard/intel",
		"intelTable",
		"intelSearch",
		"goDashboard()",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("matrix page missing %q", want)
		}
	}
	if strings.Count(body, "<script>") != strings.Count(body, "</script>") {
		t.Errorf("matrix page script tags unbalanced: %d open vs %d close",
			strings.Count(body, "<script>"), strings.Count(body, "</script>"))
	}
	if !strings.Contains(body, "th.num,td.num{text-align:center") && !strings.Contains(body, "td.num{text-align:center") {
		t.Error("numeric matrix headers and cells must be centered")
	}
	if !strings.Contains(body, "td.num{text-align:center") {
		t.Error("numeric matrix values must be centered")
	}
	if got := strings.Count(body, `<th class="num"`); got != 7 {
		t.Errorf("numeric matrix header count = %d, want 7", got)
	}
}

// TestIntelDataFromMatrixCSV exercises the full six-index artifact: the ~
// imputation marker is stripped, empty cells become absent (null) scores, the
// observed count parses, and rows sort by model id.
func TestIntelDataFromMatrixCSV(t *testing.T) {
	g, dir := intelTestGateway(t)
	csvDir := filepath.Join(dir, "cross-index-data")
	if err := os.MkdirAll(csvDir, 0o755); err != nil {
		t.Fatal(err)
	}
	csv := "model_key,aa,arena,telperion,benchlm,llmstats,openevals,observed_indices\n" +
		"beta,28.0,,,,,,1\n" +
		"alpha,35.5,~59.3,61.8,68.2,42.5,~66.7,4\n"
	if err := os.WriteFile(filepath.Join(csvDir, "scores-matrix.csv"), []byte(csv), 0o644); err != nil {
		t.Fatal(err)
	}

	w := intelGet(t, g, "/admin/dashboard/intel", true)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d body %s", w.Code, w.Body.String())
	}
	var payload intelMatrixPayload
	if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode: %v\nbody: %s", err, w.Body.String())
	}
	if payload.Source != "scores-matrix.csv" {
		t.Fatalf("source = %q, want scores-matrix.csv", payload.Source)
	}
	if len(payload.Models) != 2 {
		t.Fatalf("models = %d, want 2", len(payload.Models))
	}
	if payload.Models[0].ModelID != "alpha" || payload.Models[1].ModelID != "beta" {
		t.Fatalf("rows not sorted: %q then %q", payload.Models[0].ModelID, payload.Models[1].ModelID)
	}
	a := payload.Models[0]
	if a.AAScore == nil || *a.AAScore != 35.5 {
		t.Errorf("alpha aa = %v, want 35.5", a.AAScore)
	}
	if a.ArenaScore == nil || *a.ArenaScore != 59.3 {
		t.Errorf("alpha arena = %v, want 59.3 (~ marker stripped)", a.ArenaScore)
	}
	if a.OpenEvalsScore == nil || *a.OpenEvalsScore != 66.7 {
		t.Errorf("alpha openevals = %v, want 66.7", a.OpenEvalsScore)
	}
	if a.ObservedIndices != 4 {
		t.Errorf("alpha observed = %d, want 4", a.ObservedIndices)
	}
	if !a.Imputed["arena"] || !a.Imputed["openevals"] {
		t.Errorf("alpha arena/openevals should be marked imputed, got %+v", a.Imputed)
	}
	if a.Imputed["aa"] || a.Imputed["telperion"] {
		t.Errorf("alpha observed cells must not be marked imputed, got %+v", a.Imputed)
	}
	b := payload.Models[1]
	if b.AAScore == nil || *b.AAScore != 28.0 {
		t.Errorf("beta aa = %v, want 28.0", b.AAScore)
	}
	if b.ArenaScore != nil || b.TelperionScore != nil || b.BenchLMScore != nil ||
		b.LLMStatsScore != nil || b.OpenEvalsScore != nil {
		t.Errorf("beta empty cells must decode to nil, got %+v", b)
	}
	if b.ObservedIndices != 1 {
		t.Errorf("beta observed = %d, want 1", b.ObservedIndices)
	}
}

// TestIntelDataFallsBackToCache covers environments without the CSV report:
// the three externally fetched indices still render from cross-index-cache.json.
func TestIntelDataFallsBackToCache(t *testing.T) {
	g, dir := intelTestGateway(t)
	cache := `{"fetched_at":"2026-12-31T05:09:58Z","sources":{
		"benchlm":{"m1":70.5},
		"llmstats":{"m1":-7.29,"m2":10.0},
		"openevals":{"m2":83.0}
	}}`
	if err := os.WriteFile(filepath.Join(dir, "cross-index-cache.json"), []byte(cache), 0o644); err != nil {
		t.Fatal(err)
	}

	w := intelGet(t, g, "/admin/dashboard/intel", true)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	var payload intelMatrixPayload
	if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if payload.Source != "cross-index-cache.json" {
		t.Fatalf("source = %q, want cross-index-cache.json", payload.Source)
	}
	if len(payload.Models) != 2 || payload.Models[0].ModelID != "m1" || payload.Models[1].ModelID != "m2" {
		t.Fatalf("unexpected rows: %+v", payload.Models)
	}
	m1 := payload.Models[0]
	if m1.BenchLMScore == nil || *m1.BenchLMScore != 70.5 {
		t.Errorf("m1 benchlm = %v, want 70.5", m1.BenchLMScore)
	}
	if m1.LLMStatsScore == nil || *m1.LLMStatsScore != 0.0 {
		t.Errorf("m1 llmstats = %v, want 0.0 (signed upstream, floored at 0)", m1.LLMStatsScore)
	}
	if m1.OpenEvalsScore != nil {
		t.Errorf("m1 openevals = %v, want nil", m1.OpenEvalsScore)
	}
	m2 := payload.Models[1]
	if m2.OpenEvalsScore == nil || *m2.OpenEvalsScore != 83.0 {
		t.Errorf("m2 openevals = %v, want 83.0", m2.OpenEvalsScore)
	}
}

// TestIntelDataEmptyDirReturnsEmptyArray ensures a missing artifact yields a
// JSON array (not null) so the page's .length/.map logic never throws.
func TestIntelDataEmptyDirReturnsEmptyArray(t *testing.T) {
	g, _ := intelTestGateway(t)
	w := intelGet(t, g, "/admin/dashboard/intel", true)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	var payload intelMatrixPayload
	if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if payload.Models == nil {
		t.Fatal("models must be an empty array, not null")
	}
	if len(payload.Models) != 0 {
		t.Fatalf("models = %d, want 0", len(payload.Models))
	}
}

// TestIntelDataMarksFreeTier verifies the free-tier filter's data source: a row
// is free when its canonical key matches a configured chain model OR an id in
// a free-models artifact (free-models.json). Non-free rows stay unmarked.
func TestIntelDataMarksFreeTier(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	cfg := &Config{Models: map[string]ModelConfig{
		"work": {Chain: []ModelEndpoint{{Provider: "p", Model: "Alpha"}}},
	}}
	router := NewRouter(cfg, filepath.Join(dir, "cooldowns.json"))
	proxy := NewProxy(cfg)
	g := NewGatewayContext(router, proxy, cfg, cfgPath, "secret")

	csvDir := filepath.Join(dir, "cross-index-data")
	if err := os.MkdirAll(csvDir, 0o755); err != nil {
		t.Fatal(err)
	}
	csv := "model_key,aa,observed_indices\nalpha,35.5,1\nbeta,28.0,1\ngamma,10.0,1\n"
	if err := os.WriteFile(filepath.Join(csvDir, "scores-matrix.csv"), []byte(csv), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "free-models.json"), []byte(`[{"id":"beta"}]`), 0o644); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard/intel", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboardIntelData(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d body %s", w.Code, w.Body.String())
	}
	var payload intelMatrixPayload
	if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	byID := map[string]bool{}
	for _, r := range payload.Models {
		byID[r.ModelID] = r.Free
	}
	if !byID["alpha"] {
		t.Errorf("alpha (configured chain model) should be free")
	}
	if !byID["beta"] {
		t.Errorf("beta (in free-models.json) should be free")
	}
	if byID["gamma"] {
		t.Errorf("gamma should not be free")
	}
}

// TestIntelDataRequiresAuth guards the JSON endpoint the same way as the page.
func TestIntelDataRequiresAuth(t *testing.T) {
	g, _ := intelTestGateway(t)
	if w := intelGet(t, g, "/admin/dashboard/intel", false); w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", w.Code)
	}
}

// TestDashboardLinksToStandaloneMatrix pins the move from an in-dashboard tab
// to a separate page: the dashboard links to the new route, the old page-5
// tab markup/script is gone, and the pre-existing renderUsageTrend function
// (accidentally deleted by the tab commit) is intact with balanced scripts.
func TestDashboardLinksToStandaloneMatrix(t *testing.T) {
	g, _ := intelTestGateway(t)
	req := httptest.NewRequest(http.MethodGet, "/admin/dashboard", nil)
	req.Header.Set("Authorization", "Bearer secret")
	w := httptest.NewRecorder()
	g.HandleAdminDashboard(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	body := w.Body.String()

	for _, want := range []string{
		"/admin/intelligence-matrix",
		"openIntelMatrix",
		"Intelligence Matrix",
		"function renderUsageTrend(trend){",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("dashboard missing %q", want)
		}
	}
	for _, gone := range []string{
		`id="page-5"`,
		`id="tab-btn-5"`,
		"refreshIntel",
		"renderIntelTable",
	} {
		if strings.Contains(body, gone) {
			t.Errorf("dashboard still carries removed tab artifact %q", gone)
		}
	}
	if strings.Count(body, "<script>") != strings.Count(body, "</script>") {
		t.Errorf("dashboard script tags unbalanced: %d open vs %d close",
			strings.Count(body, "<script>"), strings.Count(body, "</script>"))
	}
}

// TestIntelDataFloorsNegativeCells proves a negative cell can never reach
// the payload: the LLM-Stats source ships signed scores, and both artifact
// paths floor them at 0.
func TestIntelDataFloorsNegativeCells(t *testing.T) {
	g, dir := intelTestGateway(t)
	csvDir := filepath.Join(dir, "cross-index-data")
	if err := os.MkdirAll(csvDir, 0o755); err != nil {
		t.Fatal(err)
	}
	csv := "model_key,aa,arena,telperion,benchlm,llmstats,openevals,observed_indices\n" +
		"neg,35.5,,,,-14.8,,2\n"
	if err := os.WriteFile(filepath.Join(csvDir, "scores-matrix.csv"), []byte(csv), 0o644); err != nil {
		t.Fatal(err)
	}

	w := intelGet(t, g, "/admin/dashboard/intel", true)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d", w.Code)
	}
	var payload intelMatrixPayload
	if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode: %v\nbody: %s", err, w.Body.String())
	}
	if len(payload.Models) != 1 || payload.Models[0].LLMStatsScore == nil {
		t.Fatalf("rows = %+v, want one row with llmstats set", payload.Models)
	}
	if *payload.Models[0].LLMStatsScore != 0.0 {
		t.Errorf("llmstats = %v, want 0.0 (floored)", *payload.Models[0].LLMStatsScore)
	}
}
