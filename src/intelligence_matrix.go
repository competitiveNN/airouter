package main

// intelligence_matrix.go serves the cross-index intelligence matrix as its own
// admin page at /admin/intelligence-matrix, fed by the JSON endpoint at
// /admin/dashboard/intel (the same payload the dashboard's tab used). The page
// is self-contained inline HTML, like the dashboard, so the CSP can stay at
// 'self'.

import (
	"encoding/csv"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// intelMatrixRow is one model's cross-index score row. Scores are pointers so
// an absent index is omitted from JSON and the page renders an em dash.
type intelMatrixRow struct {
	ModelID         string          `json:"model_id"`
	AAScore         *float64        `json:"aa_score,omitempty"`
	ArenaScore      *float64        `json:"arena_score,omitempty"`
	TelperionScore  *float64        `json:"telperion_score,omitempty"`
	BenchLMScore    *float64        `json:"benchlm_score,omitempty"`
	LLMStatsScore   *float64        `json:"llmstats_score,omitempty"`
	OpenEvalsScore  *float64        `json:"openevals_score,omitempty"`
	ObservedIndices int             `json:"observed_indices"`
	Imputed         map[string]bool `json:"imputed,omitempty"`
	Free            bool            `json:"free,omitempty"`
}

type intelMatrixPayload struct {
	FetchedAt string           `json:"fetched_at,omitempty"`
	Models    []intelMatrixRow `json:"models"`
	Source    string           `json:"source,omitempty"`
}

// HandleAdminDashboardIntelData serves the matrix JSON. The full six-index
// matrix is the Python pipeline artifact cross-index-data/scores-matrix.csv
// (written by `fetch-free-models.py --cross-index-report`). When that artifact
// is absent the handler falls back to cross-index-cache.json, which only holds
// the three externally fetched indices (BenchLM, LLM-Stats, OpenEvals); the
// AA/Arena/Telperion cells then render empty rather than failing the page.
func (g *GatewayContext) HandleAdminDashboardIntelData(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}
	dir := filepath.Dir(g.configPath)
	payload := loadIntelMatrix(dir)
	freeSet := freeModelKeys(dir, g.config.Load())
	for i := range payload.Models {
		if freeSet[payload.Models[i].ModelID] {
			payload.Models[i].Free = true
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(payload)
}

func loadIntelMatrix(dir string) intelMatrixPayload {
	if rows, fetchedAt, ok := loadIntelMatrixCSV(filepath.Join(dir, "cross-index-data", "scores-matrix.csv")); ok {
		return intelMatrixPayload{FetchedAt: fetchedAt, Models: rows, Source: "scores-matrix.csv"}
	}
	if rows, fetchedAt, ok := loadIntelMatrixCache(filepath.Join(dir, "cross-index-cache.json")); ok {
		return intelMatrixPayload{FetchedAt: fetchedAt, Models: rows, Source: "cross-index-cache.json"}
	}
	return intelMatrixPayload{Models: []intelMatrixRow{}}
}

func intelParseCell(rec []string, idx map[string]int, col string) (*float64, bool) {
	i, ok := idx[col]
	if !ok || i >= len(rec) {
		return nil, false
	}
	v := strings.TrimSpace(rec[i])
	imputed := strings.HasPrefix(v, "~") // ~ marks an imputed cell in scores-matrix.csv
	v = strings.TrimPrefix(v, "~")
	if v == "" {
		return nil, false
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return nil, false
	}
	if f < 0 {
		f = 0.0 // source indices ship non-negative scales; floor at 0
	}
	return &f, imputed
}

func loadIntelMatrixCSV(path string) ([]intelMatrixRow, string, bool) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", false
	}
	defer f.Close()
	reader := csv.NewReader(f)
	reader.FieldsPerRecord = -1
	header, err := reader.Read()
	if err != nil {
		return nil, "", false
	}
	idx := make(map[string]int, len(header))
	for i, h := range header {
		idx[strings.TrimSpace(h)] = i
	}
	if _, ok := idx["model_key"]; !ok {
		return nil, "", false
	}
	var rows []intelMatrixRow
	for {
		rec, err := reader.Read()
		if err != nil {
			break
		}
		if len(rec) == 0 {
			continue
		}
		row := intelMatrixRow{ModelID: strings.TrimSpace(rec[idx["model_key"]])}
		cols := []struct {
			name string
			dst  **float64
		}{
			{"aa", &row.AAScore},
			{"arena", &row.ArenaScore},
			{"telperion", &row.TelperionScore},
			{"benchlm", &row.BenchLMScore},
			{"llmstats", &row.LLMStatsScore},
			{"openevals", &row.OpenEvalsScore},
		}
		for _, c := range cols {
			v, imputed := intelParseCell(rec, idx, c.name)
			*c.dst = v
			if imputed {
				if row.Imputed == nil {
					row.Imputed = map[string]bool{}
				}
				row.Imputed[c.name] = true
			}
		}
		if i, ok := idx["observed_indices"]; ok && i < len(rec) {
			if n, err := strconv.Atoi(strings.TrimSpace(rec[i])); err == nil {
				row.ObservedIndices = n
			}
		}
		if row.ModelID != "" {
			rows = append(rows, row)
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ModelID < rows[j].ModelID })
	fetchedAt := ""
	if fi, err := os.Stat(path); err == nil {
		fetchedAt = fi.ModTime().UTC().Format(time.RFC3339)
	}
	return rows, fetchedAt, true
}

func loadIntelMatrixCache(path string) ([]intelMatrixRow, string, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, "", false
	}
	var cache struct {
		FetchedAt string                        `json:"fetched_at"`
		Sources   map[string]map[string]float64 `json:"sources"`
	}
	if err := json.Unmarshal(data, &cache); err != nil || cache.Sources == nil {
		return nil, "", false
	}
	models := make(map[string]bool)
	for _, scores := range cache.Sources {
		for m := range scores {
			models[m] = true
		}
	}
	score := func(src, model string) *float64 {
		if m, ok := cache.Sources[src]; ok {
			if v, ok := m[model]; ok {
				f := v
				if f < 0 {
					f = 0.0
				}
				return &f
			}
		}
		return nil
	}
	rows := make([]intelMatrixRow, 0, len(models))
	for m := range models {
		rows = append(rows, intelMatrixRow{
			ModelID:        m,
			BenchLMScore:   score("benchlm", m),
			LLMStatsScore:  score("llmstats", m),
			OpenEvalsScore: score("openevals", m),
		})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ModelID < rows[j].ModelID })
	return rows, cache.FetchedAt, true
}

// freeModelKeys returns the set of matrix (canonical) keys considered free
// tier. It unions two sources so the filter works in any environment:
//   - the gateway's configured chain models (config.yaml), which are the
//     free-tier models actually deployed; and
//   - any free-models artifact the sync pipeline writes (free-models.json,
//     or free-models-cache.json, in the config dir, cross-index-data/, or
//     the documented /tmp/free-models.json), whose model ids are canonicalized
//     the same way the Python pipeline canonicalizes them.
func freeModelKeys(dir string, cfg *Config) map[string]bool {
	out := map[string]bool{}
	if cfg != nil {
		for _, mc := range cfg.Models {
			for _, ep := range mc.Chain {
				if k := canonicalKey(ep.Model); k != "" {
					out[k] = true
				}
			}
		}
	}
	candidates := []string{
		filepath.Join(dir, "free-models.json"),
		filepath.Join(dir, "cross-index-data", "free-models.json"),
		filepath.Join(dir, "free-models-cache.json"),
		filepath.Join(dir, "cross-index-data", "free-models-cache.json"),
		"/tmp/free-models.json",
	}
	for _, p := range candidates {
		data, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var arr []interface{}
		var obj map[string]interface{}
		if json.Unmarshal(data, &obj) == nil {
			if m, ok := obj["models"].([]interface{}); ok {
				arr = m
			} else if m, ok := obj["data"].([]interface{}); ok {
				arr = m
			} else if m, ok := obj["free_models"].([]interface{}); ok {
				arr = m
			}
		}
		if arr == nil {
			_ = json.Unmarshal(data, &arr)
		}
		for _, e := range arr {
			var id string
			switch v := e.(type) {
			case string:
				id = v
			case map[string]interface{}:
				for _, key := range []string{"id", "model", "model_id", "slug"} {
					if s, ok := v[key].(string); ok && s != "" {
						id = s
						break
					}
				}
			}
			if id != "" {
				if k := canonicalKey(id); k != "" {
					out[k] = true
				}
			}
		}
	}
	return out
}

// canonicalKey mirrors Python's canonical_key() in cross_index_impute.py:
// normalize_slug() then an alnum fold, so matrix row keys (already in that
// form) can be matched against raw provider model ids.
func canonicalKey(name string) string {
	s := strings.ToLower(strings.TrimSpace(name))
	if i := strings.Index(s, "/"); i >= 0 {
		s = s[i+1:]
	}
	s = strings.ReplaceAll(s, ".", "-")
	if strings.HasSuffix(s, ":free") {
		s = s[:len(s)-5]
	}
	suffixes := []string{"-chat", "-instruct", "-it", "-free", "-latest", "-max", "-high"}
	changed := true
	for changed && s != "" {
		changed = false
		for _, suf := range suffixes {
			if strings.HasSuffix(s, suf) {
				s = s[:len(s)-len(suf)]
				changed = true
				break
			}
		}
	}
	for strings.Contains(s, "--") {
		s = strings.ReplaceAll(s, "--", "-")
	}
	s = strings.Trim(s, "-_: .")
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		}
	}
	return b.String()
}

const intelligenceMatrixHTML = `<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<title id="pageTitle">AI Router — Intelligence Matrix</title>
<style>
body{font-family:system-ui,sans-serif;margin:0;padding:0;background:#f6f7fb;color:#111}
header{background:#0f172a;color:#fff;padding:1rem 2rem;display:flex;justify-content:space-between;align-items:center}
header h1{margin:0;font-size:1.2rem}
header button{background:#334155;color:#fff;border:none;padding:.5rem 1rem;border-radius:8px;cursor:pointer;font-weight:600}
main{padding:2rem;max-width:1200px;margin:0 auto}
.card{background:#fff;border-radius:12px;box-shadow:0 1px 3px rgba(0,0,0,.1);padding:1.5rem;margin-bottom:1.5rem}
h2{margin-top:0}
table{border-collapse:collapse;width:100%;font-size:.9rem;table-layout:fixed}
th,td{text-align:left;padding:.5rem .75rem;border-bottom:1px solid #e2e8f0;overflow:hidden}
th{color:#64748b;font-weight:600;text-transform:uppercase;font-size:.7rem;letter-spacing:.05em}
th.num,td.num{text-align:center;font-variant-numeric:tabular-nums}
td.num{text-align:center;font-variant-numeric:tabular-nums}
td.clamp,th.clamp{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
td.clamp:hover{overflow:visible;white-space:normal;word-break:break-all}
.pag{display:flex;gap:.5rem;align-items:center;margin-top:.5rem;font-size:.8rem}
.pag button{background:transparent;color:#2563eb;border:1px solid #cbd5e1;padding:.2rem .6rem;border-radius:6px;cursor:pointer}
.pag button:disabled{opacity:.4;cursor:default}
.search-bar{display:flex;gap:.5rem;align-items:center;margin-bottom:.75rem}
.search-bar input[type=search]{flex:1;padding:.45rem .75rem;border:1px solid #cbd5e1;border-radius:8px;outline:none;font:inherit;background:#fff}
.search-bar input[type=search]:focus{border-color:#2563eb;box-shadow:0 0 0 3px rgba(37,99,235,.15)}
#intelSearchClear{background:transparent;color:#94a3b8;border:none;padding:.15rem .5rem;border-radius:6px;cursor:pointer;font-size:1.2rem;line-height:1}
#intelSearchClear:hover{color:#dc2626}
.life{color:#475569;font-size:.8rem}
td.imputed{color:#94a3b8;font-style:italic}
.note{font-size:.78rem;color:#475569;background:#f1f5f9;border-left:3px solid #2563eb;padding:.5rem .75rem;border-radius:4px;margin:.4rem 0}
</style>
</head>
<body>
<header>
  <h1>AI Router — Intelligence Matrix</h1>
  <div style="display:flex;align-items:center;gap:1rem">
    <span id="fetched" style="font-size:.85rem;color:#cbd5e1"></span>
    <button onclick="goDashboard()">Dashboard</button>
  </div>
</header>
<main>
  <div class="card">
    <h2>Intelligence Matrix</h2>
    <p class="note">Cross-index scores for every model across AA, Arena, Telperion, BenchLM, LLM-Stats and OpenEvals. Each column is shown in its <b>source index's native scale</b> (they are not directly comparable across columns; LLM-Stats scores are clamped at 0 — the source ships signed scores — so no column goes below 0); the gateway's single <code>intelligence</code> score is the AA-scale calibrated result after the divergence gate, not this raw matrix. Cells prefixed <code>~</code> were imputed by cross-model proportions (each observer anchor contributes <code>target = anchorTarget &times; rowSource / anchorSource</code>; the cell is the <b>average</b> of all such estimates across every valid model pair); <b>Obs</b> counts the indices actually observed. Use <b>Free tier only</b> to restrict to models returned by <code>fetch-free-models.py</code> (matched by canonical model id against the gateway's configured chains and any <code>free-models.json</code> artifact).</p>
    <div class="search-bar">
      <input type="search" id="intelSearch" placeholder="Filter by model ID" autocomplete="off" spellcheck="false">
      <button id="intelSearchClear" title="Clear search">&times;</button>
    </div>
    <label style="display:flex;align-items:center;gap:.4rem;font-size:.85rem;white-space:nowrap;margin-bottom:.75rem">
      <input type="checkbox" id="freeOnly" checked> Free tier only
    </label>
    <table>
      <thead><tr>
        <th class="clamp">Model</th>
        <th class="num" title="Artificial Analysis intelligence index, AA scale (~3-65)">AA</th>
        <th class="num" title="Arena ELO-style score (native Arena scale)">Arena</th>
        <th class="num" title="Telperion intelligence score (native 0-80 scale)">Telperion</th>
        <th class="num" title="BenchLM display score (native 0-100 scale)">BenchLM</th>
        <th class="num" title="LLM-Stats overall score (signed upstream; floored at 0 in the pipeline and the page)">LLM-Stats</th>
        <th class="num" title="OpenEvals DeepSWE pass rate (0-100)">OpenEvals</th>
        <th class="num" title="Number of indices directly observed for this model">Obs</th>
      </tr></thead>
      <tbody id="intelTable"></tbody>
    </table>
    <div class="pag" id="intelPage"></div>
    <p class="life" id="intelStatus"></p>
  </div>
</main>
<script>
const apiKey = new URLSearchParams(location.search).get('api_key') || prompt('Enter gateway API key for admin:') || '';
async function req(path, opts={}) {
  const headers = Object.assign({'Content-Type':'application/json'}, opts.headers||{});
  if(apiKey) headers['Authorization']='Bearer '+apiKey;
  const res = await fetch(path,{...opts,headers});
  if(!res.ok){ const t=await res.text(); throw new Error(t); }
  return res.headers.get('content-type')?.includes('application/json')? res.json(): res.text();
}
function goDashboard(){
  const u=new URL('/admin/dashboard', location.href);
  if(apiKey) u.searchParams.set('api_key', apiKey);
  window.location.href=u.toString();
}
let intelRows=[];
let filteredRows=[];
let intelPage=0;
const intelPageSize=25;
let freeOnly=true;
function num(v){ return (v===undefined||v===null)?null:Number(v); }
function cell(r, key, v){
  const td=document.createElement('td');
  td.className='num';
  if(v===null||v===undefined){ td.textContent='—'; return td; }
  const imp=!!(r.imputed && r.imputed[key]);
  if(imp){ td.classList.add('imputed'); td.title='Imputed by cross-model proportions (not directly observed)'; }
  td.textContent=(imp?'~':'')+((typeof v==='number')?v.toFixed(1):v);
  return td;
}
function filterRows(){
  const q=document.getElementById('intelSearch').value.trim().toLowerCase();
  filteredRows=intelRows.filter(r=>{
    if(q && !String(r.model_id||'').toLowerCase().includes(q)) return false;
    if(freeOnly && !r.free) return false;
    return true;
  });
  intelPage=0;
  render();
}
function render(){
  const tb=document.getElementById('intelTable');
  tb.innerHTML='';
  const pag=document.getElementById('intelPage');
  if(pag) pag.innerHTML='';
  const totalPages=Math.max(1, Math.ceil(filteredRows.length/intelPageSize));
  if(intelPage>=totalPages) intelPage=totalPages-1;
  if(intelPage<0) intelPage=0;
  const pageRows=filteredRows.slice(intelPage*intelPageSize, intelPage*intelPageSize+intelPageSize);
  for(const r of pageRows){
    const tr=document.createElement('tr');
    const td0=document.createElement('td'); td0.className='clamp'; td0.textContent=r.model_id||'—'; td0.title=r.model_id||''; tr.appendChild(td0);
    tr.appendChild(cell(r,'aa',num(r.aa_score)));
    tr.appendChild(cell(r,'arena',num(r.arena_score)));
    tr.appendChild(cell(r,'telperion',num(r.telperion_score)));
    tr.appendChild(cell(r,'benchlm',num(r.benchlm_score)));
    tr.appendChild(cell(r,'llmstats',num(r.llmstats_score)));
    tr.appendChild(cell(r,'openevals',num(r.openevals_score)));
    const obs=document.createElement('td'); obs.className='num'; obs.textContent=(r.observed_indices===undefined?'—':r.observed_indices); tr.appendChild(obs);
    tb.appendChild(tr);
  }
  if(!filteredRows.length){
    const tr=document.createElement('tr');
    const td=document.createElement('td'); td.colSpan=8; td.textContent='No intelligence data for this filter.'; tr.appendChild(td);
    tb.appendChild(tr);
  }
  if(pag && filteredRows.length>intelPageSize){
    const mk=(label,disabled,fn)=>{ const b=document.createElement('button'); b.textContent=label; b.disabled=disabled; b.onclick=fn; return b; };
    pag.appendChild(mk('Prev', intelPage===0, ()=>{ intelPage--; render(); }));
    const info=document.createElement('span'); info.textContent=(intelPage+1)+'/'+totalPages; pag.appendChild(info);
    pag.appendChild(mk('Next', intelPage>=totalPages-1, ()=>{ intelPage++; render(); }));
  }
  document.getElementById('intelStatus').textContent='Showing '+(filteredRows.length? (intelPage*intelPageSize+1)+'-'+Math.min((intelPage+1)*intelPageSize, filteredRows.length)+' of '+filteredRows.length+' model(s)':'No models');
}
async function refreshIntel(){
  try{
    const d=await req('/admin/dashboard/intel');
    intelRows=(d&&d.models)||[];
    const fa=document.getElementById('fetched');
    if(fa && d&&d.fetched_at) fa.textContent='Data '+new Date(d.fetched_at).toLocaleString();
    filterRows();
  }catch(e){
    document.getElementById('intelStatus').textContent='Error: '+e;
  }
}
document.getElementById('intelSearch').addEventListener('input', filterRows);
document.getElementById('intelSearchClear').onclick=()=>{ document.getElementById('intelSearch').value=''; filterRows(); };
document.getElementById('freeOnly').addEventListener('change', (e)=>{ freeOnly=e.target.checked; filterRows(); });
refreshIntel();
</script>
</body>
</html>
`

// HandleAdminIntelligenceMatrix serves the standalone intelligence matrix page.
func (g *GatewayContext) HandleAdminIntelligenceMatrix(w http.ResponseWriter, r *http.Request) {
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		return
	}
	if r.Method != http.MethodGet {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; object-src 'none'; frame-ancestors 'none'")
	w.Write([]byte(intelligenceMatrixHTML))
}
