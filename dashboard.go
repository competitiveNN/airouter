package main

// dashboard.go adds a web dashboard to the airouter gateway.
//
// The dashboard is served at /admin/dashboard and is split into three
// pages, all fed from a single JSON payload fetched at /admin/dashboard/data:
//
//   - Inflight & Chains: the models serving sessions right now, then each
//     logical model's configured endpoints with how many are currently eligible.
//   - Leaderboards: speed, volume, failure-rate and session leaders over a
//     selectable window (1d or 7d, matching the ring retention).
//   - Endpoint Errors & SQLite Stats: the raw endpoint-error table (the
//     operator surface for clearing recorded errors) and a read-only dump of
//     every table in the SQLite state database (priorities/TPS, sticky sessions
//     and meta), so the persisted state is visible without opening cooldowns.db.
//
// The page refreshes on a 30 s timer so an operator can leave it open.

// dashboardHTML is the multi-page dashboard. It is a const string so the
// gate's tree-fingerprint check sees it inline: the page is self-contained
// (no external assets) so the CSP can stay at 'self' and there is nothing
// for a dependency auditor to review.
const dashboardHTML = `<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<title id="pageTitle">AI Router Dashboard</title>
<style>
body{font-family:system-ui,sans-serif;margin:0;padding:0;background:#f6f7fb;color:#111}
header{background:#0f172a;color:#fff;padding:1rem 2rem;display:flex;justify-content:space-between;align-items:center}
nav.tabs{background:#1e293b;padding:0.5rem 2rem;display:flex;gap:1rem}
nav.tabs button{background:transparent;color:#94a3b8;border:none;padding:.5rem 1rem;border-radius:6px;cursor:pointer;font-weight:600;font-size:.9rem}
nav.tabs button.active{background:#2563eb;color:#fff}
main{padding:2rem;max-width:1200px;margin:0 auto}
.page{display:none}
.page.active{display:block}
.card{background:#fff;border-radius:12px;box-shadow:0 1px 3px rgba(0,0,0,.1);padding:1.5rem;margin-bottom:1.5rem}
h2{margin-top:0}
button.action{background:#2563eb;color:#fff;border:none;padding:.6rem 1rem;border-radius:8px;cursor:pointer;margin-right:.5rem}
button.action:disabled{opacity:.5}
button.wsel{background:transparent;color:#64748b;border:1px solid #cbd5e1;padding:.4rem .8rem;border-radius:6px;cursor:pointer}
button.wsel.on{background:#2563eb;color:#fff;border-color:#2563eb}
table{border-collapse:collapse;width:100%;font-size:.9rem;table-layout:fixed}
th,td{text-align:left;padding:.5rem .75rem;border-bottom:1px solid #e2e8f0;overflow:hidden}
th{color:#64748b;font-weight:600;text-transform:uppercase;font-size:.7rem;letter-spacing:.05em}
td.num{text-align:right;font-variant-numeric:tabular-nums}
td.clamp,th.clamp{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
td.clamp:hover{overflow:visible;white-space:normal;word-break:break-all}
.pag{display:flex;gap:.5rem;align-items:center;margin-top:.5rem;font-size:.8rem}
.pag button{background:transparent;color:#2563eb;border:1px solid #cbd5e1;padding:.2rem .6rem;border-radius:6px;cursor:pointer}
.pag button:disabled{opacity:.4;cursor:default}
.search-bar{display:flex;gap:.5rem;align-items:center;margin-bottom:.75rem}
.search-bar input[type=search]{flex:1;padding:.45rem .75rem;border:1px solid #cbd5e1;border-radius:8px;outline:none;font:inherit;background:#fff}
.search-bar input[type=search]:focus{border-color:#2563eb;box-shadow:0 0 0 3px rgba(37,99,235,.15)}
#errorSearchClear{display:none;background:transparent;color:#94a3b8;border:none;padding:.15rem .5rem;border-radius:6px;cursor:pointer;font-size:1.2rem;line-height:1}
#errorSearchClear:hover{color:#dc2626}
@media(max-width:600px){.search-bar{flex-direction:column;align-items:stretch}#errorSearchClear{align-self:flex-end}}
details.tree{margin:.4rem 0}
details.tree>summary{cursor:pointer;font-weight:600;padding:.3rem 0}
details.tree[open]>summary{margin-bottom:.3rem}
.chain{margin-bottom:1.25rem}
.chainhead{display:flex;gap:.5rem;align-items:baseline;margin-bottom:.4rem}
.chainhead b{min-width:5rem}
.eps{display:grid;grid-template-columns:repeat(auto-fill,minmax(15rem,1fr));gap:.35rem .6rem}
/* The chain card is one unified vertical list per profile: every member of
   the chain is a row, ranked by its live priority score, with the score and
   the breakdown of the sub-values behind it on the row itself. */
.chainlist{display:flex;flex-direction:column;gap:.35rem}
.chainrow{display:flex;flex-direction:column;gap:.3rem;padding:.5rem .7rem;border:1px solid #e2e8f0;border-radius:8px;background:#fff}
.chainrow .top{display:flex;align-items:baseline;gap:.5rem}
.chainrow .rank{font-family:ui-monospace,monospace;font-size:.72rem;color:#94a3b8;min-width:1.4rem;text-align:right;flex:none}
.chainrow .pnm{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-family:ui-monospace,monospace;font-size:.8rem;color:#1e293b}
.chainrow .score{font-variant-numeric:tabular-nums;font-weight:700;font-size:.95rem;color:#0f172a;white-space:nowrap}
.chainrow .breakdown{display:flex;flex-wrap:wrap;gap:.2rem .4rem;font-size:.7rem;color:#64748b}
.chainrow .metric{background:#f1f5f9;border-radius:4px;padding:.1rem .35rem;white-space:nowrap;font-family:ui-monospace,monospace}
.chainrow .metric .mk{color:#94a3b8;margin-right:.25rem}
.chainrow .metric .mv{color:#334155;font-weight:600}
.chainrow .formula{font-family:ui-monospace,monospace;font-size:.72rem;color:#475569}
.chainrow .errmsg{font-size:.72rem;color:#b45309;word-break:break-word}
.pill{display:flex;align-items:baseline;gap:.4rem;padding:.15rem .5rem;border-radius:999px;font-size:.75rem;font-family:ui-monospace,monospace}
.pill .pnm{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.pill .pct{white-space:nowrap}
.pill.ok{background:#dcfce7;color:#166534}
.pill.no{background:#fee2e2;color:#991b1b}
.pill.demoted{background:#fef9c3;color:#854d0e}
.pill.tor-ready{background:#dcfce7;color:#166534}
.pill.tor-bootstrap{background:#fef9c3;color:#854d0e}
.pill.tor-unreachable{background:#fee2e2;color:#991b1b}
.pill.tor-disabled{background:#e2e8f0;color:#64748b}
.sum{color:#64748b;font-size:.85rem;margin-left:auto}
.life{color:#475569;font-size:.8rem}
.sessions{margin:.4rem 0 .8rem 1rem;padding-left:.75rem;border-left:2px solid #e2e8f0;display:none}
.session{display:flex;gap:.5rem;align-items:baseline;padding:.1rem 0;font-size:.78rem;flex-wrap:wrap}
.session .sid{font-family:ui-monospace,monospace;color:#334155;min-width:6rem;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.session .ep{color:#64748b;min-width:8rem;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:1.5rem}
@media(max-width:900px){.grid{grid-template-columns:1fr}}
.rate{font-variant-numeric:tabular-nums;font-weight:600}
.badge{display:inline-block;padding:.2rem .5rem;font-size:.75rem;border-radius:4px;background:#e2e8f0;color:#334155;margin-right:.4rem}

.priority-list{display:flex;flex-direction:column;gap:.5rem;margin-top:.75rem}
.priority-item{display:flex;align-items:center;gap:.75rem;padding:.75rem 1rem;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;cursor:grab;transition:background .15s, border-color .15s}
.priority-item:active{cursor:grabbing}
.priority-item.dragging{opacity:.4;background:#e2e8f0}
.priority-item.drag-over{border-color:#2563eb;background:#eff6ff}
.priority-handle{color:#94a3b8;font-size:1.2rem;cursor:grab;user-select:none;padding:0 .25rem}
.priority-num-input{width:4rem;padding:.4rem .5rem;font-family:ui-monospace,monospace;font-size:.9rem;border:1px solid #cbd5e1;border-radius:6px;text-align:center}
.priority-meta{flex:1;min-width:0}
.priority-prov{font-weight:600;color:#1e293b;font-size:.9rem}
.priority-model{color:#64748b;font-size:.85rem;font-family:ui-monospace,monospace}
.priority-badges{display:flex;gap:.5rem;align-items:center}
.priority-badge{font-size:.7rem;padding:.15rem .5rem;border-radius:999px;background:#e2e8f0;color:#334155}
.priority-error-banner{background:#fee2e2;color:#991b1b;padding:.75rem 1rem;border-radius:8px;margin-bottom:1rem;display:none;align-items:center;justify-content:space-between}

</style>
</head>
<body>
<header>
  <h1 id="pageHeader">AI Router Dashboard</h1>
  <div style="display:flex;align-items:center;gap:1rem">
    <span id="configUpdated" style="font-size:.85rem;color:#cbd5e1"></span>
    <span id="status" style="font-size:.85rem;color:#94a3b8"></span>
    <button class="action" onclick="switchTab(4); history.pushState(null, '', '#priorities');" style="background:#0284c7">Routing Priorities</button>
    <button class="action" onclick="openConfigEditor()" style="background:#334155">Config Editor</button>
  </div>
</header>
<nav class="tabs">
  <button id="tab-btn-1" class="active" onclick="switchTab(1)">Inflight &amp; Chains</button>
  <button id="tab-btn-2" onclick="switchTab(2)">Leaderboards</button>
  <button id="tab-btn-3" onclick="switchTab(3)">Endpoint Errors &amp; SQLite Stats</button>
  <button id="tab-btn-4" onclick="switchTab(4)">Routing Priorities</button>
</nav>
<main>

<!-- PAGE 1: Chains & Inflight -->
<div id="page-1" class="page active">
  <div class="card">
    <h2>Inflight</h2>
    <p>Models currently generating tokens for a live session, how many sessions each is serving, and cumulative lifetime. A session that has produced no token yet is not counted: a model whose whole chain refused the request is not busy.</p>
    <div id="inflight"></div>
  </div>
  <div class="card">
    <h2>Chains</h2>
    <p>Each profile's fallback chain as one vertical list, ranked by live priority score (intelligence &times; tps &times; success rate, host-penalized). Every entry carries its score and the breakdown of the sub-values behind it. A recorded error only lowers an endpoint's success rate; it never takes the endpoint out of the chain, so the last error is shown for diagnosis, not as a gate.</p>
    <div id="chains"></div>
  </div>

</div>

<!-- PAGE 4: Routing Priorities -->
<div id="page-4" class="page">
  <div class="card">
    <h2>Model Routing Priorities &amp; Chains</h2>
    <p>Seamlessly manage and reorder model fallback hierarchies through manual drag-and-drop or direct numerical priority inputs. Changes synchronize instantly with the backend configuration.</p>
    <div id="priorityErrorBanner" class="priority-error-banner">
      <span id="priorityErrorText"></span>
      <button onclick="dismissPriorityError()" style="background:transparent;border:none;color:#991b1b;cursor:pointer;font-weight:600">Dismiss</button>
    </div>
    <div style="display:flex;gap:1rem;align-items:center;margin-bottom:1rem;flex-wrap:wrap">
      <label for="modelProfileSelect" style="font-weight:600;font-size:.9rem">Logical Model:</label>
      <select id="modelProfileSelect" onchange="switchModelProfile(this.value)" style="padding:.5rem .75rem;border:1px solid #cbd5e1;border-radius:8px;font:inherit;background:#fff;min-width:12rem"></select>
      <button class="action" onclick="saveChainsChanges()" id="saveChainsBtn" disabled style="background:#166534">Save Changes</button>
      <button class="action secondary" onclick="resetChainsChanges()" id="resetChainsBtn" disabled style="background:#64748b">Discard</button>
      <span id="chainsStatus" style="font-size:.85rem;color:#64748b"></span>
    </div>
    <div id="priorityListContainer"></div>
  </div>
</div>


<!-- PAGE 2: Leaderboards -->
<div id="page-2" class="page">
  <div class="card">
    <h2>Leaderboards <span id="wsel" style="margin-left:1rem"></span></h2>
    <div class="grid">
      <div>
        <h3>Fastest (tokens/s)</h3>
        <table><thead><tr><th class="clamp">Endpoint</th><th>Tok/s</th><th>Tokens</th><th>p50</th><th>p95</th><th>p99</th></tr></thead>
        <tbody id="speed"></tbody></table>
        <div class="pag" id="speed-pag"></div>
      </div>
      <div>
        <h3>Most requests</h3>
        <table><thead><tr><th class="clamp">Endpoint</th><th>Req/s</th><th>Requests</th></tr></thead>
        <tbody id="volume"></tbody></table>
        <div class="pag" id="volume-pag"></div>
      </div>
      <div>
        <h3>Highest failure rate</h3>
        <table><thead><tr><th class="clamp">Endpoint</th><th>Fail %</th><th>Failures</th></tr></thead>
        <tbody id="failures"></tbody></table>
        <div class="pag" id="failures-pag"></div>
      </div>
      <div>
        <h3>Most sessions</h3>
        <table><thead><tr><th class="clamp">Endpoint</th><th>Sessions</th></tr></thead>
        <tbody id="sessions"></tbody></table>
        <div class="pag" id="sessions-pag"></div>
      </div>
    </div>
  </div>
<div class="card">
  <h2>Proxy sources (highest failure rate)</h2>
  <p>Proxy list sources ranked by the share of their proxies that have failed.</p>
  <table><thead><tr><th class="clamp">Source</th><th>Total</th><th>Failed</th><th>Fail %</th></tr></thead><tbody id="proxySources"></tbody></table>
</div>

<div class="card">
  <h2>Tor instances</h2>
  <p>Each spawned Tor daemon and its bootstrap state. When instances are not <code>ready</code>, proxied requests route through circuits Tor has not finished building and may fail or hang; that is expected for the first minutes after startup.</p>
  <table><thead><tr><th class="clamp">Instance</th><th>State</th><th>Bootstrap</th><th>Down until</th><th>Last error</th><th>Started</th></tr></thead><tbody id="torInstances"></tbody></table>
</div>
</div>

<!-- PAGE 3: Endpoint Errors & SQLite Stats -->
<div id="page-3" class="page">
  <div class="card">
    <h2>Endpoint Errors</h2>
    <p>Endpoints with recorded errors. Each failure lowers the endpoint's success rate, and each success lifts it back; nothing is time-parked. Check entries to clear.</p>
    <div class="search-bar" id="errorSearchBar">
      <input type="search" id="errorSearch" placeholder="Filter errors by model, provider, or error text" autocomplete="off" spellcheck="false">
      <button id="errorSearchClear" class="wsel" title="Clear search">×</button>
      <span id="errorCount" class="life"></span>
    </div>
    <div id="cooldowns"></div>
    <div id="cooldownActions" style="margin-top:.75rem;display:none">
      <button id="clearSelected" class="action" disabled>Clear selected</button>
      <button id="selectAll" class="wsel" onclick="toggleSelectAll()">Select all</button>
    </div>
  </div>
  <div class="card">
    <h2>SQLite Store Statistics (cooldowns.db)</h2>
    <p>Read-only view of the persisted priorities (TPS) table.</p>
    <div id="sqliteMeta" style="margin-bottom:1rem"></div>
    <h3>Priorities Table (TPS)</h3>
    <table><thead><tr><th class="clamp">Key</th><th>TPS</th></tr></thead><tbody id="sqlitePriorities"></tbody></table>
  </div>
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

let activeWindow='1d';
function switchTab(n){
  for(let i=1;i<=4;i++){
    const p=document.getElementById('page-'+i);
    const b=document.getElementById('tab-btn-'+i);
    if(p) p.classList.toggle('active', i===n);
    if(b) b.classList.toggle('active', i===n);
  }
  if(n === 4 && typeof loadChainsEditorData === 'function') {
    loadChainsEditorData();
  }
}
function el(tag, cls, text){ const e=document.createElement(tag); if(cls)e.className=cls; if(text!==undefined)e.textContent=text; return e; }
function renderWindowSel(){
  const s=document.getElementById('wsel');
  if(!s) return;
  s.innerHTML='';
  for(const w of ['1d','7d']){
    const b=el('button', 'wsel'+(w===activeWindow?' on':''), w);
    b.onclick=()=>{ activeWindow=w; refresh(); };
    s.appendChild(b);
  }
}

function scoreNum(v){
  if(typeof v!=='number'||isNaN(v)) return null;
  return v;
}
function fmtScore(v){
  const n=scoreNum(v);
  if(n===null) return '—';
  if(n===0) return '0';
  if(Math.abs(n)>=1000) return n.toFixed(0);
  if(Math.abs(n)>=100) return n.toFixed(1);
  return n.toFixed(2);
}
function fmtTps(v){
  const n=scoreNum(v);
  if(n===null) return '—';
  if(n>=100) return n.toFixed(0);
  return n.toFixed(2);
}
// The success ratio is a 0-1 factor, so it is shown as a percentage: 90%, not
// 0.90.
function fmtRatio(v){
  const n=scoreNum(v);
  if(n===null) return '—';
  return String(Math.round(n*100))+'%';
}
// The live priority score of one chain member, or null when the payload
// carries none (an older build). Never fabricate a zero: a zero score means
// "ranked last", which is a different statement from "not reported".
function scoreOf(ep){
  const p=(ep&&ep.priority)||null;
  if(!p) return null;
  return scoreNum(p.score);
}
// The breakdown tags are coloured on a gradient: hue 0 (red) at the bottom of
// a component's scale through amber to 140 (green) at the top, so a chip reads
// good or bad at a glance instead of every tag looking alike.
function gradHue(good){
  return Math.round(Math.max(0,Math.min(1,good))*140);
}
// Chip colours for one component: a light tint behind the tag and a dark value
// in the same hue, so the gradient never costs contrast. good is null when the
// component has nothing to compare against (an unknown quality index), which
// keeps the neutral chip rather than inventing a colour.
function gradColors(good){
  if(good===null||good===undefined) return null;
  const h=gradHue(good);
  return {bg:'hsl('+h+',85%,94%)', fg:'hsl('+h+',70%,32%)'};
}
// Scale for the relative components of one chain: each is divided by the best
// value visible in THIS profile, so green means "strongest on this chain"
// whatever absolute units the sub-values carry. Errors and the host penalty
// are deliberately NOT scaled: a healthy success rate and a healthy host are
// green on every chain, whatever the neighbours did.
function chainComponentScale(ch){
  const s={intel:0,eff:0,base:0};
  for(const ep of (ch.endpoints||[])){
    const p=(ep&&ep.priority)||null;
    if(!p) continue;
    const i=scoreNum(p.intelligence);
    if(p.known_intelligence!==false && i!==null && i>s.intel) s.intel=i;
    const e=scoreNum(p.effective_tps);
    if(e!==null && e>s.eff) s.eff=e;
    const b=scoreNum(p.base);
    if(b!==null && b>s.base) s.base=b;
  }
  return s;
}
// A component's goodness on a 0-1 scale, or null when there is nothing to
// compare against: no such value anywhere on the chain, or no value at all.
function relGood(v,max){
  if(v===null||max<=0) return null;
  return Math.max(0,Math.min(1,v/max));
}
// The formula the router ranked by, spelled out: intelligence × tps × the
// success rate, multiplied by the host penalty when the host is penalized
// and by the provider's static priority_modifier when the operator set one.
function formulaText(p){
  if(!p) return '';
  const intel=scoreNum(p.intelligence);
  const known=p.known_intelligence!==false && intel!==null;
  const eff=scoreNum(p.effective_tps);
  const ratio=scoreNum(p.success_ratio);
  const suc=scoreNum(p.success_count)||0;
  const err=scoreNum(p.error_count)||0;
  const host=scoreNum(p.host_penalty);
  const mod=scoreNum(p.priority_modifier);
  const parts=[];
  // An endpoint with no recorded quality index has no product to show: it
  // scores zero because the first factor is unknown, not because it is bad.
  if(!known) return 'unknown intelligence → score '+fmtScore(scoreNum(p.score));
  parts.push(fmtScore(intel));
  parts.push('× '+fmtTps(eff));
  parts.push('× '+fmtRatio(ratio)+' '+suc+'/'+(suc+err));
  if(host!==null && host<1) parts.push('× '+fmtScore(host));
  if(mod!==null && mod!==1) parts.push('× '+fmtScore(mod));
  parts.push('= '+fmtScore(scoreNum(p.score)));
  return parts.join(' ');
}
// One chain member's breakdown: every sub-value that went into the score,
// each labelled, plus the arithmetic that produced the total.
function buildBreakdown(ep, scale){
  const wrap=el('div','breakdown');
  const p=(ep&&ep.priority)||null;
  if(!p){
    wrap.appendChild(el('span','metric','no priority score published'));
    return wrap;
  }
  const intel=scoreNum(p.intelligence);
  const known=p.known_intelligence!==false && intel!==null;
  const tps=scoreNum(p.tps);
  const eff=scoreNum(p.effective_tps);
  const errCount=scoreNum(p.error_count)||0;
  const sucCount=scoreNum(p.success_count)||0;
  const ratio=scoreNum(p.success_ratio);
  const host=scoreNum(p.host_penalty);
  const mod=scoreNum(p.priority_modifier);
  const base=scoreNum(p.base);
  const sc=scale||{intel:0,eff:0,base:0};
  const metric=(label,value,title,good)=>{
    const m=el('span','metric');
    m.title=title||'';
    const val=el('span','mv',value);
    const c=gradColors(good);
    if(c){ m.style.background=c.bg; val.style.color=c.fg; }
    m.appendChild(el('span','mk',label));
    m.appendChild(val);
    wrap.appendChild(m);
  };
  metric('intelligence', known?fmtScore(intel):'unknown',
    'Quality index recorded for the model. An endpoint without one scores zero and ranks last, but stays in the chain.',
    known?relGood(intel,sc.intel):null);
  metric('tps', eff===null?'—':fmtTps(eff)+(tps?' observed':' default'),
    'Tokens per second used by the score. An endpoint that was never measured uses the default of 20.',
    relGood(eff,sc.eff));
  metric('success', fmtRatio(ratio)+' '+sucCount+'/'+(sucCount+errCount),
    'Successes and failures inside the 24h rolling window: successes / (successes + failures). A success lifts the rate straight back.',
    ratio===null?null:Math.max(0,Math.min(1,ratio)));
  if(host!==null && host<1){
    metric('host penalty','×'+fmtScore(host),
      'The upstream host answered with no HTTP response at all, so every endpoint on that host is multiplied down.',
      Math.max(0,Math.min(1,host)));
  }
  if(mod!==null && mod!==1){
    metric('priority ×'+fmtScore(mod),'×'+fmtScore(mod),
      'The provider\'s static priority_modifier: set by the operator, it multiplies the score down (below 1) or up (above 1) and never decays. The live success rate and host penalty still apply on top of it.',
      Math.max(0,Math.min(1,mod)));
  }
  if(base!==null){
    metric('base',fmtScore(base),
      'intelligence × effective tps: the score before the success rate, the host penalty and the priority modifier.',
      relGood(base,sc.base));
  }
  wrap.appendChild(el('div','formula',formulaText(p)));
  return wrap;
}

function renderChains(chains, errMap){
  const c=document.getElementById('chains');
  c.innerHTML='';
  if(!chains || !chains.length){ c.textContent='No chains configured.'; return; }
  const errs=errMap||{};
  for(const ch of chains){
    // Every tag on this profile's rows is coloured against this chain's own
    // best value, so the gradient reads "strongest on this chain" — the thing
    // an operator comparing two endpoints in one list actually wants.
    const scale=chainComponentScale(ch);
    const row=el('div','chain');
    const head=el('div','chainhead');
    head.appendChild(el('b',null,ch.model));
    const sum=el('span','sum',ch.operational+'/'+ch.total+' eligible');
    sum.title='A recorded error only lowers an endpoint\'s live score; nothing gates it out of the chain.';
    head.appendChild(sum);
    row.appendChild(head);
    // One unified vertical list per profile: every member of the chain is a
    // row, in the order the router ranks them (descending live score).
    const list=el('div','chainlist');
    // Nothing is time-parked, so the only thing needing an operator's eye is
    // the endpoint with the most failures. The card's OWN count leads: it is
    // the breakdown's error count, the same one the selector's success rate
    // divides by, so a tag can never disagree with the score beside it. The
    // error table is the fallback for a payload served by an older build.
    const ecnt=e=>{
      const p=e.priority||{};
      if(typeof p.error_count==='number') return p.error_count;
      const t=errs[e.endpoint]||{};
      return t.error_count||e.error_count||0;
    };
    const sorted=(ch.endpoints||[]).slice().sort((a,b)=>{
      const sa=scoreOf(a), sb=scoreOf(b);
      if(sa!==null && sb!==null && sa!==sb) return sb-sa;
      // A payload without scores keeps the configured order, with the
      // operator's attention (errors first) as the tie-break.
      if(sa!==null && sb===null) return -1;
      if(sa===null && sb!==null) return 1;
      const ae=ecnt(a), be=ecnt(b);
      if(ae!==be) return be-ae;
      if(a.eligible!==b.eligible) return a.eligible?-1:1;
      return 0;
    });
    for(let i=0;i<sorted.length;i++){
      const ep=sorted[i];
      // last_error is the router's last recorded error text, carried through
      // the eligibility callback. It demotes the score; it never gates.
      const count=ecnt(ep);
      let cls='ok', txt='eligible';
      if(!ep.eligible){ cls='no'; txt='down'; }
      else if(ep.last_error){ cls='demoted'; txt='err '+count; }
      const entry=el('div','chainrow');
      const top=el('div','top');
      top.appendChild(el('span','rank',ep.rank||i+1));
      const nm=el('span','pnm',ep.endpoint);
      nm.title=ep.endpoint;
      top.appendChild(nm);
      const pill=el('span','pill '+cls,txt);
      pill.title=ep.last_error||ep.endpoint;
      top.appendChild(pill);
      const score=el('span','score',fmtScore(scoreOf(ep)));
      score.title=formulaText(ep.priority)||ep.endpoint;
      top.appendChild(score);
      entry.appendChild(top);
      entry.appendChild(buildBreakdown(ep,scale));
      if(ep.last_error){
        entry.appendChild(el('div','errmsg',ep.last_error));
      }
      list.appendChild(entry);
    }
    row.appendChild(list);
    c.appendChild(row);
  }
}

function humanLifetime(sec){
  if(typeof sec!=='number'||isNaN(sec)) return '—';
  if(sec<60) return sec.toFixed(1)+'s';
  if(sec<3600) return Math.floor(sec/60)+'m '+Math.floor(sec%60)+'s';
  return Math.floor(sec/3600)+'h '+Math.floor((sec%3600)/60)+'m';
}
let sessionExpansion=new Map();
function renderInflight(inflight){
  const c=document.getElementById('inflight');
  c.innerHTML='';
  if(!inflight || !inflight.length){ c.textContent='No models are generating tokens right now.'; return; }
  for(const m of inflight){
    const row=el('div','chain');
    const head=el('div','chainhead');
    head.appendChild(el('b',null,m.model));
    const sessions=m.sessions||0;
    const lifeSec=m.cumulative_lifetime_seconds||0;
    const oldest=m.since?new Date(m.since).toLocaleTimeString():'—';
    const lifeSpan = el('span','life',sessions+' session'+(sessions===1?'':'s')+' active  •  cum. lifetime '+humanLifetime(lifeSec)+'  •  oldest since '+oldest);
    lifeSpan.dataset.base = lifeSec;
    head.appendChild(lifeSpan);
    row.appendChild(head);
    const eps=el('div','eps');
    for(const e of (m.endpoints||[])){
      const pill=el('div','pill ok');
      pill.appendChild(el('span','pnm',e.endpoint));
      pill.appendChild(el('span','pct',e.sessions+' session'+(e.sessions===1?'':'s')));
      eps.appendChild(pill);
    }
    row.appendChild(eps);
    const details=m.sessions_detail||m.session_details||m.sessions_list||m.session_list||m.sessions_expanded||m.sessions_breakdown||m.detail||m.details||m.session_rows||m.rows||m.members||m.items||[];
    if(details.length>0){
      const isExpanded=sessionExpansion.get(m.model)||false;
      const tbtn=el('button','wsel',isExpanded?'Hide active sessions':'Show active sessions ('+details.length+')');
      tbtn.style.marginTop='.4rem';
      tbtn.onclick=()=>{ sessionExpansion.set(m.model,!isExpanded); renderInflight(inflight); };
      row.appendChild(tbtn);
      const slist=el('div','sessions');
      slist.style.display=isExpanded?'block':'none';
      for(const s of details){
        const sdiv=el('div','session');
        const sid=s.session||s.session_id||s.id||'—';
        const sep=s.endpoint||'—';
        const age=typeof s.age==='number'?s.age:(typeof s.age_seconds==='number'?s.age_seconds:(typeof s.duration==='number'?s.duration:(typeof s.duration_seconds==='number'?s.duration_seconds:0)));
        sdiv.appendChild(el('span','sid',sid));
        sdiv.appendChild(el('span','ep',sep));
        sdiv.appendChild(el('span','life','age '+age.toFixed(1)+'s'));
        const f30=s.first_30_tokens||s.first30tokens||'';
        const l30=s.last_30_tokens||s.last30tokens||'';
        const tags=Array.isArray(s.tags)?s.tags:[];
        if(f30||l30||tags.length){
          const meta=el('div','life');
          meta.style.flex='1 1 100%';
          meta.style.marginLeft='6.5rem';
          meta.style.color='#64748b';
          meta.style.fontSize='.72rem';
          meta.style.whiteSpace='normal';
          meta.style.wordBreak='break-word';
          if(tags.length){
            const tagRow=el('div','');
            for(const tag of tags){
              const chip=el('span','',tag);
              chip.style.cssText='display:inline-block;margin:0 .25rem .15rem 0;padding:0 .3rem;border-radius:.6rem;background:#e2e8f0;color:#334155';
              tagRow.appendChild(chip);
            }
            meta.appendChild(tagRow);
          }
          let txt='';
          if(f30) txt+='first: '+f30;
          if(l30) txt+=(txt?' | ':'')+'last: '+l30;
          if(txt){
            const line=el('div','',txt);
            meta.appendChild(line);
          }
          sdiv.appendChild(meta);
        }
        slist.appendChild(sdiv);
      }
      row.appendChild(slist);
    }
    c.appendChild(row);
  }
}

let speedPage=0, volumePage=0, failuresPage=0, sessionsPage=0;
const pageSize=10;
// A leaderboard row's endpoint key is "<provider>:<model>" (or
// "<provider>:<model>:<keyIndex>"). The column shows the model alone: with a
// fixed page width the provider prefix is what pushes the interesting part of
// the slug out of view. Splitting on the FIRST colon only, so a model name that
// itself carries a colon (":free", ":key-2") survives. The full key, provider
// included, stays on the cell's popup (the title tooltip).
function boardEndpointLabel(ep){
  if(typeof ep!=='string') return '';
  const i=ep.indexOf(':');
  return i<0 ? ep : ep.slice(i+1);
}
function renderBoard(id, rows, cols){
  const tbody=document.getElementById(id);
  tbody.innerHTML='';
  const pagDiv=document.getElementById(id+'-pag');
  if(pagDiv) pagDiv.innerHTML='';
  if(!rows || !rows.length){
    const tr=document.createElement('tr');
    const td=document.createElement('td');
    td.colSpan=cols.length+1;
    td.textContent='No data.';
    tr.appendChild(td);
    tbody.appendChild(tr);
    return;
  }
  let page=0;
  if(id==='speed') page=speedPage;
  else if(id==='volume') page=volumePage;
  else if(id==='failures') page=failuresPage;
  else if(id==='sessions') page=sessionsPage;

  const totalPages=Math.max(1, Math.ceil(rows.length/pageSize));
  if(page>=totalPages) page=totalPages-1;
  const pageRows=rows.slice(page*pageSize, page*pageSize+pageSize);

  for(const r of pageRows){
    const tr=document.createElement('tr');
    const td0=document.createElement('td');
    td0.className='clamp';
    td0.textContent=boardEndpointLabel(r.endpoint);
    td0.title=r.endpoint;
    tr.appendChild(td0);
    for(const [getter, formatter] of cols){
      const val=getter(r);
      const td=document.createElement('td');
      if(typeof val==='number') td.className='num rate';
      td.textContent=formatter(val);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }

  if(pagDiv && rows.length>pageSize){
    const prev=el('button',null,'Prev');
    prev.disabled=page===0;
    prev.onclick=()=>{
      if(id==='speed') speedPage--; else if(id==='volume') volumePage--; else if(id==='failures') failuresPage--; else if(id==='sessions') sessionsPage--;
      renderBoard(id, rows, cols);
    };
    const info=el('span',null,(page+1)+'/'+totalPages);
    const next=el('button',null,'Next');
    next.disabled=page>=totalPages-1;
    next.onclick=()=>{
      if(id==='speed') speedPage++; else if(id==='volume') volumePage++; else if(id==='failures') failuresPage++; else if(id==='sessions') sessionsPage++;
      renderBoard(id, rows, cols);
    };
    pagDiv.appendChild(prev);
    pagDiv.appendChild(info);
    pagDiv.appendChild(next);
  }
}

let cooldownSelection=new Set();
let errorPage=0;
function renderCooldowns(data){
  const c=document.getElementById('cooldowns');
  c.innerHTML='';
  // The payload's errors map is keyed by model_key; each value carries the
  // status code, the consecutive error_count and the last_error text. Nothing
  // is time-parked, so there is no expiry to count down.
  const errMap=data.errors||{};
  const keys=Object.keys(errMap);
  const actions=document.getElementById('cooldownActions');

  if(!keys.length){
    c.textContent='No endpoints have recorded errors.';
    if(actions) actions.style.display='none';
    return;
  }
  if(actions) actions.style.display='block';

  const rows=keys.map(model_key=>{
    const v=errMap[model_key]||{};
    return {model_key:model_key, status_code:v.status_code||0, error_count:v.error_count||0, last_error:v.last_error||''};
  });
  rows.sort((a,b)=>(b.error_count-a.error_count)||(a.model_key<b.model_key?-1:1));

  const pageSize=20;
  const totalPages=Math.max(1, Math.ceil(rows.length/pageSize));
  errorPage=Math.min(errorPage, totalPages-1);
  const pageRows=rows.slice(errorPage*pageSize, errorPage*pageSize+pageSize);

  const table=document.createElement('table');
  const thead=document.createElement('thead');
  const thr=document.createElement('tr');
  for(const h of ['','Model','Status','Errors','Last error']){
    const th=document.createElement('th'); th.textContent=h; thr.appendChild(th);
  }
  thead.appendChild(thr); table.appendChild(thead);
  const tbody=document.createElement('tbody');
  for(const r of pageRows){
    const tr=document.createElement('tr');
    const cb=document.createElement('input'); cb.type='checkbox'; cb.value=r.model_key;
    if(cooldownSelection.has(r.model_key)) cb.checked=true;
    cb.onchange=e=>{ if(e.target.checked) cooldownSelection.add(r.model_key); else cooldownSelection.delete(r.model_key); updateClearButton(); };
    const td0=document.createElement('td'); td0.appendChild(cb); tr.appendChild(td0);
    const td1=document.createElement('td'); td1.className='clamp'; td1.textContent=r.model_key; td1.title=r.model_key; tr.appendChild(td1);
    const td2=document.createElement('td'); td2.textContent=r.status_code>0?String(r.status_code):'transport'; tr.appendChild(td2);
    const td3=document.createElement('td'); td3.className='num'; td3.textContent=r.error_count; tr.appendChild(td3);
    const td4=document.createElement('td'); td4.className='clamp'; td4.textContent=(r.last_error||'\u2014').slice(0,160); td4.title=r.last_error||''; tr.appendChild(td4);
    tbody.appendChild(tr);
  }
  table.appendChild(tbody);
  c.appendChild(table);

  if(rows.length>pageSize){
    const pag=el('div','pag');
    const prev=el('button',null,'Prev'); prev.disabled=errorPage===0; prev.onclick=()=>{errorPage--; renderCooldowns(data);};
    const info=el('span',null,(errorPage+1)+'/'+totalPages);
    const next=el('button',null,'Next'); next.disabled=errorPage>=totalPages-1; next.onclick=()=>{errorPage++; renderCooldowns(data);};
    pag.appendChild(prev); pag.appendChild(info); pag.appendChild(next);
    c.appendChild(pag);
  }
  updateClearButton();
}

function renderSqliteStats(stats){
  if(!stats) return;
  const metaDiv=document.getElementById('sqliteMeta');
  if(metaDiv){
    metaDiv.innerHTML='';
    metaDiv.appendChild(el('span','badge','DB Path: '+(stats.path||'—')));
    metaDiv.appendChild(el('span','badge','Size: '+((stats.size_bytes||0)/1024).toFixed(1)+' KB'));
    metaDiv.appendChild(el('span','badge','Priority rows: '+(stats.cooldowns_count||0)));
  }
  const pBody=document.getElementById('sqlitePriorities');
  if(pBody){
    pBody.innerHTML='';
    const priMap=stats.priorities||{};
    const priKeys=Object.keys(priMap).sort();
    if(!priKeys.length){
      const tr=document.createElement('tr'); const td=document.createElement('td'); td.colSpan=2; td.textContent='No priority records.'; tr.appendChild(td); pBody.appendChild(tr);
    } else {
      for(const k of priKeys){
        const tr=document.createElement('tr');
        const td0=document.createElement('td'); td0.className='clamp'; td0.textContent=k; td0.title=k; tr.appendChild(td0);
        const td1=document.createElement('td'); td1.className='num'; td1.textContent=Number(priMap[k]).toFixed(2); tr.appendChild(td1);
        pBody.appendChild(tr);
      }
    }
  }
}


function renderProxySources(rows){
  const tbody=document.getElementById('proxySources');
  if(!tbody) return;
  tbody.innerHTML='';
  if(!rows || !rows.length){
    const tr=document.createElement('tr'); const td=document.createElement('td'); td.colSpan=4; td.textContent='No proxy source data.'; tr.appendChild(td); tbody.appendChild(tr); return;
  }
  for(const r of rows){
    const tr=document.createElement('tr');
    const td0=document.createElement('td'); td0.className='clamp'; td0.textContent=r.source_url||r.source||'—'; td0.title=r.source_url||''; tr.appendChild(td0);
    const td1=document.createElement('td'); td1.className='num'; td1.textContent=r.total||0; tr.appendChild(td1);
    const td2=document.createElement('td'); td2.className='num'; td2.textContent=r.failed||0; tr.appendChild(td2);
    const td3=document.createElement('td'); td3.className='num'; td3.textContent=((r.failure_rate||0)*100).toFixed(1)+'%'; tr.appendChild(td3);
    tbody.appendChild(tr);
  }
}

function pillClass(state){
  if(state==='ready') return 'pill tor-ready';
  if(state==='bootstrapping') return 'pill tor-bootstrap';
  if(state==='unreachable') return 'pill tor-unreachable';
  return 'pill tor-disabled';
}

function renderTorStatus(tor){
  const tbody=document.getElementById('torInstances');
  if(!tbody) return;
  tbody.innerHTML='';
  if(!tor){
    const tr=document.createElement('tr'); const td=document.createElement('td'); td.colSpan=6; td.textContent='Tor data not available.'; tr.appendChild(td); tbody.appendChild(tr); return;
  }
  if(!tor.enabled){
    const tr=document.createElement('tr'); const td=document.createElement('td'); td.colSpan=6; td.textContent='Tor mode disabled (tor_instances not set).'; tr.appendChild(td); tbody.appendChild(tr); return;
  }
  const inst=tor.instances||[];
  if(!inst.length){
    const tr=document.createElement('tr'); const td=document.createElement('td'); td.colSpan=6; td.textContent='No Tor instances yet.'; tr.appendChild(td); tbody.appendChild(tr); return;
  }
  for(const r of inst){
    const tr=document.createElement('tr');
    const td0=document.createElement('td'); td0.className='clamp'; td0.textContent=r.url||'—'; td0.title=r.url||''; tr.appendChild(td0);
    const td1=document.createElement('td'); td1.className=pillClass(r.state); td1.textContent=(r.state||'?')+(r.down?' (down)':'')+(r.blacklisted?' (blacklisted)':''); tr.appendChild(td1);
    const td2=document.createElement('td'); td2.className='num';
    if(r.progress>=100) td2.textContent='100%';
    else if(r.progress>0) td2.textContent=r.progress+'%';
    else td2.textContent='—';
    tr.appendChild(td2);
    const td3=document.createElement('td'); td3.className='num';
    if(r.down_until) td3.textContent=new Date(r.down_until).toLocaleTimeString(); else td3.textContent='—';
    tr.appendChild(td3);
    const td4=document.createElement('td'); td4.className='clamp'; td4.textContent=r.error||'—'; td4.title=r.error||''; tr.appendChild(td4);
    const td5=document.createElement('td'); td5.className='num'; td5.textContent=r.started_at?new Date(r.started_at).toLocaleTimeString():'—'; tr.appendChild(td5);
    tbody.appendChild(tr);
  }
}

function updateClearButton(){
  const btn=document.getElementById('clearSelected');
  if(btn) btn.disabled=cooldownSelection.size===0;
}
function toggleSelectAll(){
  const boxes=document.querySelectorAll('#cooldowns input[type=checkbox]');
  const allSelected=Array.from(boxes).every(b=>b.checked);
  boxes.forEach(b=>{ b.checked=!allSelected; if(b.checked) cooldownSelection.add(b.value); else cooldownSelection.delete(b.value); });
  updateClearButton();
}
async function clearSelectedCooldowns(){
  if(!cooldownSelection.size) return;
  const models=Array.from(cooldownSelection);
  try{
    const url=new URL('/admin/cooldowns', location.origin);
    models.forEach(m=>url.searchParams.append('model',m));
    await req(url.pathname+url.search,{method:'DELETE'});
    cooldownSelection.clear();
    refresh();
    document.getElementById('status').textContent='Cooldowns cleared for '+models.length+' model(s)';
  }catch(e){ alert('Clear failed: '+e); }
}

let serverNow=Date.now();
function setProxyTitle(isProxy){
  const suffix = isProxy ? ' — Provider Proxy' : '';
  const t = document.getElementById('pageTitle');
  const h = document.getElementById('pageHeader');
  if(t) t.textContent = 'AI Router Dashboard' + suffix;
  if(h) h.textContent = 'AI Router Dashboard' + suffix;
}
let searchQuery='';
let searchDebounceTimer=null; // debounced error-log search (filter by 'q')

function setupSearch(){
  const input=document.getElementById('errorSearch');
  const clearBtn=document.getElementById('errorSearchClear');
  if(!input || !clearBtn) return;
  input.value=searchQuery;
  clearBtn.style.display=searchQuery?'block':'none';

  input.oninput=(e)=>{
    searchQuery=e.target.value;
    clearBtn.style.display=searchQuery?'block':'none';
    if(searchDebounceTimer) clearTimeout(searchDebounceTimer);
    searchDebounceTimer=setTimeout(()=>{
      refresh();
    }, 250);
  };

  clearBtn.onclick=()=>{
    searchQuery='';
    input.value='';
    clearBtn.style.display='none';
    if(searchDebounceTimer) clearTimeout(searchDebounceTimer);
    refresh();
  };

  input.onkeydown=(e)=>{
    if(e.key==='Escape'){
      e.preventDefault();
      clearBtn.onclick();
    }
  };
}

async function refresh(){
  try{
    const d=await req('/admin/dashboard/data?window='+encodeURIComponent(activeWindow)+(searchQuery.trim()?'&q='+encodeURIComponent(searchQuery.trim()):''));
    if(d.now) serverNow = new Date(d.now).getTime();
    if(d.config_updated_at){
      const elc=document.getElementById('configUpdated');
      if(elc) elc.textContent='Config updated '+new Date(d.config_updated_at).toLocaleString();
    }
    renderWindowSel();
    renderChains(d.chains||[], d.errors||{});
    renderInflight(d.inflight||[]);
    renderBoard('speed', d.speed||[], [[r=>r.rate,v=>v.toFixed(1)],[r=>r.tokens,v=>v],[r=>r.latency_percentiles?r.latency_percentiles.p50_ms:null,v=>v===null?'—':v.toFixed(1)+'ms'],[r=>r.latency_percentiles?r.latency_percentiles.p95_ms:null,v=>v===null?'—':v.toFixed(1)+'ms'],[r=>r.latency_percentiles?r.latency_percentiles.p99_ms:null,v=>v===null?'—':v.toFixed(1)+'ms']]);
    renderBoard('volume', d.volume||[], [[r=>r.rate,v=>v.toFixed(3)],[r=>r.attempts,v=>v]]);
    renderBoard('failures', d.failures||[], [[r=>r.rate,v=>(v*100).toFixed(1)+'%'],[r=>r.failures,v=>v]]);
    const sessRows=[];
    for(const m of (d.inflight||[])){ for(const e of (m.endpoints||[])){ sessRows.push({endpoint:e.endpoint, sessions:e.sessions||0}); } }
    sessRows.sort((a,b)=>b.sessions-a.sessions);
    renderBoard('sessions', sessRows, [[r=>r.sessions,v=>v]]);
    renderCooldowns(d);
    setupSearch();
if(location.hash === '#priorities' || location.hash === '#tab4') { switchTab(4); }

    if(d.sqlite_stats) renderSqliteStats(d.sqlite_stats);
    if(d.proxy_sources) renderProxySources(d.proxy_sources);
    if(d.tor) renderTorStatus(d.tor);
    const errCount = (d.errors ? Object.keys(d.errors).length : 0);
    const ecEl=document.getElementById('errorCount');
    if(ecEl) ecEl.textContent = errCount + ' error' + (errCount===1 ? '' : 's') + (searchQuery.trim() ? ' matching' : '');
    document.getElementById('status').textContent='Updated '+new Date(d.generated).toLocaleTimeString();
    if(typeof d.is_proxy !== 'undefined') setProxyTitle(d.is_proxy);
  }catch(e){ document.getElementById('status').textContent='Error: '+e; }
}

function openConfigEditor(){
  // Supported: /admin/config/editor /admin/config/edit /admin/config-editor
  const u=new URL('/admin/config/editor', location.href);
  if(apiKey) u.searchParams.set('api_key', apiKey);
  window.location.href=u.toString();
}
const clearBtn=document.getElementById('clearSelected');
if(clearBtn) clearBtn.onclick=clearSelectedCooldowns;
setupSearch();
if(location.hash === '#priorities' || location.hash === '#tab4') { switchTab(4); }

refresh();
setInterval(refresh, 30000);

let remoteChains = {};
let workingChains = {};
let currentProfile = 'smart';
let isChainsDirty = false;
let draggedIndex = null;

async function loadChainsEditorData() {
  try {
    const res = await fetch('/admin/chains', {
      headers: apiKey ? {'Authorization': 'Bearer '+apiKey} : {}
    });
    if(!res.ok) throw new Error(await res.text());
    remoteChains = await res.json();
    // Deep clone to working
    workingChains = JSON.parse(JSON.stringify(remoteChains));
    renderModelProfileSelect();
    renderPriorityList();
  } catch(e) {
    showPriorityError('Failed to load routing chains: ' + e.message);
  }
}

function renderModelProfileSelect() {
  const sel = document.getElementById('modelProfileSelect');
  if(!sel) return;
  const models = Object.keys(workingChains).sort();
  if(models.length > 0 && !models.includes(currentProfile)) {
    currentProfile = models[0];
  }
  sel.innerHTML = '';
  for(const m of models) {
    const opt = document.createElement('option');
    opt.value = m;
    opt.textContent = m + ' (' + (workingChains[m]?.length || 0) + ' endpoints)';
    if(m === currentProfile) opt.selected = true;
    sel.appendChild(opt);
  }
}

function switchModelProfile(p) {
  currentProfile = p;
  renderPriorityList();
}

function renderPriorityList() {
  const container = document.getElementById('priorityListContainer');
  if(!container) return;
  container.innerHTML = '';

  const chain = workingChains[currentProfile] || [];
  if(chain.length === 0) {
    container.innerHTML = '<p style="color:#64748b;font-style:italic">No endpoints configured for this model profile.</p>';
    return;
  }

  const listEl = document.createElement('div');
  listEl.className = 'priority-list';

  chain.forEach((ep, idx) => {
    const item = document.createElement('div');
    item.className = 'priority-item';
    item.draggable = true;
    item.dataset.index = idx;

    // Drag events
    item.addEventListener('dragstart', (e) => {
      draggedIndex = idx;
      item.classList.add('dragging');
      e.dataTransfer.effectAllowed = 'move';
    });
    item.addEventListener('dragend', () => {
      item.classList.remove('dragging');
      document.querySelectorAll('.priority-item').forEach(el => el.classList.remove('drag-over'));
      draggedIndex = null;
    });
    item.addEventListener('dragover', (e) => {
      e.preventDefault();
      e.dataTransfer.dropEffect = 'move';
      item.classList.add('drag-over');
    });
    item.addEventListener('dragleave', () => {
      item.classList.remove('drag-over');
    });
    item.addEventListener('drop', (e) => {
      e.preventDefault();
      item.classList.remove('drag-over');
      if(draggedIndex !== null && draggedIndex !== idx) {
        moveChainItem(draggedIndex, idx);
      }
    });

    // Handle
    const handle = document.createElement('span');
    handle.className = 'priority-handle';
    handle.textContent = '⋮⋮';
    handle.title = 'Drag to reorder';

    // Numerical Priority Input
    const numInput = document.createElement('input');
    numInput.type = 'number';
    numInput.className = 'priority-num-input';
    numInput.min = 1;
    numInput.max = chain.length;
    numInput.value = idx + 1;
    numInput.title = 'Direct priority (1 to ' + chain.length + ')';
    numInput.addEventListener('change', () => {
      const newPos = parseInt(numInput.value, 10);
      if(isNaN(newPos) || newPos < 1 || newPos > chain.length) {
        showPriorityError('Priority must be between 1 and ' + chain.length);
        numInput.value = idx + 1;
        return;
      }
      dismissPriorityError();
      moveChainItem(idx, newPos - 1);
    });

    // Meta (Provider & Model)
    const meta = document.createElement('div');
    meta.className = 'priority-meta';
    const provEl = document.createElement('div');
    provEl.className = 'priority-prov';
    provEl.textContent = ep.provider;
    const modelEl = document.createElement('div');
    modelEl.className = 'priority-model';
    modelEl.textContent = ep.model;
    meta.appendChild(provEl);
    meta.appendChild(modelEl);

    // Badges (Protocol, Vision, Proxy)
    const badges = document.createElement('div');
    badges.className = 'priority-badges';
    if(ep.protocol) {
      const b = document.createElement('span');
      b.className = 'priority-badge';
      b.textContent = ep.protocol;
      badges.appendChild(b);
    }
    if(ep.vision === false) {
      const b = document.createElement('span');
      b.className = 'priority-badge';
      b.style.background = '#fee2e2';
      b.style.color = '#991b1b';
      b.textContent = 'no-vision';
      badges.appendChild(b);
    }
    if(ep.proxy > 0) {
      const b = document.createElement('span');
      b.className = 'priority-badge';
      b.style.background = '#fef9c3';
      b.style.color = '#854d0e';
      b.textContent = 'proxy: ' + ep.proxy;
      badges.appendChild(b);
    }

    item.appendChild(handle);
    item.appendChild(numInput);
    item.appendChild(meta);
    item.appendChild(badges);
    listEl.appendChild(item);
  });

  container.appendChild(listEl);
  updateChainsButtonsState();
}

function moveChainItem(fromIdx, toIdx) {
  const chain = workingChains[currentProfile];
  if(!chain) return;
  const item = chain.splice(fromIdx, 1)[0];
  chain.splice(toIdx, 0, item);
  isChainsDirty = true;
  renderPriorityList();
}

function updateChainsButtonsState() {
  const saveBtn = document.getElementById('saveChainsBtn');
  const resetBtn = document.getElementById('resetChainsBtn');
  const statusEl = document.getElementById('chainsStatus');
  if(saveBtn) saveBtn.disabled = !isChainsDirty;
  if(resetBtn) resetBtn.disabled = !isChainsDirty;
  if(statusEl) statusEl.textContent = isChainsDirty ? 'Unsaved changes' : 'Synchronized';
}

function resetChainsChanges() {
  workingChains = JSON.parse(JSON.stringify(remoteChains));
  isChainsDirty = false;
  dismissPriorityError();
  renderPriorityList();
  document.getElementById('chainsStatus').textContent = 'Changes discarded';
}

async function saveChainsChanges() {
  dismissPriorityError();
  const saveBtn = document.getElementById('saveChainsBtn');
  if(saveBtn) saveBtn.disabled = true;
  document.getElementById('chainsStatus').textContent = 'Saving & syncing backend...';

  try {
    const res = await fetch('/admin/chains', {
      method: 'PUT',
      headers: Object.assign({'Content-Type': 'application/json'}, apiKey ? {'Authorization': 'Bearer '+apiKey} : {}),
      body: JSON.stringify(workingChains)
    });
    if(!res.ok) {
      const errText = await res.text();
      throw new Error(errText);
    }
    const data = await res.json();
    remoteChains = JSON.parse(JSON.stringify(workingChains));
    isChainsDirty = false;
    updateChainsButtonsState();
    document.getElementById('chainsStatus').textContent = 'Successfully saved & synchronized!';
  } catch(e) {
    // Conflict resolution / error rollback
    showPriorityError('Failed to save chains: ' + e.message + '. Rolling back optimistic update.');
    workingChains = JSON.parse(JSON.stringify(remoteChains));
    isChainsDirty = false;
    renderPriorityList();
  }
}

function showPriorityError(msg) {
  const banner = document.getElementById('priorityErrorBanner');
  const text = document.getElementById('priorityErrorText');
  if(banner && text) {
    text.textContent = msg;
    banner.style.display = 'flex';
  }
}

function dismissPriorityError() {
  const banner = document.getElementById('priorityErrorBanner');
  if(banner) banner.style.display = 'none';
}

</script>
</body>
</html>
`
