"""Cross-index intelligence-score collection, consensus, and matrix filling.

Procedure (see task spec):

1. Collect scores from external indices -- BenchLM (benchlm.ai), LLM-Stats
   (llm-stats.com RSC payload), OpenEvals (HF static space results.json) --
   plus the local AA / Arena / Telperion snapshots.
2. Build a long-format score matrix and verify connectivity: every index must
   overlap the others through at least ``MIN_SHARED`` models and the index
   overlap graph must be connected.
3. Fill missing matrix cells by ITERATIVE cross-model proportions.  Starting
   from the observed cells, repeated passes compute, for each missing
   model x index cell, one estimate ``x = anchorTarget * rowSource /
   anchorSource`` for every (source index, anchor model) pair in which the
   anchor carries both scores; a cell is filled with the mean of its valid
   estimates, filled cells become anchors for the next pass, and the process
   stops at a fixpoint (or ``MAX_FILL_PASSES``).  One final re-aggregation
   over the completed matrix then gives every model pair that can form a
   valid proportion a chance to contribute to the published cell value.
4. Write ``scores.csv`` / wide matrix / JSON report, and expose
   :func:`enrich_with_cross_index` for the fetch pipeline.

The pipeline scoring rule is the operator's: every index is min/max-normalized
onto the AA scale and the available index scores are averaged.  Pair-proportion
imputed cells may join that average only for rows anchored by >=2 observed
indices and carry half weight, so imputation fills gaps without inventing
evidence for a model seen by a single index.  Cell values are AVERAGES of
their estimates (per the operator's spec); an outlier pair can therefore move
a cell more than a median would — the divergence gate and family caps downstream
are the guard rails for the published intelligence score.

Pure standard library on purpose: the sync scripts run on hosts where numpy is
not guaranteed.  The matrices here are small (<= a few thousand cells).
"""

from __future__ import annotations

import csv
import json
import math
import re
import sys
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from model_utils import fuzzy_match_slug, normalize_slug

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
CROSS_INDEX_CACHE_FILE = _REPO_ROOT / "cross-index-cache.json"
CROSS_INDEX_CACHE_TTL_HOURS = 24

AA_SCALE_LO, AA_SCALE_HI = 3.0, 65.0
MIN_SHARED = 3

BENCHLM_URL = "https://benchlm.ai/data/models.json"
LLMSTATS_URL = "https://llm-stats.com/"
OPENEVALS_URL = (
    "https://openevals-local-llm-leaderboard.static.hf.space/results.json"
)

# Canonical index names / display order.
AA = "aa"
ARENA = "arena"
TELPERION = "telperion"
BENCHLM = "benchlm"
LLMSTATS = "llmstats"
OPENEVALS = "openevals"
INDEX_ORDER = [AA, ARENA, TELPERION, BENCHLM, LLMSTATS, OPENEVALS]
INDEX_LABELS = {
    AA: "Artificial Analysis",
    ARENA: "Arena code ELO",
    TELPERION: "Telperion",
    BENCHLM: "BenchLM",
    LLMSTATS: "LLM-Stats",
    OPENEVALS: "OpenEvals",
}

# Cap on fill passes.  Each pass fills cells that only became reachable through
# earlier fills, so the worst case equals the depth of the missingness cascade;
# the bound also stops pathological estimate loops.
MAX_FILL_PASSES = 8


# ── HTTP + cache ────────────────────────────────────────────────────────────

def _http_text(url: str, timeout: int = 30) -> str | None:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read().decode("utf-8", errors="replace")
    except Exception as e:  # network is best-effort enrichment
        print(f"cross-index: fetch failed {url}: {e}", file=sys.stderr)
        return None


def _http_json(url: str, timeout: int = 30) -> Any:
    text = _http_text(url, timeout)
    if text is None:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError as e:
        print(f"cross-index: bad JSON from {url}: {e}", file=sys.stderr)
        return None


def _floor_llmstats(sources: dict[str, dict[str, float]]) -> dict[str, dict[str, float]]:
    """Floor LLM-Stats scores at 0.0 for every consumer.

    llm-stats.com ships a signed `overall_score` (negatives for weak models).
    The pipeline, the consensus average and the dashboard matrix are all
    non-negative scales, so the signed tail is floored once, here, at the
    ingestion choke point that feeds both fresh fetches and the persistent
    cache. The cache file keeps the raw upstream values for debugging.
    """
    llm = sources.get(LLMSTATS)
    if not isinstance(llm, dict):
        return sources
    floored = {k: (0.0 if isinstance(v, (int, float)) and v < 0.0 else v) for k, v in llm.items()}
    if floored == llm:
        return sources
    out = dict(sources)
    out[LLMSTATS] = floored
    return out


def _load_cache(force: bool) -> dict[str, dict[str, float]] | None:
    if force or not CROSS_INDEX_CACHE_FILE.exists():
        return None
    try:
        payload = json.loads(CROSS_INDEX_CACHE_FILE.read_text())
        fetched_at = datetime.fromisoformat(
            str(payload.get("fetched_at", "")).replace("Z", "+00:00")
        )
        if (datetime.now(UTC) - fetched_at).total_seconds() > CROSS_INDEX_CACHE_TTL_HOURS * 3600:
            return None
        sources = payload.get("sources")
        return _floor_llmstats(sources) if isinstance(sources, dict) else None
    except (json.JSONDecodeError, ValueError, OSError):
        return None


def _save_cache(sources: dict[str, dict[str, float]]) -> None:
    try:
        CROSS_INDEX_CACHE_FILE.write_text(json.dumps({
            "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "sources": sources,
        }, indent=2, sort_keys=True))
    except OSError as e:
        print(f"cross-index: cache write failed: {e}", file=sys.stderr)


# ── Source parsers (each returns {source_model_name: raw_score}) ─────────────

def fetch_benchlm_scores() -> dict[str, float]:
    raw = _http_json(BENCHLM_URL)
    items = raw.get("items") if isinstance(raw, dict) else raw if isinstance(raw, list) else None
    if not isinstance(items, list):
        return {}
    out: dict[str, float] = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        slug = item.get("slug") or item.get("canonicalModelKey")
        score = item.get("displayScore")
        if isinstance(slug, str) and slug and isinstance(score, (int, float)):
            out[slug] = float(score)
    return out


def _parse_llmstats_html(html: str) -> dict[str, float]:
    """Extract initialHomepageLLMModels from the Next.js RSC flight payload."""
    pushes = re.findall(
        r'self\.__next_f\.push\(\[1,"((?:[^"\\]|\\.)*)"\]\)', html, re.DOTALL
    )
    target = None
    for blob in pushes:
        if "initialHomepageLLMModels" in blob and "overall_score" in blob:
            target = blob
            break
    if target is None:
        # Fallback: the data may sit in a plain <script> JSON island.
        m = re.search(r'"initialHomepageLLMModels"\s*:\s*\[', html)
        if not m:
            return {}
        start = html.index("[", m.end() - 1)
        raw_arr = _bracket_slice(html, start)
        if raw_arr is None:
            return {}
        try:
            rows = json.loads(raw_arr)
        except json.JSONDecodeError:
            return {}
    else:
        unescaped = target.encode("latin-1", "backslashreplace").decode("unicode_escape")
        idx = unescaped.find('"initialHomepageLLMModels"')
        start = unescaped.index("[", idx)
        raw_arr = _bracket_slice(unescaped, start)
        if raw_arr is None:
            return {}
        try:
            rows = json.loads(raw_arr)
        except json.JSONDecodeError:
            return {}
    out: dict[str, float] = {}
    if not isinstance(rows, list):
        return {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        mid = row.get("model_id")
        score = row.get("overall_score")
        if isinstance(mid, str) and mid and isinstance(score, (int, float)):
            out[mid] = float(score)
    return out


def _bracket_slice(text: str, start: int) -> str | None:
    depth = 0
    in_str = False
    esc = False
    for i in range(start, len(text)):
        ch = text[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                return text[start:i + 1]
    return None


def fetch_llmstats_scores() -> dict[str, float]:
    html = _http_text(LLMSTATS_URL)
    if not html:
        return {}
    return _parse_llmstats_html(html)


def fetch_openevals_scores() -> dict[str, float]:
    """OpenEvals DeepSWE pass rate per base model.

    The board lists many quants/efforts per base model; the best demonstrated
    run (max pass rate) is the capability signal for that model.
    """
    raw = _http_json(OPENEVALS_URL)
    rows = raw.get("rows") if isinstance(raw, dict) else raw if isinstance(raw, list) else None
    if not isinstance(rows, list):
        return {}
    best: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        base = row.get("base_model") or row.get("family")
        rate = row.get("pass_rate")
        if not isinstance(base, str) or not base or not isinstance(rate, (int, float)):
            continue
        best[base] = max(best.get(base, -1.0), float(rate))
    return {k: v for k, v in best.items() if v >= 0.0}


def fetch_external_sources(force: bool = False) -> dict[str, dict[str, float]]:
    """Return the three external index score maps, cached for 24h.

    A failed refresh keeps the last good cache (same policy as the other
    enrichment providers).
    """
    cached = _load_cache(force)
    if cached is not None:
        print(
            "cross-index: using cached external scores "
            f"({', '.join(f'{k}={len(v)}' for k, v in cached.items())})",
            file=sys.stderr,
        )
        return cached

    print("cross-index: fetching BenchLM / LLM-Stats / OpenEvals scores...", file=sys.stderr)
    fresh = {
        BENCHLM: fetch_benchlm_scores(),
        LLMSTATS: fetch_llmstats_scores(),
        OPENEVALS: fetch_openevals_scores(),
    }
    fresh = {k: v for k, v in fresh.items() if v}
    if not fresh:
        # Network down and no fresh cache: try an expired cache as stale fallback.
        if CROSS_INDEX_CACHE_FILE.exists():
            try:
                payload = json.loads(CROSS_INDEX_CACHE_FILE.read_text())
                sources = payload.get("sources")
                if isinstance(sources, dict) and sources:
                    print("cross-index: using stale cached external scores", file=sys.stderr)
                    return _floor_llmstats(sources)
            except (json.JSONDecodeError, OSError):
                pass
        return {}
    # Merge with previous cache so one source failing does not erase its data.
    merged: dict[str, dict[str, float]] = {}
    if CROSS_INDEX_CACHE_FILE.exists():
        try:
            old = json.loads(CROSS_INDEX_CACHE_FILE.read_text()).get("sources", {})
            if isinstance(old, dict):
                merged.update(old)
        except (json.JSONDecodeError, OSError):
            pass
    merged.update(fresh)
    _save_cache(merged)
    for k in (BENCHLM, LLMSTATS, OPENEVALS):
        print(f"cross-index: {INDEX_LABELS[k]}: {len(merged.get(k, {}))} scored models", file=sys.stderr)
    return _floor_llmstats(merged)


# ── Name canonicalization / matching ────────────────────────────────────────

def canonical_key(name: str) -> str:
    """Conservative cross-index key: project slug normalizer + alnum fold."""
    if not isinstance(name, str):
        return ""
    slug = normalize_slug(name)
    return re.sub(r"[^a-z0-9]", "", slug)


def match_score(model_id: str, score_map: dict[str, float] | None) -> float | None:
    """Match a provider model id to an index score map (exact then fuzzy)."""
    if not model_id or not score_map:
        return None
    candidates = [model_id]
    if "/" in model_id:
        bare = model_id.split("/", 1)[1]
        candidates.extend([bare, model_id.replace("/", "-")])
    for base in list(candidates):
        for suf in (":free", "-free", "-preview", "-latest"):
            if base.endswith(suf):
                candidates.append(base[: -len(suf)])
    seen: set[str] = set()
    uniq: list[str] = []
    for cand in candidates:
        if cand and cand not in seen:
            seen.add(cand)
            uniq.append(cand)
    for cand in uniq:
        if cand in score_map:
            return float(score_map[cand])
    matched = fuzzy_match_slug(model_id, score_map)
    if matched is not None and matched in score_map:
        return float(score_map[matched])
    return None


# ── Score matrix ────────────────────────────────────────────────────────────

class ScoreMatrix:
    def __init__(self, indices: list[str]):
        self.indices = indices
        self.keys: list[str] = []
        self._key_index: dict[str, int] = {}
        # cells[key][index] = raw score
        self.cells: dict[str, dict[str, float]] = {}
        # original source name per (key, index), for the long CSV
        self.names: dict[str, dict[str, str]] = {}

    def add_cell(self, key: str, index: str, score: float, source_name: str = "") -> None:
        if not key or not isinstance(score, (int, float)) or math.isnan(score):
            return
        if key not in self.cells:
            self._key_index[key] = len(self.keys)
            self.keys.append(key)
            self.cells[key] = {}
            self.names[key] = {}
        row = self.cells[key]
        if index in row:
            # Duplicate names within one index: average (rare; keeps one cell).
            row[index] = (row[index] + float(score)) / 2.0
        else:
            row[index] = float(score)
            self.names[key][index] = source_name or index

    def add(self, index: str, name: str, score: float) -> None:
        key = canonical_key(name)
        self.add_cell(key, index, score, str(name))

    def observed(self, key: str) -> dict[str, float]:
        return self.cells.get(key, {})

    def n_cells(self) -> int:
        return sum(len(r) for r in self.cells.values())

    def rows_with_multiple_indices(self) -> list[str]:
        return [k for k in self.keys if len(self.cells[k]) >= 2]


def build_matrix(index_scores: dict[str, dict[str, float]]) -> ScoreMatrix:
    indices = [i for i in INDEX_ORDER if i in index_scores and index_scores[i]]
    indices += [i for i in index_scores if i not in indices and index_scores[i]]
    m = ScoreMatrix(indices)
    for index in indices:
        for name, score in index_scores[index].items():
            m.add(index, name, score)
    return m


# ── Connectivity ───────────────────────────────────────────────────────────

def connectivity_report(matrix: ScoreMatrix) -> dict[str, Any]:
    idx = matrix.indices
    counts = {j: 0 for j in idx}
    shared_with_others = {j: 0 for j in idx}
    pair_shared: dict[tuple[str, str], int] = {}
    for key in matrix.keys:
        present = [j for j in idx if j in matrix.cells[key]]
        for j in present:
            counts[j] += 1
            if len(present) >= 2:
                shared_with_others[j] += 1
        for a in range(len(present)):
            for b in range(a + 1, len(present)):
                pair = tuple(sorted((present[a], present[b])))  # type: ignore[assignment]
                pair_shared[pair] = pair_shared.get(pair, 0) + 1

    # Index overlap graph connectivity.
    adjacency: dict[str, set[str]] = {j: set() for j in idx}
    for (a, b), n in pair_shared.items():
        if n >= 1:
            adjacency[a].add(b)
            adjacency[b].add(a)
    connected = True
    if idx:
        seen = {idx[0]}
        stack = [idx[0]]
        while stack:
            cur = stack.pop()
            for nb in adjacency[cur]:
                if nb not in seen:
                    seen.add(nb)
                    stack.append(nb)
        connected = len(seen) == len(idx)

    each_has_three = all(shared_with_others[j] >= MIN_SHARED for j in idx)
    return {
        "indices": idx,
        "counts": counts,
        "shared_with_others": shared_with_others,
        "pair_shared": {f"{a}|{b}": n for (a, b), n in sorted(pair_shared.items())},
        "connected": connected,
        "each_index_has_min_shared": each_has_three,
        "ok": connected and each_has_three,
    }


# ── Pair-proportion imputation ──────────────────────────────────────────────

def _mean(values: list[float]) -> float:
    return sum(values) / len(values)


def _target_allows_negative(matrix: ScoreMatrix, target_index: str) -> bool:
    values = [
        matrix.cells[key][target_index]
        for key in matrix.keys
        if target_index in matrix.cells[key]
    ]
    return bool(values) and min(values) < 0.0


def _finite(value: Any) -> bool:
    return isinstance(value, (int, float)) and math.isfinite(float(value))


def _estimates_from_cells(
    cells: dict[str, dict[str, float]],
    indices: list[str],
    keys: list[str],
    row_key: str,
    target_index: str,
    allow_negative: bool,
) -> list[float]:
    """Every valid (source index, anchor model) pair yields one x.

        s_a : s_b == t_a : x      =>      x = t_a * s_b / s_a

    where the anchor carries both ``s_a`` (source) and ``t_a`` (target), and
    the row being estimated carries ``s_b`` on the source index.  Zero or
    non-finite scores cannot define a ratio; negative x values are rejected
    when the target index's observed scale is wholly non-negative.
    """
    row = cells.get(row_key, {})
    estimates: list[float] = []

    for source_index in indices:
        if source_index == target_index:
            continue
        s_b = row.get(source_index)
        if not _finite(s_b) or float(s_b) == 0.0:
            continue
        s_b = float(s_b)

        for anchor_key in keys:
            if anchor_key == row_key:
                continue
            anchor = cells.get(anchor_key, {})
            s_a = anchor.get(source_index)
            t_a = anchor.get(target_index)
            if not (_finite(s_a) and _finite(t_a)):
                continue
            s_a, t_a = float(s_a), float(t_a)
            if s_a == 0.0:
                continue
            estimate = t_a * s_b / s_a
            if not math.isfinite(estimate):
                continue
            if not allow_negative and estimate < 0.0:
                continue
            estimates.append(estimate)

    return estimates


def _pair_proportion_impute_with_stats(
    matrix: ScoreMatrix,
) -> tuple[
    dict[str, dict[str, dict[str, float | bool]]],
    dict[str, int | bool],
]:
    """Fill missing cells and report how many synchronous passes ran."""
    work: dict[str, dict[str, float]] = {
        key: dict(cells) for key, cells in matrix.cells.items()
    }
    allow_negative = {j: _target_allows_negative(matrix, j) for j in matrix.indices}
    fill_passes = 0

    for _pass in range(MAX_FILL_PASSES):
        ready: dict[tuple[str, str], float] = {}
        for key in matrix.keys:
            row = work[key]
            for index in matrix.indices:
                if index in row:
                    continue
                estimates = _estimates_from_cells(
                    work, matrix.indices, matrix.keys, key, index,
                    allow_negative[index],
                )
                if estimates:
                    ready[(key, index)] = _mean(estimates)
        if not ready:
            break
        fill_passes += 1
        for (key, index), value in ready.items():
            work[key][index] = value

    out: dict[str, dict[str, dict[str, float | bool]]] = {}
    for key in matrix.keys:
        row_out: dict[str, dict[str, float | bool]] = {}
        for index in matrix.indices:
            if index in matrix.cells[key]:
                value = matrix.cells[key][index]
                row_out[index] = {"value": round(float(value), 3), "observed": True}
                continue
            if index not in work[key]:
                continue
            estimates = _estimates_from_cells(
                work, matrix.indices, matrix.keys, key, index,
                allow_negative[index],
            )
            if estimates:
                value, n_est = _mean(estimates), len(estimates)
            else:  # unreachable fixpoint edge: keep the pass value
                value, n_est = work[key][index], 1
            row_out[index] = {
                "value": round(value, 3),
                "observed": False,
                "estimates": n_est,
            }
        out[key] = row_out
    stats = {
        "fill_passes": fill_passes,
        "max_fill_passes": MAX_FILL_PASSES,
        "fill_pass_cap_reached": fill_passes == MAX_FILL_PASSES,
    }
    return out, stats


def pair_proportion_impute(
    matrix: ScoreMatrix,
) -> dict[str, dict[str, dict[str, float | bool]]]:
    """Fill missing cells by iterative cross-model score proportions."""
    out, _stats = _pair_proportion_impute_with_stats(matrix)
    return out


# Descriptive aliases for callers/tests that name the operation directly.
fill_missing_scores = pair_proportion_impute
fill_missing_cells = pair_proportion_impute
impute_missing_cells = pair_proportion_impute
pair_impute_matrix = pair_proportion_impute


def impute_matrix(
    matrix: ScoreMatrix,
) -> dict[str, dict[str, dict[str, float | bool]]]:
    """Fill missing cells via pair proportions; observed cells verbatim."""
    return pair_proportion_impute(matrix)


# ── Artifacts ──────────────────────────────────────────────────────────────

def write_scores_csv(matrix: ScoreMatrix, path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["model_key", "index", "source_name", "score"])
        for key in matrix.keys:
            for index in matrix.indices:
                if index in matrix.cells[key]:
                    w.writerow([key, index, matrix.names[key].get(index, ""), matrix.cells[key][index]])
                    n += 1
    return n


def write_matrix_csv(
    matrix: ScoreMatrix,
    imputed: dict[str, dict[str, dict[str, float | bool]]],
    path: Path,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["model_key", *matrix.indices, "observed_indices"])
        for key in matrix.keys:
            row = imputed.get(key, {})
            vals = []
            for index in matrix.indices:
                cell = row.get(index)
                if cell is None:
                    vals.append("")
                else:
                    vals.append(("" if cell["observed"] else "~") + f'{cell["value"]:.1f}')
            n_obs = sum(1 for j in matrix.indices if j in matrix.cells[key])
            w.writerow([key, *vals, n_obs])


def write_report_json(report: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, sort_keys=True))


# ── Pipeline consensus enrichment ───────────────────────────────────────────

def _index_range(score_map: dict[str, float] | None) -> tuple[float, float] | None:
    if not score_map:
        return None
    vals = [v for v in score_map.values() if isinstance(v, (int, float))]
    if len(vals) < 2:
        return None
    lo, hi = min(vals), max(vals)
    return (lo, hi) if hi > lo else None


def _minmax_to_aa(
    value: float,
    src_range: tuple[float, float] | None,
    dst_range: tuple[float, float] = (AA_SCALE_LO, AA_SCALE_HI),
) -> float:
    if src_range is None:
        return float(value)
    lo, hi = src_range
    dst_lo, dst_hi = dst_range
    ratio = (float(value) - lo) / (hi - lo)
    ratio = min(1.0, max(0.0, ratio))
    return dst_lo + ratio * (dst_hi - dst_lo)


def _family_cap(model_id: str, score: float) -> float:
    # Reuse the single family-cap policy (Gemma 4 density, Flint).
    try:
        from fetch_scoring import _cap_telperion_intelligence
        capped = _cap_telperion_intelligence(model_id, score)
        return float(capped) if capped is not None else float(score)
    except Exception:
        return float(score)


def enrich_with_cross_index(
    models: list[dict[str, Any]],
    *,
    aa_data: dict[str, dict[str, Any]] | None = None,
    arena_data: dict[str, dict[str, Any]] | None = None,
    telperion_data: dict[str, dict[str, Any]] | None = None,
    sources: dict[str, dict[str, float]] | None = None,
    use_imputation: bool = True,
    baseline_intel: dict[str, float] | None = None,
) -> dict[str, Any]:
    """Average every available index onto the AA scale and write intelligence.

    For each catalog model we collect raw scores from AA, Arena (its ELO
    conversion is already AA-calibrated), Telperion and the three external
    indices, min/max-normalize Telperion/BenchLM/LLM-Stats/OpenEvals onto the
    AA range, and average the available normalized values.  Missing indices
    are estimated by iterative pair proportions on the RICH source-union
    matrix (hundreds of overlapping models): every model pair that can form
    a valid proportion contributes an x, and each missing cell is their mean.
    Imputed cells carry half weight, only join for rows anchored by >=2
    observed indices, and only for well-connected indices — imputation fills
    gaps without inventing evidence for a model seen by a single index.
    Family caps run after the average so cap ordering is consistent.

    Models with no index match are left untouched (the floor/guess stages own
    them).  Hardcoded overrides run after this stage and still win.
    """
    sources = sources or {}

    # Build raw score maps for the six indices.
    aa_scores: dict[str, float] = {}
    if aa_data:
        for slug, entry in aa_data.items():
            if isinstance(entry, dict) and isinstance(entry.get("intelligence"), (int, float)):
                aa_scores[slug] = float(entry["intelligence"])

    arena_scores: dict[str, float] = {}
    if arena_data:
        try:
            from fetch_scoring import normalize_elo_to_intelligence
        except Exception:
            normalize_elo_to_intelligence = lambda elo: max(float(elo) - 1100.0, 0.0) * 0.04  # noqa: E731
        for name, entry in arena_data.items():
            if isinstance(entry, dict) and isinstance(entry.get("elo"), (int, float)):
                arena_scores[name] = normalize_elo_to_intelligence(float(entry["elo"]))

    telperion_scores: dict[str, float] = {}
    if telperion_data:
        for key, entry in telperion_data.items():
            if isinstance(entry, dict) and isinstance(entry.get("intelligence"), (int, float)):
                telperion_scores[key] = float(entry["intelligence"])

    index_maps: dict[str, dict[str, float]] = {
        AA: aa_scores,
        ARENA: arena_scores,
        TELPERION: telperion_scores,
        BENCHLM: sources.get(BENCHLM, {}),
        LLMSTATS: sources.get(LLMSTATS, {}),
        OPENEVALS: sources.get(OPENEVALS, {}),
    }
    index_maps = {k: v for k, v in index_maps.items() if v}

    # Per-index min/max ranges.  AA is the reference scale and Arena ELO is
    # already converted onto that scale by normalize_elo_to_intelligence;
    # both pass through unchanged.  Every other index (Telperion, BenchLM,
    # LLM-Stats, OpenEvals) is linearly mapped from its own observed range
    # onto the AA range.
    ranges: dict[str, tuple[float, float] | None] = {AA: None, ARENA: None}
    for index in index_maps:
        if index not in (AA, ARENA):
            ranges[index] = _index_range(index_maps[index])
    # Destination range is the AA population actually present (3..65 in
    # production); fall back to the canonical AA scale without AA data.
    aa_dst_range = _index_range(aa_scores) or (AA_SCALE_LO, AA_SCALE_HI)

    # Per-model raw matches.
    model_raw: list[dict[str, float]] = []
    match_counts: dict[str, int] = {j: 0 for j in index_maps}
    for model in models:
        if model.get("match_id") == "":
            model_raw.append({})
            continue
        model_id = str(model.get("match_id") or model.get("id") or "")
        found: dict[str, float] = {}
        for index, score_map in index_maps.items():
            score = match_score(model_id, score_map)
            if score is not None:
                found[index] = score
                match_counts[index] += 1
        model_raw.append(found)

    # Fill missing cells by ITERATIVE pair proportions on the RICH
    # source-union matrix (hundreds of overlapping models), not on the sparse
    # catalog rows.  Observed cells anchor every ratio; filled cells then
    # anchor later passes and the final re-aggregation, so a catalog model
    # whose missing index is estimable only through an intermediary cell is
    # still scored.
    union_matrix: ScoreMatrix | None = None
    filled: dict[str, dict[str, dict[str, float | bool]]] | None = None
    allow_negative: dict[str, bool] = {}
    connectivity: dict[str, Any] | None = None
    trusted_impute: set[str] = set()
    if use_imputation and len(index_maps) >= 2:
        try:
            union_matrix = build_matrix(index_maps)
            if union_matrix.n_cells() >= 6 and union_matrix.rows_with_multiple_indices():
                connectivity = connectivity_report(union_matrix)
                allow_negative = {j: _target_allows_negative(union_matrix, j) for j in index_maps}
                filled = pair_proportion_impute(union_matrix)
                if connectivity.get("ok"):
                    trusted_impute = {
                        j for j, n in connectivity["shared_with_others"].items()
                        if n >= MIN_SHARED
                    }
        except Exception as e:  # estimation is advisory; averaging still works
            print(f"cross-index: pair-proportion fill skipped ({e})", file=sys.stderr)
            union_matrix = None
            filled = None

    updated = 0
    for mi, model in enumerate(models):
        found = model_raw[mi]
        if not found:
            continue
        model_id = str(model.get("match_id") or model.get("id") or "")

        normalized: dict[str, float] = {}
        for index, raw in found.items():
            if index in (AA, ARENA):
                normalized[index] = float(raw)
            else:
                normalized[index] = _minmax_to_aa(raw, ranges.get(index), aa_dst_range)

        # Equal-weight average of OBSERVED normalized index scores.
        weight_sum = 0.0
        value_sum = 0.0
        contributions: dict[str, float] = {}
        for index, val in normalized.items():
            value_sum += val
            weight_sum += 1.0
            contributions[index] = round(val, 1)

        # Pair-proportion-imputed missing cells join at half weight, only for
        # rows anchored by >=2 observed indices and only for well-connected
        # indices.  Estimates average every valid model pair (anchors may
        # themselves be filled cells); a single noisy anchor cannot veto the
        # join, but a large outlier can move the mean — the divergence gate
        # and family caps bound the damage downstream.
        imputed_contrib: dict[str, float] = {}
        if filled is not None and len(found) >= 2 and trusted_impute:
            self_key = canonical_key(model_id) if model_id else ""
            for index in index_maps:
                if index in found or index not in trusted_impute:
                    continue
                estimates: list[float] = []
                allow_neg = allow_negative.get(index, False)
                for source_index, s_b in found.items():
                    if source_index == index:
                        continue
                    if not _finite(s_b) or float(s_b) == 0.0:
                        continue
                    s_b = float(s_b)
                    for anchor_key, anchor in filled.items():
                        if anchor_key == self_key:
                            continue
                        a_s = anchor.get(source_index)
                        a_t = anchor.get(index)
                        if a_s is None or a_t is None:
                            continue
                        s_a, t_a = float(a_s["value"]), float(a_t["value"])
                        if s_a == 0.0:
                            continue
                        estimate = t_a * s_b / s_a
                        if not math.isfinite(estimate):
                            continue
                        if not allow_neg and estimate < 0.0:
                            continue
                        estimates.append(estimate)
                if not estimates:
                    continue
                raw_pred = _mean(estimates)
                norm_pred = (
                    raw_pred
                    if index in (AA, ARENA)
                    else _minmax_to_aa(raw_pred, ranges.get(index), aa_dst_range)
                )
                value_sum += 0.5 * norm_pred
                weight_sum += 0.5
                imputed_contrib[index] = round(norm_pred, 1)

        if weight_sum <= 0:
            continue
        consensus = round(value_sum / weight_sum, 1)

        # Divergence gate: preserve trusted AA/Arena intelligence unless the
        # cross-index consensus represents a material downward departure
        # (>=10 points), never pull scores up.  This matches the project's
        # inflation-mitigation policy (commit 52956ce) and only applies when a
        # baseline intelligence was recorded prior to this stage (AA+Arena+Telperion).
        if baseline_intel is not None and model_id in baseline_intel:
            existing = baseline_intel[model_id]
            if consensus < existing - 10.0:
                # Material downward divergence: use consensus as mitigation
                pass
            else:
                # No significant divergence or upward movement: keep existing
                consensus = existing
        consensus = _family_cap(model_id, consensus)

        model["intelligence"] = consensus
        srcs = [INDEX_LABELS.get(j, j) for j in normalized]
        model["intelligence_source"] = "cross-index consensus (" + ", ".join(srcs) + ")"
        note_parts = [f"{INDEX_LABELS.get(j, j)}={v}" for j, v in contributions.items()]
        if imputed_contrib:
            note_parts.append(
                "imputed(half-weight): "
                + ", ".join(f"{INDEX_LABELS.get(j, j)}={v}" for j, v in imputed_contrib.items())
            )
        model["intelligence_note"] = "; ".join(note_parts)
        model["cross_index_scores"] = {
            "observed": contributions,
            "imputed": imputed_contrib,
            "method": "pair-proportion" if filled is not None else None,
        }
        updated += 1

    return {
        "updated": updated,
        "match_counts": match_counts,
        "connectivity": connectivity,
        "method": "pair-proportion" if filled is not None else None,
    }


# ── Standalone analysis CLI ─────────────────────────────────────────────────

def _load_local_index_scores() -> dict[str, dict[str, float]]:
    """Load AA/Arena/Telperion scores from local caches for the analysis CLI."""
    out: dict[str, dict[str, float]] = {}
    try:
        from model_utils import load_cache as load_aa
        aa = load_aa()
        if isinstance(aa, dict):
            out[AA] = {
                k: float(v["intelligence"])
                for k, v in aa.items()
                if isinstance(v, dict) and isinstance(v.get("intelligence"), (int, float))
            }
    except Exception as e:
        print(f"cross-index: AA cache unavailable: {e}", file=sys.stderr)
    try:
        from fetch_scoring import load_arena_cache, normalize_elo_to_intelligence
        arena = load_arena_cache()
        if isinstance(arena, dict):
            out[ARENA] = {
                k: normalize_elo_to_intelligence(float(v["elo"]))
                for k, v in arena.items()
                if isinstance(v, dict) and isinstance(v.get("elo"), (int, float))
            }
    except Exception as e:
        print(f"cross-index: arena cache unavailable: {e}", file=sys.stderr)
    try:
        from fetch_scoring import load_telperion_cache
        tel = load_telperion_cache()
        if isinstance(tel, dict):
            out[TELPERION] = {
                k: float(v["intelligence"])
                for k, v in tel.items()
                if isinstance(v, dict) and isinstance(v.get("intelligence"), (int, float))
            }
    except Exception as e:
        print(f"cross-index: telperion cache unavailable: {e}", file=sys.stderr)
    return out


def run_analysis(out_dir: Path, force: bool = False) -> dict[str, Any]:
    external = fetch_external_sources(force=force)
    local = _load_local_index_scores()
    index_scores = {**local, **external}
    matrix = build_matrix(index_scores)

    connectivity = connectivity_report(matrix)
    imputed, impute_stats = _pair_proportion_impute_with_stats(matrix)
    imputed_cells = [
        cell
        for row in imputed.values()
        for cell in row.values()
        if not cell["observed"]
    ]
    pair_imputed = len(imputed_cells)
    avg_estimates = (
        round(sum(cell.get("estimates", 0) for cell in imputed_cells) / pair_imputed, 1)
        if pair_imputed else 0.0
    )

    n_long = write_scores_csv(matrix, out_dir / "scores.csv")
    write_matrix_csv(matrix, imputed, out_dir / "scores-matrix.csv")

    report = {
        "generated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "n_models": len(matrix.keys),
        "n_cells": matrix.n_cells(),
        "n_long_rows": n_long,
        "connectivity": connectivity,
        "matrix_imputation": "pair-proportion",
        "fill_passes": impute_stats["fill_passes"],
        "pair_imputed_cells": pair_imputed,
        "avg_impute_estimates": avg_estimates,
    }
    write_report_json(report, out_dir / "cross-index-report.json")
    return report


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Cross-index score pair-proportion analysis")
    parser.add_argument("--force", action="store_true", help="Bypass 24h source cache")
    parser.add_argument("--out-dir", default=str(_REPO_ROOT / "cross-index-data"))
    args = parser.parse_args(argv)

    report = run_analysis(Path(args.out_dir), force=args.force)
    c = report["connectivity"]
    print(f"models={report['n_models']} cells={report['n_cells']} long_rows={report['n_long_rows']}")
    print("connectivity:", "OK" if c["ok"] else "INSUFFICIENT",
          f"connected={c['connected']} each>=3={c['each_index_has_min_shared']}")
    for j, n in c["shared_with_others"].items():
        print(f"  {INDEX_LABELS.get(j, j):20s} n={c['counts'][j]:4d} shared={n:4d}")
    print(f"pair-proportion fill_passes={report['fill_passes']} "
          f"imputed_cells={report['pair_imputed_cells']} "
          f"avg_estimates={report['avg_impute_estimates']}")
    print(f"artifacts written to {args.out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
