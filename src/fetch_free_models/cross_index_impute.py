"""Cross-index intelligence-score collection, one-factor imputation, consensus.

Procedure (see task spec):

1. Collect scores from external indices -- BenchLM (benchlm.ai), LLM-Stats
   (llm-stats.com RSC payload), OpenEvals (HF static space results.json) --
   plus the local AA / Arena / Telperion snapshots.
2. Build a long-format score matrix and verify connectivity: every index must
   overlap the others through at least ``MIN_SHARED`` models and the index
   overlap graph must be connected.
3. Assess pairwise linearity (raw Pearson r; logit r for bounded percentage
   scales) and choose a per-index transform.
4. Fit the one-factor model  ``y*_ij = a_j + b_j * theta_i``  by alternating
   least squares with ridge regularization lambda.
5. Select lambda with exact leave-one-out CV over multi-index cells and report
   per-index LOO RMSE next to each index's own std.dev (RMSE ~= std means the
   model adds nothing over the index mean).
6. Impute missing cells, write ``scores.csv`` / wide matrix / JSON report, and
   expose :func:`enrich_with_cross_index` for the fetch pipeline.

The pipeline scoring rule is the operator's: every index is min/max-normalized
onto the AA scale and the available index scores are averaged.  ALS-imputed
cells may join that average only for rows anchored by >=2 observed indices and
carry half weight, so imputation fills gaps without inventing evidence for a
model seen by a single index.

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
from typing import Any, Callable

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

# Lambda grid for LOO-CV (ridge fraction in standardized space).
LAMBDA_GRID = [0.0, 0.01, 0.03, 0.1, 0.3, 1.0]
DEFAULT_LAMBDA = 0.1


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
        return sources if isinstance(sources, dict) else None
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
                    return sources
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
    return merged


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


# ── Linearity assessment ────────────────────────────────────────────────────

def _pearson(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 3:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    if sxx <= 0 or syy <= 0:
        return None
    return sxy / math.sqrt(sxx * syy)


def _logit(v: float, lo: float, hi: float) -> float:
    span = hi - lo
    p = (v - lo) / span if span > 0 else 0.5
    p = min(1 - 1e-4, max(1e-4, p))
    return math.log(p / (1 - p))


def _sigmoid(z: float) -> float:
    if z >= 0:
        e = math.exp(-z)
        return 1.0 / (1.0 + e)
    e = math.exp(z)
    return e / (1.0 + e)


def assess_linearity(matrix: ScoreMatrix) -> dict[str, Any]:
    """Pairwise Pearson r on raw and logit-transformed shared cells."""
    idx = matrix.indices
    # Per-index empirical bounds for a possible logit transform.
    bounds: dict[str, tuple[float, float]] = {}
    for j in idx:
        vals = [matrix.cells[k][j] for k in matrix.keys if j in matrix.cells[k]]
        if vals:
            lo, hi = min(vals), max(vals)
            pad = (hi - lo) * 0.05 or 1.0
            bounds[j] = (lo - pad, hi + pad)

    pairs: list[dict[str, Any]] = []
    raw_strength: dict[str, list[float]] = {j: [] for j in idx}
    logit_strength: dict[str, list[float]] = {j: [] for j in idx}
    for ai in range(len(idx)):
        for bi in range(ai + 1, len(idx)):
            a, b = idx[ai], idx[bi]
            xs: list[float] = []
            ys: list[float] = []
            for key in matrix.keys:
                row = matrix.cells[key]
                if a in row and b in row:
                    xs.append(row[a])
                    ys.append(row[b])
            if len(xs) < 5:
                continue
            r_raw = _pearson(xs, ys)
            # Logit only meaningful for bounded-ish scales inside (0,100).
            r_logit = None
            ba, bb = bounds.get(a), bounds.get(b)
            if ba and bb and 0 <= min(xs) and max(xs) <= 100 and 0 <= min(ys) and max(ys) <= 100:
                lx = [_logit(x, *ba) for x in xs]
                ly = [_logit(y, *bb) for y in ys]
                r_logit = _pearson(lx, ly)
            pairs.append({
                "a": a, "b": b, "n": len(xs),
                "r_raw": round(r_raw, 4) if r_raw is not None else None,
                "r_logit": round(r_logit, 4) if r_logit is not None else None,
            })
            if r_raw is not None:
                raw_strength[a].append(abs(r_raw))
                raw_strength[b].append(abs(r_raw))
            if r_logit is not None:
                logit_strength[a].append(abs(r_logit))
                logit_strength[b].append(abs(r_logit))

    # Choose logit for an index when it improves that index's mean |r|.
    transforms: dict[str, str] = {}
    for j in idx:
        raw_mean = sum(raw_strength[j]) / len(raw_strength[j]) if raw_strength[j] else 0.0
        log_mean = sum(logit_strength[j]) / len(logit_strength[j]) if logit_strength[j] else 0.0
        transforms[j] = "logit" if log_mean > raw_mean + 0.03 else "identity"

    saturation: dict[str, float] = {}
    for j in idx:
        vals = sorted(matrix.cells[k][j] for k in matrix.keys if j in matrix.cells[k])
        if len(vals) >= 8:
            hi = vals[-1]
            lo = vals[0]
            near_top = sum(1 for v in vals if hi - v <= 0.05 * (hi - lo or 1.0))
            saturation[j] = round(near_top / len(vals), 3)

    return {
        "pairs": pairs,
        "transforms": transforms,
        "saturation_fraction_top5pct": saturation,
    }


# ── One-factor ALS model ────────────────────────────────────────────────────

class _Transform:
    __slots__ = ("kind", "lo", "hi", "mean", "std")

    def __init__(self, kind: str, lo: float, hi: float, mean: float, std: float):
        self.kind = kind
        self.lo = lo
        self.hi = hi
        self.mean = mean
        self.std = std if std > 1e-9 else 1.0

    def forward(self, v: float) -> float:
        if self.kind == "logit":
            return _logit(v, self.lo, self.hi)
        return v

    def inverse(self, z: float) -> float:
        if self.kind == "logit":
            return self.lo + (self.hi - self.lo) * _sigmoid(z)
        return z

    def standardize(self, v_raw: float) -> float:
        return (self.forward(v_raw) - self.mean) / self.std

    def unstandardize(self, z_std: float) -> float:
        return self.inverse(self.mean + self.std * z_std)


def _build_transforms(matrix: ScoreMatrix, kinds: dict[str, str] | None) -> dict[str, _Transform]:
    kinds = kinds or {}
    out: dict[str, _Transform] = {}
    for j in matrix.indices:
        vals = [matrix.cells[k][j] for k in matrix.keys if j in matrix.cells[k]]
        if not vals:
            continue
        lo, hi = min(vals), max(vals)
        pad = (hi - lo) * 0.05 or 1.0
        kind = kinds.get(j, "identity")
        t = _Transform(kind, lo - pad, hi + pad, 0.0, 1.0)
        fvals = [t.forward(v) for v in vals]
        mean = sum(fvals) / len(fvals)
        std = math.sqrt(sum((v - mean) ** 2 for v in fvals) / len(fvals))
        t.mean, t.std = mean, std
        out[j] = t
    return out


def _als_fit(
    obs: list[tuple[int, int, float]],
    n_rows: int,
    n_idx: int,
    lam: float,
    max_iter: int = 40,
    skip: int | None = None,
) -> tuple[list[float], list[float], list[float]]:
    """Fit standardized one-factor model.

    obs entries are (row_index, index_position, standardized_value).
    Returns (alpha, beta, theta).
    """
    by_j: list[list[tuple[int, float]]] = [[] for _ in range(n_idx)]
    by_i: list[list[tuple[int, float]]] = [[] for _ in range(n_rows)]
    for pos, (ri, j, z) in enumerate(obs):
        if pos == skip:
            continue
        by_j[j].append((ri, z))
        by_i[ri].append((j, z))

    theta = [0.0] * n_rows
    for ri in range(n_rows):
        pts = by_i[ri]
        if pts:
            theta[ri] = sum(z for _, z in pts) / len(pts)

    alpha = [0.0] * n_idx
    beta = [1.0] * n_idx

    for _ in range(max_iter):
        for j in range(n_idx):
            pts = by_j[j]
            if len(pts) >= 2:
                mt = sum(theta[ri] for ri, _ in pts) / len(pts)
                mz = sum(z for _, z in pts) / len(pts)
                sxx = sum((theta[ri] - mt) ** 2 for ri, _ in pts)
                sxy = sum((theta[ri] - mt) * (z - mz) for ri, z in pts)
                # lambda is a ridge FRACTION of the index's observation count,
                # so its strength is comparable across indices/fold sizes.
                ridge = lam * len(pts)
                beta[j] = sxy / (sxx + ridge) if (sxx + ridge) > 0 else 1.0
                alpha[j] = mz - beta[j] * mt
            elif len(pts) == 1:
                ri, z = pts[0]
                alpha[j] = z - beta[j] * theta[ri]

        max_delta = 0.0
        for ri in range(n_rows):
            pts = by_i[ri]
            if not pts:
                continue
            num = 0.0
            den = lam * len(pts)  # ridge fraction toward standardized mean 0
            for j, z in pts:
                num += beta[j] * (z - alpha[j])
                den += beta[j] * beta[j]
            new_t = num / den if den > 0 else 0.0
            max_delta = max(max_delta, abs(new_t - theta[ri]))
            theta[ri] = new_t

        # Gauge fix: theta ~ N(0,1); absorb into alpha/beta.
        active = [ri for ri in range(n_rows) if by_i[ri]]
        if active:
            mt = sum(theta[ri] for ri in active) / len(active)
            var = sum((theta[ri] - mt) ** 2 for ri in active) / len(active)
            sd = math.sqrt(var) if var > 1e-12 else 1.0
            for ri in active:
                theta[ri] = (theta[ri] - mt) / sd
            for j in range(n_idx):
                alpha[j] += beta[j] * mt
                beta[j] *= sd

        if max_delta < 1e-7:
            break

    return alpha, beta, theta


class FactorFit:
    def __init__(
        self,
        matrix: ScoreMatrix,
        transforms: dict[str, _Transform],
        lam: float,
        alpha: list[float],
        beta: list[float],
        theta: list[float],
    ):
        self.matrix = matrix
        self.transforms = transforms
        self.lam = lam
        self.alpha = alpha
        self.beta = beta
        self.theta = theta

    def predict_std(self, row_pos: int, j_pos: int) -> float:
        return self.alpha[j_pos] + self.beta[j_pos] * self.theta[row_pos]

    def predict_raw(self, key: str, index: str) -> float | None:
        if index not in self.matrix.indices:
            return None
        ri = self.matrix._key_index.get(key)
        jp = self.matrix.indices.index(index)
        if ri is None:
            return None
        t = self.transforms.get(index)
        z = self.predict_std(ri, jp)
        return t.unstandardize(z) if t else z

    def infer_row(
        self, observed: dict[str, float], ridge_frac: float = DEFAULT_LAMBDA
    ) -> tuple[float, dict[str, float]]:
        """Apply the fitted index calibrations to a NEW row.

        Given raw observed scores for an arbitrary model, infer its latent
        theta by ridge least squares in standardized space, then return
        ``(theta, {index: clipped_raw_prediction})`` for every fitted index.
        Predictions are clipped to each index's empirical (padded) bounds so
        extrapolation cannot emit negative or out-of-range scores.
        """
        pts: list[tuple[int, float]] = []
        for index, raw in observed.items():
            if index not in self.matrix.indices or index not in self.transforms:
                continue
            jp = self.matrix.indices.index(index)
            pts.append((jp, self.transforms[index].standardize(float(raw))))
        if not pts:
            return 0.0, {}
        num = 0.0
        den = ridge_frac * len(pts)
        for jp, z in pts:
            num += self.beta[jp] * (z - self.alpha[jp])
            den += self.beta[jp] * self.beta[jp]
        theta = num / den if den > 0 else 0.0
        preds: dict[str, float] = {}
        for jp, index in enumerate(self.matrix.indices):
            zhat = self.alpha[jp] + self.beta[jp] * theta
            t = self.transforms[index]
            raw = t.unstandardize(zhat)
            raw = min(t.hi, max(t.lo, raw))
            preds[index] = raw
        return theta, preds

    def theta_support(self, index: str) -> tuple[float, float] | None:
        """Latent-theta range covered by rows observed in ``index``.

        Imputing an index for a theta outside this interval extrapolates the
        affine calibration onto a population the index never measured (e.g.
        the elite-only Arena board); callers should skip such cells.
        """
        if index not in self.matrix.indices:
            return None
        vals = [
            self.theta[ri]
            for ri, key in enumerate(self.matrix.keys)
            if index in self.matrix.cells[key]
        ]
        if not vals:
            return None
        lo, hi = min(vals), max(vals)
        pad = (hi - lo) * 0.05
        return lo - pad, hi + pad

    def latent_scale(self, ref_index: str | None = None) -> tuple[str, dict[str, float]]:
        """Calibrate theta onto a reference index's raw scale (AA preferred)."""
        matrix = self.matrix
        if ref_index is None:
            ref_index = AA if AA in matrix.indices else max(
                matrix.indices, key=lambda j: sum(1 for k in matrix.keys if j in matrix.cells[k])
            )
        jp = matrix.indices.index(ref_index)
        xs: list[float] = []
        ys: list[float] = []
        for ri, key in enumerate(matrix.keys):
            if ref_index in matrix.cells[key]:
                xs.append(self.theta[ri])
                ys.append(matrix.cells[key][ref_index])
        if len(xs) >= 2:
            mx = sum(xs) / len(xs)
            my = sum(ys) / len(ys)
            sxx = sum((x - mx) ** 2 for x in xs)
            sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
            d = sxy / sxx if sxx > 1e-12 else 1.0
            c = my - d * mx
        else:
            c, d = 0.0, 1.0
        # Clip to a sane intelligence range: theta extrapolation for rows far
        # outside the reference overlap can otherwise go negative.
        return ref_index, {
            key: min(100.0, max(0.0, c + d * self.theta[ri]))
            for ri, key in enumerate(matrix.keys)
        }


def fit_factor_model(
    matrix: ScoreMatrix,
    lam: float = DEFAULT_LAMBDA,
    transform_kinds: dict[str, str] | None = None,
) -> FactorFit:
    transforms = _build_transforms(matrix, transform_kinds)
    obs: list[tuple[int, int, float]] = []
    for ri, key in enumerate(matrix.keys):
        for jp, index in enumerate(matrix.indices):
            if index in matrix.cells[key]:
                obs.append((ri, jp, transforms[index].standardize(matrix.cells[key][index])))
    alpha, beta, theta = _als_fit(obs, len(matrix.keys), len(matrix.indices), lam)
    return FactorFit(matrix, transforms, lam, alpha, beta, theta)


# ── LOO cross-validation for lambda ─────────────────────────────────────────

def loo_cross_validate(
    matrix: ScoreMatrix,
    transform_kinds: dict[str, str] | None = None,
    lambdas: list[float] | None = None,
    verbose: bool = False,
) -> dict[str, Any]:
    """Exact leave-one-cell-out CV over cells in multi-index rows."""
    lambdas = lambdas or LAMBDA_GRID
    transforms = _build_transforms(matrix, transform_kinds)
    idx = matrix.indices

    # Full standardized obs with stable positions.
    obs: list[tuple[int, int, float]] = []
    cell_meta: list[tuple[str, str, float]] = []  # key, index, raw
    for ri, key in enumerate(matrix.keys):
        if len(matrix.cells[key]) < 2:
            continue  # LOO target must leave the row anchored
        for jp, index in enumerate(idx):
            if index in matrix.cells[key]:
                raw = matrix.cells[key][index]
                obs.append((ri, jp, transforms[index].standardize(raw)))
                cell_meta.append((key, index, raw))

    # Per-index raw std for the "mean predictor" baseline.
    std_by_index: dict[str, float] = {}
    for j in idx:
        vals = [matrix.cells[k][j] for k in matrix.keys if j in matrix.cells[k]]
        if len(vals) >= 2:
            m = sum(vals) / len(vals)
            std_by_index[j] = math.sqrt(sum((v - m) ** 2 for v in vals) / len(vals))
        else:
            std_by_index[j] = 0.0

    results: list[dict[str, Any]] = []
    for lam in lambdas:
        err_sq: dict[str, list[float]] = {j: [] for j in idx}
        total_sq = 0.0
        for pos, (ri, jp, _z) in enumerate(obs):
            alpha, beta, theta = _als_fit(
                obs, len(matrix.keys), len(idx), lam, max_iter=30, skip=pos
            )
            key, index, raw = cell_meta[pos]
            zhat = alpha[jp] + beta[jp] * theta[ri]
            pred = transforms[index].unstandardize(zhat)
            e = pred - raw
            err_sq[index].append(e * e)
            total_sq += e * e
        n = len(obs)
        overall_rmse = math.sqrt(total_sq / n) if n else 0.0
        per_index: dict[str, dict[str, float]] = {}
        for j in idx:
            if err_sq[j]:
                rmse = math.sqrt(sum(err_sq[j]) / len(err_sq[j]))
                std = std_by_index.get(j, 0.0)
                per_index[j] = {
                    "rmse": round(rmse, 3),
                    "std": round(std, 3),
                    "rmse_over_std": round(rmse / std, 3) if std > 1e-9 else float("inf"),
                    "n": len(err_sq[j]),
                }
        results.append({
            "lambda": lam,
            "rmse": round(overall_rmse, 4),
            "per_index": per_index,
        })
        if verbose:
            print(f"  LOO lambda={lam:<6} rmse={overall_rmse:.3f}", file=sys.stderr)

    best = min(results, key=lambda r: r["rmse"]) if results else None
    return {
        "n_loo_cells": len(obs),
        "results": results,
        "best_lambda": best["lambda"] if best else DEFAULT_LAMBDA,
        "best_rmse": best["rmse"] if best else None,
        "std_by_index": {j: round(v, 3) for j, v in std_by_index.items()},
    }


# ── Imputation ──────────────────────────────────────────────────────────────

def impute_matrix(fit: FactorFit) -> dict[str, dict[str, dict[str, float | bool]]]:
    """Return key -> index -> {value, observed} for every row/index."""
    matrix = fit.matrix
    out: dict[str, dict[str, dict[str, float | bool]]] = {}
    for ri, key in enumerate(matrix.keys):
        row_out: dict[str, dict[str, float | bool]] = {}
        for jp, index in enumerate(matrix.indices):
            observed = index in matrix.cells[key]
            if observed:
                value = matrix.cells[key][index]
            else:
                value = fit.predict_raw(key, index)
                if value is None or not math.isfinite(value):
                    continue
            row_out[index] = {"value": round(float(value), 3), "observed": observed}
        out[key] = row_out
    return out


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
    AA range, and average the available normalized values.  The global
    one-factor fit (learned on the rich source-union matrix) imputes missing
    cells for rows anchored by >=2 observed indices; imputations carry half
    weight, are clipped to empirical bounds, and are only used where the row's
    latent theta lies inside that index's observed support.  Family caps run
    after the average so cap ordering is consistent.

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

    # Fit the one-factor model on the RICH source-union matrix (hundreds of
    # overlapping models), not on the sparse catalog rows.  Catalog rows then
    # apply those learned calibrations via FactorFit.infer_row; refitting on
    # the catalog subset let a 2-row Arena column emit constant extrapolations.
    fit: FactorFit | None = None
    connectivity: dict[str, Any] | None = None
    trusted_impute: set[str] = set()
    if use_imputation and len(index_maps) >= 2:
        try:
            union_matrix = build_matrix(index_maps)
            if union_matrix.n_cells() >= 6 and union_matrix.rows_with_multiple_indices():
                connectivity = connectivity_report(union_matrix)
                kinds = assess_linearity(union_matrix)["transforms"]
                fit = fit_factor_model(
                    union_matrix, lam=DEFAULT_LAMBDA, transform_kinds=kinds
                )
                if connectivity.get("ok"):
                    trusted_impute = {
                        j for j, n in connectivity["shared_with_others"].items()
                        if n >= MIN_SHARED
                    }
        except Exception as e:  # imputation is advisory; averaging still works
            print(f"cross-index: factor fit skipped ({e})", file=sys.stderr)
            fit = None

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

        # ALS-imputed missing cells join at half weight, only for rows anchored
        # by >=2 observed indices and only for well-connected indices whose
        # calibrated theta support actually covers this row (interpolation,
        # never extrapolation onto a population an index does not measure).
        imputed_contrib: dict[str, float] = {}
        if fit is not None and len(found) >= 2 and trusted_impute:
            try:
                theta, predictions = fit.infer_row(found)
            except Exception:
                theta, predictions = 0.0, {}
            for index, raw_pred in predictions.items():
                if index in found or index not in trusted_impute:
                    continue
                support = fit.theta_support(index)
                if support is not None and not (support[0] <= theta <= support[1]):
                    continue
                norm_pred = (
                    float(raw_pred)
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
            "lambda": fit.lam if fit else None,
        }
        updated += 1

    return {
        "updated": updated,
        "match_counts": match_counts,
        "connectivity": connectivity,
        "lambda": fit.lam if fit else None,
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


def run_analysis(out_dir: Path, force: bool = False, run_loo: bool = True) -> dict[str, Any]:
    external = fetch_external_sources(force=force)
    local = _load_local_index_scores()
    index_scores = {**local, **external}
    matrix = build_matrix(index_scores)

    connectivity = connectivity_report(matrix)
    linearity = assess_linearity(matrix)

    cv = None
    best_lam = DEFAULT_LAMBDA
    if run_loo and matrix.rows_with_multiple_indices():
        cv = loo_cross_validate(
            matrix, transform_kinds=linearity["transforms"], verbose=True
        )
        best_lam = cv["best_lambda"]

    fit = fit_factor_model(matrix, lam=best_lam, transform_kinds=linearity["transforms"])
    imputed = impute_matrix(fit)
    ref, latent = fit.latent_scale()

    n_long = write_scores_csv(matrix, out_dir / "scores.csv")
    write_matrix_csv(matrix, imputed, out_dir / "scores-matrix.csv")

    report = {
        "generated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "n_models": len(matrix.keys),
        "n_cells": matrix.n_cells(),
        "n_long_rows": n_long,
        "connectivity": connectivity,
        "linearity": linearity,
        "loo_cv": cv,
        "lambda_used": best_lam,
        "latent_scale_index": ref,
        "latent_scores": latent,
    }
    write_report_json(report, out_dir / "cross-index-report.json")
    return report


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Cross-index score imputation analysis")
    parser.add_argument("--force", action="store_true", help="Bypass 24h source cache")
    parser.add_argument("--out-dir", default=str(_REPO_ROOT / "cross-index-data"))
    parser.add_argument("--no-loo", action="store_true", help="Skip exact LOO-CV")
    args = parser.parse_args(argv)

    report = run_analysis(Path(args.out_dir), force=args.force, run_loo=not args.no_loo)
    c = report["connectivity"]
    print(f"models={report['n_models']} cells={report['n_cells']} long_rows={report['n_long_rows']}")
    print("connectivity:", "OK" if c["ok"] else "INSUFFICIENT",
          f"connected={c['connected']} each>=3={c['each_index_has_min_shared']}")
    for j, n in c["shared_with_others"].items():
        print(f"  {INDEX_LABELS.get(j, j):20s} n={c['counts'][j]:4d} shared={n:4d}")
    if report.get("loo_cv"):
        cv = report["loo_cv"]
        print(f"LOO cells={cv['n_loo_cells']} best_lambda={cv['best_lambda']} rmse={cv['best_rmse']}")
        best = next(r for r in cv["results"] if r["lambda"] == cv["best_lambda"])
        for j, stats in best["per_index"].items():
            print(
                f"  {INDEX_LABELS.get(j, j):20s} RMSE={stats['rmse']:6.2f} "
                f"std={stats['std']:6.2f} ratio={stats['rmse_over_std']:5.2f} n={stats['n']}"
            )
    print(f"artifacts written to {args.out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
