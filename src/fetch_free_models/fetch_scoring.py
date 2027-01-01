"""Intelligence-score providers and scoring/guessing logic."""

from __future__ import annotations

import json
import math
import os
import re
import sys
import urllib.error
import urllib.request
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from fetch_constants import (
    ARENA_CACHE_FILE,
    ARENA_CACHE_TTL_HOURS,
    ARENA_CODE_DATA_URL,
    ARENA_CODE_LATEST_URL,
    ARENA_CODE_TREE_URL,
    ARENA_FALLBACK_MAX_AGE_DAYS,
    ARTIFICIAL_ANALYSIS_ENDPOINT,
    COMMANDCODE_FREE_PREFIXES,
    ELO_BASE,
    ELO_TO_INTELLIGENCE,
    INTELLIGENCE_GUESS_CACHE_FILE,
    META_ROUTER_MODELS,
    SMART_FLOOR,
    STEALTH_FLOOR,
    TELPERION_CACHE_FILE,
    TELPERION_CACHE_TTL_HOURS,
    TELPERION_ENDPOINT,
    TIMEOUT,
    UNSCORED_EXCLUDE,
)
from fetch_utils import _fetch_text
from model_utils import fuzzy_match_slug, guess_param_count, load_cache, save_cache

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent


def _ff():
    return sys.modules.get("fetch_free_models")


def _c(name, default=None):
    m = _ff()
    if m is not None and hasattr(m, name):
        return getattr(m, name)
    return default


def _fetch_json(*a, **kw):
    fn = _c("fetch_json", fetch_json_default)
    return fn(*a, **kw)

from fetch_utils import fetch_json as fetch_json_default



def _report_score_drift(provider: str, previous: dict[str, dict[str, Any]], current: dict[str, dict[str, Any]]) -> None:
    """Log provider score changes so re-adjustments (usually downward) are visible."""
    prev_scores = {k: v.get("intelligence") for k, v in previous.items() if isinstance(v, dict) and v.get("intelligence") is not None}
    cur_scores = {k: v.get("intelligence") for k, v in current.items() if isinstance(v, dict) and v.get("intelligence") is not None}
    changed = []
    for slug, old in prev_scores.items():
        new = cur_scores.get(slug)
        if new is None or new == old:
            continue
        changed.append((slug, old, new, new - old))
    if not changed:
        print(f"{provider}: no intelligence score changes detected ({len(cur_scores)} scored)", file=sys.stderr)
        return
    changed.sort(key=lambda x: (x[3], x[0]))
    print(f"{provider}: {len(changed)} intelligence score(s) changed; replacing cached scores with current provider values:", file=sys.stderr)
    for slug, old, new, delta in changed:
        direction = "down" if delta < 0 else "up"
        print(f"  {slug}: {old} -> {new} ({direction} {abs(delta):g})", file=sys.stderr)


def fetch_artificial_analysis_data(force: bool = False) -> dict[str, dict[str, Any]]:
    """Fetch intelligence scores and release dates from Artificial Analysis API."""
    cached = None if force else load_cache()
    if cached is not None:
        print(f"Artificial Analysis: using cached enrichment data ({len(cached)} models)", file=sys.stderr)
        return cached

    api_key = os.getenv("ARTIFICIAL_ANALYSIS_API_KEY")
    if not api_key:
        print("Artificial Analysis: API key not set, skipping enrichment (set ARTIFICIAL_ANALYSIS_API_KEY to enable)", file=sys.stderr)
        if force:
            print("Artificial Analysis: forced refresh without a key; falling back to the last valid snapshot.", file=sys.stderr)
            return load_cache() or {}
        return {}

    print("Fetching intelligence scores and release dates from Artificial Analysis API...", file=sys.stderr)
    records: list[dict[str, Any]] = []
    page = 1
    try:
        while True:
            req = urllib.request.Request(
                f"{ARTIFICIAL_ANALYSIS_ENDPOINT}?page={page}",
                headers={"Accept": "application/json", "x-api-key": api_key},
            )
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            if not isinstance(data, dict) or "data" not in data:
                raise ValueError("unexpected response shape")
            records.extend(data["data"])
            pagination = data.get("pagination") or {}
            if not pagination.get("has_more"):
                break
            page += 1
            if page > 100:
                raise ValueError("pagination did not terminate")
    except Exception as e:
        print(f"Artificial Analysis: fetch failed: {e}", file=sys.stderr)
        if force:
            print("Artificial Analysis: forced refresh failed; falling back to the last valid snapshot.", file=sys.stderr)
            return load_cache() or {}
        return {}

    result = {}
    for model in records:
        slug = model.get("slug", "")
        if not slug:
            continue
        evaluations = model.get("evaluations") or {}
        intelligence = evaluations.get("artificial_analysis_intelligence_index")
        coding_index = evaluations.get("artificial_analysis_coding_index")
        entry: dict[str, Any] = {}
        if intelligence is not None:
            entry["intelligence"] = float(intelligence)
            entry["intelligence_source"] = "artificial analysis intelligence index"
        elif coding_index is not None:
            entry["intelligence"] = float(coding_index)
            entry["intelligence_source"] = "artificial analysis coding index"
        released = model.get("released") or model.get("release_date") or model.get("published_at")
        if released:
            entry["released"] = str(released)
        if entry:
            result[slug] = entry

    scored = sum(1 for v in result.values() if "intelligence" in v)
    print(f"Artificial Analysis: found {len(result)} models with data ({scored} scored)", file=sys.stderr)
    if scored == 0:
        previous = load_cache() or {}
        if any("intelligence" in v for v in previous.values()):
            print("Artificial Analysis: no scored models in response; keeping previous snapshot", file=sys.stderr)
            return previous
    previous = load_cache() or {}
    if previous:
        _report_score_drift("Artificial Analysis", previous, result)
    save_cache(result)
    return result


def load_arena_cache() -> dict[str, Any] | None:
    """Load cached arena code-ELO data if it is still fresh."""
    if not _c('ARENA_CACHE_FILE', ARENA_CACHE_FILE).exists():
        return None
    try:
        data = json.loads(_c('ARENA_CACHE_FILE', ARENA_CACHE_FILE).read_text())
        fetched_at = datetime.fromisoformat(data.get("fetched_at", "").replace("Z", "+00:00"))
        if (datetime.now(UTC) - fetched_at).total_seconds() > _c('ARENA_CACHE_TTL_HOURS', ARENA_CACHE_TTL_HOURS) * 3600:
            return None
        enrichment = data.get("enrichment", {})
        return enrichment if isinstance(enrichment, dict) else None
    except (json.JSONDecodeError, ValueError, OSError):
        return None


def save_arena_cache(enrichment: dict[str, Any]) -> None:
    """Persist arena code-ELO data to cache."""
    _c('ARENA_CACHE_FILE', ARENA_CACHE_FILE).write_text(json.dumps({
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "enrichment": enrichment,
    }, indent=2))


def find_latest_arena_code_date() -> str | None:
    """Return the newest snapshot date whose data/<date>/code.json exists."""
    tree = _fetch_json(_c('ARENA_CODE_TREE_URL', ARENA_CODE_TREE_URL))
    if not isinstance(tree, dict):
        print("Arena code: could not read repo tree", file=sys.stderr)
        return None
    files = tree.get("tree")
    if not isinstance(files, list):
        print("Arena code: unexpected tree format", file=sys.stderr)
        return None
    cutoff = datetime.now(UTC).date() - timedelta(days=ARENA_FALLBACK_MAX_AGE_DAYS)
    recent: list[date] = []
    all_dates: list[date] = []
    for entry in files:
        if not isinstance(entry, dict):
            continue
        path = entry.get("path")
        if not isinstance(path, str) or not path.endswith("/code.json"):
            continue
        parts = path.split("/")
        if len(parts) != 3:
            continue
        try:
            d = date.fromisoformat(parts[1])
        except ValueError:
            continue
        all_dates.append(d)
        if d >= cutoff:
            recent.append(d)
    if recent:
        return max(recent).isoformat()
    if all_dates:
        return max(all_dates).isoformat()
    return None


def normalize_elo_to_intelligence(elo: float) -> float:
    """Approximate ELO -> AA intelligence index for fallback use only."""
    return round(max(elo - ELO_BASE, 0.0) * ELO_TO_INTELLIGENCE, 1)


def fetch_arena_code_data(force: bool = False) -> dict[str, dict[str, Any]]:
    """Fetch ELO scores from the arena.ai code leaderboard snapshot."""
    cached = load_arena_cache() if not force else None
    if cached is not None:
        print(f"Arena code: using cached ELO data ({len(cached)} models)", file=sys.stderr)
        return cached
    stale = None
    if force and _c('ARENA_CACHE_FILE', ARENA_CACHE_FILE).exists():
        try:
            _raw = json.loads(_c('ARENA_CACHE_FILE', ARENA_CACHE_FILE).read_text())
            _en = _raw.get("enrichment", {}) if isinstance(_raw, dict) else {}
            stale = _en if isinstance(_en, dict) and _en else None
        except (json.JSONDecodeError, OSError):
            stale = None

    latest = _fetch_json(_c('ARENA_CODE_LATEST_URL', ARENA_CODE_LATEST_URL))
    latest_date = None
    if isinstance(latest, dict) and "date" in latest and isinstance(latest["date"], str):
        latest_date = latest["date"]

    fallback = find_latest_arena_code_date()

    if latest_date is not None and latest_date == fallback:
        chosen = latest_date
    elif fallback is not None:
        chosen = fallback
        if latest_date is not None and latest_date != fallback:
            print(
                f"Arena code: latest snapshot ({latest_date}) lacks code.json; "
                f"falling back to {chosen}",
                file=sys.stderr,
            )
    elif latest_date is not None:
        chosen = latest_date
    else:
        print("Arena code: could not resolve a snapshot with code.json", file=sys.stderr)
        if stale:
            print(f"Arena code: using stale cached ELO data as fallback ({len(stale)} models)", file=sys.stderr)
            return stale
        return {}

    def load_for(date: str) -> dict[str, dict[str, Any]] | None:
        data = _fetch_json(_c('ARENA_CODE_DATA_URL', ARENA_CODE_DATA_URL).format(date=date))
        if data and isinstance(data, dict) and "models" in data:
            return data
        return None

    data = load_for(chosen)
    if data is None:
        print(
            f"Arena code: no data or unexpected format ({chosen})",
            file=sys.stderr,
        )
        if stale:
            print(f"Arena code: using stale cached ELO data as fallback ({len(stale)} models)", file=sys.stderr)
            return stale
        return {}

    result: dict[str, dict[str, Any]] = {}
    for m in data["models"]:
        name = m.get("model")
        score = m.get("score")
        if not name or score is None:
            continue
        result[name] = {
            "elo": float(score),
            "votes": int(m.get("votes") or 0),
            "ci": float(m.get("ci") or 0),
            "rank": int(m.get("rank") or 0),
        }
    print(f"Arena code: found {len(result)} models with ELO", file=sys.stderr)
    previous = load_arena_cache()
    if previous:
        prev_scores = {k: {"intelligence": normalize_elo_to_intelligence(v["elo"])} for k, v in previous.items() if isinstance(v, dict) and v.get("elo") is not None}
        cur_scores = {k: {"intelligence": normalize_elo_to_intelligence(v["elo"])} for k, v in result.items() if v.get("elo") is not None}
        _report_score_drift("Arena code", prev_scores, cur_scores)
    save_arena_cache(result)
    return result


# ── Telperion Capabilities Index ─────────────────────────────────────────────

def load_telperion_cache() -> dict[str, Any] | None:
    """Load cached Telperion capabilities data if fresh."""
    if not _c('TELPERION_CACHE_FILE', TELPERION_CACHE_FILE).exists():
        return None
    try:
        data = json.loads(_c('TELPERION_CACHE_FILE', TELPERION_CACHE_FILE).read_text())
        fetched_at = datetime.fromisoformat(data.get("fetched_at", "").replace("Z", "+00:00"))
        if (datetime.now(UTC) - fetched_at).total_seconds() > _c('TELPERION_CACHE_TTL_HOURS', TELPERION_CACHE_TTL_HOURS) * 3600:
            return None
        enrichment = data.get("enrichment", {})
        return enrichment if isinstance(enrichment, dict) else None
    except (json.JSONDecodeError, ValueError, OSError):
        return None


def save_telperion_cache(enrichment: dict[str, Any]) -> None:
    _c('TELPERION_CACHE_FILE', TELPERION_CACHE_FILE).write_text(json.dumps({
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "enrichment": enrichment,
    }, indent=2))


def fetch_telperion_data(force: bool = False) -> dict[str, dict[str, Any]]:
    """Fetch Telperion capabilities index and normalize to intelligence entries.

    Returns a dict keyed by Telperion model id plus a normalized-name alias.
    Each value: {intelligence, intelligence_source, released?, telperion_name?, telperion_lab?}.
    """
    cached = load_telperion_cache() if not force else None
    if cached is not None:
        print(f"Telperion: using cached capabilities data ({len(cached)} models)", file=sys.stderr)
        return cached
    stale = None
    if force and _c('TELPERION_CACHE_FILE', TELPERION_CACHE_FILE).exists():
        try:
            _raw = json.loads(TELPERION_CACHE_FILE.read_text())
            _en = _raw.get("enrichment", {}) if isinstance(_raw, dict) else {}
            stale = _en if isinstance(_en, dict) and _en else None
        except (json.JSONDecodeError, OSError):
            stale = None

    print("Fetching intelligence scores from Telperion Capabilities Index...", file=sys.stderr)
    data = _fetch_json(_c('TELPERION_ENDPOINT', TELPERION_ENDPOINT))
    if not isinstance(data, dict) or not isinstance(data.get("models"), list):
        print("Telperion: fetch failed or unexpected format", file=sys.stderr)
        if stale:
            print(f"Telperion: using stale cached data as fallback ({len(stale)} models)", file=sys.stderr)
            return stale
        return {}

    result: dict[str, dict[str, Any]] = {}
    for m in data["models"]:
        if not isinstance(m, dict):
            continue
        mid = m.get("id")
        if not isinstance(mid, str) or not mid:
            continue
        cod = m.get("cod")
        gen = m.get("gen")
        score = None
        source = None
        if isinstance(cod, (int, float)):
            score = float(cod)
            source = "telperion capabilities index (coding)"
        elif isinstance(gen, (int, float)):
            score = float(gen)
            source = "telperion capabilities index (general)"
        if score is None:
            continue
        score = round(max(score, 0.0), 1)
        entry: dict[str, Any] = {
            "intelligence": score,
            "intelligence_source": source,
        }
        released = m.get("date")
        if isinstance(released, str) and released:
            entry["released"] = released
        name = m.get("name")
        if isinstance(name, str) and name:
            entry["telperion_name"] = name
        lab = m.get("lab")
        if isinstance(lab, str) and lab:
            entry["telperion_lab"] = lab
        result[mid] = entry
        # Also index by a normalized name key for fuzzy matching.
        for alias in _telperion_aliases(m):
            result.setdefault(alias, entry)

    print(f"Telperion: found {len(data['models'])} models ({sum(1 for v in result.values() if v.get('intelligence') is not None)} indexed entries)", file=sys.stderr)
    previous = load_telperion_cache() or {}
    if previous:
        prev_scores = {k: {"intelligence": v["intelligence"]} for k, v in previous.items() if isinstance(v, dict) and v.get("intelligence") is not None}
        cur_scores = {k: {"intelligence": v["intelligence"]} for k, v in result.items() if isinstance(v, dict) and v.get("intelligence") is not None}
        _report_score_drift("Telperion", prev_scores, cur_scores)
    save_telperion_cache(result)
    return result


def _telperion_aliases(model: dict[str, Any]) -> list[str]:
    out: list[str] = []
    name = model.get("name")
    if isinstance(name, str) and name:
        slug = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
        if slug:
            out.append(slug)
            out.append(slug.replace("-", ""))
    mid = model.get("id")
    if isinstance(mid, str) and mid:
        out.append(mid.replace("-", ""))
    return out


def _cap_telperion_intelligence(model_id: str, score: float | None) -> float | None:
    """Apply model-family overrides for sources that over-score some families.

    Only applies explicit family caps: Gemma 4 density and Flint models.
    Does NOT apply parameter-count-based capping (discouraged per design
    guidelines). Other families' scores pass through unchanged; callers
    needing cross-index normalization should use per-index min/max aware
    averaging elsewhere in the pipeline.
    """
    if score is None:
        return None
    low = str(model_id).lower()
    if re.search(r"(?<![a-z0-9])gemma[-_]?4(?![a-z0-9])", low):
        # Dense Gemma 4: 5-10 (higher). MoE (e.g. 26b-a4b): lower in that range.
        cap = 7.0 if re.search(r"\d+b-a\d+b", low) else 10.0
        return min(float(score), cap)
    if re.search(r"(?<![a-z0-9])flint(?![a-z0-9])", low):
        # Flint variants are small/unevaluated on AA; keep below smart threshold.
        return min(float(score), 10.0)
    return float(score)


def _score_range(entries: dict[str, Any] | list[Any], key: str = "intelligence") -> tuple[float, float] | None:
    """Return (min, max) of numeric `key` values from a dict-of-dicts or list."""
    vals: list[float] = []
    items = entries.values() if isinstance(entries, dict) else entries
    for v in items:
        if not isinstance(v, dict):
            continue
        score = v.get(key)
        if isinstance(score, (int, float)):
            vals.append(float(score))
    if not vals:
        return None
    lo, hi = min(vals), max(vals)
    if hi <= lo:
        return None
    return lo, hi


def _normalize_score(value: float, src: tuple[float, float], dst: tuple[float, float]) -> float:
    """Linearly map value from src (min,max) to dst (min,max)."""
    src_lo, src_hi = src
    dst_lo, dst_hi = dst
    if src_hi <= src_lo:
        return float(value)
    ratio = (float(value) - src_lo) / (src_hi - src_lo)
    ratio = max(0.0, min(1.0, ratio))
    return dst_lo + ratio * (dst_hi - dst_lo)


def _load_aa_score_range() -> tuple[float, float] | None:
    """Best-effort AA intelligence min/max from the local AA cache."""
    try:
        from model_utils import load_cache as _load_aa_cache
        cached = _load_aa_cache()
        if isinstance(cached, dict):
            return _score_range(cached)
    except Exception:
        pass
    # Fallback to observed AA bounds (stable reference scale).
    return (3.0, 65.0)


def _is_moe_slug(slug: str) -> bool:
    return bool(re.search(r"\d+(?:\.\d+)?b-a\d+(?:\.\d+)?b", str(slug).lower()))


def _effective_params(slug: str, *fallbacks: str) -> tuple[float | None, bool]:
    """(effective_param_billions, is_moe).

    For MoE slugs like 30b-a3b, use active params (a3b) as the effective size
    signal for capability interpolation. Fall back to total params.
    """
    for s in (slug, *fallbacks):
        if not s:
            continue
        low = str(s).lower()
        m = re.search(r"(\d+(?:\.\d+)?)b-a(\d+(?:\.\d+)?)b", low)
        if m:
            try:
                active = float(m.group(2))
                if active > 0:
                    return active, True
            except (TypeError, ValueError):
                pass
    for s in (slug, *fallbacks):
        if not s:
            continue
        p = guess_param_count(str(s))
        if p is not None and float(p) > 0:
            return float(p), _is_moe_slug(str(s))
    return None, any(_is_moe_slug(str(s)) for s in (slug, *fallbacks) if s)


def _release_year(*sources: dict[str, Any]) -> float | None:
    for src in sources:
        if not isinstance(src, dict):
            continue
        rel = src.get("released") or src.get("release_date") or src.get("date")
        if isinstance(rel, str):
            m = re.search(r"(20\d{2})", rel)
            if m:
                y = int(m.group(1))
                if 2018 <= y <= 2035:
                    return float(y)
    return None


def _interp_reference_rows(
    telperion: dict[str, dict[str, Any]],
    telp_range: tuple[float, float],
    aa_range: tuple[float, float],
) -> list[tuple[float, float, bool, float | None]]:
    rows: list[tuple[float, float, bool, float | None]] = []
    for slug, entry in telperion.items():
        if not isinstance(entry, dict):
            continue
        sc = entry.get("intelligence")
        if not isinstance(sc, (int, float)):
            continue
        params, is_moe = _effective_params(str(slug), str(entry.get("telperion_name") or ""))
        if params is None or params <= 0:
            continue
        norm = _normalize_score(float(sc), telp_range, aa_range)
        yr = _release_year(entry)
        rows.append((params, norm, is_moe, yr))
    return rows


def _interpolate_from_params(
    *,
    params: float | None,
    is_moe: bool,
    release_year: float | None,
    rows: list[tuple[float, float, bool, float | None]],
) -> float | None:
    """Estimate AA-scale intelligence from param/MoE/date nearest neighbors."""
    if params is None or params <= 0 or not rows:
        return None
    lp = math.log(params)
    scored: list[tuple[float, float]] = []
    for rp, rscore, rmoe, ryear in rows:
        if rp <= 0:
            continue
        dist = abs(math.log(rp) - lp)
        arch_penalty = 0.0 if (rmoe == is_moe) else 0.35
        rec_penalty = 0.0
        if release_year is not None and ryear is not None:
            rec_penalty = min(abs(release_year - ryear) * 0.03, 0.3)
        d = dist + arch_penalty + rec_penalty
        scored.append((1.0 / (0.15 + d), rscore))
    if not scored:
        return None
    scored.sort(key=lambda x: x[0], reverse=True)
    top = scored[:25]
    wsum = sum(w for w, _ in top)
    if wsum <= 0:
        return None
    est = sum(w * s for w, s in top) / wsum
    return round(max(1.0, min(65.0, est)), 1)


def match_telperion_model(model_id: str, telperion: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    """Match a provider model id to a Telperion entry."""
    if not model_id or not telperion:
        return None
    ids_to_try: list[str] = [model_id, model_id.lower()]
    if "/" in model_id:
        bare = model_id.split("/", 1)[1]
        ids_to_try.extend([bare, bare.lower(), model_id.replace("/", "-")])
    # common provider suffixes/prefixes
    for base in list(ids_to_try):
        for suf in (":free", "-free", "-preview", "-latest"):
            if base.endswith(suf):
                ids_to_try.append(base[: -len(suf)])
    # dedupe preserving order
    seen: set[str] = set()
    uniq: list[str] = []
    for i in ids_to_try:
        if i and i not in seen:
            seen.add(i)
            uniq.append(i)
    for try_id in uniq:
        entry = telperion.get(try_id)
        if entry and "intelligence" in entry:
            e = dict(entry)
            e["_telperion_raw_intelligence"] = entry.get("intelligence")
            e["intelligence"] = _cap_telperion_intelligence(try_id, e.get("intelligence"))
            e["_telperion_key"] = try_id
            return e
    # fuzzy match against telperion keys
    for try_id in uniq:
        matched = fuzzy_match_slug(try_id, telperion)
        if matched:
            entry = telperion.get(matched)
            if isinstance(entry, dict) and "intelligence" in entry:
                e = dict(entry)
                e["_telperion_raw_intelligence"] = entry.get("intelligence")
                e["intelligence"] = _cap_telperion_intelligence(try_id, e.get("intelligence"))
                e["_telperion_key"] = str(matched)
                return e
    return None


def enrich_with_telperion(models: list[dict[str, Any]], telperion: dict[str, dict[str, Any]]) -> int:
    """Apply Telperion scores, normalizing to the AA scale.

    Telperion uses a different absolute scale than Artificial Analysis (AA) and
    Arena (which is already normalized to AA scale). To avoid inflated scores we
    normalize Telperion values to the AA scale using per-index min/max ranges
    before combining.

    - If a model already has an intelligence score (AA or Arena-normalized) and
      also has a Telperion score, combine them as an average of available index
      scores (both on AA scale). This accounts for absolute divergence between
      indexes.
    - If a model has only a Telperion score, use the Telperion score normalized
      to the AA scale (not the raw Telperion value).
    - Per-family caps (Gemma 4 density, Flint) are applied on the final
      AA-scale value.
    - Released dates are filled when missing.
    """
    if not telperion:
        return 0

    # Per-index ranges for cross-index normalization.
    telp_range = _score_range(telperion)
    telp_default = (0.0, 80.2)
    if telp_range is None or (telp_range[1] - telp_range[0]) < 20.0:
        telp_range = telp_default
    aa_range = _load_aa_score_range() or (3.0, 65.0)

    ref_rows = _interp_reference_rows(telperion, telp_range, aa_range)

    matched = 0
    for model in models:
        match_id = model.get("match_id")
        if match_id == "":
            continue
        model_id = match_id or model.get("id", "")
        entry = match_telperion_model(str(model_id), telperion)

        existing_intel = model.get("intelligence")
        existing_source = str(model.get("intelligence_source") or "")

        telp_norm = None
        if entry:
            matched += 1
            telperion_intel = entry.get("intelligence")
            telperion_raw = entry.get("_telperion_raw_intelligence")
            norm_source = telperion_raw if isinstance(telperion_raw, (int, float)) else telperion_intel
            if isinstance(norm_source, (int, float)):
                telp_norm = round(max(0.0, _normalize_score(float(norm_source), telp_range, aa_range)), 1)

        if telp_norm is not None:
            if isinstance(existing_intel, (int, float)):
                is_index_score = any(
                    tok in existing_source.lower()
                    for tok in ("artificial analysis", "arena", "elo", "telperion")
                )
                if is_index_score:
                    existing_f = float(existing_intel)
                    capped = _cap_telperion_intelligence(str(model_id), existing_f)
                    cap_applied = capped is not None and float(capped) < existing_f - 0.05
                    # Only mitigate demonstrated inflation / scale mismatch:
                    # - family cap applies (explicit policy), OR
                    # - normalized Telperion is materially lower than the trusted
                    #   index score (divergence signal). Never pull scores up.
                    divergence = existing_f - float(telp_norm)
                    if cap_applied:
                        model["intelligence"] = capped
                        model["intelligence_source"] = existing_source + " (family cap)"
                        model["intelligence_note"] = (
                            "Family cap applied to existing index score; "
                            f"telperion_norm={telp_norm} used as cross-index check."
                        )
                    elif divergence >= 15.0:
                        # Large downward divergence: average to mitigate likely
                        # inflation/saturation while keeping some AA/Arena signal.
                        combined = round((existing_f + float(telp_norm)) / 2.0, 1)
                        # Apply family cap after averaging (consistent ordering).
                        combined = _cap_telperion_intelligence(str(model_id), combined)
                        model["intelligence"] = combined
                        model["intelligence_source"] = (
                            existing_source + " + telperion (normalized avg, divergence-mitigated)"
                        )
                        model["intelligence_note"] = (
                            "Cross-index downward divergence detected (possible inflation/"
                            f"scale mismatch); averaged AA/Arena ({existing_f}) with "
                            f"Telperion normalized ({telp_norm})."
                        )
                    else:
                        # Keep trusted AA/Arena score, but still enforce family caps.
                        capped_keep = _cap_telperion_intelligence(str(model_id), existing_f)
                        if capped_keep is not None and float(capped_keep) < existing_f - 0.05:
                            model["intelligence"] = capped_keep
                            model["intelligence_source"] = existing_source + " (family cap)"
                        else:
                            model["intelligence"] = existing_f
                # else: do not average index scores into floor/guess defaults
            else:
                final = telp_norm
                # For single-index Telperion-only scores, blend with a
                # params/MoE/release-date interpolation when available.
                params, is_moe = _effective_params(
                    str(model_id),
                    str((entry or {}).get("_telperion_key") or ""),
                    str((entry or {}).get("telperion_name") or ""),
                )
                interp = _interpolate_from_params(
                    params=params,
                    is_moe=is_moe,
                    release_year=_release_year(model, entry or {}),
                    rows=ref_rows,
                )
                if interp is not None:
                    # Weight interpolation more to avoid small-model inflation.
                    final = round((telp_norm + 2.0 * float(interp)) / 3.0, 1)
                    src = str((entry or {}).get("intelligence_source", "telperion capabilities index"))
                    model["intelligence_source"] = src + " (normalized+interpolated avg)"
                    model["intelligence_note"] = (
                        "Telperion-only score normalized to AA scale using per-index "
                        "min/max, then blended with params/MoE/release-date interpolation "
                        f"(telperion_norm={telp_norm}, interp={interp}, params={params}, moe={is_moe})."
                    )
                else:
                    model["intelligence_source"] = (
                        str((entry or {}).get("intelligence_source", "telperion capabilities index"))
                        + " (normalized to AA scale)"
                    )
                final = _cap_telperion_intelligence(str(model_id), final)
                model["intelligence"] = final

        if entry and model.get("released") is None and entry.get("released"):
            model["released"] = entry["released"]
    print(f"Telperion: matched {matched} models", file=sys.stderr)
    return matched

