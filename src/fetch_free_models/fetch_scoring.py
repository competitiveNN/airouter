"""Intelligence-score providers and scoring/guessing logic."""

from __future__ import annotations

import json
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
        return min(float(score), 15.0)
    return float(score)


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
            e["intelligence"] = _cap_telperion_intelligence(try_id, e.get("intelligence"))
            return e
    # fuzzy match against telperion keys
    for try_id in uniq:
        matched = fuzzy_match_slug(try_id, telperion)
        if matched:
            entry = telperion.get(matched)
            if isinstance(entry, dict) and "intelligence" in entry:
                e = dict(entry)
                e["intelligence"] = _cap_telperion_intelligence(try_id, e.get("intelligence"))
                return e
    return None


def enrich_with_telperion(models: list[dict[str, Any]], telperion: dict[str, dict[str, Any]]) -> int:
    """Apply Telperion scores as fallback where intelligence is still missing."""
    if not telperion:
        return 0
    matched = 0
    for model in models:
        match_id = model.get("match_id")
        if match_id == "":
            continue
        model_id = match_id or model.get("id", "")
        entry = match_telperion_model(str(model_id), telperion)
        if not entry:
            continue
        matched += 1
        # Average intelligence scores across available indexes (AA, Arena, Telperion),\n        # accounting for absolute divergence between indexes.\n        # If the model already has an intelligence score from AA or Arena,\n        # combine it with the Telperion score; otherwise moderate the Telperion\n        # score by averaging with the smart floor so that models not scored by\n        # AA/Arena do not receive extreme values.\n        existing_intel = model.get("intelligence")\n        telperion_intel = entry.get("intelligence")\n\n        if existing_intel is not None and telperion_intel is not None:
        # Average intelligence scores across available indexes (AA, Arena, Telperion),
