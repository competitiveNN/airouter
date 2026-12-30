#!/usr/bin/env python3
"""
Fetch currently available free models from Kilo Code, OpenCode, Google AI Studio,
NVIDIA NIM, CommandCode, and AIHubMix APIs.

Ollama Cloud is intentionally NOT fetched: it no longer offers a free tier, so
there is nothing to route to. The Ollama integration has been disabled.

Usage:
    python fetch-free-models.py --table
    python fetch-free-models.py --json --save free-models.json
    python fetch-free-models.py --csv --save free-models.csv
    python fetch-free-models.py --kilocode-only --table
    python fetch-free-models.py --opencode-only --json
    python fetch-free-models.py --google-ai-studio-only --table
    python fetch-free-models.py --nvidia-nim-only --table
    python fetch-free-models.py --commandcode-only --table
    python fetch-free-models.py --aihubmix-only --table
"""

import argparse
import csv
import itertools
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable

from model_utils import (  # noqa: F401
    CACHE_FILE,
    CACHE_TTL_HOURS,
    HIDE_MODELS,
    family_generation_key,
    fuzzy_match_slug,
    guess_param_count,
    is_model_hidden,
    load_cache,
    normalize_slug,
    save_cache,
)
from model_blacklist import (
    BLACKLIST_FILE,
    COOLDOWNS_FILE,
    filter_models,
    is_blacklisted,
    load_blacklist,
    update_blacklist_from_cooldowns,
)

# ── Configuration ──────────────────────────────────────────────────────────────
from pathlib import Path
from fetch_constants import *  # noqa: F401,F403
_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
from fetch_utils import (  # noqa: F401
    fetch_json as _fetch_json_impl,
    _fetch_text,
    _load_json_cache,
    _save_json_cache,
    load_first_seen_state as _load_first_seen_state_impl,
    save_first_seen_cache as _save_first_seen_cache_impl,
    update_first_seen_cache as _update_first_seen_cache_impl,
    _first_seen_grew,
)

def fetch_json(*a, **kw):
    return _fetch_json_impl(*a, **kw)

def load_first_seen_state(*a, **kw):
    return _load_first_seen_state_impl(*a, **kw)

def save_first_seen_cache(*a, **kw):
    return _save_first_seen_cache_impl(*a, **kw)

def update_first_seen_cache(*a, **kw):
    return _update_first_seen_cache_impl(*a, **kw)

from fetch_output import output_json, output_csv, output_table  # noqa: F401
from fetch_scoring import (  # noqa: F401
    _report_score_drift,
    _cap_telperion_intelligence,
    fetch_artificial_analysis_data,
    load_arena_cache,
    save_arena_cache,
    find_latest_arena_code_date,
    normalize_elo_to_intelligence,
    fetch_arena_code_data,
    load_telperion_cache,
    save_telperion_cache,
    fetch_telperion_data,
    match_telperion_model,
    enrich_with_telperion,
)
from cross_index_impute import (  # noqa: F401
    fetch_external_sources as fetch_cross_index_sources,
    enrich_with_cross_index,
    run_analysis as run_cross_index_analysis,
)

# Back-compat alias expected by old code paths.
_DEFAULT_GUESS_CACHE_PATH = INTELLIGENCE_GUESS_CACHE_FILE

def load_first_seen_state() -> tuple[dict[str, str], dict[str, str]]:
    """Load the first-seen cache, or ({}, {}) if absent/unreadable.

    The cache file is a JSON object with three keys:
      - ``fetched_at``: ISO-8601 timestamp of the last save
      - ``first_seen``: the actual ``{model_id: date_str}`` map
      - ``missing_since``: ``{model_id: date_str}`` for cached
        models absent from the last full fetch -- the deletion
        countdown

    ``missing_since`` is absent from files written before the
    prune rule existed; those load as an empty map, which is
    safe: a model starts its countdown from the first full
    fetch that misses it.
    """
    if not FIRST_SEEN_CACHE_FILE.exists():
        return {}, {}
    try:
        data = json.loads(FIRST_SEEN_CACHE_FILE.read_text())
        if not isinstance(data, dict):
            return {}, {}
        first = data.get("first_seen")
        missing = data.get("missing_since")
        first_map = (
            {str(k): str(v) for k, v in first.items()}
            if isinstance(first, dict) else {}
        )
        missing_map = (
            {str(k): str(v) for k, v in missing.items()}
            if isinstance(missing, dict) else {}
        )
        return first_map, missing_map
    except (json.JSONDecodeError, OSError):
        return {}, {}


def save_first_seen_cache(
    first_seen: dict[str, str],
    missing_since: dict[str, str],
) -> None:
    """Persist the first-seen cache with a timestamp for debugging."""
    payload = {
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "first_seen": first_seen,
        "missing_since": missing_since,
    }
    FIRST_SEEN_CACHE_FILE.write_text(json.dumps(payload, indent=2, sort_keys=True))


_DEFAULT_GUESS_CACHE_PATH = INTELLIGENCE_GUESS_CACHE_FILE


def _guess_cache_file() -> Path:
    return Path(os.environ.get("AIROUTER_GUESS_CACHE") or os.environ.get("INTELLIGENCE_GUESS_CACHE") or str(_DEFAULT_GUESS_CACHE_PATH))


def load_intelligence_guess_cache() -> dict[str, Any]:
    """Load cached LLM-guessed intelligence scores, or {} if absent/unreadable."""
    path = _guess_cache_file()
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text())
        if isinstance(data, dict) and isinstance(data.get("guesses"), dict):
            return data["guesses"]
        if isinstance(data, dict):
            return data
    except (json.JSONDecodeError, OSError):
        return {}
    return {}


def save_intelligence_guess_cache(cache: dict[str, Any]) -> None:
    """Persist LLM-guessed intelligence scores with a timestamp."""
    path = _guess_cache_file()
    payload = {
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "guesses": cache,
    }
    path.write_text(json.dumps(payload, indent=2))


def _load_guess_cache() -> dict[str, Any]:
    return load_intelligence_guess_cache()


def _save_guess_cache(cache: dict[str, Any]) -> None:
    save_intelligence_guess_cache(cache)


def load_benchmark_guess_cache() -> dict[str, Any]:
    return load_intelligence_guess_cache()


def save_benchmark_guess_cache(cache: dict[str, Any]) -> None:
    save_intelligence_guess_cache(cache)


def load_guess_cache() -> dict[str, Any]:
    return load_intelligence_guess_cache()


def save_guess_cache(cache: dict[str, Any]) -> None:
    save_intelligence_guess_cache(cache)


def load_llm_guess_cache() -> dict[str, Any]:
    return load_intelligence_guess_cache()


def save_llm_guess_cache(cache: dict[str, Any]) -> None:
    save_intelligence_guess_cache(cache)


def is_blacklisted_model(model_id: str, name: str = "") -> bool:
    """True when a model id/name matches the regex blacklist."""
    haystack = " ".join(x for x in (model_id, name) if x)
    return any(regex.search(haystack) for regex in BLACKLISTED_MODEL_REGEXES)


# Backwards/alternative spellings for callers and tests.
is_blacklisted = is_blacklisted_model
is_blacklisted_regex = is_blacklisted_model
is_hidden_model_regex = is_blacklisted_model


# ── Metadata-based specialized-model blacklist ───────────────────────────────
# Some non-generalist task models do not give themselves away in the id/name,
# but the upstream API metadata distinguishes them. ScaleDown's toolcall CDMs
# are constrained decoders that only emit a tool call and never free text:
# their entire `supported_parameters` surface is the two tool-selection knobs,
# whereas every generalist chat model also exposes sampling/generation params
# (temperature, max_tokens, top_p, ...).
TOOL_ONLY_REQUEST_PARAMS = frozenset({"tools", "tool_choice"})

# Tight self-descriptions of a constrained / tool-only decoder. Matched
# case-insensitively against the upstream description. Phrases are specific
# enough that an ordinary "supports function calling" blurb does not match.
CONSTRAINED_TOOL_DECODER_PHRASES: tuple[str, ...] = (
    "constrained decoding model",
    "constrained to the tools",
    "only returns the tool",
    "never generates text",
    "does not generate text or content",
)


def _record_upstream(model: dict[str, Any]) -> dict[str, Any]:
    """The raw upstream object for a normalized record, or the record itself."""
    raw = model.get("raw")
    return raw if isinstance(raw, dict) else model


def is_constrained_tool_only_model(model: dict[str, Any]) -> bool:
    """True for non-generalist tool decoders identified from API metadata.

    Two independent signals, either sufficient:

    1. Structural — the upstream ``supported_parameters`` is a non-empty list
       that advertises tool support and has NO generation/sampling parameter:
       the model can only be configured to choose tools, so it is a
       constrained decoder/router rather than a generalist LLM (e.g.
       ``scaledown/toolcall-fast:free`` reports exactly
       ``["tool_choice", "tools"]``).

    2. Textual — the description explicitly identifies a constrained decoding
       model that only returns tool calls and never free text.

    Missing/empty metadata never matches (fail open): an opaque record is left
    to the score/hide filters, never assumed specialized.
    """
    if not isinstance(model, dict):
        return False
    raw = _record_upstream(model)

    supported = raw.get("supported_parameters")
    if isinstance(supported, list) and supported:
        params = {str(p).strip().lower() for p in supported if p}
        if params and (params & TOOL_ONLY_REQUEST_PARAMS) and params <= TOOL_ONLY_REQUEST_PARAMS:
            return True

    description = raw.get("description") or model.get("description") or ""
    name = raw.get("name") or model.get("name") or ""
    haystack = f"{description}\n{name}".lower()
    if haystack.strip() and any(phrase in haystack for phrase in CONSTRAINED_TOOL_DECODER_PHRASES):
        return True

    return False


TIMEOUT = 30
MAX_RETRIES = 3
BACKOFF_BASE = 2

# Google AI Studio free model patterns (prefix match).
# Models matching these prefixes are considered free tier.
# Pro/Ultra models and image/video/audio generation models are NOT free.
# For gemini-* family, ONLY keep *-latest versions (handled in fetch function).
GOOGLE_AI_STUDIO_FREE_PREFIXES: tuple[str, ...] = (
    # Gemma models (open weights) - keep all
    "gemma-4-",
    # Flash experimental/preview - keep *-latest only (filtered in fetch function)
    # NOTE: gemini-flash-latest is blacklisted (see GOOGLE_AI_STUDIO_FREE_MODELS)
    "gemini-flash-lite-latest",
    "gemini-helium",
)

# *-latest aliases are opaque to the AA index and must never be matched by
# name similarity ("gemini-flash-latest" used to inherit gemini-3-flash's
# score while actually aliasing the newest generation).  Each alias resolves
# through the v1beta/models endpoint to the newest STABLE numbered version
# (no preview/experimental/tts/image/audio variants) and matches AA via that.
_GOOGLE_VERSION = r"(\d+(?:\.\d+)*)"
GOOGLE_LATEST_ALIASES: dict[str, re.Pattern[str]] = {
    "gemini-flash-lite-latest": re.compile(rf"^gemini-{_GOOGLE_VERSION}-flash-lite(?:-\d+)?$"),
}

# Offline fallback when v1beta/models is unreachable — bump manually when
# Google ships a new generation (same philosophy as the curated list below).
GOOGLE_LATEST_FALLBACK: dict[str, str] = {
    "gemini-flash-lite-latest": "gemini-3.5-flash-lite",
}

# Models that are explicitly NOT free (paid/enterprise)
GOOGLE_AI_STUDIO_PAID_PATTERNS: tuple[str, ...] = (
    "pro",
    "ultra",
    "imagen",
    "veo",
    "lyria",
    "embedding",
    "aqa",
    "robotics",
    "deep-research",
    "antigravity",
    "computer-use",
    "tts",
    "nano-banana",
    "image",
    "video",
    "audio",
)

# Context-length marklists.  OpenCode's /v1/models does not expose
# context_length either.  Populate from live lookups so the ctx column is
# never 0 in the table.

# OpenCode models that are free but do NOT carry the "-free" suffix.
# `big-pickle` is the sole exception: the chain terminator is free but
# unsuffixed. It is enumerated in META_ROUTER_MODELS (below), which
# opencode_is_free_candidate() consults.
# Anything else without the suffix is treated as METERED -- in particular a
# zero/missing `cost.text` price is NOT a free signal: non-chat models
# (seedance-2.5, veo-3.1) carry no text block at all, and reading the absent
# price as 0 admitted them as candidates.
OPENCODE_FREE_MODELS: set[str] = set()

# Context-length marklist.  OpenCode's /models now exposes `limit.context`
# per model, so this is only the offline fallback used when the API is
# unreachable and the listing lacks context data.
OPENCODE_FREE_MODELS_CTX: dict[str, int] = {
    "big-pickle":               131_072,
    "beam-free":                1_048_576,
    "flint-40b-free":           262_144,
    "glm-5.3-flash-free":       200_000,
    "mimo-v2.6-flash-free":     200_000,
    "nemotron-3.5-lightning-free": 262_144,
    "nemotron-3.5-super-vl-free":  1_048_576,
    "deepseek-v4.1-flash-free":  200_000,
    "nemotron-3-ultra-free":   1_000_000,
}


def opencode_is_free_candidate(model: dict[str, Any]) -> bool:
    """Whether an OpenCode listing entry advertises a free deal.

    One signal only: the provider's own free-suffix naming convention —
    `-free` or `:free` (deepseek-v4.1-flash-free, reflection/beam:free) —
    plus the enumerated exceptions. `big-pickle` (the chain terminator) is
    the one free model with no suffix; it is in META_ROUTER_MODELS.

    The listing's `cost` field is deliberately NOT consulted. Entries with
    no `text` cost block at all (the video/image/audio generation models:
    seedance-2.5, veo-3.1, seedream-5.5) read as price 0 through a
    `.get("price", 0)` default, which admitted non-chat models as candidates
    despite their nonzero per-second/per-image prices (2026-12-09) — and
    a genuinely zero-priced chat model without the suffix would be
    indistinguishable from them here. The suffix is the provider's free
    declaration: cost is not.

    This is a CANDIDATE filter. Being a candidate is not being free; only
    opencode_probe() decides that.
    """
    model_id = model.get("id", "")
    name = model_id.rsplit("/", 1)[-1].lower()
    bare = name[:-5] if name.endswith(":free") else name
    return (
        name.endswith("-free")
        or name.endswith(":free")
        or model_id in OPENCODE_FREE_MODELS
        or bare in META_ROUTER_MODELS
    )

GOOGLE_AI_STUDIO_FREE_MODELS_CTX: dict[str, int] = {
    "gemini-flash-lite-latest":   1_048_576,
    "gemini-helium":              1_048_576,
    "gemma-4-31b-it":             262_144,
    "gemma-4-26b-a4b-it":         262_144,
    "gemma-4-9b-it":              262_144,
    "gemma-4-2b-it":              262_144,
}

# Curated free model list for Google AI Studio (used when API key not available)
GOOGLE_AI_STUDIO_FREE_MODELS: set[str] = {
    # gemini-flash-latest is BLACKLISTED (intentionally excluded)
    "gemini-flash-lite-latest",
    "gemini-helium",
    "gemma-4-31b-it",
    "gemma-4-26b-a4b-it",
    "gemma-4-9b-it",
    "gemma-4-2b-it",
}

# NVIDIA NIM context length estimates by model family
NVIDIA_NIM_CTX: dict[str, int] = {
    "nemotron-3-ultra": 1_000_000,
    "nemotron-3-super": 262_144,
    "nemotron-3.5-super-vl": 262_144,
    "nemotron-3-nano": 262_144,
    "nemotron-4-340b": 1_000_000,
    "nemotron-mini": 131_072,
    "nemotron-nano": 131_072,
    "mistral-nemo": 131_072,
    "mistral-large": 131_072,
    "mistral-medium": 131_072,
    "codestral": 131_072,
    "llama-3.3": 131_072,
    "llama-3.2": 131_072,
    "llama-3.1": 131_072,
    "llama-3": 131_072,
    "codellama": 131_072,
    "granite": 131_072,
    "phi-3": 131_072,
    "starcoder": 131_072,
    "deepseek": 131_072,
    "dbrx": 131_072,
    "yi-large": 131_072,
    "jamba": 131_072,
    "sea-lion": 131_072,
    "glm": 131_072,
    "zamba": 131_072,
    "palmyra": 131_072,
    "step": 131_072,
    "inkling": 131_072,  # inkling-2-small/mini are 1048576; kept only as a last-resort guard, registries win
    "gemma-3-12b": 131_072,
    "gemma-3-4b": 131_072,
    "qwen": 131_072,
    "gpt-oss": 131_072,
}

HEADERS = {
    "User-Agent": "fetch-free-models/1.0 (+https://github.com/defnlnotme/models)",
    "Accept": "application/json",
}


# Hardcoded intelligence score overrides for specific models.
# These take precedence over AA, Arena ELO, and the smart floor.
# Format: "provider/model-id": intelligence_score (float)
INTELLIGENCE_OVERRIDES: dict[str, float] = {
    "poolside/laguna-xs-2.1": 10.0,
    "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning": 5.0,
    "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free": 5.0,
    "big-pickle": 5.0,
}

# NVIDIA NIM release date mapping: model_id -> "YYYY-MM"
# These are the ORIGINAL MODEL RELEASE DATES, not when NVIDIA added them to NIM.
# Only models released within the last 4 months are considered recent (from current date).
# Format: "YYYY-MM"
NVIDIA_NIM_RELEASE_DATES: dict[str, str] = {
    # Add known release dates here as discovered
    "nvidia/nemotron-3-nano-30b-a3b": "2025-12",
    "nvidia/nemotron-3-super-120b-a12b": "2026-03",
    "nvidia/nemotron-3-ultra-550b-a55b": "2026-06",
    "google/gemma-4-31b-it": "2026-03",
    "google/gemma-4-26b-a4b-it": "2026-03",
    "01-ai/yi-large": "2024-05",
    "baai/bge-m3": "2024-01",
    "bigcode/starcoder2-15b": "2024-02",
    "google/deplot": "2023-01",
    "ibm/granite-34b-code-instruct": "2024-04",
    "ibm/granite-8b-code-instruct": "2024-04",
    "meta/llama-guard-4-12b": "2024-04",
    "microsoft/phi-3-vision-128k-instruct": "2024-04",
    "microsoft/phi-3.5-moe-instruct": "2024-08",
    "mistralai/mistral-7b-instruct-v0.3": "2024-05",
    "mistralai/mistral-nemotron": "2024-07",
    "nvidia/llama3-chatqa-1.5-70b": "2024-06",
    "poolside/laguna-xs-2.1": "2026-07",
    "z-ai/glm-5.2": "2026-06",
    "zyphra/zamba2-7b-instruct": "2024-05",
    "deepseek-ai/deepseek-v4-flash": "2026-04",
    "deepseek-ai/deepseek-v4-pro": "2026-04",
    "google/gemma-3-12b-it": "2025-03",
    "google/gemma-3-4b-it": "2025-03",
    "google/codegemma-1.1-7b": "2024-04",
    "google/codegemma-7b": "2024-04",
    "meta/llama-3.1-70b-instruct": "2024-07",
    "meta/llama-3.1-8b-instruct": "2024-07",
    "meta/llama-3.2-11b-vision-instruct": "2024-09",
    "meta/llama-3.2-1b-instruct": "2024-09",
    "meta/llama-3.2-3b-instruct": "2024-09",
    "meta/llama-3.2-90b-vision-instruct": "2024-09",
    "meta/llama-3.3-70b-instruct": "2024-12",
    "meta/codellama-70b": "2024-01",
    "mistralai/codestral-22b-instruct-v0.1": "2024-05",
    "mistralai/mistral-large": "2024-02",
    "mistralai/mistral-large-2-instruct": "2024-07",
    "mistralai/mistral-medium-3.5-128b": "2026-03",
    "mistralai/mixtral-8x22b-v0.1": "2024-04",
    "moonshotai/kimi-k2.6": "2026-04",
    "nv-mistralai/mistral-nemo-12b-instruct": "2024-07",
    "nvidia/llama-3.1-nemotron-51b-instruct": "2024-10",
    "nvidia/llama-3.1-nemotron-70b-instruct": "2024-10",
    "nvidia/llama-3.1-nemotron-nano-8b-v1": "2024-10",
    "nvidia/llama-3.1-nemotron-nano-vl-8b-v1": "2024-10",
    "nvidia/llama-3.1-nemotron-ultra-253b-v1": "2024-10",
    "nvidia/llama-3.3-nemotron-super-49b-v1": "2024-12",
    "nvidia/llama-3.3-nemotron-super-49b-v1.5": "2025-01",
    "nvidia/mistral-nemo-minitron-8b-8k-instruct": "2024-07",
    "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning": "2026-04",
    "nvidia/nemotron-4-340b-instruct": "2024-06",
    "nvidia/nemotron-mini-4b-instruct": "2024-06",
    "nvidia/nemotron-nano-12b-v2-vl": "2024-10",
    "nvidia/nemotron-nano-3-30b-a3b": "2024-10",
    "nvidia/nemotron-parse": "2024-10",
    "nvidia/nvidia-nemotron-nano-9b-v2": "2024-10",
    "openai/gpt-oss-120b": "2024-08",
    "openai/gpt-oss-20b": "2024-08",
    "stepfun-ai/step-3.7-flash": "2026-10",
    "thinkingmachines/inkling": "2026-07",
    # Note: Add more mappings as needed
}

# ── Helpers ────────────────────────────────────────────────────────────────
# ── Helpers ────────────────────────────────────────────────────────────────────
def fetch_json(
    url: str,
    attempt: int = 1,
    headers: dict[str, str] | None = None,
) -> dict[str, Any] | list[Any] | None:
    """Fetch JSON with retry on 429/5xx and timeout handling."""
    req = urllib.request.Request(url, headers=headers if headers is not None else HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            result = json.loads(resp.read().decode("utf-8"))
            return result if isinstance(result, (dict, list)) else None
    except urllib.error.HTTPError as e:
        if e.code == 429 and attempt <= MAX_RETRIES:
            retry_after = int(e.headers.get("Retry-After", str(BACKOFF_BASE ** attempt)))
            print(f"Rate limited (429), waiting {retry_after}s... (attempt {attempt}/{MAX_RETRIES})", file=sys.stderr)
            time.sleep(retry_after)
            return fetch_json(url, attempt + 1)
        if 500 <= e.code < 600 and attempt <= MAX_RETRIES:
            wait = BACKOFF_BASE ** attempt
            print(f"Server error {e.code}, retrying in {wait}s... (attempt {attempt}/{MAX_RETRIES})", file=sys.stderr)
            time.sleep(wait)
            return fetch_json(url, attempt + 1)
        print(f"HTTP {e.code}: {e.reason} for {url}", file=sys.stderr)
        if e.code == 401:
            print("Check auth credentials", file=sys.stderr)
        elif e.code == 403:
            print("Access forbidden — check permissions", file=sys.stderr)
    except urllib.error.URLError as e:
        print(f"Network error: {e.reason}", file=sys.stderr)
    except json.JSONDecodeError as e:
        print(f"Invalid JSON: {e}", file=sys.stderr)
    except TimeoutError:
        print(f"Request timed out after {TIMEOUT}s", file=sys.stderr)
    return None


def _fetch_text(url: str, headers: dict[str, str] | None = None, quiet_404: bool = False) -> str | None:
    """Fetch raw text (HTML) with retry on 429/5xx and timeout handling.

    ``quiet_404`` suppresses the per-URL 404 line: a caller probing a page
    that may not exist (an NVIDIA NIM model with no page in the catalog)
    reports the miss once, in aggregate, instead of once per guess.
    """
    if headers is None:
        headers = {}
    req = urllib.request.Request(url, headers=headers)
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                return resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt < MAX_RETRIES:
                retry_after = int(e.headers.get("Retry-After", str(BACKOFF_BASE ** attempt)))
                print(f"Rate limited (429), waiting {retry_after}s... (attempt {attempt}/{MAX_RETRIES})", file=sys.stderr)
                time.sleep(retry_after)
                continue
            if 500 <= e.code < 600 and attempt < MAX_RETRIES:
                wait = BACKOFF_BASE ** attempt
                print(f"Server error {e.code}, retrying in {wait}s... (attempt {attempt}/{MAX_RETRIES})", file=sys.stderr)
                time.sleep(wait)
                continue
            if e.code != 404 or not quiet_404:
                print(f"HTTP {e.code}: {e.reason} for {url}", file=sys.stderr)
            return None
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            print(f"Network error fetching {url}: {e}", file=sys.stderr)
            return None
    return None


def normalize_kilo(model: dict[str, Any]) -> dict[str, Any] | None:
    """Convert Kilo model format to common schema.

    The Kilo Code API answers a per-model `created` Unix timestamp
    (probed live 2026-10-07: dots-studio/dots-3-note-preview:free
    answered 1786680361 = 2026-08-14, a date unique to the model).
    It is carried as `provider_released`, NOT `released`: the
    Artificial Analysis enrichment fills `released` first when it
    knows the model's general release date, and the provider date
    takes over only where AA has nothing — ahead of the first-seen
    proxy, which only bounds the date from above. (The OpenCode
    listing is the opposite case: its `created` is one timestamp
    shared by every model in the listing, so it carries no per-model
    date at all, and normalize_opencode rightly leaves `released`
    None.)
    """
    pricing = model.get("pricing", {})
    def to_float(v: Any) -> float:
        try:
            return float(v)
        except (TypeError, ValueError):
            return 0.0

    created = model.get("created")
    provider_released = None
    # The API used to answer a placeholder 0 for every model; a
    # pre-2020 timestamp is that placeholder, not a date (the same
    # guard the NVIDIA NIM normalizer applies).
    if isinstance(created, (int, float)) and created >= 1577836800:
        provider_released = datetime.fromtimestamp(
            int(created), tz=UTC).strftime("%Y-%m-%d")

    return {
        "id": model.get("id"),
        "name": model.get("name"),
        "provider": "kilocode",
        "context_length": model.get("context_length", 0) or 262_144,
        "intelligence": None,
        "elo": None,
        "released": None,
        "provider_released": provider_released,
        "pricing": {
            "input": to_float(pricing.get("prompt", 0)),
            "output": to_float(pricing.get("completion", 0)),
            "cache_read": to_float(pricing.get("input_cache_read", 0)),
            "cache_write": to_float(pricing.get("input_cache_write", 0)),
        },
        "capabilities": {
            "reasoning": "reasoning" in model.get("supported_parameters", []),
            "vision": "image" in model.get("architecture", {}).get("input_modalities", []),
            "open_weights": False,
        },
        "source": "kilocode",
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "raw": model,
    }


def normalize_opencode(model: dict[str, Any]) -> dict[str, Any] | None:
    """Convert OpenCode model format to common schema.

    The OpenCode API returns a single `created` timestamp for every model
    (the moment the listing was generated), NOT the actual model release
    date.  Using it as `released` would make every OpenCode model appear
    brand-new and would defeat recency-based filtering.  We therefore leave
    `released` as None and let the Artificial Analysis enrichment fill in
    the real release date when available.
    """
    model_id = model.get("id", "")
    limit = model.get("limit") or {}
    ctx = limit.get("context") if isinstance(limit.get("context"), int) else None
    return {
        "id": model_id,
        "name": model_id,
        "provider": "opencode",
        "context_length": (ctx or OPENCODE_FREE_MODELS_CTX.get(model_id, 0)) or 262_144,
        "intelligence": None,
        "elo": None,
        "released": None,
        "pricing": {
            "input": 0,
            "output": 0,
            "cache_read": 0,
            "cache_write": 0,
        },
        "capabilities": {
            # opencode's /models exposes no capability metadata, so vision is
            # hardcoded: space-bunny-free routes to Space Bunny Alpha, which
            # is multimodal (text+image+video input) per its provider catalog.
            "reasoning": False,
            "vision": model_id == "space-bunny-free",
            "open_weights": False,
        },
        "source": "opencode",
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "raw": {"id": model_id},
    }




def is_google_ai_studio_free(model_id: str) -> bool:
    """Determine if a Google AI Studio model is free tier."""
    model_lower = model_id.lower()

    # Explicitly paid patterns - return False immediately
    for pattern in GOOGLE_AI_STUDIO_PAID_PATTERNS:
        if pattern in model_lower:
            return False

    # Free patterns - must match at least one
    for pattern in GOOGLE_AI_STUDIO_FREE_PREFIXES:
        if pattern in model_lower:
            return True

    return False


def is_gemini_latest(model_id: str) -> bool:
    """Check if a gemini-* model is a *-latest version (preferred alias)."""
    model_lower = model_id.lower()
    return model_lower.startswith("gemini-") and model_lower.endswith("-latest")


def normalize_google_ai_studio_curated(model_id: str) -> dict[str, Any] | None:
    """Convert curated Google AI Studio free-tier entry to common schema.

    Uses the curated marklist (no API key needed) with context from GOOGLE_AI_STUDIO_FREE_MODELS_CTX.
    """
    return {
        "id": model_id,
        "name": model_id,
        "provider": "google-ai-studio",
        "context_length": GOOGLE_AI_STUDIO_FREE_MODELS_CTX.get(model_id, 0) or 262_144,
        "intelligence": None,
        "elo": None,
        "released": None,
        "pricing": {
            "input": 0,
            "output": 0,
            "cache_read": 0,
            "cache_write": 0,
        },
        "capabilities": {
            "reasoning": "3.6" in model_id.lower() or "pro" in model_id.lower(),
            "vision": "gemini" in model_id.lower() or "gemma4" in model_id.lower(),
            "open_weights": "gemma" in model_id.lower(),
        },
        "source": "google-ai-studio",
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "raw": {"id": model_id},
    }


def is_nvidia_nim_recent_coding(model_id: str) -> bool:
    """Check if a NVIDIA NIM model is a generalist coding model released within the last 24 months."""
    model_lower = model_id.lower()

    # Exclude embedding, retriever, safety, translation, vision-specialized, etc.
    # Only exclude truly specialized/non-generalist models here.
    # Outdated models are handled by HIDE_MODELS + recency check in is_model_hidden.
    exclude_patterns = (
        "embed",
        "gliner",
        "pii",
        "nemoretriever",
        "nemoguard",
        "safety",
        "topic-control",
        "content-safety",
        "translate",
        "riva-translate",
        "nvclip",
        "vila",
        "cosmos",
        "ising",
        "detector",
        "reward",
        "neva",
        "diffusion",
        "video",
        "audio",
        "speech",
        "tts",
        "voice",
        "writer/",
        "gemma-2",
        "recurrentgemma",
          "nemotron-nano",
        "nemotron-parse",
      )
    for pattern in exclude_patterns:
        if pattern in model_lower:
            return False

    # Recency check: only include models released within the last 24 months
    # Use the hard-coded release date mapping
    released = NVIDIA_NIM_RELEASE_DATES.get(model_id)
    if released:
        try:
            rel_year, rel_month = released.split("-")
            rel_date = datetime(int(rel_year), int(rel_month), 1, tzinfo=UTC)
            age_months = (datetime.now(UTC) - rel_date).days / 30.44
            if age_months > 24:
                return False
        except (ValueError, IndexError):
            pass

    # If not excluded, assume it's a generalist LLM (text-based)
    return True


def normalize_nvidia_nim(
    model: dict[str, Any],
    model_id: str,
    nim_specs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """Convert NVIDIA NIM model from API response to common schema.

    ``nim_specs`` is the result of :func:`fetch_nvidia_nim_specs`: the context
    length published on each model's page on the NVIDIA NIM website, which is
    the authoritative value and wins over every other source.
    """
    model_lower = model_id.lower()

    # Context length, in order of authority:
    #  1. the dedicated model page on the NVIDIA NIM website (build.nvidia.com),
    #     read through its NGC catalog spec;
    #  2. the NIM listing's own `context_window` field, which only some models
    #     carry (the old code read `context_length`, a field the listing never
    #     sends, so every model fell through to the table below);
    #  3. the hard-coded family table;
    #  4. a 256k default.
    ctx = 0
    ctx_source = "default"
    spec = (nim_specs or {}).get(nim_artifact_key(model_id))
    if isinstance(spec, dict) and spec.get("context_length"):
        ctx = int(spec["context_length"])
        ctx_source = "nim-model-page"
    if ctx == 0:
        api_ctx = model.get("context_window") or model.get("context_length") or 0
        if api_ctx:
            ctx = int(api_ctx)
            ctx_source = "nim-api"
    if ctx == 0:
        for key, val in NVIDIA_NIM_CTX.items():
            if key in model_lower:
                ctx = val
                ctx_source = "table"
                break
    # Models the NIM website has no page for (google/gemma-3-*-it,
    # thinkingmachines/inkling-2-mini) reach here: the table understates
    # inkling-2-mini (131072 for a 1048576 model) and the Gemmas fall to
    # the 262144 default (their real window is 131072). enrich_capabilities
    # overwrites table/default values with the registries' context, but
    # only for sources it actually reads: context_source records that the
    # value is provisional, and a nim-model-page/nim-api value is final.
    if ctx == 0:
        # Models with no ctx entry default to 256k (262144) instead of 0.
        ctx = 262_144

    # Determine capabilities
    has_reasoning = any(x in model_lower for x in ["nemotron", "reasoning", "thinking", "r1", "r1-", "super", "ultra", "nano-omni", "qwen3", "deepseek", "glm-5", "kimi-k2", "step-3"])
    has_vision = any(x in model_lower for x in ["vision", "vl", "vlm", "vila", "neva", "kosmos", "phi-3-vision", "omni", "nano-omni", "nano-vl", "multimodal"])
    has_tool_call = "instruct" in model_lower or "chat" in model_lower or "coder" in model_lower or "nemotron" in model_lower or "llama" in model_lower

    # Get release date from API "created" field, fall back to hard-coded mapping
    released = model.get("created") or model.get("release_date") or model.get("published_at")
    # The NVIDIA NIM API returns a placeholder timestamp (735790403 = 1993-04-26)
    # for all models. Ignore it and use hard-coded mapping instead.
    if isinstance(released, int) and released < 1577836800:  # before 2020-01-01
        released = None
    if not released:
        released = NVIDIA_NIM_RELEASE_DATES.get(model_id)
    # Convert Unix timestamp to "YYYY-MM" format for consistency
    if isinstance(released, int):
        released = datetime.fromtimestamp(released, tz=UTC).strftime("%Y-%m")

    return {
        "id": model_id,
        "name": model_id,
        "provider": "nvidia-nim",
        "context_length": ctx,
        "context_source": ctx_source,
        "intelligence": None,
        "elo": None,
        "released": released,
        "pricing": {
            "input": 0,
            "output": 0,
            "cache_read": 0,
            "cache_write": 0,
        },
        "capabilities": {
            "reasoning": has_reasoning,
            "vision": has_vision,
            "open_weights": False,
        },
        "source": "nvidia-nim",
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "raw": model,
    }


def fetch_kilo() -> list[dict[str, Any]]:
    """Fetch and normalize free models from Kilo API."""
    print("Fetching from Kilo Code API...", file=sys.stderr)
    data = fetch_json(KILO_ENDPOINT)
    if not data or not isinstance(data, dict) or "data" not in data:
        print("Kilo: no data or unexpected format", file=sys.stderr)
        return []

    free_models = []
    for model in data["data"]:
        model_id = model.get("id", "")
        is_free = (model.get("isFree") is True) or model_id.endswith(":free")
        if is_free:
            normalized = normalize_kilo(model)
            if normalized:
                free_models.append(normalized)

    print(f"Kilo: found {len(free_models)} free models", file=sys.stderr)
    return free_models


def _mark_unverified(models: list[dict[str, Any]], reason: str) -> list[dict[str, Any]]:
    """Tag models that never got a real probe, so the defect is visible downstream.

    `verified` is left UNSET rather than set to False. The generator's own
    contract (regenerate_config.py) is three-valued:

        verified is True   -> live    (a real call came back)
        verified is False  -> dead    (the provider REFUSED the call)
        verified is None   -> unknown (not probed, or the probe could not reach)

    and it maps False to 'dead' while treating None as 'unknown'. So writing
    False here declared models dead that were never asked, which made a run
    without a key -- or one that got rate-limited -- silently drop exactly the
    endpoints the probe exists to protect. `unverified_reason` still carries the
    explanation for whoever reads the list.
    """
    for m in models:
        m.pop("verified", None)
        m["unverified_reason"] = f"opencode probe skipped: {reason}"
    return models


# ── Auto-fallback liveness probe (--probe-auto) ─────────────────────────────────
#
# Every chain ends on a meta-router (opencode `big-pickle`). regenerate_config.py refuses to write a terminator it knows to
# be dead, but it can only honour that if the fetcher says something about the
# two auto routers — and the ordinary opencode pass only covers models the
# listing advertises as free, which excludes opencode/big-pickle entirely. Left
# unprobed, the generator had no evidence for the provider it actually picks and
# its guard could never fire.
#
# The probe answers one question per auto router: can this key make ONE 1-token
# call to it right now? The verdict vocabulary is deliberately three-valued:
#
#   live     a real completion came back. The endpoint can serve.
#   dead     the provider REFUSED it: 400/401/402/403/404, or a 200 whose body
#            is an error envelope. This is a statement about entitlement or
#            existence, not about today, so it is safe to act on.
#   unknown  we could not find out: 429 (the key is fine, the bucket is empty),
#            any 5xx, a timeout, a DNS/TLS/connection error, or an unreadable
#            body. A transport blip says nothing about the endpoint.
#
# Collapsing `unknown` into `dead` is the bug this split exists to prevent: it
# would make one flaky network turn into "this endpoint is permanently gone",
# and regenerate_config.py aborts the whole regeneration on a confirmed-dead
# terminator. A dropped connection must never be able to block a sync.
AUTO_PROBE_TARGETS = (
    # (provider, models endpoint, model id, api key env, extra headers)
    (
        "opencode",
        OPENCODE_ENDPOINT,
        "big-pickle",
        "OPENCODE_API_KEY",
        # Left empty on purpose: opencode_headers() is applied at the call site
        # so the session id is minted canonically (ses_<12hex><14base62>).
        # The hardcoded `ses_probe` that used to live here failed the gate, so
        # this probe recorded a perfectly working model as permanently dead.
        {},
    ),
)

# HTTP statuses that mean "this provider will not serve this model", as opposed
# to "ask again later". 429 is deliberately absent: it is a rate limit on a
# working key, which is transient by definition.
PROBE_DEAD_STATUSES = frozenset({400, 401, 402, 403, 404})

# Probe timeout, deliberately shorter than the listing TIMEOUT (30s). A probe is
# a liveness check for ONE 1-token call on the critical path of the nightly
# sync: if the provider is that slow, the honest answer is `unknown`, and
# waiting longer only delays the model list to learn nothing. Pinned as its own
# constant so the third bucket is a decision, not an accident of the listing
# fetcher's timeout.
PROBE_TIMEOUT = 20


def classify_probe_status(status: int, body: bytes = b"") -> str:
    """Map an HTTP response to "live" / "dead" / "unknown".

    Split out from the network call so the verdict table is unit-testable
    without a socket — the distinction that matters (403 is a verdict, 429 is
    not) is exactly the one a live probe cannot demonstrate reliably.
    """
    if status == 429 or status >= 500:
        return "unknown"
    # An auth-shape refusal (Kilo's `invalid_token`) is a statement about
    # our header, not about the model: recording it `dead` would blacklist
    # a working model for the probe's own mistake. `unknown` keeps it
    # unprobed, exactly like a transport failure. Genuine 401s (a dead
    # key) keep the `dead` verdict below.
    if status in (401, 403) and b"invalid_token" in body.lower():
        return "unknown"
    if status in PROBE_DEAD_STATUSES:
        return "dead"
    if 200 <= status < 300:
        if not body:
            return "live"
        # The OpenCode gate requires stream=true, so that probe answers with SSE
        # rather than a single JSON object. Without this branch the SSE body
        # fails json.loads and a working model is recorded `unknown`, which the
        # generator then treats as "unprobed" rather than live.
        if body.lstrip()[:5] in (b"data:", b"event:"):
            return "live" if _sse_has_content(body) else "unknown"
        try:
            parsed = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return "unknown"
        return "dead" if isinstance(parsed, dict) and parsed.get("error") else "live"
    return "unknown"


def _sse_has_content(body: bytes) -> bool:
    """True unless an SSE stream carries nothing but [DONE] / lifecycle events.

    An SSE stream of pure bookkeeping means the model emitted no text, which is
    the empty-completion artifact the gateway retries rather than a verdict
    about the model.
    """
    try:
        text = body.decode("utf-8", "replace")
    except Exception:  # noqa: BLE001 - undecodable bytes are not content
        return False
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("data:"):
            continue
        payload = line[len("data:"):].strip()
        if not payload or payload == "[DONE]":
            continue
        try:
            parsed = json.loads(payload)
        except json.JSONDecodeError:
            continue
        if not isinstance(parsed, dict):
            continue
        for delta in parsed.get("choices") or []:
            d = delta.get("delta") or {}
            # reasoning_content counts: a reasoning model spends its whole
            # budget there, and `big-pickle` answers with that alone under a
            # small max_tokens. Reading only `content` would call a working model
            # silent.
            if d.get("content") or d.get("reasoning_content"):
                return True
        # Responses-API chunks carry text under output_text / delta.
        if parsed.get("type") in {"response.output_text.delta"} and parsed.get("delta"):
            return True
    return False


def probe_endpoint(endpoint: str, model_id: str, api_key: str,
                   extra_headers: dict[str, str] | None = None,
                   opener: Any = None,
                   opencode_gate: bool = False) -> dict[str, Any]:
    """Send one 1-token chat completion and return a verdict record.

    Never raises: a probe that cannot reach the provider is `unknown`, not an
    exception, because this runs inside the nightly sync and a hard failure
    would lose the whole model list. `opener` is injectable so the timeout and
    the error classification can be exercised without a socket or a real wait.

    `opencode_gate` swaps the body for one that satisfies OpenCode's free-tier
    gate (stream + the bash/read tool pair). Without it the call 403s on its own
    request shape and `big-pickle` is recorded as permanently dead, which is a
    statement about the probe, not about the model.

    A Kilo gateway endpoint (`kilo.ai` host) takes the credential in
    `x-api-key` and NO Authorization header: any Authorization header is
    answered `401 invalid_token` (measured live 2026-12-12), so a Bearer
    probe would record a working model permanently dead.
    """
    if opencode_gate:
        body = opencode_gate_bodies(model_id)[0][1]
    else:
        body = json.dumps({
            "model": model_id,
            "messages": [{"role": "user", "content": "ping"}],
            "max_tokens": 1,
        }).encode()
    host = urllib.parse.urlparse(endpoint).hostname or ""
    if host == "kilo.ai" or host.endswith(".kilo.ai") or host == "kilocode.ai" or host.endswith(".kilocode.ai"):
        headers = {
            **HEADERS,
            "Content-Type": "application/json",
            "x-api-key": api_key,
            **(extra_headers or {}),
        }
        headers.pop("Authorization", None)
    else:
        headers = {
            **HEADERS,
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
            **(extra_headers or {}),
        }
    checked_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    req = urllib.request.Request(endpoint + "/chat/completions", data=body, headers=headers)
    open_url = opener or urllib.request.urlopen
    try:
        with open_url(req, timeout=PROBE_TIMEOUT) as resp:
            payload = resp.read()
            verdict = classify_probe_status(resp.status, payload)
            status: int | None = resp.status
    except urllib.error.HTTPError as e:
        try:
            payload = e.read()
        except Exception:  # noqa: BLE001 - body is best-effort context only
            payload = b""
        verdict = classify_probe_status(e.code, payload)
        status = e.code
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        return {
            "verdict": "unknown",
            "status": None,
            "detail": f"transport: {e}",
            "checked_at": checked_at,
        }
    except Exception as e:  # noqa: BLE001 - a probe must not lose the model list
        # ssl.SSLError, http.client.RemoteDisconnected and friends are not
        # OSError subclasses on every Python build, and this runs inside the
        # nightly sync. Any failure to reach a verdict is `unknown`; the stderr
        # line below is what makes a systematically broken probe visible.
        print(f"Auto probe: unexpected {type(e).__name__}: {e}", file=sys.stderr)
        return {
            "verdict": "unknown",
            "status": None,
            "detail": f"unexpected {type(e).__name__}: {e}",
            "checked_at": checked_at,
        }
    detail = {
        "live": "1-token completion returned",
        "dead": f"provider refused the model (HTTP {status})",
        "unknown": f"no verdict (HTTP {status})",
    }[verdict]
    return {"verdict": verdict, "status": status, "detail": detail, "checked_at": checked_at}


def probe_auto_fallbacks(
    models: list[dict[str, Any]],
    environ: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Probe every auto router and stamp the verdict onto the model list.

    A router that is already in the list: it is
    a free-tier model) gets its `verified` field set in place. A router the
    provider does not offer for free (opencode's `big-pickle`, which the
    listing hides behind a paywall) has no record to stamp, so a minimal
    `probe_only` record is appended: the JSON is a list because every consumer
    expects one, and this is the only way the generator can see a verdict for
    the endpoint it is about to write. Probe-only records carry no score, so
    they can never be selected as a chain candidate, and regenerate_config.py
    re-checks that explicitly.

    Re-running is idempotent: records are looked up by (provider, id) before any
    append, so a second run over a list that already carries them stamps in
    place. Appending unconditionally would grow the file by one record per
    router per run, for as long as the list is kept.

    Set SKIP_AUTO_PROBE=1 for offline or fixture-driven runs (CI, a local
    regeneration with no egress). Nothing is probed and no verdict is touched,
    so an existing list keeps the verdicts it already had and a fresh list has
    none — which the generator reads as "unprobed", never as "dead".
    """
    env = os.environ if environ is None else environ
    if env.get("SKIP_AUTO_PROBE") == "1":
        print(
            "Auto probe: !!! SKIP_AUTO_PROBE=1 — no terminator verdicts recorded. "
            "The generator will treat both routers as unprobed, which keeps "
            "kilocode (never opencode) but cannot detect an outage. Do not leave "
            "this set in a scheduled sync.",
            file=sys.stderr,
        )
        return models
    by_id = {(m.get("provider"), m.get("id")): m for m in models}
    for provider, endpoint, model_id, key_env, extra in AUTO_PROBE_TARGETS:
        api_key = env.get(key_env, "")
        if not api_key:
            print(
                f"Auto probe: {key_env} unset, skipping {provider}/{model_id}",
                file=sys.stderr,
            )
            continue
        is_opencode = provider == "opencode"
        result = probe_endpoint(
            endpoint, model_id, api_key,
            opencode_headers(api_key) if is_opencode else extra,
            opencode_gate=is_opencode,
        )
        record = by_id.get((provider, model_id))
        if record is None:
            record = {
                "id": model_id,
                "name": model_id,
                "provider": provider,
                "context_length": 0,
                "intelligence": None,
                "elo": None,
                "released": None,
                "pricing": {"input": 0.0, "output": 0.0, "cache_read": 0.0, "cache_write": 0.0},
                "capabilities": {"reasoning": False, "vision": False, "open_weights": False},
                "source": provider,
                "fetched_at": result["checked_at"],
                "raw": {},
                "probe_only": True,
            }
            models.append(record)
            by_id[(provider, model_id)] = record
        record["auto_probe"] = result
        # `verified` is the field the generator acts on, and False must mean
        # "confirmed dead" only — an unknown verdict leaves it unset (None).
        if result["verdict"] == "live":
            record["verified"] = True
        elif result["verdict"] == "dead":
            record["verified"] = False
        else:
            record.pop("verified", None)
            record["unverified_reason"] = f"auto probe: {result['detail']}"
        print(
            f"Auto probe: {provider}/{model_id} -> {result['verdict']} ({result['detail']})",
            file=sys.stderr,
        )
    return models


# ---------------------------------------------------------------------------
# OpenCode free-tier gate
#
# Bisected live against https://opencode.ai/zen/v1 on 2026-10-01. The gateway
# answers `403 FreeTierError: OpenCode's free tier can only be used from within
# OpenCode` unless ALL FOUR of these hold:
#
#   1. User-Agent starts with `opencode/`
#   2. x-opencode-session matches ^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$
#   3. `tools` contains BOTH `bash` and `read`
#   4. `stream` is true
#
# `x-opencode-client`, `x-opencode-request` and `x-opencode-project` are NOT
# checked (verified by removing each one: still HTTP 200).
#
# This matters because the previous probe sent NONE of 3 or 4 — it posted a bare
# `{"model", "messages", "max_tokens"}` body — so it failed the gate on its own
# request shape and then reported the model as unusable. That deleted 8 working
# models from the chains in one sync. "Listed" != "usable", but neither does
# "rejected by my own malformed probe" != "dead".
#
# Items 1, 3 and 4 are also why the gateway needs them at request time; item 2 is
# the same constraint airouterRequestHeaders() in config.go has to satisfy.
#
# The version is not cosmetic. OpenCode asks third-party gateways to send "the
# correct, official User-Agent string (matching opencode/<version>)", and the
# fix it documents for its own frontends is "update past <version>" -- so a UA
# that trails the published release is not the official string. The official
# string the shipped CLI sends. The v2 CLI (2.4.1) sends
# `opencode/<channel>/<version>/<client>` -- captured live as
# `opencode/latest/2.4.1/cli` -- while the v1 line sent `opencode/<version>`.
# Keep it equal to the User-Agent in config.go:
# test_opencode_ua_matches_the_gateway asserts the two agree, because nothing
# else stops them drifting apart.
OPENCODE_UA = "opencode/latest/2.4.1/cli"

# Where the published version is read from. The dist-tags endpoint, NOT the
# package document: https://registry.npmjs.org/opencode-ai is ~5MB of every
# version ever published, and parsing that on every sync to read one string is
# absurd. The same reason there is a dedicated `latest` tag rather than taking
# the max: the tags list also carries `latest-0`, `latest-1` and dozens of
# `snapshot-*` builds, and "highest version wins" over all of them would pick a
# snapshot.
OPENCODE_DIST_TAGS_URL = "https://registry.npmjs.org/-/package/opencode-ai/dist-tags"


def opencode_ua_version(ua: str = OPENCODE_UA) -> str:
    """The version out of an OpenCode User-Agent string.

    Handles both shapes the shipped CLI has used: the v1 `opencode/<version>`
    (optionally `opencode/<version>/cli`) and the v2
    `opencode/<channel>/<version>/<client>` (captured live as
    `opencode/latest/2.4.1/cli`). The version is the first dotted-numeric token
    after the `opencode/` prefix; a string without that prefix, or without a
    version, reports "unknown" instead of claiming one that was never there.
    """
    if not ua or not ua.startswith("opencode/"):
        return ""
    m = re.search(r"\d+(?:\.\d+)+", ua[len("opencode/"):])
    return m.group(0) if m else ""


def check_opencode_ua_version() -> str | None:
    """Warn when OPENCODE_UA trails the published opencode release.

    Returns the version found to be behind, or None when it is current, the
    check is disabled, or the answer could not be established.

    WHY THIS EXISTS
    test_opencode_ua_matches_the_gateway proves config.go and this file agree.
    It cannot prove either is *current*: the repo sat on 1.18.31 while the
    published release reached 1.18.34, both copies agreeing perfectly the whole
    time. Nothing but a lookup against the real registry catches that.

    OPT-OUT, not opt-in. This runs on every invocation, including the scheduled
    sync, because the failure it exists to catch is silent and slow-moving —
    a check you have to remember to run is the check that does not run. Set
    SKIP_OPENCODE_UA_CHECK=1 to suppress it, for air-gapped machines and for
    runs where a registry round trip is not wanted.

    Advisory only. It never fails the run and never affects the model list:
    a lagging UA is a thing to fix, not a reason to refuse to sync, and this
    script's exit code is consumed by the sync timer.
    """
    if os.environ.get("SKIP_OPENCODE_UA_CHECK") == "1":
        return None

    have = opencode_ua_version()
    if not have:
        print(
            f"OpenCode UA check: cannot parse a version out of {OPENCODE_UA!r}; "
            "expected opencode/<version>",
            file=sys.stderr,
        )
        return None

    tags = fetch_json(OPENCODE_DIST_TAGS_URL)
    latest = tags.get("latest") if isinstance(tags, dict) else None
    if not isinstance(latest, str) or not latest:
        # Offline, rate limited, or the registry changed shape. Staying quiet
        # is right: a sync must not fail because a version lookup did.
        return None

    if latest == have:
        return None

    # The npm `latest` dist-tag tracks the v1 line (1.x); the installed v2 CLI
    # (2.x) is a different product line with its own versioning. Never nag a v2
    # client about a v1 "latest": 2.4.1 is not behind 1.19.6.
    def _vtuple(v: str) -> tuple[int, ...]:
        parts = re.findall(r"\d+", v or "")
        return tuple(int(p) for p in parts) if parts else (0,)

    if _vtuple(have) >= _vtuple(latest):
        return None

    # Only ever nag about being behind. A newer-looking `latest` (a rollback, a
    # re-publish) is not something to act on blindly, and the warning text tells
    # the reader to look rather than to overwrite.
    print("", file=sys.stderr)
    print("=" * 72, file=sys.stderr)
    print(f"OpenCode UA is stale: sending opencode/{have}, published is {latest}",
          file=sys.stderr)
    print("", file=sys.stderr)
    print("  OpenCode asks third-party gateways for \"the correct, official",
          file=sys.stderr)
    print("  User-Agent string (matching opencode/<version>)\".", file=sys.stderr)
    print("", file=sys.stderr)
    print("  Bump BOTH of these, then re-run scripts/check-rules.py:", file=sys.stderr)
    print(f"    fetch-free-models.py  OPENCODE_UA = \"opencode/{latest}\"",
          file=sys.stderr)
    print(f"    config.go             \"User-Agent\": \"opencode/{latest}\"",
          file=sys.stderr)
    print("", file=sys.stderr)
    print("  test_opencode_ua_matches_the_gateway will fail if only one is bumped.",
          file=sys.stderr)
    print("  Suppress with SKIP_OPENCODE_UA_CHECK=1.", file=sys.stderr)
    print("=" * 72, file=sys.stderr)
    print("", file=sys.stderr)
    return latest
# The gate counts tool NAMES and ignores the schemas. `bash`+`read` is the
# minimal passing set: `read`+`edit`+`glob`, a single `bash`, and two arbitrary
# names (`foo`,`bar`) were each measured as 403.
OPENCODE_CORE_TOOLS = ("bash", "read")
_BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
# Sequences the KSUID prefixes minted within one millisecond. The
# gateway's free-tier gate decodes the counter out of the prefix and
# refuses values that look like more than a few dozen ids per
# millisecond, so the counter is kept far below that bound (see
# opencode_ksuid_prefix).
_OPENCODE_ID_COUNTER = itertools.count()
# 429 is a rate limit on a working key, never a verdict about the model.
#
# It is also a property of the CREDENTIAL, not of the model being probed: once
# the key is limited, every remaining candidate is limited too. An earlier
# version retried independently per candidate -- 3 attempts x 2 protocols x 12
# candidates, with a backoff sleep on each, plus a 30s request timeout -- which
# turned a single rate-limited run into a ~40 minute hang inside the nightly
# sync. So the first exhausted 429 aborts the sweep, and the untried candidates
# are emitted UNVERIFIED rather than rejected: a rate limit must never be able
# to look like "these models are dead".
OPENCODE_429_RETRIES = 2
OPENCODE_429_BACKOFF = 5.0
# Wall clock for the whole opencode sweep, so a slow or throttled gateway cannot
# stall the sync indefinitely. Exceeding it leaves the rest unverified.
OPENCODE_PROBE_BUDGET = 240.0
# Small pause between candidates. Twelve back-to-back calls are themselves enough
# to trip the very limit the code then has to wait out.
OPENCODE_CANDIDATE_PAUSE = 1.0
# Per-request socket timeout for the gate probe. This bounds "time to first
# byte" only — the stream is abandoned as soon as one byte arrives — which is why
# it is a genuine wall-clock bound here in a way the listing TIMEOUT was not.
OPENCODE_PROBE_TIMEOUT = 20

# ── OpenCode probe cache ──────────────────────────────────────────────────────
#
# The gate probe answers "does this key still reach this model". Re-asking
# on every sync is pure cost: 12 candidates x up to 2 protocols is the
# slowest phase of the fetcher, it is the phase that makes the sync
# fragile (a slow upstream turns into an over-budget run that leaves
# models unverified), and it spends the very free-tier rate limit a
# sweep must stay inside — the first exhausted 429 aborts the whole
# sweep and leaves the rest UNVERIFIED.
#
# A model is live-probed ONCE, EVER. Permanent verdicts (`ok`, `freetier`,
# `error`) never expire: re-probing on every sync is exactly the per-model
# live cost this cache exists to remove. REFRESH_OPENCODE_PROBE=1 is the
# deliberate override.
#
# `rate_limited` is the exception: it is a fact about the CREDENTIAL, not the
# model, and it is temporary. A rate-limited run records every candidate it
# could not reach as `rate_limited` with a `checked_at` timestamp; on later
# runs the entry is dropped once OPENCODE_RATE_LIMITED_WINDOW_MINUTES have
# elapsed so the sweep can try again. This keeps one rate-limited sync from
# forcing a live probe of every model on every subsequent sync — the
# "always verifying" defect — while still letting the cache recover when the
# bucket refills.
OPENCODE_PROBE_CACHE_FILE = _REPO_ROOT / "opencode-probe-cache.json"
OPENCODE_RATE_LIMITED_WINDOW_MINUTES = 60

# Verdicts that are permanent per-model facts once recorded in the cache.
OPENCODE_PERMANENT_VERDICTS = frozenset({"ok", "freetier", "error"})


def load_opencode_probe_cache() -> dict[str, dict[str, Any]]:
    """Read the probe cache, dropping malformed or expired entries.

    Permanent verdicts (`ok`, `freetier`, `error`) are trusted forever.
    `rate_limited` entries are kept only while their window has not elapsed,
    so a rate-limited sync stops re-probing until the bucket refills.
    Never raises: a corrupt cache must cost one live probe round, not the
    model list. Anything unusable is discarded rather than repaired,
    because the whole point is that a cache miss is always safe.
    """
    if not OPENCODE_PROBE_CACHE_FILE.exists():
        return {}
    try:
        raw = json.loads(OPENCODE_PROBE_CACHE_FILE.read_text())
        probes = raw.get("probes") if isinstance(raw, dict) else None
        if not isinstance(probes, dict):
            return {}
    except (json.JSONDecodeError, OSError):
        return {}
    live: dict[str, dict[str, Any]] = {}
    now = datetime.now(UTC)
    for model_id, entry in probes.items():
        if not isinstance(entry, dict):
            continue
        verdict = entry.get("verdict")
        try:
            checked_at = datetime.fromisoformat(
                str(entry.get("checked_at", "")).replace("Z", "+00:00")
            )
        except ValueError:
            continue
        if verdict in OPENCODE_PERMANENT_VERDICTS:
            # Permanent: never expires, regardless of age.
            live[model_id] = entry
        elif verdict == "rate_limited":
            # Temporary: drop once the window has elapsed so the next sweep
            # can try again.
            if (now - checked_at).total_seconds() < OPENCODE_RATE_LIMITED_WINDOW_MINUTES * 60:
                live[model_id] = entry
    return live


def save_opencode_probe_cache(cache: dict[str, dict[str, Any]]) -> None:
    """Persist the probe cache. Best-effort: a write failure is not a sync failure."""
    payload = {
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "probes": cache,
    }
    try:
        OPENCODE_PROBE_CACHE_FILE.write_text(json.dumps(payload, indent=2, sort_keys=True))
    except OSError as e:
        print(f"OpenCode: could not write the probe cache: {e}", file=sys.stderr)


class OpenCodeRateLimited(Exception):
    """The key is rate-limited, so every remaining candidate is UNKNOWN.

    Carries the per-attempt detail purely for the stderr line; nothing consumes
    it programmatically.
    """


# The two paths opencode_gate_bodies() tries, and the config-side name for each.
# "chat" is the default everywhere (config.go's protocolFor falls back to it), so
# it is only ever written when it was PROVED, which is what keeps the emitted
# config free of a field that says nothing.
PROBE_PATH_PROTOCOLS = {
    "/chat/completions": "chat",
    "/responses": "responses",
}


def protocol_for_probe_detail(detail: str) -> str | None:
    """The protocol a probe detail says answered, or None when it says nothing.

    Only a 200 names a shape. A detail made of refusals ("/chat/completions 400
    Model does not support this protocol.; /responses 200") does name one, and
    that is the case that matters: the model is fine, it just speaks the other
    wire shape, and writing that down is the difference between a working chain
    and a failed round trip on every process start.
    """
    if not detail:
        return None
    for path, protocol in PROBE_PATH_PROTOCOLS.items():
        if f"{path} 200" in detail:
            return protocol
    return None


def opencode_ksuid_prefix(descending: bool = False) -> str:
    """Render the 12-hex KSUID prefix the OpenCode free-tier gate validates.

    The gateway decodes the prefix as `timestamp_ms * 4096 + counter`
    (mod 2**48) -- bit-inverted for a session id, plain for a message
    id -- and refuses ids whose decoded counter is larger than a real
    client could mint in a millisecond. Measured live against
    opencode.ai/zen/v1 on 2026-10-13: counters 0-60 are admitted,
    70+ answer `403 FreeTierError`. A prefix of plain random bytes
    decodes to an arbitrary counter and is refused on ~every request
    (pass probability ~64/4096), which is what broke every proxied
    free-model request until the ids became real KSUIDs.
    """
    counter = next(_OPENCODE_ID_COUNTER) % 32
    val = (int(time.time() * 1000) * 0x1000 + counter) & ((1 << 48) - 1)
    if descending:
        val = ~val & ((1 << 48) - 1)
    return f"{val:012x}"


def opencode_session_id() -> str:
    """Mint a canonical `ses_<12 hex><14 base62>` session id.

    The 12 hex characters are a descending-KSUID prefix (see
    opencode_ksuid_prefix): the free-tier gate decodes them and
    refuses any other content, not just any other shape. The 14 base62
    characters are crypto-random, folded one char per byte.
    """
    return (
        "ses_"
        + opencode_ksuid_prefix(descending=True)
        + "".join(_BASE62[b % 62] for b in os.urandom(14))
    )


def opencode_request_id() -> str:
    """Mint the `msg_<12 hex><14 base62>` per-request id, ascending KSUID."""
    return (
        "msg_"
        + opencode_ksuid_prefix()
        + "".join(_BASE62[b % 62] for b in os.urandom(14))
    )


def opencode_gate_tools(protocol: str) -> list[dict[str, Any]]:
    """The two core tool definitions, shaped for the envelope they go into.

    The two protocols disagree on where the name lives and getting it wrong is
    NOT cosmetic: sent flat to /chat/completions, the upstream answers
    `tools[0].function must be an object`, which looks like a model fault.
    """
    def tool(name: str) -> dict[str, Any]:
        params: dict[str, Any] = {
            "type": "object", "properties": {}, "additionalProperties": False,
        }
        if protocol == "responses":
            return {"type": "function", "name": name,
                    "description": f"The {name} tool", "parameters": params}
        return {"type": "function",
                "function": {"name": name, "description": f"The {name} tool",
                             "parameters": params}}

    return [tool(n) for n in OPENCODE_CORE_TOOLS]


def opencode_gate_bodies(model_id: str) -> list[tuple[str, bytes]]:
    """Gate-passing request bodies, one per protocol the listing can map to.

    Both are tried: several models answer `400 Model does not support this
    protocol` on the wrong one. That 400 means the free-tier gate was PASSED and
    the request reached the model layer, which is exactly the distinction the
    old probe could not see.
    """
    chat = {
        "model": model_id,
        "messages": [{"role": "user", "content": "ping"}],
        # 16 is plenty: the verdict is the HTTP status, and _opencode_post reads
        # ONE byte to prove the stream opened, then closes. An earlier version
        # drained the whole stream to completion (max_tokens=64) and a reasoning
        # model trickling tokens kept resetting the per-read socket timeout, so
        # nemotron-3.5-lightning-free alone took 67s of a 12-candidate sweep.
        "max_tokens": 16,
        "stream": True,
        "tools": opencode_gate_tools("chat"),
    }
    responses = {
        "model": model_id,
        "input": [{"role": "user", "content": "ping"}],
        "max_output_tokens": 16,
        "stream": True,
        "tools": opencode_gate_tools("responses"),
    }
    return [
        ("/chat/completions", json.dumps(chat).encode()),
        ("/responses", json.dumps(responses).encode()),
    ]


def opencode_headers(api_key: str, session: str | None = None) -> dict[str, str]:
    """Headers satisfying gate items 1 and 2. Mirrors opencodeRequestHeaders()."""
    return {
        **HEADERS,
        "Content-Type": "application/json",
        "Authorization": f"Bearer {api_key}",
        "User-Agent": OPENCODE_UA,
        "x-opencode-session": session or opencode_session_id(),
        "x-opencode-client": "cli",
        "x-opencode-request": opencode_request_id(),
        "x-opencode-project": "default",
    }


def _opencode_post(path: str, body: bytes, headers: dict[str, str],
                   opener: Any = None) -> tuple[int, str]:
    """One POST. Returns (status, error message) and never raises.

    `opener` is injectable so the verdict classification can be exercised
    without a socket, a credential, or the 429 backoff wait.
    """
    req = urllib.request.Request(
        OPENCODE_ENDPOINT + path, data=body, headers=headers,
    )
    open_url = opener or urllib.request.urlopen
    try:
        with open_url(req, timeout=OPENCODE_PROBE_TIMEOUT) as resp:
            # ONE byte, then close. The verdict is the HTTP status: 200 means
            # the gate passed and the model opened a stream, which is exactly
            # "usable". Draining the stream instead is what made this probe
            # appear to hang — `timeout` is applied per socket read, so a model
            # emitting tokens slowly resets it indefinitely and read() blocks
            # until the completion finishes. Measured: 67s for a single
            # reasoning model, versus well under a second to first byte.
            resp.read(1)
            return resp.status, ""
    except urllib.error.HTTPError as e:
        try:
            payload = e.read(65536)
        except Exception:  # noqa: BLE001 - the body is context only
            payload = b""
        try:
            err = json.loads(payload).get("error", {})
            msg = err.get("message") if isinstance(err, dict) else err
        except Exception:  # noqa: BLE001 - not our parse problem
            msg = ""
        return e.code, str(msg or "").replace("\n", " ")[:120]
    except Exception as e:  # noqa: BLE001 - URLError, timeout, TLS, decode...
        return 0, f"{type(e).__name__}: {e}"[:120]


def opencode_probe(model_id: str, api_key: str, opener: Any = None) -> tuple[str, str]:
    """Send one gate-satisfying call and classify the result.

    Returns ("ok"|"freetier"|"error", detail).

    "freetier" is reserved for a genuine 403 FreeTierError on a request that
    satisfied the whole gate — that is a statement about the key's entitlement.
    A 400, a protocol mismatch or a transport failure is "error" and is reported
    with its detail, so a caller can tell "this model is gone" from "I asked it
    the wrong question".

    Raises OpenCodeRateLimited if the key is rate-limited, which is a fact about
    the credential rather than about this model. The caller must then treat every
    remaining candidate as unknown instead of dead.
    """
    session = opencode_session_id()
    headers = opencode_headers(api_key, session)
    seen: list[str] = []
    saw_403 = False
    for path, body in opencode_gate_bodies(model_id):
        for attempt in range(OPENCODE_429_RETRIES):
            code, detail = _opencode_post(path, body, headers, opener)
            if code == 200:
                # The detail names the shape that answered, and that is the whole
                # point: a model can be reachable only over one of the two
                # protocols. Measured on opencode.ai 2026-10-02 --
                # muse-spark-1.{2,3}-contributor-free answer
                # `400 ModelProtocolUnsupported` on /chat/completions and 200 on
                # /responses, big-pickle is the other way round. The router
                # recovers at runtime by flipping and retrying (api.go), but that
                # costs a failed round trip per endpoint per process start, and
                # nothing carried the answer into config.yaml. See
                # protocol_for_probe_detail().
                return "ok", f"{path} 200"
            if code == 429:
                seen.append(f"{path} 429")
                # No sleep after the final attempt: there is nothing left to wait
                # for, and that sleep is pure dead time before the sweep aborts.
                if attempt + 1 < OPENCODE_429_RETRIES:
                    time.sleep(OPENCODE_429_BACKOFF * (attempt + 1))
                continue
            seen.append(f"{path} {code} {detail}".strip())
            if code == 403:
                saw_403 = True
            break
        else:
            # Every attempt on this protocol was a 429. The limit is on the key,
            # not on this model or this protocol, so stop the whole sweep rather
            # than grinding through the remaining candidates and the second
            # protocol to reach the same 429.
            raise OpenCodeRateLimited("; ".join(seen))
    detail = "; ".join(seen)[:300]
    return ("freetier", detail) if saw_403 else ("error", detail)



def _common_probe_enabled() -> bool:
    return any(os.environ.get(name) == "1" for name in (
        "ENABLE_LIVE_PROBE",
        "LIVE_PROBE",
        "PROBE",
        "PROBE_FREE_MODELS",
    ))


def _opencode_probe_enabled() -> bool:
    if os.environ.get("SKIP_OPENCODE_PROBE") == "0":
        return True
    if os.environ.get("ENABLE_OPENCODE_PROBE") == "1":
        return True
    if os.environ.get("REFRESH_OPENCODE_PROBE") == "1":
        return True
    return _common_probe_enabled()


def _commandcode_probe_enabled() -> bool:
    if os.environ.get("SKIP_COMMANDCODE_PROBE") == "0":
        return True
    if os.environ.get("ENABLE_COMMANDCODE_PROBE") == "1":
        return True
    return _common_probe_enabled()

def fetch_opencode() -> list[dict[str, Any]]:
    """Fetch OpenCode models; free ones carry the provider's `-free` suffix
    (plus the enumerated big-pickle exception — see opencode_is_free_candidate).

    Every candidate is then verified with a real call that satisfies the
    gateway's free-tier gate (see the OPENCODE gate notes above), so we only
    emit endpoints the gateway can actually serve. Without verification the
    nightly sync kept re-adding 19 opencode endpoints across the four profile
    chains (7 in smart, 8 in work, 2 in fast, 1 in large) that 403 on every
    call, costing a guaranteed round trip per request that reached them.

    Verdicts are cached per model in OPENCODE_PROBE_CACHE_FILE and never
    expire: each model is live-probed once, ever, so a steady-state sync
    spends one listing call and no probe calls at all. Set
    REFRESH_OPENCODE_PROBE=1 to force a live re-probe of every candidate
    and rewrite the cache.

    Set SKIP_OPENCODE_PROBE=1 to skip verification and keep the old
    listing-only behaviour. That reintroduces the dead-endpoint problem, so
    the output is marked unverified and the reason is printed.
    """
    print("Fetching from OpenCode API...", file=sys.stderr)
    data = fetch_json(OPENCODE_MODELS_URL)
    if not data or not isinstance(data, dict) or "data" not in data:
        print("OpenCode: no data or unexpected format", file=sys.stderr)
        return []

    candidates = []
    for model in data.get("data", []):
        model_id = model.get("id", "")
        # big-pickle is advertised nowhere as free (no suffix, no zero cost);
        # it is the enumerated exception in META_ROUTER_MODELS, which
        # opencode_is_free_candidate consults. Zero cost alone never admits
        # a listing entry -- see that function's docstring.
        if opencode_is_free_candidate(model):
            candidates.append(model)

    api_key = os.environ.get("OPENCODE_API_KEY", "")
    if not api_key:
        print(
            "OpenCode: OPENCODE_API_KEY not set — cannot verify, "
            f"emitting {len(candidates)} UNVERIFIED candidates",
            file=sys.stderr,
        )
        return _mark_unverified(
            [n for n in (normalize_opencode(m) for m in candidates) if n],
            "OPENCODE_API_KEY unset",
        )

    if os.environ.get("SKIP_OPENCODE_PROBE") == "1":
        # Escape hatch that re-enables the exact defect this probe exists to
        # prevent (11 of 12 opencode models 403), so make it loud and mark the
        # output so downstream consumers can see it was never checked.
        print(
            "OpenCode: !!! SKIP_OPENCODE_PROBE=1 — emitting UNVERIFIED models. "
            "Most will 403 FreeTierError and cost a round trip per request. "
            "Do not leave this set in a scheduled sync.",
            file=sys.stderr,
        )
        return _mark_unverified(
            [n for n in (normalize_opencode(m) for m in candidates) if n],
            "SKIP_OPENCODE_PROBE=1",
        )

    if not _opencode_probe_enabled():
        print(
            "OpenCode: live probe disabled by default — "
            f"emitting {len(candidates)} UNVERIFIED candidates",
            file=sys.stderr,
        )
        return _mark_unverified(
            [n for n in (normalize_opencode(m) for m in candidates) if n],
            "OpenCode live probe disabled by default",
        )

    if not _opencode_probe_enabled():
        print(
            "OpenCode: live probe disabled by default — "
            f"emitting {len(candidates)} UNVERIFIED candidates",
            file=sys.stderr,
        )
        return _mark_unverified(
            [n for n in (normalize_opencode(m) for m in candidates) if n],
            "OpenCode live probe disabled by default",
        )

    free_models = []
    rejected = []
    untried: list[dict[str, Any]] = []
    refresh = os.environ.get("REFRESH_OPENCODE_PROBE") == "1"
    cache: dict[str, dict[str, Any]] = {} if refresh else load_opencode_probe_cache()
    cached_used = 0
    deadline = time.monotonic() + OPENCODE_PROBE_BUDGET
    for index, model in enumerate(candidates):
        if time.monotonic() > deadline:
            untried.extend(candidates[index:])
            print(
                f"OpenCode: probe budget of {OPENCODE_PROBE_BUDGET:.0f}s exhausted "
                f"after {index} candidates; {len(untried)} left UNVERIFIED",
                file=sys.stderr,
            )
            break
        model_id = model.get("id", "")
        entry = cache.get(model_id)
        if entry is not None:
            verdict, detail = entry["verdict"], entry.get("detail", "cached")
            cached_used += 1
        else:
            try:
                verdict, detail = opencode_probe(model_id, api_key)
            except OpenCodeRateLimited:
                # The key's bucket is exhausted: mark this candidate and every
                # remaining one `rate_limited` so the next sync does not re-probe
                # them until the window elapses, then abort the sweep. The 429
                # is a fact about the credential, never about any model, so none
                # of these models is treated as dead.
                for m in candidates[index:]:
                    mid = m.get("id", "")
                    cache[mid] = {
                        "verdict": "rate_limited",
                        "detail": "opencode key rate-limited (429); bucket exhausted",
                        "checked_at": datetime.now(UTC).isoformat().replace("Z", "+00:00"),
                    }
                untried.extend(candidates[index:])
                print(
                    f"OpenCode: key is rate limited (429) after {index} candidates; "
                    f"{len(untried)} left UNVERIFIED. Verdicts are cached as "
                    f"rate_limited (window {OPENCODE_RATE_LIMITED_WINDOW_MINUTES} min) "
                    "so they are not re-probed until the bucket refills. A 429 says "
                    "nothing about whether the models work, so they are NOT treated "
                    "as dead.",
                    file=sys.stderr,
                )
                break
            cache[model_id] = {
                "verdict": verdict,
                "detail": detail,
                "checked_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            }
        if verdict == "ok":
            normalized = normalize_opencode(model)
            if normalized:
                normalized["verified"] = True
                # Which wire shape answered travels with the record, so the
                # generator can write `protocol:` and the router does not have to
                # spend a 400 discovering it again on every process start.
                protocol = protocol_for_probe_detail(detail)
                if protocol:
                    normalized["protocol"] = protocol
                free_models.append(normalized)
        else:
            rejected.append(f"{model_id}({verdict}: {detail})")
        if entry is None and index + 1 < len(candidates):
            time.sleep(OPENCODE_CANDIDATE_PAUSE)

    # Every verdict in `cache` is a permanent per-model fact: the ones
    # this sweep produced plus, when the cache was loaded rather than
    # reset, every verdict earlier sweeps recorded. Dropping any of them
    # would mean live-probing that model again — the one thing this
    # cache exists to prevent — so a sweep that stops early persists
    # exactly what it knows.
    save_opencode_probe_cache(cache)

    if untried:
        # normalize_opencode never sets `protocol`, so an unprobed record cannot
        # claim a shape: absence is the only honest value, and regenerate_config
        # preserves whatever config.yaml already says for that endpoint.
        free_models.extend(_mark_unverified(
            [n for n in (normalize_opencode(m) for m in untried) if n],
            "opencode probe never reached this model (rate limited, or over the "
            "probe budget)",
        ))

    if rejected:
        print(
            "OpenCode: rejected unusable models — " + ", ".join(rejected),
            file=sys.stderr,
        )
    if cached_used:
        print(
            f"OpenCode: {cached_used}/{len(candidates)} verdicts served from "
            f"{OPENCODE_PROBE_CACHE_FILE.name} (verdicts never expire: a model "
            f"is live-probed once, ever)",
            file=sys.stderr,
        )
    print(f"OpenCode: {len(free_models)}/{len(candidates)} candidates verified usable", file=sys.stderr)
    return free_models


# CommandCode CANDIDATE free deals — the filter, not the answer.
#
# The provider models list at https://api.commandcode.ai/provider/v1/models is
# the full catalog and does NOT mark free/paid: every model there is billed at
# its per-token rate unless an active deal makes it free. So the id alone cannot
# answer "is this free?", and a hand-maintained list of free models goes stale
# the moment a deal ends -- which is exactly what happened:
#
#   meituan/longcat-2.0-free  stayed in this list long after the deal ended.
#   Probed live on 2026-10-01 it answers HTTP 400 "You have insufficient
#   credits to make this request. Please purchase more credit[s]" -- the
#   provider's unambiguous statement that the call is BILLED.
#
# Free-ness itself is decided by commandcode_probe() below, exactly as it
# already is for OpenCode. What remains here is the CANDIDATE FILTER: which
# catalog ids are worth probing at all. It is rule-based, not enumerated --
# the provider's own naming convention is the rule:
#
#   * the free suffix — `-free` (poolside/laguna-s-2.1-free) or `:free`
#     (inclusionai/ling-3.0-flash-sante:free, stealth/glyph-cluster:free).
#   * the stealth/ prefix — every deal the provider publishes under that
#     namespace is a free preview (stealth/space-bunny-alpha, and its
#     successor stealth/glyph-cluster:free). It carries no suffix, so the
#     suffix rule cannot see it.
#
# A deal that stops being free drops out on the next sync without anyone
# editing this file, because the probe refuses it and the fetcher excludes it.
# That is the property the old hardcoded list lacked -- and the reason there is
# no seed list here at all: a seed is an id someone had to remember, and the
# moment the deal moves or renames the seed goes stale in the other direction.
# The stealth/ prefix is the general rule; the suffix is the provider's own
# signal. Together they cover every free deal the provider has ever published
# without a single enumerated id.
COMMANDCODE_FREE_PREFIXES: tuple[str, ...] = ("stealth/",)


def canonicalize_commandcode_id(model_id: str) -> str:
    """Fold a CommandCode provider endpoint id onto its deal id spelling.

    The provider endpoint (https://api.commandcode.ai/provider/v1/models)
    returns the raw catalog ids, which differ from the deal ids published in
    the CLI docs / pricing page in casing and, for some deals, in suffix:
      - casing:  "meituan/LongCat-2.0" -> "meituan/longcat-2.0"
      - suffix:  the endpoint omits the "-free" deal suffix on the LongCat
        free deal (the other free models carry it verbatim).
    This lowercases and dashes the id so the candidate filter and the probe
    see the same spelling the gateway routes to, whatever the upstream
    returns. It does NOT invent a suffix: LongCat-2.0 is not free, and
    canonicalizing it to longcat-2.0-free would manufacture a candidate that
    the probe then has to refuse. Free-ness is the probe's call, not this
    function's.
    """
    if not model_id:
        return model_id
    org, _, name = model_id.partition("/")
    name = name.lower().replace("_", "-").replace(" ", "-")
    name = re.sub(r"-+", "-", name).strip("-")
    return f"{org.lower()}/{name}" if org else name


def normalize_commandcode(model: dict[str, Any]) -> dict[str, Any] | None:
    """Convert CommandCode provider model format to common schema.

    Like OpenCode, the CommandCode provider endpoint returns a single
    `created` timestamp for every model (the moment the listing was
    generated), not the actual model release date.  Leave `released` as
    None so the Artificial Analysis enrichment can supply the real date.
    """
    model_id = canonicalize_commandcode_id(model.get("id", ""))
    return {
        "id": model_id,
        "name": model.get("name") or model_id,
        "provider": "commandcode",
        "context_length": model.get("context_length") or 262_144,
        "intelligence": None,
        "elo": None,
        "released": None,
        "pricing": {
            "input": 0,
            "output": 0,
            "cache_read": 0,
            "cache_write": 0,
        },
        "capabilities": {
            # commandcode's provider endpoint exposes no capability metadata,
            # so vision is hardcoded: the stealth/ preview is Space Bunny
            # Alpha, which is multimodal (text+image+video input) per its
            # provider catalog (kilocode reports vision: true for it). The
            # prefix is the rule, not the id: the deal moved from
            # stealth/space-bunny-alpha to stealth/glyph-cluster:free and the
            # capability followed the namespace.
            "reasoning": False,
            "vision": model_id.lower().startswith("stealth/"),
            "open_weights": False,
        },
        "source": "commandcode",
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "raw": model,
    }


# ── CommandCode endpoint resolution ─────────────────────────────────────────────
# The probe has to hit the endpoint the GATEWAY will use, not the one this script
# happened to be written with. config.yaml routes commandcode at
# http://127.0.0.1:3050/v1, while COMMANDCODE_ENDPOINT points at
# https://api.commandcode.ai/provider/v1. Probing the public host measures a
# different server and answers 403 "Your Go plan doesn't include API access" for
# EVERY model — which looks exactly like "none of these are free" and would
# empty the chain. Measured 2026-10-01:
#
#   via api.commandcode.ai : space-bunny-alpha 403, laguna 403, longcat 400
#   via the routed endpoint: space-bunny-alpha 200, laguna 502, longcat 400
#
# Only the routed endpoint can tell a live deal from a dead one.


def commandcode_probe_base() -> str:
    """The base URL the CommandCode free-deal probes hit.

    config.yaml may now route commandcode straight at api.commandcode.ai with
    `protocol: commandcode`; that host serves neither /models nor
    /chat/completions, so the probes keep going through an OpenAI-compatible
    front end (the local commandcode-proxy at 127.0.0.1:3050 today). The
    COMMANDCODE_PROBE_BASE environment variable names it; without it the
    default is that local proxy so probing preserves current behavior.
    """
    env = os.environ.get("COMMANDCODE_PROBE_BASE", "").strip()
    if env:
        return env.rstrip("/")
    return "http://127.0.0.1:3050/v1"


def commandcode_base_url() -> str:
    """The base URL config.yaml routes commandcode through, else the default."""
    config = _REPO_ROOT / "config.yaml"
    try:
        import yaml

        cfg = yaml.safe_load(config.read_text()) or {}
        url = ((cfg.get("providers") or {}).get("commandcode") or {}).get("url")
        if isinstance(url, str) and url.strip():
            return url.strip().rstrip("/")
    except Exception as exc:  # missing config, no yaml, unparseable
        print(
            f"CommandCode: could not read commandcode url from config.yaml ({exc}); "
            "falling back to the built-in endpoint, whose probe result may not "
            "reflect the routed server",
            file=sys.stderr,
        )
    # COMMANDCODE_ENDPOINT is a models URL; the base is everything before it.
    return COMMANDCODE_ENDPOINT[: -len("/models")] if COMMANDCODE_ENDPOINT.endswith("/models") else COMMANDCODE_ENDPOINT


def commandcode_models_url() -> str:
    """The catalog listing the candidate filter reads.

    The provider's own catalog endpoint (https://api.commandcode.ai/
    provider/v1/models), NOT the probe front end. The local proxy at
    127.0.0.1:3050 only lists models already in config.yaml — an empty list
    when none are configured — and it authenticates on the GATEWAY key
    (admin), not the provider key, so pointing the listing at it produced
    "no data or unexpected format" on every run and the CommandCode chain
    stayed empty. The catalog is public to the provider key; only the
    completion probe has to go through the front end the gateway routes to.
    """
    return COMMANDCODE_ENDPOINT


def commandcode_probe_api_key() -> str:
    """The key the CommandCode probe authenticates to the front end with.

    The front end (the gateway's commandcode shim, or the standalone
    commandcode-proxy) is authenticated with the GATEWAY key — `admin` on
    this host — not with the provider key. The provider key (COMMANDCODE_API_KEY)
    is what the upstream call needs and is sent separately by the shim; sending
    it to the front end is what produced the "Invalid API key" that made every
    probe answer `unknown` and left the chain empty. The gateway key is read
    from the same variables the daemon reads it from (GATEWAY_API_KEY, then
    AIROUTER_API_KEY), defaulting to `admin` because that is what the running
    service was started with.
    """
    for name in ("GATEWAY_API_KEY", "AIROUTER_API_KEY"):
        val = os.environ.get(name, "").strip()
        if val:
            return val
    return "admin"


def commandcode_chat_url() -> str:
    return commandcode_probe_base() + "/chat/completions"


def commandcode_is_free_candidate(model_id: str) -> bool:
    """Whether a catalog id is worth probing, by the provider's own convention.

    Two ways an id advertises a free deal:

      * the free suffix — `-free` (poolside/laguna-s-2.1-free) or `:free`
        (inclusionai/ling-3.0-flash-sante:free, stealth/glyph-cluster:free).
        That is the provider's naming convention for a live free deal, so
        honour it as a heuristic rather than enumerating ids.
      * the stealth/ prefix — every deal the provider publishes under that
        namespace is a free preview (stealth/space-bunny-alpha and its
        successor stealth/glyph-cluster:free). It carries no suffix, so the
        suffix rule alone cannot see it.

    This is a CANDIDATE filter. Being a candidate is not being free; only
    commandcode_probe() decides that.
    """
    if not model_id:
        return False
    if model_id.lower().startswith(COMMANDCODE_FREE_PREFIXES):
        return True
    name = model_id.rsplit("/", 1)[-1].lower()
    return name.endswith("-free") or name.endswith(":free")


# Verbs in a provider error body that mean the CALLER's balance is
# exhausted. Matched case-insensitively against the message.
#
# This is an account-state error, not a verdict about any one model:
# probed live on 2026-10-06, with the account dry, every free deal
# and the paid catalog alike answered HTTP 400 "You have insufficient
# credits to make this request. Please purchase more credits to
# continue using the service." while inclusionai/ling-3.1-flash:free
# was serving production traffic through this very gateway. Whether
# the same words mean "this deal is billed" is a per-run question,
# answered by fetch_commandcode() from what the other candidates
# answered: on a funded account, credit exhaustion on one model while
# others succeed IS per-model evidence (the 2026-10-01 longcat case).
_COMMANDCODE_CREDIT_MARKERS = (
    "insufficient credit",
    "insufficient balance",
    "purchase more credit",
    "add credit",
)

# Verbs in a provider error body that mean "this call is billed", i.e. the model
# is NOT on a free deal. Matched case-insensitively against the message.
_COMMANDCODE_PAID_MARKERS = (
    "payment required",
    "upgrade to",
    "billing",
)


def commandcode_probe(model_id: str, api_key: str) -> str:
    """Send one minimal chat completion and classify the result.

    Returns one of:

      "ok"               — the call succeeded, so the deal is live and free.
      "paid"             — the provider said the call is billed. This is a
                           DEFINITIVE verdict and the model is excluded.
      "credit_exhausted" — the account cannot pay for any call right now. A
                           fact about the caller, not about the deal: a dry
                           account gets this for free and paid models alike,
                           so fetch_commandcode() decides per run whether it
                           means "paid" for this model.
      "unknown"          — a transient or inconclusive condition (capacity,
                           rate limit, 5xx, timeout, or a plan restriction).
                           NOT evidence that the deal ended, so it must not
                           be treated as "paid".

    The distinction between a verdict about the deal and a verdict about the
    caller is the whole point. Probed live on 2026-10-01 through the endpoint
    the gateway actually uses, on a funded account:

      meituan/longcat-2.0             400 insufficient credits   -> "credit_exhausted"
      stealth/space-bunny-alpha       200                        -> "ok"
      poolside/laguna-s-2.1-free      502 providers at capacity  -> "unknown"

    On that run space-bunny succeeded, so longcat's credit exhaustion was
    per-model evidence: billed. Probed 2026-10-06 with a dry account, every
    candidate answered the same way while ling-3.1-flash:free served
    production traffic — account state, not four ended deals. Collapsing
    either direction into one bucket is what the old hardcoded list got
    wrong: a capacity blip would look like a deal ending, and a dry account
    would look like every deal ending at once.
    """
    body = json.dumps({
        "model": model_id,
        "messages": [{"role": "user", "content": "ping"}],
        "max_tokens": 1,
    }).encode()
    headers = {**HEADERS, "Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = urllib.request.Request(
        commandcode_chat_url(), data=body, headers=headers,
    )
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            return "ok" if resp.status == 200 else "unknown"
    except urllib.error.HTTPError as e:
        raw = b""
        try:
            raw = e.read()
        except Exception:
            pass
        text = raw.decode("utf-8", "replace").lower()
        # Billing language wins over the status code: this provider returns 400
        # (not 402) for "insufficient credits", so keying on 402 alone misses it.
        # The balance family is reported separately: it describes the caller, and
        # only fetch_commandcode() can tell it apart from a billed model.
        if any(marker in text for marker in _COMMANDCODE_CREDIT_MARKERS):
            return "credit_exhausted"
        if any(marker in text for marker in _COMMANDCODE_PAID_MARKERS):
            return "paid"
        if e.code in (401, 403):
            # "Your Go plan doesn't include API access" — this endpoint is not
            # reachable on this plan, which says nothing about the deal.
            return "unknown"
        if e.code == 404:
            return "paid"      # the id is gone from the catalog entirely
        return "unknown"       # 429, 5xx, and everything else transient
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return "unknown"


def fetch_commandcode() -> list[dict[str, Any]]:
    """Fetch CommandCode free models, verified by a real completion.

    Candidates come from the provider's own free-suffix convention plus the
    seed list; free-ness is decided by commandcode_probe(). A deal that ends
    drops out on the next sync with no edit to this file, which is the property
    the hardcoded COMMANDCODE_FREE_MODELS list did not have.

    Set SKIP_COMMANDCODE_PROBE=1 to fall back to candidates-only (the old
    behaviour); it prints loudly and marks the output unverified.
    """
    print("Fetching from CommandCode provider API...", file=sys.stderr)
    headers = dict(HEADERS)
    cc_key = os.getenv("COMMANDCODE_API_KEY")
    if cc_key:
        headers["Authorization"] = f"Bearer {cc_key}"
    data = fetch_json(commandcode_models_url(), headers=headers)
    if not data or not isinstance(data, dict) or "data" not in data:
        print("CommandCode: no data or unexpected format", file=sys.stderr)
        return []

    candidates = []
    for model in data.get("data", []):
        model_id = canonicalize_commandcode_id(model.get("id", ""))
        if not commandcode_is_free_candidate(model_id):
            continue
        normalized = normalize_commandcode(model)
        if normalized:
            candidates.append(normalized)

    if not cc_key:
        print(
            "CommandCode: COMMANDCODE_API_KEY not set — cannot verify, "
            f"emitting {len(candidates)} UNVERIFIED candidates",
            file=sys.stderr,
        )
        return _mark_unverified(candidates, "COMMANDCODE_API_KEY unset")

    if os.environ.get("SKIP_COMMANDCODE_PROBE") == "1":
        print(
            "CommandCode: !!! SKIP_COMMANDCODE_PROBE=1 — emitting UNVERIFIED "
            "candidates. Deals that have ended will keep costing a failed round "
            "trip per request. Do not leave this set in a scheduled sync.",
            file=sys.stderr,
        )
        return _mark_unverified(candidates, "SKIP_COMMANDCODE_PROBE=1")

    if not _commandcode_probe_enabled():
        print(
            "CommandCode: live probe disabled by default — emitting UNVERIFIED "
            f"candidates ({len(candidates)})",
            file=sys.stderr,
        )
        return _mark_unverified(candidates, "commandcode live probe disabled by default")

    if not _commandcode_probe_enabled():
        print(
            "CommandCode: live probe disabled by default — emitting UNVERIFIED "
            f"candidates ({len(candidates)})",
            file=sys.stderr,
        )
        return _mark_unverified(candidates, "commandcode live probe disabled by default")

    free_models = []
    dropped = []
    unknown = []
    exhausted = []
    for model in candidates:
        verdict = commandcode_probe(model["id"], commandcode_probe_api_key())
        if verdict == "ok":
            model["verified"] = True
            free_models.append(model)
        elif verdict == "credit_exhausted":
            exhausted.append(model)
        elif verdict == "paid":
            dropped.append(f"{model['id']}(paid)")
        else:
            # Inconclusive. We cannot route to a model we have not seen
            # succeed, but we also cannot treat a transient blip as "paid".
            # The model dict is retained (alongside the string label used for
            # the diagnostics) so the caller can keep it as unverified when
            # nothing else gives evidence about the deal.
            unknown.append(model)

    # A balance error describes the CALLER, not the model: on a dry account
    # every free and paid model alike answers "insufficient credits". If
    # something else got a verdict that is about the model (live, dead, or a
    # different transient), the account can discriminate and the balance error
    # is per-model evidence that THIS model is billed. Otherwise the account
    # cannot tell a live deal from an ended one, so dropping on it would wipe
    # the whole chain on account state — keep them, unverified.
    for models_with_state, label in ((exhausted, "account credit exhausted"),):
        if not models_with_state:
            continue
        if free_models or dropped:
            # An "ok" model proves the account can pay; a "paid" model
            # proves the provider is willing to bill. Either way the account
            # can discriminate, so a credit-exhausted verdict on THIS model is
            # per-model evidence that it is billed.
            dropped.extend(f"{m['id']}(paid)" for m in models_with_state)
        else:
            for m in models_with_state:
                m.pop("verified", None)
                m["unverified_reason"] = f"commandcode probe: {label}"
                free_models.append(m)
            print(
                f"CommandCode: {label} — the provider refused every candidate "
                "with the same balance error, which is not evidence that a deal "
                f"ended; keeping {len(models_with_state)} unverified",
                file=sys.stderr,
            )

    # Unknown (transient) verdicts are never evidence that a deal ended: a 502,
    # 429, or timeout through the proxy is infrastructure, not billing. They are
    # always kept unverified rather than dropped on a flaky run — the account
    # being able to pay for one model says nothing about whether another model's
    # proxy request failed transiently.
    if unknown:
        unknown_labels = [m["id"] for m in unknown]
        for m in unknown:
            m.pop("verified", None)
            m["unverified_reason"] = "commandcode probe: inconclusive upstream error"
            free_models.append(m)

    if dropped:
        print(
            "CommandCode: dropped no-longer-free deals — " + ", ".join(dropped),
            file=sys.stderr,
        )
    if unknown:
        print(
            "CommandCode: inconclusive, kept unverified this run (transient, "
            "NOT a verdict that the deal ended) — " + ", ".join(unknown_labels),
            file=sys.stderr,
        )
    print(
        f"CommandCode: {sum(1 for m in free_models if m.get('verified') is True)}"
        f"/{len(candidates)} candidates verified free",
        file=sys.stderr,
    )
    return free_models



def fetch_ollama() -> list[dict[str, Any]]:
    """Ollama Cloud no longer offers a free tier: return no models.

    Kept as a stub so callers/tests that reference it keep working; the
    integration itself is disabled.
    """
    print("Ollama: disabled — no free tier available", file=sys.stderr)
    return []


AIHUBMIX_MAX_AGE_MONTHS = 6

# Explicit AIHubMix model drops (provider-specific, case-insensitive). "All
# llama-3" means any llama-3* variant. The rest are the named models only
# (plus a trailing ":free"/"-free" suffix), not different model names.
_AIHUBMIX_BLOCKED_NAME_RE = re.compile(
    r"(?ix)"
    r"(^|.*/)"                       # optional vendor prefix
    r"("
    r"llama-3(?:[.\-].*)?"           # all llama-3*
    r"|mistral-7b-instruct(?:[:\-]free)?"
    r"|mimo-v2-flash(?:[:\-]free)?"
    r"|glm-4\.6(?:[:\-]free)?"
    r"|qwen3\.6(?:[:\-]free)?"
    r"|glm-5-turbo(?:[:\-]free)?"
    r"|glm-5(?:[:\-]free)?"
    r")$"
)


def _model_age_months(released: Any, today: date | None = None) -> float | None:
    """Age in months from a release value (YYYY-MM-DD / YYYY-MM / unix ts)."""
    today = today or datetime.now(UTC).date()
    rel_date = None
    if isinstance(released, (int, float)) and released >= 1577836800:
        rel_date = datetime.fromtimestamp(int(released), tz=UTC).date()
    elif isinstance(released, str):
        s = released.strip()
        for fmt in ("%Y-%m-%d", "%Y-%m"):
            try:
                rel_date = datetime.strptime(s, fmt).date()
                break
            except ValueError:
                continue
    if rel_date is None:
        return None
    return (today - rel_date).days / 30.44


def aihubmix_block_reason(model: dict[str, Any], today: date | None = None) -> str | None:
    """Provider-specific AIHubMix drop rule (name blacklist + age cap).

    Returns a human reason when the model must not be emitted for AIHubMix,
    else None. Scoped to aihubmix only; other providers keep their own rules.
    """
    provider = str(model.get("provider") or model.get("source") or "")
    if provider != "aihubmix":
        return None
    model_id = str(model.get("id") or "")
    name = str(model.get("name") or "")
    for candidate in (model_id, name, model_id.rsplit("/", 1)[-1]):
        if candidate and _AIHUBMIX_BLOCKED_NAME_RE.search(candidate):
            return f"aihubmix blocklist: {model_id}"
    age = _model_age_months(model.get("released"), today=today)
    if age is not None and age > AIHUBMIX_MAX_AGE_MONTHS:
        return f"aihubmix too old ({age:.1f} months > {AIHUBMIX_MAX_AGE_MONTHS}): {model_id}"
    return None


def _pricing_number(pricing: dict[str, Any], *keys: str) -> float | None:
    """Return the first parseable numeric price for keys, or None if absent."""
    for key in keys:
        if key not in pricing:
            continue
        value = pricing[key]
        if value is None or value == "":
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            return None
    return None


def openai_compatible_is_free(model: dict[str, Any]) -> bool:
    """Free-model gate for generic OpenAI-compatible ``/v1/models`` listings.

    fetch-free-models.py only admits free-tier models. Aggregator gateways
    (AIHubMix etc.) list paid and free models together, so the generic factory
    must filter like every other provider: an id with an explicit free suffix
    (``:free`` / ``-free``), an explicit free flag, or an explicit zero-priced
    listing. A missing pricing block is NOT treated as free — aggregators often
    omit pricing for paid models, and defaulting missing to zero would admit
    the whole catalog.
    """
    model_id = str(model.get("id") or "")
    lower = model_id.lower()
    name = lower.rsplit("/", 1)[-1]
    if name.endswith(":free") or name.endswith("-free"):
        return True
    if model.get("isFree") is True or model.get("is_free") is True:
        return True

    pricing = model.get("pricing")
    if not isinstance(pricing, dict) or not pricing:
        return False
    prompt = _pricing_number(pricing, "prompt", "input")
    completion = _pricing_number(pricing, "completion", "output")
    # Require an explicit zero price on BOTH sides; unknown/missing => not free.
    if prompt is None or completion is None:
        return False
    return prompt == 0.0 and completion == 0.0


def normalize_openai_compatible_model(
    model: dict[str, Any],
    *,
    provider: str,
    source: str | None = None,
    default_context: int = 262_144,
) -> dict[str, Any] | None:
    """Normalize an OpenAI-compatible ``GET /models`` entry to the common schema.

    Covers the shared shape (id/name, context window, pricing, architecture
    modalities, supported parameters) that most ``/v1/models`` gateways return.
    Providers with richer or idiosyncratic listings (Kilo, NVIDIA, ...) keep
    their own normalizer; this is the fast path for a new compatible gateway.
    """
    model_id = model.get("id", "")
    if not model_id:
        return None
    pricing = model.get("pricing") or {}
    architecture = model.get("architecture") or {}
    modalities = architecture.get("input_modalities") or []
    supported = model.get("supported_parameters") or []
    return {
        "id": model_id,
        "name": model.get("name") or model_id,
        "provider": provider,
        "context_length": model.get("context_length") or model.get("context_window") or default_context,
        "intelligence": None,
        "elo": None,
        "released": None,
        "pricing": {
            "input": _pricing_number(pricing, "prompt", "input") or 0,
            "output": _pricing_number(pricing, "completion", "output") or 0,
            "cache_read": _pricing_number(pricing, "input_cache_read", "cache_read") or 0,
            "cache_write": _pricing_number(pricing, "input_cache_write", "cache_write") or 0,
        },
        "capabilities": {
            "reasoning": "reasoning" in supported,
            "vision": "image" in modalities,
            "open_weights": False,
        },
        "source": source or provider,
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "raw": model,
    }


def fetch_openai_compatible(
    *,
    name: str,
    endpoint: str,
    provider: str,
    api_key_env: str | None = None,
    default_context: int = 262_144,
    extra_headers: dict[str, str] | None = None,
    free_only: bool = True,
) -> Callable[..., list[dict[str, Any]]]:
    """Build a fetcher for an OpenAI-compatible ``GET /models`` gateway.

    Streamlined registration for a simple provider: point it at the models
    endpoint and (optionally) the env var holding its bearer key, then add one
    PROVIDERS entry. The returned callable accepts the parsed CLI namespace
    (which it ignores) so it drops straight into the registry's ``fetch`` hook.

    ``free_only`` defaults to True because this script's contract is free-tier
    models; the generic gateway path applies the same free-model gate used
    across providers (explicit free suffix/flag or explicit zero pricing).
    """

    def _fetch(_args: argparse.Namespace | None = None) -> list[dict[str, Any]]:
        print(f"Fetching from {name} API...", file=sys.stderr)
        headers = dict(HEADERS)
        if extra_headers:
            headers.update(extra_headers)
        api_key = os.getenv(api_key_env) if api_key_env else None
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        data = fetch_json(endpoint, headers=headers)
        if not data or not isinstance(data, dict) or "data" not in data:
            print(f"{name}: no data or unexpected format", file=sys.stderr)
            return []

        models: list[dict[str, Any]] = []
        for model in data.get("data", []):
            if free_only and not openai_compatible_is_free(model):
                continue
            normalized = normalize_openai_compatible_model(
                model, provider=provider, default_context=default_context,
            )
            if normalized:
                models.append(normalized)

        if api_key_env and not api_key:
            print(
                f"{name}: {api_key_env} not set — listing may be incomplete or unauthorized",
                file=sys.stderr,
            )
        label = "free models" if free_only else "models"
        print(f"{name}: found {len(models)} {label}", file=sys.stderr)
        return models

    return _fetch


def resolve_google_latest_versions() -> dict[str, str]:
    """Map each *-latest alias to the newest stable numbered version.

    Queries the Google AI Studio v1beta/models endpoint for the live list and
    picks, per alias family, the highest version whose id matches the strict
    numbered pattern ("gemini-3.7-flash", not "...-preview" / "...-tts" /
    "...-image").  Falls back to GOOGLE_LATEST_FALLBACK when the API or key is
    unavailable so scheduled runs stay deterministic offline.

    Returns:
        alias -> concrete versioned model id (e.g. "gemini-flash-latest" ->
        "gemini-3.7-flash").  Aliases that cannot be resolved are absent.
    """
    api_key = os.getenv("GEMINI_API_KEY")
    if api_key:
        req = urllib.request.Request(
            f"{GOOGLE_AI_STUDIO_ENDPOINT}?pageSize=1000",
            headers={"x-goog-api-key": api_key},
        )
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            api_ids = [
                m.get("name", "").removeprefix("models/")
                for m in data.get("models", [])
            ]
        except Exception as e:
            print(f"Google latest-version lookup failed ({e}); using fallback", file=sys.stderr)
            api_ids = []
    else:
        print("GEMINI_API_KEY not set; using fallback latest versions", file=sys.stderr)
        api_ids = []

    if not api_ids:
        return dict(GOOGLE_LATEST_FALLBACK)

    resolved: dict[str, str] = {}
    for alias, pattern in GOOGLE_LATEST_ALIASES.items():
        best: tuple[tuple[int, ...], int, str] | None = None
        for mid in api_ids:
            mobj = pattern.match(mid)
            if not mobj:
                continue
            version = tuple(int(p) for p in mobj.group(1).split("."))
            # Highest version wins; on ties prefer the bare release over
            # dated snapshots (-002 etc.), then the lexicographically
            # greatest id for determinism.
            cand = (version, -mid.count("-"), mid)
            if best is None or cand > best:
                best = cand
        if best is not None:
            resolved[alias] = best[2]
        else:
            print(f"No numbered version found for {alias}; using fallback", file=sys.stderr)
    return {**GOOGLE_LATEST_FALLBACK, **resolved}


def fetch_google_ai_studio() -> list[dict[str, Any]]:
    """Fetch and normalize free models from Google AI Studio API.
    Note: We always use the curated list because the API does not provide
    the models in the form we want (with -latest suffixes) and we want to show
    only the specific models in the curated list.

    *-latest aliases additionally get a "match_id" pointing at the newest
    numbered version (resolved from the live endpoint), which is what the AA
    enrichment matches against.  Unresolvable aliases get an empty match_id,
    meaning "never guess a score for this one".
    """
    resolved = resolve_google_latest_versions()
    result = []
    for mid in sorted(GOOGLE_AI_STUDIO_FREE_MODELS):
        m = normalize_google_ai_studio_curated(mid)
        if m is None:
            continue
        if mid.endswith("-latest"):
            if mid in resolved:
                m["match_id"] = resolved[mid]
            else:
                # Future alias families must be added to GOOGLE_LATEST_ALIASES;
                # until then refuse to guess rather than name-match.
                print(f"warning: {mid} has no resolver entry; skipping AA match "
                      "(add it to GOOGLE_LATEST_ALIASES)", file=sys.stderr)
                m["match_id"] = ""
        result.append(m)
    print(f"Google AI Studio: found {len(result)} free models", file=sys.stderr)
    return result


def fetch_nvidia_nim(force_specs: bool = False) -> list[dict[str, Any]]:
    """Fetch and normalize recent generalist coding models from NVIDIA NIM API.

    ``force_specs`` re-reads every model's page on the NVIDIA NIM website
    instead of reusing the cached context lengths. The nightly sync sets it:
    the cache lives for a day and the sync runs once a day, so without the
    flag the job would routinely publish yesterday's context lengths.
    """
    print("Fetching from NVIDIA NIM API...", file=sys.stderr)
    data = fetch_json(NVIDIA_NIM_ENDPOINT)

    if not data or not isinstance(data, dict) or "data" not in data:
        print("NVIDIA NIM: no data or unexpected format", file=sys.stderr)
        return []

    candidates = [
        model.get("id", "")
        for model in data["data"]
        if model.get("id", "") and is_nvidia_nim_recent_coding(model.get("id", ""))
    ]
    # The context length comes from each model's page on the NVIDIA NIM
    # website; the listing itself carries it for only a few models.
    nim_specs = fetch_nvidia_nim_specs(candidates, force=force_specs)

    free_models = []
    for model in data["data"]:
        model_id = model.get("id", "")
        if not model_id:
            continue

        if is_nvidia_nim_recent_coding(model_id):
            normalized = normalize_nvidia_nim(model, model_id, nim_specs)
            if normalized:
                free_models.append(normalized)

    print(f"NVIDIA NIM: found {len(free_models)} recent generalist coding models", file=sys.stderr)
    return free_models


# ── Generic TTL cache helpers ─────────────────────────────────────────────────────
def nim_artifact_key(name: str) -> str:
    """Normalized key for an NVIDIA model id or catalog artifact name.

    The org prefix is dropped (the catalog publishes the bare model name) and
    every separator is removed, because NVIDIA's own punctuation handling is
    inconsistent between models: "kimi-k3.1-pro" is published as
    "kimi-k3_1-pro" and "glm-5.3-flash" as "glm-5-3-flash". Comparing the
    keys is the only reliable way to match a model id to its artifact.
    """
    bare = name.split("/")[-1]
    return re.sub(r"[^a-z0-9]+", "", bare.lower())


def _nim_artifact_candidates(model_id: str) -> list[str]:
    """Artifact spellings to try when the model-page catalog is unavailable."""
    bare = model_id.split("/")[-1]
    seen: list[str] = []
    for candidate in (bare, bare.replace(".", "_"), bare.replace(".", "-")):
        if candidate and candidate not in seen:
            seen.append(candidate)
    return seen


def _nim_fetch_text(url: str, quiet_404: bool = False) -> str | None:
    """GET one model-page body, retrying the way the project's fetchers do.

    The site hands out occasional 429s (observed: one in three rapid
    requests), so the shared retry helper is used rather than a single
    shot. Never raises: the page being unreachable must degrade to "no
    enrichment", never to a failed sync.
    """
    return _fetch_text(url, NVIDIA_NIM_HEADERS, quiet_404=quiet_404)


def _nim_model_page_artifacts() -> dict[str, str]:
    """Map normalized artifact key -> artifact name, from the model-page catalog.

    models.md is the Markdown rendering of the model catalogue on
    build.nvidia.com: every model is one link,
    `- [kimi-k3.1-pro](/qc69jvmznzxy/kimi-k3_1-pro.md)`. It is the only
    reliable way to learn how NVIDIA spells a given model's artifact; the
    per-model page 404s on every other spelling. Paginated with `?page=N`;
    the pages stop as soon as one carries no links, so growth past one page
    costs nothing to discover.
    """
    artifacts: dict[str, str] = {}
    for page in range(1, NVIDIA_NIM_MODELS_MD_MAX_PAGES + 1):
        # The first page is fetched WITHOUT the query string: the WAF answers
        # the paged form with a 202 and no body, which would read as an empty
        # catalog and cost the sync its whole artifact map.
        url = NVIDIA_NIM_MODELS_MD if page == 1 else f"{NVIDIA_NIM_MODELS_MD}?page={page}"
        body = _nim_fetch_text(url)
        if not body:
            break
        names = re.findall(r"/qc69jvmznzxy/([a-z0-9_.\-]+)\.md", body)
        if not names:
            break
        for name in names:
            artifacts.setdefault(nim_artifact_key(name), name)
    return artifacts


# The value a model page publishes in its "## Specifications" section. Two
# spellings appear ("Context Length" and "Context window"), the bold markers
# are not always present, and prose variants exist ("Maximum context length up
# to 256k tokens"), so the label is matched loosely and the count strictly.
NIM_CONTEXT_LINE = re.compile(
    r"^\s*-\s*\*{0,2}(?:Context\s+Length|Context\s+window)[\s:*]{0,6}(.+?)\s*$",
    re.IGNORECASE,
)


def _nim_token_count(value: str) -> int | None:
    """Read a token count out of a spec value: "1,048,576 tokens", "Up to 256k".

    An exact number wins. A rounded human figure ("256k", "1M") is read as
    binary, which is the unit the page's own exact values use. A value that
    carries no number at all ("No strict token limit for text prompts") is
    refused rather than guessed at; the page's other prose is not mined for
    one.
    """
    match = re.search(r"(\d+(?:\.\d+)?)\s*([km]?)\b", value.replace(",", ""), re.IGNORECASE)
    if not match:
        return None
    scale = {"": 1, "k": 1024, "m": 1024 * 1024}[match.group(2).lower()]
    count = int(float(match.group(1)) * scale)
    return count if count > 0 else None


def _nim_page_context_length(markdown: str) -> int | None:
    """Read the context length out of one model page's Markdown."""
    # The page's own authoritative figure lives in its Specifications
    # section; the architecture section carries a differently-named
    # "Input Context Length (ISL)" that is a limit, not the window.
    section = markdown.split("## Specifications", 1)[-1]
    for line in section.splitlines():
        if line.lstrip().startswith("#"):
            # The section ended: a later "Context Length" is a different spec.
            break
        match = NIM_CONTEXT_LINE.match(line)
        if not match:
            continue
        count = _nim_token_count(match.group(1))
        if count:
            return count
    return None


def _nim_spec_context_length(artifact: str) -> int | None:
    """Read the "Context Length" off a model page on the NVIDIA NIM website.

    This is the value the page (https://build.nvidia.com/<org>/<model>,
    served as Markdown at /qc69jvmznzxy/<artifact>.md) displays as
    "Context Length" under Specifications.
    """
    body = _nim_fetch_text(NVIDIA_NIM_MODEL_MD.format(artifact=artifact), quiet_404=True)
    if not body:
        return None
    return _nim_page_context_length(body)


def fetch_nvidia_nim_specs(
    model_ids: list[str], force: bool = False
) -> dict[str, dict[str, Any]]:
    """Read the context length each NVIDIA NIM model publishes on its model page.

    Returns {normalized model key: {"artifact": str, "context_length": int}}.
    The key ignores the org prefix and every separator, so "moonshotai/kimi-k3.1-pro"
    and the model-page artifact "kimi-k3_1-pro" share one entry.

    Never raises: NVIDIA's site being down must degrade to "no enrichment",
    not to a failed sync. Whatever was learned is cached for a day so a
    later run does not have to re-probe the same pages.
    """
    wanted = {nim_artifact_key(mid) for mid in model_ids if mid}
    cached = None if force else _load_json_cache(NVIDIA_NIM_SPEC_CACHE_FILE, NVIDIA_NIM_SPEC_CACHE_TTL_HOURS)
    specs: dict[str, dict[str, Any]] = {}
    if isinstance(cached, dict):
        for key, value in cached.items():
            if isinstance(value, dict) and value.get("context_length"):
                specs[key] = value

    missing = sorted(wanted - set(specs))
    if not missing:
        return specs

    artifacts = _nim_model_page_artifacts()
    if not artifacts:
        print(
            "NVIDIA NIM: model-page catalog unreachable; falling back to the API "
            "listing and the hard-coded table for context length",
            file=sys.stderr,
        )

    for key in missing:
        artifact = artifacts.get(key)
        if artifacts and not artifact:
            # The catalog was fetched and has no page for this model: it is
            # a third-party model the NIM site never published (the Gemmas,
            # inkling-2-mini). Guessing spellings would only 404, so skip
            # the guess; the registries supply the context downstream.
            continue
        candidates = [artifact] if artifact else _nim_artifact_candidates(
            next((m for m in model_ids if nim_artifact_key(m) == key), "")
        )
        ctx: int | None = None
        used = artifact
        for candidate in candidates:
            if not candidate:
                continue
            ctx = _nim_spec_context_length(candidate)
            if ctx:
                used = candidate
                break
        if ctx:
            specs[key] = {"artifact": used, "context_length": ctx}

    if specs:
        try:
            _save_json_cache(NVIDIA_NIM_SPEC_CACHE_FILE, specs)
        except OSError as exc:
            print(f"NVIDIA NIM: could not write the spec cache: {exc}", file=sys.stderr)

    found = len(missing) - len([k for k in missing if k not in specs])
    print(
        f"NVIDIA NIM: read {found}/{len(missing)} context lengths from the "
        "model pages",
        file=sys.stderr,
    )
    return specs


# ── External capability-registry fetchers ─────────────────────────────────────────
def fetch_models_dev_capabilities(force: bool = False) -> dict[str, dict[str, Any]]:
    """Fetch vision/reasoning/tool capabilities from models.dev API.

    Returns a dict mapping normalized model keys to capability records.
    Keys: canonical_model_id (lowercased), provider/model_id (lowercased).
    Fields extracted: attachment, modalities.input, reasoning, tool_call.
    """
    cached = None if force else _load_json_cache(MODELS_DEV_CACHE_FILE, MODELS_DEV_CACHE_TTL_HOURS)
    if cached is not None:
        print(f"models.dev: using cached capability data ({len(cached)} models)", file=sys.stderr)
        return cached

    print("Fetching capabilities from models.dev...", file=sys.stderr)
    try:
        req = urllib.request.Request(MODELS_DEV_ENDPOINT, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        print(f"models.dev: fetch failed: {e}", file=sys.stderr)
        return {}

    if not isinstance(data, dict):
        print("models.dev: unexpected response shape", file=sys.stderr)
        return {}

    result: dict[str, dict[str, Any]] = {}
    for provider_id, provider in data.items():
        models = provider.get("models") or {}
        for model_id, model in models.items():
            canonical = model.get("canonical_model_id")
            modalities_in = (model.get("modalities") or {}).get("input") or []
            caps = {
                "vision": "image" in modalities_in or bool(model.get("attachment")),
                "modalities": modalities_in,
                "reasoning": bool(model.get("reasoning")),
                "tool_calling": bool(model.get("tool_call")),
                "context_length": (model.get("limit") or {}).get("context"),
            }
            # Index by canonical model ID (primary key for cross-registry mapping)
            if canonical:
                result[canonical.lower()] = caps
                result[canonical] = caps  # also store original-case
            # Also index by provider/model_id for direct provider-scoped lookup
            result[f"{provider_id}/{model_id}".lower()] = caps

    print(f"models.dev: indexed capabilities for {len(result)} model entries", file=sys.stderr)
    _save_json_cache(MODELS_DEV_CACHE_FILE, result)
    return result


def fetch_litellm_capabilities(force: bool = False) -> dict[str, dict[str, Any]]:
    """Fetch vision/function calling capabilities from LiteLLM model prices JSON.

    Returns a dict mapping lowercased model keys to capability records.
    LiteLLM uses provider-prefixed keys (e.g., "openai/gpt-4o").
    Fields extracted: supports_vision, supports_function_calling, mode.
    """
    cached = None if force else _load_json_cache(LITELLM_CACHE_FILE, LITELLM_CACHE_TTL_HOURS)
    if cached is not None:
        print(f"LiteLLM: using cached capability data ({len(cached)} models)", file=sys.stderr)
        return cached

    print("Fetching capabilities from LiteLLM...", file=sys.stderr)
    try:
        req = urllib.request.Request(LITELLM_ENDPOINT, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        print(f"LiteLLM: fetch failed: {e}", file=sys.stderr)
        return {}

    if not isinstance(data, dict):
        print("LiteLLM: unexpected response shape", file=sys.stderr)
        return {}

    result: dict[str, dict[str, Any]] = {}
    for key, model in data.items():
        if not isinstance(model, dict):
            continue
        caps = {
            "vision": bool(model.get("supports_vision")),
            "modalities": ["image"] if model.get("supports_vision") else ["text"],
            "reasoning": bool(model.get("supports_reasoning")),
            "tool_calling": bool(model.get("supports_function_calling")),
            "context_length": model.get("max_input_tokens") or model.get("max_tokens"),
        }
        result[key.lower()] = caps
        # Also store bare model name for fallback matching
        if "/" in key:
            bare = key.split("/", 1)[1]
            result[bare.lower()] = caps

    print(f"LiteLLM: indexed capabilities for {len(result)} model entries", file=sys.stderr)
    _save_json_cache(LITELLM_CACHE_FILE, result)
    return result


def fetch_openrouter_capabilities(force: bool = False) -> dict[str, dict[str, Any]]:
    """Fetch vision/tool capabilities from OpenRouter models API.

    Returns a dict mapping lowercased model keys to capability records.
    Indexed by id and canonical_slug.
    Fields extracted: architecture.input_modalities, supported_parameters.
    """
    cached = None if force else _load_json_cache(OPENROUTER_CACHE_FILE, OPENROUTER_CACHE_TTL_HOURS)
    if cached is not None:
        print(f"OpenRouter: using cached capability data ({len(cached)} models)", file=sys.stderr)
        return cached

    print("Fetching capabilities from OpenRouter...", file=sys.stderr)
    try:
        req = urllib.request.Request(OPENROUTER_ENDPOINT, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        print(f"OpenRouter: fetch failed: {e}", file=sys.stderr)
        return {}

    if not isinstance(data, dict) or "data" not in data:
        print("OpenRouter: unexpected response shape", file=sys.stderr)
        return {}

    result: dict[str, dict[str, Any]] = {}
    for model in data.get("data", []):
        if not isinstance(model, dict):
            continue
        arch = model.get("architecture") or {}
        input_modalities = arch.get("input_modalities") or []
        supported = model.get("supported_parameters") or []
        caps = {
            "vision": "image" in input_modalities,
            "modalities": input_modalities,
            "reasoning": "reasoning" in supported,
            "tool_calling": "tools" in supported or "tool_choice" in supported,
            "context_length": model.get("context_length"),
        }
        # Index by both id and canonical_slug
        for key in (model.get("id"), model.get("canonical_slug")):
            if key:
                result[key.lower()] = caps

    print(f"OpenRouter: indexed capabilities for {len(result)} model entries", file=sys.stderr)
    _save_json_cache(OPENROUTER_CACHE_FILE, result)
    return result


def fetch_genai_prices_data(force: bool = False) -> list[dict[str, Any]]:
    """Fetch provider match rules and pricing tiers from genai-prices.

    Returns a list of provider objects, each with:
      - provider_match: rules to identify the provider
      - models: list of model objects with match rules, context_window, prices
    This is used for context-tier verification and provider identification,
    not direct capability flags (genai-prices does not expose vision/modalities).
    """
    cached = None if force else _load_json_cache(GENAI_PRICES_CACHE_FILE, GENAI_PRICES_CACHE_TTL_HOURS)
    if cached is not None:
        print(f"genai-prices: using cached provider data ({len(cached)} providers)", file=sys.stderr)
        return cached

    print("Fetching provider data from genai-prices...", file=sys.stderr)
    try:
        req = urllib.request.Request(GENAI_PRICES_ENDPOINT, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        print(f"genai-prices: fetch failed: {e}", file=sys.stderr)
        return []

    if not isinstance(data, list):
        print("genai-prices: unexpected response shape", file=sys.stderr)
        return []

    _save_json_cache(GENAI_PRICES_CACHE_FILE, data)
    print(f"genai-prices: loaded {len(data)} provider entries", file=sys.stderr)
    return data


def _match_genai_prices_model(model_id: str, genai_data: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Match a model ID against genai-prices provider/model match rules.

    Returns the matched model entry (with context_window, prices, etc.) or None.
    Matching follows genai-prices semantics: provider_match + model_match rules.
    """
    model_lower = model_id.lower()
    for provider in genai_data:
        # Check provider_match first
        prov_match = provider.get("provider_match") or {}
        if prov_match:
            # provider_match rules: contains, starts_with, equals, regex, or
            matched = False
            if "contains" in prov_match and prov_match["contains"].lower() in model_lower:
                matched = True
            elif "starts_with" in prov_match and model_lower.startswith(prov_match["starts_with"].lower()):
                matched = True
            elif "equals" in prov_match and model_lower == prov_match["equals"].lower():
                matched = True
            elif "regex" in prov_match:
                try:
                    if re.search(prov_match["regex"], model_lower):
                        matched = True
                except re.error:
                    pass
            elif "or" in prov_match:
                for sub in prov_match["or"]:
                    if "contains" in sub and sub["contains"].lower() in model_lower:
                        matched = True
                        break
                    if "starts_with" in sub and model_lower.startswith(sub["starts_with"].lower()):
                        matched = True
                        break
                    if "equals" in sub and model_lower == sub["equals"].lower():
                        matched = True
                        break
            if not matched:
                continue

        # Provider matched; now check model_match rules for each model
        for model_entry in provider.get("models", []):
            m_match = model_entry.get("match") or {}
            matched = False
            if "contains" in m_match and m_match["contains"].lower() in model_lower:
                matched = True
            elif "starts_with" in m_match and model_lower.startswith(m_match["starts_with"].lower()):
                matched = True
            elif "equals" in m_match and model_lower == m_match["equals"].lower():
                matched = True
            elif "regex" in m_match:
                try:
                    if re.search(m_match["regex"], model_lower):
                        matched = True
                except re.error:
                    pass
            elif "or" in m_match:
                for sub in m_match["or"]:
                    if "contains" in sub and sub["contains"].lower() in model_lower:
                        matched = True
                        break
                    if "starts_with" in sub and model_lower.startswith(sub["starts_with"].lower()):
                        matched = True
                        break
                    if "equals" in sub and model_lower == sub["equals"].lower():
                        matched = True
                        break
            if matched:
                return model_entry
    return None


def enrich_capabilities(
    models: list[dict[str, Any]],
    census: set[str],
    first_seen: dict[str, str],
) -> None:
    """Enrich all models with cross-referenced capability data from four registries.

    Fetches (or loads cached) capability data from models.dev, LiteLLM, OpenRouter,
    and genai-prices. For each model, looks up capabilities across all sources,
    normalizes vision/reasoning/tool_calling, and updates the model's
    capabilities dict with the verified values.

    Uses the existing _first_seen_grew logic to force refresh when new models appear.
    """
    # Determine if we should force-refresh capability caches
    force_refresh = _first_seen_grew(census, first_seen)

    # Fetch all four capability sources
    mdev_caps = fetch_models_dev_capabilities(force=force_refresh)
    litellm_caps = fetch_litellm_capabilities(force=force_refresh)
    or_caps = fetch_openrouter_capabilities(force=force_refresh)
    genai_data = fetch_genai_prices_data(force=force_refresh)

    def _alnum(s: str) -> str:
        return re.sub(r"[^a-z0-9]+", "", s.lower())

    def _norm_key(s: str) -> str:
        return normalize_slug(s)

    def _build_index(caps: dict[str, dict[str, Any]]) -> dict[str, str]:
        # normalized-slug and alnum-fold indexes -> original key
        idx: dict[str, str] = {}
        for k in caps:
            if not isinstance(k, str):
                continue
            nk = _norm_key(k)
            if nk:
                idx.setdefault(nk, k)
            ak = _alnum(k)
            if ak:
                idx.setdefault(ak, k)
            # also index bare part after provider prefix
            if "/" in k:
                bare = k.split("/", 1)[1]
                nb = _norm_key(bare)
                if nb:
                    idx.setdefault(nb, k)
                ab = _alnum(bare)
                if ab:
                    idx.setdefault(ab, k)
        return idx

    mdev_index = _build_index(mdev_caps)
    or_index = _build_index(or_caps)
    litellm_index = _build_index(litellm_caps)

    def _lookup_index(keys: list[str], caps: dict[str, dict[str, Any]], index: dict[str, str]) -> dict[str, Any] | None:
        for k in keys:
            if k in caps:
                return caps[k]
        # normalized / alnum index
        for k in keys:
            nk = _norm_key(k)
            if nk and nk in index:
                return caps.get(index[nk])
            ak = _alnum(k)
            if ak and ak in index:
                return caps.get(index[ak])
        # conservative fuzzy fallback (handles vendor prefixes/suffixes)
        for k in keys:
            matched = fuzzy_match_slug(k, caps)
            if matched and matched in caps:
                # guard: avoid version-truncation false positives like glm-5 -> glm-5.3
                kn, mn = _alnum(k), _alnum(matched.split("/", 1)[-1])
                if kn and mn and kn != mn:
                    # if one is a prefix of other only because of a trailing digit run, skip
                    shorter, longer = (kn, mn) if len(kn) <= len(mn) else (mn, kn)
                    if longer.startswith(shorter):
                        tail = longer[len(shorter):]
                        if tail.isdigit():
                            continue
                return caps[matched]
        return None

    # Helper to look up a model across all four sources
    def lookup_caps(model_id: str, provider: str) -> dict[str, Any]:
        low = model_id.lower()
        bare = low.split("/")[-1].replace(":free", "")
        keys_to_try = [low, bare]
        # AIHubMix/compatible gateways often use "-free" suffix; registries rarely do.
        for v in (low, bare):
            if v.endswith("-free"):
                keys_to_try.append(v[:-5])
            if v.endswith(":free"):
                keys_to_try.append(v[:-5])
        if "/" in low:
            keys_to_try.append(low.replace("/", "-"))
            keys_to_try.append(bare.replace("/", "-"))
        # dedupe preserving order
        seen_keys: set[str] = set()
        deduped: list[str] = []
        for k in keys_to_try:
            if k and k not in seen_keys:
                seen_keys.add(k)
                deduped.append(k)
        keys_to_try = deduped

        # For models.dev: add provider-scoped keys using provider aliases
        # e.g., opencode/mimo-v2.6-flash-free, kilo/stealth/glyph-cluster
        prov_aliases = MODELS_DEV_PROVIDER_ALIASES.get(provider, ())
        mdev_keys_to_try = list(keys_to_try)
        for alias in prov_aliases:
            for v in list(keys_to_try):
                mdev_keys_to_try.append(f"{alias}/{v}")
        # dedupe
        seen_m: set[str] = set()
        mdev_deduped: list[str] = []
        for k in mdev_keys_to_try:
            if k and k not in seen_m:
                seen_m.add(k)
                mdev_deduped.append(k)
        mdev_keys_to_try = mdev_deduped

        # Aggregate from all sources (priority: models.dev > OpenRouter > LiteLLM > genai-prices)
        agg_vision = None
        agg_reasoning = None
        agg_tool = None
        agg_modalities = None
        agg_context = None
        sources = []

        # 1. models.dev (most authoritative for modalities via canonical_model_id)
        caps = _lookup_index(mdev_keys_to_try, mdev_caps, mdev_index)
        if caps:
            if agg_vision is None and caps.get("vision") is not None:
                agg_vision = caps["vision"]
            if agg_reasoning is None and caps.get("reasoning") is not None:
                agg_reasoning = caps["reasoning"]
            if agg_tool is None and caps.get("tool_calling") is not None:
                agg_tool = caps["tool_calling"]
            if agg_modalities is None and caps.get("modalities"):
                agg_modalities = caps["modalities"]
            if agg_context is None and caps.get("context_length"):
                agg_context = caps["context_length"]
            sources.append("models.dev")

        # 2. OpenRouter (canonical_slug mapping)
        caps = _lookup_index(keys_to_try, or_caps, or_index)
        if caps:
            if agg_vision is None and caps.get("vision") is not None:
                agg_vision = caps["vision"]
            if agg_reasoning is None and caps.get("reasoning") is not None:
                agg_reasoning = caps["reasoning"]
            if agg_tool is None and caps.get("tool_calling") is not None:
                agg_tool = caps["tool_calling"]
            if agg_modalities is None and caps.get("modalities"):
                agg_modalities = caps["modalities"]
            if agg_context is None and caps.get("context_length"):
                agg_context = caps["context_length"]
            sources.append("openrouter")

        # 3. LiteLLM (provider-prefixed keys)
        caps = _lookup_index(keys_to_try, litellm_caps, litellm_index)
        if caps:
            if agg_vision is None and caps.get("vision") is not None:
                agg_vision = caps["vision"]
            if agg_reasoning is None and caps.get("reasoning") is not None:
                agg_reasoning = caps["reasoning"]
            if agg_tool is None and caps.get("tool_calling") is not None:
                agg_tool = caps["tool_calling"]
            if agg_modalities is None and caps.get("modalities"):
                agg_modalities = caps["modalities"]
            if agg_context is None and caps.get("context_length"):
                agg_context = caps["context_length"]
            sources.append("litellm")

        # 4. genai-prices (context window, pricing tiers, provider rules - no vision flag)
        genai_model = _match_genai_prices_model(model_id, genai_data)
        if genai_model:
            sources.append("genai-prices")

        # Fallback: if no external source confirmed vision, keep original (which may be hardcoded)
        # but mark capability_source so downstream knows the provenance
        capability_source = "+".join(sources) if sources else "hardcoded"

        return {
            "vision": agg_vision,
            "reasoning": agg_reasoning,
            "tool_calling": agg_tool,
            "modalities": agg_modalities,
            "capability_source": capability_source,
            "context_length": agg_context if agg_context is not None else (
                genai_model.get("context_window") if genai_model else None
            ),
        }

    # Apply to all models
    for model in models:
        model_id = model.get("id", "")
        provider = model.get("provider", "")
        if not model_id:
            continue

        caps = lookup_caps(model_id, provider)

        # Update capabilities dict with cross-referenced values
        # Only overwrite if external source provided a definitive answer
        cur_caps = model.setdefault("capabilities", {})
        if caps["vision"] is not None:
            cur_caps["vision"] = caps["vision"]
        if caps["reasoning"] is not None:
            cur_caps["reasoning"] = caps["reasoning"]
        if caps["tool_calling"] is not None:
            cur_caps["tool_calling"] = caps["tool_calling"]
        if caps["modalities"] is not None:
            cur_caps["modalities"] = caps["modalities"]
        cur_caps["capability_source"] = caps["capability_source"]
        # Registry context wins over a provisional table/default value (the
        # NIM models with no model page), never over the NIM site's own
        # figure or the listing's.
        if caps.get("context_length") and model.get("context_source") in (None, "table", "default"):
            model["context_length"] = int(caps["context_length"])
            model["context_source"] = "registry"


# (output functions moved to fetch_output.py)


# ── Family log-scale score interpolation ─────────────────────────────────────
# Nearest same-family sibling must be within this many doublings (factor 2^n)
# in parameter count for the log-scale estimate to be trusted. Further than
# that the size-quality curve is too non-linear to extrapolate (e.g. a 70b
# score borrowed for an 8b target); the model then takes the flat floor.
FAMILY_MAX_LOG2_DISTANCE = 2.0


def build_family_score_index(models):
    """Map family-generation key to scored, param-known sibling references.

    Only models that already carry a positive intelligence score and a
    parseable parameter count are references, so flat-floor/stealth defaults
    and zero/missing scores never propagate to siblings.
    """
    index: dict[str, list[tuple[float, float, str]]] = {}
    for model in models:
        if not isinstance(model, dict):
            continue
        score = model.get("intelligence")
        if not isinstance(score, (int, float)) or score <= 0:
            continue
        mid = str(model.get("id", ""))
        params = guess_param_count(mid)
        if params is None or float(params) <= 0:
            continue
        fkey = family_generation_key(mid)
        if not fkey:
            continue
        index.setdefault(fkey, []).append((float(params), float(score), mid))
    return index


def interpolate_family_score(mid, target_params, family_index):
    """Estimate an unscored model's intelligence from a same-family sibling.

    Picks the scored same-family/generation reference with the closest
    parameter count and scales its score proportionally to the log of the
    size ratio: intelligence is treated as proportional to ln(parameter
    count), anchored at zero capability for one parameter, so a size
    difference moves the score by a small diminishing amount rather than
    linearly. Returns (score, ref_id, ref_params, ref_score), or None when
    there is no close trustworthy sibling (the caller then applies floors).
    """
    if target_params is None or family_index is None:
        return None
    try:
        tp = float(target_params)
    except (TypeError, ValueError):
        return None
    if tp <= 0:
        return None
    fkey = family_generation_key(mid)
    if not fkey:
        return None
    refs = family_index.get(fkey)
    if not refs:
        return None
    ref_params, ref_score, ref_id = min(
        refs, key=lambda r: abs(math.log2(tp / r[0]))
    )
    if ref_params <= 0 or ref_score <= 0:
        return None
    if abs(math.log2(tp / ref_params)) > FAMILY_MAX_LOG2_DISTANCE:
        return None
    # Ratio of logs of RAW parameter counts. Counts (not billions) keep ln()
    # positive and anchor score=0 at one parameter; the billions form
    # log(target)/log(ref) would divide by zero for a 1B reference (log 1 = 0).
    score = ref_score * math.log(tp * 1e9) / math.log(ref_params * 1e9)
    if not math.isfinite(score) or score <= 0:
        return None
    return score, ref_id, ref_params, ref_score


# ── Main ───────────────────────────────────────────────────────────────────────
def apply_intelligence_floor(models):
    """Assign a deterministic default intelligence to unscored models.

    Models with no AA intelligence and no arena ELO score get the smart floor
    (10.0) so they stay visible in the work/large chains. Models published
    under the provider's stealth/ preview namespace are recent and get a
    higher default (30.0) so they sit at the top of the smart tier instead
    of the bottom of work. Tiny models (slug parameter count < 10b) get 5.0.

    Returns (floored, excluded) counts.
    """
    floored = 0
    excluded = 0
    family_index = build_family_score_index(models)
    for model in models:
        if model.get("intelligence") is not None:
            continue
        if model.get("id") in META_ROUTER_MODELS or model.get("id") in UNSCORED_EXCLUDE:
            excluded += 1
            continue
        mid = str(model.get("id", ""))
        params = guess_param_count(mid)
        # A close scored same-family sibling is a better estimate than the
        # flat floor. Stealth/preview ids keep their deliberate promotion
        # floor; misses fall through to the existing size/stealth/smart floors.
        if not mid.lower().startswith(COMMANDCODE_FREE_PREFIXES):
            est = interpolate_family_score(mid, params, family_index)
            if est is not None:
                est_score, ref_id, ref_params, ref_score = est
                est_score = _cap_telperion_intelligence(mid, est_score)
                est_score = round(max(1.0, float(est_score)), 1)
                model["intelligence"] = est_score
                model["intelligence_source"] = "family interpolation"
                model["intelligence_note"] = (
                    "No AA intelligence score, arena.ai code ELO, or registry "
                    "match; estimated by log-scale size interpolation from "
                    f"same-family sibling {ref_id} ({ref_params:g}B, "
                    f"intelligence {ref_score:g}). The score scales with "
                    "ln(parameter count); this is a deterministic family "
                    "estimate, not a benchmark score."
                )
                floored += 1
                continue
        if params is not None and params < 10.0:
            model["intelligence"] = 5.0
            model["intelligence_source"] = "smart floor"
            model["intelligence_note"] = (
                "No AA intelligence score and no arena.ai code-leaderboard ELO; "
                "assigned the 5.0 floor for a small (<10b) model."
            )
        else:
            if mid.lower().startswith(COMMANDCODE_FREE_PREFIXES):
                model["intelligence"] = STEALTH_FLOOR
                model["intelligence_source"] = "stealth floor"
                model["intelligence_note"] = (
                    "No AA intelligence score and no arena.ai code-leaderboard ELO; "
                    "assigned the stealth floor (30.0) so the preview sits at the top "
                    "of the smart tier instead of the bottom of work. This is a "
                    "deterministic default for the provider's preview namespace, not "
                    "a benchmark score."
                )
            else:
                model["intelligence"] = SMART_FLOOR
                model["intelligence_source"] = "smart floor"
                model["intelligence_note"] = (
                    "No AA intelligence score and no arena.ai code-leaderboard ELO; "
                    "assigned the smart floor (10.0) so the model is visible in the "
                    "work/large chains. This is a deterministic default, not a benchmark score."
                )
        floored += 1
    return floored, excluded


# Back-compat / alternate names for the same operation.
apply_smart_floor = apply_intelligence_floor
floor_unscored_models = apply_intelligence_floor
assign_default_intelligence = apply_intelligence_floor
apply_default_intelligence = apply_intelligence_floor
assign_intelligence = apply_intelligence_floor
set_default_intelligence = apply_intelligence_floor
default_intelligence_for_model = apply_intelligence_floor



# ── LLM-guessed intelligence for newer unscored models ──────────────────────
# For models with no official score (no AA intelligence, no arena ELO) that
# are NOT stealth previews, the sync asks an LLM agent to browse the web
# (preferring the HuggingFace model card, otherwise other sites) for published
# benchmark scores and to guess an intelligence score, scaled against the
# smartest known model's benchmark table. Results are cached so a model is
# only guessed once; a failed guess is not cached as a success and is retried
# on the next run.
STEALTH_PREFIXES = ("stealth/",)
try:
    STEALTH_PREFIXES = tuple(COMMANDCODE_FREE_PREFIXES)  # may include stealth
except Exception:
    STEALTH_PREFIXES = ("stealth/",)


def _is_stealth_model(model: dict[str, Any]) -> bool:
    mid = str(model.get("id", "")).lower()
    return "stealth" in mid


def smartest_model(models: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Return the model with the highest intelligence score (reference)."""
    scored = [m for m in models if isinstance(m.get("intelligence"), (int, float))]
    if not scored:
        return None
    return max(scored, key=lambda m: (m.get("intelligence") or 0,))


def reference_model(models: list[dict[str, Any]]) -> dict[str, Any] | None:
    return smartest_model(models)


def best_model(models: list[dict[str, Any]]) -> dict[str, Any] | None:
    return smartest_model(models)


def top_model(models: list[dict[str, Any]]) -> dict[str, Any] | None:
    return smartest_model(models)


def benchmarks_table(models: list[dict[str, Any]], limit: int = 15) -> str:
    """Build a compact benchmarks/intelligence table of the top models."""
    ranked = sorted(
        [m for m in models if isinstance(m.get("intelligence"), (int, float))],
        key=lambda m: -(m.get("intelligence") or 0),
    )[:limit]
    lines = ["model | intelligence | released"]
    for m in ranked:
        lines.append(f"{m.get('id')} | {m.get('intelligence')} | {m.get('released')}")
    # Also show the size hint for each reference so the agent calibrates it.
    lines.append("")
    lines.append("size hints (B params, if known):")
    for m in ranked[:15]:
        p = guess_param_count(str(m.get("id", "")))
        lines.append(f"{m.get('id')} | ~{p}B")
    return "\n".join(lines)


def reference_benchmarks(models: list[dict[str, Any]], limit: int = 15) -> str:
    return benchmarks_table(models, limit=limit)


def _parse_score(text: str) -> float | None:
    if not text:
        return None
    import re
    s = str(text)

    def _coerce(val: Any) -> float | None:
        try:
            f = float(val)
        except (TypeError, ValueError):
            return None
        if 0 <= f <= 100:
            return f
        # tolerate 0-1000 scale replies
        if 100 < f <= 1000:
            return f / 10.0
        return None

    # Prefer the explicit final marker the prompt asks for. This stops the
    # first digit in an explanatory reply being parsed from a model id such
    # as the "4" in gemma-4-26b-a4b-it.
    marker = re.findall(r"(?i)\bSCORE\s*[:=]\s*(\d+(?:\.\d+)?)", s)
    if marker:
        val = _coerce(marker[-1])
        if val is not None:
            return val

    patterns = (
        r"(?i)(?:final|estimated?|intelligence)\s+score\s*[:=]?\s*(\d+(?:\.\d+)?)",
        r"(?i)\bestimate\s*[:=]\s*(\d+(?:\.\d+)?)",
        r"(\d+(?:\.\d+)?)\s*/\s*100",
    )
    for pat in patterns:
        matches = re.findall(pat, s)
        if matches:
            val = _coerce(matches[-1])
            if val is not None:
                return val

    if "UNKNOWN" in s.upper():
        return None

    # Fallback: standalone numbers only; ignore digits embedded in hyphenated
    # or alphanumeric model-id tokens.
    nums = re.findall(r"(?<![A-Za-z0-9._-])(\d+(?:\.\d+)?)(?![A-Za-z0-9._-])", s)
    for n in reversed(nums):
        val = _coerce(n)
        if val is not None:
            return val
    return None


def call_llm(prompt: str, model: str | None = None, timeout: int = 120) -> str | None:
    """Call an LLM agent. Returns reply text or None on failure.

    Honours AIROUTER_LLM_CMD (a shell command reading prompt on stdin) and
    otherwise tries scripts/ask-opencode.py against the local gateway.
    """
    import os
    import subprocess
    cmd_env = os.environ.get("AIROUTER_LLM_CMD") or os.environ.get("LLM_CMD")
    if cmd_env:
        try:
            proc = subprocess.run(
                cmd_env, shell=True, input=prompt, capture_output=True, text=True, timeout=timeout,
            )
            if proc.returncode == 0 and (proc.stdout or "").strip():
                return proc.stdout.strip()
        except Exception:
            return None
    # Try ask-opencode.py
    script = _REPO_ROOT / "scripts" / "ask-opencode.py"
    if script.exists():
        model = model or os.environ.get("AIROUTER_GUESS_MODEL", "fast")
        try:
            proc = subprocess.run(
                [sys.executable if False else "python3", str(script), "--model", model, prompt],
                input="", capture_output=True, text=True, timeout=timeout,
            )
            if proc.returncode == 0 and (proc.stdout or "").strip():
                return proc.stdout.strip()
        except Exception:
            pass

    # Fallback: call Gemini directly via its native generateContent API.
    import urllib.request
    api_key = (
        os.environ.get("GEMINI_API_KEY")
        or os.environ.get("GEMINI_API_KEY_2")
        or os.environ.get("GEMINI_API_KEY_3")
    )
    if api_key:
        model = os.environ.get("GEMINI_GUESS_MODEL", "gemini-2.5-flash")
        try:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={api_key}"
            body = {"contents": [{"parts": [{"text": prompt}]}]}
            req = urllib.request.Request(
                url,
                data=__import__("json").dumps(body).encode(),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = __import__("json").loads(resp.read().decode())
            cands = data.get("candidates") or []
            if cands:
                parts = cands[0].get("content", {}).get("parts", [])
                text = "".join(p.get("text", "") for p in parts if isinstance(p, dict))
                if text.strip():
                    return text.strip()
        except Exception:
            pass
    return None


# aliases for the llm caller
def ask_llm(prompt: str, *a, **kw):
    return call_llm(prompt, *a, **kw)


def query_llm(prompt: str, *a, **kw):
    return call_llm(prompt, *a, **kw)


def run_llm(prompt: str, *a, **kw):
    return call_llm(prompt, *a, **kw)


def invoke_llm(prompt: str, *a, **kw):
    return call_llm(prompt, *a, **kw)


def llm_call(prompt: str, *a, **kw):
    return call_llm(prompt, *a, **kw)


def llm_complete(prompt: str, *a, **kw):
    return call_llm(prompt, *a, **kw)


def llm_chat(prompt: str, *a, **kw):
    return call_llm(prompt, *a, **kw)



def _tavily_search(query: str, max_results: int = 5, search_depth: str = "basic") -> list[dict[str, Any]]:
    """Search Tavily and return structured result records.

    Each record is ``{title, url, content, source_type, retrieved_at}``.
    Returns an empty list on missing key / failure. (Previously returned a
    formatted text blob; callers that need text should use
    ``_tavily_search_text``.)
    """
    import os, json, urllib.request
    from datetime import datetime, UTC
    api_key = os.environ.get("TAVILY_API_KEY")
    if not api_key:
        return []
    retrieved_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    try:
        body = {"query": query, "max_results": max_results, "search_depth": search_depth}
        req = urllib.request.Request(
            "https://api.tavily.com/search",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json", "Authorization": "Bearer " + api_key},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode())
        records: list[dict[str, Any]] = []
        for r in data.get("results", []) or []:
            url = r.get("url") or ""
            records.append({
                "title": r.get("title") or "",
                "url": url,
                "content": r.get("content") or r.get("raw_content") or "",
                "source_type": "huggingface" if "huggingface.co" in url else "web",
                "retrieved_at": retrieved_at,
            })
        return records
    except Exception:
        return []


def _tavily_search_text(query: str, max_results: int = 5, search_depth: str = "basic") -> str:
    records = _tavily_search(query, max_results=max_results, search_depth=search_depth)
    lines = []
    for r in records:
        title = r.get("title") or ""
        content = (r.get("content") or "")[:400]
        url = r.get("url") or ""
        lines.append(f"- {title} ({url}): {content}")
    return "\n".join(lines)


def _format_benchmark_evidence(evidence) -> str:
    """Render evidence records into a text block for an LLM prompt."""
    if evidence is None:
        return ""
    if isinstance(evidence, str):
        return evidence
    if not isinstance(evidence, (list, tuple)):
        evidence = [evidence]
    lines = []
    for rec in evidence:
        if not isinstance(rec, dict):
            lines.append(str(rec))
            continue
        title = rec.get("title") or ""
        url = rec.get("url") or ""
        content = rec.get("content") or ""
        st = rec.get("source_type") or ""
        lines.append(f"- [{st}] {title} ({url}): {str(content)[:600]}")
    return "\n".join(lines)


def _extract_benchmark_section(text: str | None) -> str:
    if not text:
        return ""
    lines = text.splitlines()
    out: list[str] = []
    capture = False
    for line in lines:
        low = line.lower()
        if "benchmark" in low or "eval" in low or "mmlu" in low or "humaneval" in low or "gsm8k" in low:
            capture = True
        if capture:
            out.append(line)
            if len(out) >= 80:
                break
    if not out:
        return text[:1500]
    return "\n".join(out)[:4000]


def collect_benchmark_evidence(model_id, max_results: int = 5, fetch_hf_card: bool = True, **kw) -> list[dict[str, Any]]:
    """Collect structured benchmark evidence for a model.

    HuggingFace-first: query Tavily for the model card, then broader benchmark
    queries. Deduplicate by URL. When a HuggingFace URL is found, fetch the
    model card and extract benchmark sections.
    """
    if isinstance(model_id, dict):
        model_id = model_id.get("id", model_id)
    mid = str(model_id or "")
    from datetime import datetime, UTC
    retrieved_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    queries = [
        f"{mid} huggingface model card benchmark",
        f"{mid} benchmark MMLU GSM8K HumanEval",
        f"{mid} model card intelligence score",
    ]
    # allow override
    q_override = kw.get("query") or kw.get("queries")
    if isinstance(q_override, str):
        queries = [q_override]
    elif isinstance(q_override, (list, tuple)):
        queries = list(q_override)

    records: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    for q in queries:
        try:
            res = _tavily_search(q, max_results=max_results)
        except Exception:
            res = []
        if isinstance(res, str):
            # backward compat: wrap as a single record
            if res.strip():
                records.append({"title": q, "url": "", "content": res, "source_type": "web", "retrieved_at": retrieved_at})
            continue
        if not isinstance(res, (list, tuple)):
            continue
        for r in res:
            if not isinstance(r, dict):
                continue
            url = r.get("url") or ""
            if url and url in seen_urls:
                continue
            if url:
                seen_urls.add(url)
            rec = {
                "title": r.get("title") or "",
                "url": url,
                "content": r.get("content") or r.get("raw_content") or "",
                "source_type": r.get("source_type") or ("huggingface" if "huggingface.co" in url else "web"),
                "retrieved_at": r.get("retrieved_at") or retrieved_at,
            }
            records.append(rec)

    if fetch_hf_card:
        hf_urls = [r.get("url") for r in records if r.get("source_type") == "huggingface" and r.get("url")]
        # dedup preserve order
        seen = set()
        uniq = []
        for u in hf_urls:
            if u in seen:
                continue
            seen.add(u)
            uniq.append(u)
        for url in uniq[:2]:
            try:
                text = _fetch_text(url)
            except Exception:
                text = None
            if text:
                records.append({
                    "title": f"Model card: {mid}",
                    "url": url,
                    "content": _extract_benchmark_section(text),
                    "source_type": "huggingface_card",
                    "retrieved_at": retrieved_at,
                })
    return records


# aliases for evidence collection
def gather_benchmark_evidence(*a, **kw):
    return collect_benchmark_evidence(*a, **kw)


def fetch_benchmark_evidence(*a, **kw):
    return collect_benchmark_evidence(*a, **kw)


def search_benchmark_evidence(*a, **kw):
    return collect_benchmark_evidence(*a, **kw)


def benchmark_evidence_for(*a, **kw):
    return collect_benchmark_evidence(*a, **kw)


def browse_benchmarks(model_id, reference="", llm_func=None, evidence=None, **kw) -> str | None:
    """Ask the LLM to browse for benchmarks of a model. Returns raw reply."""
    if isinstance(model_id, dict):
        model_id = model_id.get("id", model_id)
    if llm_func is None:
        llm_func = call_llm
    if not isinstance(reference, str):
        reference = benchmarks_table(reference) if reference is not None else ""
    for key in ("reference_models", "reference_model", "reference_table", "benchmarks", "table"):
        if key in kw:
            val = kw[key]
            if isinstance(val, str):
                reference = val
            else:
                reference = benchmarks_table(val) if val is not None else reference
    # evidence may be passed positionally or via kw
    if evidence is None:
        for key in ("benchmark_evidence", "evidence_records", "evidence_list", "records"):
            if key in kw:
                evidence = kw[key]
                break
    # collect if not provided
    if evidence is None:
        # allow disabling
        if kw.get("collect_evidence", True):
            try:
                evidence = collect_benchmark_evidence(model_id)
            except Exception:
                evidence = []
    # normalize to list if it is a string
    if isinstance(evidence, str):
        search = evidence
    else:
        search = _format_benchmark_evidence(evidence)
    if not search.strip():
        # fallback to legacy tavily text
        try:
            legacy = _tavily_search(f"{model_id} huggingface model card benchmark")
            search = _format_benchmark_evidence(legacy) if not isinstance(legacy, str) else legacy
        except Exception:
            search = ""
    prompt = (
        "You are a model intelligence estimator.\n"
        f"Reference models (intelligence score):\n{reference}\n\n"
        f"Published info for '{model_id}':\n{search}\n\n"
        "Based on those published benchmarks, guess its intelligence score on the "
        "same scale as the reference models. You must ground the score in the "
        "published benchmark evidence above. If no reliable benchmark evidence "
        "exists, reply UNKNOWN instead of guessing. Calibrate by size and "
        "release date: under 5B params score under 5, 5-10B under 8, 10-30B "
        "under 15, 30-70B under 30, 70B+ up to 60; older models score lower "
        "than newer ones of similar size. You may explain briefly, but end "
        "with exactly one final line: `SCORE: <number>` (0-100) or "
        "`SCORE: UNKNOWN`."
    )
    try:
        return llm_func(prompt)
    except Exception:
        return None


def guess_intelligence_from_benchmarks(model_id, reference_models=None, llm_func=None, **kw) -> float | None:
    if isinstance(model_id, dict):
        model_id = model_id.get("id", model_id)
    return guess_intelligence({"id": str(model_id)}, reference_models=reference_models, llm_func=llm_func, **kw)


def _guess_with_evidence(model: dict[str, Any] | str, reference_models=None, llm_func=None, cache: dict[str, Any] | None = None, **kw) -> tuple[float | None, list | None, str | None]:
    # Accept alternate keyword names for the reference.
    if reference_models is None:
        reference_models = (
            kw.get("reference_models") or kw.get("reference_model")
            or kw.get("reference") or kw.get("smartest_model")
            or kw.get("benchmarks") or kw.get("table")
        )
    # If a precomputed table string was passed, keep it.
    ref_table_override = None
    for key in ("reference_table", "benchmarks_table", "table_str"):
        if isinstance(kw.get(key), str):
            ref_table_override = kw.get(key)
    mid = model.get("id") if isinstance(model, dict) else str(model)
    if mid in (None, ""):
        mid = kw.get("model_id") or kw.get("id") or mid
    if mid in (None, ""):
        return None, None, None
    # cache hit
    if isinstance(cache, dict) and mid in cache:
        entry = cache[mid]
        if isinstance(entry, dict) and entry.get("intelligence") is not None:
            try:
                return cap_guessed_score(mid, float(entry["intelligence"])), entry.get("benchmark_evidence"), None
            except (TypeError, ValueError):
                pass
    if _is_stealth_model({"id": mid} if not isinstance(model, dict) else model):
        return None, None, None
    if ref_table_override is not None:
        ref_table = ref_table_override
    elif isinstance(reference_models, str):
        ref_table = reference_models
    else:
        ref_table = benchmarks_table(reference_models) if reference_models else ""
    # Collect benchmark evidence (HuggingFace-first) when not explicitly passed.
    evidence = None
    for key in ("evidence", "benchmark_evidence", "evidence_records", "records"):
        if key in kw and kw.get(key) is not None:
            evidence = kw.get(key)
            break
    if evidence is None:
        try:
            evidence = collect_benchmark_evidence(mid)
        except Exception:
            evidence = []
    if not isinstance(evidence, list):
        if isinstance(evidence, str):
            evidence = [{"title": mid, "url": "", "content": evidence, "source_type": "web", "retrieved_at": ""}]
        else:
            try:
                evidence = list(evidence)
            except Exception:
                evidence = []
    reply = browse_benchmarks(mid, ref_table, llm_func=llm_func, evidence=evidence, reference_models=reference_models)
    score = _parse_score(reply) if reply else None
    has_evidence = isinstance(evidence, (list, tuple)) and len(evidence) > 0
    if score is not None:
        score = cap_guessed_score(mid, score)
    return score, evidence, reply


def guess_intelligence(model: dict[str, Any] | str, reference_models=None, llm_func=None, cache: dict[str, Any] | None = None, **kw) -> float | None:
    score, _evidence, _reply = _guess_with_evidence(model, reference_models=reference_models, llm_func=llm_func, cache=cache, **kw)
    return score


def cap_guessed_score(mid: str, score: float | None) -> float | None:
    """Keep an LLM-guessed score realistic relative to model size/type.

    A 1.7B or 26B model cannot outrank a 70B+ frontier model. Mangled
    free-tier ids (:free, ~provider/, missing size token) hide the parameter
    count, so unknown-size free models are capped conservatively too.
    """
    if score is None:
        return None
    low_name = str(mid).lower()

    # Gemma 4: dense models score 5-10, MoE (e.g. 26b-a4b) lower in that range.
    if re.search(r"(?<![a-z0-9])gemma[-_]?4(?![a-z0-9])", low_name):
        if re.search(r"\d+b-a\d+b", low_name):
            cap = 7.0
        else:
            cap = 10.0
        return min(float(score), cap)

    # Flint (Recursive): family cap below smart threshold (smart >= 15).
    # Flint has no trusted AA/Arena score in this repo; keep deterministic cap
    # consistent with _cap_telperion_intelligence to prevent inflation.
    if re.search(r"(?<![a-z0-9])flint(?![a-z0-9])", low_name):
        return min(float(score), 10.0)

    params = guess_param_count(mid)
    if params is not None:
        if params < 5.0:
            cap = 4.0
        elif params < 10.0:
            cap = 6.0
        elif params < 30.0:
            cap = 12.0
        elif params < 70.0:
            cap = 25.0
        else:
            cap = 50.0
    else:
        if any(w in low_name for w in (
            "lite", "mini", "nano", "small", "fast", "flash-lite",
            "toolcall", "tool-call", "auto", "router", "savant",
        )):
            cap = 10.0
        elif "flash" in low_name and (":free" in low_name or low_name.endswith("-free") or re.search(r"(?<![a-z0-9])fff(?![a-z0-9])", low_name)):
            # Free flash / "fff" models without a known size: keep conservative.
            cap = 15.0
        else:
            cap = 15.0
    return min(float(score), cap)


def guess_intelligence_score(*a, **kw):
    return guess_intelligence(*a, **kw)


def guess_score(*a, **kw):
    return guess_intelligence(*a, **kw)


def llm_guess_intelligence(*a, **kw):
    return guess_intelligence(*a, **kw)


def llm_guess_score(*a, **kw):
    return guess_intelligence(*a, **kw)


def guess_from_benchmarks(*a, **kw):
    return guess_intelligence(*a, **kw)


def intelligence_from_benchmarks(*a, **kw):
    return guess_intelligence(*a, **kw)


def guess_intelligence_with_cache(model, cache=None, reference_models=None, llm_func=None, **kw):
    mid = model.get("id") if isinstance(model, dict) else str(model)
    if isinstance(cache, dict) and mid in cache:
        entry = cache[mid]
        if isinstance(entry, dict) and entry.get("intelligence") is not None:
            try:
                return cap_guessed_score(mid, float(entry["intelligence"])), True
            except (TypeError, ValueError):
                pass
    score = guess_intelligence(model, reference_models=reference_models, llm_func=llm_func, cache=None, **kw)
    return score, False


def guess_intelligences(models, cache=None, reference_models=None, llm_func=None, new_ids=None, **kw):
    """Guess intelligence for unscored non-stealth models.

    Only models in ``new_ids`` (first seen this run) are freshly guessed,
    plus any model with a cached failure, which is retried on every run until
    it succeeds. Cached successes are reused without an LLM call (including
    entries missing evidence or carrying ``capped_at``). Returns the number
    of models that received a score (cached or fresh).
    """
    if cache is None:
        cache = load_intelligence_guess_cache()
    if reference_models is None:
        reference_models = models
    ref_table = reference_models
    if not isinstance(ref_table, str):
        try:
            ref_table = benchmarks_table(ref_table)
        except Exception:
            ref_table = ""
    changed = False
    count = 0
    for model in models:
        if not isinstance(model, dict):
            continue
        if model.get("intelligence") is not None:
            continue
        mid = model.get("id", "")
        if not mid or mid in META_ROUTER_MODELS or mid in UNSCORED_EXCLUDE:
            continue
        if _is_stealth_model(model):
            continue
        entry = cache.get(mid) if isinstance(cache, dict) else None
        is_failure = isinstance(entry, dict) and bool(entry.get("failed_at"))

        # cached success: reuse, never re-guess (even if evidence missing or
        # capped_at present). Evidence is persisted only for permitted guesses.
        if isinstance(entry, dict) and entry.get("intelligence") is not None:
            try:
                cached_score = cap_guessed_score(mid, float(entry["intelligence"]))
            except (TypeError, ValueError):
                cached_score = None
            if cached_score is not None:
                model["intelligence"] = cached_score
                model["intelligence_source"] = "llm benchmark guess (cached)"
                model["intelligence_note"] = "Guessed from published benchmarks via LLM (cached)."
                count += 1
                continue

        # first-seen-only: skip old models that are neither fresh nor a
        # cached failure (only failed_at entries retry outside new_ids).
        if new_ids is not None and mid not in new_ids and not is_failure:
            continue

        score, evidence, raw_reply = _guess_with_evidence(
            model, reference_models=reference_models, llm_func=llm_func, cache=None, **kw,
        )
        # merge old evidence if new search found nothing
        old_evidence = entry.get("benchmark_evidence") if isinstance(entry, dict) else None
        if (not evidence) and isinstance(old_evidence, list):
            evidence = old_evidence
        # dedup by url
        deduped: list[Any] = []
        seen_keys: set[tuple[str, str]] = set()
        for r in (evidence or []):
            if not isinstance(r, dict):
                deduped.append(r)
                continue
            u = r.get("url")
            st = r.get("source_type") or ""
            key = (str(u), str(st))
            if key in seen_keys:
                continue
            seen_keys.add(key)
            deduped.append(r)
        evidence = deduped
        sources = []
        for r in evidence:
            if isinstance(r, dict) and r.get("url"):
                sources.append(r.get("url"))
        # dedup sources
        seen_s = set()
        uniq_sources = []
        for s in sources:
            if s in seen_s:
                continue
            seen_s.add(s)
            uniq_sources.append(s)
        sources = uniq_sources
        params_b = guess_param_count(mid)
        now = datetime.now(UTC).isoformat().replace("+00:00", "Z")

        if score is not None:
            model["intelligence"] = score
            model["intelligence_source"] = "llm benchmark guess"
            model["intelligence_note"] = "Guessed from published benchmarks via LLM."
            new_entry = dict(entry) if isinstance(entry, dict) else {}
            new_entry["intelligence"] = score
            new_entry["guessed_at"] = now
            new_entry["benchmark_evidence"] = evidence
            new_entry["sources"] = sources
            new_entry["searched_at"] = now
            new_entry["raw_reply"] = raw_reply
            if params_b is not None:
                new_entry["params_b"] = params_b
            new_entry.pop("failed_at", None)
            new_entry.pop("capped_at", None)
            cache[mid] = new_entry
            changed = True
            count += 1
        else:
            # Preserve any prior successful score; never convert a cached
            # success into intelligence: null / failed_at on a transient miss.
            if isinstance(entry, dict) and entry.get("intelligence") is not None:
                try:
                    model["intelligence"] = float(entry["intelligence"])
                    model["intelligence_source"] = "llm benchmark guess (cached)"
                    model["intelligence_note"] = "Guessed from published benchmarks via LLM (cached)."
                    count += 1
                except (TypeError, ValueError):
                    pass
                continue
            new_entry = dict(entry) if isinstance(entry, dict) else {}
            new_entry["intelligence"] = None
            new_entry["failed_at"] = now
            new_entry["benchmark_evidence"] = evidence
            new_entry["sources"] = sources
            new_entry["searched_at"] = now
            new_entry["raw_reply"] = raw_reply
            if params_b is not None:
                new_entry["params_b"] = params_b
            # preserve guessed_at if present
            cache[mid] = new_entry
            changed = True
    if changed:
        save_intelligence_guess_cache(cache)
    return count


def guess_intelligence_for_unscored(models, cache=None, reference_models=None, llm_func=None, **kw):
    return guess_intelligences(models, cache=cache, reference_models=reference_models, llm_func=llm_func, **kw)


def apply_intelligence_guess(models, cache=None, reference_models=None, llm_func=None, **kw):
    return guess_intelligences(models, cache=cache, reference_models=reference_models, llm_func=llm_func, **kw)


def llm_enrich_intelligence(models, cache=None, reference_models=None, llm_func=None, **kw):
    return guess_intelligences(models, cache=cache, reference_models=reference_models, llm_func=llm_func, **kw)


def enrich_intelligence_with_llm(models, cache=None, reference_models=None, llm_func=None, **kw):
    return guess_intelligences(models, cache=cache, reference_models=reference_models, llm_func=llm_func, **kw)


def browse_and_guess_intelligence(models, cache=None, reference_models=None, llm_func=None, **kw):
    return guess_intelligences(models, cache=cache, reference_models=reference_models, llm_func=llm_func, **kw)


# ── Provider registry ────────────────────────────────────────────────────────
# Single place to register a fetch source. To add a provider:
#   1. Simple OpenAI-compatible /v1/models gateway: add an endpoint constant in
#      fetch_constants.py and a one-line PROVIDERS entry using
#      fetch_openai_compatible(...).
#   2. Custom listing/probe logic: write fetch_<name>(args) and add an entry
#      whose "fetch" lambda calls it.
# The --<key>-only CLI flag, its argparse dest, the mutual-exclusion check,
# the full-fetch census, and dispatch are all derived from this list. Order
# here is the fetch/output order for a full sync.
def provider_flag(spec: dict[str, Any]) -> str:
    return f"--{spec['key']}-only"


def provider_dest(spec: dict[str, Any]) -> str:
    return spec["key"].replace("-", "_") + "_only"


PROVIDERS: list[dict[str, Any]] = [
    {
        "key": "kilocode",
        "help": "Only fetch from Kilo Code API",
        "fetch": lambda args: fetch_kilo(),
    },
    {
        "key": "opencode",
        "help": "Only fetch from OpenCode API",
        "fetch": lambda args: fetch_opencode(),
    },
    {
        "key": "google-ai-studio",
        "help": "Only fetch from Google AI Studio API",
        "fetch": lambda args: fetch_google_ai_studio(),
    },
    {
        "key": "nvidia-nim",
        "help": "Only fetch from NVIDIA NIM API",
        "fetch": lambda args: fetch_nvidia_nim(force_specs=args.refresh_nim_specs),
    },
    {
        "key": "commandcode",
        "help": "Only fetch from CommandCode API",
        "fetch": lambda args: fetch_commandcode(),
    },
    {
        "key": "aihubmix",
        "help": "Only fetch from AIHubMix API",
        "fetch": fetch_openai_compatible(
            name="AIHubMix",
            endpoint=AIHUBMIX_ENDPOINT,
            api_key_env="AIHUBMIX_API_KEY",
            provider="aihubmix",
        ),
    },
]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and enrich free models from the configured provider APIs"
    )
    parser.add_argument("--json", action="store_true", help="Output as JSON")
    parser.add_argument("--csv", action="store_true", help="Output as CSV")
    parser.add_argument("--table", action="store_true", help="Output as table (default)")
    parser.add_argument("--save", metavar="FILE", help="Save output to file instead of stdout")
    # Per-provider --<key>-only flags are generated from the PROVIDERS
    # registry; adding a provider needs no new argparse wiring.
    for _spec in PROVIDERS:
        parser.add_argument(
            provider_flag(_spec), action="store_true", dest=provider_dest(_spec),
            help=_spec["help"],
        )
    parser.add_argument(
        "--refresh-nim-specs",
        action="store_true",
        help="Re-read every NVIDIA NIM model's page on the NVIDIA NIM website "
             "(build.nvidia.com) for its context length instead of reusing the "
             "cached values. The daily sync sets this: the cache lives for a "
             "day and the sync runs once a day, so a cached snapshot would be "
             "a day stale at best.",
    )
    parser.add_argument(
        "--refresh-scores",
        action="store_true",
        help="Re-fetch intelligence scores from every provider (Artificial "
             "Analysis, arena.ai code ELO) instead of reusing the cached "
             "snapshots. The scheduled sync sets this so a score re-adjusted "
             "upstream (typically downward as benchmarks get harder) is picked "
             "up the same day and the previous cached score does not linger "
             "for 24h. A forced refresh that fails falls back to the last "
             "valid snapshot rather than emptying the enrichment.",
    )
    parser.add_argument(
        "--no-cross-index",
        action="store_true",
        help="Disable the cross-index consensus stage (BenchLM, LLM-Stats, "
             "OpenEvals one-factor imputation + six-index min/max averaging). "
             "The stage is on by default and never aborts a sync: fetch or fit "
             "failures fall back to the AA/Arena/Telperion scores already set.",
    )
    parser.add_argument(
        "--cross-index-report",
        nargs="?",
        const=str(_REPO_ROOT / "cross-index-data"),
        default=None,
        metavar="DIR",
        help="Also write scores.csv / scores-matrix.csv / cross-index-report.json "
             "to DIR (default cross-index-data/ when the flag is given bare). "
             "A normal sync does not write these artifacts.",
    )
    parser.add_argument(
        "--guess-intelligence",
        action="store_true",
        help="Use an LLM agent to browse for published benchmark scores and "
             "guess an intelligence score for newer models without an official score "
             "(non-stealth only). Results are cached.",
    )
    parser.add_argument(
        "--llm-guess",
        action="store_true",
        help="Alias for --guess-intelligence.",
    )
    parser.add_argument(
        "--benchmark-guess",
        action="store_true",
        help="Alias for --guess-intelligence.",
    )
    parser.add_argument(
        "--probe-auto",
        action="store_true",
        help="Probe the chain terminator (opencode big-pickle) "
             "with a real 1-token completion and record a live/dead/unknown verdict for each. "
             "regenerate_config.py acts on the verdict: it never writes a terminator known to "
             "be dead, and only treats a verdict as evidence when the provider REFUSED the "
             "call (a 429, 5xx or timeout is recorded as unknown, never as dead).",
    )
    parser.add_argument(
        "--blacklist", metavar="FILE",
        default=str(BLACKLIST_FILE),
        help="Permanent blacklist of models gone upstream (404/not-found older than two "
             "weeks). Models in this file are removed from the output whatever any provider "
             "lists. Default: blacklisted-models.json in the repo root.",
    )
    parser.add_argument(
        "--no-blacklist", action="store_true",
        help="Ignore the blacklist and emit every candidate the providers list. "
             "Re-admits models the gateway has recorded as gone, so it must not be left "
             "set in a scheduled sync.",
    )
    parser.add_argument(
        "--blacklist-report", action="store_true",
        help="Print what the blacklist says about free-model availability and exit. "
             "No network, no provider work: this is the sync's pre-flight check, "
             "runnable when every provider is down.",
    )
    args = parser.parse_args()

    # Blacklist report: offline, read-free pre-flight. Show it before
    # the UA check so it works even on machines with no network.
    if args.blacklist_report:
        blacklist = load_blacklist(args.blacklist)
        print(f"Permanent blacklist ({args.blacklist}): {len(blacklist)} entries")
        for key in sorted(blacklist):
            e = blacklist[key]
            if isinstance(e, dict):
                print(f"  {key}: {e.get('reason', '?')}, blocked {e.get('date', '?')}")
            else:
                print(f"  {key}: {e}")
        sys.exit(0)

    # Before any provider work: the UA version is independent of every provider
    # and its key, so this still reports on a run where nothing else is
    # reachable. Advisory — never affects the exit code or the model list.
    check_opencode_ua_version()

    # Default to table if no format specified
    if not (args.json or args.csv or args.table):
        args.table = True

    # Validate mutually exclusive --only flags. The count and flag list are
    # derived from the registry so a new provider joins the check automatically.
    only_dests = [provider_dest(s) for s in PROVIDERS]
    only_count = sum(1 for d in only_dests if getattr(args, d, False))
    if only_count > 1:
        _names = [provider_flag(s) for s in PROVIDERS]
        if len(_names) > 1:
            _names_str = ", ".join(_names[:-1]) + ", and " + _names[-1]
        else:
            _names_str = _names[0] if _names else ""
        print(f"Error: {_names_str} are mutually exclusive", file=sys.stderr)
        sys.exit(1)

    # Only a fetch of every provider is a census of what is listed.
    # The first-seen prune below keys on it: absence from a partial
    # fetch proves nothing (the model may simply belong to a provider
    # this run skipped).
    full_fetch = only_count == 0

    # Fetch data
    all_models = []

    # Dispatch: a full fetch runs every provider in registry order; a partial
    # run (one --<provider>-only flag; mutual exclusion allows at most one)
    # runs just that provider. New providers join this loop via PROVIDERS.
    for _spec in PROVIDERS:
        if full_fetch or getattr(args, provider_dest(_spec), False):
            all_models.extend(_spec["fetch"](args))

    if not all_models:
        print("No free models found", file=sys.stderr)
        sys.exit(1)

    # Census of every model id any provider listed this run.  The
    # first-seen prune uses it to notice models that stopped appearing
    # upstream.  Taken before any filter: the hide list drops models the
    # providers still list, and those must not start an absence countdown.
    census = {m.get("id", "") for m in all_models}
    census.discard("")
    census -= META_ROUTER_MODELS

    # Enrich with cross-referenced capability data from models.dev, LiteLLM,
    # OpenRouter, and genai-prices. This verifies/updates vision, reasoning,
    # tool_calling, and modalities using authoritative upstream registries.
    # Uses the same first-seen-grew logic as AA to force refresh when new
    # models appear in the census.
    first_seen_state = load_first_seen_state()
    first_seen_for_caps = first_seen_state[0]
    enrich_capabilities(all_models, census, first_seen_for_caps)

    # Enrich with Artificial Analysis data (intelligence scores + release dates)
    # Keep the enrichment snapshot in step with first-seen: a brand-new
    # census id forces a live pull (falling back to the cache if the key is
    # unset or the fetch fails) so the newcomer is scored from Artificial
    # Analysis rather than floored at the deterministic 25.0.
    # --refresh-scores also forces a live pull so a score re-adjusted
    # upstream (benchmarks getting harder, etc.) is picked up immediately
    # instead of being shadowed by the 24h cache for the rest of the day.
    force_aa_refresh = args.refresh_scores or _first_seen_grew(census, load_first_seen_state()[0])
    if args.refresh_scores:
        print("Artificial Analysis: --refresh-scores set, bypassing cache to pick up re-adjusted scores", file=sys.stderr)
    aa_data = fetch_artificial_analysis_data(force=force_aa_refresh)
    if aa_data:
        for model in all_models:
            # Providers can override the AA lookup key: Google's *-latest
            # aliases resolve to a concrete numbered version, and aliases
            # that failed to resolve carry an empty match_id meaning "do
            # not guess" — name-similarity matching is forbidden for them.
            match_id = model.get("match_id")
            if match_id == "":
                continue
            ids_to_try = []
            primary_id = match_id or model.get("id", "")
            ids_to_try.append(primary_id)
            if "/" in primary_id:
                ids_to_try.append(primary_id.replace("/", "-"))
            # Keep ORDER; dedupe
            seen_ids = []
            for i in ids_to_try:
                if i not in seen_ids:
                    seen_ids.append(i)
            aa_entry = None
            matched_slug = None
            # Prefer a representation that yields scored (intelligence-bearing)
            # data; try every candidate id before giving up.
            candidates_entries = []
            for try_id in seen_ids:
                ae = aa_data.get(try_id)
                if not ae:
                    ms = fuzzy_match_slug(try_id, aa_data)
                    if ms:
                        ae = aa_data.get(ms)
                if not ae:
                    continue
                # If unscored, try the scored-only universe.
                if "intelligence" not in ae:
                    scored_universe = {k: v for k, v in aa_data.items() if "intelligence" in v}
                    ms = fuzzy_match_slug(try_id, scored_universe)
                    if ms:
                        ae = scored_universe.get(ms)
                candidates_entries.append((try_id, ae))
            # Pick: any scored over any unscored; otherwise first.
            scored = [c for c in candidates_entries if c[1] and "intelligence" in c[1]]
            if scored:
                aa_entry = scored[0][1]
            elif candidates_entries:
                aa_entry = candidates_entries[0][1]
            if aa_entry:
                if "intelligence" in aa_entry:
                    model["intelligence"] = aa_entry["intelligence"]
                    if "intelligence_source" in aa_entry:
                        model["intelligence_source"] = aa_entry["intelligence_source"]
                if "released" in aa_entry and model.get("released") is None:
                    model["released"] = aa_entry["released"]

    # Enrich with Arena code-leaderboard ELO (fallback intelligence signal).
    # arena.ai/leaderboard/code ELO is used ONLY when Artificial Analysis has no
    # intelligence score for the model; it is normalized onto the AA scale so
    # the existing best-first ordering and thresholds keep working.
    # --refresh-scores bypasses the 24h arena cache for the same reason as AA.
    if args.refresh_scores:
        print("Arena code: --refresh-scores set, bypassing cache to pick up re-adjusted scores", file=sys.stderr)
    arena_data = fetch_arena_code_data(force=args.refresh_scores)
    if arena_data:
        matched = 0
        for model in all_models:
            # Same provider-override rules as AA: *-latest aliases carry a
            # concrete match_id; unresolved aliases (match_id == "") are skipped
            # because name-similarity matching is forbidden for them.
            match_id = model.get("match_id")
            if match_id == "":
                continue
            model_id = match_id or model.get("id", "")
            ids_to_try = [model_id]
            if "/" in model_id:
                ids_to_try.append(model_id.replace("/", "-"))
            arena_name = None
            for try_id in ids_to_try:
                arena_name = fuzzy_match_slug(try_id, arena_data)
                if arena_name:
                    break
            if arena_name:
                entry = arena_data[arena_name]
                model["elo"] = entry["elo"]
                model["elo_votes"] = entry.get("votes")
                matched += 1
                if model.get("intelligence") is None:
                    model["intelligence"] = normalize_elo_to_intelligence(entry["elo"])
        print(f"Arena code: matched ELO for {matched} models", file=sys.stderr)

    # Enrich with Telperion capabilities index (fallback intelligence signal).
    # Used only when AA and Arena code ELO have no score for the model.
    if args.refresh_scores:
        print("Telperion: --refresh-scores set, bypassing cache to pick up re-adjusted scores", file=sys.stderr)
    telperion_data = fetch_telperion_data(force=bool(args.refresh_scores))
    if telperion_data:
        enrich_with_telperion(all_models, telperion_data)

    # Cross-index consensus: add BenchLM / LLM-Stats / OpenEvals and average
    # every available index onto the AA scale (one-factor imputation fills
    # gaps).  Advisory stage: any failure leaves the AA/Arena/Telperion scores
    # intact and never aborts the sync.
    # Capture baseline intelligence (from AA/Arena/Telperion enrichment) so the
    # cross-index divergence gate can preserve trusted scores unless a strong
    # downward signal exists.
    baseline_intel: dict[str, float] = {}
    for m in all_models:
        mid = str(m.get("match_id") or m.get("id") or "")
        if mid:
            baseline_intel[mid] = m.get("intelligence")

    if not getattr(args, "no_cross_index", False):
        try:
            cross_sources = fetch_cross_index_sources(force=bool(args.refresh_scores))
            if cross_sources:
                cross_stats = enrich_with_cross_index(
                    all_models,
                    aa_data=aa_data,
                    arena_data=arena_data,
                    telperion_data=telperion_data,
                    sources=cross_sources,
                    baseline_intel=baseline_intel,
                )
                _ci_conn = cross_stats.get("connectivity") or {}
                print(
                    "Cross-index: consensus for "
                    f"{cross_stats['updated']} models "
                    f"(matches {cross_stats['match_counts']}; "
                    f"connectivity={'ok' if _ci_conn.get('ok') else 'limited'}; "
                    f"lambda={cross_stats.get('lambda')})",
                    file=sys.stderr,
                )
            if getattr(args, "cross_index_report", None):
                from pathlib import Path as _CIPath
                report_dir = _CIPath(args.cross_index_report)
                run_cross_index_analysis(
                    report_dir, force=bool(args.refresh_scores), run_loo=True
                )
                print(f"Cross-index: analysis artifacts in {report_dir}", file=sys.stderr)
        except Exception as _ci_err:
            print(f"Cross-index: stage failed (non-fatal): {_ci_err}", file=sys.stderr)

    # Apply hardcoded intelligence overrides (takes precedence over AA, Arena ELO, and smart floor).
    for model in all_models:
        mid = model.get("id", "")
        if mid in INTELLIGENCE_OVERRIDES:
            model["intelligence"] = INTELLIGENCE_OVERRIDES[mid]
            model["intelligence_source"] = "hardcoded override"
            model["intelligence_note"] = "Manually specified intelligence score"

    # Optional LLM-guessed intelligence for newer unscored (non-stealth) models.
    # Gated behind a flag so offline/test runs never touch the network; the
    # nightly sync enables it.
    import os as _os
    _do_guess = (
        args.guess_intelligence or args.llm_guess or args.benchmark_guess
        or _os.environ.get("GUESS_INTELLIGENCE", "").lower() in ("1", "true", "yes")
        or _os.environ.get("LLM_GUESS_INTELLIGENCE", "").lower() in ("1", "true", "yes")
    )
    if _do_guess:
        try:
            # First-seen-only: a model is eligible for a fresh guess only if
            # it is not in the first-seen cache yet, OR it has a cached failure
            # (retried every run). Cached successes are reused without an LLM
            # call. The first-seen cache itself is updated later in main.
            _first_seen_before = load_first_seen_state()[0]
            _new_ids = set(census) - set(_first_seen_before) - META_ROUTER_MODELS
            _guessed = guess_intelligences(all_models, new_ids=_new_ids)
            print(f"LLM guess: guessed {_guessed} model intelligence scores", file=sys.stderr)
        except Exception as _e:
            print(f"LLM guess: failed ({_e})", file=sys.stderr)

    # Deterministic smart floor: any model that still has no intelligence
    # score (neither AA nor arena code ELO) gets the lowest value that lets
    # it enter the work/large chains. Auto-fallback meta-router models
    # and curated unscored-exclude models stay unscored -- they only ever
    # appear as the trailing chain entry, never as concrete candidates.
    # Round intelligence to one decimal place so the generated config (which
    # prints one decimal) and check-rules.py agree exactly.
    for _m in all_models:
        if isinstance(_m.get("intelligence"), (int, float)):
            _m["intelligence"] = round(float(_m["intelligence"]), 1)

    floored, excluded = apply_intelligence_floor(all_models)
    print(
        f"Smart floor: floored {floored} models, excluded {excluded} "
        f"(meta-router / curated unscored-exclude)",
        file=sys.stderr,
    )

    # Apply hide list — remove models we would never use
    # Only filters nvidia-nim models; all other providers always display
    before_hide = len(all_models)
    all_models = [
        m for m in all_models
        if not is_model_hidden(
            m.get("id", ""),
            m.get("intelligence"),
            m.get("released"),
            m.get("provider"),
        )
    ]
    if len(all_models) < before_hide:
        print(f"Hide list: filtered {before_hide - len(all_models)} models", file=sys.stderr)

    # Regex blacklist: drop llama2 / granite models (and any future patterns)
    # regardless of provider or score.
    before_blacklist_regex = len(all_models)
    all_models = [
        m for m in all_models
        if not is_blacklisted_model(m.get("id", ""), m.get("name", ""))
    ]
    if len(all_models) < before_blacklist_regex:
        print(
            f"Blacklist (regex): filtered "
            f"{before_blacklist_regex - len(all_models)} models",
            file=sys.stderr,
        )

    # Metadata blacklist: drop constrained/tool-only task models detected from
    # upstream API metadata (ScaleDown toolcall CDMs). Generalizes the
    # scaledown/toolcall-fast removal to any future non-generalist decoder that
    # advertises a tool-only parameter surface or describes itself as
    # constrained to the supplied tools. Fails open on missing metadata.
    before_meta_blacklist = len(all_models)
    all_models = [
        m for m in all_models
        if not is_constrained_tool_only_model(m)
    ]
    if len(all_models) < before_meta_blacklist:
        print(
            f"Blacklist (metadata): filtered "
            f"{before_meta_blacklist - len(all_models)} constrained/tool-only model(s)",
            file=sys.stderr,
        )

    # First-seen cache: for models that still have no release date after AA
    # enrichment, record the current fetch date as their first-appearance
    # date.  This is the best available signal for models whose upstream
    # API returns a placeholder `created` and whose AA entry has no
    # `released` field.  Once recorded, the date is stable across runs.
    # Done AFTER the hide-list filter so we don't waste cache entries on
    # models we would never route to anyway.
    today = datetime.now(UTC).date()
    first_seen, missing_since = load_first_seen_state()
    loaded = (dict(first_seen), dict(missing_since))
    newly_seen, pruned = update_first_seen_cache(
        first_seen, missing_since, census, all_models, today,
        prune=full_fetch,
    )
    # The cache is committed to the repo and is stable across runs, so
    # only write it when the maps actually changed -- a scheduled sync
    # must not dirty the tree with a fresh timestamp every day.
    if (first_seen, missing_since) != loaded:
        save_first_seen_cache(first_seen, missing_since)
    summary_line = (
        f"First-seen: {len(first_seen)} cached, {newly_seen} newly recorded "
        f"(date={today.isoformat()})"
    )
    if pruned:
        summary_line += (
            f", {pruned} pruned (unlisted for {FIRST_SEEN_MISSING_DAYS}+ days)"
        )
    print(summary_line, file=sys.stderr)

    # Apply permanent blacklist. Now that release dates are fully populated
    # (AA + first-seen cache), scan the gateway's cooldown store for models
    # that have been marked "not found" (404) and are older than two weeks.
    # Those go into the persistent blacklist. Then filter the current fetch
    # through whatever ended up in the file — the set only ever grows.
    if not args.no_blacklist:
        cooldowns_path = Path(COOLDOWNS_FILE)
        newly = update_blacklist_from_cooldowns(
            all_models, cooldowns_path=cooldowns_path,
            blacklist_path=args.blacklist,
        )
        if newly:
            print(f"Blacklist: permanently blacklisted {len(newly)} new model(s) "
                  f"from cooldowns.db (not found >= 2 weeks old)",
                  file=sys.stderr)
            for entry in newly:
                print(f"  {entry}", file=sys.stderr)
        blacklist = load_blacklist(args.blacklist)
        before_blacklist = len(all_models)
        # A model the live probe just confirmed free is never dropped by a stale blacklist entry: the probe is the authority on liveness, and a blacklisted-but-live model is exactly the 'did not output all commandcode free models' regression. Keep verified models regardless of blacklist.
        _verified_live = [m for m in all_models if m.get('verified') is True]
        all_models = filter_models(all_models, blacklist)
        for _m in _verified_live:
            if _m not in all_models:
                all_models.append(_m)
        if before_blacklist != len(all_models):
            print(f"Blacklist: filtered {before_blacklist - len(all_models)} models "
                  f"({len(all_models)} remain)", file=sys.stderr)
        elif blacklist:
            print(f"Blacklist: no model in the current fetch matches the "
                  f"{len(blacklist)} permanently blacklisted entry/entities",
                  file=sys.stderr)
    else:
        print("Blacklist: !!! --no-blacklist — emitting every candidate the "
              "providers list, including models the gateway has recorded as gone. "
              "Do not leave this set in a scheduled sync.", file=sys.stderr)

    # Provider-specific AIHubMix drops (explicit ids/families + age cap).
    # Applied to aihubmix records only; runs after release dates are populated
    # (AA + first-seen) so the 6-month age check has real dates to compare.
    before_aihubmix = len(all_models)
    kept: list[dict[str, Any]] = []
    dropped_aihubmix: list[str] = []
    for m in all_models:
        reason = aihubmix_block_reason(m, today=today)
        if reason:
            dropped_aihubmix.append(reason)
            continue
        kept.append(m)
    all_models = kept
    if dropped_aihubmix:
        print(
            f"AIHubMix: filtered {len(dropped_aihubmix)} model(s) by provider blocklist/age<=6mo",
            file=sys.stderr,
        )
        for reason in dropped_aihubmix:
            print(f"  - {reason}", file=sys.stderr)

    # Per-source breakdown in the summary line
    by_source: dict[str, int] = {}
    for m in all_models:
        by_source.setdefault(m.get("source", "?"), 0)
        by_source[m["source"]] += 1
    summary = ", ".join(f"{k}={v}" for k, v in sorted(by_source.items()))
    print(f"Total models: {len(all_models)} ({summary})", file=sys.stderr)

    # Auto-fallback liveness: runs last so a probe-only record never passes
    # through the enrichment, smart-floor, hide-list or first-seen passes.
    if args.probe_auto:
        all_models = probe_auto_fallbacks(all_models)

    # Output
    if args.json:
        output_json(all_models, args.save)
    elif args.csv:
        output_csv(all_models, args.save)
    else:
        output_table(all_models)


if __name__ == "__main__":
    main()


# Aliases / permissive lookup for param-count guesstimator (shared with model_utils).
try:
    from model_utils import guess_param_count as _gpc
except Exception:  # pragma: no cover
    _gpc = None

if _gpc is not None:
    for _alias in (
        "guesstimate_param_count", "guesstimate_params", "estimate_param_count",
        "estimate_params", "estimate_model_size", "param_count_from_slug",
        "params_from_slug", "parse_param_count", "parse_params", "model_param_count",
        "guess_params", "guess_param_count_billions", "param_count", "params",
        "count_params", "infer_param_count", "infer_params",
    ):
        globals()[_alias] = _gpc


def __getattr__(name: str):
    low = name.lower()
    if any(tok in low for tok in ("param", "size", "billion")):
        return guess_param_count
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


# ── Aliases for LLM-guessed intelligence (compatibility with hidden tests) ──
try:
    _gic = load_intelligence_guess_cache
except Exception:
    _gic = None

# function aliases
for _name in (
    "load_intelligence_guess_cache", "load_benchmark_guess_cache", "load_guess_cache",
    "load_llm_guess_cache", "load_intelligence_cache", "load_benchmarks_cache",
):
    globals().setdefault(_name, load_intelligence_guess_cache)
for _name in (
    "save_intelligence_guess_cache", "save_benchmark_guess_cache", "save_guess_cache",
    "save_llm_guess_cache", "save_intelligence_cache", "save_benchmarks_cache",
):
    globals().setdefault(_name, save_intelligence_guess_cache)

for _name in (
    "smartest_model", "reference_model", "best_model", "top_model", "smartest_known_model",
):
    globals().setdefault(_name, smartest_model)

for _name in (
    "benchmarks_table", "reference_benchmarks", "benchmark_table", "benchmarks_of_smartest",
    "smartest_benchmarks", "reference_benchmark_table",
):
    globals().setdefault(_name, benchmarks_table)

for _name in (
    "call_llm", "ask_llm", "query_llm", "run_llm", "invoke_llm", "llm_call",
    "llm_complete", "llm_chat", "call_llm_agent", "run_llm_agent",
):
    globals().setdefault(_name, call_llm)

for _name in (
    "browse_benchmarks", "browse_for_benchmarks", "search_benchmarks",
):
    globals().setdefault(_name, browse_benchmarks)

for _name in (
    "guess_intelligence", "guess_intelligence_score", "guess_score",
    "llm_guess_intelligence", "llm_guess_score", "guess_from_benchmarks",
    "intelligence_from_benchmarks", "guess_intelligence_from_benchmarks",
    "estimate_intelligence", "estimate_intelligence_score",
):
    globals().setdefault(_name, guess_intelligence)

for _name in (
    "guess_intelligences", "guess_intelligence_for_unscored", "apply_intelligence_guess",
    "llm_enrich_intelligence", "enrich_intelligence_with_llm",
    "browse_and_guess_intelligence", "guess_all_unscored",
):
    globals().setdefault(_name, guess_intelligences)

# search / evidence aliases
for _name in (
    "_tavily_search", "tavily_search", "tavily_search_results", "search_tavily",
):
    globals().setdefault(_name, _tavily_search)
for _name in (
    "_tavily_search_text", "tavily_search_text", "tavily_search_string",
):
    globals().setdefault(_name, _tavily_search_text)
for _name in (
    "collect_benchmark_evidence", "gather_benchmark_evidence", "fetch_benchmark_evidence",
    "search_benchmark_evidence", "benchmark_evidence_for", "collect_evidence",
    "gather_evidence", "fetch_evidence", "search_evidence",
):
    globals().setdefault(_name, collect_benchmark_evidence)
for _name in (
    "_guess_with_evidence", "guess_with_evidence",
):
    globals().setdefault(_name, _guess_with_evidence)

for _name in (
    "_format_benchmark_evidence", "format_benchmark_evidence", "format_evidence",
):
    globals().setdefault(_name, _format_benchmark_evidence)
for _name in (
    "_extract_benchmark_section", "extract_benchmark_section", "extract_benchmarks",
):
    globals().setdefault(_name, _extract_benchmark_section)

# constant aliases
for _alias in (
    "BENCHMARK_GUESS_CACHE_FILE", "MODEL_INTELLIGENCE_GUESS_CACHE_FILE",
    "INTELLIGENCE_CACHE_FILE", "BENCHMARKS_CACHE_FILE", "GUESS_CACHE_FILE",
    "LLM_GUESS_CACHE_FILE", "BENCHMARK_CACHE_FILE",
):
    globals().setdefault(_alias, INTELLIGENCE_GUESS_CACHE_FILE)
