"""Utility helpers for the free-model fetch pipeline."""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from fetch_constants import (
    BACKOFF_BASE,
    FIRST_SEEN_CACHE_FILE,
    FIRST_SEEN_MISSING_DAYS,
    HEADERS,
    MAX_RETRIES,
    META_ROUTER_MODELS,
    TIMEOUT,
)


def fetch_json(
    url: str,
    attempt: int = 1,
    headers: dict[str, str] | None = None,
) -> dict[str, Any] | list[Any] | None:
    """Fetch JSON with retry on 429/5xx and timeout handling."""
    req = urllib.request.Request(url, headers=headers if headers is not None else HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        if e.code == 429 and attempt <= MAX_RETRIES:
            wait = BACKOFF_BASE ** attempt
            print(f"  429 rate-limited, retrying in {wait}s...", file=sys.stderr)
            time.sleep(wait)
            return fetch_json(url, attempt + 1, headers=headers)
        if 500 <= e.code < 600 and attempt <= MAX_RETRIES:
            wait = BACKOFF_BASE ** attempt
            print(f"  {e.code} server error, retrying in {wait}s...", file=sys.stderr)
            time.sleep(wait)
            return fetch_json(url, attempt + 1, headers=headers)
        print(f"  HTTP {e.code}: {e.reason} ({url})", file=sys.stderr)
        return None
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        if attempt <= MAX_RETRIES:
            wait = BACKOFF_BASE ** attempt
            print(f"  Network error, retrying in {wait}s: {e}", file=sys.stderr)
            time.sleep(wait)
            return fetch_json(url, attempt + 1, headers=headers)
        print(f"  Failed after {MAX_RETRIES} retries: {e}", file=sys.stderr)
        return None


def _fetch_text(url: str, headers: dict[str, str] | None = None, quiet_404: bool = False) -> str | None:
    """Fetch a URL as text (best-effort). Returns None on any failure."""
    req = urllib.request.Request(url, headers=headers if headers is not None else HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            return resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        # The catalog page fans out one request per NIM model and some of those
        # model ids do not have a page; a 404 is the expected "no page" answer,
        # not a fetch failure worth a line of stderr per model.
        if quiet_404 and e.code == 404:
            return None
        print(f"  HTTP {e.code}: {e.reason} ({url})", file=sys.stderr)
        return None
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
        print(f"  fetch failed ({url}): {e}", file=sys.stderr)
        return None


def _load_json_cache(cache_file: Path, ttl_hours: int) -> Any | None:
    """Load a JSON cache file if it exists and is still fresh.

    Returns the cached payload, or None when absent, expired or unreadable.
    Two on-disk shapes are accepted:

    * mappings are stored flat (``{"fetched_at": ..., "<key>": {...}, ...}``)
      and returned as-is; callers ignore the timestamp entry;
    * non-mapping payloads (the genai-prices provider list) are wrapped under
      ``data`` because the flat ``**data`` splat cannot represent a top-level
      list: ``{"fetched_at": ..., "data": [...]}``; the inner list is returned.
    """
    if not cache_file.exists():
        return None
    try:
        payload = json.loads(cache_file.read_text())
        if not isinstance(payload, dict):
            return None
        fetched_at = datetime.fromisoformat(
            str(payload.get("fetched_at", "")).replace("Z", "+00:00")
        )
        age = datetime.now(UTC) - fetched_at
        if age.total_seconds() > ttl_hours * 3600:
            return None
    except (json.JSONDecodeError, ValueError, OSError, TypeError):
        return None

    inner = payload.get("data")
    if isinstance(inner, list):
        return inner
    return payload


def _save_json_cache(cache_file: Path, data: Any) -> None:
    """Persist data to a JSON cache file with a timestamp.

    Mappings are stored flat (``{"fetched_at": ..., **data}``); any other
    payload (notably the top-level provider list from genai-prices) is
    wrapped under ``data`` so the mapping-only ``**data`` splat does not
    raise ``TypeError: 'list' object is not a mapping``. ``_load_json_cache``
    reads both shapes.
    """
    timestamp = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(data, dict):
        payload: dict[str, Any] = {"fetched_at": timestamp, **data}
    else:
        payload = {"fetched_at": timestamp, "data": data}
    cache_file.write_text(json.dumps(payload, indent=2))


def load_first_seen_state() -> tuple[dict[str, str], dict[str, str]]:
    """Load the first-seen cache, or ({}, {}) if absent/unreadable."""
    if not FIRST_SEEN_CACHE_FILE.exists():
        return {}, {}
    try:
        data = json.loads(FIRST_SEEN_CACHE_FILE.read_text())
        raw = data.get("first_seen", data)
        if not isinstance(raw, dict):
            return {}, {}
        out = {str(k): str(v) for k, v in raw.items() if isinstance(k, str) and isinstance(v, str)}
        raw_missing = data.get("missing_since", {})
        missing = (
            {str(k): str(v) for k, v in raw_missing.items()
             if isinstance(k, str) and isinstance(v, str)}
            if isinstance(raw_missing, dict)
            else {}
        )
        return out, missing
    except (json.JSONDecodeError, OSError):
        return {}, {}


def save_first_seen_cache(
    first_seen: dict[str, str],
    missing_since: dict[str, str],
) -> None:
    """Persist the first-seen cache and the absence countdown."""
    payload = {
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "first_seen": dict(sorted(first_seen.items())),
        "missing_since": dict(sorted(missing_since.items())),
    }
    FIRST_SEEN_CACHE_FILE.write_text(json.dumps(payload, indent=2))


def update_first_seen_cache(
    first_seen: dict[str, str],
    missing_since: dict[str, str],
    census: set[str],
    models: list[dict[str, Any]],
    today: date,
    prune: bool = True,
) -> tuple[int, int]:
    """Record first-seen dates and prune models absent for a month."""
    newly_seen = 0
    pruned = 0

    if prune:
        for mid in list(missing_since):
            if mid in census:
                del missing_since[mid]
        for mid in first_seen:
            if mid not in census:
                missing_since.setdefault(mid, today.isoformat())
        for mid in list(missing_since):
            try:
                since = datetime.strptime(missing_since[mid], "%Y-%m-%d").date()
            except ValueError:
                continue
            if (today - since).days >= FIRST_SEEN_MISSING_DAYS:
                first_seen.pop(mid, None)
                del missing_since[mid]
                pruned += 1

    for model in models:
        mid = model.get("id", "")
        if not mid or mid in META_ROUTER_MODELS:
            continue
        if model.get("released") is not None:
            continue

        provider_released = model.get("provider_released")
        if provider_released:
            model["released"] = provider_released
            model["released_source"] = "provider listing"
            continue

        if mid in first_seen:
            model["released"] = first_seen[mid]
            model["released_source"] = "first-seen cache"
        else:
            first_seen[mid] = today.isoformat()
            model["released"] = today.isoformat()
            model["released_source"] = "first-seen (this run)"
            newly_seen += 1

    return newly_seen, pruned


def _first_seen_grew(census: set[str], first_seen: dict[str, str]) -> bool:
    """True if the census contains a brand-new model id."""
    return bool(census - META_ROUTER_MODELS - set(first_seen))
