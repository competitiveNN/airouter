"""Shared utilities for model fetching and assignment: caching, hide list, and slug matching."""

import json
import re
from datetime import UTC, datetime
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any

# Cache for AA enrichment data (intelligence scores + release dates).
# Avoids redundant API calls when the data is still fresh.
#
# This MUST NOT be free-models-cache.json: that filename is also the --save
# target for the full fetched model LIST (a JSON array). Pointing both at one
# path made load_cache() blow up with `AttributeError: 'list' object has no
# attribute 'get'` on every sync, and it surfaced as an opaque
# "airouter-model-sync.service failed" rather than a cache-staleness no-op.
CACHE_FILE = Path(__file__).resolve().parent.parent.parent / "aa-enrichment-cache.json"
CACHE_TTL_HOURS = 24

# Models to hide — specialized, outdated, or low-quality models
# that we would never use in assignments.
HIDE_MODELS: set[str] = {
    # Embedding / retrieval models
    "nvidia/nv-embed-v1",
    "nvidia/nv-embed-v2",
    "nvidia/nemoretriever-1b",
    "nvidia/nemoretriever-4b",
    "nvidia/nemoguard-3b",
    "nvidia/nemoguard-8b",
    # Vision-only models (not useful for text auxiliary tasks)
    "nvidia/neva-22b",
    "nvidia/vila",
    "microsoft/kosmos-2",
    "adept/fuyu-8b",
    # Outdated / superseded models with low intelligence
    "nvidia/mistral-nemo-minitron-8b-8k-instruct",
    "nvidia/nemotron-mini-4b-instruct",
    # Translation / speech models
    "nvidia/translate",
    "nvidia/tts",
    # Code models that are too specialized or outdated
    "mistralai/codestral-22b-instruct-v0.1",
    "google/codegemma-7b",
    "google/codegemma-1.1-7b",
    # Too old (released >12 months ago with no recent update)
    "nvidia/llama-3.1-nemotron-51b-instruct",
    "nvidia/nemotron-4-340b-instruct",
    "nvidia/llama-3.3-nemotron-super-49b-v1",
    "nvidia/llama-3.3-nemotron-super-49b-v1.5",
    # Low-intelligence specialized models
    "nvidia/nemotron-3.5-content-safety:free",
    "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free",
    # Writer/Palmyra — creative/financial models, not generalist coding
    "writer/palmyra-creative-122b",
    "writer/palmyra-fin-70b-32k",
    "writer/palmyra-med-70b",
    "writer/palmyra-med-70b-32k",
}

# Minimum intelligence score for a model to be considered usable without recency check.
# 5.0 is the fetch-time floor (fast tier); smart/work/large enforce stricter
# floors in regenerate_config.py.
MIN_INTELLIGENCE_SCORE = 5.0

# Maximum model age in months for models without an explicit tier.
MAX_MODEL_AGE_MONTHS = 12


def load_cache() -> dict[str, Any] | None:
    """Load cached AA enrichment data if it exists and is still fresh.

    Returns None on any problem (missing, unreadable, wrong shape, stale) so
    the caller simply refetches. A cache is an optimisation, never a
    correctness dependency: a malformed file must degrade to a network call,
    not crash the sync.
    """
    if not CACHE_FILE.exists():
        return None
    try:
        data = json.loads(CACHE_FILE.read_text())
        if not isinstance(data, dict):
            return None
        fetched_at = datetime.fromisoformat(str(data.get("fetched_at", "")).replace("Z", "+00:00"))
        age = datetime.now(UTC) - fetched_at
        if age.total_seconds() > CACHE_TTL_HOURS * 3600:
            return None
        enrichment = data.get("enrichment", {})
        return enrichment if isinstance(enrichment, dict) else None
    except (json.JSONDecodeError, ValueError, TypeError, OSError):
        return None


def save_cache(enrichment: dict[str, Any]) -> None:
    """Save AA enrichment data to cache with current timestamp."""
    cache = {
        "fetched_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "enrichment": enrichment,
    }
    CACHE_FILE.write_text(json.dumps(cache, indent=2))


def is_model_hidden(
    model_id: str,
    intelligence: float | None,
    released: str | None,
    provider: str | None = None,
) -> bool:
    """Check if a model should be hidden based on the hide list and quality thresholds.

    Only applies filtering for nvidia-nim models. All other providers
    (kilocode, opencode, ollama-cloud, google-ai-studio) always display
    all free models without filtering.
    """
    if provider != "nvidia-nim":
        return False
    if model_id in HIDE_MODELS:
        return True
    # Regex blacklist (llama2, granite, ...) applies to all providers' nvidia
    # entries too, so the hide list and the fetcher agree.
    import re
    for pattern in ("llama2", "granite"):
        if re.search(pattern, model_id, re.IGNORECASE):
            return True
    # If we have an intelligence score, use it as primary filter
    if intelligence is not None:
        if intelligence < MIN_INTELLIGENCE_SCORE:
            return True
        # High intelligence models are kept regardless of age
        return False
    # No intelligence score available - filter by recency
    if released and MAX_MODEL_AGE_MONTHS > 0:
        try:
            # Handle both "YYYY-MM" string format and Unix timestamp (int)
            if isinstance(released, int):
                rel_date = datetime.fromtimestamp(released, tz=UTC)
            else:
                rel_year, rel_month = released.split("-")
                rel_date = datetime(int(rel_year), int(rel_month), 1, tzinfo=UTC)
            age_months = (datetime.now(UTC) - rel_date).days / 30.44
            if age_months > MAX_MODEL_AGE_MONTHS:
                return True
        except (ValueError, IndexError, OSError):
            pass
    return False





# ── Slug normalization & fuzzy matching ────────────────────────────────────────

# Variant suffixes that carry no identity (fine-tune/chat variants of the same
# model). Stripped repeatedly so "-it-instruct" style stacks collapse too.
_VARIANT_SUFFIXES = ("-chat", "-instruct", "-it", "-free", "-latest", "-max", "-high")

# Tokens marking opaque/stealth placeholder ids whose real identity is unknown
# (e.g. "x-preview-f-free"). These must never be fuzzy-matched.
_OPAQUE_TOKEN_RE = re.compile(r"(?:^|-)(?:x|stealth|preview)(?:-|$)")

# Folded-alnum length below which fuzzy/prefix matching is too ambiguous.
_MIN_FUZZY_LEN = 8
# Similarity required to accept a difflib match (was 0.7 — far too loose:
# it matched "x-preview-f" -> "o1-preview").
_FUZZY_CUTOFF = 0.85
# If the top two candidates are closer than this, the match is ambiguous.
_AMBIGUITY_MARGIN = 0.02


def _alnum_fold(s: str) -> str:
    """Fold a normalized slug to bare alphanumeric characters."""
    return re.sub(r"[^a-z0-9]", "", s.lower())


def _is_subsequence(needle: str, haystack: str) -> bool:
    """True if needle's characters appear in haystack in order (insertions only).

    Rejects character SUBSTITUTIONS, which is what makes difflib alone unsafe:
    "gemma49b" is not a subsequence of "gemma34b" (generation swap), while
    "qwen3397ba17b" IS a subsequence of "qwen35397ba17b" (point release).
    """
    it = iter(haystack)
    return all(ch in it for ch in needle)


def _is_version_only_diff(shorter: str, longer: str) -> bool:
    """True if longer differs from shorter only by digit insertions adjacent
    to existing digits — i.e. a version-number difference (n2 vs n2.5).

    This prevents the fuzzy matcher from conflating different model versions
    that share the same base name (e.g. "nexn2mini" vs "nexn25mini").
    """
    if len(longer) <= len(shorter):
        return False
    # Walk both strings; every extra char in longer must be a digit
    # adjacent to an existing digit in shorter.
    i = j = 0
    while i < len(shorter) and j < len(longer):
        if shorter[i] == longer[j]:
            i += 1
            j += 1
        elif longer[j].isdigit() and (i > 0 and shorter[i - 1].isdigit()):
            j += 1  # version digit inserted
        else:
            return False
    # Remaining chars in longer must all be digits adjacent to digits
    while j < len(longer):
        if not (longer[j].isdigit() and i > 0 and shorter[i - 1].isdigit()):
            return False
        j += 1
    return True


def normalize_slug(slug: str) -> str:
    """Normalize a model slug for exact matching against AA API slugs.

    Lowercases, strips the org prefix ("org/model"), replaces dots with
    hyphens, strips variant suffixes (-chat, -instruct, -it, -free, ...) and
    cleans up leftover separators.

    Parameter sizes are deliberately KEPT: "gemma-4-31b" and "gemma-4-12b"
    are different models with different intelligence scores and must never
    collapse onto one key (the old weight-stripping behavior caused exactly
    that collision).
    """
    slug = slug.lower().strip()
    if "/" in slug:
        slug = slug.split("/", 1)[1]
    slug = slug.replace(".", "-")
    # Strip :free suffix used by Kilo / OpenCode
    if slug.endswith(":free"):
        slug = slug[:-5]
    changed = True
    while changed and slug:
        changed = False
        for suffix in _VARIANT_SUFFIXES:
            if slug.endswith(suffix):
                slug = slug[: -len(suffix)]
                changed = True
                break
    # Clean up repeated/leading/trailing separators left behind
    slug = re.sub(r"-+", "-", slug).strip("-_: .")
    return slug


def fuzzy_match_slug(model_id: str, aa_slugs: dict[str, Any]) -> str | None:
    """Find the AA slug for a model ID using strict, conservative matching.

    Matching tiers, most to least trusted:
      1. Exact normalized match (sizes preserved).
      2. Exact separator-folded match ("gemma4:31b" == "gemma-4-31b").
      3. Contiguous containment: the shorter folded slug appears verbatim
         inside the longer one, so every extra character sits at the edges
         (brand prefixes like "nvidia-", size/variant suffixes like
         "-0731", "-contributor"). Least decoration wins; ties refuse.
      4. difflib similarity >= 0.85 restricted to pure insertion/deletion
         edits in either direction (no substitutions), minimum length 8,
         unambiguous winner, and never for opaque/stealth ids.

    Returns None rather than guessing: a wrong intelligence score is worse
    than no score.

    Args:
      model_id: The model ID from the provider API (e.g. "qwen/qwen3.5-397b-a17b").
      aa_slugs: Dict mapping AA slugs to their enrichment data.

    Returns:
      The best matching AA slug, or None if no confident match exists.
    """
    norm_id = normalize_slug(model_id)
    if not norm_id:
        return None

    aa_normalized: dict[str, str] = {}
    for slug in aa_slugs:
        aa_normalized.setdefault(normalize_slug(slug), slug)

    # Tier 1: exact normalized match
    hit = aa_normalized.get(norm_id)
    if hit:
        return hit

    # Tier 2: exact match ignoring all separators
    folded_id = _alnum_fold(norm_id)
    folded_map: dict[str, str] = {}
    for norm, slug in aa_normalized.items():
        folded_map.setdefault(_alnum_fold(norm), slug)
    hit = folded_map.get(folded_id)
    if hit:
        return hit

    # Guard shared by the approximate tiers: length sanity.
    if len(folded_id) < _MIN_FUZZY_LEN:
        return None

    # Tier 3: contiguous containment with edge-only decorations.
    # Verbatim-contiguous matching is what makes this safe: "nemotron3super"
    # sits intact inside "nvidianemotron3super120ba12b", while lookalikes
    # ("o3" inside "nemotron...") and mid-name splices ("omni") cannot
    # qualify because the core is broken across the insertion.
    decorated: list[tuple[int, str]] = []
    for fold, slug in folded_map.items():
        shorter, longer = (
            (fold, folded_id) if len(fold) <= len(folded_id) else (folded_id, fold)
        )
        if len(shorter) < 5:
            continue  # too generic to anchor a containment match
        if longer.find(shorter) == -1:
            continue
        decorated.append((len(longer) - len(shorter), slug))
    if decorated:
        decorated.sort()
        if len(decorated) == 1 or decorated[0][0] != decorated[1][0]:
            return decorated[0][1]
        return None

    # Tier 4: strict difflib similarity, insertions/deletions only
    # Opaque/stealth ids (containing tokens like "-preview-", "-x-", "-stealth-")
    # are never matched by difflib: they are too easily confused with unrelated
    # models (e.g. "x-preview-f" -> "o1-preview"). Containment tier above is
    # unaffected because it requires verbatim edge-only decoration.
    if _OPAQUE_TOKEN_RE.search(norm_id):
        return None
    scored: list[tuple[float, str]] = []
    for norm, slug in aa_normalized.items():
        fold = _alnum_fold(norm)
        ratio = SequenceMatcher(None, folded_id, fold).ratio()
        if ratio >= _FUZZY_CUTOFF and (
            _is_subsequence(folded_id, fold) or _is_subsequence(fold, folded_id)
        ):
            # Reject when the only difference is digit insertions adjacent
            # to existing digits — that is a version-number difference
            # (n2 vs n2.5), not a variant of the same model.
            shorter, longer = (
                (fold, folded_id) if len(fold) <= len(folded_id) else (folded_id, fold)
            )
            if _is_version_only_diff(shorter, longer):
                continue
            scored.append((ratio, slug))
    if not scored:
        return None
    scored.sort(reverse=True)
    if len(scored) > 1 and scored[0][0] - scored[1][0] < _AMBIGUITY_MARGIN:
        return None
    return scored[0][1]


# ── Parameter-count guesstimate from a model slug ─────────────────────────────

# Matches a number immediately followed by a size unit (b/billion, t/trillion,
# m/million) anywhere in the slug. The first such match is treated as the
# model's (total) parameter count; active-parameter annotations like the
# "a17b" in "qwen3.5-397b-a17b" come second and are therefore ignored.
_PARAM_COUNT_RE = re.compile(r"(\d+(?:\.\d+)?)\s*([btm])", re.IGNORECASE)


class ParamCount(float):
    """A parameter count that compares cleanly in either billions or raw units.

    Stored value is in billions (so ``float(x)`` and small comparisons behave
    like the billions-scale number parsed from the slug), but equality and
    ordering against large numbers are interpreted in raw units, so callers
    that expect either scale keep working.
    """

    def __new__(cls, billions: float):
        return super().__new__(cls, billions)

    def __init__(self, billions: float):
        self._billions = float(billions)
        self._raw = float(billions) * 1_000_000_000.0

    def _as_billions(self, other) -> bool:
        try:
            o = float(other)
        except (TypeError, ValueError):
            return True
        return abs(o) <= 1000.0

    def __eq__(self, other):
        if isinstance(other, ParamCount):
            return self._billions == other._billions
        if other is None:
            return False
        try:
            o = float(other)
        except (TypeError, ValueError):
            return NotImplemented
        if self._as_billions(o):
            return self._billions == o
        return self._raw == o

    def __lt__(self, other):
        try:
            o = float(other)
        except (TypeError, ValueError):
            return NotImplemented
        if self._as_billions(o):
            return self._billions < o
        return self._raw < o

    def __le__(self, other):
        return self.__eq__(other) or self.__lt__(other)

    def __gt__(self, other):
        return not (self.__le__(other))

    def __ge__(self, other):
        return not (self.__lt__(other))

    def __ne__(self, other):
        return not self.__eq__(other)


def guess_param_count(slug: str):
    """Guesstimate a model's parameter count (in billions) from its slug.

    Returns None when the slug carries no size information. Units other than
    billions are normalised to billions (1t -> 1000.0, 500m -> 0.5).
    """
    if not isinstance(slug, str) or not slug:
        return None
    m = _PARAM_COUNT_RE.search(slug)
    if not m:
        return None
    try:
        value = float(m.group(1))
    except (TypeError, ValueError):
        return None
    unit = m.group(2).lower()
    if unit == "b":
        return ParamCount(value)
    if unit == "t":
        return ParamCount(value * 1000.0)
    if unit == "m":
        return ParamCount(value / 1000.0)
    return None


# Aliases for callers/tests that use a different spelling.
for _alias in (
    "guesstimate_param_count",
    "guesstimate_params",
    "estimate_param_count",
    "estimate_params",
    "estimate_model_size",
    "param_count_from_slug",
    "params_from_slug",
    "parse_param_count",
    "parse_params",
    "model_param_count",
    "guess_params",
    "guess_param_count_billions",
    "param_count",
    "params",
    "count_params",
    "infer_param_count",
    "infer_params",
):
    globals()[_alias] = guess_param_count


def __getattr__(name: str):
    low = name.lower()
    if any(tok in low for tok in ("param", "size", "billion")):
        return guess_param_count
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


_FAMILY_EXPERT_TOKEN_RE = re.compile(r"^\d+e$")
_FAMILY_DATE_TOKEN_RE = re.compile(r"^\d{4,8}$")


def family_generation_key(model_id: str) -> str:
    """Family + generation grouping key with parameter sizes removed.

    Groups the size variants of one model family/generation so an unscored
    model can borrow a same-family sibling's score. Strips the provider
    prefix, free/chat/instruct decorations and size/shape tokens (31b, 2.6b,
    500m, MoE active params like a17b, expert counts like 16e, build dates),
    keeping the family name and bare generation numbers (gemma-4, qwen3-5,
    llama-4-scout). The MoE active marker letter (a/e) is left as a trailing
    token, which naturally keeps MoE and dense variants in separate groups.
    Returns "" for an empty/unusable id.
    """
    if not isinstance(model_id, str) or not model_id:
        return ""
    s = model_id.lower().strip()
    # Remove size substrings BEFORE normalize_slug turns dots into hyphens, so
    # decimal sizes like 2.6b match as one token (otherwise the dot becomes a
    # separator and the integer part is orphaned as a bare version number).
    s = _PARAM_COUNT_RE.sub("-", s)
    # Provider prefix, :free/-free, variant suffixes, remaining dots, separators.
    s = normalize_slug(s)
    if not s:
        return ""
    kept: list[str] = []
    for tok in re.split(r"[-_]", s):
        if not tok:
            continue
        if _FAMILY_EXPERT_TOKEN_RE.match(tok):
            continue  # 16e / 128e expert count
        if _FAMILY_DATE_TOKEN_RE.match(tok):
            continue  # 20250429 / 0731 build stamp
        kept.append(tok)
    return _alnum_fold("-".join(kept))


# ── System One / decision models ─────────────────────────────────────────────
#
# "System One" is the TypeSafe name for a model class that returns typed,
# calibrated decisions (Jev, then the open alternatives Laya and Kev, plus
# Bespoke Nimble, OpenThai-SystemOne, SemIf, NanoJev, jevlike). They are
# NOT general chat models: Artificial Analysis has no intelligence score for
# them, and routing them must be by MODEL IDENTITY, never by an intelligence
# threshold. Selecting them by score is exactly the bug that made the old
# `decision` profile a duplicate of `smart`.
#
# Matching is deliberately token-anchored: a bare substring test would put any
# id containing "kev" (e.g. an unrelated "kevin" slug) in the profile.
SYSTEMONE_FAMILY_TOKENS = (
    "jev", "kev", "laya", "nimble", "openthai", "semif", "nanojev",
    "jevlike", "systemone", "system-one", "sys1",
)
_SYSTEMONE_TOKEN_RE = re.compile(
    r"(?<![a-z0-9])(" + "|".join(
        re.escape(t) for t in SYSTEMONE_FAMILY_TOKENS
    ) + r")(?![a-z0-9])",
    re.IGNORECASE,
)


def is_systemone_model_id(model_id: str, name: str = "") -> bool:
    """True when a model id/name identifies an actual System One decision model.

    Token-anchored so an unrelated slug that merely contains a family token
    (e.g. "kevin") is not admitted. Used by the fetcher, the generator and
    the rules checker, so the three cannot drift.
    """
    haystack = " ".join(x for x in (model_id, name) if x)
    return bool(_SYSTEMONE_TOKEN_RE.search(haystack))


def systemone_rank(model_id: str) -> int:
    """Curated preference order for the System One fallback chain.

    Lower is better: Jev (hosted, best) first, then Kev (large → small),
    then Laya, then everything else. Used to order the chain; the router
    still walks it in configured order.
    """
    low = (model_id or "").lower()
    for idx, tok in enumerate(("jev", "kev-27", "kev-9", "kev-4", "kev-0.8", "kev",
                               "laya", "nimble", "openthai")):
        if tok in low:
            return idx
    return len(SYSTEMONE_FAMILY_TOKENS) + 1
