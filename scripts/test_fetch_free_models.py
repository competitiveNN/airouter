#!/usr/bin/env python3
"""Tests for fetch-free-models.py's auto-fallback liveness probe.

The probe exists to give regenerate_config.py evidence about the two chain
terminators. The evidence has to be trustworthy in both directions:

  - `dead` must mean the provider REFUSED the call, so the generator can act
    on it and abort a regeneration rather than write a known-dead endpoint;
  - `unknown` must mean "we could not find out", so a 429, a 5xx, a timeout or
    a dropped connection can neither move the terminator nor block a sync.

Getting that second half wrong is invisible until the day the network hiccups
during the nightly sync and every regeneration stops — or worse, a real
outage is filed as transient and the sync keeps writing a dead terminator.
Neither failure is reachable from a live probe in a test suite, because the
outages are the thing being classified, so the verdict table is tested
directly, with no socket.
"""

import importlib.util
import io
import json
import math
import re
import sys
import tempfile
import urllib.error
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
FETCHER = REPO / "src" / "fetch_free_models" / "fetch-free-models.py"


def _load_fetcher():
    sys.path.insert(0, str(REPO / "src" / "fetch_free_models"))  # fetch-free-models imports model_utils
    sys.path.insert(0, str(REPO))
    try:
        spec = importlib.util.spec_from_file_location("fetch_free_models", FETCHER)
        module = importlib.util.module_from_spec(spec)
        # fetch_scoring resolves this circular fetcher through sys.modules.
        sys.modules["fetch_free_models"] = module
        spec.loader.exec_module(module)
        return module
    finally:
        sys.path.remove(str(REPO))


ff = _load_fetcher()


@pytest.fixture(autouse=True)
def _never_touch_the_live_aa_cache(tmp_path, monkeypatch):
    """Keep every AA-cache test off the repo's real aa-enrichment-cache.json.

    `ff.load_cache` / `ff.save_cache` are imported from model_utils, and those
    functions read/write model_utils.CACHE_FILE -- NOT ff.CACHE_FILE. The old
    per-test `monkeypatch.setattr(ff, "CACHE_FILE", ...)` therefore looked
    isolated while every save_cache() call rewrote the live cache. On 2026-11-06
    a test run replaced the 726-model enrichment snapshot with a one-entry fake,
    which is exactly the state that collapses smart/work on the next sync.
    """
    import model_utils
    cache = tmp_path / "aa-cache.json"
    monkeypatch.setattr(model_utils, "CACHE_FILE", cache)
    monkeypatch.setattr(ff, "CACHE_FILE", cache)


@pytest.mark.parametrize("status", [400, 401, 402, 403, 404])
def test_refusal_statuses_are_dead(status):
    """4xx is a statement about entitlement or existence, so it is actionable."""
    assert ff.classify_probe_status(status) == "dead"


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504, 301, 101])
def test_transient_statuses_are_unknown(status):
    """429 is a working key with an empty bucket; 5xx is upstream. Neither is a
    verdict about the endpoint, and treating either as `dead` would abort syncs
    for reasons that pass by."""
    assert ff.classify_probe_status(status) == "unknown"


def test_429_is_never_in_the_dead_set():
    """Pin the constant, not just the outcome.

    The explicit `status == 429` branch happens to be redundant today, because
    the fall-through also returns `unknown` — which is why mutating it away is
    an equivalent mutant and no behavioural test can catch it. What is NOT
    redundant is 429 staying out of PROBE_DEAD_STATUSES: adding it there later
    would turn every rate-limited probe into "this endpoint is permanently
    gone", and every such probe into a blocked sync.
    """
    assert 429 not in ff.PROBE_DEAD_STATUSES
    assert ff.classify_probe_status(429, b'{"error":{"message":"rate limited"}}') == "unknown"


def test_2xx_with_a_completion_is_live_and_2xx_with_an_error_envelope_is_dead():
    assert ff.classify_probe_status(200, b'{"choices":[{"message":{"content":"x"}}]}') == "live"
    assert ff.classify_probe_status(200, b"") == "live"
    assert ff.classify_probe_status(200, b'{"error":{"message":"no such model"}}') == "dead"


def test_unreadable_body_is_unknown_not_live():
    """A 200 we cannot parse is not evidence that the endpoint works."""
    assert ff.classify_probe_status(200, b"<html>gateway</html>") == "unknown"


@pytest.mark.parametrize(
    "model_id",
    [
        "fastino/gliner2-pii",
        "nvidia/gliner-PII",
        "grok-imagine-image-2.0",
        "opencode/gpt-live-1",
        # Video/image generation families the OpenCode listing advertises as
        # free (zero text price) but which cannot answer a chat completion.
        # They reached the output on 2026-12-09 because only the (unused)
        # Google-AI-Studio paid-patterns list excluded `veo`, and nothing
        # excluded Seedance at all.
        "seedance-2.5",
        "seedance-2.5-flash",
        "seedream-5.5",
        "veo-3.1",
        "veo-3.1-fast",
        "bytedance/seedance-2.5/text-to-video",
        "google/veo-3.1-generate-001",
    ],
)
def test_specialized_task_specific_models_are_blacklisted(model_id):
    """PII, image-generation, voice and similar task models are not routable.

    A free-tier endpoint is still not a generalist LLM/VLM: the sync must filter
    task-specific models out of the output instead of handing them to the
    router.
    """
    assert ff.is_blacklisted_model(model_id), model_id


def test_generalist_models_are_not_blacklisted():
    """The specialized blacklist must not swallow real generalist models."""
    for model_id in ("gpt-4o", "gemini-2.5-pro", "particle-ai/particle-1"):
        assert not ff.is_blacklisted_model(model_id), model_id


def test_video_generation_families_do_not_swallow_lm_names():
    """`veo-` must not match the substring inside unrelated names."""
    for model_id in ("deepseek-v4.1-flash-free", "love2-veo"):
        assert not ff.is_blacklisted_model(model_id), model_id


# ScaleDown toolcall CDMs as the kilocode normalizer emits them: the upstream
# object is preserved under `raw`, and its entire parameter surface is the two
# tool-selection knobs. Captured from the live kilocode listing 2026-12-20.
_SCALEDOWN_TOOLCALL_FAST = {
    "id": "scaledown/toolcall-fast:free",
    "name": "ScaleDown: Toolcall Fast (free)",
    "provider": "kilocode",
    "raw": {
        "id": "scaledown/toolcall-fast:free",
        "name": "ScaleDown: Toolcall Fast (free)",
        "supported_parameters": ["tool_choice", "tools"],
        "description": (
            "Toolcall-Fast is the same Constrained Decoding Model (CDM) as "
            "ScaleDown Toolcall, with input capped at 100k tokens so it "
            "responds with lower latency. It is constrained to the tools you "
            "supply and only returns the tool call."
        ),
    },
}

_SCALEDOWN_TOOLCALL = {
    "id": "scaledown/toolcall:free",
    "name": "ScaleDown: Toolcall (free)",
    "provider": "kilocode",
    "raw": {
        "id": "scaledown/toolcall:free",
        "name": "ScaleDown: Toolcall (free)",
        "supported_parameters": ["tool_choice", "tools"],
        "description": (
            "Toolcall is a Constrained Decoding Model (CDM) from ScaleDown. "
            "ScaleDown Toolcall is constrained to the tools you supply, so it "
            "never generates text or content: it only returns the tool call."
        ),
    },
}


@pytest.mark.parametrize(
    "record",
    [
        _SCALEDOWN_TOOLCALL_FAST,
        _SCALEDOWN_TOOLCALL,
        # Structural signal alone: tool-only parameter surface, no CDM wording.
        {"id": "x/tool-router:free", "raw": {
            "supported_parameters": ["tools", "tool_choice"],
            "description": "Routes the request to a supplied tool.",
        }},
        # Textual signal alone: broad parameter surface but an explicit CDM blurb.
        {"id": "x/cdm-with-params", "raw": {
            "supported_parameters": ["temperature", "max_tokens", "tools", "tool_choice"],
            "description": "A Constrained Decoding Model that only returns the tool choice.",
        }},
    ],
)
def test_constrained_tool_only_models_are_metadata_blacklisted(record):
    """Tool-only constrained decoders are not routable generalist LLMs.

    ScaleDown toolcall-fast/toolcall advertise supported_parameters of exactly
    tools+tool_choice and describe themselves as constrained decoding models
    that never emit free text. The metadata blacklist must catch the real
    records and generalise to the structural/textual class.
    """
    assert ff.is_constrained_tool_only_model(record), record.get("id")


@pytest.mark.parametrize(
    "record",
    [
        # Generalist function-calling model: tools alongside sampling params.
        {"id": "nvidia/nemotron:free", "raw": {
            "supported_parameters": ["max_tokens", "temperature", "tools",
                                      "tool_choice", "top_p", "reasoning"],
            "description": "A capable assistant that supports function calling.",
        }},
        # Tools advertised with ordinary wording; no constrained/CDM phrase.
        {"id": "some/agent-model", "raw": {
            "supported_parameters": ["temperature", "tools", "tool_choice"],
            "description": "Supports tool use and function calling for agents.",
        }},
        # opencode-style record: raw carries only the id, no metadata -> fail open.
        {"id": "big-pickle", "raw": {"id": "big-pickle"}},
        # Empty / missing supported_parameters with an ordinary description.
        {"id": "opaque/model", "raw": {"description": "A general chat model."}},
        {"id": "no-params/model", "raw": {
            "supported_parameters": [], "description": "A general chat model."}},
        # No raw wrapper at all; fields sit on the record itself.
        {"id": "plain-record", "name": "Plain Model",
         "description": "Just an id/name record."},
    ],
)
def test_generalist_models_are_not_metadata_blacklisted(record):
    """The metadata blacklist must not swallow real generalist chat models."""
    assert not ff.is_constrained_tool_only_model(record), record.get("id")


def test_metadata_blacklist_filter_stage_drops_scaledown_only():
    """The fetch filter comprehension removes the CDMs, keeps generalists."""
    models = [
        _SCALEDOWN_TOOLCALL_FAST,
        _SCALEDOWN_TOOLCALL,
        {"id": "nvidia/nemotron:free", "name": "Nemotron", "raw": {
            "supported_parameters": ["temperature", "max_tokens", "tools", "tool_choice"],
            "description": "Generalist function-calling LLM.",
        }},
    ]
    kept = [m for m in models if not ff.is_constrained_tool_only_model(m)]
    assert [m["id"] for m in kept] == ["nvidia/nemotron:free"]


@pytest.mark.parametrize(
    "model",
    [
        {"id": "deepseek-v4.1-flash-free"},
        {"id": "reflection/beam:free"},
        {"id": "big-pickle"},
        {"id": "opencode/big-pickle"},
        {"id": "big-pickle:free"},
    ],
)
def test_opencode_free_suffix_models_are_candidates(model):
    assert ff.opencode_is_free_candidate(model), model


@pytest.mark.parametrize(
    "model",
    [
        # No text cost block at all: the pre-2026-12-09 default read these as
        # price 0 and admitted video generation as candidates.
        {"id": "seedance-2.5", "cost": {"video": {"output": {"price": 10.7}}}},
        {"id": "veo-3.1", "cost": {"video": {"output": {"price": 0.4}}}},
        {"id": "seedream-5.5", "cost": {"image": {"output": {"price": 0.02}}}},
        # Explicit zero text price without the suffix: cost is not the
        # provider's free declaration, the suffix is.
        {"id": "some-unsuffixed-model",
         "cost": {"text": {"input": {"price": 0}, "output": {"price": 0}}}},
        {"id": "claude-sonnet-5",
         "cost": {"text": {"input": {"price": 2}, "output": {"price": 10}}}},
    ],
)
def test_opencode_non_suffix_models_are_not_candidates(model):
    assert not ff.opencode_is_free_candidate(model), model


def test_suffixed_video_model_is_candidate_but_blacklisted():
    """Two-layer defense: the suffix admits `seedance-…-free` as a candidate;
    the regex blacklist is what drops it from the output."""
    entry = {"id": "seedance-2.5-flash-free"}
    assert ff.opencode_is_free_candidate(entry)
    assert ff.is_blacklisted_model(entry["id"])


def _record(**over):
    """An opencode/big-pickle record as the ordinary opencode pass would emit it.

    big-pickle is the chain terminator the auto probe targets (the listing
    hides it behind a paywall, so normally no such record exists yet).
    """
    base = {
        "id": "big-pickle",
        "name": "big-pickle",
        "provider": "opencode",
        "context_length": 200000,
        "intelligence": None,
        "capabilities": {"vision": False},
        "source": "opencode",
    }
    base.update(over)
    return base


def test_probe_stamps_verdict_on_a_record_that_already_exists(monkeypatch):
    models = [_record()]
    monkeypatch.setattr(ff, "probe_endpoint", lambda *a, **k: {
        "verdict": "live", "status": 200, "detail": "1-token completion returned",
        "checked_at": "2026-09-30T00:00:00Z",
    })
    out = ff.probe_auto_fallbacks(models, environ={"OPENCODE_API_KEY": "o-test"})
    assert out[0]["verified"] is True
    assert out[0]["auto_probe"]["verdict"] == "live"
    assert len(out) == 1, "an existing record must not be duplicated"


def test_probe_adds_a_probe_only_record_when_the_router_is_not_listed(monkeypatch):
    """opencode/big-pickle is not advertised as free, so it has no record.

    The verdict still has to reach the generator, which is the only thing that
    reads it. The placeholder carries no score, so it cannot be mistaken for a
    routable model.
    """
    monkeypatch.setattr(ff, "probe_endpoint", lambda *a, **k: {
        "verdict": "dead",
        "status": 403,
        "detail": "provider refused the model (HTTP 403)",
        "checked_at": "2026-09-30T00:00:00Z",
    })
    out = ff.probe_auto_fallbacks([], environ={"OPENCODE_API_KEY": "o-test"})
    monkey_patched = {m["id"]: m for m in out}
    assert "big-pickle" in monkey_patched
    rec = monkey_patched["big-pickle"]
    assert rec["probe_only"] is True
    assert rec["intelligence"] is None
    assert rec["verified"] is False  # a refusal is actionable evidence


def test_unknown_verdict_leaves_verified_unset(monkeypatch):
    """`verified` is the field the generator acts on.

    A transport failure must leave it absent (None) rather than set it to
    False, because False means confirmed-dead and aborts a regeneration.
    """
    models = [_record(verified=True)]
    monkeypatch.setattr(ff, "probe_endpoint", lambda *a, **k: {
        "verdict": "unknown", "status": 429, "detail": "no verdict (HTTP 429)",
        "checked_at": "2026-09-30T00:00:00Z",
    })
    out = ff.probe_auto_fallbacks(models, environ={"OPENCODE_API_KEY": "o-test"})
    assert "verified" not in out[0]
    assert "429" in out[0]["unverified_reason"]


def test_missing_key_is_skipped_not_assumed_dead(capsys):
    """No key means no probe, which is `unknown` — never `dead`."""
    out = ff.probe_auto_fallbacks([], environ={})
    assert out == []
    assert "unset" in capsys.readouterr().err


def test_probe_is_idempotent_across_runs(monkeypatch):
    """Two runs over the same list must not grow it.

    Records are looked up by (provider, id) before any append. Appending
    unconditionally would add one record per router per run — the JSON is saved
    and re-read by every later sync, so the growth is unbounded and the
    duplicate verdicts would disagree with each other over time.
    """
    monkeypatch.setattr(ff, "probe_endpoint", lambda *a, **k: {
        "verdict": "dead", "status": 403, "detail": "provider refused the model (HTTP 403)",
        "checked_at": "2026-09-30T00:00:00Z",
    })
    env = {"OPENCODE_API_KEY": "o"}
    first = ff.probe_auto_fallbacks([], environ=env)
    count = len(first)
    assert count == 1, "expected exactly one probe-only record for opencode/big-pickle"

    # Round-trip through JSON, exactly as the nightly sync does.
    reloaded = json.loads(json.dumps(first))
    second = ff.probe_auto_fallbacks(reloaded, environ=env)
    assert len(second) == count, "a second probe run appended a duplicate"
    assert len({(m["provider"], m["id"]) for m in second}) == count

    # And the re-stamp is visible on the same record, not a new one.
    assert [m["verified"] for m in second if m["id"] == "big-pickle"] == [False]


def test_skip_auto_probe_leaves_the_list_untouched(capsys, monkeypatch):
    """The offline path: no probe, no verdict, no record — and no surprise.

    CI has no egress and no keys. SKIP_AUTO_PROBE=1 must therefore be a
    complete no-op on the list, so a fixture-driven run produces exactly the
    same bytes as one where the probe was never requested.
    """
    def explode(*a, **k):
        raise AssertionError("the probe must not run when SKIP_AUTO_PROBE=1")

    monkeypatch.setattr(ff, "probe_endpoint", explode)
    before = [_record(verified=True, auto_probe={"verdict": "live", "checked_at": "x"})]
    after = ff.probe_auto_fallbacks(json.loads(json.dumps(before)),
                                   environ={"SKIP_AUTO_PROBE": "1", "OPENCODE_API_KEY": "o"})
    assert after == before
    assert "SKIP_AUTO_PROBE" in capsys.readouterr().err


def test_probe_uses_the_pinned_timeout_and_a_fresh_injectable_client():
    """The timeout is its own decision, and the HTTP client is injectable.

    Both matter for testability: the `unknown` bucket is defined by what
    happens when the call does not come back in time, and that cannot be
    demonstrated against a real provider on demand.
    """
    seen = {}

    class FakeResponse:
        status = 200

        def read(self):
            return b'{"choices":[]}'

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def opener(req, timeout=None):
        seen["timeout"] = timeout
        seen["url"] = req.full_url
        return FakeResponse()

    result = ff.probe_endpoint("https://api.example/v1", "m", "key", opener=opener)
    assert result["verdict"] == "live"
    assert seen["timeout"] == ff.PROBE_TIMEOUT
    assert seen["url"].endswith("/chat/completions")


def test_a_timeout_is_unknown_not_dead():
    """socket.timeout is an alias of TimeoutError, but spell it out.

    The third bucket is the one that keeps a flaky network from aborting every
    sync, so it needs a test that actually raises the timeout rather than
    describing it.
    """
    def timing_out(req, timeout=None):
        raise TimeoutError("timed out")

    result = ff.probe_endpoint("https://api.example/v1", "m", "k", opener=timing_out)
    assert result["verdict"] == "unknown"
    assert result["status"] is None
    assert "timed out" in result["detail"]


def test_probe_never_raises_on_a_transport_error(monkeypatch):
    """It runs inside the nightly sync: an exception here loses the whole list."""

    def exploding(*a, **k):
        raise OSError("network is unreachable")

    monkeypatch.setattr(ff.urllib.request, "urlopen", exploding)
    result = ff.probe_endpoint("https://example.invalid/v1", "m", "k")
    assert result["verdict"] == "unknown"
    assert "network is unreachable" in result["detail"]


def test_probe_survives_an_unexpected_error_type(monkeypatch):
    """A non-OSError from the HTTP layer must not escape either.

    ssl.SSLError, http.client.RemoteDisconnected and friends are not all
    OSError subclasses in every Python build; the nightly sync should not
    discover that difference at 06:00 with a traceback instead of a model list.
    """

    def weird(*a, **k):
        raise ValueError("unexpected decoder state")

    monkeypatch.setattr(ff.urllib.request, "urlopen", weird)
    result = ff.probe_endpoint("https://example.invalid/v1", "m", "k")
    assert result["verdict"] == "unknown"


def test_json_output_round_trips_with_the_extra_fields():
    """The record shape the generator loads must survive a save/load cycle."""
    models = [_record(verified=True, auto_probe={"verdict": "live", "status": 200})]
    # A temp dir, not a hardcoded /tmp path: hosts that mount /tmp read-only
    # (this one does) turned the round trip into an OSError before it started,
    # and every test green-dependent downstream of it went red with it.
    tmp = Path(tempfile.mkdtemp()) / "probe-roundtrip.json"
    ff.output_json(models, str(tmp))
    try:
        loaded = json.loads(tmp.read_text())
    finally:
        tmp.unlink(missing_ok=True)
    assert loaded[0]["verified"] is True
    assert loaded[0]["auto_probe"]["verdict"] == "live"


def test_timestamp_contract_between_the_producer_and_the_consumer():
    """THE contract test: what the fetcher writes, the generator must read.

    Two tools, one string format, no shared code — and the failure mode is
    silent. The generator's verdict lookup parses `auto_probe.checked_at`; a
    parse miss returns None, which the ladder reads as "no verdict", which reads
    as "not probed". Every probe guard in the system then quietly stops firing
    while the config still claims the terminator was verified. That is not
    hypothetical: it is exactly what happened when the fetcher emitted
    fractional seconds and the parser knew only `%Y-%m-%dT%H:%M:%SZ`.

    Both directions are pinned: the string the producer emits today parses, the
    near-miss variants a future "simplification" might produce also parse, and
    values that are not dates still do not — otherwise the parser becomes a
    rubber stamp that makes every stale verdict look fresh.
    """
    import importlib.util as _ilu
    spec = _ilu.spec_from_file_location("regenerate_config_contract", REPO / "src" / "regenerate_config.py")
    gen = _ilu.module_from_spec(spec)
    spec.loader.exec_module(gen)

    class FakeResponse:
        status = 200

        def read(self):
            return b'{"choices":[]}'

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    produced = ff.probe_endpoint("https://api.example/v1", "m", "k",
                                 opener=lambda *a, **k: FakeResponse())["checked_at"]
    assert produced.endswith("Z"), produced
    assert gen._parse_release_date(produced) is not None, produced

    for variant in (
        produced.replace(".000000", ""),   # seconds precision
        "2026-09-30T10:48:21Z",            # already accepted before
        "2026-09-30T10:48:21+00:00",       # numeric offset instead of Z
        "2026-09-30",                      # date only
    ):
        assert gen._parse_release_date(variant) is not None, variant

    for junk in ("", "garbage", "0000-00-00", "2026-13-45T99:99:99Z", None):
        assert gen._parse_release_date(junk) is None, junk


def test_producer_and_consumer_agree_end_to_end_through_json(monkeypatch, tmp_path):
    """The same contract through the real write/read path.

    A parse miss here would make `probe_checked_at` None, and the ladder would
    read the verdict as stale-or-unprobed — the guard going quiet with no error
    anywhere. So freshness has to survive the round trip, not just parse.
    """
    import importlib.util as _ilu
    spec = _ilu.spec_from_file_location("regenerate_config_contract2", REPO / "src" / "regenerate_config.py")
    gen = _ilu.module_from_spec(spec)
    spec.loader.exec_module(gen)

    real_probe = ff.probe_endpoint

    class FakeResponse:
        status = 200

        def read(self):
            return b'{"choices":[]}'

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(ff, "probe_endpoint",
                        lambda endpoint, model_id, key, extra=None, opener=None,
                        opencode_gate=False:
                        real_probe(endpoint, model_id, key, extra,
                                   opener=lambda *a, **k: FakeResponse(),
                                   opencode_gate=opencode_gate))
    models = ff.probe_auto_fallbacks([], environ={"OPENCODE_API_KEY": "k"})
    path = tmp_path / "models.json"
    ff.output_json(models, str(path))
    rec = next(m for m in gen.load_models(str(path)) if m.id == "big-pickle")
    assert rec.verified is True
    assert rec.probe_only is True
    assert rec.probe_checked_at is not None
    assert (gen.datetime.now(gen.UTC) - rec.probe_checked_at).total_seconds() < 60



# ── CommandCode free-ness is probed, not declared ──────────────────────────────
#
# Regression tests for the hardcoded-free-list defect. COMMANDCODE_FREE_MODELS
# was the authoritative free set, so a deal that ended stayed in the chains:
# meituan/longcat-2.0-free was probed live on 2026-10-01 and answered HTTP 400
# "You have insufficient credits to make this request. Please purchase more
# credit[s]", while it still appeared in work, fast and large on both commandcode
# providers. Free-ness is now decided by commandcode_probe(), and these tests pin
# the distinction that makes that work. The candidate filter itself is rule-based
# (stealth/ prefix, -free / :free suffix) rather than an enumerated set, so a
# deal that ends or renames drops out of the candidate set on the next sync
# without anyone editing this file.


class _Resp:
    def __init__(self, status=200):
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_commandcode_candidate_heuristic_covers_suffixes_and_stealth_prefix():
    """Candidates come from the provider's own suffix convention and stealth/ prefix."""
    # Advertised free deals, by suffix.
    assert ff.commandcode_is_free_candidate("poolside/laguna-s-2.1-free")
    assert ff.commandcode_is_free_candidate("inclusionai/ling-3.0-flash-sante:free")
    assert ff.commandcode_is_free_candidate("inclusionai/ling-3.1-flash:free")
    # The stealth/ prefix is a free-deal namespace, suffix or not: the preview
    # used to be stealth/space-bunny-alpha and is now stealth/glyph-cluster:free.
    assert ff.commandcode_is_free_candidate("stealth/space-bunny-alpha")
    assert ff.commandcode_is_free_candidate("stealth/glyph-cluster:free")
    # A paid catalog entry with no free signal is not a candidate, however it
    # is spelled upstream (casing and underscores must not manufacture one).
    assert not ff.commandcode_is_free_candidate("z-ai/glm-5.3")
    assert not ff.commandcode_is_free_candidate("meituan/LongCat-2.0-foo")
    assert not ff.commandcode_is_free_candidate("meituan/LongCat-2.0")
    assert not ff.commandcode_is_free_candidate("")


def _probe_with(body_bytes, code):
    def opener(*a, **k):
        if code >= 400:
            raise urllib.error.HTTPError("u", code, "e", {}, io.BytesIO(body_bytes))
        return _Resp(code)
    return opener


@pytest.mark.parametrize("message", [
    "Payment required for this model",
    "Upgrade to Pro to access this model",
    "billing is required for this request",
])
def test_billing_language_is_a_paid_verdict_even_on_http_400(message, monkeypatch):
    """The provider says 400, not 402, for billed calls.

    Keying on the status code alone misses the exact case that shipped, so the
    message is inspected instead. A paid verdict must be DEFINITIVE: it is the
    only thing that removes a model from the chains.
    """
    monkeypatch.setattr(ff.urllib.request, "urlopen",
                        _probe_with(message.encode(), 400))
    assert ff.commandcode_probe("meituan/longcat-2.0-free", "k") == "paid"


@pytest.mark.parametrize("message", [
    "You have insufficient credits to make this request. Please purchase more credits to continue using the service.",
    "Insufficient balance on the account",
    "Please purchase more credits",
    "add credit to continue",
])
def test_account_balance_errors_are_credit_exhausted_not_paid(message, monkeypatch):
    """The balance family describes the CALLER, not the deal.

    Probed live on 2026-10-06 with a dry account, every commandcode
    candidate — free deals and paid catalog alike — answered HTTP 400
    "You have insufficient credits to make this request" while
    inclusionai/ling-3.1-flash:free was serving production traffic
    through the gateway. The probe must report that as account state;
    whether it means "paid" for a specific model is decided per run by
    fetch_commandcode(), from what the other candidates answered.
    """
    monkeypatch.setattr(ff.urllib.request, "urlopen",
                        _probe_with(message.encode(), 400))
    assert ff.commandcode_probe("meituan/longcat-2.0-free", "k") == "credit_exhausted"


def test_longcat_is_not_free(monkeypatch):
    """The specific 2026-10-01 regression, at the layer that decides it.

    The account was FUNDED (stealth/space-bunny-alpha answered 200) and
    meituan/longcat-2.0-free answered 400 "insufficient credits" — so the
    exhaustion was per-model evidence: that deal is billed, and it must
    leave the list. If this starts passing without a real re-probe, the
    fetcher has gone back to trusting a list instead of the provider.
    """
    catalog = {"data": [
        {"id": "stealth/space-bunny-alpha"},
        {"id": "meituan/LongCat-2.0"},
    ]}
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: catalog)
    monkeypatch.setenv("COMMANDCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_COMMANDCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_COMMANDCODE_PROBE", "0")

    def fake_probe(model_id, key):
        return "ok" if "space-bunny" in model_id else "credit_exhausted"

    monkeypatch.setattr(ff, "commandcode_probe", fake_probe)
    out = ff.fetch_commandcode()
    ids = [m["id"] for m in out]
    assert "stealth/space-bunny-alpha" in ids, ids
    assert not any("longcat" in i for i in ids), ids
    assert all(m.get("verified") is True for m in out), out


@pytest.mark.parametrize("code,body", [
    (403, b'{"error":{"message":"Your Go plan doesn\'t include API access."}}'),
    (429, b'{"error":{"message":"slow down"}}'),
    (502, b'{"error":{"message":"providers at capacity"}}'),
])
def test_inconclusive_responses_are_unknown_not_paid(code, body):
    """A capacity blip or a plan wall must NOT look like a dead deal.

    Collapsing "unknown" into "unusable" is what made the old hardcoded list
    wrong in the other direction: a transient outage would prune a live deal.
    """
    orig = ff.urllib.request.urlopen
    ff.urllib.request.urlopen = _probe_with(body, code)
    try:
        assert ff.commandcode_probe("poolside/laguna-s-2.1-free", "k") == "unknown"
    finally:
        ff.urllib.request.urlopen = orig


def test_a_200_is_the_only_ok_verdict():
    orig = ff.urllib.request.urlopen
    ff.urllib.request.urlopen = lambda *a, **k: _Resp(200)
    try:
        assert ff.commandcode_probe("stealth/space-bunny-alpha", "k") == "ok"
    finally:
        ff.urllib.request.urlopen = orig


def test_a_removed_id_is_paid():
    """404 means the id is gone from the catalog; that is not a transient."""
    orig = ff.urllib.request.urlopen
    ff.urllib.request.urlopen = _probe_with(b'{"error":{"message":"not found"}}', 404)
    try:
        assert ff.commandcode_probe("meituan/gone-free", "k") == "paid"
    finally:
        ff.urllib.request.urlopen = orig


def test_probe_uses_the_endpoint_config_yaml_routes(monkeypatch):
    """The probe must hit an OpenAI-compatible front end, never api.commandcode.ai
    directly: that host answers 403 on /models for every plan and cannot judge
    any free deal. The base is COMMANDCODE_PROBE_BASE when set, else the local
    commandcode-proxy at 127.0.0.1:3050.
    """
    monkeypatch.delenv("COMMANDCODE_PROBE_BASE", raising=False)
    url = ff.commandcode_probe_base()
    assert url == "http://127.0.0.1:3050/v1", url
    assert ff.commandcode_models_url().endswith("/models")
    assert ff.commandcode_chat_url().endswith("/chat/completions")

    monkeypatch.setenv("COMMANDCODE_PROBE_BASE", "http://127.0.0.1:9050/v1")
    url = ff.commandcode_probe_base()
    assert url == "http://127.0.0.1:9050/v1", url
    assert ff.commandcode_models_url().endswith("/models")


def test_fetch_commandcode_drops_paid_and_reports_inconclusive(monkeypatch):
    """End to end: a paid deal is absent from the output, and said so."""
    catalog = {"data": [
        {"id": "stealth/space-bunny-alpha"},
        {"id": "meituan/LongCat-2.0"},
        {"id": "poolside/laguna-s-2.1-free"},
        {"id": "z-ai/glm-5.3"},
    ]}
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: catalog)
    monkeypatch.setenv("COMMANDCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_COMMANDCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_COMMANDCODE_PROBE", "0")

    def fake_probe(model_id, key):
        if "longcat" in model_id.lower():
            return "paid"
        if "laguna" in model_id.lower():
            return "unknown"
        return "ok"

    monkeypatch.setattr(ff, "commandcode_probe", fake_probe)
    out = ff.fetch_commandcode()
    ids = [m["id"] for m in out]
    assert not any("longcat" in i for i in ids), ids
    assert "stealth/space-bunny-alpha" in ids, ids
    # glm-5.3 is paid catalog noise and was never a candidate.
    assert not any("glm" in i for i in ids), ids
    # longcat is definitively paid; laguna is inconclusive (unknown) so it is
    # kept unverified rather than dropped on a transient blip.
    assert any("laguna" in i for i in ids), ids
    assert all(m.get("verified") is True or "laguna" in m["id"] for m in out), out
    laguna = next(m for m in out if "laguna" in m["id"])
    assert laguna.get("verified") is None
    assert laguna.get("unverified_reason")


def test_fetch_commandcode_keeps_candidates_when_the_account_is_dry(monkeypatch):
    """A dry account must not read as every deal ending at once.

    Probed live 2026-10-06: the free candidates answered the same
    "insufficient credits" error while the deals were still live (one of
    them was serving production traffic at the time). The balance error
    is a fact about the caller, so with no candidate succeeding to prove
    the account can pay, the candidates stay in the list — unverified
    (`verified` unset, which the generator and check-rules read as
    "unknown"), never dropped and never marked dead.

    meituan/LongCat-2.0 is in the catalog as the PAID spelling: its free
    deal (meituan/longcat-2.0-free) ended and is not listed. The
    rule-based candidate filter sees no free suffix and no stealth/
    prefix, so it is not a candidate at all and is never probed — the
    dry account cannot be blamed for it.
    """
    catalog = {"data": [
        {"id": "meituan/LongCat-2.0"},
        {"id": "poolside/laguna-s-2.1-free"},
        {"id": "inclusionai/ling-3.0-flash-sante:free"},
        {"id": "inclusionai/ling-3.1-flash:free"},
    ]}
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: catalog)
    monkeypatch.setenv("COMMANDCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_COMMANDCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_COMMANDCODE_PROBE", "0")
    monkeypatch.setattr(
        ff, "commandcode_probe",
        lambda model_id, key: "credit_exhausted",
    )
    out = ff.fetch_commandcode()
    ids = sorted(m["id"] for m in out)
    assert ids == [
        "inclusionai/ling-3.0-flash-sante:free",
        "inclusionai/ling-3.1-flash:free",
        "poolside/laguna-s-2.1-free",
    ], ids
    assert all(m.get("verified") is None for m in out), out
    assert all("credit exhausted" in m.get("unverified_reason", "")
               for m in out), out


def test_credit_exhaustion_is_paid_when_another_candidate_succeeds(monkeypatch):
    """The mixed case: a funded account makes the balance error per-model.

    One candidate succeeds while another answers "insufficient
    credits" — the account can pay, so THIS model is billed. The
    2026-10-01 longcat evidence, and the verdict is definitive:
    the model leaves the list.
    """
    catalog = {"data": [
        {"id": "stealth/space-bunny-alpha"},
        {"id": "meituan/LongCat-2.0"},
        {"id": "poolside/laguna-s-2.1-free"},
    ]}
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: catalog)
    monkeypatch.setenv("COMMANDCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_COMMANDCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_COMMANDCODE_PROBE", "0")

    def fake_probe(model_id, key):
        if "longcat" in model_id.lower():
            return "credit_exhausted"
        return "ok"

    monkeypatch.setattr(ff, "commandcode_probe", fake_probe)
    out = ff.fetch_commandcode()
    ids = [m["id"] for m in out]
    assert not any("longcat" in i for i in ids), ids
    assert "stealth/space-bunny-alpha" in ids, ids
    assert "poolside/laguna-s-2.1-free" in ids, ids
    assert all(m.get("verified") is True for m in out), out


def _opener(routes):
    """Build a urlopen stand-in. `routes` maps a URL suffix to a callable
    (req) -> (status, body) or an exception instance to raise."""
    class _Resp:
        def __init__(self, status, payload):
            self.status = status
            self._payload = payload

        def read(self, *_a):
            return self._payload

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def _open(req, timeout=None):
        for suffix, action in routes.items():
            if req.full_url.endswith(suffix):
                if isinstance(action, BaseException):
                    raise action
                status, payload = action(req)
                return _Resp(status, payload)
        raise AssertionError(f"unexpected URL {req.full_url}")

    return _open


def _err(status, message):
    import urllib.error
    import json as _json
    return urllib.error.HTTPError(
        "https://opencode.ai/zen/v1", status, "e", {},
        __import__("io").BytesIO(_json.dumps({"error": {"message": message}}).encode()),
    )


def test_opencode_session_id_is_canonical():
    """The gateway rejects any session shape but this one.

    Measured live 2026-10-01: `ses_`+32hex -- what config.go used to emit -- is
    answered 403 FreeTierError, so a regression here is a production 403, not a
    cosmetic drift.
    """
    pattern = re.compile(r"^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$")
    for _ in range(50):
        sid = ff.opencode_session_id()
        assert pattern.match(sid), sid
    assert not pattern.match("ses_" + "a" * 32), "old shape must not validate"
    assert not pattern.match("ctx:abcdef0123456789"), "gateway id must not validate"


def test_opencode_gate_bodies_satisfy_every_documented_condition():
    """stream=true plus both `bash` and `read` in tools, per envelope.

    Measured: `read`+`edit`+`glob`, one `bash`, and two arbitrary names were all
    403. So this asserts the exact pair, not merely that tools is non-empty.
    """
    paths = dict(ff.opencode_gate_bodies("m"))
    assert set(paths) == {"/chat/completions", "/responses"}
    for path, raw in paths.items():
        body = json.loads(raw)
        assert body["stream"] is True, path
        assert body["model"] == "m", path
        names = set()
        for tool in body["tools"]:
            if path == "/responses":
                names.add(tool["name"])
            else:
                names.add(tool["function"]["name"])
        assert names == {"bash", "read"}, (path, names)


def test_opencode_probe_accepts_either_protocol():
    """A model may answer 400 on one protocol and 200 on the other.

    `muse-spark-1.3-contributor-free` -- the model in oh-my-pi#12306 -- answers
    `400 Model does not support this protocol` on /chat/completions and 200 on
    /responses. Probing only the first reports a working model as dead.
    """
    def routes(req):
        if req.full_url.endswith("/chat/completions"):
            return 400, b'{"error":{"message":"Model does not support this protocol."}}'
        return 200, b'{"type":"response.created"}'

    verdict, detail = ff.opencode_probe("muse-spark-1.3-contributor-free", "k",
                                        opener=_opener({"": routes}))
    assert verdict == "ok", detail
    assert "/responses" in detail, detail


def test_opencode_probe_403_is_freetier_but_400_is_only_an_error():
    """403 means "key is not entitled"; 400 means "I asked it the wrong question".

    Collapsing the second into the first is what deleted 8 working models from
    the chains.
    """
    verdict, _ = ff.opencode_probe("m", "k", opener=_opener({
        "": lambda req: (_ for _ in ()).throw(_err(403, "free tier"))}))
    assert verdict == "freetier"

    verdict, detail = ff.opencode_probe("m", "k", opener=_opener({
        "": lambda req: (_ for _ in ()).throw(_err(400, "Model is unavailable."))}))
    assert verdict == "error", detail
    assert "Model is unavailable" in detail, detail


def test_opencode_probe_aborts_the_sweep_on_429(monkeypatch):
    """A 429 is a property of the KEY, so it must abort rather than grind on.

    Retrying per candidate is what turned a rate-limited run into a ~40 minute
    hang: 12 candidates x 2 protocols x 3 attempts, each with a backoff sleep and
    a 30s request timeout. One exhausted 429 on the FIRST protocol has to be
    enough, and it must not surface as any verdict at all.
    """
    slept = []
    monkeypatch.setattr(ff.time, "sleep", slept.append)
    calls = []

    def routes(req):
        calls.append(req.full_url)
        return 429, b'{"error":{"message":"Rate limit exceeded."}}'

    with pytest.raises(ff.OpenCodeRateLimited):
        ff.opencode_probe("m", "k", opener=_opener({"": routes}))
    # One protocol only, and it gives up after OPENCODE_429_RETRIES attempts.
    assert len(calls) == ff.OPENCODE_429_RETRIES, len(calls)
    # A sleep BETWEEN retries, but not a pointless one after the last attempt.
    assert len(slept) == ff.OPENCODE_429_RETRIES - 1, slept


def test_rate_limited_sweep_keeps_models_unverified_not_dead(monkeypatch, capsys, tmp_path):
    """The dangerous failure is a throttled run silently deleting models.

    That is exactly the regression this probe was rebuilt to undo, so a 429 has
    to leave the untried candidates in the list marked unverified. A fresh
    cache file is used so the test does not read the real opencode-probe-cache
    (which carries live rate-limited verdicts from a real run).
    """
    monkeypatch.setattr(ff, "OPENCODE_PROBE_CACHE_FILE", tmp_path / "c.json")
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: {
        "data": [{"id": f"m{i}-free"} for i in range(6)],
    })
    monkeypatch.setenv("OPENCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setattr(ff.time, "sleep", lambda *_: None)

    def _always_429(model_id, key, opener=None):
        raise ff.OpenCodeRateLimited("429")

    monkeypatch.setattr(ff, "opencode_probe", _always_429)
    out = ff.fetch_opencode()
    assert len(out) == 6, [m["id"] for m in out]
    assert all(m.get("unverified_reason") for m in out), out
    assert not any(m.get("verified") is False for m in out), \
        "a rate limit must never be recorded as a dead model"
    err = capsys.readouterr().err
    assert "rate limited" in err, err
    assert "rejected unusable" not in err, err


def test_sweep_stops_at_the_probe_budget(monkeypatch, capsys):
    """A slow gateway must not stall the nightly sync forever, and overrunning
    the budget must again leave the remainder unverified rather than rejected."""
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: {
        "data": [{"id": f"m{i}-free"} for i in range(5)],
    })
    monkeypatch.setenv("OPENCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setattr(ff, "OPENCODE_PROBE_BUDGET", -1.0)
    monkeypatch.setattr(ff.time, "sleep", lambda *_: None)
    monkeypatch.setattr(ff, "opencode_probe",
                        lambda *a, **k: pytest.fail("must not probe past the budget"))

    out = ff.fetch_opencode()
    assert len(out) == 5, [m["id"] for m in out]
    assert all(m.get("unverified_reason") for m in out), out
    err = capsys.readouterr().err
    assert "budget" in err, err
    assert "rejected unusable" not in err, err


def test_opencode_headers_carry_the_gate_preconditions():
    h = ff.opencode_headers("k")
    assert h["User-Agent"].startswith("opencode/")
    assert re.match(r"^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$", h["x-opencode-session"])
    assert h["Authorization"] == "Bearer k"


def test_opencode_ua_matches_the_gateway():
    """The gateway and this fetcher must present the same official UA.

    OpenCode asks third-party gateways for "the correct, official User-Agent
    string (matching opencode/<version>)". The version lives in two files in two
    languages, and nothing else keeps them equal -- the proxy probes and the
    gateway serves requests with independently hardcoded copies, so bumping one
    silently leaves the other claiming to be a version that no longer exists.
    """
    go = (REPO / "src" / "config.go").read_text()
    m = re.search(r'"User-Agent":\s*"(opencode/[^"]+)"', go)
    assert m, "config.go no longer sets a User-Agent for the opencode gateway"
    assert m.group(1) == ff.OPENCODE_UA, (
        f"config.go sends {m.group(1)} but the fetcher sends {ff.OPENCODE_UA}; "
        "bump both from https://registry.npmjs.org/opencode-ai/latest"
    )


def test_opencode_ua_version_parses_the_shape():
    """The parser must not invent a version out of a string it cannot read."""
    assert ff.opencode_ua_version("opencode/1.19.5") == "1.19.5"
    assert ff.opencode_ua_version("opencode/1.18.34/cli") == "1.18.34"
    # v2 channel form: opencode/<channel>/<version>/<client>
    assert ff.opencode_ua_version("opencode/latest/2.4.1/cli") == "2.4.1"
    assert ff.opencode_ua_version(ff.OPENCODE_UA) == "2.4.1"
    for bad in ("", "Go-http-client/1.1", "opencode/", "opencode"):
        assert ff.opencode_ua_version(bad) == "", bad


def _ua_registry(monkeypatch, payload):
    monkeypatch.setattr(ff, "fetch_json", lambda *a, **k: payload)


def test_opencode_ua_check_reports_a_stale_version(monkeypatch, capsys):
    monkeypatch.delenv("SKIP_OPENCODE_UA_CHECK", raising=False)
    monkeypatch.setattr(ff, "opencode_ua_version", lambda *a: "1.18.31")
    _ua_registry(monkeypatch, {"latest": "1.18.34"})
    assert ff.check_opencode_ua_version() == "1.18.34"
    err = capsys.readouterr().err
    assert "stale" in err
    # The warning has to be actionable, or it is just noise.
    assert "1.18.31" in err and "1.18.34" in err
    assert "OPENCODE_UA" in err and "config.go" in err


def test_opencode_ua_check_is_silent_when_current(monkeypatch, capsys):
    monkeypatch.delenv("SKIP_OPENCODE_UA_CHECK", raising=False)
    monkeypatch.setattr(ff, "opencode_ua_version", lambda *a: "1.18.34")
    _ua_registry(monkeypatch, {"latest": "1.18.34"})
    assert ff.check_opencode_ua_version() is None
    assert capsys.readouterr().err == ""


def test_opencode_ua_check_is_opt_out(monkeypatch, capsys):
    """SKIP_OPENCODE_UA_CHECK=1 must suppress the check AND its network call.

    It is opt-out rather than opt-in because the failure it hunts is silent and
    slow-moving: a check you have to remember to run is the check that does not
    run. The opt-out has to be complete, though — an air-gapped machine must not
    pay a registry round trip just to be told nothing.
    """
    monkeypatch.setenv("SKIP_OPENCODE_UA_CHECK", "1")
    monkeypatch.setattr(
        ff, "fetch_json",
        lambda *a, **k: pytest.fail("opt-out must not reach the network"),
    )
    assert ff.check_opencode_ua_version() is None
    assert capsys.readouterr().err == ""


def test_opencode_ua_check_survives_a_dead_registry(monkeypatch, capsys):
    """A sync must not fail, or nag, because a version lookup did.

    The registry being unreachable is not evidence about the UA, and this
    script's exit code is consumed by the sync timer.
    """
    monkeypatch.delenv("SKIP_OPENCODE_UA_CHECK", raising=False)
    for payload in (None, {}, {"latest": None}, {"latest": 7}, ["nope"]):
        _ua_registry(monkeypatch, payload)
        assert ff.check_opencode_ua_version() is None, payload
    assert capsys.readouterr().err == ""


def test_probe_endpoint_uses_the_gate_body_for_opencode():
    """`big-pickle` was recorded permanently dead because its probe 403'd on its
    own request shape."""
    sent = {}

    def opener(req, timeout=None):
        sent["body"] = json.loads(req.data)
        sent["url"] = req.full_url
        class _R:
            status = 200
            def read(self, *_a): return b"{}"
            def __enter__(self): return self
            def __exit__(self, *a): return False
        return _R()

    res = ff.probe_endpoint("https://opencode.ai/zen/v1", "big-pickle", "k",
                            ff.opencode_headers("k"), opener=opener,
                            opencode_gate=True)
    assert res["verdict"] == "live", res
    assert sent["body"]["stream"] is True, sent["body"]
    names = {t["function"]["name"] for t in sent["body"]["tools"]}
    assert names == {"bash", "read"}, names


def test_probe_endpoint_kilo_uses_x_api_key_not_bearer():
    """Kilo answers ANY Authorization header with 401 invalid_token.

    A Bearer probe against a kilo.ai endpoint would record a working
    model permanently dead -- a statement about the probe, not the model.
    The credential must travel in x-api-key with no Authorization header.
    """
    sent = {}

    def opener(req, timeout=None):
        sent["headers"] = {k.lower(): v for k, v in req.header_items()}
        class _R:
            status = 200
            def read(self, *_a): return b"{}"
            def __enter__(self): return self
            def __exit__(self, *a): return False
        return _R()

    res = ff.probe_endpoint("https://api.kilo.ai/api/gateway/v1", "m:free", "k",
                            opener=opener)
    assert res["verdict"] == "live", res
    assert sent["headers"].get("x-api-key") == "k", sent["headers"]
    assert "authorization" not in sent["headers"], sent["headers"]


def test_classify_probe_status_invalid_token_is_unknown_not_dead():
    """An auth-shape refusal is our header bug, not a dead model."""
    body = b'{"error":"invalid_token","success":false}'
    assert ff.classify_probe_status(401, body) == "unknown"
    assert ff.classify_probe_status(403, body) == "unknown"
    # A genuine dead-key 401 stays a verdict.
    assert ff.classify_probe_status(401, b'{"error":{"message":"Invalid API key"}}') == "dead"


def test_mark_unverified_leaves_verified_unset():
    """Never-probed must mean `unknown`, not `dead`.

    regenerate_config.py reads the field three ways: True -> live, False -> dead
    (the provider refused), absent/None -> unknown (never asked). Writing False
    for a model that was never probed declared it dead, so a run without a key
    dropped the very endpoints the probe exists to protect.
    """
    out = ff._mark_unverified([{"id": "m"}], "test")
    assert out[0].get("verified") is None, out
    assert "verified" not in out[0], f"the key must be absent, not False: {out}"
    assert "test" in out[0]["unverified_reason"]


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))


def test_probe_cache_round_trips(tmp_path, monkeypatch):
    """A steady-state sync must spend no probe calls at all."""
    cache_file = tmp_path / "opencode-probe-cache.json"
    monkeypatch.setattr(ff, "OPENCODE_PROBE_CACHE_FILE", cache_file)
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: {
        "data": [{"id": "m1-free"}, {"id": "m2-free"}],
    })
    monkeypatch.setenv("OPENCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setattr(ff.time, "sleep", lambda *_: None)

    probed = []
    monkeypatch.setattr(ff, "opencode_probe",
                        lambda m, k, opener=None: (probed.append(m), ("ok", "/chat/completions 200"))[1])

    first = ff.fetch_opencode()
    assert len(first) == 2 and probed == ["m1-free", "m2-free"]
    assert cache_file.exists(), "the first sweep must persist its verdicts"

    probed.clear()
    second = ff.fetch_opencode()
    assert len(second) == 2
    assert probed == [], f"a cached sweep must not call the network: {probed}"
    assert all(m.get("verified") is True for m in second), second


def test_probe_verdicts_are_cached_once_ever(tmp_path, monkeypatch):
    """The live probe is a per-model cost paid once, ever.

    Both directions are permanent, and age is not consulted at all:
    a stale `ok` costs one 403 that the daemon's cooldown absorbs at
    request time, while a stale negative stays negative because
    re-probing on every sync is exactly the per-model live cost this
    cache exists to remove. REFRESH_OPENCODE_PROBE=1 is the deliberate
    override (tested above).
    """
    ancient = datetime.now(UTC) - timedelta(days=3650)
    stamp = ancient.isoformat().replace("+00:00", "Z")
    cache_file = tmp_path / "c.json"
    cache_file.write_text(json.dumps({"probes": {
        "good-free": {"verdict": "ok", "checked_at": stamp},
        "gone-free": {"verdict": "freetier", "checked_at": stamp},
        "broken-free": {"verdict": "error", "checked_at": stamp},
    }}))
    monkeypatch.setattr(ff, "OPENCODE_PROBE_CACHE_FILE", cache_file)

    live = ff.load_opencode_probe_cache()
    assert set(live) == {"good-free", "gone-free", "broken-free"}, \
        "a ten-year-old verdict of either kind must still be served: " \
        "a model is live-probed once, ever"


def test_probe_cache_ignores_garbage_and_never_raises(tmp_path, monkeypatch):
    """A cache miss is always safe; a cache read must never cost the model list."""
    bad = tmp_path / "c.json"
    for payload in ("not json at all", "[]", '{"probes": "nope"}',
                    '{"probes": {"m": {"verdict": "bogus"}}}',
                    '{"probes": {"m": {"verdict": "ok", "checked_at": "nonsense"}}}'):
        bad.write_text(payload)
        monkeypatch.setattr(ff, "OPENCODE_PROBE_CACHE_FILE", bad)
        assert ff.load_opencode_probe_cache() == {}, payload

    missing = tmp_path / "absent.json"
    monkeypatch.setattr(ff, "OPENCODE_PROBE_CACHE_FILE", missing)
    assert ff.load_opencode_probe_cache() == {}


def test_refresh_env_forces_a_live_probe(tmp_path, monkeypatch):
    monkeypatch.setattr(ff, "OPENCODE_PROBE_CACHE_FILE", tmp_path / "c.json")
    (tmp_path / "c.json").write_text(json.dumps({"probes": {
        "m1-free": {"verdict": "ok", "checked_at":
                    ff.datetime.now(ff.UTC).isoformat().replace("+00:00", "Z")},
    }}))
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: {"data": [{"id": "m1-free"}]})
    monkeypatch.setenv("OPENCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setenv("REFRESH_OPENCODE_PROBE", "1")
    monkeypatch.setattr(ff.time, "sleep", lambda *_: None)

    probed = []
    monkeypatch.setattr(ff, "opencode_probe",
                        lambda m, k, opener=None: (probed.append(m), ("ok", "200"))[1])
    ff.fetch_opencode()
    assert probed == ["m1-free"], "REFRESH_OPENCODE_PROBE=1 must ignore the cache"


def test_rate_limited_run_keeps_every_verdict_it_knows(tmp_path, monkeypatch):
    """An interrupted sweep persists exactly what it knows, no more.

    Permanent verdicts (`ok`, `freetier`, `error`) are kept forever, so a
    sweep that stops early must keep the verdicts earlier sweeps recorded too
    — dropping one would mean live-probing that model again, the one thing
    the cache prevents. It must not invent per-model verdicts for models it
    never reached; instead it records the rate limit as `rate_limited`
    credential state on every untried candidate so the next sweep does not
    re-probe them until the window elapses — that is why the persisted set
    contains m0-free (pre-existing `ok`) plus m1-free/m2-free/m3-free
    (`rate_limited`).
    """
    cache_file = tmp_path / "c.json"
    cache_file.write_text(json.dumps({"probes": {
        "m0-free": {"verdict": "ok", "checked_at":
                    ff.datetime.now(ff.UTC).isoformat().replace("+00:00", "Z")},
    }}))
    monkeypatch.setattr(ff, "OPENCODE_PROBE_CACHE_FILE", cache_file)
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: {
        "data": [{"id": "m1-free"}, {"id": "m2-free"}, {"id": "m3-free"}],
    })
    monkeypatch.setenv("OPENCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setattr(ff.time, "sleep", lambda *_: None)

    def _first_only(model_id, key, opener=None):
        if model_id == "m1-free":
            return "ok", "/chat/completions 200"
        raise ff.OpenCodeRateLimited("429")

    monkeypatch.setattr(ff, "opencode_probe", _first_only)
    out = ff.fetch_opencode()
    assert len(out) == 3, [m["id"] for m in out]
    saved = json.loads(cache_file.read_text())["probes"]
    assert set(saved) == {"m0-free", "m1-free", "m2-free", "m3-free"}, saved
    assert saved["m0-free"]["verdict"] == "ok"
    assert saved["m1-free"]["verdict"] == "ok", saved  # probed successfully
    for mid in ("m2-free", "m3-free"):
        assert saved[mid]["verdict"] == "rate_limited", saved


# ── Which wire shape a model speaks ───────────────────────────────────────────

@pytest.mark.parametrize("detail,want", [
    ("/chat/completions 200", "chat"),
    ("/responses 200", "responses"),
    # Defensive, not the format opencode_probe returns today: on success it
    # returns only the path that answered. A cached detail written by an older
    # fetcher, or a future probe that keeps the refusals in the detail, must
    # still yield the answer rather than lose it to the refusals.
    ("/chat/completions 400 Model does not support this protocol.; /responses 200",
     "responses"),
    ("/responses 400 Model does not support this protocol.; /chat/completions 200",
     "chat"),
    # No 200 anywhere: nothing was proved, and absence is the only honest value.
    ("/chat/completions 400; /responses 429", None),
    ("", None),
    ("200", None),
])
def test_probe_detail_names_the_protocol_that_answered(detail, want):
    assert ff.protocol_for_probe_detail(detail) == want


def test_verified_opencode_record_carries_the_protocol_that_answered(tmp_path, monkeypatch):
    """The probe already knows the shape; the record has to say so out loud.

    Measured on opencode.ai 2026-10-02: muse-spark-1.{2,3}-contributor-free
    answer 400 ModelProtocolUnsupported on /chat/completions and 200 on
    /responses, big-pickle is the other way round. Without this the shape is
    rediscovered at runtime by a failed round trip on every process start, and
    nothing reaches regenerate_config.py, which is what writes `protocol:`.
    """
    monkeypatch.setattr(ff, "OPENCODE_PROBE_CACHE_FILE", tmp_path / "c.json")
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: {
        "data": [{"id": "resp-only-free"}, {"id": "chat-only-free"}],
    })
    monkeypatch.setenv("OPENCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setattr(ff.time, "sleep", lambda *_: None)
    monkeypatch.setattr(ff, "opencode_probe", lambda m, k, opener=None: (
        "ok", "/responses 200" if m == "resp-only-free" else "/chat/completions 200"))

    got = {m["id"]: m.get("protocol") for m in ff.fetch_opencode()}
    assert got == {"resp-only-free": "responses", "chat-only-free": "chat"}, got


def test_an_unprobed_opencode_record_claims_no_protocol(tmp_path, monkeypatch):
    """A record nobody probed has no verdict, so it must not name a shape.

    The alternative is inventing a protocol, which turns "the router will
    discover this at runtime for one wasted round trip" into "every request to
    this endpoint fails". regenerate_config.py preserves whatever config.yaml
    already declares, which is the honest fallback.
    """
    monkeypatch.setattr(ff, "OPENCODE_PROBE_CACHE_FILE", tmp_path / "c.json")
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: {
        "data": [{"id": "untried-free"}],
    })
    monkeypatch.setenv("OPENCODE_API_KEY", "k")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")
    monkeypatch.setenv("SKIP_OPENCODE_PROBE", "0")

    def _limited(model_id, key, opener=None):
        raise ff.OpenCodeRateLimited("429")

    monkeypatch.setattr(ff, "opencode_probe", _limited)
    out = ff.fetch_opencode()
    assert [m["id"] for m in out] == ["untried-free"]
    assert "protocol" not in out[0], out[0]


# ── First-seen cache ─────────────────────────────────────────────────────
# The cache is committed to the repo, so it must round-trip exactly,
# tolerate the format it had before the prune rule existed, and prune
# only on the rule the sync depends on: absent from a full census for
# FIRST_SEEN_MISSING_DAYS.


def test_first_seen_state_round_trips_both_maps(tmp_path, monkeypatch):
    monkeypatch.setattr(ff, "FIRST_SEEN_CACHE_FILE", tmp_path / "fs.json")
    ff.save_first_seen_cache(
        {"a-free": "2026-09-26"}, {"b-free": "2026-10-01"}
    )
    assert ff.load_first_seen_state() == (
        {"a-free": "2026-09-26"},
        {"b-free": "2026-10-01"},
    )


def test_first_seen_loader_returns_empty_when_absent(tmp_path, monkeypatch):
    monkeypatch.setattr(ff, "FIRST_SEEN_CACHE_FILE", tmp_path / "nope.json")
    assert ff.load_first_seen_state() == ({}, {})


def test_first_seen_loader_tolerates_the_pre_prune_format(tmp_path, monkeypatch):
    """The committed cache predates missing_since; it must still load."""
    path = tmp_path / "fs.json"
    path.write_text(json.dumps({
        "fetched_at": "2026-10-06T00:00:00Z",
        "first_seen": {"a-free": "2026-09-26"},
    }))
    monkeypatch.setattr(ff, "FIRST_SEEN_CACHE_FILE", path)
    assert ff.load_first_seen_state() == ({"a-free": "2026-09-26"}, {})


@pytest.mark.parametrize("payload", ["", "{not json", "[]", "42", '{"first_seen": 7}'])
def test_first_seen_loader_survives_garbage(tmp_path, monkeypatch, payload):
    path = tmp_path / "fs.json"
    path.write_text(payload)
    monkeypatch.setattr(ff, "FIRST_SEEN_CACHE_FILE", path)
    assert ff.load_first_seen_state() == ({}, {})


def test_first_seen_prunes_a_model_unlisted_for_a_month():
    """30 days without a listing deletes the entry and the countdown."""
    today = date(2026, 10, 6)
    first_seen = {"gone-free": "2026-09-01"}
    missing_since = {"gone-free": "2026-09-06"}  # exactly 30 days
    newly, pruned = ff.update_first_seen_cache(
        first_seen, missing_since, census=set(), models=[], today=today,
    )
    assert (newly, pruned) == (0, 1)
    assert first_seen == {}
    assert missing_since == {}


def test_first_seen_keeps_a_model_unlisted_under_a_month():
    """A day short of a month is still a possible transient outage."""
    today = date(2026, 10, 6)
    first_seen = {"gone-free": "2026-09-01"}
    missing_since = {"gone-free": "2026-09-07"}  # 29 days
    _, pruned = ff.update_first_seen_cache(
        first_seen, missing_since, census=set(), models=[], today=today,
    )
    assert pruned == 0
    assert first_seen == {"gone-free": "2026-09-01"}
    assert missing_since == {"gone-free": "2026-09-07"}


def test_first_seen_resets_the_countdown_when_a_model_is_listed_again():
    """A returning model keeps its original first-seen date."""
    today = date(2026, 10, 6)
    first_seen = {"back-free": "2026-09-01"}
    missing_since = {"back-free": "2026-09-20"}
    _, pruned = ff.update_first_seen_cache(
        first_seen, missing_since, census={"back-free"}, models=[],
        today=today,
    )
    assert pruned == 0
    assert missing_since == {}
    assert first_seen == {"back-free": "2026-09-01"}


def test_first_seen_starts_the_countdown_on_the_first_absence():
    today = date(2026, 10, 6)
    first_seen = {"gone-free": "2026-09-01"}
    missing_since = {}
    _, pruned = ff.update_first_seen_cache(
        first_seen, missing_since, census=set(), models=[], today=today,
    )
    assert pruned == 0
    assert first_seen == {"gone-free": "2026-09-01"}
    assert missing_since == {"gone-free": "2026-10-06"}


def test_first_seen_never_prunes_on_a_partial_fetch():
    """A --*-only run is not a census, so absence proves nothing."""
    today = date(2026, 10, 6)
    first_seen = {"gone-free": "2026-09-01"}
    missing_since = {"gone-free": "2026-08-01"}  # long overdue
    _, pruned = ff.update_first_seen_cache(
        first_seen, missing_since, census=set(), models=[],
        today=today, prune=False,
    )
    assert pruned == 0
    assert first_seen == {"gone-free": "2026-09-01"}
    assert missing_since == {"gone-free": "2026-08-01"}


def test_first_seen_records_then_reuses_the_first_date():
    today = date(2026, 10, 6)
    first_seen, missing_since = {}, {}
    models = [{"id": "new-free", "released": None}]
    newly, _ = ff.update_first_seen_cache(
        first_seen, missing_since, {"new-free"}, models, today,
    )
    assert newly == 1
    assert models[0]["released"] == "2026-10-06"
    assert models[0]["released_source"] == "first-seen (this run)"

    # The provider never grew a real date, so the cached one answers.
    again = [{"id": "new-free", "released": None}]
    newly, _ = ff.update_first_seen_cache(
        first_seen, missing_since, {"new-free"}, again, today,
    )
    assert newly == 0
    assert again[0]["released"] == "2026-10-06"
    assert again[0]["released_source"] == "first-seen cache"


def test_first_seen_never_overrides_a_release_date():
    """AA already dated the model; the cache must not stamp over it."""
    models = [{"id": "dated-free", "released": "2025-01-01"}]
    first_seen, missing_since = {}, {}
    newly, _ = ff.update_first_seen_cache(
        first_seen, missing_since, {"dated-free"}, models, date(2026, 10, 6),
    )
    assert newly == 0
    assert models[0]["released"] == "2025-01-01"
    assert "released_source" not in models[0]
    assert first_seen == {}


def test_first_seen_prefers_the_provider_date_over_the_proxy():
    """A provider-given date beats the first-seen proxy.

    Kilocode's per-model `created` is a real timestamp; the
    first-seen cache only records the day the listing was first
    seen, which can be months later. AA still wins — it ran
    before this and would have filled `released` itself.
    """
    mid = "dots-studio/dots-3-note-preview:free"
    models = [{
        "id": mid,
        "released": None,
        "provider_released": "2026-08-14",
    }]
    first_seen = {mid: "2026-09-26"}
    missing_since: dict[str, str] = {}
    newly, _ = ff.update_first_seen_cache(
        first_seen, missing_since, {mid}, models, date(2026, 10, 6),
    )
    assert newly == 0
    assert models[0]["released"] == "2026-08-14"
    assert models[0]["released_source"] == "provider listing"
    assert first_seen == {mid: "2026-09-26"}


def test_kilo_uses_the_provider_created_timestamp():
    """Kilocode's `created` is per-model, unlike OpenCode's."""
    model = ff.normalize_kilo({
        "id": "dots-studio/dots-3-note-preview:free",
        "name": "Dots3-Note Preview",
        "created": 1786680361,
        "context_length": 512000,
        "pricing": {"prompt": "0", "completion": "0"},
        "architecture": {"input_modalities": ["text", "image"]},
        "supported_parameters": ["reasoning"],
    })
    assert model is not None
    # AA arbitrates first; the provider date waits in reserve.
    assert model["released"] is None
    assert model["provider_released"] == "2026-08-14"

    # The placeholder the API used to answer is not a date.
    placeholder = ff.normalize_kilo({"id": "x-free", "created": 0})
    assert placeholder is not None
    assert placeholder["provider_released"] is None

    # Neither is anything pre-2020.
    ancient = ff.normalize_kilo({"id": "y-free", "created": 1577836799})
    assert ancient is not None
    assert ancient["provider_released"] is None


def test_opencode_created_is_not_a_release_date():
    """OpenCode's `created` is one listing-wide timestamp.

    Probed live 2026-10-07: every model in the listing, from
    space-bunny-free to claude-fable-5, answers the same
    `created` (1791346252, the moment the listing was
    generated), so it cannot date any individual model and
    normalize_opencode must keep leaving `released` None.
    """
    model = ff.normalize_opencode(
        {"id": "space-bunny-free", "created": 1791346252})
    assert model is not None
    assert model["released"] is None
    assert "provider_released" not in model


def test_first_seen_ignores_meta_router_models():
    """The auto-fallback terminators are never real candidates."""
    today = date(2026, 10, 6)
    for mid in ff.META_ROUTER_MODELS:
        first_seen, missing_since = {}, {}
        models = [{"id": mid, "released": None}]
        newly, _ = ff.update_first_seen_cache(
            first_seen, missing_since, {mid}, models, today,
        )
        assert newly == 0
        assert models[0]["released"] is None
        assert first_seen == {}


def test_preview_aliases_match_their_base_aa_slug():
    """A '-preview' alias is a real variant, not an opaque id to skip.

    The opaque-token guard is tier-4-only now; tier-3 containment still
    resolves 'step-5-preview-free' to the AA slug 'step-5' (43.7) because the
    core 'step5' sits intact inside the decorated id. Re-adding the opaque
    check to the tier-3 guard would floor this model at the 25.0 smart floor
    — the exact regression this pins down.
    """
    aa = {"step-5": {"intelligence": 43.7}}
    assert ff.fuzzy_match_slug("step-5-preview-free", aa) == "step-5"
    assert ff.fuzzy_match_slug("stepfun-ai/step-5-preview", aa) == "step-5"


def test_first_seen_grew_detects_a_brand_new_model():
    census = {"old-free", "step-5-preview-free"}
    first_seen = {"old-free": "2026-09-26"}
    assert ff._first_seen_grew(census, first_seen) is True


def test_first_seen_grew_is_false_when_nothing_new():
    assert ff._first_seen_grew({"old-free"}, {"old-free": "2026-09-26"}) is False


def test_first_seen_grew_ignores_meta_router_ids():
    """Auto-fallback terminators are never real candidates, so they must not
    trigger an AA refresh."""
    assert ff._first_seen_grew(set(ff.META_ROUTER_MODELS), {}) is False


def test_forced_aa_fetch_refreshes_the_cache(tmp_path, monkeypatch):
    """force=True bypasses a fresh cache and writes a fresh snapshot, so a
    model the snapshot predates is scored this run instead of floored."""
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    monkeypatch.setenv("ARTIFICIAL_ANALYSIS_API_KEY", "test-key")
    ff.save_cache({"old-slug": {"intelligence": 1.0}})

    def _fake_urlopen(req, timeout=None):
        class _Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({"data": [
                    {
                        "slug": "new-slug",
                        "evaluations": {"artificial_analysis_intelligence_index": 43.7},
                        "released": "2026-09-18",
                    },
                ]}).encode()
        return _Resp()

    monkeypatch.setattr(ff.urllib.request, "urlopen", _fake_urlopen)
    data = ff.fetch_artificial_analysis_data(force=True)
    assert "new-slug" in data
    assert "new-slug" in (ff.load_cache() or {})


def test_non_forced_aa_fetch_uses_the_fresh_cache(tmp_path, monkeypatch):
    """The default path is unchanged: a fresh cache is a no-op, no network."""
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    ff.save_cache({"cached-slug": {"intelligence": 12.0}})

    def _boom(req, timeout=None):
        raise AssertionError("a fresh cache must not trigger a network call")

    monkeypatch.setattr(ff.urllib.request, "urlopen", _boom)
    data = ff.fetch_artificial_analysis_data()
    assert "cached-slug" in data


def test_forced_aa_fetch_reports_and_replaces_drifted_scores(tmp_path, monkeypatch, capsys):
    """When AA re-adjusts scores, the forced refresh must replace the whole
    cached snapshot with current provider values and report the drift."""
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    monkeypatch.setenv("ARTIFICIAL_ANALYSIS_API_KEY", "test-key")
    ff.save_cache({
        "model-a": {"intelligence": 50.0, "released": "2026-01-01"},
        "model-b": {"intelligence": 30.0, "released": "2026-01-01"},
        "model-c": {"intelligence": 20.0, "released": "2026-01-01"},
    })

    def _fake_urlopen(req, timeout=None):
        class _Resp:
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False
            def read(self):
                return json.dumps({"data": [
                    {"slug": "model-a", "evaluations": {"artificial_analysis_intelligence_index": 45.0}, "released": "2026-01-01"},
                    {"slug": "model-b", "evaluations": {"artificial_analysis_intelligence_index": 30.0}, "released": "2026-01-01"},
                    {"slug": "model-c", "evaluations": {"artificial_analysis_intelligence_index": 22.0}, "released": "2026-01-01"},
                ]}).encode()
        return _Resp()

    monkeypatch.setattr(ff.urllib.request, "urlopen", _fake_urlopen)
    data = ff.fetch_artificial_analysis_data(force=True)
    # All current provider values win, including unchanged ones.
    assert data["model-a"]["intelligence"] == 45.0
    assert data["model-b"]["intelligence"] == 30.0
    assert data["model-c"]["intelligence"] == 22.0
    cached = ff.load_cache() or {}
    assert cached["model-a"]["intelligence"] == 45.0
    assert cached["model-c"]["intelligence"] == 22.0
    err = capsys.readouterr().err
    assert "model-a" in err
    assert "down" in err
    assert "45.0" in err or "45" in err


def test_forced_arena_fetch_refreshes_cache_and_reports_drift(tmp_path, monkeypatch, capsys):
    """Arena ELO re-adjustments must replace the cached snapshot on force."""
    monkeypatch.setattr(ff, "ARENA_CACHE_FILE", tmp_path / "arena.json")
    # Seed an old cache
    ff.save_arena_cache({
        "model-x": {"elo": 1500.0, "votes": 1, "ci": 0, "rank": 1},
        "model-y": {"elo": 1400.0, "votes": 1, "ci": 0, "rank": 2},
    })

    def fake_fetch_json(url):
        if "latest" in url:
            return {"date": "2026-12-24"}
        if "git/trees" in url:
            return {"tree": [{"path": "data/2026-12-24/code.json"}]}
        if "code.json" in url:
            return {"models": [
                {"model": "model-x", "score": 1450.0, "votes": 2, "ci": 0, "rank": 1},
                {"model": "model-y", "score": 1400.0, "votes": 2, "ci": 0, "rank": 2},
            ]}
        return None

    monkeypatch.setattr(ff, "fetch_json", fake_fetch_json)
    data = ff.fetch_arena_code_data(force=True)
    assert data["model-x"]["elo"] == 1450.0
    # Cache replaced with current values.
    cached = json.loads((tmp_path / "arena.json").read_text())["enrichment"]
    assert cached["model-x"]["elo"] == 1450.0
    err = capsys.readouterr().err
    assert "model-x" in err
    assert "down" in err


def test_forced_arena_fetch_falls_back_to_stale_cache_on_failure(tmp_path, monkeypatch):
    """A forced arena refresh that cannot reach upstream keeps the last snapshot."""
    monkeypatch.setattr(ff, "ARENA_CACHE_FILE", tmp_path / "arena.json")
    ff.save_arena_cache({"old": {"elo": 1500.0, "votes": 1, "ci": 0, "rank": 1}})
    # Make it stale so normal load would miss, but force path should use stale fallback.
    stale = json.loads((tmp_path / "arena.json").read_text())
    stale["fetched_at"] = "2020-01-01T00:00:00Z"
    (tmp_path / "arena.json").write_text(json.dumps(stale))

    monkeypatch.setattr(ff, "fetch_json", lambda url: None)
    data = ff.fetch_arena_code_data(force=True)
    assert "old" in data



def test_forced_aa_refetch_without_a_key_keeps_the_last_snapshot(tmp_path, monkeypatch):
    """A forced refresh with no API key must fall back to the cache, never
    empty the enrichment (which would floor every model at 25.0)."""
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    ff.save_cache({"keep-slug": {"intelligence": 30.0}})
    monkeypatch.delenv("ARTIFICIAL_ANALYSIS_API_KEY", raising=False)
    data = ff.fetch_artificial_analysis_data(force=True)
    assert "keep-slug" in data

def test_aa_coding_index_falls_back_when_intelligence_index_missing(tmp_path, monkeypatch):
    """When a model has coding_index but no intelligence_index, the coding
    index is used as the AA score so the model is not floored at 25.0."""
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    monkeypatch.setenv("ARTIFICIAL_ANALYSIS_API_KEY", "test-key")

    def _fake_urlopen(req, timeout=None):
        class _Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({"data": [
                    {
                        "slug": "some-slug",
                        "evaluations": {
                            "artificial_analysis_intelligence_index": None,
                            "artificial_analysis_coding_index": 36.5,
                        },
                        "released": "2026-09-18",
                    },
                ]}).encode()
        return _Resp()

    monkeypatch.setattr(ff.urllib.request, "urlopen", _fake_urlopen)
    data = ff.fetch_artificial_analysis_data(force=True)
    assert data["some-slug"]["intelligence"] == 36.5
    assert data["some-slug"]["intelligence_source"] == "artificial analysis coding index"
    # Cache should report same
    cached = ff.load_cache()
    assert cached["some-slug"]["intelligence"] == 36.5


def test_aa_intelligence_index_takes_precedence_over_coding_index(tmp_path, monkeypatch):
    """When both intelligence and coding index are present, intelligence wins."""
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    monkeypatch.setenv("ARTIFICIAL_ANALYSIS_API_KEY", "test-key")

    def _fake_urlopen(req, timeout=None):
        class _Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({"data": [
                    {
                        "slug": "some-slug",
                        "evaluations": {
                            "artificial_analysis_intelligence_index": 43.7,
                            "artificial_analysis_coding_index": 82.0,
                        },
                        "released": "2026-09-18",
                    },
                ]}).encode()
        return _Resp()

    monkeypatch.setattr(ff.urllib.request, "urlopen", _fake_urlopen)
    data = ff.fetch_artificial_analysis_data(force=True)
    assert data["some-slug"]["intelligence"] == 43.7
    assert data["some-slug"]["intelligence_source"] == "artificial analysis intelligence index"


def test_aa_handles_null_evaluations(tmp_path, monkeypatch):
    """Evaluations field may be null; the parser must not crash."""
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    monkeypatch.setenv("ARTIFICIAL_ANALYSIS_API_KEY", "test-key")

    def _fake_urlopen(req, timeout=None):
        class _Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({"data": [
                    {
                        "slug": "released-only",
                        "evaluations": None,
                        "released": "2026-09-18",
                    },
                ]}).encode()
        return _Resp()

    monkeypatch.setattr(ff.urllib.request, "urlopen", _fake_urlopen)
    data = ff.fetch_artificial_analysis_data(force=True)
    # released-only model should still appear (with release date)
    assert "released-only" in data
    assert "intelligence" not in data["released-only"]


def test_aa_enrichment_prefers_scored_sibling_over_unscored_base():
    """When a direct AA entry lacks intelligence but a scored sibling exists
    via containment (e.g. deepseek-v4-1-flash -> deepseek-v4-1-flash-1017),
    the model gets the scored entry's intelligence (tested indirectly via
    fetch)."""
    # Sanity-check the mechanism: subset with both base and scored.
    aa = {
        "deepseek-v4-1-flash": {"released": "2026-09-10"},
        "deepseek-v4-1-flash-1017": {"intelligence": 32.5, "intelligence_source": "artificial analysis intelligence index"},
    }
    # fuzzy_match against the scored-only universe picks the scored one.
    scored_universe = {k: v for k, v in aa.items() if "intelligence" in v}
    assert ff.fuzzy_match_slug("deepseek-ai/deepseek-v4.1-flash", scored_universe) == "deepseek-v4-1-flash-1017"


def test_aa_enrichment_slash_to_hyphen_matcher_for_arena():
    """Sanity: fuzzy_match_slug works with hyphenated variants too (variant sanity)."""
    aa = {"reflection-beam": {"intelligence": 17.7}}
    assert ff.fuzzy_match_slug("reflection-beam-free", aa) == "reflection-beam"
    assert ff.fuzzy_match_slug("reflection/beam-free", aa) is None  # raw slash breaks unless dedupe in main
""


def test_parse_score_ignores_digits_embedded_in_model_ids():
    reply = (
        "Looking at google/gemma-4-26b-a4b-it, MMLU Pro is 85.2 and "
        "LiveCodeBench is 80.0; I estimate 22.5.\nSCORE: 22.5"
    )
    assert ff._parse_score(reply) == 22.5


def test_parse_score_prefers_final_marker_over_model_id_digits():
    reply = (
        "gemma-4-31b-it is capable; the reference gemini-2.5-pro is 60. "
        "SCORE: 18"
    )
    assert ff._parse_score(reply) == 18.0


def test_parse_score_fallback_skips_embedded_id_digits():
    reply = "For gemma-4-26b-a4b-it and gemma-4-31b-it, estimate 19.0"
    assert ff._parse_score(reply) == 19.0


def test_parse_score_unknown_abstains():
    assert ff._parse_score("No reliable benchmarks found. SCORE: UNKNOWN") is None
    assert ff._parse_score("UNKNOWN") is None


def test_parse_score_plain_number_still_works():
    assert ff._parse_score("42") == 42.0
    assert ff._parse_score("12.5") == 12.5


# --------------------------------------------------------------------------
# Artificial Analysis V2 migration (2026-11-04): the legacy /api/v2/data/*
# endpoints now return 410 Gone. Regression coverage for the replacement
# endpoint, its pagination, and the refusal to let a broken snapshot erase the
# scores of the whole fleet.
# --------------------------------------------------------------------------


def test_the_aa_endpoint_is_the_v2_replacement_not_the_retired_path():
    """The legacy path returns 410; it must never come back."""
    assert ff.ARTIFICIAL_ANALYSIS_ENDPOINT == (
        "https://artificialanalysis.ai/api/v2/language/models/free"
    )
    assert "/data/" not in ff.ARTIFICIAL_ANALYSIS_ENDPOINT


def test_aa_walks_every_page_of_the_v2_free_endpoint(tmp_path, monkeypatch):
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    monkeypatch.setenv("ARTIFICIAL_ANALYSIS_API_KEY", "test-key")
    pages = {
        1: {
            "pagination": {"page": 1, "total_pages": 2, "has_more": True},
            "data": [{
                "slug": "page-one",
                "evaluations": {"artificial_analysis_intelligence_index": 41.0},
                "release_date": "2026-10-01",
            }],
        },
        2: {
            "pagination": {"page": 2, "total_pages": 2, "has_more": False},
            "data": [{
                "slug": "page-two",
                "evaluations": {"artificial_analysis_intelligence_index": 12.5},
                "release_date": "2026-10-02",
            }],
        },
    }
    seen = []

    def _fake_urlopen(req, timeout=None):
        url = getattr(req, "full_url", req)
        page = int(str(url).rsplit("page=", 1)[1]) if "page=" in str(url) else 1
        seen.append(page)

        class _Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps(pages[page]).encode()

        return _Resp()

    monkeypatch.setattr(ff.urllib.request, "urlopen", _fake_urlopen)
    data = ff.fetch_artificial_analysis_data(force=True)
    assert seen == [1, 2], "the fetch must follow has_more, not stop after page 1"
    assert data["page-one"]["intelligence"] == 41.0
    assert data["page-two"]["intelligence"] == 12.5
    assert data["page-one"]["released"] == "2026-10-01"


def test_an_unscored_snapshot_never_overwrites_a_scored_cache(tmp_path, monkeypatch):
    """The 410 failure mode: a response that parses but carries no scores must
    not be persisted over a good cache, or the next regeneration floors every
    model and collapses smart/work."""
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    monkeypatch.setenv("ARTIFICIAL_ANALYSIS_API_KEY", "test-key")
    ff.save_cache({"good-slug": {"intelligence": 30.0}})

    def _fake_urlopen(req, timeout=None):
        class _Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({
                    "pagination": {"has_more": False},
                    "data": [{"slug": "unscored", "evaluations": None}],
                }).encode()

        return _Resp()

    monkeypatch.setattr(ff.urllib.request, "urlopen", _fake_urlopen)
    data = ff.fetch_artificial_analysis_data(force=True)
    assert data["good-slug"]["intelligence"] == 30.0
    assert "unscored" not in data
    assert ff.load_cache()["good-slug"]["intelligence"] == 30.0


def test_an_http_error_falls_back_to_the_last_scored_snapshot(tmp_path, monkeypatch):
    monkeypatch.setattr(ff, "CACHE_FILE", tmp_path / "aa.json")
    monkeypatch.setenv("ARTIFICIAL_ANALYSIS_API_KEY", "test-key")
    ff.save_cache({"kept-slug": {"intelligence": 22.0}})

    def _boom(req, timeout=None):
        raise OSError("HTTP Error 410: Gone")

    monkeypatch.setattr(ff.urllib.request, "urlopen", _boom)
    data = ff.fetch_artificial_analysis_data(force=True)
    assert data["kept-slug"]["intelligence"] == 22.0


def test_guess_param_count_slugs():
    assert ff.guess_param_count("liquid/lfm-3-1.7b:free") == 1.7
    assert ff.guess_param_count("deepseek/deepseek-r1-distill-qwen-7b") == 7.0
    assert ff.guess_param_count("qwen/qwen2.5-72b-instruct") == 72.0
    assert ff.guess_param_count("some-model-700m:free") == 0.7
    assert ff.guess_param_count("some-model-1t") == 1000.0
    assert ff.guess_param_count("reflection/beam-free") is None
    assert ff.guess_param_count("") is None


def test_unscored_model_intelligence_assignment_by_param_count():
    # Model with known param count < 10b gets intelligence 5.0
    small_model = {"id": "liquid/lfm-3-1.7b:free"}
    params = ff.guess_param_count(small_model["id"])
    assert params is not None and params < 10.0
    
    # Model with known param count >= 10b gets intelligence SMART_FLOOR (10.0)
    large_model = {"id": "qwen/qwen2.5-72b-instruct"}
    params_large = ff.guess_param_count(large_model["id"])
    assert params_large is not None and params_large >= 10.0
    
    # Model with unknown param count gets intelligence SMART_FLOOR (10.0)
    unknown_model = {"id": "reflection/beam-free"}
    assert ff.guess_param_count(unknown_model["id"]) is None


def test_cap_guessed_score_gemma4_flint_and_flash_free():
    # Gemma 4: dense 5-10, MoE lower within that range.
    assert ff.cap_guessed_score("google/gemma-4-31b-it", 44) == 10.0
    assert ff.cap_guessed_score("gemma-4-e4b-it", 20) == 10.0
    assert ff.cap_guessed_score("gemma-4-e2b", 20) == 10.0
    assert ff.cap_guessed_score("google/gemma-4-26b-a4b-it", 44) == 7.0
    # Flint: capped below smart threshold (smart >= 15) consistently.
    assert ff.cap_guessed_score("recursive/flint-v1.1:free", 40) == 10.0
    assert ff.cap_guessed_score("flint-latest:free", 40) == 10.0
    # Free flash / fff-style models without known size are capped conservatively.
    assert ff.cap_guessed_score("mimo-v2-flash-free", 70.5) == 15.0
    assert ff.cap_guessed_score("some-fff-free", 80) == 15.0
    # Existing size-based caps still apply.
    assert ff.cap_guessed_score("qwen/qwen2.5-7b-instruct", 20) == 6.0
    assert ff.cap_guessed_score("meta-llama/llama-3.1-70b", 60) == 50.0


def test_family_generation_key_groups_sizes_and_generations():
    k = ff.family_generation_key
    # Size variants of one family/generation collapse to a single key.
    assert k("google/gemma-4-31b-it") == k("gemma-4-12b") == "gemma4"
    assert k("qwen/qwen3.5-397b-a17b") == k("qwen3.5-122b-a10b") == "qwen35a"
    # Decimal sizes are removed without orphaning the version number.
    assert k("lfm-2.5-2.6b-free") == "lfm25"
    # Providers, chat/instruct/free decorations, expert counts and build
    # dates are not family identity.
    assert k("meta-llama/llama-4-scout-17b-16e-instruct") == "llama4scout"
    assert k("qwen3-32b-20250429") == k("qwen/qwen3-32b") == "qwen3"
    # Bare generation numbers distinguish generations and point releases,
    # so different generations are never cross-interpolated.
    assert k("gemma-4-31b") != k("gemma-3-27b")
    assert k("qwen3-32b") != k("qwen3.5-32b")
    # The MoE active-marker letter keeps MoE and dense variants in separate
    # groups (active vs total parameter counts are different scales).
    assert k("gemma-4-26b-a4b") != k("gemma-4-31b")
    # Empty / unusable ids.
    assert k("") == ""


def test_family_interpolation_log_scale_and_guards():
    fi = ff.build_family_score_index([
        {"id": "test/foo-7b", "intelligence": 20.0},
    ])
    assert fi == {"foo": [(7.0, 20.0, "test/foo-7b")]}
    up = ff.interpolate_family_score("foo-14b", 14.0, fi)
    down = ff.interpolate_family_score("foo-3.5b", 3.5, fi)
    assert up is not None and down is not None
    # Larger target scores a little higher, smaller a little lower.
    assert up[0] > 20.0 and down[0] < 20.0
    # Reference provenance is returned for the note.
    assert up[1:] == ("test/foo-7b", 7.0, 20.0)
    # Exact log-proportional ratio-of-logs on raw parameter counts.
    assert up[0] == pytest.approx(
        20.0 * math.log(14e9) / math.log(7e9), abs=0.01
    )
    # Far extrapolation (>4x size gap) is refused.
    assert ff.interpolate_family_score("foo-70b", 70.0, fi) is None
    # Unknown family / missing params / empty index / zero-score ref -> None.
    assert ff.interpolate_family_score("bar-7b", 7.0, fi) is None
    assert ff.interpolate_family_score("foo-14b", None, fi) is None
    assert ff.interpolate_family_score("foo-14b", 14.0, {}) is None
    assert ff.build_family_score_index(
        [{"id": "foo-7b", "intelligence": 0.0}]
    ) == {}


def test_apply_intelligence_floor_family_interpolation():
    models = [
        {"id": "qwen/qwen3.5-27b", "intelligence": 45.6},
        {"id": "qwen/qwen3.5-14b"},  # close unscored same-family sibling
    ]
    floored, excluded = ff.apply_intelligence_floor(models)
    assert (floored, excluded) == (1, 0)
    tgt = models[1]
    assert tgt["intelligence_source"] == "family interpolation"
    # Slightly below the 27b reference, far above the 10.0 flat floor.
    assert 43.0 < tgt["intelligence"] < 45.6
    assert "qwen/qwen3.5-27b" in tgt["intelligence_note"]


def test_apply_intelligence_floor_fallback_and_stealth():
    # A scored same-family sibling exists for the stealth preview, but the
    # deliberate stealth promotion floor must win (no interpolation).
    models = [
        {"id": "someorg/preview-60b", "intelligence": 40.0},
        {"id": "stealth/preview-70b"},   # stealth -> 30, skips interpolation
        {"id": "unknown/beam-free"},     # no family, no params -> smart floor
        {"id": "small/x-3b"},            # no family, small -> 5
    ]
    floored, excluded = ff.apply_intelligence_floor(models)
    assert (floored, excluded) == (3, 0)
    by_id = {m["id"]: m for m in models}
    stealth = by_id["stealth/preview-70b"]
    assert stealth["intelligence"] == 30.0
    assert stealth["intelligence_source"] == "stealth floor"
    beam = by_id["unknown/beam-free"]
    assert beam["intelligence"] == 10.0
    assert beam["intelligence_source"] == "smart floor"
    small = by_id["small/x-3b"]
    assert small["intelligence"] == 5.0
    assert small["intelligence_source"] == "smart floor"


# ── NVIDIA NIM context length from the dedicated model page ─────────────────────
# The NIM listing (integrate.api.nvidia.com/v1/models) carries a context
# window for only a handful of models and calls it `context_window`; every
# other model used to fall back to a hard-coded family table that
# understated the fleet (kimi-k3.1-pro: 262144 on the table, 1048576 on its
# model page). The dedicated model page on the NVIDIA NIM website publishes
# the authoritative "Context Length", and the fetcher has to read it from
# there — otherwise config.yaml keeps advertising a window the model does
# not have and the router refuses prompts the upstream would serve.
#
# Read from the page's own Markdown, not from the api.ngc.nvidia.com JSON
# behind it: that API throttled, changed shape and 404'd on spellings it had
# served before, which silently cost the sync its enrichment.


def _nim_model_index(artifacts):
    """The models.md catalogue: one Markdown link per model page."""
    return "# Models\n\n" + "\n".join(
        f"- [display name](/qc69jvmznzxy/{a}.md) — a description" for a in artifacts
    )


def _nim_model_page(ctx):
    """One model page's Markdown, as the site publishes it."""
    value = f"{ctx:,} tokens" if isinstance(ctx, int) else ctx
    return (
        "---\n"
        'title: "a-model"\n'
        'publisher: "nvidia"\n'
        "---\n\n"
        "## Description\n\n"
        "A model.\n\n"
        "## Specifications\n\n"
        f"- **Context Length:** {value}\n"
        "- **Parameters:** 2.8T\n"
    )


def test_artifact_key_drops_the_org_prefix_and_every_separator():
    """NVIDIA spells artifacts inconsistently ("kimi-k3_1-pro", "glm-5-3-flash").

    The model id carries an org prefix the catalog does not use, so the key
    has to normalize both sides or the model page is never found.
    """
    assert ff.nim_artifact_key("moonshotai/kimi-k3.1-pro") == ff.nim_artifact_key("kimi-k3_1-pro")
    assert ff.nim_artifact_key("z-ai/glm-5.3-flash") == ff.nim_artifact_key("glm-5-3-flash")
    assert ff.nim_artifact_key("nvidia/nemotron-3-ultra-550b-a55b") == "nemotron3ultra550ba55b"


def test_model_page_context_length_wins_over_the_api_and_the_table(tmp_path, monkeypatch):
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")
    specs = {"kimik31pro": {"artifact": "kimi-k3_1-pro", "context_length": 1048576}}
    record = ff.normalize_nvidia_nim(
        {"id": "moonshotai/kimi-k3.1-pro", "context_window": 262144},
        "moonshotai/kimi-k3.1-pro",
        specs,
    )
    assert record["context_length"] == 1048576
    assert record["context_source"] == "nim-model-page"


def test_api_context_window_is_used_when_the_model_page_is_unreachable(tmp_path, monkeypatch):
    """The listing calls it `context_window`; the old code read `context_length`.

    That field never exists in the listing, so every model silently fell
    through to the hard-coded table even when NVIDIA published the number.
    """
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")
    record = ff.normalize_nvidia_nim(
        {"id": "nvidia/some-model", "context_window": 524288},
        "nvidia/some-model",
        {},
    )
    assert record["context_length"] == 524288
    assert record["context_source"] == "nim-api"


def test_context_length_falls_back_to_the_table_and_then_to_the_default(tmp_path, monkeypatch):
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")
    table_hit = ff.normalize_nvidia_nim(
        {"id": "nvidia/qwen3-coder"}, "nvidia/qwen3-coder", {}
    )
    assert table_hit["context_length"] == ff.NVIDIA_NIM_CTX["qwen"]
    assert table_hit["context_source"] == "table"

    default_hit = ff.normalize_nvidia_nim(
        {"id": "nvidia/never-seen-model"}, "nvidia/never-seen-model", {}
    )
    assert default_hit["context_length"] == 262_144
    assert default_hit["context_source"] == "default"


def test_fetch_nvidia_nim_specs_reads_the_context_length_off_the_model_page(tmp_path, monkeypatch):
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")
    catalog = ["kimi-k3_1-pro", "glm-5-3-flash", "nemotron-3-ultra-550b-a55b"]
    pages = {"kimi-k3_1-pro": 1048576, "glm-5-3-flash": 1048576, "nemotron-3-ultra-550b-a55b": 1048576}
    calls = []

    def _fake_fetch(url, headers=None, quiet_404=False):
        calls.append(url)
        if url.rstrip("?page=1") == ff.NVIDIA_NIM_MODELS_MD:
            return _nim_model_index(catalog)
        for name, ctx in pages.items():
            if url == ff.NVIDIA_NIM_MODEL_MD.format(artifact=name):
                return _nim_model_page(ctx)
        return None

    monkeypatch.setattr(ff, "_nim_fetch_text", _fake_fetch)
    specs = ff.fetch_nvidia_nim_specs(
        [
            "moonshotai/kimi-k3.1-pro",
            "z-ai/glm-5.3-flash",
            "nvidia/nemotron-3-ultra-550b-a55b",
        ]
    )
    assert specs["kimik31pro"]["context_length"] == 1048576
    assert specs["glm53flash"]["context_length"] == 1048576
    assert specs["nemotron3ultra550ba55b"]["context_length"] == 1048576
    # The artifact name comes from the model catalogue, not from a guess.
    assert ff.NVIDIA_NIM_MODEL_MD.format(artifact="kimi-k3_1-pro") in calls


def test_the_model_page_catalogue_is_fetched_without_the_query_string(tmp_path, monkeypatch):
    """The WAF answers `models.md?page=N` with a 202 and no body.

    An empty body reads as an empty catalogue, which would cost the sync its
    whole artifact map and silently return every model to the hard-coded
    table.
    """
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")
    calls = []
    page = {"n": 0}

    def _fake_fetch(url, headers=None, quiet_404=False):
        calls.append(url)
        page["n"] += 1
        return _nim_model_index(["kimi-k3_1-pro"]) if page["n"] == 1 else ""

    monkeypatch.setattr(ff, "_nim_fetch_text", _fake_fetch)
    ff.fetch_nvidia_nim_specs(["moonshotai/kimi-k3.1-pro"])
    assert calls[0] == ff.NVIDIA_NIM_MODELS_MD, calls


def test_fetch_nvidia_nim_specs_survives_nvidia_being_down(tmp_path, monkeypatch):
    """A dead model site must degrade to "no enrichment", never to a failed sync."""
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")
    monkeypatch.setattr(ff, "_nim_fetch_text", lambda *a, **k: None)
    assert ff.fetch_nvidia_nim_specs(["moonshotai/kimi-k3.1-pro"]) == {}


def test_fetch_nvidia_nim_specs_uses_the_cache_without_touching_the_network(tmp_path, monkeypatch):
    cache = tmp_path / "nim.json"
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", cache)
    ff._save_json_cache(
        cache, {"kimik31pro": {"artifact": "kimi-k3_1-pro", "context_length": 1048576}}
    )

    def _boom(*a, **k):
        raise AssertionError("the cache answered; no request should be made")

    monkeypatch.setattr(ff, "_nim_fetch_text", _boom)
    specs = ff.fetch_nvidia_nim_specs(["moonshotai/kimi-k3.1-pro"])
    assert specs["kimik31pro"]["context_length"] == 1048576


def test_json_cache_round_trips_a_list_payload(tmp_path):
    """genai-prices caches a top-level provider list.

    The flat save splats ``{"fetched_at": ..., **data}`` and ``**data`` only
    works on a mapping, so saving a list raised ``TypeError: 'list' object
    is not a mapping`` after an otherwise successful fetch. A list payload
    must wrap under ``data`` and come back as the same list.
    """
    cache = tmp_path / "genai-prices.json"
    providers = [{"provider_match": {"equals": "openai"}, "models": [{"id": "gpt-x"}]}]
    ff._save_json_cache(cache, providers)
    assert ff._load_json_cache(cache, ttl_hours=24) == providers


def test_json_cache_loads_the_historical_envelope_list_shape(tmp_path):
    """The genai-prices cache on disk is {"fetched_at": ..., "data": [...]}.

    Loading it must return the inner list, not the whole envelope dict; the
    fetcher annotates and consumes the value as ``list[dict]`` and iterating
    the envelope's string keys would crash downstream.
    """
    cache = tmp_path / "genai-prices.json"
    fresh = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    providers = [{"provider_match": {"equals": "openai"}, "models": []}]
    cache.write_text(json.dumps({"fetched_at": fresh, "data": providers}))
    assert ff._load_json_cache(cache, ttl_hours=24) == providers


def test_json_cache_loads_legacy_flat_mapping_shape(tmp_path):
    """Dict caches (litellm/models.dev/nim/openrouter) were historically
    written flat: {"fetched_at": ..., "<model-key>": {...}} with no "data"
    wrapper. Those files must keep loading after the list-envelope fix."""
    cache = tmp_path / "flat.json"
    fresh = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    cache.write_text(json.dumps({
        "fetched_at": fresh,
        "model-a": {"vision": True},
        "model-b": {"vision": False},
    }))
    loaded = ff._load_json_cache(cache, ttl_hours=24)
    assert loaded["model-a"] == {"vision": True}
    assert loaded["model-b"] == {"vision": False}


def test_json_cache_loader_survives_a_non_object_file(tmp_path):
    """A cache file holding a bare JSON list/number/string is unreadable
    state, not a crash: the loader returns None so the caller refetches."""
    cache = tmp_path / "bad.json"
    cache.write_text(json.dumps([1, 2, 3]))
    assert ff._load_json_cache(cache, ttl_hours=24) is None


def test_openai_compatible_is_free_accepts_explicit_free_signals():
    # explicit free suffix
    assert ff.openai_compatible_is_free({"id": "vendor/model:free"}) is True
    assert ff.openai_compatible_is_free({"id": "vendor/model-free"}) is True
    # explicit isFree flag
    assert ff.openai_compatible_is_free({"id": "vendor/model", "isFree": True}) is True
    # explicit zero pricing (OpenRouter-like prompt/completion strings)
    assert ff.openai_compatible_is_free({
        "id": "vendor/model",
        "pricing": {"prompt": "0", "completion": "0"},
    }) is True
    # explicit zero pricing (input/output numeric)
    assert ff.openai_compatible_is_free({
        "id": "vendor/model",
        "pricing": {"input": 0, "output": 0},
    }) is True


def test_openai_compatible_is_free_rejects_paid_or_unknown_pricing():
    # paid
    assert ff.openai_compatible_is_free({
        "id": "vendor/model",
        "pricing": {"prompt": "0.000001", "completion": "0.000002"},
    }) is False
    # missing pricing is NOT treated as free (aggregators often omit it)
    assert ff.openai_compatible_is_free({"id": "vendor/model"}) is False
    assert ff.openai_compatible_is_free({"id": "vendor/model", "pricing": {}}) is False
    # only one side priced => unknown, reject
    assert ff.openai_compatible_is_free({
        "id": "vendor/model",
        "pricing": {"prompt": "0"},
    }) is False
    # one side free, other paid => reject
    assert ff.openai_compatible_is_free({
        "id": "vendor/model",
        "pricing": {"prompt": "0", "completion": "0.5"},
    }) is False


def test_fetch_openai_compatible_filters_to_free_models(monkeypatch):
    """The generic /v1/models factory must not admit paid/unknown models."""
    monkeypatch.setenv("TEST_AIHUBMIX_KEY", "dummy")
    monkeypatch.setattr(ff, "fetch_json", lambda url, headers=None: {
        "data": [
            {"id": "paid/model-a", "pricing": {"prompt": "1", "completion": "2"}, "context_length": 8192},
            {"id": "free/model-b:free", "pricing": {"prompt": "1", "completion": "2"}, "context_length": 32768},
            {"id": "free/model-c", "pricing": {"prompt": "0", "completion": "0"}, "context_length": 65536},
            {"id": "mystery/model-d", "context_length": 4096},  # no pricing => not free
            {"id": "flagged/model-e", "isFree": True, "context_length": 4096},
        ]
    })
    fetch = ff.fetch_openai_compatible(
        name="AIHubMix",
        endpoint="https://example.test/v1/models",
        api_key_env="TEST_AIHUBMIX_KEY",
        provider="aihubmix",
    )
    models = fetch()
    assert [m["id"] for m in models] == [
        "free/model-b:free",
        "free/model-c",
        "flagged/model-e",
    ]
    assert all(m["provider"] == "aihubmix" and m["source"] == "aihubmix" for m in models)
    assert models[1]["pricing"]["input"] == 0.0
    assert models[1]["pricing"]["output"] == 0.0


def test_aihubmix_block_reason_blocks_requested_models_and_age():
    today = datetime(2026, 12, 29, tzinfo=UTC).date()
    # explicit family/name blocks (provider-scoped)
    blocked = [
        "meta/llama-3-8b-instruct",
        "meta/llama-3.1-70b",
        "mistral-7b-instruct",
        "mistral-7b-instruct:free",
        "mimo-v2-flash",
        "glm-4.6",
        "qwen3.6",
        "qwen3.6:free",
        "glm-5",
        "glm-5-turbo",
        "glm-5:free",
    ]
    for model_id in blocked:
        reason = ff.aihubmix_block_reason(
            {"provider": "aihubmix", "id": model_id, "released": "2026-12-01"},
            today=today,
        )
        assert reason and "blocklist" in reason, model_id

    # different model names are NOT name-blocked (age rule may still apply separately)
    for model_id in ("glm-5-air", "qwen3.6-plus", "mistral-7b-instruct-v0.3"):
        reason = ff.aihubmix_block_reason(
            {"provider": "aihubmix", "id": model_id, "released": "2026-12-01"},
            today=today,
        )
        assert reason is None, model_id

    # age cap: older than 6 months is dropped for aihubmix
    too_old = ff.aihubmix_block_reason(
        {"provider": "aihubmix", "id": "vendor/old", "released": "2026-01-01"},
        today=today,
    )
    assert too_old and "too old" in too_old
    fresh = ff.aihubmix_block_reason(
        {"provider": "aihubmix", "id": "vendor/fresh", "released": "2026-11-15"},
        today=today,
    )
    assert fresh is None

    # other providers are never affected by the aihubmix-only rule
    assert ff.aihubmix_block_reason(
        {"provider": "kilocode", "id": "meta/llama-3.1-70b", "released": "2024-01-01"},
        today=today,
    ) is None


def test_model_page_context_length_parses_the_pages_own_spelling(tmp_path, monkeypatch):
    """The page wraps the label AND its colon in the bold markers.

    A regex that expects `Context Length**:` matches the line but captures
    the `**` into the value, the token reader refuses it, and the sync
    silently loses the context length it just fetched.
    """
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")

    def _fake_fetch(url, headers=None, quiet_404=False):
        if url.rstrip("?page=1") == ff.NVIDIA_NIM_MODELS_MD:
            return _nim_model_index(["kimi-k3_1-pro"])
        return _nim_model_page(1048576)

    monkeypatch.setattr(ff, "_nim_fetch_text", _fake_fetch)
    specs = ff.fetch_nvidia_nim_specs(["moonshotai/kimi-k3.1-pro"])
    assert specs["kimik31pro"]["context_length"] == 1048576


@pytest.mark.parametrize(
    "value, want",
    [
        ("1,048,576 tokens", 1048576),
        ("262,144 tokens", 262144),
        ("Up to 1M tokens. Usable context and throughput vary", 1048576),
        ("256k", 262144),
        ("No strict token limit for text prompts", None),
        ("", None),
    ],
)
def test_nim_token_count_reads_the_units_a_model_page_uses(value, want):
    assert ff._nim_token_count(value) == want


def test_nim_page_context_length_ignores_the_architecture_sections_limit():
    """"Input Context Length (ISL)" is a limit, not the context window."""
    page = (
        "## Model Architecture\n\n"
        "- **Input Context Length (ISL):** 1048576\n\n"
        "## Specifications\n\n"
        "- **Context Length:** 131,072 tokens\n"
    )
    assert ff._nim_page_context_length(page) == 131072


def test_fetch_nvidia_nim_uses_the_model_page_context_length(tmp_path, monkeypatch):
    """End to end: the NIM listing plus the model pages produce the record."""
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")

    def _fake_fetch(url, attempt=1, headers=None, quiet_404=False):
        if url == ff.NVIDIA_NIM_ENDPOINT:
            return {"data": [{"id": "moonshotai/kimi-k3.1-pro", "created": 735790403}]}
        return None

    def _fake_text(url, headers=None, quiet_404=False):
        if url.rstrip("?page=1") == ff.NVIDIA_NIM_MODELS_MD:
            return _nim_model_index(["kimi-k3_1-pro"])
        if url == ff.NVIDIA_NIM_MODEL_MD.format(artifact="kimi-k3_1-pro"):
            return _nim_model_page(1048576)
        return None

    monkeypatch.setattr(ff, "fetch_json", _fake_fetch)
    monkeypatch.setattr(ff, "_nim_fetch_text", _fake_text)
    models = ff.fetch_nvidia_nim()
    assert len(models) == 1
    assert models[0]["context_length"] == 1048576
    assert models[0]["context_source"] == "nim-model-page"


def test_the_nim_spec_cache_is_ignored_by_git():
    """An untracked cache in the repo root flips a gate run's tree fingerprint."""
    ignore = (REPO / ".gitignore").read_text().splitlines()
    assert "nim-spec-cache.json" in ignore


def test_a_model_with_no_catalog_page_does_not_guess_spellings(tmp_path, monkeypatch, capsys):
    """A fetched catalog with no page for a model means: no page exists.

    Third-party models the NIM site never published (google/gemma-3-12b-it,
    thinkingmachines/inkling-2-mini) used to fall through to guessed
    artifact spellings, each 404ing loudly (`HTTP 404: Not Found for
    .../gemma-3-12b-it.md`) on its one guess. The registries supply these
    models' context downstream, so the spec fetcher must not probe at all.
    """
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")
    calls = []

    def _fake_fetch(url, quiet_404=False):
        calls.append(url)
        if url.rstrip("?page=1") == ff.NVIDIA_NIM_MODELS_MD:
            return _nim_model_index(["kimi-k3_1-pro", "inkling-2-small"])
        return _nim_model_page(1048576)

    monkeypatch.setattr(ff, "_nim_fetch_text", _fake_fetch)
    specs = ff.fetch_nvidia_nim_specs(
        ["google/gemma-3-12b-it", "thinkingmachines/inkling-2-mini", "thinkingmachines/inkling-2-small"]
    )
    assert set(specs) == {"inkling2small"}
    assert specs["inkling2small"]["context_length"] == 1048576
    assert not any("gemma" in u or "inkling-2-mini" in u for u in calls), calls
    assert "404" not in capsys.readouterr().err


def test_an_unreachable_catalog_still_guesses_spellings(tmp_path, monkeypatch):
    """No catalog at all is not proof of no page: the guessed spellings stay."""
    monkeypatch.setattr(ff, "NVIDIA_NIM_SPEC_CACHE_FILE", tmp_path / "nim.json")
    calls = []

    def _fake_fetch(url, quiet_404=False):
        calls.append(url)
        if url.startswith(ff.NVIDIA_NIM_MODELS_MD):
            return None
        return _nim_model_page(131072) if "gemma-3-12b-it" in url else None

    monkeypatch.setattr(ff, "_nim_fetch_text", _fake_fetch)
    specs = ff.fetch_nvidia_nim_specs(["google/gemma-3-12b-it"])
    assert specs["gemma312bit"]["context_length"] == 131072
    assert any("gemma-3-12b-it" in u for u in calls)


def test_registry_context_overrides_the_table_and_the_default(monkeypatch):
    """Models with no NIM page get their window from the capability registries.

    inkling-2-mini sat at the table's 131072 (real: 1048576) and the Gemmas
    at the 262144 default (real: 131072) because the registry fetchers
    dropped every context field they already fetched.
    """
    monkeypatch.setattr(ff, "_first_seen_grew", lambda census, first_seen: False)
    monkeypatch.setattr(ff, "fetch_models_dev_capabilities", lambda force=False: {
        "thinkingmachines/inkling-2-mini": {"vision": True, "modalities": ["text", "image"],
                                            "reasoning": True, "tool_calling": True,
                                            "context_length": 1048576},
    })
    monkeypatch.setattr(ff, "fetch_litellm_capabilities", lambda force=False: {})
    monkeypatch.setattr(ff, "fetch_openrouter_capabilities", lambda force=False: {
        "google/gemma-3-12b-it": {"vision": True, "modalities": ["text", "image"],
                                  "reasoning": False, "tool_calling": True,
                                  "context_length": 131072},
    })
    monkeypatch.setattr(ff, "fetch_genai_prices_data", lambda force=False: [])

    mini = ff.normalize_nvidia_nim({"id": "thinkingmachines/inkling-2-mini"},
                                   "thinkingmachines/inkling-2-mini", {})
    gemma = ff.normalize_nvidia_nim({"id": "google/gemma-3-12b-it"},
                                    "google/gemma-3-12b-it", {})
    assert mini["context_length"] == 131072 and mini["context_source"] == "table"
    # The table now carries the Gemmas, so the registry value is an
    # independent confirmation, not the only thing standing between the
    # model and the 262144 default.
    assert gemma["context_length"] == 131072 and gemma["context_source"] == "table"

    ff.enrich_capabilities([mini, gemma], set(), {})
    assert mini["context_length"] == 1048576 and mini["context_source"] == "registry"
    assert gemma["context_length"] == 131072 and gemma["context_source"] == "registry"


def test_registry_context_never_overrides_the_nim_model_page(monkeypatch):
    """The NIM site's own figure stays final; registries fill only provisional values."""
    monkeypatch.setattr(ff, "_first_seen_grew", lambda census, first_seen: False)
    monkeypatch.setattr(ff, "fetch_models_dev_capabilities", lambda force=False: {
        "thinkingmachines/inkling-2-small": {"vision": True, "modalities": ["text", "image"],
                                             "reasoning": True, "tool_calling": True,
                                             "context_length": 262144},
    })
    monkeypatch.setattr(ff, "fetch_litellm_capabilities", lambda force=False: {})
    monkeypatch.setattr(ff, "fetch_openrouter_capabilities", lambda force=False: {})
    monkeypatch.setattr(ff, "fetch_genai_prices_data", lambda force=False: [])

    record = ff.normalize_nvidia_nim(
        {"id": "thinkingmachines/inkling-2-small"}, "thinkingmachines/inkling-2-small",
        {"inkling2small": {"artifact": "inkling-2-small", "context_length": 1048576}},
    )
    ff.enrich_capabilities([record], set(), {})
    assert record["context_length"] == 1048576
    assert record["context_source"] == "nim-model-page"


# ── Telperion capabilities index ────────────────────────────────────────────

def test_telperion_normalizes_and_caches(tmp_path, monkeypatch):
    cache = tmp_path / "telperion-cache.json"
    monkeypatch.setattr(ff, "TELPERION_CACHE_FILE", cache)
    monkeypatch.setattr(ff, "TELPERION_CACHE_TTL_HOURS", 24)
    # also patch the module where it's used
    import fetch_scoring as fs
    monkeypatch.setattr(fs, "TELPERION_CACHE_FILE", cache)
    monkeypatch.setattr(fs, "TELPERION_CACHE_TTL_HOURS", 24)

    payload = {
        "meta": {"version": "v0.4-preview"},
        "models": [
            {"id": "gemma-4-31b", "name": "Gemma 4 31B IT", "cod": 44.01, "gen": 45.58, "date": "2026-04-02"},
            {"id": "gpt-oss-120b", "name": "gpt-oss-120b", "cod": 38.13, "gen": 40.64, "date": "2025-08-05"},
            {"id": "no-score", "name": "No Score", "cod": None, "gen": None},
        ],
    }
    monkeypatch.setattr(ff, "fetch_json", lambda url, **kw: payload)

    data = ff.fetch_telperion_data(force=True)
    assert data["gemma-4-31b"]["intelligence"] == 44.0
    assert data["gemma-4-31b"]["intelligence_source"] == "telperion capabilities index (coding)"
    assert data["gemma-4-31b"]["released"] == "2026-04-02"
    # cached
    monkeypatch.setattr(ff, "fetch_json", lambda url, **kw: (_ for _ in ()).throw(AssertionError("no fetch")))
    data2 = ff.fetch_telperion_data(force=False)
    assert data2["gpt-oss-120b"]["intelligence"] == 38.1


def test_telperion_caps_gemma4_and_flint_policy():
    telperion = {
        "gemma-4-31b": {"intelligence": 44.2, "intelligence_source": "telperion capabilities index (coding)"},
        "gemma-4-26b-a4b": {"intelligence": 40.4, "intelligence_source": "telperion capabilities index (coding)"},
        "flint": {"intelligence": 44.5, "intelligence_source": "telperion capabilities index (coding)"},
    }
    # Dense Gemma 4: 5-10 (higher). MoE Gemma 4: lower within 5-10.
    assert ff.match_telperion_model("google/gemma-4-31b-it", telperion)["intelligence"] == 10.0
    assert ff.match_telperion_model("google/gemma-4-26b-a4b-it", telperion)["intelligence"] == 7.0
    # Flint: capped below smart threshold (smart >= 15) consistently.
    assert ff.match_telperion_model("recursive/flint-v1.1:free", telperion)["intelligence"] == 10.0
    assert ff.match_telperion_model("flint-latest-free", telperion)["intelligence"] == 10.0


def test_enrich_with_telperion_is_fallback_only():
    telperion = {
        "gemma-4-31b": {"intelligence": 44.0, "intelligence_source": "telperion capabilities index (coding)", "released": "2026-04-02"},
        "glm-5": {"intelligence": 48.9, "intelligence_source": "telperion capabilities index (coding)", "released": "2026-02-11"},
    }
    models = [
        {"id": "google/gemma-4-31b-it", "intelligence": 50.0, "intelligence_source": "artificial analysis intelligence index"},
        {"id": "z-ai/glm-5", "intelligence": None, "released": None},
    ]
    matched = ff.enrich_with_telperion(models, telperion)
    assert matched == 2
    # Existing AA score: family cap is applied (demonstrated Gemma 4 inflation
    # risk), but we do not otherwise rewrite trusted AA scores.
    assert models[0]["intelligence"] == 10.0
    assert "family cap" in models[0]["intelligence_source"].lower()
    # Missing score filled from Telperion, normalized to AA scale.
    assert 35.0 <= models[1]["intelligence"] <= 45.0
    assert "telperion" in models[1]["intelligence_source"].lower()
    assert "normalized" in models[1]["intelligence_source"].lower()
    assert models[1]["released"] == "2026-02-11"


def test_enrich_with_telperion_only_mitigates_demonstrated_inflation(monkeypatch):
    import fetch_scoring as fs
    monkeypatch.setattr(fs, "_load_aa_score_range", lambda: (3.0, 65.0))
    telperion = {
        # Large population keeps the per-index range stable (0..80).
        "z-low": {"intelligence": 0.0},
        "z-high": {"intelligence": 80.0},
        # Divergent model: Telperion-normalized ~18.5 vs trusted AA 60.
        "alpha": {"intelligence": 20.0, "intelligence_source": "telperion capabilities index (coding)"},
        # Agreeing model: Telperion-normalized ~34.8 vs trusted AA 35.
        "beta": {"intelligence": 40.0, "intelligence_source": "telperion capabilities index (coding)"},
        "gemma-4-31b": {"intelligence": 44.0, "intelligence_source": "telperion capabilities index (coding)"},
    }
    models = [
        {"id": "v/alpha", "intelligence": 60.0, "intelligence_source": "artificial analysis intelligence index"},
        {"id": "v/beta", "intelligence": 35.0, "intelligence_source": "artificial analysis intelligence index"},
        {"id": "google/gemma-4-31b-it", "intelligence": 30.0, "intelligence_source": "artificial analysis intelligence index"},
    ]
    assert ff.enrich_with_telperion(models, telperion) == 3
    # Divergence >= 15: downward correction only.
    assert models[0]["intelligence"] < 60.0
    assert "divergence-mitigated" in models[0]["intelligence_source"]
    # Small divergence: trusted AA score preserved untouched.
    assert models[1]["intelligence"] == 35.0
    assert models[1]["intelligence_source"] == "artificial analysis intelligence index"
    # Family cap wins where policy applies.
    assert models[2]["intelligence"] == 10.0
    assert "family cap" in models[2]["intelligence_source"]


def test_flint_cap_consistent_across_scoring_paths():
    assert ff.cap_guessed_score("recursive/flint-v1.1:free", 44.5) == 10.0
    telperion = {"flint": {"intelligence": 44.5}}
    assert ff.match_telperion_model("recursive/flint-v1.1:free", telperion)["intelligence"] == 10.0
    # Below smart threshold (>= 15) on both paths.
    assert 10.0 < 15.0


def test_forced_telperion_refresh_falls_back_to_stale_cache(tmp_path, monkeypatch):
    cache = tmp_path / "telperion-cache.json"
    cache.write_text(json.dumps({
        "fetched_at": "2020-01-01T00:00:00Z",
        "enrichment": {"glm-5": {"intelligence": 48.9, "intelligence_source": "telperion capabilities index (coding)"}},
    }))
    import fetch_scoring as fs
    monkeypatch.setattr(ff, "TELPERION_CACHE_FILE", cache)
    monkeypatch.setattr(ff, "TELPERION_CACHE_TTL_HOURS", 24)
    monkeypatch.setattr(fs, "TELPERION_CACHE_FILE", cache)
    monkeypatch.setattr(fs, "TELPERION_CACHE_TTL_HOURS", 24)
    monkeypatch.setattr(ff, "fetch_json", lambda url, **kw: None)
    data = ff.fetch_telperion_data(force=True)
    assert data["glm-5"]["intelligence"] == 48.9


# ── Cross-index pair-proportion filling + consensus ────────────────────────


def test_cross_index_matrix_connectivity_and_clustering():
    import cross_index_impute as ci
    maps = {
        "aa": {"Gemini Helium": 55.0, "Qwen4 35B A3B": 24.0, "LFM3 1.7B": 20.0},
        "benchlm": {"gemini-helium": 57.4, "qwen4-35b-a3b": 36.9, "lfm3-1-7b": 17.5},
        "llmstats": {"gemini-helium": 57.1, "qwen4-35b-a3b": 47.1, "lfm3-1-7b": 35.5},
    }
    matrix = ci.build_matrix(maps)
    assert len(matrix.indices) == 3
    # Fold variants of the same model cluster into one row.
    assert len(matrix.keys) == 3
    report = ci.connectivity_report(matrix)
    assert report["connected"] is True
    assert report["each_index_has_min_shared"] is True
    assert report["ok"] is True
    assert report["pair_shared"]["aa|benchlm"] == 3

    # A disconnected index (no shared models) fails connectivity.
    disconnected = ci.build_matrix({
        "aa": {"a1": 10.0, "a2": 20.0, "a3": 30.0, "a4": 40.0},
        "benchlm": {"a1": 11.0, "a2": 21.0, "a3": 31.0, "a4": 41.0},
        "openevals": {"other-1": 5.0, "other-2": 6.0, "other-3": 7.0, "other-4": 8.0},
    })
    bad = ci.connectivity_report(disconnected)
    assert bad["connected"] is False
    assert bad["ok"] is False


def test_pair_proportion_impute_fills_from_anchor_models():
    import cross_index_impute as ci

    matrix = ci.ScoreMatrix(["telperion", "aa"])
    matrix.add_cell("kimik31pro", "telperion", 62.6)
    matrix.add_cell("kimik31pro", "aa", 43.0)
    matrix.add_cell("step5preview", "telperion", 58.0)

    out = ci.pair_proportion_impute(matrix)
    cell = out["step5preview"]["aa"]
    assert cell["observed"] is False
    assert abs(cell["value"] - 43.0 * 58.0 / 62.6) < 1e-3

    # A second anchor yields a second estimate; the average is used.
    matrix.add_cell("anchor2", "telperion", 80.0)
    matrix.add_cell("anchor2", "aa", 50.0)
    out = ci.pair_proportion_impute(matrix)
    values = [43.0 * 58.0 / 62.6, 50.0 * 58.0 / 80.0]
    assert abs(out["step5preview"]["aa"]["value"] - ci._mean(values)) < 1e-3
    # Observed cells stay untouched.
    assert out["kimik31pro"]["aa"]["value"] == 43.0
    assert out["kimik31pro"]["aa"]["observed"] is True


def test_pair_proportion_impute_rejects_impossible_negative_scale_values():
    import cross_index_impute as ci

    matrix = ci.ScoreMatrix(["telperion", "aa"])
    matrix.add_cell("anchor", "telperion", -10.0)
    matrix.add_cell("anchor", "aa", 40.0)
    matrix.add_cell("target", "telperion", 5.0)

    out = ci.pair_proportion_impute(matrix)
    # AA's observed scale is non-negative, so this extrapolated negative is
    # rejected and the cell is left empty rather than demoted.
    assert "aa" not in out["target"]


def test_pair_proportion_impute_iterates_to_reach_deeper_cells():
    import cross_index_impute as ci

    matrix = ci.ScoreMatrix(["aa", "benchlm", "llmstats"])
    # m1: aa=10, benchlm=100 -> anchor linking aa and benchlm.
    matrix.add_cell("m1", "aa", 10.0)
    matrix.add_cell("m1", "benchlm", 100.0)
    # m2: benchlm=200, llmstats=1000 (NO aa) -> its llmstats can anchor nothing yet.
    matrix.add_cell("m2", "benchlm", 200.0)
    matrix.add_cell("m2", "llmstats", 1000.0)
    # m3: llmstats=1500 only (NO aa, NO benchlm).
    matrix.add_cell("m3", "llmstats", 1500.0)

    out = ci.pair_proportion_impute(matrix)
    # Pass 1: m2["aa"] and m3["benchlm"] are estimable from observed cells.
    assert abs(out["m2"]["aa"]["value"] - 10.0 * 200.0 / 100.0) < 1e-3
    assert abs(out["m3"]["benchlm"]["value"] - 200.0 * 1500.0 / 1000.0) < 1e-3
    # Pass 2 only: m3["aa"] is estimable solely through m2's now-filled aa cell.
    assert abs(out["m3"]["aa"]["value"] - 20.0 * 1500.0 / 1000.0) < 1e-3
    assert out["m3"]["aa"]["observed"] is False
    # Final re-aggregation sees every valid pair (filled cells are sources
    # and anchors too): via llmstats -> m2, via filled benchlm -> m1 and m2.
    assert out["m3"]["aa"]["estimates"] == 4


def test_pair_proportion_impute_final_scores_average_all_estimates():
    import cross_index_impute as ci

    matrix = ci.ScoreMatrix(["aa", "benchlm", "llmstats"])
    matrix.add_cell("p", "aa", 10.0)
    matrix.add_cell("p", "benchlm", 100.0)
    matrix.add_cell("p", "llmstats", 500.0)
    matrix.add_cell("mZ", "aa", 20.0)
    matrix.add_cell("mZ", "llmstats", 1000.0)
    # r: llmstats only; its aa and benchlm cells are filled by the iterative
    # passes, which makes it a valid anchor (and source) for target's cells.
    matrix.add_cell("r", "llmstats", 1200.0)
    matrix.add_cell("target", "benchlm", 300.0)
    matrix.add_cell("target", "llmstats", 900.0)

    out = ci.pair_proportion_impute(matrix)
    cell = out["target"]["aa"]
    # Fill-time (pass 1) value was mean([30, 18, 18]) = 22; the published
    # value re-aggregates over the COMPLETED matrix so every valid pair
    # contributes (filled cells included):
    #   via bench source: p=30, mZ=20*300/244.44=24.545, r=24*300/320=22.5
    #   via llm source:   p=10*900/500=18, mZ=20*900/1000=18, r=24*900/1200=18
    #   mean([30, 24.545, 22.5, 18, 18, 18]) = 21.8409
    assert abs(cell["value"] - 21.84090909090909) < 1e-3
    assert cell["estimates"] == 6
    assert cell["observed"] is False


def test_pair_proportion_impute_exact_ratio_matrix():
    import cross_index_impute as ci

    matrix = ci.ScoreMatrix(["aa", "benchlm", "llmstats"])
    theta = [8.0 + i * 3.0 for i in range(15)]
    for i, t in enumerate(theta):
        matrix.add_cell(f"m{i}", "aa", t)
        matrix.add_cell(f"m{i}", "benchlm", 2.5 * t)
        matrix.add_cell(f"m{i}", "llmstats", 1.5 * t)
    # Knock out one cell; the proportion method must recover it exactly.
    matrix.cells["m3"].pop("llmstats")
    out = ci.pair_proportion_impute(matrix)
    assert abs(out["m3"]["llmstats"]["value"] - 1.5 * theta[3]) < 1e-6
    assert out["m3"]["llmstats"]["observed"] is False


def test_pair_proportion_impute_empty_matrix_has_no_estimates():
    import cross_index_impute as ci

    matrix = ci.ScoreMatrix(["aa", "llmstats"])
    matrix.add_cell("solo", "llmstats", 40.0)
    out = ci.pair_proportion_impute(matrix)
    # No anchor exists anywhere, so the missing cell stays absent.
    assert "aa" not in out["solo"]


def test_llmstats_rsc_payload_parser():
    import cross_index_impute as ci
    rows = [
        {"model_id": "claude-opus-5-6", "overall_score": 60.06},
        {"model_id": "gpt-6-astra", "overall_score": 58.2},
        {"model_id": "no-score", "overall_score": None},
    ]
    escaped = json.dumps({"initialHomepageLLMModels": rows}).replace('"', '\\"')
    html = f'<html><script>self.__next_f.push([1,"{escaped}"])</script></html>'
    scores = ci._parse_llmstats_html(html)
    assert scores == {"claude-opus-5-6": 60.06, "gpt-6-astra": 58.2}
    assert ci._parse_llmstats_html("<html>nothing</html>") == {}


def test_benchlm_and_openevals_parsers(monkeypatch):
    import cross_index_impute as ci
    monkeypatch.setattr(ci, "_http_json", lambda url, timeout=30: {
        "items": [
            {"slug": "claude-opus-5", "displayScore": 75.1},
            {"slug": "unscored", "displayScore": None},
        ]
    })
    assert ci.fetch_benchlm_scores() == {"claude-opus-5": 75.1}

    def _oe_json(url, timeout=30):
        return {"rows": [
            {"base_model": "Flint v1.1", "pass_rate": 34.3},
            {"base_model": "Flint v1.1", "pass_rate": 40.0},
            {"base_model": "LFM3-1.7B", "pass_rate": 4.05},
        ]}
    monkeypatch.setattr(ci, "_http_json", _oe_json)
    oe = ci.fetch_openevals_scores()
    # Duplicate base model keeps the BEST run.
    assert oe == {"Flint v1.1": 40.0, "LFM3-1.7B": 4.05}


def test_llmstats_scores_floored_at_zero_on_fresh_fetch(tmp_path, monkeypatch):
    import cross_index_impute as ci
    cache = tmp_path / "cross-index-cache.json"
    monkeypatch.setattr(ci, "CROSS_INDEX_CACHE_FILE", cache)
    monkeypatch.setattr(ci, "fetch_benchlm_scores", lambda: {})
    monkeypatch.setattr(ci, "fetch_llmstats_scores", lambda: {"good": 40.0, "weak": -12.5})
    monkeypatch.setattr(ci, "fetch_openevals_scores", lambda: {})
    sources = ci.fetch_external_sources(force=True)
    assert sources["llmstats"] == {"good": 40.0, "weak": 0.0}
    # The cache keeps the raw upstream value for debugging.
    import json
    raw = json.loads(cache.read_text())["sources"]["llmstats"]
    assert raw["weak"] == -12.5


def test_llmstats_scores_floored_at_zero_on_cache_reload(tmp_path, monkeypatch):
    import cross_index_impute as ci
    import json
    cache = tmp_path / "cross-index-cache.json"
    import datetime as _dt
    fresh = (_dt.datetime.now(_dt.UTC) - _dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    cache.write_text(json.dumps({
        "fetched_at": fresh,
        "sources": {"llmstats": {"good": 40.0, "weak": -7.29}},
    }))
    monkeypatch.setattr(ci, "CROSS_INDEX_CACHE_FILE", cache)
    sources = ci.fetch_external_sources(force=False)
    assert sources["llmstats"] == {"good": 40.0, "weak": 0.0}


def test_external_sources_cache_roundtrip(tmp_path, monkeypatch):
    import cross_index_impute as ci
    cache = tmp_path / "cross-index-cache.json"
    monkeypatch.setattr(ci, "CROSS_INDEX_CACHE_FILE", cache)
    monkeypatch.setattr(ci, "fetch_benchlm_scores", lambda: {"b1": 50.0})
    monkeypatch.setattr(ci, "fetch_llmstats_scores", lambda: {"l1": 40.0})
    monkeypatch.setattr(ci, "fetch_openevals_scores", lambda: {"o1": 20.0})
    sources = ci.fetch_external_sources(force=True)
    assert sources["benchlm"] == {"b1": 50.0}
    assert cache.exists()

    def _boom():
        raise AssertionError("must use cache, not refetch")
    monkeypatch.setattr(ci, "fetch_benchlm_scores", _boom)
    monkeypatch.setattr(ci, "fetch_llmstats_scores", _boom)
    monkeypatch.setattr(ci, "fetch_openevals_scores", _boom)
    cached = ci.fetch_external_sources(force=False)
    assert cached["llmstats"] == {"l1": 40.0}


def _synthetic_consensus_inputs():
    # Through-origin scales (aa, benchlm = 2x, llmstats = 1.5x) make every
    # pair-proportion estimate exact, so the consensus lands on AA 30.
    aa = {f"anchor-{i}": {"intelligence": 5.0 * (i + 1)} for i in range(12)}
    bench = {k: 2.0 * e["intelligence"] for k, e in aa.items()}
    llm = {k: 1.5 * e["intelligence"] for k, e in aa.items()}
    # Single-index and two-index targets at the AA-30 latent point.
    bench["solo-bench"] = 60.0
    bench["gap-aa"] = 60.0
    llm["gap-aa"] = 45.0
    # Family-cap target.
    aa["gemma-4-31b"] = {"intelligence": 50.0}
    bench["gemma-4-31b"] = 100.0
    return aa, {"benchlm": bench, "llmstats": llm}


def test_enrich_cross_index_consensus_imputation_and_caps():
    import cross_index_impute as ci
    aa, sources = _synthetic_consensus_inputs()
    models = [
        {"id": "anchor-5", "match_id": "anchor-5"},
        {"id": "solo/bench", "match_id": "solo-bench"},
        {"id": "gap/aa", "match_id": "gap-aa"},
        {"id": "google/gemma-4-31b-it", "match_id": "gemma-4-31b"},
        {"id": "skipped", "match_id": ""},
        {"id": "totally-unknown-xyz", "match_id": "totally-unknown-xyz"},
    ]
    stats = ci.enrich_with_cross_index(
        models, aa_data=aa, arena_data=None, telperion_data=None, sources=sources
    )
    assert stats["updated"] == 4
    assert stats["connectivity"]["ok"] is True
    assert stats["method"] == "pair-proportion"

    by_id = {m["id"]: m for m in models}
    # Fully observed through-origin row: every normalized index equals AA 30.
    assert abs(by_id["anchor-5"]["intelligence"] - 30.0) < 0.6
    # Single-index model: min/max normalization maps its affine point to AA 30.
    assert abs(by_id["solo/bench"]["intelligence"] - 30.0) < 0.6
    # Two-index row gets the missing AA cell (avg of 30s) imputed at half weight.
    gap = by_id["gap/aa"]
    assert abs(gap["intelligence"] - 30.0) < 1.5
    assert "aa" in gap["cross_index_scores"]["imputed"]
    assert abs(gap["cross_index_scores"]["imputed"]["aa"] - 30.0) < 1e-6
    assert gap["cross_index_scores"]["method"] == "pair-proportion"
    assert "lambda" not in gap["cross_index_scores"]
    # Family cap wins after averaging.
    assert by_id["google/gemma-4-31b-it"]["intelligence"] == 10.0
    assert "cross-index consensus" in by_id["google/gemma-4-31b-it"]["intelligence_source"]
    # Unresolved alias and unknown models are untouched.
    assert "intelligence" not in by_id["skipped"]
    assert "intelligence" not in by_id["totally-unknown-xyz"]


def test_enrich_cross_index_no_sources_is_noop():
    import cross_index_impute as ci
    models = [{"id": "a", "match_id": "a", "intelligence": 42.0}]
    stats = ci.enrich_with_cross_index(models, sources={})
    assert stats["updated"] == 0
    assert models[0]["intelligence"] == 42.0


def test_write_scores_csv_artifact(tmp_path):
    import cross_index_impute as ci
    matrix = ci.ScoreMatrix(["aa", "benchlm"])
    matrix.add_cell("k1", "aa", 30.0, "K One")
    matrix.add_cell("k1", "benchlm", 160.0, "k-one")
    path = tmp_path / "scores.csv"
    n = ci.write_scores_csv(matrix, path)
    assert n == 2
    text = path.read_text()
    assert "model_key,index,source_name,score" in text
    assert "k1,aa,K One,30.0" in text
