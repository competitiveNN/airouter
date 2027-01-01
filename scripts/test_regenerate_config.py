#!/usr/bin/env python3
"""Regression tests for config.yaml regeneration.

The bug these guard: `regenerate_config.py` located the `models:` block with
a bare `config.find('models:')`. config.yaml's own header comment contains the
literal text "/v1/models:" (describing the max_context_tokens floor) on line
~51, well before the real top-level `models:` key on line ~144. `find` matched
the comment, so the "preserved" header was the first ~3 KB of a ~28 KB file
and every run deleted the entire `providers:` section — all 13 provider URLs
and api_key_env entries. The daemon would then start with zero providers.

These tests assert on STRUCTURE (all providers survive, the header is
byte-identical), not merely "the output is valid YAML" — a validity-only check
passes happily on a config that has lost every provider.
"""

import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parent.parent
CONFIG = REPO / "config.yaml"
GENERATOR = REPO / "src" / "regenerate_config.py"


def _load_generator():
    spec = importlib.util.spec_from_file_location("regenerate_config", GENERATOR)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gen = _load_generator()


_TERMINATOR_RE = re.compile(
    r"(?m)^(?P<prov> +)- provider: opencode\n(?P<key> +)model: big-pickle"
    r"(?:  #.*)?\n(?P=key)vision: true\n"
)


def _terminator_block(text):
    """The shipped work terminator entry (provider+model+vision lines).

    Indent-agnostic: the file is written by both the generator and the
    daemon's SaveConfig, and pinning one width made every substitution a
    silent no-op the moment the other writer ran.
    """
    m = _TERMINATOR_RE.search(text)
    assert m, "shipped config carries no opencode/big-pickle terminator"
    return m


def _fast_chain_end(text):
    """Offset where the fast chain ends (start of the next profile key)."""
    m = re.search(r"(?m)^ +large:[ \t]*\n", text)
    assert m, "no large profile after fast"
    return m


def _synthetic_config():
    """A minimal config in the shape merge_models_section both expects and
    preserves: the canonical HEADER_COMMENT, a providers block, one models
    section, and NO blank line before `models:` (the shipped file's shape --
    merge rstrips the header and re-joins with a single newline).

    Synthetic on purpose. These tests used to read the shipped config.yaml,
    and the daemon's SaveConfig (comment-less YAML marshal) rewrites that file
    without the header on every dashboard edit, so the fixtures drifted the
    moment one such rewrite landed (2026-12-20). A test that pins the content
    of a runtime artifact is a test that fails on the next write to it.
    """
    return (
        gen.HEADER_COMMENT.strip()
        + "\n"
        + "providers:\n"
        + "  test:\n"
        + "    url: https://example.test\n"
        + "    api_key_envs:\n"
        + "      - TEST_API_KEY\n"
        + "models:\n"
        + "  smart:\n"
        + "    chain:\n"
        + "      - provider: test\n"
        + "        model: m\n"
        + "        vision: false\n"
        + "        intelligence: 40.0\n"
        + "        context_length: 1000\n"
    )


def test_models_anchor_skips_header_comment():
    """The anchor must find the real top-level key, not a comment mentioning it.

    This is the direct regression: the old code used find('models:') and hit
    the "/v1/models:" text in the header comment. The synthetic fixture
    carries the same trap -- HEADER_COMMENT mentions /v1/models -- so a
    regression lands on the comment and fails the assertions below exactly as
    it would on the shipped file's header.
    """
    text = _synthetic_config()
    assert "/v1/models:" in text, "fixture must carry the /v1/models: comment trap"
    start, end = gen.find_models_section(text)
    anchored = text[start:start + len("models:")]
    assert anchored == "models:", f"anchor landed on {anchored!r}, not the real key"

    # The header the generator preserves must contain the providers block.
    header = text[:start]
    assert "providers:" in header, (
        "the preserved header is missing providers: — the generator would delete "
        "every provider definition"
    )
    # And it must be well past the header comment region, not a sliver: a
    # regression landing on the comment still fails here.
    assert len(header) > len(text) * 0.10, (
        f"preserved header is only {len(header)} of {len(text)} bytes; the anchor "
        "is matching something near the top of the file"
    )


def test_regeneration_preserves_all_providers():
    """Every provider, url and api_key_env must survive a regeneration."""
    before = yaml.safe_load(CONFIG.read_text())
    before_providers = before["providers"]

    # A models block that would be spliced in.
    new_models = "models:\n  smart:\n    chain:\n      - provider: kilocode\n"

    merged = gen.merge_models_section(CONFIG.read_text(), new_models)
    after = yaml.safe_load(merged)

    assert set(after["providers"]) == set(before_providers), (
        "provider set changed during regeneration: "
        f"{set(before_providers) ^ set(after['providers'])}"
    )
    for name, prov in before_providers.items():
        assert after["providers"][name] == prov, f"provider {name} was modified"


def test_regenerated_config_is_byte_identical_on_repeat():
    """Splicing the same models block twice must be a no-op (idempotent).

    Synthetic fixture (see _synthetic_config): the shipped config.yaml is
    runtime state the daemon rewrites comment-less, and a fixture that is not
    already in merge's fixed-point shape fails the byte-identity assertion
    for reasons that have nothing to do with idempotency.
    """
    text = _synthetic_config()
    start, end = gen.find_models_section(text)
    new_models = text[start:end]

    once = gen.merge_models_section(text, new_models)
    twice = gen.merge_models_section(once, new_models)
    assert once == twice, "regeneration is not idempotent; the file grows or drifts"
    # Sanity: the round trip must not have changed anything at all, since we
    # fed the existing block back in.
    assert once.rstrip("\n") == text.rstrip("\n"), (
        "re-splicing the existing models block altered the file"
    )


def test_header_comments_survive_regeneration():
    """The header is documentation. Losing it is how the bug stayed invisible.

    Synthetic fixture (see _synthetic_config): the markers must be present in
    the input and survive the splice. The generator's prepend path
    (merge_models_section re-adds HEADER_COMMENT when they are missing) is
    what restores a header the daemon's SaveConfig stripped.
    """
    text = _synthetic_config()
    start, _ = gen.find_models_section(text)
    header = text[:start]

    merged = gen.merge_models_section(text, "models:\n  smart:\n    chain: []\n")
    merged_header = merged[: merged.find("\nmodels:")]

    for marker in ("#", "max_context_tokens"):
        assert marker in header, f"fixture is missing {marker!r}; test has drifted"
        assert marker in merged_header, f"regeneration dropped {marker!r} from the header"


@pytest.mark.parametrize(
    "mutation,expect_problem",
    [
        ("drop_providers", "providers"),
        ("drop_api_key_env", "api_key_env"),
        ("empty_chain", "empty chain"),
    ],
)
def test_validate_rejects_broken_configs(mutation, expect_problem):
    """The pre-write validator must catch config that would break the daemon."""
    text = CONFIG.read_text()
    parsed = yaml.safe_load(text)

    if mutation == "drop_providers":
        parsed.pop("providers")
    elif mutation == "drop_api_key_env":
        for prov in parsed["providers"].values():
            prov.pop("api_key_env", None)
            prov.pop("api_key_envs", None)
    elif mutation == "empty_chain":
        parsed["models"]["smart"]["chain"] = []

    broken = yaml.safe_dump(parsed)
    problems = gen.validate_config_text(broken)
    assert problems, f"validator accepted a config with a {mutation} defect"
    joined = " ".join(problems).lower()
    assert expect_problem in joined, f"unexpected validation problems: {problems}"

def test_validator_accepts_the_real_config():
    assert gen.validate_config_text(CONFIG.read_text()) == []


def test_dry_run_is_the_default(tmp_path):
    """Without --write the generator must not touch the file.

    The original script wrote unconditionally while printing output that read
    like a dry run; that is what destroyed the config with no safety net.
    """
    text = CONFIG.read_text()
    tmp = tmp_path / "config.yaml.testwrite"
    original_path = gen.CONFIG_PATH
    try:
        gen.CONFIG_PATH = str(tmp)
        tmp.write_text(text)
        # A candidate identical to the current content, plus one that differs,
        # must both leave the file untouched without --write.
        gen.write_config_atomically(text, text, [])
        assert tmp.read_text() == text
        start, end = gen.find_models_section(text)
        changed = gen.merge_models_section(text, text[start:end] + "\n# touched\n")
        assert changed != text
        gen.write_config_atomically(text, changed, [])
        assert tmp.read_text() == text, "dry run wrote to the file"
    finally:
        gen.CONFIG_PATH = original_path
        if tmp.exists():
            tmp.unlink()


def test_write_requires_flag_and_makes_backup(tmp_path, monkeypatch):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(CONFIG.read_text())
    monkeypatch.setattr(gen, "CONFIG_PATH", str(cfg))

    text = cfg.read_text()
    start, end = gen.find_models_section(text)
    changed = gen.merge_models_section(text, text[start:end] + "\n# touched\n")
    assert changed != text

    # Without --write: untouched, no backup.
    gen.write_config_atomically(text, changed, [])
    assert cfg.read_text() == text
    assert not (tmp_path / "config.yaml.bak").exists()

    # With --write: applied, and a backup exists.
    gen.write_config_atomically(text, changed, ["--write"])
    assert cfg.read_text() != text
    assert (tmp_path / "config.yaml.bak").exists(), "no backup made before writing"
    assert (tmp_path / "config.yaml.bak").read_text() == text


def test_write_refuses_invalid_config(tmp_path, monkeypatch):
    """A regeneration that would drop providers must never be written."""
    cfg = tmp_path / "config.yaml"
    text = CONFIG.read_text()
    cfg.write_text(text)
    monkeypatch.setattr(gen, "CONFIG_PATH", str(cfg))

    # A models block is fine, but splice it into a file we then corrupt so the
    # merged result is invalid: header intact, providers stripped.
    merged = gen.merge_models_section(text, "models:\n  smart:\n    chain:\n      - provider: kilocode\n")
    parsed = yaml.safe_load(merged)
    parsed.pop("providers")
    broken = yaml.safe_dump(parsed)

    with pytest.raises(SystemExit):
        gen.write_config_atomically(text, broken, ["--write"])
    assert cfg.read_text() == text, "file was modified despite failing validation"


# --------------------------------------------------------------------------
# Distribution rules (scripts/sync-instruction.txt rules 3, 6, 9, 11).
#
# These pin two things the rules are written down as but nothing enforced:
# the exact shape of the trailing comment, and the terminator choice. The
# terminator is a constant — opencode/big-pickle, carried by the `work`
# profile only — and the comment records the probe verdict behind it. A rule
# that is only prose decays into a wrong config.
# --------------------------------------------------------------------------


def _model(model_id, provider, score=None, *, ctx=0, vision=False, elo=None,
           source=None, verified=None, probe_age_days=None, protocol=None):
    from datetime import UTC, datetime, timedelta
    return gen.Model(
        id=model_id,
        name=model_id,
        provider=provider,
        context_length=ctx,
        intelligence=score,
        intelligence_source=source,
        intelligence_note=None,
        elo=elo,
        vision=vision,
        raw={},
        protocol=protocol,
        verified=verified,
        probe_checked_at=(
            None if probe_age_days is None
            else datetime.now(UTC) - timedelta(days=probe_age_days)
        ),
    )


def _auto(model_id, provider, *, verified=None, age_days=0.0):
    """An auto-router record as --probe-auto writes it.

    `verified=None` means the probe reached no verdict (not probed, or a 429 /
    5xx / timeout), which is a different field value from `verified=False`
    ("the provider refused it") and behaves differently. A verdict without a
    timestamp is also untrusted, so every non-None verdict here is timestamped
    unless the test is about staleness.
    """
    return _model(model_id, provider, None, verified=verified, probe_age_days=age_days)


def _catalog(*, verified=None, age_days=0.0):
    """The (opencode, big-pickle) catalog record as --probe-auto writes it."""
    return {("opencode", "big-pickle"): _auto("big-pickle", "opencode",
                                               verified=verified, age_days=age_days)}


def test_terminator_is_opencode_regardless_of_chain_counts():
    """The terminator is fixed: opencode/big-pickle, whatever the chain holds.

    Two kilocode endpoints and nine opencode endpoints is the shape that made
    an old count comparison emit `# last: opencode dominates (1 vs 5)` style
    comments; the choice is now a constant, not a popularity contest.
    """
    catalog = _catalog()
    models = [_model(f"k/{i}", "kilocode", 30.0 - i) for i in range(2)]
    models += [_model(f"o/{i}", "opencode", 20.0 - i) for i in range(9)]
    chain = gen.build_chain(models, "work", catalog)
    assert (chain[-1]["provider"], chain[-1]["model"]) == ("opencode", "big-pickle")
    assert "dominates" not in chain[-1]["comment"], "count comparison is back"


def test_terminator_is_opencode_with_or_without_opencode_endpoints():
    """opencode/big-pickle even when the chain has no opencode endpoint at all."""
    catalog = _catalog()
    chain = gen.build_chain([_model("qwen/x:free", "kilocode", 33.7)], "work", catalog)
    assert (chain[-1]["provider"], chain[-1]["model"]) == ("opencode", "big-pickle")

    # Neither opencode nor kilocode in the chain: same terminator.
    chain = gen.build_chain([_model("gemini-2b", "google-ai-studio", 7.8)], "work", catalog)
    assert (chain[-1]["provider"], chain[-1]["model"]) == ("opencode", "big-pickle")


def test_terminator_refuses_a_probed_and_failed_auto_model():
    """A terminator the fetcher explicitly rejected must abort, not be written.

    `verified: false` means fetch-free-models.py sent a real request and the
    provider REFUSED it. Writing it as the last-resort endpoint turns every
    exhausted chain into a failed request, which is worse than not
    regenerating at all.
    """
    with pytest.raises(SystemExit, match="terminator"):
        gen.build_chain([_model("qwen/x:free", "kilocode", 33.7)], "work",
                        _catalog(verified=False))

    # verified=None means "not probed" and must not block a regeneration.
    chain = gen.build_chain([_model("qwen/x:free", "kilocode", 33.7)], "work", _catalog())
    assert chain[-1]["model"] == "big-pickle"


def test_unprobed_router_preserves_the_previous_comment():
    """A router with no verdict keeps the comment the file already carries.

    With `verified: None` (not probed, or a 429/5xx/timeout) the run cannot
    verify anything, so a previous (opencode, big-pickle) terminator keeps its
    recorded claim instead of replacing it with a different one — a missing
    verdict is absence of evidence, not evidence of absence. Without a previous
    terminator the comment says which state it is in, so the next reader can
    tell "probed live" from "never asked".
    """
    models = [_model("qwen/x:free", "kilocode", 33.7)]
    kept = "# last: opencode (auto router probed live)"
    chain = gen.build_chain(models, "work", _catalog(),
                            previous=("opencode", "big-pickle", kept))
    assert chain[-1]["comment"] == kept, "an unverifiable run rewrote the claim"

    chain = gen.build_chain(models, "work", _catalog())
    assert (chain[-1]["provider"], chain[-1]["model"]) == ("opencode", "big-pickle")
    assert "not probed" in chain[-1]["comment"] and "probed live" not in chain[-1]["comment"]

    # And a router that DID answer gets that recorded instead.
    chain = gen.build_chain(models, "work", _catalog(verified=True))
    assert "probed live" in chain[-1]["comment"]


def test_transport_failure_does_not_move_or_block_the_terminator():
    """A 429/5xx/timeout is `unknown`, so it must not be treated as a verdict.

    Collapsing transport trouble into "dead" would let one flaky network abort
    every sync, and into "live" would let it certify an endpoint nobody called.
    The fetcher side of this is classify_probe_status; the point of this test is
    that the generator cannot act on a probe that never reached a verdict.
    """
    chain = gen.build_chain([_model("qwen/x:free", "kilocode", 33.7)], "work", _catalog())
    assert chain[-1]["model"] == "big-pickle"
    assert "not probed" in chain[-1]["comment"]


def test_dead_router_blocks_the_write_only_while_the_verdict_is_fresh():
    """A fresh `dead` verdict refuses the write — there is no second router to
    rescue to: opencode/big-pickle is the only terminator, so a refusal is
    final until the probe says otherwise.
    """
    models = [_model("qwen/x:free", "kilocode", 33.7),
              _model("space-bunny-free", "opencode", 25.0)]
    with pytest.raises(SystemExit, match="refusing to write"):
        gen.build_chain(models, "work", _catalog(verified=False))

    # An unprobed router is not a verdict in either direction.
    chain = gen.build_chain(models, "work", _catalog())
    assert chain[-1]["model"] == "big-pickle"


def test_a_stale_verdict_decays_to_unknown_in_both_directions():
    """A `live` verdict pins the comment, so it must not pin it forever.

    If the fetcher stops running — cron broken, key removed, machine offline
    for a month — the last verdict stays in the list and keeps saying the
    router works. Past AUTO_PROBE_MAX_AGE_DAYS it is treated as no verdict at
    all, which is NOT the same as `dead`: it cannot block a sync. A stale
    `dead` decays the same way, because a fixed key should not keep the
    router disqualified forever either.
    """
    stale = gen.AUTO_PROBE_MAX_AGE_DAYS + 1
    models = [_model("qwen/x:free", "kilocode", 33.7)]

    # Stale live: the comment decays to "not probed" rather than staying pinned.
    chain = gen.build_chain(models, "work", _catalog(verified=True, age_days=stale))
    assert chain[-1]["model"] == "big-pickle"
    assert "probed live" not in chain[-1]["comment"]
    assert "not probed" in chain[-1]["comment"]

    # Stale dead: a verdict that old is not grounds for refusing to write.
    chain = gen.build_chain(models, "work", _catalog(verified=False, age_days=stale))
    assert chain[-1]["model"] == "big-pickle"

    # Just inside the window the verdict is still actionable in both directions.
    inside = gen.AUTO_PROBE_MAX_AGE_DAYS - 1
    chain = gen.build_chain(models, "work", _catalog(verified=True, age_days=inside))
    assert "probed live" in chain[-1]["comment"]
    with pytest.raises(SystemExit, match="refusing to write"):
        gen.build_chain(models, "work", _catalog(verified=False, age_days=inside))


def test_a_verdict_without_a_timestamp_is_not_trusted():
    """Freshness you cannot show is not freshness.

    A hand-edited or older-format record can carry `verified: true` with no
    `auto_probe.checked_at`. It must read as unprobed, not as a live verdict —
    the direction that fails safe.
    """
    untrusted = _model("big-pickle", "opencode", None, verified=True)  # no timestamp
    chain = gen.build_chain([_model("qwen/x:free", "kilocode", 33.7)], "work",
                            {("opencode", "big-pickle"): untrusted})
    assert chain[-1]["model"] == "big-pickle"
    assert "not probed" in chain[-1]["comment"]
    assert "probed live" not in chain[-1]["comment"]


def test_the_fetcher_timestamp_format_survives_the_generator_parser():
    """Guard the pairing that broke once: fetcher writes, generator parses.

    The fetcher stamps `datetime.now(UTC).isoformat()` — fractional seconds and
    a trailing Z. A parser that returns None for that form silently downgrades
    every verdict to "unprobed" and disables the whole guard, with no error
    anywhere to notice.
    """
    import json as _json
    import subprocess as _subprocess
    import tempfile as _tempfile

    with _tempfile.TemporaryDirectory() as d:
        models = _tempfile.NamedTemporaryFile("w", suffix=".json", dir=d, delete=False)
        models.write(_json.dumps([{
            "id": "big-pickle", "provider": "opencode", "context_length": 0,
            "intelligence": None, "elo": None, "released": None,
            "capabilities": {"vision": False}, "source": "opencode", "raw": {},
            "probe_only": True,
            "verified": True,
            "auto_probe": {"verdict": "live", "status": 200,
                           "checked_at": "2026-09-30T10:48:21.059842Z"},
        }]))
        models.close()
        rec = gen.load_models(models.name)[0]
    assert rec.verified is True
    assert rec.probe_checked_at is not None
    assert rec.probe_checked_at.tzinfo is not None


def test_probe_only_records_can_never_become_chain_candidates():
    probe_only = _model("big-pickle", "opencode", None, verified=False)
    probe_only.probe_only = True
    assert probe_only.is_chain_candidate is False
    assert probe_only.is_auto_fallback is True
    for filt in (gen.filter_smart, gen.filter_work, gen.filter_fast, gen.filter_large):
        assert filt([probe_only]) == [], f"{filt.__name__} selected a probe-only record"

    # A scored probe-only record is excluded too, so the guarantee does not
    # depend on the auto model happening to have a null score.
    scored = _model("big-pickle", "opencode", 25.0, verified=True)
    scored.probe_only = True
    assert gen.filter_smart([scored]) == []


def test_key_groups_are_emitted_whole_and_in_order():
    """Rule 3: an nvidia-nim model is three consecutive entries, a commandcode
    model two — so a 429 on one key falls through to the next instead of
    failing the request. Striding interleaves models by intelligence but key
    groups must stay whole and adjacent."""
    catalog = _catalog()
    models = [
        _model("z-ai/glm-5.3", "nvidia-nim", 44.8, ctx=131072),
        _model("poolside/laguna-s-2.1-free", "commandcode", 25.0, ctx=256000),
        _model("qwen/qwen3.8-27b:free", "kilocode", 33.7, ctx=262144),
    ]
    chain = gen.build_chain(models, "work", catalog)[:-1]
    # Multi-key providers emit one entry per model; the gateway expands the
    # chain at runtime to try every API key.
    assert [(e["provider"], e["model"]) for e in chain] == [
        ("nvidia", "z-ai/glm-5.3"),
        ("kilocode", "qwen/qwen3.8-27b:free"),
        ("commandcode", "poolside/laguna-s-2.1-free"),
    ]


def test_comment_shape_is_score_then_elo_and_context_is_a_field():
    """Rule 9, pinned against the drift that reintroduced a stale example.

    The context window is a real `context_length:` field (it feeds
    /v1/models), so it must NOT also appear in the comment; the comment carries
    the score, `floor` for the synthetic smart-floor default, and `elo=` when
    the arena.ai leaderboard supplied one.
    """
    assert _model("a", "kilocode", 44.8, elo=1619.0, source="arena").get_comment() == "# 44.8  elo=1619"
    assert _model("b", "kilocode", 25.0, source="smart floor").get_comment() == "# 25.0  floor"
    assert _model("c", "kilocode", 25.0).get_comment() == "# 25.0"
    assert _model("d", "kilocode", None).get_comment() == ""


def test_every_concrete_endpoint_carries_a_score_and_the_router_does_not():
    """Rule 11: `intelligence` is what the router rotates over; the auto
    meta-router is not a model and must not carry one."""
    chain = gen.build_chain([_model("qwen/x:free", "kilocode", 33.7)], "work", _catalog())
    concrete, router = chain[:-1], chain[-1]
    assert all(e["intelligence"] == 33.7 for e in concrete)
    assert "intelligence" not in router
    assert concrete[0]["vision"] is False and router["vision"] is True


def test_the_auto_router_terminates_work_and_never_fast():
    """Placement, not just liveness: big-pickle belongs to `work` only.

    `fast` is the small-model tier; routing its exhausted chain through the
    opencode meta-router is what this change undoes. Both halves are asserted:
    a work chain without the router is as wrong as a fast chain carrying it.
    """
    models = [_model("qwen/x:free", "kilocode", 33.7)]
    work = gen.build_chain(models, "work", _catalog())
    assert (work[-1]["provider"], work[-1]["model"]) == ("opencode", "big-pickle")

    for profile in ("smart", "fast", "large"):
        chain = gen.build_chain(models, profile, _catalog())
        assert all(e["model"] != "big-pickle" for e in chain), (
            f"{profile} carries the auto router: {chain}"
        )
        assert all(e.get("intelligence") is not None for e in chain), (
            f"{profile} has an unscored entry: {chain}"
        )


def test_real_config_matches_the_pinned_shapes():
    """The checked-in config.yaml, not a synthetic fixture, obeys the shapes.

    A generator test that only exercises synthetic input passes happily while
    the file the daemon actually loads drifts.
    """
    cfg = yaml.safe_load(CONFIG.read_text())
    assert set(cfg["models"]) == {"smart", "work", "fast", "large"}
    for name, body in cfg["models"].items():
        chain = body["chain"]
        assert chain, f"{name} chain is empty"
        # Only `work` carries the auto-router terminator; the other profiles'
        # last entries are ordinary concrete endpoints.
        concrete = chain[:-1] if name == "work" else chain
        for ep in concrete:
            assert isinstance(ep.get("vision"), bool), f"{name}: {ep} has no vision bool"
            assert isinstance(ep.get("intelligence"), (int, float)), f"{name}: {ep} has no score"
        if name == "work":
            assert (chain[-1]["provider"], chain[-1]["model"]) == ("opencode", "big-pickle")
            assert chain[-1].get("vision") is True
            assert "intelligence" not in chain[-1], f"{name} terminator must carry no score"


# --------------------------------------------------------------------------
# The ladder through the CLI, not just the function.
#
# The terminator decision is made in main(), from a file on disk, and the
# failure mode it guards is a whole REGENERATION being wrong. Calling
# auto_fallback_terminator() directly leaves the wiring between "the fetcher
# wrote verified" and "the generator read it" untested, which is exactly where
# the fractional-second timestamp bug lived. So these drive main() end to end
# over a fixture, and also pin the property that a repeated run over the same
# verdict is byte-identical: a comment that flips back and forth night to
# night must not otherwise churn the file.
# --------------------------------------------------------------------------


def _now_iso():
    """The exact timestamp format fetch-free-models.py writes.

    Fractional seconds and a trailing Z. Pinned here because the generator's
    parser has to accept precisely this form or every verdict silently decays
    to "unprobed".
    """
    from datetime import UTC, datetime
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _fixture_models(verdict, extra=()):
    """A minimal model list with the opencode/big-pickle probe verdict.

    `verdict` is True (live), False (dead/refused), None (the record exists but
    the probe reached no verdict), or "absent" (no record at all — what
    SKIP_AUTO_PROBE=1 leaves behind). A large-context model is included so
    every profile's chain is non-empty and the regenerated config passes the
    generator's own validator.
    """
    now = _now_iso()
    out = [
        {
            "id": "qwen/qwen3.8-27b:free", "provider": "kilocode", "context_length": 262144,
            "intelligence": 33.7, "elo": 1671.0, "released": "2026-01-01",
            "capabilities": {"vision": True}, "source": "kilocode", "raw": {},
        },
        {
            "id": "small/fast-free", "provider": "kilocode", "context_length": 131072,
            "intelligence": 5.0, "elo": None, "released": None,
            "capabilities": {"vision": False}, "source": "kilocode", "raw": {},
        },
        {
            "id": "huge/ctx-free", "provider": "kilocode", "context_length": 1000000,
            "intelligence": 30.0, "elo": None, "released": "2026-01-01",
            "capabilities": {"vision": False}, "source": "kilocode", "raw": {},
        },
    ]
    if verdict != "absent":
        rec = {
            "id": "big-pickle", "provider": "opencode", "context_length": 0,
            "intelligence": None, "elo": None, "released": None,
            "capabilities": {"vision": False}, "source": "opencode", "raw": {},
            "probe_only": True,
        }
        if verdict is not None:
            rec["verified"] = verdict
            rec["auto_probe"] = {
                "verdict": "live" if verdict else "dead",
                "status": 200 if verdict else 403,
                "detail": "fixture", "checked_at": now,
            }
        out.append(rec)
    return out + list(extra)


def _run_cli(tmp_path, verdict, extra=(), runs=1, base=None):
    """Run the generator over a fixture; return the final config text.

    `base` is the config to start from; it defaults to the real one, which
    supplies the providers/preferences header the validator insists on.
    """
    
    tmp_path.mkdir(parents=True, exist_ok=True)
    models = tmp_path / "models.json"
    models.write_text(json.dumps(_fixture_models(verdict, extra)))
    cfg = tmp_path / "config.yaml"
    cfg.write_text(base if base is not None else CONFIG.read_text())
    last = None
    for _ in range(runs):
        gen.main(["--models", str(models), "--config", str(cfg), "--write"])
        last = cfg.read_text()
    return last


def _terminator(text):
    block = re.search(r"(?sm)^ +work:[ \t]*\n +chain:[ \t]*\n(.*?)(?=^ +\w+:[ \t]*$|\Z)", text)
    lines = [ln for ln in block.group(1).splitlines() if ln.strip().startswith("model: ")]
    return lines[-1].split("model: ", 1)[1].strip()


@pytest.mark.parametrize("verdict,expected_comment", [
    (True, "probed live"),
    (None, None),      # unverifiable: the base config's claim is preserved
    ("absent", None),  # no record at all: same preservation
])
def test_cli_ladder_produces_the_expected_terminator(tmp_path, verdict, expected_comment):
    text = _run_cli(tmp_path, verdict)
    term = _terminator(text)
    assert term.startswith("big-pickle"), term
    if expected_comment is not None:
        assert expected_comment in term, term
    else:
        assert term == _terminator(CONFIG.read_text()), (
            "an unverifiable run must preserve the base config's terminator claim"
        )


def test_cli_refuses_to_write_when_the_probe_says_dead(tmp_path):
    """A refused terminator: the config on disk must survive untouched."""
    before = _run_cli(tmp_path, True)
    models = tmp_path / "models.json"
    models.write_text(json.dumps(_fixture_models(False)))
    cfg = tmp_path / "config.yaml"
    cfg.write_text(before)
    with pytest.raises(SystemExit, match="refusing to write"):
        gen.main(["--models", str(models), "--config", str(cfg), "--write"])
    assert cfg.read_text() == before, "a refused terminator must not rewrite the file"


def test_cli_keeps_the_opencode_terminator_when_the_chain_has_no_opencode_endpoint(tmp_path):
    """The chain may hold no opencode endpoint at all — the terminator is
    still opencode/big-pickle, and the comment says which verdict fired.
    """
    ollama_only = [{
        "id": "gemma4:31b", "provider": "ollama-cloud", "context_length": 1000000,
        "intelligence": 30.0, "elo": None, "released": None,
        "capabilities": {"vision": True}, "source": "ollama-cloud", "raw": {},
        }, {
        # A fast-tier entry, so the fast chain is non-empty: the auto router
        # terminates `work` now, so an empty fast chain would make the
        # generator refuse the write for a reason unrelated to the terminator.
        "id": "gemma4:4b", "provider": "ollama-cloud", "context_length": 262144,
        "intelligence": 5.0, "elo": None, "released": None,
        "capabilities": {"vision": False}, "source": "ollama-cloud", "raw": {},
        }]
    models = tmp_path / "models.json"
    models.write_text(json.dumps(
        [r for r in _fixture_models(True) if r["provider"] != "kilocode"]
        + ollama_only))
    cfg = tmp_path / "config.yaml"
    config_text = CONFIG.read_text()
    # The synthetic ollama-cloud records map to the `ollama` provider, which the
    # gitignored, machine-local config.yaml may not declare. Without it the
    # generator's provider gate skips both records and every profile comes up
    # empty, refusing the write for a reason unrelated to the terminator under
    # test. Inject a valid provider into the TMP copy only (never the real
    # config.yaml); configs that already declare ollama are left untouched.
    if "ollama" not in gen.parse_providers_present(config_text):
        ollama_block = (
            "\n  ollama:\n"
            "    url: http://127.0.0.1:11434\n"
            "    api_key_env: OLLAMA_API_KEY"
        )
        config_text, injected = re.subn(
            r"(?m)^providers:[ \t]*$",
            lambda m: m.group(0) + ollama_block,
            config_text,
            count=1,
        )
        assert injected == 1, "no top-level providers: anchor in config.yaml"
    cfg.write_text(config_text)
    gen.main(["--models", str(models), "--config", str(cfg), "--write"])
    text = cfg.read_text()
    assert _terminator(text).startswith("big-pickle")
    assert "probed live" in text


def test_repeated_runs_with_identical_verdicts_are_byte_identical(tmp_path):
    """A verdict that flips back and forth must not otherwise churn the file.

    Two runs over the same verdict have to produce the same bytes, including
    the offline case where the list carries no verdict at all (SKIP_AUTO_PROBE=1,
    a fixture, or a fetcher that never probed). Otherwise every nightly sync
    shows a diff and `git diff` stops saying anything.
    """
    for verdict in (True, None, "absent"):
        first = _run_cli(tmp_path / "a", verdict, runs=2)
        second = _run_cli(tmp_path / "b", verdict, runs=3)
        assert first == second, f"regeneration is not deterministic for {verdict!r}"
        assert _terminator(first).startswith("big-pickle")


# --------------------------------------------------------------------------
# check-rules.py itself.
#
# The rules checker is the thing that fails a bad sync, and a checker that is
# only ever exercised by hand has no contract at all. These call its check()
# directly with the real config as the baseline, so a violation has to be
# planted deliberately to be seen.
# --------------------------------------------------------------------------


def _load_checker():
    spec = importlib.util.spec_from_file_location("check_rules", REPO / "scripts" / "check-rules.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


cr = _load_checker()


def _model_list_has_usable_verdict(path="/tmp/free-models.json"):
    """True when the fetched list carries a live/dead probe verdict for the
    auto router.

    The data-dependent rule6 tests below assume the probe actually reached the
    router. A fetch that was rate-limited records `verdict: unknown` (HTTP
    429), which is a fact about the free-tier window, not about the config; the
    checker is then RIGHT to report that the file's "probed live" claim cannot
    be verified, and asserting "no problems" would fail for an environmental
    reason. Skip in that case, exactly as these tests already skip when the
    file is absent.
    """
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return False
    for item in data:
        if item.get("id") != "big-pickle":
            continue
        verdict = str((item.get("auto_probe") or {}).get("verdict") or "").lower()
        if item.get("verified") in (True, False) or verdict in ("live", "dead"):
            return True
    return False


def _checker_problems(config_text=None, models_path="/tmp/free-models.json"):
    text = config_text if config_text is not None else CONFIG.read_text()
    index = (
        cr.build_source_index(gen, Path(models_path))
        if Path(models_path).exists() else None
    )
    return cr.check(gen, yaml.safe_load(text), text, index)


# --------------------------------------------------------------------------
# Structural protocol injection.
#
# WHY NOT text.replace("        vision: false\n", ...) ANY MORE
#
# The sync started emitting a real `protocol:` key on chain entries, so the
# naive injection used to be a no-op in the worst possible way: it inserted a
# BAD protocol key BEFORE the entry's existing VALID one, YAML's
# duplicate-key last-wins then shadowed it, and the validator saw nothing to
# reject. Every protocol test passed against a config whose first entry
# already declared a protocol, and reported green on an injection that had
# not happened.
#
# So the injection is now structural: it locates the first chain ENTRY rather
# than the first "vision: false" line anywhere in the file, removes that
# entry's existing protocol keys, and writes exactly one. That is the field
# the validator reads, so the test now asserts against what it means to
# assert against regardless of what the sync emits.
# --------------------------------------------------------------------------

def _inject_protocol(config_text, value, provider=None):
    """Return config_text with the first chain entry declaring protocol=value.

    Any existing `protocol:` key in that entry is removed first, so there is
    exactly one and its value is the one asked for. Everything else in the
    file -- comments, blank lines, ordering -- is byte-identical.

    With `provider`, the first entry belonging to that provider is targeted
    instead of the first entry in the file, so a rule that is provider-scoped
    (commandcode spellings) can be aimed at a commandcode entry or deliberately
    away from one.
    """
    lines = config_text.splitlines(keepends=True)

    def _indent_of(line):
        return len(line) - len(line.lstrip(" "))

    entry = None
    entry_indent = 0
    # "First" means the first entry of the `smart` chain when present: the
    # callers assert on smart[0], and profile order in the file is not
    # guaranteed (the generator emits smart first, a daemon-rewritten file
    # may not), so file order is not a contract this helper may rely on.
    smart_at = next(
        (i for i, ln in enumerate(lines)
         if re.match(r"^ +smart:[ \t]*$", ln.rstrip("\n"))),
        None,
    )
    search_from = smart_at if smart_at is not None else 0
    for i in range(search_from, len(lines)):
        line = lines[i]
        stripped = line.lstrip()
        if provider is None:
            if stripped.startswith("- provider:"):
                entry, entry_indent = i, _indent_of(line)
                break
        elif stripped.startswith(f"- provider: {provider}"):
            entry, entry_indent = i, _indent_of(line)
            break
    if entry is None and search_from:
        for i, line in enumerate(lines):
            stripped = line.lstrip()
            if provider is None:
                if stripped.startswith("- provider:"):
                    entry, entry_indent = i, _indent_of(line)
                    break
            elif stripped.startswith(f"- provider: {provider}"):
                entry, entry_indent = i, _indent_of(line)
                break
    assert entry is not None, "fixture has no matching chain entry"
    key_indent = entry_indent + 2

    # The entry's own keys sit at key_indent; the next entry starts its dash
    # at entry_indent, and a shallower key ends the models block.
    end = len(lines)
    for i in range(entry + 1, len(lines)):
        line = lines[i]
        if not line.strip():
            continue
        if _indent_of(line) <= entry_indent and line.lstrip().startswith("- "):
            end = i
            break
        if _indent_of(line) < key_indent:
            end = i
            break

    body = [j for j in range(entry, end)
            if _indent_of(lines[j]) == key_indent and lines[j].lstrip().startswith("protocol:")]
    for j in reversed(body):
        del lines[j]
        end -= 1

    pad = " " * key_indent
    new_line = f"{pad}protocol: {value}\n" if value else f"{pad}protocol:\n"

    # Land it beside the entry's other capability/quality keys so the file
    # still reads the way the generator writes it.
    anchor = None
    for j in range(entry, end):
        s = lines[j].lstrip()
        if _indent_of(lines[j]) == key_indent and s.startswith("vision:"):
            anchor = j + 1
            break
    if anchor is None:
        for j in range(entry, end):
            s = lines[j].lstrip()
            if _indent_of(lines[j]) == key_indent and s.startswith("model:"):
                anchor = j + 1
                break
    if anchor is None:
        anchor = entry + 1

    lines.insert(anchor, new_line)
    return "".join(lines)


def test_checker_passes_the_real_config_and_its_real_model_list():
    if not _model_list_has_usable_verdict():
        pytest.skip("no fetched model list with a live/dead probe verdict on this machine")
    assert _checker_problems() == []


def test_preservation_never_inherits_a_comment_naming_another_endpoint(tmp_path):
    """Preservation is scoped to an unchanged endpoint.

    Without the endpoint check, a run whose previous terminator is a DIFFERENT
    endpoint would keep that endpoint's `last: ...` comment on the new
    opencode/big-pickle entry — a comment describing an endpoint the chain no
    longer uses, which is worse than no comment. The starting config here is
    one whose work chain still terminates on the old kilocode router.
    """
    old_text = CONFIG.read_text()
    _term = re.search(
        r"(?m)^(?P<prov> +)- provider: opencode\n(?P<key> +)model: big-pickle"
        r"(?:  #.*)?$",
        old_text,
    )
    assert _term, "shipped config carries no opencode/big-pickle terminator"
    old = (
        old_text[:_term.start()]
        + f"{_term.group('prov')}- provider: kilocode\n"
        + f"{_term.group('key')}model: kilo-auto/free  # last: kilocode "
        + "(auto router probed live)"
        + old_text[_term.end():]
    )
    assert gen.parse_terminators(old)["work"][:2] == ("kilocode", "kilo-auto/free")

    # Regenerated with no verdict at all: the decision is unverifiable, so the
    # opencode terminator must get its own fresh comment, not the kilocode one.
    out = _run_cli(tmp_path, "absent", runs=2, base=old)
    assert _terminator(out).startswith("big-pickle")
    claim = _terminator(out).split("#", 1)[1]
    assert "last: kilocode" not in claim, claim
    assert "not probed" in claim, claim


def test_checker_catches_a_terminator_comment_that_contradicts_the_probe():
    """The comment is the only in-file record of why the endpoint was chosen.

    Without this, a stale or hand-edited comment reads as verified evidence for
    as long as nobody re-runs the checker against the model list.
    """
    if not _model_list_has_usable_verdict():
        pytest.skip("no fetched model list with a live/dead probe verdict on this machine")
    text = CONFIG.read_text().replace(
        "# last: opencode (auto router not probed (unknown verdict))",
        "# last: opencode (auto router probed dead)", 1,
    )
    text = re.sub(
        r"(?m)^(\s+model: big-pickle)(?:  #.*)?$",
        r"\1  # last: opencode (auto router probed dead)",
        text, count=1,
    )
    problems = _checker_problems(text)
    assert any(p.startswith("rule6") for p in problems), problems


def test_checker_catches_a_work_chain_without_the_auto_router():
    """`work` must end in the auto router: without it an exhausted work chain
    has no last resort. This fires with no model list at all, because the
    rule is about the chain's shape, not the probe."""
    _src = CONFIG.read_text()
    _term = re.search(
        r"(?m)^(?P<prov> +)- provider: opencode\n(?P<key> +)model: big-pickle"
        r"(?:  #.*)?$",
        _src,
    )
    assert _term, "shipped config carries no opencode/big-pickle terminator"
    text = (
        _src[:_term.start()]
        + f"{_term.group('prov')}- provider: kilocode\n"
        + f"{_term.group('key')}model: qwen/qwen3.8-27b:free  # 33.7"
        + _src[_term.end():]
    )
    problems = _checker_problems(text)
    assert any("expected an auto router" in p for p in problems), problems


def test_checker_catches_a_fast_chain_that_carries_the_auto_router():
    """The router is work's terminator; a fast chain ending on it is a defect.

    `fast` is the small-model tier. Ending it on the opencode meta-router
    sends small requests through a router that has no business there, and it
    hides the fact that the fast chain has no last resort of its own.
    """
    text = CONFIG.read_text()
    terminator = _terminator_block(text)
    moved = text[:terminator.start()] + text[terminator.end():]
    # Put it at the end of the fast chain.
    fast_end = _fast_chain_end(moved)
    moved = moved[:fast_end.start()] + terminator.group(0) + moved[fast_end.start():]
    problems = _checker_problems(moved)
    assert any("belongs to work only" in p for p in problems), problems


def test_checker_skips_the_comment_rule_without_a_model_list():
    """No list means no verdict, so the comment cannot be judged.

    This is the CI shape: the structural rules still run, the evidence-based
    ones report a notice, and nothing is claimed that was not checked.
    """
    problems = _checker_problems(models_path="/nonexistent.json")
    assert problems == []


def test_checker_flags_a_stale_verdict_still_claimed_as_live(tmp_path):
    """A verdict older than the window cannot justify a 'probed live' comment.

    Built entirely from fixtures so the test does not depend on when it runs.
    """
    models = tmp_path / "stale.json"
    stale = [
        {
            "id": "big-pickle", "provider": "opencode", "context_length": 0,
            "intelligence": None, "elo": None, "released": None,
            "capabilities": {"vision": False}, "source": "opencode", "raw": {},
            "probe_only": True,
            "verified": True,
            "auto_probe": {"verdict": "live", "status": 200, "detail": "old",
                           "checked_at": "2020-01-01T00:00:00.000000Z"},
        },
    ]
    models.write_text(json.dumps(stale))
    index = cr.build_source_index(gen, models)
    text = re.sub(
        r"(?m)^(\s+model: big-pickle)(?:  #.*)?$",
        r"\1  # last: opencode (auto router probed live)",
        CONFIG.read_text(), count=1,
    )
    problems = cr.check(gen, yaml.safe_load(text), text, index)
    assert any("terminator comment" in p for p in problems), problems


def test_an_unverifiable_run_preserves_the_comment_it_cannot_check(tmp_path):
    """A run that cannot verify a claim must not replace it with another one.

    This is the offline wart: regenerating from a verdict-less list
    (SKIP_AUTO_PROBE=1, a fixture, a fetcher that never probed) must keep a
    recorded "probed live" on the same (opencode, big-pickle) terminator —
    the claim is unverifiable, not false, and the checker reports that
    distinction.
    """
    fast_model = [{
        "id": "kilo/fast-free", "provider": "kilocode", "context_length": 262144,
        "intelligence": 5.0, "elo": None, "released": None,
        "capabilities": {"vision": False}, "source": "kilocode", "raw": {},
    }]
    before = _run_cli(tmp_path / "src", True, extra=fast_model)
    assert "probed live" in _terminator(before)

    # Same config, a list that carries no verdict at all.
    after = _run_cli(tmp_path / "offline", "absent", runs=2, extra=fast_model,
                     base=before)
    assert _terminator(after) == _terminator(before), "an unverifiable run rewrote the claim"

    # And a real verdict replaces it with a current one.
    refreshed = _run_cli(tmp_path / "again", True, extra=fast_model)
    assert "probed live" in _terminator(refreshed)


def test_a_fresh_verdict_always_gets_a_fresh_comment(tmp_path):
    """Preservation must not survive a real verdict.

    The endpoint never changes (it is always opencode/big-pickle), but a live
    probe verdict replaces a recorded "not probed" claim with "probed live" —
    keeping the old comment would be a lie about the file's own contents.
    """
    before = _terminator(CONFIG.read_text())
    assert "not probed" in before or before == "big-pickle", (
        "fixture drifted: shipped terminator is neither bare nor not-probed"
    )
    out = _run_cli(tmp_path, True)
    assert "probed live" in _terminator(out)
    assert _terminator(out) != before


def test_parse_terminators_round_trips_the_comment_including_its_hash():
    """The comment is read back out of the file and written back verbatim.

    A comment without its leading '#' is a YAML syntax error, not a comment,
    and validate_config_text would refuse the write — the safety net caught it
    the first time this was introduced.
    """
    parsed = gen.parse_terminators(CONFIG.read_text())
    assert set(parsed) == {"smart", "work", "fast", "large"}
    for profile, (provider, model, comment) in parsed.items():
        # A bare model line (no trailing comment) is legitimate: the daemon's
        # SaveConfig drops comments entirely. What must never happen is a
        # comment that lost its '#', which would emit invalid YAML.
        assert comment == "" or comment.startswith("#"), (
            f"{profile}: {comment!r} lost its hash"
        )
    # Only the `work` profile carries the auto-router terminator; the other
    # profiles' last entries are ordinary concrete endpoints.
    assert parsed["work"][:2] == ("opencode", "big-pickle")


def test_cli_rejects_a_typo_instead_of_exiting_zero(tmp_path, capsys):
    """argparse, not a hand-rolled scan.

    The scan accepted an unknown flag, did nothing, and exited 0 — which is
    indistinguishable from "already up to date" in a cron log. A typo must be
    loud and non-zero.
    """
    with pytest.raises(SystemExit) as exc:
        gen.main(["--model", str(tmp_path / "m.json")])  # missing 's'
    assert exc.value.code == 2
    with pytest.raises(SystemExit) as exc:
        gen.main(["--bogus"])
    assert exc.value.code == 2
    with pytest.raises(SystemExit) as exc:
        gen.main(["--help"])
    assert exc.value.code == 0


def test_cli_is_a_dry_run_without_write(tmp_path):
    """`--write` is still required to touch a file."""
    models = tmp_path / "models.json"
    models.write_text(json.dumps(_fixture_models(True)))
    cfg = tmp_path / "config.yaml"
    original = CONFIG.read_text()
    cfg.write_text(original)
    gen.main(["--models", str(models), "--config", str(cfg)])
    assert cfg.read_text() == original, "a dry run modified the config"
    assert not (tmp_path / "config.yaml.bak").exists()


def _probe_list(tmp_path, name, *, verdict="absent", age_days=None):
    """A model list carrying only the opencode/big-pickle verdict, for checker tests.

    `verdict` is True (live), False (dead), None (record exists, no verdict),
    or "absent" (an empty list)."""
    from datetime import UTC, datetime, timedelta
    now = datetime.now(UTC) - timedelta(days=age_days or 0)
    if verdict == "absent":
        out = []
    else:
        rec = {
            "id": "big-pickle", "provider": "opencode", "context_length": 0,
            "intelligence": None, "elo": None, "released": None,
            "capabilities": {"vision": False}, "source": "opencode", "raw": {},
            "probe_only": True,
        }
        if verdict is not None:
            rec["verified"] = verdict
            rec["auto_probe"] = {
                "verdict": "live" if verdict else "dead",
                "status": 200 if verdict else 403,
                "detail": "fixture",
                "checked_at": now.isoformat().replace("+00:00", "Z"),
            }
        out = [rec]
    path = tmp_path / name
    path.write_text(json.dumps(out))
    return path


def _check_with(config_text, models_path):
    index = cr.build_source_index(gen, Path(models_path))
    return cr.check(gen, yaml.safe_load(config_text), config_text, index)


def _rule6(problems):
    """Only the terminator findings.

    A verdict-only fixture list has none of the config's real models, so the
    rule-8 "not in the fetched model list" findings fire for every endpoint.
    Those are covered by the real-list test; these tests are about the
    terminator ladder and the comment.
    """
    return [p for p in problems if p.startswith("rule6")]


def test_checker_reports_an_unverifiable_claim_distinctly_from_a_wrong_one(tmp_path):
    """Two different problems that used to share one message.

    With no verdict in the list, a "probed live" comment cannot be confirmed or
    denied — the generator preserves it on purpose — so the report says
    "cannot be checked". With a verdict, a comment that says anything else
    is a contradiction and is reported as one. An honest "not probed" comment
    against a verdict-less list is already correct and must be silent.
    """
    text = CONFIG.read_text()
    live = "# last: opencode (auto router probed live)"
    claimed = re.sub(
        r"(?m)^(\s+model: big-pickle)(?:  #.*)?$",
        rf"\1  {live}",
        text, count=1,
    )
    all_chains = claimed.count("auto router probed live")

    no_verdict = _probe_list(tmp_path, "none.json", verdict="absent")
    problems = _rule6(_check_with(claimed, no_verdict))
    unverifiable = [p for p in problems if "cannot be checked" in p]
    assert len(unverifiable) == all_chains, problems
    assert not [p for p in problems if "implies" in p]

    assert _rule6(_check_with(text, no_verdict)) == []

    live_list = _probe_list(tmp_path, "live.json", verdict=True)
    problems = _rule6(_check_with(text, live_list))
    assert [p for p in problems if "implies" in p], problems
    assert not [p for p in problems if "cannot be checked" in p]


def test_checker_demands_big_pickle_and_refuses_it_when_the_probe_says_dead(tmp_path):
    """The ladder check has to work from a fixture, not only from the live list.

    Otherwise the one path that can put a refused endpoint in a chain — and
    the one that must refuse to write at all — is exercised only when a real
    outage happens.
    """
    live = _probe_list(tmp_path, "live.json", verdict=True)
    want = gen.auto_fallback_terminator(
        {"kilocode", "opencode"}, cr.build_source_index(gen, live)
    )
    assert want[:2] == ("opencode", "big-pickle")
    fixed = re.sub(
        # The WHOLE model line: matching only the comment's prefix would leave
        # the tail of the old comment attached to the new one.
        r"(?m)^(\s+model: big-pickle)(?:  #.*)?$",
        lambda m: f"{m.group(1)}  {want[2]}",
        CONFIG.read_text(),
    )
    assert fixed.count(f"model: big-pickle  {want[2]}") == 1
    assert _rule6(_check_with(fixed, live)) == []

    dead = _probe_list(tmp_path, "dead.json", verdict=False)
    problems = _rule6(_check_with(CONFIG.read_text(), dead))
    assert len([p for p in problems if "no usable auto router" in p]) == 1, problems


# Comment shapes the generator must be able to read back and write out
# unchanged. The one that actually bit was a comment captured without its `#`
# and written back bare, which is a YAML syntax error rather than a comment —
# caught by the generator's own validation, but only because the config
# happened to be regenerated at that moment. These are the general form of that
# defect: anything YAML-significant inside a comment (a colon, another `#`, a
# trailing space, non-ASCII) must survive parse_terminators -> emit -> validate
# byte-for-byte, and the file must stay loadable.
COMMENT_SHAPES = [
    "# last: opencode (auto router probed live)",
    "# last: opencode (auto router not probed (unknown verdict))",
    "# a colon: right here",
    "# a hash # in the middle",
    "# ünïcödé — em dash, ümlaut",
    "# trailing spaces   ",
    "# (parens) [brackets] {braces}, commas; colons: everywhere",
    "#",                                    # bare hash, no text
    "# - looks like a list item",
    "# 12345",
]


@pytest.mark.parametrize("shape", COMMENT_SHAPES)
def test_any_comment_survives_a_parse_emit_validate_round_trip(tmp_path, shape):
    """A preserved terminator comment is written back verbatim, whatever it says."""
    text = CONFIG.read_text()
    # Substitute the shape into the work chain's terminator line.
    shaped = re.sub(
        r"(?m)^((?P<prov> +)- provider: opencode\n(?P<key> +)model: big-pickle)(?:  #.*)?$",
        lambda m: f"{m.group(1)}  {shape}",
        text,
    )
    # Count the substituted LINES, not the shape's text: a bare "#" also occurs
    #  in the header comment block.
    substituted = re.findall(
        rf"(?m)^\s+model: big-pickle  {re.escape(shape)}$", shaped
    )
    assert len(substituted) == 1, "the substitution did not reach the work chain"

    parsed = gen.parse_terminators(shaped)
    assert parsed["work"][2] == shape

    # A verdict-less run must preserve it, and the result must still be a valid
    # config. Only `work` carries the terminator; the other profiles' last
    # entries are concrete endpoints and keep their own comments.
    out = _run_cli(tmp_path, "absent", runs=2, base=shaped)
    assert gen.validate_config_text(out) == []
    assert _terminator_in(out, "work") == f"big-pickle  {shape}", (
        f"terminator comment did not survive: {_terminator_in(out, 'work')!r}"
    )


def test_a_terminator_with_no_comment_gets_one_only_from_a_real_verdict(tmp_path):
    """The empty case is different in kind: there is no claim to preserve.

    An unverifiable run keeps the bare terminator bare (the previous endpoint
    matches), but a live verdict is a real claim and must write a comment.
    """
    bare = re.sub(
        r"(?m)^(\s+model: big-pickle)(?:  #.*)?$",
        r"\1",
        CONFIG.read_text(),
    )
    parsed = gen.parse_terminators(bare)
    assert parsed["work"][2] == "", parsed

    # One run: the bare comment is preserved as-is (previous endpoint matches).
    out = _run_cli(tmp_path / "bare", "absent", runs=1, base=bare)
    assert gen.validate_config_text(out) == []
    assert _terminator_in(out, "work") == "big-pickle  ", (
        f"the bare terminator was rewritten: {_terminator_in(out, 'work')!r}"
    )

    # A second run cannot re-parse the emitted bare line (trailing spaces, no
    # '#'), so previous is None and the fresh "not probed" comment is written.
    out = _run_cli(tmp_path / "bare2", "absent", runs=2, base=bare)
    assert "not probed" in _terminator_in(out, "work")

    # A live verdict writes a fresh comment rather than leaving it bare.
    out = _run_cli(tmp_path / "live", True, base=bare)
    assert "probed live" in _terminator_in(out, "work")


def _terminator_in(text, profile):
    """The profile's last `model: <id>  <comment>`, WITHOUT stripping.

    Trailing whitespace is significant here: a comment that ends in spaces must
    come back with them, or the round-trip test is measuring a strip() it
    added itself.
    """
    block = re.search(rf"(?sm)^ +{profile}:[ \t]*\n +chain:[ \t]*\n(.*?)(?=^ +\w+:[ \t]*$|\Z)", text)
    lines = [ln for ln in block.group(1).splitlines() if ln.strip().startswith("model: ")]
    return lines[-1].split("model: ", 1)[1]



# --------------------------------------------------------------------------
# The emitter and the profile floors.
#
# A defect here is invisible: dropping `vision:` from format_chain_yaml still
# produces a config that parses, loads and routes - it just offers image
# requests to text-only models. Lowering a floor or reversing a sort does the
# same. None of it shows up in a test that only compares two runs of the
# generator to each other, because both runs are wrong in the same way. The
# mutation catalogue found exactly that gap; these are the assertions it
# demanded.
# --------------------------------------------------------------------------


def test_emit_writes_vision_and_intelligence_for_concrete_endpoints_only():
    """The two fields the gateway reads at runtime, and where they must appear.

    `vision` drives capability-aware routing (a nil flag reads as
    vision-capable), and `intelligence` decides eligibility for initial-session
    rotation. The auto router is neither: it must carry no score at all.
    """
    catalog = _catalog(verified=True)
    chain = gen.build_chain(
        [
            _model("qwen/vision:free", "kilocode", 33.7, vision=True),
            _model("text-only:free", "kilocode", 20.1, vision=False),
        ],
        "work", catalog,
    )
    text = gen.format_chain_yaml(chain)
    assert "vision: true" in text
    assert "vision: false" in text
    assert text.count("intelligence:") == 2, text
    # The terminator's own block: vision yes, score no. The emitter puts
    # vision last, so the final line IS the vision line.
    last_two = text.rstrip().splitlines()[-2:]
    assert "big-pickle" in last_two[0], last_two
    assert last_two[-1].strip() == "vision: true", last_two
    assert "intelligence" not in "\n".join(last_two), last_two


def test_emit_output_passes_the_generators_own_validator():
    """End of the emit path: what format_chain_yaml writes must load."""
    catalog = _catalog(verified=True)
    chain = gen.build_chain(
        [_model("m/a:free", "kilocode", 30.0, vision=True),
         _model("m/b:free", "kilocode", 22.0, vision=False)],
        "work", catalog,
    )
    block = "models:\n  smart:\n    chain:\n" + gen.format_chain_yaml(chain) + "\n"
    merged = gen.merge_models_section(CONFIG.read_text(), block)
    assert gen.validate_config_text(merged) == []
    endpoints = yaml.safe_load(merged)["models"]["smart"]["chain"]
    for ep in endpoints[:-1]:
        assert isinstance(ep["vision"], bool)
        assert isinstance(ep["intelligence"], float)
    assert isinstance(endpoints[-1]["vision"], bool)
    assert "intelligence" not in endpoints[-1]


@pytest.mark.parametrize("filtername,provider,boundary,below", [
    ("filter_smart", "kilocode", 15.0, 14.9),
    ("filter_work", "kilocode", 10.0, 9.9),
])
def test_profile_floors_are_inclusive_and_enforced(filtername, provider, boundary, below):
    """`smart` starts at 15, `work` at 10, and the boundary belongs in.

    A floor that is off by a whole point, or exclusive at the boundary, is
    invisible in a config whose members are far from the edge.
    """
    filt = getattr(gen, filtername)
    just_under = _model("edge/under:free", provider, below)
    at = _model("edge/at:free", provider, boundary)
    picked = {m.id for m in filt([just_under, at])}
    assert "edge/at:free" in picked, f"{filtername} dropped a model exactly at {boundary}"
    assert "edge/under:free" not in picked, f"{filtername} admitted {below}"


def test_fast_cap_and_large_floor_are_enforced():
    """The other two profiles' limits, for the same reason."""
    # `fast` takes intelligence < 10: no lower floor, upper boundary is where `work` takes over.
    many = [
        _model("small/ten:free", "kilocode", 10.0),    # excluded: >= 10
        _model("small/nine:free", "kilocode", 9.9),    # included: < 10
        _model("small/five:free", "kilocode", 5.0),    # included: < 10
        _model("small/low:free", "kilocode", 4.9),     # included: < 10
        _model("small/one:free", "kilocode", 1.0),     # included: < 10
    ]
    assert len(gen.filter_fast(many)) == 4

    # `large` needs context_length >= 500000 AND intelligence >= 10.
    small = _model("large/small:free", "kilocode", 30.0, ctx=499999)
    big = _model("large/big:free", "kilocode", 30.0, ctx=500000)
    assert {m.id for m in gen.filter_large([small, big])} == {"large/big:free"}
    below = _model("large/below:free", "kilocode", 9.9, ctx=1000000)
    assert {m.id for m in gen.filter_large([below, big])} == {"large/big:free"}


@pytest.mark.parametrize("filter", ["filter_work", "filter_large"])
def test_the_ceiling_keeps_frontier_models_out_of_the_workhorse_tiers(filter):
    """Intelligence > 40 belongs to `smart` exclusively: the workhorse profiles
    cap at 40 inclusive. An off-by-one here is invisible until a regeneration
    hands the top of the coding chain back to a model the `smart` tier exists
    to serve."""
    at = _model("ceiling/at:free", "kilocode", 40.0, ctx=1000000)
    over = _model("ceiling/over:free", "kilocode", 40.1, ctx=1000000)
    way_over = _model("ceiling/frontier:free", "kilocode", 54.0, ctx=1000000)
    picked = {m.id for m in getattr(gen, filter)([at, over, way_over])}
    assert picked == {"ceiling/at:free"}, f"{filter} admitted a frontier model: {picked}"


def test_the_ceiling_does_not_apply_to_smart():
    """`smart` is the tier the frontier models belong to — no ceiling there."""
    models = [
        _model("frontier/a:free", "kilocode", 40.1, ctx=262144),
        _model("frontier/b:free", "kilocode", 54.0, ctx=1048576),
    ]
    assert {m.id for m in gen.filter_smart(models)} == {"frontier/a:free", "frontier/b:free"}


def test_a_regenerated_work_chain_excludes_frontier_models(tmp_path):
    """End of the emit path: the frontier model lands in `smart` alone, so work
    and large stay capped at <= 40 in the written file."""
    text = _run_cli(tmp_path, True, extra=[
        _record_json("frontier/new:free", "kilocode", 44.0, ctx=1000000),
    ])
    parsed = yaml.safe_load(text)["models"]
    ids = {name: {e["model"] for e in body["chain"]} for name, body in parsed.items()}
    assert "frontier/new:free" in ids["smart"], text
    assert "frontier/new:free" not in ids["work"], text
    assert "frontier/new:free" not in ids["large"], text


def test_sort_models_returns_best_first():
    """Descending by score, with the size-tier tie-break for equal scores."""
    models = [
        _model("x/low:free", "kilocode", 12.0),
        _model("x/high:free", "kilocode", 40.0),
        _model("x/mid:free", "kilocode", 25.0),
    ]
    ordered = gen.sort_models(list(models), newest_first_on_tie=True)
    assert [m.score for m in ordered] == [40.0, 25.0, 12.0]


def _record_json(model_id, provider, score, *, vision=False, ctx=262144):
    return {
        "id": model_id, "provider": provider, "context_length": ctx,
        "intelligence": score, "elo": None, "released": None,
        "capabilities": {"vision": vision}, "source": provider, "raw": {},
    }


def test_a_regenerated_chain_is_sorted_by_intelligence_desc(tmp_path):
    """Chains are best-first by intelligence descending: each model's key group
    is emitted consecutively, then the next-lower model. No striding."""
    text = _run_cli(tmp_path, True,
                    extra=[_record_json("order/a:free", "kilocode", 30.0, vision=True),
                           _record_json("order/b:free", "kilocode", 20.0, vision=False)])
    parsed = yaml.safe_load(text)["models"]
    for name, body in parsed.items():
        # Only `work` carries the auto terminator; drop it there alone.
        chain = body["chain"][:-1] if name == "work" else body["chain"]
        if not chain:
            continue
        scores = [e["intelligence"] for e in chain if "intelligence" in e]
        if not scores:
            continue
        # Collapse consecutive duplicate scores (key groups) into model blocks.
        block_scores = []
        prev = None
        for s in scores:
            if s != prev:
                block_scores.append(s)
                prev = s
        assert block_scores == sorted(block_scores, reverse=True), \
            f"{name} is not ordered by intelligence descending: {scores}"
        # Head is always the smartest
        assert scores[0] == max(scores), f"{name} head is not the smartest: {scores}"
        # No model appears twice
        ids = [e["model"] for e in chain]
        assert len(ids) == len(set(ids)), f"{name} has duplicate models: {ids}"


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))


# --------------------------------------------------------------------------
# The `protocol:` field.
#
# opencode.ai's catalog is mixed within one provider, measured live 2026-10-02
# against one key with identical gate headers:
#
#   muse-spark-1.3-contributor-free   /chat/completions 400 ProtocolUnsupported
#                                     /responses        200
#   big-pickle                        /chat/completions 200
#                                     /responses        400 ProtocolUnsupported
#
# A responses-only model left on the chat path 400s on every call. The router
# recovers by flipping and retrying (api.go), so the field is not about
# correctness of the final answer -- it is about not paying a failed round trip
# on every process start, and about the generator not deleting a field it does
# not understand.
# --------------------------------------------------------------------------


def _entry_yaml(entry, indent=6):
    return gen.format_chain_yaml([entry], indent)


def test_a_proved_protocol_is_emitted():
    chain = gen.build_chain([_model("resp-only-free", "opencode", 40.0,
                                    protocol="responses")], "work")
    assert "protocol: responses" in _entry_yaml(chain[0])


def test_chat_is_never_written_because_absence_means_chat():
    """Emitting `protocol: chat` on all ~80 endpoints would bury the two that
    need the field, and config.go's protocolFor already treats absence as chat."""
    chain = gen.build_chain([_model("chat-only-free", "opencode", 40.0,
                                    protocol="chat")], "work")
    assert "protocol" not in _entry_yaml(chain[0])


def test_an_unrecognised_protocol_is_dropped_not_passed_through():
    """config.go falls back to chat for anything it does not recognise, so
    `protocol: respones` in the file is a claim that means nothing and looks
    deliberate."""
    assert gen._normalize_protocol("respones") is None
    assert gen._normalize_protocol(None) is None
    assert gen._normalize_protocol(7) is None
    assert gen._normalize_protocol(" Responses ") == "responses"
    chain = gen.build_chain([_model("typo-free", "opencode", 40.0,
                                    protocol="respones")], "work")
    assert "protocol" not in _entry_yaml(chain[0])


def test_an_unprobed_record_keeps_the_configured_protocol():
    """The regression this field's plumbing exists for.

    regenerate_config.py owns the whole `models:` section, so a field it cannot
    re-emit is a field it DELETES. A hand-written `protocol: responses` used to
    vanish on the next nightly sync and the model went back to answering 400 on
    /chat/completions afterwards -- the fix undone by the tool that maintains it.
    """
    protocols = {("opencode", "resp-only-free"): "responses"}
    chain = gen.build_chain([_model("resp-only-free", "opencode", 40.0)],
                            "work", protocols=protocols)
    assert "protocol: responses" in _entry_yaml(chain[0])


def test_a_fresh_probe_verdict_outranks_the_configured_protocol():
    protocols = {("opencode", "m"): "chat"}
    chain = gen.build_chain([_model("m", "opencode", 40.0, protocol="responses")],
                            "work", protocols=protocols)
    assert "protocol: responses" in _entry_yaml(chain[0])


def test_commandcode_spellings_normalize_to_one_canonical_protocol():
    """config.go's protocolFor is the runtime source of truth: it accepts
    commandcode / command-code / cc, so the generator does too -- emitted as the
    one canonical name that matches the protocolCommandCode constant."""
    assert gen._normalize_protocol("commandcode") == "commandcode"
    assert gen._normalize_protocol("command-code") == "commandcode"
    assert gen._normalize_protocol("cc") == "commandcode"
    assert gen._normalize_protocol(" CommandCode ") == "commandcode"
    # The typo protection is what this replaces: still dropped.
    assert gen._normalize_protocol("respones") is None


def test_commandcode_spellings_are_written_out_canonically():
    chain = gen.build_chain([_model("cc-only", "commandcode", 40.0,
                                    protocol="command-code")], "work")
    text = _entry_yaml(chain[0])
    assert "protocol: commandcode" in text, text
    assert "command-code" not in text, text


def test_an_unprobed_commandcode_record_keeps_the_configured_protocol():
    """The preservation regression, for the shape a commandcode chain needs.

    `protocol: commandcode` is the field that puts the router on the provider's
    /v1/generate envelope. The generator owns the whole models section, so a
    spelling it cannot re-emit is one it would silently delete on the next sync
    -- the endpoint would fall back to posting a chat envelope at Command Code.
    """
    protocols = {("commandcode", "cc-only"): "commandcode"}
    chain = gen.build_chain([_model("cc-only", "commandcode", 40.0)],
                            "work", protocols=protocols)
    assert "protocol: commandcode" in _entry_yaml(chain[0])


def test_the_protocol_reaches_every_key_of_a_multi_key_group():
    """nvidia-nim is one model id on one config provider (multi-key). A
    protocol attached to it must be emitted on the single chain entry."""
    models = [_model("some/nim-model", "nvidia-nim", 40.0, protocol="responses")]
    chain = gen.build_chain(models, "work")
    entries = [e for e in chain if e["model"] == "some/nim-model"]
    assert len(entries) == 1, entries
    assert "protocol: responses" in _entry_yaml(entries[0])


def test_google_keys_are_emitted_as_one_group():
    """Google AI Studio is one model id on every configured Google key, so a
    429 on one project falls through to the next instead of the model going
    dark while the other quota buckets sit idle (measured 2026-11-04)."""
    models = [_model("gemini-flash-lite-latest", "google-ai-studio", 40.0,
                     ctx=1048576)]
    # Multi-key providers emit one entry per model; the gateway expands the
    # chain at runtime to try every API key.
    chain = gen.build_chain(models, "large")
    providers = [e["provider"] for e in chain
                 if e["model"] == "gemini-flash-lite-latest"]
    assert providers == ["gemini"], providers


def test_a_disabled_google_key_is_not_reemitted():
    """Commenting a key out of `providers:` must be honored."""
    models = [_model("gemini-flash-lite-latest", "google-ai-studio", 40.0,
                     ctx=1048576)]
    chain = gen.build_chain(models, "large",
                            providers_present={"gemini"})
    providers = [e["provider"] for e in chain
                 if e["model"] == "gemini-flash-lite-latest"]
    assert providers == ["gemini"], providers


def test_protocol_is_the_last_field_so_the_order_check_stays_honest():
    """check-rules.py compares the key order literally, so the emitter and the
    checker have to agree on where the field goes."""
    chain = gen.build_chain([_model("m", "opencode", 40.0, ctx=1000,
                                    protocol="responses")], "work")
    keys = [ln.split(":")[0].strip().lstrip("- ")
            for ln in _entry_yaml(chain[0]).splitlines()]
    assert keys == ["provider", "model", "vision", "intelligence",
                    "context_length", "protocol"], keys


def test_parse_protocols_reads_every_chain_and_ignores_junk():
    """Fixtures, never the shipped config.yaml.

    An earlier version of this asserted `parse_protocols(CONFIG.read_text()) ==
    {}` — "the shipped config declares no protocol". That is an accident of the
    file at a moment in time, not a property of the parser: the nightly sync
    legitimately added `protocol: responses` to the two muse-spark-1.2 entries,
    and the assertion failed for work that was correct. Five further tests failed
    with it, because they run the real suites and a red suite reads as a broken
    harness. A test that pins the content of a regenerated artifact is a test that
    will fail the next time the artifact is regenerated.
    """
    shaped = """models:
  smart:
    chain:
      - provider: opencode
        model: a-free
        vision: false
        intelligence: 40.0
        protocol: responses
      - provider: opencode
        model: b-free
        vision: false
        intelligence: 30.0
        protocol: nonsense
  work:
    chain:
      - provider: opencode
        model: a-free
        vision: false
        intelligence: 40.0
"""
    assert gen.parse_protocols(shaped) == {("opencode", "a-free"): "responses"}
    assert gen.parse_protocols("providers:\n  x:\n    url: y\n") == {}

    # A trailing comment must not hide the field. parse_terminators tolerates one
    # on the model line for the same reason: this parser exists to preserve a
    # value a human put in the file, and a regex requiring end-of-line would
    # delete the very line it was written for.
    commented = shaped.replace("        protocol: responses",
                               "        protocol: responses  # measured: chat 400s")
    assert gen.parse_protocols(commented) == {("opencode", "a-free"): "responses"}


def test_every_protocol_in_the_shipped_config_is_one_the_router_honours():
    """The invariant that holds whatever the file contains, unlike its contents.

    config.go's protocolFor maps anything unrecognised to chat; chat,
    responses and commandcode are the shapes the router actually uses
    (commandcode goes to /v1/generate via commandcode.go). The shipped
    config is generated, so this reads it rather than assuming anything.
    """
    for (provider, model), protocol in gen.parse_protocols(CONFIG.read_text()).items():
        assert protocol in ("chat", "responses", "commandcode"), (provider, model, protocol)


def test_a_declared_protocol_survives_a_regeneration():
    """The property the preservation path exists for, asserted end to end.

    The generator owns the whole models section, so a field it cannot re-emit is
    a field it deletes. parse_protocols -> build_chain -> format_chain_yaml has to
    round-trip a declared protocol through a run that has no probe record for it,
    or the fix for the 400 is undone by the tool that maintains the config.
    """
    declared = gen.parse_protocols(CONFIG.read_text())
    if not declared:
        pytest.skip("the shipped config declares no protocol to preserve")
    (provider, model), protocol = sorted(declared.items())[0]
    entry = {
        "provider": provider, "model": model, "vision": False,
        "intelligence": 40.0, "context_length": 0,
        "protocol": protocol, "comment": "# 40.0",
    }
    assert f"protocol: {protocol}" in gen.format_chain_yaml([entry])


def test_rule13_reports_a_missing_protocol_the_record_proves():
    """Without the rule the field is written once and drifts silently, because
    nothing fails when an endpoint is configured for the shape it refuses."""
    problems = _checker_problems()
    assert problems == [] or not any(p.startswith("rule13") for p in problems), problems


def test_rule13_fires_when_the_config_drops_a_proved_protocol(tmp_path):
    models_path = tmp_path / "models.json"
    models_path.write_text(json.dumps([{
        "id": "resp-only-free", "name": "r", "provider": "opencode",
        "context_length": 1000, "intelligence": 40.0, "elo": None,
        "capabilities": {"vision": False}, "raw": {}, "released": "2026-01-01",
        "protocol": "responses",
    }]))
    config = f"""models:
  smart:
    chain:
      - provider: opencode
        model: resp-only-free  # 40.0
        vision: false
        intelligence: 40.0
        context_length: 1000
  work:
    chain:
      - provider: opencode
        model: resp-only-free  # 40.0
        vision: false
        intelligence: 40.0
        context_length: 1000
      - provider: opencode
        model: big-pickle  # last: opencode (auto router not probed (unknown verdict))
        vision: true
  fast:
    chain:
      - provider: opencode
        model: resp-only-free  # 40.0
        vision: false
        intelligence: 40.0
        context_length: 1000
  large:
    chain:
      - provider: opencode
        model: resp-only-free  # 40.0
        vision: false
        intelligence: 40.0
        context_length: 1000
"""
    problems = _checker_problems(config, models_path)
    assert [p for p in problems if p.startswith("rule13")], problems
    # Once the field is written, the same config is clean.
    fixed = config.replace("        context_length: 1000\n",
                           "        context_length: 1000\n        protocol: responses\n")
    assert not [p for p in _checker_problems(fixed, models_path)
                if p.startswith("rule13")]


def test_rule13_rejects_an_unrecognised_protocol_value():
    models_path = Path("/tmp/free-models.json")
    if not models_path.exists():
        pytest.skip("no fetched model list on this machine")
    broken = _inject_protocol(CONFIG.read_text(), "respones")
    # Prove the injection actually landed, rather than asserting against a
    # no-op: the failure this replaces was a test that could not fail.
    assert yaml.safe_load(broken)["models"]["smart"]["chain"][0].get("protocol") == "respones"
    problems = _checker_problems(broken, models_path)
    assert [p for p in problems if "neither chat nor responses" in p], problems


# --------------------------------------------------------------------------
# scripts/validate-config.py.
#
# It had NO test at all, which mutation-check proved the moment a mutation was
# aimed at it: the planted defect was reported MISSED, not caught. It is the
# check the sync runs before it accepts a regenerated config, and it is the only
# thing standing between a hand-edited file and a daemon that loads it, so a
# rule added to it is a rule nothing can see.
#
# It takes no path argument -- it opens ./config.yaml in the current directory
# -- so it is exercised the way the sync runs it: with the config in the working
# directory. (Passing `--config path` is silently ignored, which is a footgun
# this harness deliberately does not rely on.)
# --------------------------------------------------------------------------


def _validate_config(tmp_path, config_text):
    (tmp_path / "config.yaml").write_text(config_text)
    return subprocess.run(
        [sys.executable, str(REPO / "scripts" / "validate-config.py")],
        cwd=tmp_path, capture_output=True, text=True,
    )


def test_validate_config_accepts_the_shipped_config(tmp_path):
    run = _validate_config(tmp_path, CONFIG.read_text())
    assert run.returncode == 0, run.stdout + run.stderr


def test_validate_config_rejects_a_fast_chain_that_carries_the_auto_router(tmp_path):
    """The auto router is work's terminator; `fast` must not carry it.

    The validator is the last gate before a hand-edited config reaches the
    daemon, so the placement rule has to live there too: a fast chain ending
    on big-pickle is refused, not quietly loaded.
    """
    text = CONFIG.read_text()
    terminator = _terminator_block(text)
    moved = text[:terminator.start()] + text[terminator.end():]
    fast_end = _fast_chain_end(moved)
    moved = moved[:fast_end.start()] + terminator.group(0) + moved[fast_end.start():]
    run = _validate_config(tmp_path, moved)
    assert run.returncode == 1, run.stdout
    assert "belongs to the work profile" in run.stdout, run.stdout


@pytest.mark.parametrize("value", ["respones", "chat/completions", "", "RESPONSES!"])
def test_validate_config_rejects_a_protocol_the_router_would_ignore(tmp_path, value):
    """config.go's protocolFor maps anything unrecognised to chat, so a typo is a
    file that claims `responses` while every request goes to /chat/completions."""
    broken = _inject_protocol(CONFIG.read_text(), value)
    # The injection must be real before it is asserted against. An empty
    # value parses to None, which is the "field with no content" case the
    # rule deliberately rejects.
    parsed = yaml.safe_load(broken)["models"]["smart"]["chain"][0]
    assert "protocol" in parsed, "protocol was not injected; this would pass vacuously"
    assert parsed["protocol"] in (None, "", value)
    run = _validate_config(tmp_path, broken)
    assert run.returncode == 1, run.stdout
    assert "protocol must be" in run.stdout, run.stdout


def test_validate_config_accepts_both_real_protocols(tmp_path):
    for value in ("chat", "responses"):
        shaped = _inject_protocol(CONFIG.read_text(), value)
        assert yaml.safe_load(shaped)["models"]["smart"]["chain"][0]["protocol"] == value
        run = _validate_config(tmp_path, shaped)
        assert run.returncode == 0, f"{value}: " + run.stdout


def _inject_priority_modifier(config_text, value):
    """Return config_text with `priority_modifier: <value>` under the first
    provider, everything else byte-identical.

    The providers block is hand-maintained verbatim (regenerate_config.py
    preserves the header), so a text injection is the same shape the shipped
    file takes. The value is rendered as yaml would spell it, so the test
    drives the real parser rather than a python-only shortcut.
    """
    lines = config_text.splitlines(keepends=True)
    for i, line in enumerate(lines):
        stripped = line.lstrip()
        if stripped.startswith("url:"):
            indent = len(line) - len(stripped)
            lines.insert(i + 1, f"{' ' * indent}priority_modifier: {value}\n")
            return "".join(lines)
    raise AssertionError("fixture has no provider url line to anchor on")


@pytest.mark.parametrize("value,accepted", [
    ("0.5", True),    # demote
    ("1", True),      # explicit neutral
    ("2.5", True),    # promote
    ("10", True),     # the bound itself
    ("-1", False),    # negative: the daemon refuses it at load
    ("10.5", False),  # past maxPriorityModifier: a typo, not an intent
    ("fast", False),  # not a number at all
    (".inf", False),  # YAML non-finite
])
def test_validate_config_priority_modifier_mirrors_the_daemon(tmp_path, value, accepted):
    """config.go validates priority_modifier in (0, 10] (0 = unset); the sync
    gate must refuse the same file for the same reason, so a config the
    daemon will not start on never ships."""
    injected = _inject_priority_modifier(CONFIG.read_text(), value)
    parsed = yaml.safe_load(injected)["providers"]
    # The injection must be real before it is asserted against.
    first = next(iter(parsed.values()))
    assert "priority_modifier" in first, "priority_modifier was not injected; this would pass vacuously"
    run = _validate_config(tmp_path, injected)
    if accepted:
        assert run.returncode == 0, f"{value}: " + run.stdout
    else:
        assert run.returncode == 1, run.stdout
        assert "priority_modifier" in run.stdout, run.stdout


def _a_commandcode_config():
    """A synthetic config whose four chains each carry a commandcode key pair.

    The shipped config.yaml is generated, and the regeneration correctly DROPS
    commandcode from every chain once the catalog offers no free deal (all 26
    ids checked paid on 2026-10-02: no :free suffix and neither seed present),
    so a provider-scoped injection aimed at the shipped file now finds no entry
    to aim at. That is the shipped file being correct, not a defect -- but it
    left the two provider-scoped protocol cases below asserting against a
    fixture that no longer exists, which is the same class of accident as a
    no-op mutation: green once because the entry was there, a hard failure
    after. Spelling the shape out here pins the contract ("legal exactly on a
    commandcode provider") to a fixture that moves only when the code does.
    """
    def entry(prov):
        return ("      - provider: %s\n" % prov +
                "        model: reflection/beam:free  # 25.0\n"
                "        vision: false\n"
                "        intelligence: 25.0\n"
                "        context_length: 262144\n")

    terminator = ("      - provider: opencode\n"
                  "        model: big-pickle  # last: opencode (auto router probed live)\n"
                  "        vision: true\n")
    # Only `work` terminates on the auto router; the other profiles end on an
    # ordinary model, which is what the shipped config looks like.
    chain = entry("commandcode")
    return (
        "providers:\n"
        "  commandcode:\n"
        "    url: https://api.commandcode.ai\n"
        "    api_key_envs:\n"
        "      - COMMANDCODE_API_KEY\n"
        "      - COMMANDCODE_API_KEY_2\n"
        "  kilocode:\n"
        "    url: https://kilocode.ai/v1\n"
        "  opencode:\n"
        "    url: https://opencode.ai/v1\n"
        "    api_key_env: OPENCODE_API_KEY\n"
        "models:\n"
        "  smart:\n"
        "    chain:\n" + chain +
        "  work:\n"
        "    chain:\n" + chain + terminator +
        "  fast:\n"
        "    chain:\n" + chain +
        "  large:\n"
        "    chain:\n" + chain
    )


def test_validate_config_accepts_commandcode_on_a_commandcode_provider(tmp_path):
    """config.go routes a commandcode spelling to the /v1/generate envelope,
    which is exactly right for a commandcode provider and nowhere else."""
    shaped = _inject_protocol(_a_commandcode_config(), "commandcode",
                              provider="commandcode")
    parsed = yaml.safe_load(shaped)["models"]["smart"]["chain"]
    assert [e for e in parsed if e.get("model") == "reflection/beam:free"
            and e["provider"] == "commandcode"][0]["protocol"] == "commandcode"
    run = _validate_config(tmp_path, shaped)
    assert run.returncode == 0, run.stdout + run.stderr


def test_validate_config_rejects_commandcode_on_a_non_commandcode_provider(tmp_path):
    """A chat provider claiming commandcode would make the router post an
    /v1/generate envelope to a host that never asked for it."""
    shaped = _inject_protocol(CONFIG.read_text(), "commandcode")
    parsed = yaml.safe_load(shaped)["models"]["smart"]["chain"][0]
    assert parsed["provider"] != "commandcode"
    assert parsed["protocol"] == "commandcode"
    run = _validate_config(tmp_path, shaped)
    assert run.returncode == 1, run.stdout
    assert "protocol must be" in run.stdout, run.stdout


def test_rule13_accepts_commandcode_on_a_commandcode_provider():
    if not Path("/tmp/free-models.json").exists():
        pytest.skip("no fetched model list on this machine")
    shaped = _inject_protocol(_a_commandcode_config(), "commandcode",
                              provider="commandcode")
    problems = _checker_problems(shaped)
    assert not [p for p in problems if p.startswith("rule13")], problems


def test_rule13_rejects_commandcode_on_a_non_commandcode_provider():
    if not Path("/tmp/free-models.json").exists():
        pytest.skip("no fetched model list on this machine")
    shaped = _inject_protocol(CONFIG.read_text(), "commandcode")
    assert yaml.safe_load(shaped)["models"]["smart"]["chain"][0]["protocol"] == "commandcode"
    problems = _checker_problems(shaped)
    assert [p for p in problems if p.startswith("rule13")
            and "commandcode" in p], problems


def test_protocol_injection_is_real_when_the_entry_already_has_one():
    """The injection must overwrite, not append.

    This is the regression the whole suite was hiding. While every chain entry
    was protocol-free, `text.replace("vision: false\\n", "vision: false\\n
    protocol: X\\n")` put X after the last vision line in the file and the validator
    saw it. Once the sync began emitting a real `protocol:` on entries, the same
    replace inserted X BEFORE that key, YAML's duplicate-key last-wins shadowed
    it, and every protocol test passed against an injection that had not
    happened -- five green tests proving nothing.

    Asserted here against a synthetic entry so the contract holds even after a
    regeneration strips protocols from the shipped config, which would make the
    naive form start "working" again and quietly re-open the hole.
    """
    with_protocol = (
        "models:\n"
        "  smart:\n"
        "    chain:\n"
        "      - provider: p1\n"
        "        model: m1  # 50.0\n"
        "        vision: false\n"
        "        intelligence: 50.0\n"
        "        protocol: responses\n"
    )
    injected = _inject_protocol(with_protocol, "chat")

    parsed = yaml.safe_load(injected)
    assert parsed["models"]["smart"]["chain"][0]["protocol"] == "chat", (
        "an existing protocol key must be replaced, not shadowed\n" + injected
    )
    # Exactly one, or the YAML outcome depends on dict-ordering luck.
    assert injected.count("protocol:") == 1, injected
    # And nothing else about the entry moved.
    assert "vision: false" in injected and "intelligence: 50.0" in injected
    assert "model: m1  # 50.0" in injected

    # The protocol-free shape must keep working once protocols are stripped.
    without = (
        "models:\n"
        "  smart:\n"
        "    chain:\n"
        "      - provider: p1\n"
        "        model: m1  # 50.0\n"
        "        vision: false\n"
        "        intelligence: 50.0\n"
    )
    added = _inject_protocol(without, "responses")
    assert yaml.safe_load(added)["models"]["smart"]["chain"][0]["protocol"] == "responses"
    assert added.count("protocol:") == 1

    # A present-but-empty key is still a claim with no content.
    emptied = _inject_protocol(with_protocol, "")
    assert yaml.safe_load(emptied)["models"]["smart"]["chain"][0]["protocol"] is None


def test_the_validate_config_harness_has_teeth_beyond_the_protocol_rule(tmp_path):
    """Otherwise "the protocol rule is enforced" could pass because the harness
    never rejects anything at all."""
    unknown_provider = re.sub(r"(?m)^(?P<ind> +)- provider: kilocode$",
                              r"\g<ind>- provider: notaprovider",
                              CONFIG.read_text(), count=1)
    assert unknown_provider != CONFIG.read_text(), "provider substitution was a no-op"
    assert _validate_config(tmp_path, unknown_provider).returncode == 1

    bad_vision = re.sub(r"(?m)^(\s+)vision: false$",
                        r"\1vision: maybe",
                        CONFIG.read_text(), count=1)
    assert bad_vision != CONFIG.read_text(), "vision substitution was a no-op"
    assert _validate_config(tmp_path, bad_vision).returncode == 1


# --------------------------------------------------------------------------
# Degenerate-enrichment guard (2026-11-06).
#
# Artificial Analysis retired /api/v2/data and returned 410 Gone. Every model
# fell to SMART_FLOOR=10, only the single Arena-matched model cleared the
# smart/work thresholds, and the nightly sync wrote a one-entry chain for both.
# A one-entry chain has no fallback: one provider 429 becomes a client 503. The
# generator must refuse that write and leave the previous config untouched.
# --------------------------------------------------------------------------


def _floored_models(count: int):
    return [
        {
            "id": f"floored-{i}-free",
            "provider": "kilocode",
            "context_length": 262144,
            "intelligence": 10.0,
            "intelligence_source": "smart floor",
            "released": "2026-01-01",
            "capabilities": {"vision": False},
            "raw": {},
        }
        for i in range(count)
    ]


def test_generator_refuses_to_collapse_smart_and_work(tmp_path):
    models = tmp_path / "models.json"
    models.write_text(json.dumps(_floored_models(24)))
    cfg = tmp_path / "config.yaml"
    cfg.write_text(CONFIG.read_text())
    before = cfg.read_text()

    with pytest.raises(SystemExit, match="refusing to write"):
        gen.main(["--models", str(models), "--config", str(cfg), "--write"])

    assert cfg.read_text() == before, "a degenerate candidate list must not touch the config"


def test_the_collapse_guard_does_not_fire_on_a_small_test_fixture(tmp_path):
    """Small synthetic fixtures (the CLI ladder tests) stay writable: the guard
    is about a large list whose scores collapsed, not about list size itself."""
    models = tmp_path / "models.json"
    models.write_text(json.dumps([
        {
            "id": "qwen/qwen3.8-27b:free",
            "provider": "kilocode",
            "context_length": 1000000,
            "intelligence": 33.7,
            "released": "2026-01-01",
            "capabilities": {"vision": False},
            "raw": {},
        },
        # A fast-tier entry: the auto router terminates `work` now, so without
        # one the fast chain is empty and the write is refused for that reason
        # alone, which says nothing about the collapse guard under test.
        {
            "id": "qwen/small-free",
            "provider": "kilocode",
            "context_length": 262144,
            "intelligence": 5.0,
            "released": None,
            "capabilities": {"vision": False},
            "raw": {},
        },
    ]))
    cfg = tmp_path / "config.yaml"
    cfg.write_text(CONFIG.read_text())
    gen.main(["--models", str(models), "--config", str(cfg), "--write"])
    text = cfg.read_text()
    assert "qwen/qwen3.8-27b:free" in text


def test_nemotron_ultra_super_restricted_to_large_profile():
    """Nemotron 3 Ultra and Super models must be restricted to the large profile only,
    preventing their unintended assignment to smart, work, or fast profiles."""
    models = [
        gen.Model(
            id="nvidia/NVIDIA-Nemotron-3-Ultra-550B-A55B",
            name="NVIDIA Nemotron 3 Ultra",
            provider="nvidia-nim",
            context_length=200000,  # below 500k, but should be included in large anyway
            intelligence=11.8,
            intelligence_source=None,
            intelligence_note=None,
            elo=None,
            vision=False,
            raw={},
        ),
        gen.Model(
            id="nvidia/NVIDIA-Nemotron-3-Super-120B-A12B-NVFP4",
            name="Nemotron 3 Super 120B",
            provider="nvidia-nim",
            context_length=200000,  # below 500k, but should be included in large anyway
            intelligence=13.6,
            intelligence_source=None,
            intelligence_note=None,
            elo=None,
            vision=False,
            raw={},
        ),
        gen.Model(
            id="qwen/qwen-3-max",
            name="Qwen 3 Max",
            provider="kilocode",
            context_length=1000000,
            intelligence=35.0,
            intelligence_source=None,
            intelligence_note=None,
            elo=None,
            vision=False,
            raw={},
        ),
    ]

    smart_res = gen.filter_smart(models)
    work_res = gen.filter_work(models)
    fast_res = gen.filter_fast(models)
    large_res = gen.filter_large(models)

    # Nemotron models must NOT be in smart, work, or fast
    for m in smart_res + work_res + fast_res:
        assert "nemotron-3-ultra" not in m.id.lower()
        assert "nemotron-3-super" not in m.id.lower()

    # Nemotron models MUST be in large
    large_ids = [m.id for m in large_res]
    assert "nvidia/NVIDIA-Nemotron-3-Ultra-550B-A55B" in large_ids
    assert "nvidia/NVIDIA-Nemotron-3-Super-120B-A12B-NVFP4" in large_ids


def test_gemini_flash_lite_restricted_to_large_profile():
    """gemini-flash-lite-latest must be restricted to the large profile only,
    keeping it out of smart, work, and fast."""
    models = [
        gen.Model(
            id="gemini-flash-lite-latest",
            name="Gemini Flash Lite",
            provider="google-ai-studio",
            context_length=1048576,
            intelligence=12.0,
            intelligence_source=None,
            intelligence_note=None,
            elo=None,
            vision=True,
            raw={},
        ),
        gen.Model(
            id="qwen/qwen-3-max",
            name="Qwen 3 Max",
            provider="kilocode",
            context_length=1000000,
            intelligence=35.0,
            intelligence_source=None,
            intelligence_note=None,
            elo=None,
            vision=False,
            raw={},
        ),
    ]

    smart_res = gen.filter_smart(models)
    work_res = gen.filter_work(models)
    fast_res = gen.filter_fast(models)
    large_res = gen.filter_large(models)

    # gemini-flash-lite-latest must NOT be in smart, work, or fast
    for m in smart_res + work_res + fast_res:
        assert "gemini-flash-lite-latest" not in m.id.lower()

    # ... and MUST be in large
    large_ids = [m.id for m in large_res]
    assert "gemini-flash-lite-latest" in large_ids






def test_parse_priority_boosts_reads_every_chain_and_ignores_junk():
    """parse_priority_boosts sees a boost on any profile's chain, tolerates a
    trailing comment and a boost-less entry, and reads nothing outside models:."""
    shaped = """providers:
  x:
    url: http://y
models:
  smart:
    chain:
      - provider: opencode
        model: a-free
        priority_boost: -12.5  # pinned down
      - provider: opencode
        model: b-free
  work:
    chain:
      - provider: kilocode
        model: c-free
        priority_boost: 13.5
"""
    assert gen.parse_priority_boosts(shaped) == {
        ("opencode", "a-free"): -12.5,
        ("kilocode", "c-free"): 13.5,
    }
    assert gen.parse_priority_boosts("providers:\n  x:\n    url: y\n") == {}
    # Not a number -> ignored, never a crash on the hot path.
    junk = "models:\n  work:\n    chain:\n      - provider: p\n        model: m\n        priority_boost: high\n"
    assert gen.parse_priority_boosts(junk) == {}


def test_a_declared_priority_boost_survives_a_regeneration():
    """The preservation property, asserted end to end for priority_boost.

    The generator rewrites the whole models section, so a field it cannot
    re-emit is a field it deletes -- the exact defect parse_protocols fixed
    for protocol:. A boost an operator pinned from the dashboard must
    round-trip parse_priority_boosts -> build_chain -> format_chain_yaml,
    and an entry with no boost must not grow one.
    """
    boosts = gen.parse_priority_boosts(
        "models:\n  work:\n    chain:\n"
        "      - provider: opencode\n        model: a-model\n        priority_boost: 7.5\n"
    )
    chain = gen.build_chain(
        [_model("a-model", "opencode", 40.0), _model("b-model", "opencode", 30.0)],
        "smart", _catalog(), None, None, None, boosts,
    )
    text = gen.format_chain_yaml(chain)
    assert "priority_boost: 7.5" in text, text
    # The sibling without a declared boost must NOT inherit one.
    b_entry = [l for l in text.splitlines() if "b-model" in l]
    assert b_entry and "priority_boost" not in "\n".join(
        text.splitlines()[text.splitlines().index(b_entry[0]):text.splitlines().index(b_entry[0]) + 5]
    ), text


def test_format_chain_yaml_omits_a_zero_boost():
    """0 is neutral: the field is omitted, so a cleared boost disappears from
    the file instead of littering every entry with priority_boost: 0."""
    entry = {
        "provider": "p", "model": "m", "vision": True,
        "intelligence": 40.0, "context_length": 0,
        "protocol": None, "priority_boost": 0, "comment": "",
    }
    assert "priority_boost" not in gen.format_chain_yaml([entry])


def _inject_priority_boost(config_text, value):
    """Return config_text with `priority_boost: <value>` under the first
    chain entry's model line, everything else byte-identical. The indent
    matches the model line's own (chain entries are not uniformly
    indented across profiles, so a fixed 8 spaces broke the YAML)."""
    lines = config_text.splitlines(keepends=True)
    for i, line in enumerate(lines):
        m = re.match(r"^(\s+)model: \S+", line)
        if m and "provider:" in "".join(lines[max(0, i - 2):i]):
            lines.insert(i + 1, f"{m.group(1)}priority_boost: {value}\n")
            return "".join(lines)
    raise AssertionError("fixture has no chain model line to anchor on")


@pytest.mark.parametrize("value,accepted", [
    ("7.5", True),      # promote
    ("-12.5", True),    # demote
    ("0", True),        # explicit neutral
    ("1000", True),     # the bound itself
    ("1000.1", False),  # past maxPriorityBoost
    ("-1000.1", False), # past the lower bound
    ("high", False),    # not a number
    (".inf", False),    # YAML non-finite
])
def test_validate_config_priority_boost_mirrors_the_daemon(tmp_path, value, accepted):
    """config.go validates priority_boost in [-1000, 1000] and finite; the
    sync gate must refuse the same file for the same reason."""
    injected = _inject_priority_boost(CONFIG.read_text(), value)
    parsed = yaml.safe_load(injected)["models"]
    first_chain = next(iter(next(iter(parsed.values()))["chain"]))
    assert "priority_boost" in first_chain, "priority_boost was not injected; this would pass vacuously"
    run = _validate_config(tmp_path, injected)
    if accepted:
        assert run.returncode == 0, f"{value}: " + run.stdout
    else:
        assert run.returncode == 1, run.stdout
        assert "priority_boost" in run.stdout, run.stdout


def _inject_priority_boost_at(config_text, value, canonical=True):
    """Return config_text with exactly one `priority_boost: <value>` on the
    first chain entry (smart's when present), positioned as a real writer
    puts it: canonical=True is the entry's LAST field, which is where both
    format_chain_yaml and config.go's marshaller emit it; canonical=False is
    directly after the model line, a position no writer produces. Any boost
    the entry already declares is removed first, so the file carries exactly
    one and its position is the one asked for. Everything else is
    byte-identical."""
    lines = config_text.splitlines(keepends=True)

    def _indent_of(line):
        return len(line) - len(line.lstrip(" "))

    entry = None
    entry_indent = 0
    smart_at = next(
        (i for i, ln in enumerate(lines)
         if re.match(r"^ +smart:[ \t]*$", ln.rstrip("\n"))),
        None,
    )
    for i in range(smart_at if smart_at is not None else 0, len(lines)):
        if lines[i].lstrip().startswith("- provider:"):
            entry, entry_indent = i, _indent_of(lines[i])
            break
    if entry is None and smart_at is not None:
        for i, line in enumerate(lines):
            if line.lstrip().startswith("- provider:"):
                entry, entry_indent = i, _indent_of(line)
                break
    assert entry is not None, "fixture has no chain entry"
    key_indent = entry_indent + 2

    end = len(lines)
    for i in range(entry + 1, len(lines)):
        line = lines[i]
        if not line.strip():
            continue
        if _indent_of(line) <= entry_indent and line.lstrip().startswith("- "):
            end = i
            break
        if _indent_of(line) < key_indent:
            end = i
            break

    for j in range(end - 1, entry - 1, -1):
        if (_indent_of(lines[j]) == key_indent
                and lines[j].lstrip().startswith("priority_boost:")):
            del lines[j]
            end -= 1

    pad = " " * key_indent
    new_line = f"{pad}priority_boost: {value}\n"

    if canonical:
        anchor = None
        for j in range(entry, end):
            if _indent_of(lines[j]) == key_indent and lines[j].strip():
                anchor = j + 1
        assert anchor is not None, "entry has no field lines to anchor on"
    else:
        anchor = None
        for j in range(entry, end):
            if (_indent_of(lines[j]) == key_indent
                    and lines[j].lstrip().startswith("model:")):
                anchor = j + 1
                break
        assert anchor is not None, "entry has no model line to anchor on"

    lines.insert(anchor, new_line)
    return "".join(lines)


def _first_chain_entry(config_text):
    """The first chain entry of the profile the injector targets: smart when
    present, otherwise the first profile in file order (same fallback the
    injector uses)."""
    models = yaml.safe_load(config_text)["models"]
    profile = models.get("smart") or next(iter(models.values()))
    return profile["chain"][0]


def test_checker_accepts_priority_boost_as_the_canonical_trailing_field():
    """The daemon persists a dashboard boost into config.yaml via SaveConfig,
    and the generator re-emits it as the entry's last field. The checker's
    field-order whitelist has to know the field, or every config carrying even
    one pinned boost fails rule7/11 even though the file is byte-for-byte what
    the sync and the daemon write."""
    text = _inject_priority_boost_at(CONFIG.read_text(), "7.5")
    keys = list(_first_chain_entry(text))
    assert keys[-1] == "priority_boost", \
        "boost was not injected last; this would pass vacuously"
    problems = [p for p in _checker_problems(text) if "field order" in p]
    assert problems == [], problems


def test_checker_rejects_priority_boost_in_a_noncanonical_position():
    """Field order is a contract between the emitter and the checker: a boost
    written before the quality fields (a hand edit or a stale writer) must be
    caught, not silently accepted."""
    text = _inject_priority_boost_at(CONFIG.read_text(), "7.5", canonical=False)
    keys = list(_first_chain_entry(text))
    assert keys.index("priority_boost") == 2, \
        "boost was not injected after the model line; this would pass vacuously"
    problems = [p for p in _checker_problems(text)
                if "field order" in p and "priority_boost" in p]
    assert problems, "the checker accepted a misplaced priority_boost"
