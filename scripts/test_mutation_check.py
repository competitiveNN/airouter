#!/usr/bin/env python3
"""Tests for scripts/mutation-check.py — the harness that grades the tests.

A mutation harness that can report green while doing nothing is worse than no
harness: it is a check whose own correctness is never checked, which is exactly
how the hand-run version of this one reported MISSED for a defect that was never
planted (the anchor had moved) and MISSED for a test that no longer existed (a
scripted rewrite had dropped it).

So the harness's own guarantees are asserted here, against a temp copy of a real
source file — never against the repository, since these tests deliberately make
the harness edit things.
"""

import importlib.util
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
HARNESS = REPO / "scripts" / "mutation-check.py"


def _load():
    spec = importlib.util.spec_from_file_location("mutation_check", HARNESS)
    module = importlib.util.module_from_spec(spec)
    # Register before executing: the harness defines a frozen dataclass, and
    # dataclasses resolves field types through sys.modules[cls.__module__].
    # Without this, collection dies with an AttributeError that a wrapper around
    # pytest reports as "No tests collected" — which is a very quiet way to
    # ship a test file that never runs.
    sys.modules["mutation_check"] = module
    spec.loader.exec_module(module)
    return module


mc = _load()


def test_the_graded_suites_still_hold_their_tests():
    """Losing even one test function fails, and says what to do if it was meant.

    The floors live in scripts/mutation-check.py next to test_inventory(), so
    the count and the floor are maintained in one place.
    """
    inventory = mc.test_inventory()
    for suite, floor in mc.SUITE_TEST_FLOORS.items():
        assert inventory[suite] >= floor, (
            f"{suite} has {inventory[suite]} tests, floor is {floor}. Tests were "
            f"lost — check for a write that reported success without landing, or a "
            f"rewrite from a stale read. If the removal was deliberate, lower the "
            f"floor in scripts/mutation-check.py in the same commit and say why."
        )


def test_every_test_suite_has_a_floor():
    """A new suite must not be able to skip the floor by not being listed.

    Otherwise `scripts/test_fetch_free_models.py` could be deleted outright and
    the inventory would simply stop mentioning it: a floor nobody is compared
    against is a comment, not a check.
    """
    on_disk = {
        f"scripts/{p.name}"
        for p in sorted((REPO / "scripts").glob("test_*.py"))
    }
    assert on_disk == set(mc.SUITE_TEST_FLOORS), (
        f"suites on disk {sorted(on_disk)} vs floored "
        f"{sorted(mc.SUITE_TEST_FLOORS)} — add the new suite (and its floor) to "
        f"SUITE_TEST_FLOORS in scripts/mutation-check.py"
    )


def test_preflight_passes_on_the_current_tree():
    """Every mutation must be anchored, or the sweep would report fiction."""
    assert mc.preflight() == []
    inventory = mc.test_inventory()
    assert sum(inventory.values()) >= 50, inventory
    assert len(mc.MUTATIONS) >= 10, "the sweep has shrunk; is that deliberate?"


def test_preflight_fails_when_a_suite_is_below_its_floor(monkeypatch):
    """`--preflight` must ENFORCE the floors, not just print a hold-count.

    This is a false-green the harness was caught in on 2026-09-30: with three
    test functions deleted from a suite whose floor was 22, `--preflight` printed
    "suites hold 102 tests" and exited 0. It reported a number it never compared
    to anything, and SUITE_TEST_FLOORS lived in the same file, one function
    away, unread.

    The floor is raised to an impossible value instead of deleting files, so the
    check runs against the real tree and edits nothing.
    """
    monkeypatch.setitem(mc.SUITE_TEST_FLOORS, "scripts/test_mutation_check.py", 10_000)
    shortfalls = mc.floor_shortfalls(mc.test_inventory())
    assert shortfalls, "floor_shortfalls found no shortfall at a floor of 10000"
    assert any("test_mutation_check" in s for s in shortfalls), shortfalls
    assert mc.main(["--preflight"]) == 1, "preflight exited 0 with an impossible floor"


def test_preflight_passes_when_every_suite_meets_its_floor():
    """The other direction: a healthy tree must not be made to fail.

    A guard that always fires is not a guard, it is an outage. This is the
    counterpart to the test above and matters just as much.
    """
    assert mc.floor_shortfalls(mc.test_inventory()) == []
    assert mc.main(["--preflight"]) == 0


def test_preflight_reports_a_mutation_whose_anchor_moved():
    """A refactor that moves the line must fail loudly, not silently miss."""
    # The replacement text has to be absent from the tree too, or preflight
    # correctly reads this as "a killed sweep left the mutation applied"
    # rather than "the anchor moved" — two different problems, and this test is
    # about the second one.
    stale = mc.Mutation(
        "anchor that no longer exists", "src/regenerate_config.py",
        "this text is not in the file", "<not present anywhere in the tree>",
        "a defect whose anchor moved",
    )
    mc.MUTATIONS.append(stale)
    try:
        problems = mc.preflight()
    finally:
        mc.MUTATIONS.remove(stale)
    assert any("anchor not found" in p for p in problems), problems


def test_preflight_reports_a_non_unique_anchor():
    """An anchor that appears twice makes the patch ambiguous."""
    dup = mc.Mutation(
        "ambiguous anchor", "src/regenerate_config.py",
        "        if suf in tokens or full.endswith(suf):",
        "        if False:",
        "an anchor that is not unique",
    )
    mc.MUTATIONS.append(dup)
    try:
        problems = mc.preflight()
    finally:
        mc.MUTATIONS.remove(dup)
    assert any("must be unique" in p for p in problems), problems


# One removed test per suite, asserted to fail the floor. Parametrised so a
# suite cannot be added to the floors without also being covered here: a floor
# that is only ever exercised against one file is a floor that quietly stops
# meaning anything for the others.
#
# Each case edits the real suite file, so the finally that restores it is load
# bearing — a red run must never leave a test suite with a test missing.
@pytest.mark.parametrize("suite,anchor", [
    ("scripts/test_regenerate_config.py", "def test_sort_models_returns_best_first():"),
    ("scripts/test_fetch_free_models.py", "def test_a_timeout_is_unknown_not_dead():"),
    ("scripts/test_mutation_check.py", "def test_preflight_passes_on_the_current_tree():"),
])
def test_removing_one_test_from_any_suite_fails_the_floor(suite, anchor):
    path = REPO / suite
    original = path.read_text()
    start = original.index(anchor)
    end = original.index("\ndef ", start + 1) + 1
    try:
        path.write_text(original[:start] + original[end:])
        with pytest.raises(AssertionError, match="Tests were lost"):
            test_the_graded_suites_still_hold_their_tests()
    finally:
        path.write_text(original)
    # And the floor passes again once the test is back.
    test_the_graded_suites_still_hold_their_tests()


def _with_mutations(replacements):
    """Swap MUTATIONS for the duration of a test, then put the real list back.

    `.clear()` looked tidy and was wrong: MUTATIONS is the harness's catalogue
    for the whole session, so clearing it made every later test in the file see
    an empty one and fail in a way that had nothing to do with what it was
    testing. Order dependence in a test about self-checks is a fine way to
    waste an afternoon.
    """
    saved = list(mc.MUTATIONS)
    mc.MUTATIONS[:] = replacements
    return lambda: mc.MUTATIONS.__setitem__(slice(None), saved)


def _sandbox(tmp_path):
    """A writable copy of a real source file the harness is allowed to edit."""
    target = tmp_path / "victim.py"
    shutil.copyfile(REPO / "src" / "regenerate_config.py", target)
    return str(target)


def test_a_no_op_patch_is_refused_rather_than_reported_missed(tmp_path):
    """The failure that made the hand-run sweep lie.

    `old == new` produces identical bytes. The suite then passes, the sweep
    prints MISSED, and a reader concludes the tests cannot catch the defect —
    when in fact there was no defect at all. The harness must stop instead.
    """
    restore = _with_mutations([mc.Mutation(
        "no-op patch", _sandbox(tmp_path),
        "AUTO_PROBE_MAX_AGE_DAYS = 7", "AUTO_PROBE_MAX_AGE_DAYS = 7",
        "proves nothing",
    )])
    try:
        with pytest.raises(SystemExit, match="no-op"):
            mc.main(["--only", "no-op patch"])
    finally:
        restore()


def test_a_missed_mutation_fails_the_run(tmp_path):
    """A defect the suite does not catch must exit non-zero.

    This is the assertion the hand-run version never made: it printed a count
    and relied on a human reading it correctly.
    """
    path = _sandbox(tmp_path)
    text = Path(path).read_text()
    # Touch a docstring: the suite is green before and after, so this is a
    # mutation the tests genuinely cannot see.
    doc_anchor = "# ── Size-tier heuristics"
    assert doc_anchor in text
    restore = _with_mutations([mc.Mutation(
        "docstring only", path, doc_anchor, "# a harmless comment change",
        "not observable by the suite",
    )])
    try:
        assert mc.main(["--only", "docstring only"]) == 1
    finally:
        restore()


def test_the_sweep_restores_every_file_it_touches():
    """Byte-for-byte, checked after the fact rather than assumed.

    This one mutates the REAL file, because the suite imports the real file and
    a copy would be green either way — which is the mistake the previous
    version of this test made. The finally block is belt and braces: if the
    harness ever failed to restore, this test puts the tree back before failing,
    so a red run never leaves a sabotaged repo behind.
    """
    path = REPO / "src" / "regenerate_config.py"
    original = path.read_text()
    restore = _with_mutations([mc.Mutation(
        "caught defect", "src/regenerate_config.py",
        "        allow_abbrev=False,", "        allow_abbrev=True,",
        "a typo'd flag would be accepted",
    )])
    try:
        assert mc.main(["--only", "caught defect"]) == 0
    finally:
        restore()
        if path.read_text() != original:
            path.write_text(original)
            pytest.fail("the harness left regenerate_config.py modified")
    assert path.read_text() == original


def test_a_suite_that_is_not_green_blocks_the_sweep(tmp_path, monkeypatch):
    """If the baseline is red, "the suite failed" proves nothing about a mutation."""
    restore = _with_mutations([mc.Mutation(
        "anything", _sandbox(tmp_path), "x = 1", "x = 2", "irrelevant",
    )])
    monkeypatch.setattr(mc, "run_suite", lambda **kw: type(
        "R", (), {"returncode": 1, "stdout": "pre-existing failure"}
    )())
    try:
        assert mc.main([]) == 1
    finally:
        restore()


# --------------------------------------------------------------------------
# The check-rules CLI must be a gate, not a report.
#
# check-rules.py is what the nightly sync consults before accepting a config, so
# every diagnostic class it can emit needs a planted violation that proves the
# class still fails the run and still names itself. A new rule added to the
# checker without such a case would otherwise be shipped untested: it would
# report nothing, and nothing is indistinguishable from "everything is fine".
# Each case asserts the exit code AND the message prefix, so a rule that fires
# with a useless diagnostic fails here too.
# --------------------------------------------------------------------------

def _in_profile(text, profile, old, new):
    """Apply a replacement inside ONE profile's chain block.

    Several of the strings below (a model id, a provider line) occur in more
    than one chain, and a case that silently lands in the wrong profile is a
    case that tests nothing — one of them was a no-op for exactly this reason.
    """
    pattern = re.compile(rf"(?ms)(^  {re.escape(profile)}:\n    chain:\n)(.*?)(?=^  \w+:|\Z)")
    m = pattern.search(text)
    assert m, f"no block for {profile}"
    block = m.group(2)
    assert old in block, f"{old!r} not in the {profile} chain"
    return text[:m.start(2)] + block.replace(old, new, 1) + text[m.end(2):]



def _chain_block(text, profile):
    """(match, block) for a profile's chain, whatever the indent width."""
    m = re.search(
        rf"(?ms)(^ +{re.escape(profile)}:[ \t]*\n +chain:[ \t]*\n)(.*?)(?=^ +\w+:[ \t]*$|\Z)",
        text,
    )
    assert m, f"no block for {profile}"
    return m, m.group(2)


def _entry_indent(block):
    """Indent of the `- provider:` dashes in a chain block."""
    m = re.search(r"(?m)^([ ]+)- provider:", block)
    assert m, "chain block has no provider entries"
    return len(m.group(1))


def _key_indent(block):
    return _entry_indent(block) + 2


def _rename_a_provider_entry(text, profile, new_name):
    """Point one concrete endpoint of `profile` at a provider that does not exist.

    Derived from the live config, for the same reason _drop_provider_entry is:
    a case that spells out a model id is a no-op the moment a regeneration drops
    that model. This one bit for real: the case planted `notaprovider` on
    `ollama/minimax-m3`, which left every chain on 2026-10-04 after Ollama
    answered 402 "not included in your free usage" four times. The case then
    planted nothing and reported a red suite as a pass.

    Two entries are skipped so the diagnostic is about rule10 and nothing else:
    a member of a multi-key group (renaming one would also trip rule3, whose
    sibling keys would then be missing) and the chain TERMINATOR (renaming it
    would also trip rule6). Note that "kilocode" and "opencode" are mostly
    concrete endpoints here, not terminators -- only the last entry is.
    """
    pattern = re.compile(
        rf"(?ms)(^ +{re.escape(profile)}:[ \t]*\n +chain:[ \t]*\n)(.*?)(?=^ +\w+:[ \t]*$|\Z)")
    m = pattern.search(text)
    assert m, f"no block for {profile}"
    lines = m.group(2).splitlines(keepends=True)
    pad = " " * _entry_indent(m.group(2))
    entries = [i for i, ln in enumerate(lines)
               if re.match(r"^ *- provider: \S+\s*$", ln)]
    assert entries, f"the {profile} chain has no entries"
    for i in entries[:-1]:
        name = lines[i].split("provider:", 1)[1].strip()
        if re.fullmatch(r"(?:nvidia|commandcode)\d*", name):
            continue
        lines[i] = f"{pad}- provider: {new_name}\n"
        return text[:m.start(2)] + "".join(lines) + text[m.end(2):]
    raise AssertionError(
        f"no renameable provider entry in the {profile} chain "
        f"(saw {len(entries)} entries, all grouped or terminators)")


def _drop_provider_entry(text, profile, provider):
    """Remove the first `provider` entry from `profile`'s chain.

    Derived from the live config rather than hardcoded. Three of these cases
    used to spell out the model id, score and context of the entry they removed,
    which made them silently no-ops the moment a regeneration changed chain
    composition -- a case that plants nothing and then "passes" the suite it was
    supposed to be breaking is worse than no case at all.
    """
    m, block = _chain_block(text, profile)
    _dash = " " * _entry_indent(block)
    entry = re.compile(
        r"(?m)^" + _dash + r"- provider: " + re.escape(provider) + r"\n"
        r"(?:^(?!" + _dash + r"- provider: ).*\n)*"
    )
    new_block, n = entry.subn("", block, count=1)
    assert n == 1, f"{provider} has no entry in the {profile} chain to drop"
    return text[:m.start(2)] + new_block + text[m.end(2):]


def _remove_a_labeled_line(text, field):
    """Delete the first `field: ...` line from any chain entry.

    Derived from the live chains rather than pinned to one model. The old
    anchors spelled out `vision: false\n        intelligence: 44.8`, and when a
    regeneration replaced that model the case planted nothing and reported a
    pass while testing nothing -- the exact failure this suite exists to catch.
    """
    m = re.search(rf"(?m)^ +{re.escape(field)}: [^\n]*\n", text)
    assert m, f"no `{field}:` line in any chain to remove"
    return text[:m.start()] + text[m.end():]


def _score_below_floor(text, profile, floor):
    """Rewrite the first scored entry of `profile` to an intelligence below `floor`.

    Picks a real entry out of the live chain instead of naming one, so the case
    keeps planting a violation as the generator's composition changes.

    The planted score is `floor - 0.1`, not a decrement of the current score:
    the old `current - floor - 0.1` arithmetic only landed below the floor when
    the entry happened to score under `2 * floor`, so on a regenerated chain
    with a 31.7 head it planted a value still above the floor and changed
    nothing.
    The model line's trailing comment is kept in sync so the comment/value rule
    does not drown out the diagnostic under test.
    """
    m, block = _chain_block(text, profile)
    key = " " * _key_indent(block)
    dash = " " * _entry_indent(block)
    entry = re.compile(
        r"(?ms)^(" + dash + r"- provider: \w+\n" + key + r"model: [^\n]*\n"
        + key + r"vision: (?:true|false)\n" + key + r"intelligence: )([0-9.]+)"
    )
    m2 = entry.search(block)
    assert m2, f"no scored entry in the {profile} chain to push below {floor}"
    planted = repr(round(floor - 0.1, 1))
    head = block[:m2.start(2)]
    lines = head.splitlines(keepends=True)
    for i in range(len(lines) - 1, -1, -1):
        mm = re.match(r"^(" + key + r"model: [^\n]*?  # )([0-9.]+)(\n?)$", lines[i])
        if mm:
            lines[i] = mm.group(1) + planted + mm.group(3)
            break
    new_block = "".join(lines) + planted + block[m2.end(2):]
    return text[:m.start(2)] + new_block + text[m.end(2):]


def _score_above_ceiling(text, profile, cap):
    """Rewrite the first scored entry of `profile` to an intelligence above `cap`.

    The ceiling rules (work, large: intelligence <= 40) say such a model belongs
    to `smart` exclusively, so its presence in the chain is the violation.
    Derived from the live chain, same reasoning as `_score_below_floor`.
    """
    m, block = _chain_block(text, profile)
    key = " " * _key_indent(block)
    dash = " " * _entry_indent(block)
    entry = re.compile(
        r"(?ms)^(" + dash + r"- provider: \w+\n" + key + r"model: [^\n]*\n"
        + key + r"vision: (?:true|false)\n" + key + r"intelligence: )([0-9.]+)"
    )
    m2 = entry.search(block)
    assert m2, f"no scored entry in the {profile} chain to push above {cap}"
    planted = repr(round(cap + 0.1, 1))
    head = block[:m2.start(2)]
    lines = head.splitlines(keepends=True)
    for i in range(len(lines) - 1, -1, -1):
        mm = re.match(r"^(" + key + r"model: [^\n]*?  # )([0-9.]+)(\n?)$", lines[i])
        if mm:
            lines[i] = mm.group(1) + planted + mm.group(3)
            break
    new_block = "".join(lines) + planted + block[m2.end(2):]
    return text[:m.start(2)] + new_block + text[m.end(2):]


def _large_head_ctx_below_second(text):
    """Drop the large profile's first context_length one below the second entry's.

    The rule sorts large by (ctx desc, intelligence desc). Whoever the head pair
    is, a head window one below the second's leaves the sequence out of order
    while every entry stays far above the 200,000 floor, so exactly the
    "not sorted" diagnostic class fires and nothing else. Derived from the live
    chain: a case that pins the thirteenth entry's exact id and window stops
    planting the moment the generator drops that entry.
    """
    m, _block0 = _chain_block(text, "large")
    _keypad = " " * _key_indent(m.group(2))
    ctxs = re.findall(r"(?m)^" + _keypad + r"context_length: (\d+)$", m.group(2))
    assert len(ctxs) >= 2, f"large has {len(ctxs)} context windows, need 2"
    head, second = ctxs[0], ctxs[1]
    assert head >= second, (
        f"the live large chain is already unsorted (head {head} < second "
        f"{second}); the checker would not be the thing under test"
    )
    if head == second:
        # An equal pair cannot be made unsorted by context alone; push the head
        # below the second instead, which inverts the tuple order on the first
        # component.
        lowered = int(head) - 1
    else:
        lowered = int(second) - 1
    _dash = " " * _entry_indent(m.group(2))
    _key = " " * _key_indent(m.group(2))
    entry = re.compile(
        r"(?ms)^(" + _dash + r"- provider: \S+\n" + _key + r"model: [^\n]*\n"
        + _key + r"vision: (?:true|false)\n" + _key + r"intelligence: [0-9.]+\n"
        + _key + r"context_length: )(\d+)"
    )
    m2 = entry.search(m.group(2))
    assert m2, "no scored entry in the large chain to reorder"
    new_block = (m.group(2)[:m2.start(2)] + repr(lowered)
                 + m.group(2)[m2.end(2):])
    out = text[:m.start(2)] + new_block + text[m.end(2):]
    assert out != text, "the reorder mutation changed nothing"
    return out


def _large_head_ctx_below_floor(text):
    """Drop one large entry's context_length below the checker's own floor.

    The floor is read from the checker (`PROFILE_RULES["large"]["min_context"]`)
    rather than restated here, so the case cannot drift from the rule it is
    supposed to break. The entry is DERIVED from the live chain -- the previous
    form pinned `thinkingmachines/inkling-small:free` by id and window, and
    planted nothing at all once a regeneration dropped that entry.
    """
    floor = _checker().PROFILE_RULES["large"]["min_context"]
    m, _block0 = _chain_block(text, "large")
    _dash = " " * _entry_indent(m.group(2))
    _key = " " * _key_indent(m.group(2))
    entry = re.compile(
        r"(?ms)^(" + _dash + r"- provider: \S+\n" + _key + r"model: [^\n]*\n"
        + _key + r"vision: (?:true|false)\n" + _key + r"intelligence: [0-9.]+\n"
        + _key + r"context_length: )(\d+)"
    )
    # Target the LAST scored entry in the large chain so lowering its
    # context cannot break the (context desc, intelligence desc) sort order.
    matches = list(entry.finditer(m.group(2)))
    assert matches, "no scored entry in the large chain to drop below the floor"
    m2 = matches[-1]
    above = int(m2.group(2)) > floor
    if above:
        # This entry is above the floor, so lowering it leaves the rest of the
        # profile alone; targeting the last entry keeps sort order intact.
        new_block = m.group(2)[:m2.start(2)] + repr(floor - 1) + m.group(2)[m2.end(2):]
    else:
        # Every entry sits at or below the floor already (a generation that has
        # drifted); then the rule's premise is unmet and the case proves nothing.
        raise AssertionError(
            f"no large entry above the {floor} floor to push below it")
    out = text[:m.start(2)] + new_block + text[m.end(2):]
    assert out != text, "the below-floor mutation changed nothing"
    return out


def _invent_a_model_id(text):
    """Point one scored endpoint at a model id that does not exist in the fetched list.

    Derived from the live config rather than pinned: a case that spells out a
    model id is a no-op the moment a regeneration drops that id (for example
    `qwen/qwen3.8-27b:free`, which left the chains on 2026-10-06 after a
    free-tier refusal),
    and a case that plants nothing and then "passes" the suite it was meant to
    break is worse than no case.
    """
    entry = re.compile(
        r"(?m)^\s+model: (?P<id>\S+)(?:\s+# (?P<score>\d+\.\d))?\n"
        r"\s+vision: (?:true|false)\n"
        r"\s+intelligence: (?P<int>\d+(?:\.\d+)?)"
    )
    m = entry.search(text)
    assert m, "no scored entry to invent into"
    old_id = m.group("id")
    new_id = f"{old_id}-checkrules-test-invented"
    # Sanity check: the invented id must not be an existing real model, or
    # rule8 never fires and the mutation is a no-op. Load the fetched list if
    # available; the format itself (a "-checkrules-test-invented" suffix)
    # makes a collision implausible.
    try:
        ids = [r["id"] for r in json.load(open(REPO / "free-models-cache.json"))]
    except (OSError, json.JSONDecodeError):
        ids = []
    assert new_id not in ids, f"invented id {new_id!r} collides with a real model id"
    new_text = text[:m.start("id")] + new_id + text[m.end("id"):]
    return new_text


def _checker():
    """Load check-rules.py as a module, so cases read its rules instead of restating them."""
    spec = importlib.util.spec_from_file_location(
        "check_rules", REPO / "scripts" / "check-rules.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _give_a_banned_model_id(text):
    """Point one scored endpoint at a permanently-excluded model id.

    Derived from the live config rather than pinned, for the same reason as
    _invent_a_model_id: this case spelled out `stepfun/step-3.7-flash:free`,
    which the sync dropped from every chain, so `text.replace` matched nothing
    and the mutation became a no-op — the suite then reported green on a rule
    that had not been exercised at all.

    The id is built from the entry's OWN id with a banned marker spliced in, so
    it stays in the provider's namespace (and so does the trailing `# score`
    comment the line carries). rule8 is evaluated before any comparison against
    the fetched list, so the diagnostic fires whether or not this machine has
    one.
    """
    entry = re.compile(
        r"(?m)^\s+model: (?P<id>\S+)(?:\s+# (?P<score>\d+\.\d))?\n"
        r"\s+vision: (?:true|false)\n"
        r"\s+intelligence: (?P<int>\d+(?:\.\d+)?)"
    )
    m = entry.search(text)
    assert m, "no scored entry to mark banned"
    # The sync does not suffix free ids with ":free" — free-ness is a PROBE
    # VERDICT recorded off-file (see sync-instruction.txt), so the chains carry
    # bare ids like "z-ai/glm-5.3". Splicing the marker onto the tail keeps the
    # id in the provider's own namespace and leaves the trailing "# score"
    # comment untouched.
    new_id = f"{m.group('id')}-content-safety"
    # The marker must actually be one the checker bans, or rule8 never fires
    # and this is a no-op wearing a passing label. The pattern is READ from the
    # checker rather than restated here, so the case cannot drift from the rule
    # it is supposed to break.
    banned = _checker().BANNED_ID
    assert banned.search(new_id.lower()), f"{new_id!r} is not a banned id shape"
    return text[:m.start("id")] + new_id + text[m.end("id"):]


def _terminator_entry(text):
    """The work chain's terminator entry (opencode/big-pickle).

    Anchored on the model id, not on a '# last:' comment: a daemon-written
    config carries no comments, and a bare `vision: true` anchor matches the
    first vision-capable concrete entry instead. The extra fields of the
    entry (context_length etc.) are deliberately excluded from the span so the
    score-planting case appends `intelligence:` as the entry's next line.
    """
    m = re.search(
        r"(?m)^(?P<entry>(?P<eind>[ ]+)- provider: (?P<prov>\S+)\n"
        r"(?P<kind>[ ]+)model: (?P<auto>big-pickle|kilo-auto/free)(?:  # last: [^\n]*)?\n"
        r"(?P=kind)vision: true)$",
        text,
    )
    assert m, "no terminator entry in any chain"
    return m


def _replace_terminator_with_a_model(text):
    """Point the terminator at a concrete model from its own profile.

    The replacement id is the profile's first scored entry, so rule8 (fetched-
    list membership) does not fire first and mask the rule6 diagnostic under
    test. Comment-agnostic: the '# last:' wording depends on the last probe
    verdict, and pinning it made the old case a silent no-op whenever that
    verdict changed.
    """
    m = _terminator_entry(text)
    _kind = m.group("kind")
    # The whole donor entry, so the planted terminator carries a coherent
    # (provider, model, vision, intelligence, context_length) set: renaming
    # only the model line left the terminator's vision/ctx/intelligence in
    # place, and rule11's context mismatch drowned the rule6 diagnostic.
    _donor = None  # resolved inside the profile loop below
    for pm in re.finditer(
            r"(?ms)^ +\w+:[ \t]*\n +chain:[ \t]*\n(?P<body>.*?)(?=^ +\w+:[ \t]*$|\Z)", text):
        if m.group("entry") in pm.group("body"):
            first = re.search(
                r"(?m)^" + _kind + r"model: (?P<id>\S+)(?:  # (?P<score>[0-9.]+))?",
                pm.group("body"))
            assert first, "no concrete scored entry in the terminator's profile"
            _donor = re.search(
                r"(?m)^(?P<entry>[ ]+- provider: (?P<prov>\S+)\n"
                + _kind + r"model: " + re.escape(first.group("id")) + r"(?:  # (?P<score>[0-9.]+))?\n"
                + _kind + r"vision: \S+\n"
                + r"(?:^" + _kind + r"(?:intelligence|context_length): [^\n]*\n)*)",
                pm.group("body"),
            )
            _score = first.group("score")
            _suffix = f"  # {_score}" if _score else ""
            if _donor and _donor.group("entry") in pm.group("body"):
                new_entry = _donor.group("entry")
                if _suffix and "  # " not in new_entry.splitlines()[1]:
                    _ls = new_entry.splitlines(keepends=True)
                    _ls[1] = _ls[1].rstrip("\n") + _suffix + "\n"
                    new_entry = "".join(_ls)
            else:
                new_entry = re.sub(
                    r"model: \S+(?:  # last: [^\n]*)?",
                    f"model: {first.group('id')}{_suffix}",
                    m.group("entry"), count=1)
            return text[:m.start("entry")] + new_entry + text[m.end("entry"):]
    raise AssertionError("terminator entry is not inside any profile block")


def _give_the_terminator_a_score(text):
    """Give the auto-router terminator an intelligence field it must not have."""
    m = _terminator_entry(text)
    return (text[:m.end("entry")] + "\n" + m.group("kind") + "intelligence: 25.0"
            + text[m.end("entry"):])


def _profile_indent(text, profile):
    """Top-level indentation of a profile block, derived from the live config."""
    m = re.search(rf"(?m)^(?P<ind>[ ]+){profile}:[ \t]*$", text)
    assert m, f"no {profile} profile block to anchor the mutation"
    return m.group("ind")


def _append_extra_profile(text):
    """Append an unroutable top-level profile at the real models indent."""
    ind = _profile_indent(text, "smart")
    child = ind + "  "
    sep = "" if text.endswith("\n") else "\n"
    return text + sep + (
        f"{ind}test:\n"
        f"{child}chain:\n"
        f"{child}  - provider: kilocode\n"
        f"{child}    model: kilo-auto/free\n"
        f"{child}    vision: true\n"
    )


def _empty_fast_chain(text):
    """Empty the fast chain while preserving the profile's own indentation."""
    m = re.search(
        r"(?ms)^(?P<ind>[ ]+)fast:[ \t]*\n +chain:[ \t]*\n.*?(?=^ +\w+:[ \t]*$|\Z)",
        text,
    )
    assert m, "no fast profile block to empty"
    ind = m.group("ind")
    return text[:m.start()] + f"{ind}fast:\n{ind}  chain: []\n" + text[m.end():]


# (label, mutation applied to config.yaml, expected substring in the output)
CHECK_RULE_CASES = [
    (
        "extra profile",
        _append_extra_profile,
        "rule5: models section is",
    ),
    (
        "empty chain",
        _empty_fast_chain,
        "chain is empty",
    ),
    (
        # Was pinned to `ollama/minimax-m3`, which left the chains on
        # 2026-10-04 (402, four times). Derived from the file now.
        "unknown provider",
        lambda t: _rename_a_provider_entry(t, "smart", "notaprovider"),
        "undefined provider",
    ),
    (
        "terminator replaced by a model",
        lambda t: _replace_terminator_with_a_model(t),
        "terminator is",
    ),
    (
        "terminator given a score",
        lambda t: _give_the_terminator_a_score(t),
        "the auto router is not a model",
    ),
    (
        "vision removed",
        lambda t: _remove_a_labeled_line(t, "vision"),
        "rule7/11",
    ),
    (
        "intelligence removed",
        lambda t: _remove_a_labeled_line(t, "intelligence"),
        "no numeric intelligence field",
    ),
    (
        "invented model id",
        lambda t: _invent_a_model_id(t),
        "is not in the fetched model list",
    ),
    (
        "content-safety id",
        lambda t: _give_a_banned_model_id(t),
        "permanently excluded id",
    ),
    (
        "large chain re-sorted",
        # Scoped to `large`, and a context change rather than a model swap: the
        # profile is sorted by (ctx desc, intelligence desc), so dropping the
        # head entry's window below the next one is what breaks the order while
        # keeping every entry above the floor. Derived from the live head pair
        # so the case keeps biting as the composition changes -- it used to pin
        # the thirteenth entry's exact id/window, and a regeneration dropped
        # that entry, at which point this case planted nothing.
        lambda t: _large_head_ctx_below_second(t),
        "not sorted by context_length",
    ),
    (
        "large entry below the context floor",
        lambda t: _large_head_ctx_below_floor(t),
        "below context_length",
    ),
    (
        "work entry below the intelligence floor",
        # The floor is read from the checker's PROFILE_RULES, not restated here,
        # so the case cannot drift from the rule it is supposed to break.
        lambda t: _score_below_floor(
            t, "work", _checker().PROFILE_RULES["work"]["min_intelligence"]),
        f"below intelligence {_checker().PROFILE_RULES['work']['min_intelligence']}",
    ),
    (
        "smart entry below the intelligence floor",
        lambda t: _score_below_floor(
            t, "smart", _checker().PROFILE_RULES["smart"]["min_intelligence"]),
        f"below intelligence {_checker().PROFILE_RULES['smart']['min_intelligence']}",
    ),
    (
        "work entry above the intelligence ceiling",
        # The cap is read from the checker's PROFILE_RULES, not restated here,
        # so the case cannot drift from the rule it is supposed to break.
        lambda t: _score_above_ceiling(
            t, "work", _checker().PROFILE_RULES["work"]["max_intelligence_inclusive"]),
        f"above the {_checker().PROFILE_RULES['work']['max_intelligence_inclusive']} ceiling",
    ),
    (
        "large entry above the intelligence ceiling",
        lambda t: _score_above_ceiling(
            t, "large", _checker().PROFILE_RULES["large"]["max_intelligence_inclusive"]),
        f"above the {_checker().PROFILE_RULES['large']['max_intelligence_inclusive']} ceiling",
    ),
]


# A model list derived from the config itself. The data-dependent rules (8 "not
# in the fetched model list", 7 vision, 11 value sync) need a list, and borrowing
# /tmp/free-models.json would make this suite depend on a machine that happens
# to have run the fetcher. Deriving one keeps every case self-contained AND
# gives a useful control: the unmutated config must be clean against it.
_JSON_PROVIDER = {
    "nvidia": "nvidia-nim", "nvidia2": "nvidia-nim", "nvidia3": "nvidia-nim",
    "commandcode": "commandcode", "commandcode2": "commandcode",
    "gemini": "google-ai-studio", "gemini2": "google-ai-studio",
    "gemini3": "google-ai-studio", "gemini4": "google-ai-studio",
    "gemini5": "google-ai-studio",
    "ollama": "ollama-cloud",
    "kilocode": "kilocode", "opencode": "opencode",
}


def _model_list_from_config(config_text, tmp_path):
    """One record per endpoint, carrying the config's own values.

    The auto routers are included with the verdict their comment claims, so the
    terminator's comment check stays quiet in the control case and fires only
    when a case plants something.
    """
    import yaml
    from datetime import UTC, datetime, timedelta

    now = (datetime.now(UTC) - timedelta(days=1)).isoformat().replace("+00:00", "Z")
    # Read the verdict from the terminator's comment ONLY. A whole-file search
    # for "probed live" also matches the header documentation, which marked the
    # router live while the chain comment said "not probed" and made the
    # control case fail against its own derived list (2026-11-07).
    verdict = bool(re.search(
        r"(?m)^\s+model: (?:kilo-auto/free|big-pickle)  # last:.*probed live",
        config_text,
    ))
    records, seen = [], set()
    for body in yaml.safe_load(config_text)["models"].values():
        for ep in body["chain"]:
            if ep["model"] in ("kilo-auto/free", "big-pickle"):
                rec = {
                    "id": ep["model"], "provider": _JSON_PROVIDER.get(ep["provider"], ep["provider"]),
                    "context_length": ep.get("context_length", 0),
                    "intelligence": None, "elo": None, "released": None,
                    "capabilities": {"vision": False}, "source": ep["provider"],
                    "raw": {}, "probe_only": True,
                }
                if verdict:
                    rec["verified"] = True
                    rec["auto_probe"] = {"verdict": "live", "status": 200,
                                         "detail": "derived", "checked_at": now}
                key = (ep["provider"], ep["model"])
                if key not in seen:
                    seen.add(key)
                    records.append(rec)
                continue
            key = (ep["provider"], ep["model"])
            if key in seen:
                continue
            seen.add(key)
            records.append({
                "id": ep["model"], "provider": _JSON_PROVIDER.get(ep["provider"], ep["provider"]),
                "context_length": ep.get("context_length", 0),
                "intelligence": ep.get("intelligence"), "elo": None,
                "released": None,
                "capabilities": {"vision": bool(ep.get("vision"))},
                "source": ep["provider"], "raw": {},
            })
    path = tmp_path / "derived-models.json"
    path.write_text(json.dumps(records))
    return path


def _check_cli(config_path, models_path=None):
    cmd = [sys.executable, str(REPO / "scripts" / "check-rules.py"),
           "--config", str(config_path)]
    if models_path:
        cmd += ["--models", str(models_path)]
    else:
        cmd += ["--models", "/nonexistent.json"]
    return subprocess.run(cmd, cwd=REPO, capture_output=True, text=True)


@pytest.mark.parametrize("label,mutate,expected", CHECK_RULE_CASES,
                         ids=[c[0] for c in CHECK_RULE_CASES])
def test_each_checker_rule_class_fails_the_cli(tmp_path, label, mutate, expected):
    """Every diagnostic class must be reachable, gating, and self-naming."""
    original = (REPO / "config.yaml").read_text()
    mutated = mutate(original)
    assert mutated != original, f"{label}: the planted violation changed nothing"
    path = tmp_path / "config.yaml"
    path.write_text(mutated)

    # The list is derived from the ORIGINAL config: that is the whole point of
    # the "invented model id" case — the data says one thing, the config
    # another. Deriving it from the mutated text would make every case vacuous.
    result = _check_cli(path, _model_list_from_config(original, tmp_path))
    assert result.returncode == 1, (
        f"{label}: check-rules exited {result.returncode} for a planted violation\n"
        f"{result.stdout}"
    )
    assert expected in result.stdout, (
        f"{label}: expected {expected!r} in the diagnostic, got:\n{result.stdout}"
    )


def _has_usable_probe_verdict(path):
    import json
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return False
    if not isinstance(data, list):
        return False
    for item in data:
        if not isinstance(item, dict):
            continue
        if item.get("id") not in ("kilo-auto/free", "big-pickle"):
            continue
        probe = item.get("auto_probe")
        verdict = ""
        if isinstance(probe, dict):
            verdict = str(probe.get("verdict") or "").lower()
        if item.get("verified") in ("live", "dead") or verdict in ("live", "dead"):
            return True
    return False


def test_checker_passes_the_real_config_through_its_own_cli(tmp_path):
    """And the same CLI is clean on the shipped file, so the cases above mean
    something: they are not passing because the check is a no-op.

    Checked twice: against a list derived from the config (self-contained, runs
    in CI) and against the real fetched list when this machine has one.
    """
    text = (REPO / "config.yaml").read_text()
    result = _check_cli(REPO / "config.yaml", _model_list_from_config(text, tmp_path))
    assert result.returncode == 0, result.stdout
    assert "OK: rules 3-14 hold" in result.stdout

    real = Path("/tmp/free-models.json")
    if real.exists() and _has_usable_probe_verdict(real):
        result = _check_cli(REPO / "config.yaml", real)
        assert result.returncode == 0, result.stdout
    # When the fetched list carries no live/dead verdict for an auto router
    # (a 429 rate-limited probe records `unknown`), config.yaml's recorded
    # "probed live" claim cannot be verified and check-rules is RIGHT to fail
    # it. That is a fact about the free-tier window, not about the config, so
    # the real-list half is skipped exactly as the self-contained half would be
    # without a list.


# --------------------------------------------------------------------------
# scripts/run-config-tests.py — the entry point that refuses to pass on a
# suite that failed to collect.
#
# The shell layer here rewrites `python3 -m pytest` output into a one-line
# summary, and a file that raised during COLLECTION came back as
# "Pytest: No tests collected" with exit status 0. A test file that never runs,
# reported as a file with no tests, is the silent-green failure class. The
# runner uses pytest's in-process API (which nothing rewrites) and asserts a
# collection floor, so the question is whether that actually holds.
# --------------------------------------------------------------------------


def _run_runner(suites, min_tests="1"):
    return subprocess.run(
        [sys.executable, str(REPO / "scripts" / "run-config-tests.py"),
         "--suites", ",".join(str(s) for s in suites), "--min-tests", min_tests],
        cwd=REPO, capture_output=True, text=True,
    )


def test_runner_passes_the_real_suites():
    result = _run_runner(mc.SUITES, min_tests="40")
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    assert "passed" in result.stdout
    assert "No tests collected" not in result.stdout


def test_runner_fails_loudly_on_a_suite_that_does_not_collect(tmp_path):
    """The regression: a collection error must be a failure with the real reason.

    The original incident was a dataclass defined in an importlib-loaded module
    that was never registered in sys.modules; pytest's introspection raised
    while collecting it, and the shell summary reported "No tests collected"
    with exit 0. That exact shape depends on CPython's dataclass internals
    (it no longer reproduces on 3.14), so this uses a collection error that is
    guaranteed on every version — an import that fails at module scope. Either
    way the file never runs, and that is the failure class under test.
    """
    broken = tmp_path / "broken_suite.py"
    broken.write_text(
        "import a_module_that_does_not_exist_airouter\n\n"
        "def test_never_runs():\n    assert True\n"
    )
    result = _run_runner([broken])
    assert result.returncode != 0, result.stdout
    combined = result.stdout + result.stderr
    assert "expected at least" in combined, combined[-2000:]
    # The real reason, not a summary line: the summary is what hid it.
    assert "ERROR collecting" in combined, combined[-2000:]
    assert "No tests collected" not in combined


def test_runner_reports_a_missing_suite_instead_of_running_nothing(tmp_path):
    result = _run_runner([tmp_path / "does_not_exist.py"])
    assert result.returncode == 1
    assert "not found" in result.stdout + result.stderr

def test_the_count_verdict_is_what_gates_not_the_output(tmp_path, capsys):
    """planted == caught is an assertion, not a line a human reads.

    With `run_suite` forced to report success, every planted defect is a MISSED
    and the run must exit 1. If the exit code depended on a human reading the
    table, this is where it would pass.
    """
    path = _sandbox(tmp_path)
    restore = _with_mutations([
        mc.Mutation("undetectable one", path, "AUTO_PROBE_MAX_AGE_DAYS = 7",
                    "AUTO_PROBE_MAX_AGE_DAYS = 9", "not observable"),
        mc.Mutation("undetectable two", path, "import argparse", "import argparse  # x",
                    "not observable"),
    ])
    original_run_suite = mc.run_suite
    mc.run_suite = lambda **kw: type("R", (), {"returncode": 0, "stdout": ""})()
    try:
        code = mc.main([])
    finally:
        mc.run_suite = original_run_suite
        restore()
    assert code == 1
    out = capsys.readouterr().out
    assert "planted=2 caught=0 missed=2" in out, out[-500:]
    assert "mutation-check OK" not in out


@pytest.mark.parametrize("mutation_name", [
    "abbreviations re-enabled",                 # long, multi-line replacement
    "probe record dedupe removed",              # short: `by_id = {}`
])
def test_preflight_reports_a_tree_left_dirty_by_a_killed_sweep(mutation_name):
    """A `finally` cannot cover SIGKILL, so the next run must notice.

    Not hypothetical: a baseline run killed by its timeout left
    `allow_abbrev=True` in the tree, and the next sweep failed with the deeply
    confusing "anchor not found" two mutations later. Preflight now says what
    actually happened, names the file, and says what to do about it.

    Both a long replacement and a short one are covered: the evidence is that
    the mutated text is present UNIQUELY, not that it is long.
    """
    entry = next(m for m in mc.MUTATIONS if m.name == mutation_name)
    path = REPO / entry.path
    original = path.read_text()
    try:
        assert entry.old in original
        path.write_text(original.replace(entry.old, entry.new, 1))
        problems = mc.preflight()
    finally:
        path.write_text(original)
    hit = [p for p in problems if "killed mid-mutation" in p]
    assert hit, problems
    assert entry.path in hit[0] and mutation_name in hit[0], hit[0]
    assert mc.preflight() == []


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))
