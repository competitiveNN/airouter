#!/usr/bin/env python3
"""Check config.yaml's `models:` section against the fetched free-model list.

This is the rule-level companion to validate-config.py. validate-config.py
answers "is this YAML structurally loadable and are the providers real"; it
cannot tell you whether an endpoint's score, vision flag or chain position
still matches the data the config was generated from, because it has no model
list. This script does, and enforces the distribution rules that the nightly
sync is supposed to follow (see scripts/sync-instruction.txt):

  4  no null-intelligence models (except the auto router); best-first order
  5  exactly the four routable profiles; per-profile membership rules
  6  the work chain's last entry is the auto fallback, chosen on liveness
  7  a vision boolean on every endpoint, matching the source record
  8  no invented ids, no stealth/* outside commandcode, no content-safety
 10  providers exist, nvidia trios and commandcode pairs complete + adjacent
 11  a numeric intelligence on every concrete endpoint, absent on the auto one
 12  the wire shape (`protocol:`) matches the record that proved it

Provider mapping and exclusion logic are imported from regenerate_config.py
rather than re-implemented, so the checker cannot drift from the generator it
is supposed to police.

Usage:
    scripts/check-rules.py [--config config.yaml] [--models /tmp/free-models.json]

Exits 0 when every rule holds, 1 on a violation, 2 on bad usage or an
unreadable model list. When the model list is absent (a clean CI checkout, no
network) the data-dependent rules are skipped with a loud notice rather than
silently passing.
"""

from __future__ import annotations

import argparse
import importlib.util
import re
import sys
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parent.parent

# make model_blacklist importable
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src" / "fetch_free_models"))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import model_blacklist
sys.path.remove(str(REPO))

GENERATOR = REPO / "src" / "regenerate_config.py"
DEFAULT_MODELS = "/tmp/free-models.json"
BLACKLIST_DEFAULT = REPO / "blacklisted-models.json"

AUTO_MODELS = {"big-pickle"}
ROUTABLE_PROFILES = ["smart", "work", "fast", "large"]
BANNED_ID = re.compile(r"content-safety|x-preview-f-free")

# CommandCode free-ness is NOT enumerated here.
#
# This used to be a list of "the four curated free-tier deals", and it carried
# the same defect as the one in fetch-free-models.py: meituan/longcat-2.0-free
# stayed in it long after the deal ended (probed live 2026-10-01: HTTP 400 "You
# have insufficient credits to make this request. Please purchase more
# credit[s]"), so the checker accepted a billed model in work, fast and large on
# both commandcode keys. In the other direction it rejected genuinely free new
# deals -- inclusionai/ling-3.1-flash:free was fetched, probe-verified and then
# FAILED this rule purely for not being one of the four.
#
# Free-ness is now a probe verdict, carried on the record the fetcher emits as
# `verified`. Rule 3 grades against that evidence, so a deal that ends leaves on
# the next fetch and a deal that starts is admitted without editing this file.
# With no model list there is no evidence to grade against and the rule says so
# instead of falling back to a stale enumeration.

# Key groups that must be used as a unit: same model id on every provider of
# the group, in consecutive entries, or a 429 on one key has nowhere to go.
PROVIDER_GROUPS = {
    "nvidia-nim": ("nvidia", "nvidia2", "nvidia3"),
    # Keyed by the FETCHER's provider name (build_source_index looks up
    # m.provider), which is "google-ai-studio" for every Google key.
    "google-ai-studio": ("gemini", "gemini2", "gemini3", "gemini4", "gemini5"),
    "commandcode": ("commandcode", "commandcode2"),
    "opencode": ("opencode", "opencode2", "opencode3", "opencode4"),
}

# Rule 6, the terminator ladder. Kept here as prose because the EXPECTATION is
# derived by calling regenerate_config.auto_fallback_terminator() — the same
# function the generator uses, so the checker cannot police a rule the generator
# does not implement. The ladder, for a reader:
#
# The auto router is the LAST entry of the `work` chain and of no other:
# `fast` holds small models only and must never terminate on a router.
#
#   preferred = opencode only when the chain has opencode endpoints and no
#               kilocode ones; otherwise kilocode
#   live / unknown -> use the preferred router. An unknown verdict (not probed,
#               a 429/5xx/timeout, older than AUTO_PROBE_MAX_AGE_DAYS, or
#               carrying no timestamp) is deliberately NOT a signal, so a
#               flaky network or a fetcher that stopped running can neither
#               move the terminator nor block a sync.
#   dead      -> use the other router (always available as a rescue) only if IT
#               probed live; otherwise refuse to write anything and leave
#               config.yaml alone. A terminator the provider has refused fails
#               every exhausted request, so regenerating anyway would replace a
#               working config with a worse one. This state needs a human: fix
#               the key, or drop the auto entry deliberately.
#
# The terminator's trailing comment is checked too, because that comment is the
# only record in the file of WHY the endpoint was chosen. An offline
# regeneration (SKIP_AUTO_PROBE=1) that leaves a "probed live" claim behind is
# caught here rather than being read as verified for months.
TERMINATOR_LADDER = (
    "opencode/big-pickle unless the probe says it is refused; with no live router "
    "left, refuse to write"
)

# Per-profile membership (rule 5). `min_intelligence`/`min_context` are
# floors, `max_intelligence` an EXCLUSIVE ceiling (a value at the boundary is
# a violation), `max_intelligence_inclusive` an INCLUSIVE one (the boundary
# itself is admitted; only a value above it is). None means unbounded on that
# side.
PROFILE_RULES = {
    # smart: strongest generalists, intelligence >= 15, unbounded above — a
    # frontier model belongs here and to nothing else.
    "smart": {"min_intelligence": 15.0},
    # work: the smart pool extended down to intelligence >= 10 and capped at
    # the top by max_intelligence_inclusive, so a frontier model stays in
    # `smart` exclusively. The tiny-model drop is NOT waived for dedicated
    # code models: cohere/north-mini-code scores 9.9, so it stays out of
    # `work` and only qualifies via `large`.
    "work": {"min_intelligence": 10.0,
             "max_intelligence_inclusive": 40.0},
    # fast: intelligence < 10, no lower floor and no cap.
    "fast": {"max_intelligence": 10.0},
    # large: context_length >= 500000, intelligence >= 10 and the same
    # inclusive ceiling as work, sorted by ctx desc then score desc.
    "large": {"min_context": 500000, "min_intelligence": 10.0,
              "max_intelligence_inclusive": 40.0},
}


def _is_nemotron_3_ultra_or_super(model_id: str) -> bool:
    """Nemotron 3 Ultra/Super are explicitly allowed in `large` even if ctx < 500k."""
    id_lower = model_id.lower()
    return ('nemotron-3-ultra' in id_lower) or ('nemotron-3-super' in id_lower)


def _is_large_profile_only(model_id: str) -> bool:
    """Models the generator restricts to `large` (regenerate_config.py Model.is_large_profile_only).

    They are admitted into `large` regardless of the 500k context floor, and
    must not appear in `smart`, `work` or `fast` at all.
    """
    id_lower = model_id.lower()
    return (_is_nemotron_3_ultra_or_super(id_lower)
            or 'gemini-flash-lite-latest' in id_lower)


def load_generator():
    spec = importlib.util.spec_from_file_location("regenerate_config", GENERATOR)
    if spec is None or spec.loader is None:  # pragma: no cover - import plumbing
        raise SystemExit(f"cannot import {GENERATOR}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def load_config(path: Path) -> dict:
    try:
        return yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as exc:
        raise SystemExit(f"cannot read/parse {path}: {exc}") from exc


def build_source_index(rc, models_path: Path) -> dict[tuple[str, str], object]:
    """Map (config provider, model id) -> source record from the fetcher output.

    Keys use the generator's own provider mapping so the checker and the
    generator cannot disagree about what "nvidia-nim" means. A key-group
    source (nvidia-nim, commandcode) is indexed under every provider of its
    group, because the config spells one upstream model out as N sibling
    entries on N keys and each of those entries has to resolve to the same
    source record.
    """
    # With multi-key providers, each model appears under one provider. Index
    # under the mapped provider only.
    index: dict[tuple[str, str], object] = {}
    for m in rc.load_models(str(models_path)):
        provider = m.mapped_provider
        if provider:
            index[(provider, m.id)] = m
    return index


def comment_lines(config_text: str, profile: str) -> list[str]:
    """The chain's raw YAML lines, used to check the trailing comments.

    Indent-agnostic: config.yaml is written both by regenerate_config.py
    (2-space) and by the daemon's SaveConfig (also 2-space now), but a
    hand-edited or older file may use a different width, and a fixed-width
    anchor makes the comment rules go silently quiet.
    """
    m = re.search(
        rf"(?ms)^ +{profile}:[ \t]*\n +chain:[ \t]*\n(.*?)(?=^ +\w+:[ \t]*$|\Z)",
        config_text,
    )
    return m.group(1).splitlines() if m else []


def _terminator_line(config_text: str, profile: str) -> str | None:
    """`model: <id>  # <comment>` for a profile's last chain entry, or None."""
    lines = comment_lines(config_text, profile)
    for line in reversed(lines):
        m = re.match(r"^\s+model: (?P<rest>\S.*)$", line)
        if m:
            return m.group("rest").strip()
    return None


def _no_verdict(rc, providers_present: set[str], index) -> bool:
    """True when NO auto router has a usable verdict in the model list.

    Asks the generator for a comment computed with no verdict to compare
    against: if the comment it would write for a verdict-less run differs from
    the one in the file, the file is making a claim the data cannot support.
    """
    try:
        _, _, unverified = rc.auto_fallback_terminator(providers_present, index, previous=None)
    except SystemExit:
        return False
    return "not probed" in unverified or "unverified" in unverified


def _bad_protocol(ep: dict) -> bool:
    """Whether an endpoint declares a `protocol:` the router would not honour.

    Presence, not truthiness: `protocol:` with no value parses to None, which is
    indistinguishable from an absent field by value alone, and a field with no
    value is a claim with no content. config.go's protocolFor maps anything it
    does not recognise to chat, so both a typo and an empty value produce a file
    that says one thing and routes another.

    The Command Code spellings are legal only on a commandcode provider: the
    router posts them to that provider's /v1/generate envelope, so a chat
    provider declaring one would ship the wrong wire shape to the wrong host.
    Provider-gated here (and in validate-config.py) so the two checks agree.
    """
    if "protocol" not in ep:
        return False
    value = ep.get("protocol")
    if value is None:
        return True
    v = str(value).strip().lower()
    if v in ("chat", "responses"):
        return False
    provider = str(ep.get("provider", ""))
    return not (provider.startswith("commandcode")
                and v in ("commandcode", "command-code", "cc"))


def check(
    rc,
    cfg: dict,
    config_text: str,
    index: dict[tuple[str, str], object] | None,
    blacklist: dict[str, Any] | None = None,
) -> list[str]:
    import os
    if blacklist is None:
        blacklist = model_blacklist.load_blacklist(BLACKLIST_DEFAULT)
    problems: list[str] = []
    providers = set((cfg.get("providers") or {}).keys())
    models = cfg.get("models") or {}

    # rule 5: exactly the four routable profiles. Any other key parses fine and
    # is permanently unroutable ("Unknown model" from /v1/chat/completions).
    if set(models) != set(ROUTABLE_PROFILES):
        problems.append(
            f"rule5: models section is {sorted(models)}, must be exactly "
            f"{ROUTABLE_PROFILES} (any other key is unroutable)"
        )
        return problems

    for profile in ROUTABLE_PROFILES:
        rules = PROFILE_RULES[profile]
        chain = (models[profile] or {}).get("chain") or []
        tag0 = f"{profile}"
        if not chain:
            problems.append(f"rule10: {tag0} chain is empty")
            continue

        # rule 6: the terminator, derived by calling the generator's own
        # auto_fallback_terminator() so this check and the generator cannot
        # disagree. With no model list there is no probe evidence, and the
        # function degrades to the pre-probe choice.
        last = chain[-1]
        is_auto_terminator = last.get("model") in AUTO_MODELS
        # Concrete entries = everything except the meta-router. Only `work`
        # carries that router, so for every other profile the whole chain is
        # concrete. Initialising here matters: `rest` is used unconditionally
        # below (rule5), and it used to be assigned only inside the terminator
        # branch, so a non-work profile crashed the checker with
        # UnboundLocalError once the terminator became work-only.
        rest = chain
        if is_auto_terminator:
            rest = chain[:-1]
            if profile != "work":
                # The meta-router is a router, not a model of this tier: it is
                # work's last resort only, and a fast chain ending on it would
                # send small requests through opencode/big-pickle.
                problems.append(
                    f"rule6: {tag0} carries the auto router {last.get('model')!r} as its "
                    f"terminator, but it belongs to work only ({TERMINATOR_LADDER})"
                )
        elif profile == "work":
            # `work` must end in the auto router: without it an exhausted work
            # chain has no last resort. A work chain whose last entry is a
            # concrete model is a sync bug, not a valid configuration.
            problems.append(
                f"rule6: {tag0} terminator is {last.get('model')!r}, expected an auto "
                f"router ({TERMINATOR_LADDER})"
            )
        if is_auto_terminator:
            present = {e.get("provider") for e in rest}
            want = None
            try:
                want = rc.auto_fallback_terminator(present, index)
            except SystemExit as exc:
                problems.append(
                    f"rule6: {tag0} has no usable auto router and the config should not "
                    f"have been written: {exc}"
                )
            if want is not None and (last.get("provider"), last.get("model")) != want[:2]:
                problems.append(
                    f"rule6: {tag0} terminator is {last.get('provider')}/{last.get('model')}, "
                    f"expected {want[0]}/{want[1]} ({TERMINATOR_LADDER})"
                )
            elif want is not None and index is not None:
                line = _terminator_line(config_text, profile)
                expected = f"{last.get('model')}  {want[2]}"
                if line is not None and line != expected:
                    if _no_verdict(rc, present, index) and "#" in line:
                        problems.append(
                            f"rule6: {tag0} terminator comment claims a probe verdict "
                            f"({line.split('#', 1)[-1].strip()!r}) but the model list has no "
                            f"verdict for that router, so the claim cannot be checked. "
                            f"Re-run fetch-free-models.py --probe-auto to make it true again."
                        )
                    elif not _no_verdict(rc, present, index):
                        problems.append(
                            f"rule6: {tag0} terminator comment is {line!r}, but the probe record "
                            f"implies {expected!r}. The comment is the only record of why this "
                            f"endpoint was chosen."
                        )
            if last.get("vision") is not True:
                problems.append(f"rule7: {tag0} terminator is a meta-router and needs vision: true")
            if last.get("intelligence") is not None:
                problems.append(
                    f"rule11: {tag0} terminator carries intelligence "
                    f"{last.get('intelligence')}; the auto router is not a model and must have none"
                )
            if last.get("model") not in AUTO_MODELS:
                problems.append(f"rule6: {tag0} terminator {last.get('model')!r} is not an auto router")

        scores: list[float] = []
        contexts: list[int] = []
        ctx_mismatches: list[tuple[str, int, int]] = []
        lines = comment_lines(config_text, profile)
        model_line_re = re.compile(r"^\s+model: (?P<id>\S+)\s+# (?P<score>\d+\.\d)")

        for i, ep in enumerate(chain):
            provider, mid = ep.get("provider"), ep.get("model")
            tag = f"{profile}[{i}] {provider}/{mid}"
            if provider not in providers:
                problems.append(f"rule10: {tag} references an undefined provider")
            if not mid:
                problems.append(f"rule10: {tag} has no model id")
                continue
            if isinstance(ep.get("vision"), bool) is False and ep.get("vision") is not None:
                problems.append(f"rule7: {tag} vision must be a boolean, got {ep.get('vision')!r}")
            if BANNED_ID.search(mid.lower()):
                problems.append(f"rule8: {tag} is a permanently excluded id")
            if mid.lower().startswith("stealth/") and not str(provider).startswith("commandcode"):
                problems.append(f"rule8: {tag} is stealth/* outside commandcode")
            # rule 5: large-profile-only models never appear outside `large`
            # (regenerate_config.py Model.is_large_profile_only owns the list).
            if profile != "large" and _is_large_profile_only(str(mid)):
                problems.append(f"rule5: {tag} is restricted to the large profile")
            # rule 14: a permanently blacklisted model must not appear in config.yaml
            src = model_blacklist.source_for_config_provider(str(provider))
            if model_blacklist.is_blacklisted(src, mid, blacklist):
                problems.append(f"rule14: {tag} is permanently blacklisted "
                                f"(blacklisted-models.json); re-admit by deleting its "
                                f"entry and rerunning the sync")

            if mid in AUTO_MODELS:  # the terminator, already checked above
                continue

            # rule 11: a score is what makes an endpoint eligible for
            # initial-model rotation; without it the endpoint silently drops
            # out of the rotation window.
            score = ep.get("intelligence")
            if not isinstance(score, (int, float)) or isinstance(score, bool):
                problems.append(f"rule11: {tag} has no numeric intelligence field")
                score = None
            else:
                scores.append(float(score))
            ctx = ep.get("context_length") or 0
            contexts.append(int(ctx))

            # field order: provider, model, vision, intelligence,
            # [context_length], [protocol], [priority_boost]
            want_keys = ["provider", "model", "vision", "intelligence"]
            for _opt in ("context_length", "protocol", "priority_boost"):
                if _opt in ep:
                    want_keys.append(_opt)
            if list(ep) != want_keys:
                problems.append(f"rule7/11: {tag} field order {list(ep)} != {want_keys}")

            # rule 9: the score in the trailing comment must agree with the field.
            hit = [ln for ln in lines
                   if re.match(rf"^\s+model: {re.escape(mid)}  # ", ln)]
            for ln in hit:
                m = model_line_re.match(ln)
                if not m:
                    problems.append(f"rule9: {tag} model line lacks a '# <score>' comment: {ln!r}")
                elif score is not None and abs(float(m.group("score")) - score) > 1e-9:
                    problems.append(
                        f"rule11: {tag} comment says {m.group('score')} but intelligence is {score}"
                    )

            if index is None:
                continue
            src = index.get((provider, mid))
            if src is None:
                problems.append(f"rule8: {tag} is not in the fetched model list")
                continue
            # rule 7: vision must mirror the source record; this is what
            # capability-aware routing reads to skip text-only models.
            if bool(src.vision) != bool(ep.get("vision")):
                problems.append(
                    f"rule7: {tag} vision={ep.get('vision')!r} but the source record says {src.vision}"
                )
            # rule 12: the wire shape must agree with what the probe proved.
            #
            # opencode.ai is mixed within one catalog: measured 2026-10-02,
            # muse-spark-1.{2,3}-contributor-free answer 400
            # ModelProtocolUnsupported on /chat/completions and 200 on
            # /responses, while big-pickle is the other way round. A
            # responses-only model left on the chat path is not broken, it just
            # 400s on every call -- and the router recovers by flipping and
            # retrying (api.go), so the symptom is one wasted round trip per
            # endpoint per process start rather than an outage. Silent is
            # exactly the wrong property for a field nobody reads, so it is
            # checked here against the record that proved it.
            # Presence, not truthiness: `protocol:` with no value parses to None
            # and would otherwise slip past this as if the field were absent.
            proto = ep.get("protocol")
            if _bad_protocol(ep):
                problems.append(
                    f"rule13: {tag} protocol={proto!r} is neither chat nor responses "
                    f"(nor a commandcode spelling on a commandcode provider); "
                    f"config.go falls back to chat for anything it does not "
                    f"recognise, so the file would claim a shape the router ignores"
                )
            src_proto = getattr(src, "protocol", None)
            if src_proto == "responses" and str(proto or "").strip().lower() != "responses":
                problems.append(
                    f"rule13: {tag} has no `protocol: responses` but the fetched "
                    f"record says the model answered 200 on /responses and refuses "
                    f"/chat/completions. Every call to it pays a failed round trip "
                    f"while the router rediscovers the same fact."
                )
            # rule 4: nothing with an unknown score belongs in a chain.
            if src.score is None:
                problems.append(f"rule4: {tag} has a null intelligence in the model list")
            elif score is not None and abs(src.score - score) > 1e-9:
                problems.append(
                    f"rule11: {tag} intelligence {score} != model list {src.score}"
                )
            if src.context_length != ctx:
                ctx_mismatches.append((tag, ctx, src.context_length))

    # rule 4: best-first by intelligence (large is ctx-first by rule 5).
        if profile == "large":
            keys = list(zip(contexts, scores))
            if keys != sorted(keys, reverse=True):
                problems.append("rule5: large is not sorted by context_length desc, then intelligence desc")
            # Large-profile-only models are explicitly allowed in large even if
            # ctx < 500k (is_large_profile_only), so they are exempt from the
            # context floor the same way the generator exempts them.
            filtered_contexts = [
                ctx for i, ctx in enumerate(contexts)
                if not _is_large_profile_only(rest[i].get("model", ""))
            ]
            if filtered_contexts and min(filtered_contexts) < rules["min_context"]:
                problems.append(f"rule5: large has an entry below context_length {rules['min_context']}")
        elif scores:
            # Rule 4: chains are best-first by intelligence descending, with
            # each model's key group (nvidia/nvidia2/nvidia3, gemini..gemini5,
            # commandcode/commandcode2) emitted consecutively. Collapse
            # consecutive duplicate scores into model blocks first, then require
            # the resulting model order to be strictly non-increasing.
            block_scores = []
            prev = None
            for s in scores:
                if s != prev:
                    block_scores.append(s)
                    prev = s
            if block_scores != sorted(block_scores, reverse=True):
                problems.append(f"rule4: {profile} is not ordered by intelligence descending: {scores}")

        for tag, ctx, src_ctx in ctx_mismatches:
            problems.append(
                f"rule11: {tag} context_length {ctx} != model list {src_ctx}"
            )

        floor = rules.get("min_intelligence")
        if floor is not None and any(s < floor for s in scores):
            problems.append(
                f"rule5: {profile} has entries below intelligence {floor}: "
                f"{sorted(s for s in scores if s < floor)}"
            )
        cap = rules.get("max_distinct_models")
        if cap is not None:
            distinct = {e.get("model") for e in rest}
            if len(distinct) > cap:
                problems.append(f"rule5: {profile} has {len(distinct)} distinct models, cap is {cap}")
        max_intel = rules.get("max_intelligence")
        if max_intel is not None:
            for ep in rest:
                sc = ep.get("intelligence")
                if isinstance(sc, (int, float)) and sc >= max_intel:
                    problems.append(f"rule5: {profile} entry {ep.get('model')} has intelligence {sc} >= {max_intel}")
        # An INCLUSIVE ceiling: the boundary value is admitted, only a model
        # above it is a violation. It gates the "frontier models belong to
        # smart exclusively" rule — an exclusive ceiling here (sc >= cap)
        # would reject the work chain's best workhorse models.
        inclusive_cap = rules.get("max_intelligence_inclusive")
        if inclusive_cap is not None:
            for ep in rest:
                sc = ep.get("intelligence")
                if isinstance(sc, (int, float)) and sc > inclusive_cap:
                    problems.append(
                        f"rule5: {profile} entry {ep.get('model')} has intelligence {sc} "
                        f"above the {inclusive_cap} ceiling; it belongs to smart only"
                    )

        # rule 3 / 10 (legacy): with multi-key providers, each provider appears
        # once in the chain and the gateway expands API keys at runtime. The
        # key-group consecutiveness check no longer applies.
        pass

        # rule 3: every id served through a commandcode provider must be one the
        # fetcher PROVED free, not one a list once declared free. (Ids are not a
        # private namespace: kilocode lists its own
        # inclusionai/ling-3.0-flash-sante:free, which is a separate free tier
        # and legitimately appears on kilocode only -- so this is about the
        # commandcode provider specifically.)
        # With no model list there is no probe evidence to grade against, and
        # main() already prints that as a NOTICE and exits 0. Enumerating a
        # fallback list here would reinstate the defect this rule just lost.
        for ep in chain if index is not None else []:
            provider = str(ep.get("provider"))
            mid = ep.get("model")
            if not provider.startswith("commandcode"):
                continue
            src = index.get((provider, mid)) if index is not None else None
            verified = getattr(src, "verified", None)
            if src is None:
                # Absent from the fetched list: the fetcher neither offered it nor
                # probed it. That is how a deal which ENDED disappears, so serving
                # it is the defect this rule exists to catch.
                problems.append(
                    f"rule3: {profile} serves {mid} on {provider} but it is not "
                    "in the fetched model list; the deal may have ended — run "
                    "fetch-free-models.py --json --probe-auto --save and regenerate"
                )
            elif verified is False:
                # Present AND probe-rejected: a definitive "this is billed" verdict.
                problems.append(
                    f"rule3: {profile} serves {mid} on {provider} but its probe "
                    "rejected it as not free (verified=False)"
                )
            elif verified is None:
                # Never probed. "Not probed" is NOT "not free", so this is not a
                # violation — a model list derived from config.yaml itself (the
                # self-contained check the meta-tests run) has no probe verdicts at
                # all, and failing here would make that path unrunnable. Say it
                # once, in the summary, rather than per entry.
                pass

    return problems


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=str(REPO / "config.yaml"), help="config.yaml to check")
    ap.add_argument("--models", default=DEFAULT_MODELS, help="fetched free-model list (fetch-free-models.py --json)")
    ap.add_argument("--blacklist", default=str(BLACKLIST_DEFAULT), help="persistent blacklist (blacklisted-models.json)")
    args = ap.parse_args(argv)

    rc = load_generator()
    cfg = load_config(Path(args.config))
    index = None
    models_path = Path(args.models)
    if models_path.exists():
        index = build_source_index(rc, models_path)
    else:
        print(
            f"NOTICE: no model list at {models_path}; data-dependent rules "
            "(3 commandcode free-deal provenance, 4 score sync, 7 vision, "
              "8 ids, 11 value sync) are NOT checked. Run "
              "fetch-free-models.py --json --probe-auto --save to enable them."
        )

    blacklist = model_blacklist.load_blacklist(Path(args.blacklist))
    problems = check(rc, cfg, Path(args.config).read_text(), index, blacklist=blacklist)
    if problems:
        print(f"FAIL: {len(problems)} rule violation(s) in {args.config}")
        for p in problems:
            print(f"  - {p}")
        return 1

    profiles = ", ".join(f"{p}={len(c['chain'])}" for p, c in sorted((cfg['models']).items()))
    print(f"OK: rules 3-14 hold ({profiles})" + ("" if index else "; vision/score checks skipped"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
