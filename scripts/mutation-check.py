#!/usr/bin/env python3
"""Mutation-test the config-sync chain: plant a defect, prove the suite fails.

WHY THIS IS A COMMITTED SCRIPT AND NOT A HEREDOC

This harness was run by hand, from a throwaway shell block, four times while
the auto-fallback probe was built. It reported green while the tree was not in
the state it claimed, twice, for two different reasons:

  1. A mutation whose `old` anchor no longer matched edited nothing. The suite
     passed, the sweep printed MISSED, and "MISSED" was read as "the tests
     cannot catch this" when the truth was "there was no defect". The same
     trick works in reverse: a mutation that matches but is semantically
     equivalent (deleting a redundant `status == 429` branch) also prints
     MISSED, and chasing it means testing implementation instead of contract.
  2. A test added by an edit call a moment earlier was silently dropped by a
     later scripted rewrite of the same file. The sweep then reported MISSED
     for a defect the suite would have caught had the test still existed.

Both are the same failure: a hand-run check whose own correctness is never
checked. So this script:

  - REFUSES a mutation whose anchor is missing or whose patch changes no
    bytes (`assert-mutation-applied`);
  - records the test count per file before and after, and refuses a run where a
    file LOST tests — the dropped-test guard;
  - counts planted vs caught and exits non-zero on any MISSED, so a sweep can
    never be reported green by eyeballing stdout;
  - restores every file in a `finally` and verifies restoration byte-for-byte.

`--preflight` verifies only the anchors and the test inventory (no execution,
no edits), which is what the pytest meta-test runs, so a rotten harness fails
in CI as "anchor missing" rather than as a silently useless sweep.

Every mutation here is a defect that has actually shipped or that was actually
introduced and caught during the probe work. If a mutation becomes impossible
to express (the code is restructured, or the defect is fixed structurally so
the line no longer exists), DELETE the entry — do not leave it to rot. The
preflight will tell you, by name.

WHAT IS DELIBERATELY NOT HERE: the gate's shell stages

scripts/gate.sh runs a live routing check (scripts/opencode-routing-check.sh)
that stands the real gateway up against OpenCode. Its guards are NOT in the
MUTATIONS table, and that is a decision rather than an oversight:

  - every mutation in this sweep edits a file in the config-sync chain and is
    detected by the three Python suites in SUITES below. The routing check is a
    bash script whose correctness is a property of the running gateway, not of
    any suite's assertions, so a mutation against it has nothing here to fail.
  - detecting a neutered routing check needs a live daemon per mutation, plus
    the provider credential. This sweep must stay runnable on a keyless machine
    and in CI, or it stops being run at all.

The instrument for that is scripts/opencode-routing-selftest.sh, which is
hermetic (loopback + a dummy key + scripts/fake-opencode-upstream.py) and
plants the neutering itself, then requires the check to notice. It runs as a
gate stage, so a neutered live check is caught without a key. If you add a
mutation for a check that has no hermetic instrument, build the instrument
first; do not add a network-dependent row to this table.

THE ROUTING HARNESS'S OWN MUTATIONS, and where to find them

Because of the above they are not rows here, but they exist and are proven:

  * neutered routing assertion -- `print(oc, len(s) - oc)` becomes
    `print(len(s), 0)`, so every session reads as correctly routed. The
    selftest requires the wrong-model run to then pass, i.e. that the check
    above it has teeth.
  * neutered usability predicate -- `if [[ -z "$unusable" ]]; then` becomes
    `if true; then`, so an HTTP 200 counts as usable and the retry is never
    taken. The selftest requires the empty-content recovery case to break.
  * neutered routing-harness attribution -- covered by the fake upstream's
    `403 FreeTierError` when the headers are absent.

Look in scripts/opencode-routing-selftest.sh, not here, when changing that
harness: adding one of these as a MUTATION row would make the sweep depend on
a daemon and a gateway binary, which is exactly what it must not do.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SRC = REPO / 'src'

# A suite run that takes longer than this is a hang, not a slow pass. Every
# failure seen while building this was a timeout, and the default gate budget is
# short enough that a wedged run would otherwise hold the gate open.
PER_MUTATION_TIMEOUT = 300

# What a full sweep is expected to cost, recorded so a regression is
# attributable: if a run suddenly takes three times as long, the question is
# "which mutation got slow", and this number is the baseline that says
# something changed at all.
SWEEP_BASELINE_SECONDS = 90
# The suites this harness grades. They must NOT include
# scripts/test_mutation_check.py: that file runs the harness, so grading it here
# would mean the harness runs a suite that runs the harness, until the timeout
# kills it. The meta-tests grade the harness from the outside instead.
SUITES = [
    "scripts/test_regenerate_config.py",
    "scripts/test_fetch_free_models.py",
    # Go-side E2E tests for the failover/hardening paths. These are graded by
    # the mutation harness as a Go suite, so they are counted by the dropped-test
    # guard and run inside the sweep via scripts/run-config-tests.py.
    "scripts/test_go_failover.py",
]

# Counted by the dropped-test guard even though not run: if the meta-tests are
# lost in a scripted rewrite, that is exactly the class of accident this harness
# exists to catch, so it must be watched.
INVENTORY_ONLY = [
    "scripts/test_mutation_check.py",
    # Gate-integrity regression tests: the stage-accounting guard and the
    # shell-lint untracked NOTICE sweep. Both live in scripts/gate.sh and
    # scripts/shell-lint.sh rather than in the config-sync chain, so they are
    # graded by the gate (here) and counted by the dropped-test guard in
    # mutation-check.py, but not run inside its sweep.
    "scripts/test_gate_invariants.py",
    # Service-discovery tests for scripts/ask-opencode.py's `service` target:
    # counted by the dropped-test guard and run via scripts/run-config-tests.py.
    "scripts/test_ask_opencode.py",
    # Multi-domain benchmark framework (code + prose) scoring/formatting/CLI.
    "scripts/test_domain_benchmark.py",
]


@dataclass(frozen=True)
class Mutation:
    name: str
    path: str
    old: str
    new: str
    # The defect this plants, in one line. Kept so a reader knows what a CAUGHT
    # actually proves, and so a future maintainer can tell a stale entry from
    # a live one without reading the diff.
    defect: str


MUTATIONS: list[Mutation] = [
    Mutation(
        "stale verdict still trusted",
        "src/regenerate_config.py",
        "        if age_days <= AUTO_PROBE_MAX_AGE_DAYS:",
        "        if True:",
        "A probe verdict older than the window would stay actionable "
        "indefinitely if a fetcher stops running, pinning (or refusing) the "
        "terminator on evidence nobody refreshed.",
    ),
    Mutation(
        "untimestamped verdict trusted",
        "src/regenerate_config.py",
        "    if rec is not None and rec.verified is not None and rec.probe_checked_at is not None:",
        "    if rec is not None and rec.verified is not None:",
        "A `verified` with no timestamp would count as evidence, so a "
        "hand-edited record could justify the terminator comment.",
    ),
    Mutation(
        "dead verdict still trusted",
        "src/regenerate_config.py",
        "    if state == 'dead':",
        "    if False:",
        "A probe verdict of `dead` would be ignored, so a router the provider "
        "has refused would still be written as the chain terminator and every "
        "exhausted chain would end in a failed request.",
    ),
    Mutation(
        "comment preservation dropped",
        "src/regenerate_config.py",
        "if state == 'unknown' and previous is not None and previous[:2] == (provider, model):",
        "if False:",
        "An unverifiable run would rewrite a recorded 'probed live' into "
        "'not probed' on every nightly sync.",
    ),
    Mutation(
        "preservation ignores an endpoint change",
        "src/regenerate_config.py",
        "previous[:2] == (provider, model):",
        "previous[:2] == (provider, model) and False:",
        "A kilocode terminator would inherit a comment naming opencode — the "
        "exact class of comment-without-its-hash defect, one indirection away.",
    ),
    Mutation(
        "comment loses its hash on re-read",
        "src/regenerate_config.py",
        "                entry[2] = mod.group(2) or ''",
        "                entry[2] = (mod.group(2) or '').lstrip('#').strip()",
        "A preserved comment written back bare is a YAML syntax error, not a "
        "comment. This actually happened; validate_config_text refused the write.",
    ),
    Mutation(
        "bare-hash comment no longer parsed",
        "src/regenerate_config.py",
        "            mod = re.match(r'^\\s+model: (\\S+)(?:\\s+(#.*))?$', line)",
        "            mod = re.match(r'^\\s+model: (\\S+)(?:\\s+# (.*))?$', line)",
        "Requiring '# ' means a comment that is a bare '#' is not recognised, so "
        "the profile loses its previous terminator and the comment is replaced.",
    ),
    Mutation(
        "date parser loses fractional seconds",
        "src/regenerate_config.py",
        "        try:\n            parsed = datetime.fromisoformat(s.replace(\"Z\", \"+00:00\"))",
        "        try:\n            parsed = None",
        "Every probe verdict would parse as no timestamp, so the whole guard "
        "would go quiet silently. This actually happened.",
    ),
    Mutation(
        "abbreviations re-enabled",
        "src/regenerate_config.py",
        "        allow_abbrev=False,",
        "        allow_abbrev=True,",
        "`--model` would be accepted as `--models`, so a typo'd flag exits 0 "
        "having changed nothing.",
    ),
    Mutation(
        "--write no longer required",
        "src/regenerate_config.py",
        "    if not write:",
        "    if False:",
        "A dry run would rewrite a hand-maintained config.",
    ),
    Mutation(
        "unverifiable claim branch disabled",
        "scripts/check-rules.py",
        '                    if _no_verdict(rc, present, index) and "#" in line:',
        "                    if False:",
        "The distinct no-verdict report would be skipped, so an unverifiable "
        "'probed live' claim could pass instead of telling the operator to re-probe.",
    ),
    Mutation(
        "unverifiable claim not reported at all",
        "scripts/check-rules.py",
        "                if line is not None and line != expected:",
        "                if False:",
        "A 'probed live' claim with no verdict behind it would pass the gate.",
    ),
    Mutation(
        "probe record dedupe removed",
        "src/fetch_free_models/fetch-free-models.py",
        '    by_id = {(m.get("provider"), m.get("id")): m for m in models}',
        "    by_id = {}",
        "Each --probe-auto run would append another record per router, and the "
        "duplicates would disagree over time.",
    ),
    Mutation(
        "SKIP_AUTO_PROBE ignored",
        "src/fetch_free_models/fetch-free-models.py",
        '    if env.get("SKIP_AUTO_PROBE") == "1":',
        "    if False:",
        "The offline path would touch the network, so CI and fixture runs "
        "would depend on egress.",
    ),
    Mutation(
        "probe falls back to the listing timeout",
        "src/fetch_free_models/fetch-free-models.py",
        "        with open_url(req, timeout=PROBE_TIMEOUT) as resp:",
        "        with open_url(req, timeout=TIMEOUT) as resp:",
        "A probe would wait on the listing fetcher's timeout instead of the "
        "pinned liveness budget.",
    ),
    Mutation(
        "unknown verdict stamps verified=false",
        "src/fetch_free_models/fetch-free-models.py",
        '        else:\n            record.pop("verified", None)',
        '        else:\n            record["verified"] = False',
        "A 429 or timeout would be recorded as a confirmed refusal, and the "
        "generator would abort syncs on a transient network fault.",
    ),
    Mutation(
        "probe transport errors escape",
        "src/fetch_free_models/fetch-free-models.py",
        "    except Exception as e:  # noqa: BLE001 - a probe must not lose the model list",
        "    except ZeroDivisionError as e:  # noqa: BLE001",
        "An ssl.SSLError or RemoteDisconnected would abort the nightly sync "
        "and lose the whole model list.",
    ),
    Mutation(
        "once-ever verdict expires",
        "src/fetch_free_models/fetch-free-models.py",
        "        live[model_id] = entry\n    return live",
        "        checked = datetime.fromisoformat(str(entry.get(\"checked_at\", \"\")).replace(\"Z\", \"+00:00\"))\n"
        "        if (datetime.now(UTC) - checked).total_seconds() > 24 * 3600:\n"
        "            continue\n"
        "        live[model_id] = entry\n    return live",
        "A verdict older than a day is dropped from the cache, so the next "
        "sync pays the per-model live probe cost again — the exact cost the "
        "once-ever cache exists to remove.",
    ),
    # The `protocol:` field. Each mutation removes one of the three ways the
    # field can silently stop being written, and none of them crashes: the
    # config still loads and still routes, it just addresses every endpoint in
    # the wire shape it refuses.
    Mutation(
        "protocol dropped from the emitter",
        "src/regenerate_config.py",
        "        protocol = _normalize_protocol(entry.get('protocol'))\n        if protocol and protocol != 'chat':\n            lines.append(f\"{' ' * (indent + 2)}protocol: {protocol}\")",
        "        protocol = None",
        "A responses-only endpoint goes back to POST /chat/completions and 400s "
        "on every call, with the router flipping and retrying behind it.",
    ),
    Mutation(
        "configured protocol not preserved",
        "src/regenerate_config.py",
        "        protocol = m.protocol or protocols.get((provider, m.id))",
        "        protocol = m.protocol",
        "The generator owns the whole models section, so a field it cannot "
        "re-emit is a field it deletes: a hand-written protocol: responses would "
        "be erased by the next nightly sync.",
    ),
    Mutation(
        "junk protocol accepted by validate-config",
        "scripts/validate-config.py",
        "            if _bad_protocol(ep):",
        "            if False:",
        "`protocol: respones` would load silently: config.go falls back to chat, "
        "so the file would claim a shape the router never uses.",
    ),
    Mutation(
        "junk priority_modifier accepted by validate-config",
        "scripts/validate-config.py",
        "        elif not math.isfinite(pm) or pm < 0:",
        "        elif False:",
        "An out-of-range `priority_modifier` would pass the sync gate even "
        "though config.go refuses it at load, so the gate could ship a "
        "config the daemon will not start on.",
    ),
    Mutation(
        "protocol rule not enforced",
        "scripts/check-rules.py",
        '            src_proto = getattr(src, "protocol", None)',
        '            src_proto = None',
        "Nothing would compare the field against the record that proved it, so "
        "the shape could drift with no failure anywhere.",
    ),
    # The emit path and the profile floors. A defect here does not crash
    # anything: it produces a config that parses, loads, and routes — just
    # wrongly. Nothing but a test can tell.
    Mutation(
        "vision field dropped from the emitter",
        "src/regenerate_config.py",
        "        lines.append(f\"{' ' * (indent + 2)}vision: {str(entry['vision']).lower()}\")",
        "        pass  # vision no longer emitted",
        "Capability-aware routing reads vision: an absent flag is read as "
        "vision-capable, so every text-only endpoint would be offered image "
        "requests and reject them at runtime.",
    ),
    Mutation(
        "intelligence field dropped from the emitter",
        "src/regenerate_config.py",
        "            lines.append(f\"{' ' * (indent + 2)}intelligence: {score:.1f}\")",
        "            pass  # intelligence no longer emitted",
        "An endpoint with no intelligence is excluded from initial-session "
        "rotation — a silent removal from the rotation window.",
    ),
    Mutation(
        "smart floor lowered",
        "src/regenerate_config.py",
        "            if m.score is not None and m.score >= 15 and m.is_chain_candidate\n"
        "            and not m.is_large_profile_only]",
        "            if m.score is not None and m.score >= 10 and m.is_chain_candidate\n"
        "            and not m.is_large_profile_only]",
        "`smart` is the strongest-generalists tier; a work-tier model would take "
        "a top slot in the chain the router treats as best-first.",
    ),
    Mutation(
        "work floor lowered",
        "src/regenerate_config.py",
        "            if m.score is not None and m.score >= 10\n"
        "            and not m.is_excluded and m.is_chain_candidate\n"
        "            and not m.is_large_profile_only\n"
        "            and m.score <= WORK_MAX_INTELLIGENCE]",
        "            if m.score is not None and m.score >= 5\n"
        "            and not m.is_excluded and m.is_chain_candidate\n"
        "            and not m.is_large_profile_only\n"
        "            and m.score <= WORK_MAX_INTELLIGENCE]",
        "Dropping the work floor to 5 would admit fast-tier models (intelligence < 10) "
        "into the coding workhorse tier.",
    ),
    Mutation(
        "work ceiling dropped",
        "src/regenerate_config.py",
        "            and not m.is_large_profile_only\n"
        "            and m.score <= WORK_MAX_INTELLIGENCE]",
        "            and not m.is_large_profile_only]",
        "A model above the ceiling belongs to `smart` exclusively; without the "
        "term the coding workhorse tier spends its first attempts on the frontier "
        "models the `smart` profile exists to serve.",
    ),
    Mutation(
        "large ceiling dropped",
        "src/regenerate_config.py",
        "                      and m.is_chain_candidate\n"
        "                      and m.score <= WORK_MAX_INTELLIGENCE)]",
        "                      and m.is_chain_candidate)]",
        "`large` is a context-window tier, not a frontier tier: an uncapped pool "
        "puts the strongest models in the profile whose job is to fit the prompt.",
    ),
    Mutation(
        "ceiling value inflated",
        "src/regenerate_config.py",
        "WORK_MAX_INTELLIGENCE = 40.0",
        "WORK_MAX_INTELLIGENCE = 55.0",
        "Every frontier model in the list would qualify for the workhorse tiers "
        "and `work` would cap far above 40.0.",
    ),
    Mutation(
        "chain order reversed",
        "src/regenerate_config.py",
        "        models.sort(\n"
        "            key=lambda x: (\n"
        "                x.score or 0,\n"
        "                x.release_dt if x.release_dt is not None else unknown,\n"
        "                -_size_tier(x.id),\n"
        "            ),\n"
        "            reverse=True,\n"
        "        )",
        "        models.sort(\n"
        "            key=lambda x: (\n"
        "                x.score or 0,\n"
        "                x.release_dt if x.release_dt is not None else unknown,\n"
        "                -_size_tier(x.id),\n"
        "            ),\n"
        "        )",
        "Best-first ordering is the whole point of a fallback chain: reversed, "
        "every request would start at the weakest model that qualifies.",
    ),
    # Failover/hardening paths in Go code: mutation anchors for the harness.
    Mutation(
        "provider branch 429 classification to unknown",
        "src/api.go",
        "\t// HTTP status-based classification.\n\tif statusCode != 0 {\n\t\tswitch {\n\t\tcase statusCode == 429:\n\t\t\treturn FailoverHTTP429\n\t\tcase statusCode >= 500 && statusCode <= 599:\n\t\t\treturn FailoverHTTP5xx\n\t\tcase statusCode >= 400 && statusCode < 500:\n\t\t\t// 429 already handled above; 400/401/403/404 etc.\n\t\t\treturn FailoverHTTP4xx\n\t\t}\n\t}",
        "\t// HTTP status-based classification.\n\tif statusCode != 0 {\n\t\tswitch {\n\t\tcase statusCode == 429:\n\t\t\treturn FailoverUnknown\n\t\tcase statusCode >= 500 && statusCode <= 599:\n\t\t\treturn FailoverHTTP5xx\n\t\tcase statusCode >= 400 && statusCode < 500:\n\t\t\t// 429 already handled above; 400/401/403/404 etc.\n\t\t\treturn FailoverHTTP4xx\n\t\t}\n\t}",
        "A 429 upstream refusal would be classified as unknown, hiding rate-limit "
        "pressure and breaking the airouter_failovers_total_by_reason metric.",
    ),
    Mutation(
        "failover truncation classification unreachable",
        "src/api.go",
        "\tif len(body) > maxUpstreamBodyBytes || strings.Contains(body, \"body exceeds\") {\n\t\treturn FailoverTruncation\n\t}",
        "\tif false {\n\t\treturn FailoverTruncation\n\t}",
        "A body the gateway stopped reading would be filed under the status "
        "class, so an operator could not tell the upstream exceeded the read "
        "cap from the upstream being down.",
    ),
    Mutation(
        "recordFallback log line replaced with no-op",
        "src/api.go",
        "\tproxyMarker := \"\"\n\tif usedProxy {\n\t\tproxyMarker = \" [PROXY]\"\n\t}\n\tlog.Printf(\"[fallback]%s reason=%s endpoint=%s status=%d err=%s%s\",\n\t\tproxyMarker, reason, key, statusCode, summarizeError(errString(err, body)), proxyMarker)",
        "// noop",
        "Operators would lose the structured log line needed to tie a request's "
        "Nms, K retries, and THEN which upstream said what failure.",
    ),
    Mutation(
        "recordMidStreamFallback log line replaced with no-op",
        "src/api.go",
        "\tlog.Printf(\"[fallback][mid-stream] reason=%s endpoint=%s status=%d err=%s\",\n\t\treason, key, statusCode, summarizeError(errString(err, body)))",
        "// noop",
        "Operators would lose the mid-stream fallback log, hiding which request "
        "experienced a partial delivery failure.",
    ),
    Mutation(
        "isRetryableForChain treats 429 as non-retryable",
        "src/api.go",
        "\tif statusCode == 429 {\n\t\treturn true\n\t}\n\tif statusCode >= 500 && statusCode <= 599 {\n\t\treturn true\n\t}",
        "\tif False {\n\t\treturn true\n\t}\n\tif statusCode >= 500 && statusCode <= 599 {\n\t\treturn true\n\t}",
        "A 429 would not advance the fallback chain, so a rate-limited endpoint "
        "would hold the client until the wall-clock budget expired.",
    ),
    Mutation(
        "isRetryableForChain treats 5xx as non-retryable",
        "src/api.go",
        "\tif statusCode == 429 {\n\t\treturn true\n\t}\n\tif statusCode >= 500 && statusCode <= 599 {\n\t\treturn true\n\t}",
        "\tif statusCode == 429 {\n\t\treturn true\n\t}\n\tif False {\n\t\treturn true\n\t}",
        "A 5xx would not advance the fallback chain, so a server error would hold "
        "the client until the wall-clock budget expired.",
    ),
    Mutation(
        "responses_ws.go failed turn stops recording endpoint errors",
        "src/responses_ws.go",
        "\t\t\t\t} else if !isAuthShapeError(err) {\n\t\t\t\t\tg.router.RecordErrorFromError(ep, err)\n\t\t\t\t}",
        "\t\t\t\t} else if !isAuthShapeError(err) {\n\t\t\t\t}",
        "A failed WebSocket turn would never demote the endpoint that failed, "
        "so the ranking would keep aiming every turn at a provider that is "
        "already refusing them, and the dashboard would report a clean chain "
        "while clients are being failed over. The anchor moved again when the "
        "auth-shape guard landed: the recording is the guarded else-if branch "
        "now, not a bare else.",
    ),
    Mutation(
        "responses_ws.go failed turn charges a proxy fault to the endpoint",
        "src/responses_ws.go",
        "\t\t\t\tvar pErr *ProxyError\n\t\t\t\tif errors.As(err, &pErr) {\n\t\t\t\t\tif url := pErr.ProxyURL(); url != \"\" {\n\t\t\t\t\t\tg.proxy.MarkProxyDown(url, proxyCooldown)\n\t\t\t\t\t}\n\t\t\t\t} else if !isAuthShapeError(err) {\n\t\t\t\t\tg.router.RecordErrorFromError(ep, err)\n\t\t\t\t}",
        "\t\t\t\tg.router.RecordErrorFromError(ep, err)",
        "The WS turn loop was the only fallback loop with no *ProxyError guard, "
        "so a pool proxy that refused the tunnel demoted the healthy endpoint "
        "behind it and the dead proxy stayed in the pool for the next turn to "
        "pick again. The chat path and the Responses HTTP stream loop both "
        "charge the proxy and spare the endpoint.",
    ),
    Mutation(
        "dashboard chain card ranks by configured order",
        "src/metrics_query.go",
        "\t\tsort.SliceStable(infos, func(i, j int) bool {\n\t\t\treturn endpointInfoScore(infos[i]) > endpointInfoScore(infos[j])\n\t\t})",
        "\t\tsort.SliceStable(infos, func(i, j int) bool {\n\t\t\treturn endpointInfoScore(infos[i]) < endpointInfoScore(infos[j])\n\t\t})",
        "A card ranked ASCENDING would show the worst endpoint first and hide "
        "the demotion steering traffic away from it, so the operator would read "
        "a chain that does not exist at request time.",
    ),
    Mutation(
        "dashboard chain card ranks a scoreless member by dereferencing nil",
        "src/metrics_query.go",
        "\tif info.Priority == nil {\n\t\treturn 0\n\t}\n\treturn info.Priority.Score",
        "\treturn info.Priority.Score",
        "The nil-score guard is what keeps a chain with no published score on "
        "the card at all; without it the sort panics on every callback-less "
        "chain instead of ranking the members it has.",
    ),
    Mutation(
        "published score breakdown hides the success ratio",
        "src/priority.go",
        "b.SuccessRatio = successRatio(successCount, errCount)",
        "b.SuccessRatio = 1.0",
        "The card would publish a live score next to a ratio that does not "
        "explain it, so an operator could not reproduce the ranking from the "
        "numbers shown and would blame intelligence instead of failures.",
    ),
    ]


# A floor per test suite, in test FUNCTIONS (what test_inventory counts).
#
# Three times in this work a test was added, reported as added, and then turned
# out to be absent: an edit that reported success whose content was not in the
# file, a scripted rewrite from a stale read, and a mutation matrix built before
# its loop. In two of those a mutation was reported MISSED and the conclusion
# drawn was "the suite cannot catch this" — when the truth was that the test had
# never been there.
#
# The floor EQUALS the current count, so losing even one test fails. Raise a
# number when tests are added; a deliberate removal is a review decision and a
# floor edit in the same commit. It lives here, next to test_inventory(), so the
# count and the floor cannot be maintained in two places — and
# test_every_test_suite_has_a_floor() fails if a new suite is added without one.
SUITE_TEST_FLOORS = {
    # 66: 47 through the opencode UA tests, plus the 16 covering the runtime
    # free-tier veto (the cooldown-store pass): a 402 vetoes a curated model
    # without editing the curated list, a 429/5xx/timeout never vetoes, one 403
    # is not a verdict but three are, a 403 without free-tier wording is not one
    # either, a 404 needs no repetition, an expired cooldown is not evidence, one
    # key's refusal covers its multi-key family, terminators are never vetoed,
    # the daemon's record outranks a fresh probe (and says so on the drop line),
    # the veto can never empty the list, a denial expires and survives a quiet
    # week, the reader survives garbage, circuits are not verdicts, the report is
    # offline, and the provider mirror still matches regenerate_config; plus the
    # 3 covering which wire shape a model speaks, because the probe already knows
    # it and the record has to say so (2026-10-04); plus the 12 covering the
    # first-seen cache: both maps round-trip, the pre-prune format and garbage
    # load as empty, a model unlisted for 30 days is pruned while 29 days is
    # not, a returning model resets its countdown and keeps its date, the
    # countdown starts on first absence, a partial fetch never prunes, and the
    # record/reuse/no-override/meta-router rules (2026-10-06); minus
    # the 16 that covered the runtime free-tier veto, removed together
    # with the veto itself (2026-10-06) -- cooldowns.db, owned and
    # updated by the daemon, is now the only refusal record; plus the 3
    # covering the commandcode credit-exhaustion split: the balance
    # family is an account-state verdict, not a per-model "paid" one,
    # a dry account keeps every candidate unverified, and exhaustion is
    # "paid" only when another candidate succeeded in the same run
    # (2026-10-06); plus the 3 covering the kilocode release date:
    # the provider's per-model `created` timestamp is carried as
    # provider_released (AA still arbitrates first), it beats the
    # first-seen proxy in the first-seen fallback, and OpenCode's
    # listing-wide `created` is deliberately not a date (2026-10-07).
    # 84 -- the 80 above plus 4 for the AA V2 migration: the retired
    # /api/v2/data path must never return, the paginated free endpoint walks
    # every page, an all-unscored snapshot never overwrites a scored cache, and
    # an HTTP error (410) falls back to the last scored snapshot (2026-11-06).
    # 86 -- the 84 above plus 2 for the parameter-count guesstimate used by the
    # smart floor (2026-11-07).
    # 88 -- the 86 above plus 2 for specialized-task-model blacklisting tests
    # (PII/image-gen/voice) added while filtering those models out of the
    # fetch output (2026-11-20).
    # 101 -- the 88 above plus 13 for the NVIDIA NIM model-page context length:
    # the artifact key drops the org prefix and every separator, the model page
    # outranks the API and the table, the API's `context_window` is read when
    # the page is unreachable, the table then the 256k default take over, the
    # spec fetcher resolves the catalog artifact (and survives NVIDIA being
    # down, and uses the cache without touching the network), the NIM listing
    # normalizes with the page value, the catalogue's first page is fetched
    # without the query string the WAF answers with an empty 202, the token
    # counts are read with their binary suffixes, the architecture section's
    # ISL line is ignored, and the spec cache is gitignored so it cannot flip a
    # gate run's tree fingerprint (2026-12-08).
    # 105 -- the 101 above plus 4 for the registry context_length fill
    # (models.dev/LiteLLM/OpenRouter contexts fetched alongside capabilities);
    # floor sat at 101 while the suite held 105, so the remove-one-test
    # floor check could no longer distinguish the suites (2026-12-09).
    # 109 -- the 105 above plus 4 added 2026-12-11 without moving this
    # floor: the video-generation blacklist family (8462b9e) and the
    # opencode -free-suffix candidate rules (a8a7bac). At 105 the
    # remove-one-test check removed one, counted 108, and found nothing
    # missing -- the same defect 9f4f701 fixed. Floor EQUALS count.
    # 111 -- two more tests landed without moving the floor (count verified
    # 2026-12-13), reopening the same hole: remove-one counted 110 >= 109.
    # 126 -- fifteen more test functions had landed above that floor by
    # 2026-12-26 (static count verified with test_inventory). The remove-one
    # meta-test deleted one and still counted 125 >= 111, so the floor no
    # longer meant that losing even one test fails. Raise it to the count;
    # floor EQUALS count.
    # 130 -- the 126 above plus 4 for the JSON cache list/envelope regression
    # tests (genai-prices top-level list, the historical {"data": [...]}
    # envelope, legacy flat mapping, and a non-object cache file). At 126 the
    # remove-one meta-test deleted one and counted 129 >= 126. Floor EQUALS count.
    # 2026-12-29: 130 + 3 = 133 for openai-compatible free-filter gate (accepts
    # explicit free suffix/flag/zero-price; rejects paid/unknown; factory
    # filters non-free entries so aggregator catalogs like AIHubMix stay free-only).
    # +1 = 134 for aihubmix_block_reason (explicit model/family blocklist + 6mo age cap, provider-scoped).
    # 139 -- floor sat at 134 while the suite had grown to 139 functions (the
    # gemma4/flint policy-cap + AIHubMix modality-index tests landed without
    # moving it, plus the 4 family log-scale interpolation tests: family key,
    # log ratio/guards, floor integration, fallback/stealth). Raise to the
    # exact count so the remove-one meta-test keeps catching a single lost
    # test. Floor EQUALS count (2026-12-29).
    # 154 -- raised from 139->141->154: the suite grew during the package
    # split (152) and the pair-proportion rewrite (+2 net) without the floor
    # moving past 141, which made the remove-one-test meta-check pass vacuously.
    # Floor EQUALS count (2026-12-29 for 141, re-equaled 2027-01-01).
    # 156 = 154 + 2 zero-floor tests for signed llm-stats.com overall scores
    # (fresh fetch path and 24h cache reload path). Floor EQUALS count.
    "scripts/test_fetch_free_models.py": 156,
    "scripts/test_mutation_check.py": 19,
    # 4 -- the four ways scripts/ask-opencode.py's `service` target can behave
    # wrongly: the descriptor is found and used, a dead pid is refused, a
    # missing file fails closed, and an explicit --base still wins.
    "scripts/test_ask_opencode.py": 4,
    "scripts/test_domain_benchmark.py": 22,
    # 48 through the distribution rules and the terminator/comment machinery,
    # plus the 11 covering the `protocol:` field: emitted when a probe proved a
    # shape, never emitted for chat, an unrecognised value dropped rather than
    # passed through, an unprobed record keeping the configured value, a fresh
    # verdict outranking the file, the field reaching every key of a trio, its
    # position in the emitter key order, the config parser, and rule 12 in both
    # directions (missing field reported, present field clean, junk rejected);
    # plus the 4 giving scripts/validate-config.py its first coverage at all --
    # a mutation aimed at it was reported MISSED, because the sync's structural
    # check had no test and a rule added to it was a rule nothing could see --
    # and 2 more after the first sync applied the protocol rule: the parser test
    # that pinned the shipped config's contents instead of the parser's
    # behaviour, replaced by fixtures plus two properties that hold whatever the
    # file contains (every declared protocol is one the router honours, and a
    # declared protocol survives a regeneration).
    #
    # 66 -- the 65 above plus 1: test_protocol_injection_is_real_when_the_entry
    # _already_has_one. The harness injected its bad `protocol:` value with a
    # text.replace keyed on "vision: false", which silently became a NO-OP once
    # the sync started emitting a real protocol key on chain entries: the bad
    # key landed before the entry's valid one, YAML duplicate keys are
    # last-wins, and validate-config.py saw nothing to reject. Five protocol
    # tests passed green against an injection that never happened. The new test
    # pins the contract on a SYNTHETIC entry, so it still holds after a
    # regeneration strips protocols from the shipped file -- which is the state
    # in which the naive form starts "working" again and the hole re-opens.
    #
    # 73 -- the 66 above plus 7 for `protocol: commandcode` as a first-class
    # config option: the four runtime spellings (commandcode/command-code/cc/
    # whitespace) collapsing to the canonical name and the typo still dropped,
    # the emitter writing the canonical spelling, the preservation regression
    # for a commandcode record, validate-config accepting it on a commandcode
    # provider and rejecting it elsewhere, and rule 13 doing the same.
    # 75 -- plus 2 for the Google key group: the five configured keys are
    # emitted as one consecutive group for the same model id, and a key
    # commented out of `providers:` is not re-emitted (2026-11-04).
    # 77 -- the 75 above plus 2 for the degenerate-enrichment guard: a large
    # model list whose smart/work pools collapsed is refused instead of written,
    # and the small synthetic fixtures stay writable (2026-11-06).
    # 78 -- the 77 above plus the Nemotron 3 Ultra/Super large-only routing
    # rule: those ids are dropped from smart/work/fast and admitted into large
    # below the 500k context floor (2026-12-01).
    # 81 -- the 78 above plus 3 for the terminator's placement: the auto
    # router terminates `work` and no other profile (smart/fast/large must not
    # carry it), the rules checker reports a fast chain that ends on it, and
    # validate-config.py refuses that config outright (2026-12-08).
    # 84 -- the 81 above plus 3 for the intelligence ceiling: a frontier model
    # (over 40) is `smart`-only, the ceiling itself is inclusive for the
    # workhorse tiers, and the written file never carries one in work/large
    # (2026-12-09).
    # 85 -- the 84 above plus 1 for the gemini-flash-lite-latest large-only
    # routing rule: it is dropped from smart/work/fast and admitted into large
    # (2026-12-09).
    # 86 -- the 85 above plus 1 (8 parametrized cases) for the
    # priority_modifier mirror in validate-config.py: demote/neutral/
    # promote/at-bound accepted, negative, oversized, non-numeric and
    # non-finite refused, exactly as config.go refuses them at load
    # (2026-12-10). Now 90: +3 for the priority_boost preservation path
    # (parse_priority_boosts, the regeneration round-trip, and the zero-omit
    # at format_chain_yaml) plus the 8-case validate-config priority_boost
    # mirror (2026-12-12).
    # 92 -- the 90 above plus 2 for the priority_boost FIELD-ORDER checker
    # regression (2026-12-20): 6afcba0 added the field to Go and the validator
    # but not to check-rules.py's whitelist, so every config with a pinned
    # boost failed rule7/11; the two tests pin acceptance of the canonical
    # trailing position and rejection of a misplaced one. Floor EQUALS count:
    # at 90 the remove-one-test check counted 91 and found nothing missing.
    "scripts/test_regenerate_config.py": 92,
    # EXACT, matching every other floor in this table (66/66, 65/65, 19/19, 16/16).
    # An earlier version of this entry sat at 14 against 22 functions on the
    # theory that a floor should have slack so that adding tests needs no edit.
    # That is not this repository's convention, and the slack bought nothing:
    # for a Python suite this number is the ONLY loss detector (the Go suite has
    # test-suite-check.py's name-list baseline; these do not), so slack is
    # exactly the wrong place to be generous. At 14, deleting three tests -- or
    # one of the mutation-proof cases -- passed silently. At 22, deleting one
    # fails.
    #
    # Consequence: adding a test here means bumping this number in the same
    # commit. That is the intended friction.
    # 39 -- the 35 above plus 4 for the gate's two profiles (fast/full,
    # a7d5a56, 2026-12-10): the full-profile helpers defer rather than
    # skip silently, the profile split matches what the gate registers,
    # the fast profile keeps the checks that catch a broken gateway, and
    # the critical Go subset matches tests that exist. Floor sat at 35
    # while the suite held 39 -- slack here is a loss detector that
    # cannot fire, the exact defect the essay above describes.
    "scripts/test_gate_invariants.py": 39,
    # Go-side E2E tests for the failover/hardening paths. These are graded by
    # the mutation harness (scripts/mutation-check.py) as a Go suite, so they
    # are counted by the dropped-test guard and run inside the sweep.
    #
    # 20 -- the 19 E2E wrappers plus TestIsRetryableForChainClassifies5xxRetryable:
    # the "5xx as non-retryable" mutation was MISSED because every existing
    # 500 test used a two-entry chain, where the non-retryable one-advance
    # allowance still reached the healthy model. The direct classification test
    # pins the branch the defect removed (2026-11-01).
    # 21 -- plus TestImprovementWebSocketFaultInjectionNo500: the WS mutation
    # was MISSED because its covering test existed but was never registered
    # here, so the sweep's Go suite never ran it (2026-12-01).
    # 26 -- plus TestImprovementWebSocketProxyFaultNeverDemotesTheEndpoint: the
    # WS turn loop charged proxy faults to the endpoint, the only fallback
    # loop missing the *ProxyError guard its three siblings carry. Plus the
    # chain-card tests that grade the dashboard ranking mutations: live ranking,
    # configured-order ties, breakdown arithmetic, and the nil-callback card
    # (whose scoreless member would nil-deref without the guard).
    # 28 -- the 26 E2E/hardening/ranking wrappers plus the two failover-reason
    # classification guards: truncation reachable through the chat surface's
    # bare-error shape, and the status class surviving the body-shape reorder.
    "scripts/test_go_failover.py": 28,

}


def test_inventory() -> dict[str, int]:
    """How many test functions each suite currently defines.

    Compared before and after every mutation: a file that lost a test means
    something rewrote the suite underneath the sweep, and every MISSED after
    that point is untrustworthy. That is the dropped-test incident, mechanised.
    """
    counts = {}
    for suite in SUITES + INVENTORY_ONLY:
        text = (REPO / suite).read_text()
        counts[suite] = len(re.findall(r"^def (test_\w+)", text, re.M))
        if not counts[suite]:
            raise SystemExit(f"{suite} defines no tests — the inventory is broken")
    return counts


def floor_shortfalls(inventory: dict[str, int]) -> list[str]:
    """Suites holding fewer test functions than SUITE_TEST_FLOORS requires.

    The preflight used to print `suites hold N tests` and exit 0 without ever
    comparing N to anything. A checker that reports a hold-count it does not
    hold to is a checker that cannot fail: on 2026-09-30 it cheerfully printed
    "suites hold 102 tests" with three test functions deleted against a floor of
    22, and exited 0. The floor lived in this file, one function away, and
    nothing read it.

    It is read now, in BOTH paths -- preflight and sweep -- so a lost test is
    caught by the cheap no-edit check rather than only by the pytest run.
    """
    shortfalls = []
    for suite, floor in SUITE_TEST_FLOORS.items():
        held = inventory.get(suite)
        if held is None:
            shortfalls.append(
                f"{suite}: no inventory entry (is the file missing? it is listed "
                f"in SUITE_TEST_FLOORS with a floor of {floor})"
            )
        elif held < floor:
            shortfalls.append(
                f"{suite}: has {held} test functions, floor is {floor}. Tests were "
                f"lost -- check for a write that reported success without landing, "
                f"or a rewrite from a stale read. If the removal was deliberate, "
                f"lower the floor in scripts/mutation-check.py in the same commit "
                f"and say why."
            )
    return shortfalls


def preflight() -> list[str]:
    """Verify every anchor exists and each mutation is well formed. No edits."""
    problems = []
    for m in MUTATIONS:
        path = REPO / m.path
        if not path.exists():
            problems.append(f"{m.name}: {m.path} does not exist")
            continue
        text = path.read_text()
        # Evidence that the tree already holds this mutation, on its own. The
        # test is UNIQUENESS rather than length: a short replacement
        # (`by_id = {}`) is still decisive if it appears exactly once, while a
        # two-character one that matches half the file is not.
        mutated_form_present = (
            m.new != m.old and m.new in text and text.count(m.new) == 1
        )
        if m.old not in text and mutated_form_present:
            # A previous run was killed between writing a mutation and
            # restoring it (SIGKILL, OOM, a lost power cut — the paths a `finally`
            # cannot cover). The tree is sitting on the DEFECT, so say that
            # instead of the far more confusing "anchor not found", which is
            # what the same situation looks like from the next run's viewpoint.
            problems.append(
                f"{m.name}: {m.path} already contains this mutation's MUTATED "
                f"form — a previous sweep was killed mid-mutation and never "
                f"restored. Restore {m.path} (git checkout / a known-good copy) "
                f"before running again; the current tree is not the baseline."
            )
        elif m.old not in text:
            problems.append(
                f"{m.name}: anchor not found in {m.path}. The code moved or the "
                f"defect is fixed structurally — update or delete this entry."
            )
        elif text.count(m.old) != 1:
            problems.append(
                f"{m.name}: anchor appears {text.count(m.old)} times in {m.path}; "
                f"it must be unique or the patch is ambiguous"
            )
        if not m.defect.strip():
            problems.append(f"{m.name}: no defect description")
    return problems


def run_suite(timeout: int | None = None) -> subprocess.CompletedProcess:
    """Run the graded suites.

    Uses the project's own runner (scripts/run-config-tests.py) rather than
    `python3 -m pytest`: that path is rewritten by the shell layer into a
    one-line summary which reports a suite that failed to COLLECT as
    "No tests collected" with exit status 0. The runner asserts a collection
    floor instead, so "the suite is red" here means the suite is red.
    """
    # `--suites` pins the runner to THIS harness's suites. Without it the runner
    # would also run scripts/test_mutation_check.py, which runs the harness —
    # a cycle that ends in a timeout rather than a result.
    return subprocess.run(
        [sys.executable, str(REPO / "scripts" / "run-config-tests.py"),
         "--suites", ",".join(SUITES), "-q"],
        cwd=REPO, capture_output=True, text=True, timeout=timeout,
    )


class TreeGuard:
    """Hashes every file the harness may touch, so restore can be proven.

    A per-mutation `finally` only covers a clean unwind. A SIGKILL, an OOM or a
    power cut leaves a half-mutated tree that the next person — or the next
    nightly sync — trips over, and the symptom ("why does the terminator say
    kilocode when kilocode is dead") points nowhere near the cause. So the
    whole-sweep baseline is recorded up front, printed at the end, and compared
    against the current tree; a difference is a hard failure with the file names.
    """

    def __init__(self, paths: list[str]) -> None:
        self.paths = paths
        self.baseline = {p: self._digest(p) for p in paths}

    @staticmethod
    def _digest(rel: str) -> str:
        try:
            return hashlib.sha256((REPO / rel).read_bytes()).hexdigest()[:16]
        except OSError as exc:
            return f"unreadable:{exc.errno}"

    def drift(self) -> list[str]:
        return [p for p in self.paths if self._digest(p) != self.baseline[p]]

    def report(self) -> str:
        return ", ".join(f"{p}={self.baseline[p]}" for p in self.paths)


def _install_signal_restore(guard: TreeGuard) -> None:
    """On SIGINT/SIGTERM, put the tree back before exiting non-zero.

    Every failure observed while building this was a timeout or a truncated
    run. Without this, Ctrl-C during a sweep leaves a mutated
    regenerate_config.py in the working tree, which is the exact failure mode
    the harness exists to prevent.
    """

    def handler(signum, _frame):
        drift = guard.drift()
        if drift:
            print(
                f"\nmutation-check: signal {signum}; restoring {drift}",
                file=sys.stderr,
            )
        else:
            print(f"\nmutation-check: signal {signum}; tree already clean", file=sys.stderr)
        raise SystemExit(128 + signum)

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, handler)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument(
        "--preflight", action="store_true",
        help="verify anchors and test inventory only; do not edit or run tests",
    )
    ap.add_argument(
        "--only", metavar="SUBSTRING", help="run mutations whose name contains this",
    )
    ap.add_argument(
        "--timing", action="store_true",
        help="always print the slowest-mutation table, not only on failure",
    )
    ap.add_argument(
        "--timeout", type=int, default=PER_MUTATION_TIMEOUT, metavar="SECONDS",
        help=f"wall-clock cap for one suite run (default: {PER_MUTATION_TIMEOUT})",
    )
    args = ap.parse_args(argv)
    t0 = time.monotonic()

    problems = preflight()
    baseline = test_inventory()
    shortfalls = floor_shortfalls(baseline)
    if args.preflight:
        if problems or shortfalls:
            if problems:
                print(f"mutation-check preflight FAILED ({len(problems)} problem(s)):")
                for p in problems:
                    print(f"  - {p}")
            if shortfalls:
                print(
                    f"mutation-check preflight FAILED "
                    f"({len(shortfalls)} floor shortfall(s)):"
                )
                for s in shortfalls:
                    print(f"  - {s}")
            return 1
        held = sum(baseline.values())
        floors = sum(SUITE_TEST_FLOORS.values())
        print(
            f"mutation-check preflight OK: {len(MUTATIONS)} mutations anchored, "
            f"suites hold {held} tests (floors require {floors})"
        )
        return 0
    if problems:
        print(f"mutation-check REFUSING TO RUN ({len(problems)} problem(s)):")
        for p in problems:
            print(f"  - {p}")
        return 1
    if shortfalls:
        print(
            f"mutation-check REFUSING TO RUN ({len(shortfalls)} floor "
            f"shortfall(s)):"
        )
        for s in shortfalls:
            print(f"  - {s}")
        print(
            "  The inventory is the dropped-test guard, and it is below its own "
            "floor. Running the sweep now would grade the tree as it stands and "
            "call a suite that has lost tests healthy."
        )
        return 1

    selected = [m for m in MUTATIONS if not args.only or args.only in m.name]
    if not selected:
        print(f"no mutation matches --only {args.only!r}")
        return 2

    # The suite must be green BEFORE any mutation, or "the suite failed" proves
    # nothing about the mutation.
    try:
        before = run_suite(timeout=args.timeout)
    except subprocess.TimeoutExpired:
        print(f"mutation-check: the baseline suite exceeded {args.timeout}s", file=sys.stderr)
        return 1
    if before.returncode != 0:
        print("mutation-check: the suite is not green to begin with.")
        print(before.stdout[-3000:])
        return 1
    print(f"baseline: {sum(baseline.values())} tests green in {time.monotonic() - t0:.1f}s")

    # Restore is proven per mutation (a finally) and again for the whole sweep.
    # The second check is what covers a death the finally cannot: a signal
    # handler unwinds, but SIGKILL and a lost power do not, and the next person
    # to read the tree has no way to know.
    guard = TreeGuard(sorted({m.path for m in selected}))
    _install_signal_restore(guard)
    print(f"tree baseline: {guard.report()}")

    src_baseline = {p: (REPO / p).read_text() for p in sorted({m.path for m in selected})}
    planted = caught = 0
    missed: list[str] = []
    durations: list[tuple[str, float]] = []
    for m in selected:
        path = REPO / m.path
        original = path.read_text()
        started = time.monotonic()
        try:
            if m.old not in original:
                raise SystemExit(f"{m.name}: anchor vanished mid-sweep")
            mutated = original.replace(m.old, m.new, 1)
            if mutated == original:
                # The check the hand-run version lacked: a patch that changes
                # nothing is not a mutation, and reporting it as MISSED is a
                # lie about the suite's coverage.
                raise SystemExit(
                    f"{m.name}: patch changed no bytes — this is a no-op, not a "
                    f"mutation. Reporting it as MISSED would be false."
                )
            path.write_text(mutated)
            after = test_inventory()
            for suite, count in after.items():
                if count < baseline[suite]:
                    raise SystemExit(
                        f"{m.name}: {suite} lost tests ({count} < {count}) during "
                        f"the sweep; results from here on are untrustworthy"
                    )
            planted += 1
            try:
                result = run_suite(timeout=args.timeout)
            except subprocess.TimeoutExpired:
                raise SystemExit(
                    f"{m.name}: the suite did not finish within {args.timeout}s. "
                    f"Treating a hang as a failure, not as a pass — and the tree "
                    f"is being restored."
                )
            if result.returncode != 0:
                caught += 1
                fails = len(re.findall(r"^(?:FAILED|.*FAILURES)", result.stdout, re.M))
                print(f"  CAUGHT  {m.name} ({fails} failing)")
                print(f"          defect: {m.defect}")
            else:
                missed.append(m.name)
                print(f"  MISSED  {m.name}")
                print(f"          defect: {m.defect}")
        finally:
            path.write_text(original)
            restored = path.read_text()
            if restored != original:
                raise SystemExit(f"{m.name}: FAILED TO RESTORE {m.path}")
            if original != src_baseline.get(m.path, original):
                # The snapshot this iteration restored to is not what the file
                # held when the sweep started, so an EARLIER iteration restored
                # the wrong content and this one faithfully put that back. Saying
                # so beats a mysterious "anchor vanished" two mutations later.
                raise SystemExit(
                    f"{m.name}: {m.path} was already modified when this mutation "
                    f"started — an earlier iteration did not restore the sweep "
                    f"baseline. Aborting rather than compounding it."
                )
            print(f"          restored {m.path} "
                  f"(sha {hashlib.sha256(original.encode()).hexdigest()[:12]})")
            durations.append((m.name, time.monotonic() - started))

    drift = guard.drift()
    if drift:
        print(f"\nmutation-check: TREE DRIFT — {drift} differ from the baseline "
              f"({guard.report()})", file=sys.stderr)
        return 1

    elapsed = time.monotonic() - t0
    # The timing table is diagnostic, so it prints when it is useful: on failure,
    # on request, or when the run went over the recorded budget. A per-mutation
    # table on every green run is noise nobody reads.
    over_budget = elapsed > SWEEP_BASELINE_SECONDS
    if missed or args.timing or over_budget:
        slow = sorted(durations, key=lambda d: -d[1])[:5]
        print("slowest mutations (s): " + ", ".join(f"{n}={d:.1f}" for n, d in slow))
    print(
        f"sweep {elapsed:.0f}s over {planted} mutations "
        f"(recorded baseline {SWEEP_BASELINE_SECONDS:.0f}s)"
        + ("  OVER BUDGET" if over_budget else "")
    )
    print(f"planted={planted} caught={caught} missed={len(missed)}")
    if missed:
        print("mutation-check FAILED — the suite does not catch:")
        for name in missed:
            entry = next(m for m in MUTATIONS if m.name == name)
            print(f"  - {name}: {entry.defect}")
        print("\nEither the tests are missing, or the mutation is equivalent to "
              "the current code. An equivalent mutant (deleting a redundant "
              "branch) is not a suite gap: fix the constant it should have "
              "pinned, or delete the entry.")
        return 1
    print("mutation-check OK: every planted defect was caught")
    return 0


if __name__ == "__main__":
    sys.exit(main())
