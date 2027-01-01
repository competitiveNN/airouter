#!/usr/bin/env bash
# Sync airouter config.yaml with the live free-model list.
# 1. fetch-free-models.py fetches/enriches the model list -> /tmp/free-models.json
# 2. regenerate_config.py rewrites config.yaml placing models in the right chains
# 3. config is validated; on failure the previous config is restored
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

# Where the fetched list lands. /tmp is the documented default, but this host
# mounts it read-only, so a nightly sync that cannot write there needs a place
# that exists: the first writable directory wins, and MODELS_JSON always wins
# over all of them. Never the repository: the list is a build artifact, not
# source. The regeneration step below is handed the same path, because reading
# a stale /tmp copy while the fetch wrote elsewhere is how a config ends up
# describing models that ended weeks ago.
MODELS_JSON="${MODELS_JSON:-}"
if [ -z "$MODELS_JSON" ]; then
  for d in /tmp "${TMPDIR:-}" "$HOME/.cache"; do
    if mkdir -p "$d" 2>/dev/null && [ -w "$d" ]; then
      MODELS_JSON="$d/free-models.json"
      break
    fi
  done
fi
if [ -z "$MODELS_JSON" ]; then
  echo "[sync] ERROR: no writable directory for the fetched model list; set MODELS_JSON" >&2
  exit 1
fi
BACKUP1="$PROJECT_DIR/config.yaml.bak"
BACKUP2="$PROJECT_DIR/config.yaml.bak2"

# Provider API keys for the fetch script (NVIDIA, AA enrichment, ...)
if [ -f "$PROJECT_DIR/.envrc" ]; then
    set -a
    # shellcheck disable=SC1091
    source "$PROJECT_DIR/.envrc"
    set +a
fi

# regenerate_config.py and validate-config.py parse YAML, and a bare `python3`
# on this host is the distro interpreter, which ships without pyyaml (it was
# 3.15 with no pip). The sync used to depend on whichever python3 systemd
# resolved to; when that lost pyyaml the regeneration step died and restored the
# previous config every night without anyone noticing. Pick an interpreter that
# can actually import yaml, and fail loudly if there is none.
PYTHON="${SYNC_PYTHON:-}"
if [ -z "$PYTHON" ]; then
    for candidate in "$PROJECT_DIR/.venv/bin/python" "$HOME/.venvs/airouter/bin/python"; do
        if [ -x "$candidate" ] && "$candidate" -c 'import yaml' 2>/dev/null; then
            PYTHON="$candidate"
            break
        fi
    done
fi
if [ -z "$PYTHON" ]; then
    PYTHON=python3
fi
if ! "$PYTHON" -c 'import yaml' 2>/dev/null; then
    echo "[sync] ERROR: $PYTHON cannot import pyyaml; set SYNC_PYTHON to an interpreter that can" >&2
    exit 1
fi
echo "[sync] using python: $PYTHON"

echo "[sync] fetching free model list..."
# --probe-auto calls the chain terminator (opencode big-pickle)
# big-pickle) with one real 1-token completion each and records a live/dead/
# unknown verdict in the model list. ENABLE_OPENCODE_PROBE=1 additionally
# live-verifies every free OpenCode candidate so only endpoints the gateway can
# actually serve enter the fallback chains; dead ones (4xx refusals) are
# rejected before they reach config.yaml, and verified-live ones are protected
# from stale permanent-blacklist entries. regenerate_config.py acts on the
# verdicts: it never writes a refused terminator, and treats "no verdict"
# (a 429, a 5xx, a timeout) as no evidence at all. Two extra calls per run
# for the terminators, plus one probe per OpenCode candidate.
#
# --refresh-nim-specs re-reads the context length from every NVIDIA NIM
# model's dedicated page on the NVIDIA NIM website (build.nvidia.com) instead
# of reusing the cached values. The NIM listing only publishes a context
# window for a handful of models and calls it `context_window`, so without
# this the rest of the fleet kept the hard-coded family table, which
# understated most of it (kimi-k3.1-pro: 262144 on the table, 1048576 on its
# model page). The pages are read as the Markdown the site publishes for them
# (models.md, then one page per model), not through the JSON API behind them:
# that API throttled and 404'd on spellings it had served before. The cache
# lives for a day and this job runs once a day, so a cached snapshot would be
# a day stale at best; the flag makes the nightly run publish what the model
# pages say today. The refreshed values land in
# config.yaml through regenerate_config.py below (rule 11 checks them against
# the model list).
# --refresh-scores bypasses the 24h AA / arena intelligence caches so a score
# that was re-adjusted upstream (benchmarks get harder, leaderboards recalibrated)
# is picked up on this run instead of lingering until the cache expires. A failed
# refresh falls back to the last valid snapshot; it never empties the enrichment.
ENABLE_OPENCODE_PROBE=1 "$PYTHON" "$PROJECT_DIR/src/fetch_free_models/fetch-free-models.py" --json --probe-auto \
    --refresh-nim-specs --refresh-scores --guess-intelligence --save "$MODELS_JSON"

# Multi-backup rotation: maintain config.yaml.bak and config.yaml.bak2
# Only create backups if config.yaml content differs from existing backups
# to avoid clobbering with identical/empty configs during spammy sync runs.
if [ -f "$PROJECT_DIR/config.yaml" ]; then
    # Rotate: config.yaml.bak2 <- config.yaml.bak <- config.yaml (if content differs)
    if [ -f "$BACKUP2" ] && cmp -s "$BACKUP1" "$BACKUP2" 2>/dev/null; then
        # BACKUP1 and BACKUP2 are identical, no need to rotate
        :
    elif [ -f "$BACKUP1" ] && cmp -s "$PROJECT_DIR/config.yaml" "$BACKUP1" 2>/dev/null; then
        # Current config identical to BACKUP1, no backup needed
        :
    else
        # Content differs - rotate backups
        [ -f "$BACKUP1" ] && cp "$BACKUP1" "$BACKUP2"
        cp "$PROJECT_DIR/config.yaml" "$BACKUP1"
        echo "[sync] backed up config.yaml (rotation)"
    fi
else
    echo "[sync] WARNING: config.yaml not found, skipping backup" >&2
fi

echo "[sync] regenerating config.yaml..."
# regenerate_config.py, NOT a coding agent. This step used to shell out to
# `maki` with scripts/sync-instruction.txt, and that was wrong in four
# independent ways, each of which had already broken the sync in production:
#
#  1. The `maki` on PATH is a wrapper that always injects --yolo, and the
#     invocation passed it again, so clap refused:
#       error: the argument '--yolo' cannot be used multiple times
#  2. With that fixed, the instruction text passed as an argument died on the
#     first word, because `maki [OPTIONS] [PROMPT] [COMMAND]` parses the first
#     positional as a subcommand and the file opens "Task: regenerate ...":
#       error: unexpected argument 'regenerate' found
#  3. With that fixed too, the step actually ran -- and took longer than the
#     unit's TimeoutStartSec, so the sync was killed at 30 minutes and had to
#     restore. Measured: 8.4s of CPU across 30 minutes of wall clock, i.e. it
#     was mostly idle, and 1G peak RSS.
#  4. A scheduled sync that drives a coding agent makes GIT COMMITS as a side
#     effect. A nightly model sync must not be able to commit to the repo.
#
# regenerate_config.py implements rules 3-11 and 12 directly and is the procedure
# AGENTS.md documents for exactly this. It takes ~0.1s, is deterministic (same
# input, same output, every run), and creates no commits. The rules live in
# scripts/sync-instruction.txt, which scripts/check-rules.py and
# scripts/test_regenerate_config.py still read, so they stay in one place.
#
# What the fetcher cannot know is whether the GATEWAY can still use an endpoint:
# a provider listing says a model is free while real traffic is refused (a 402
# billing response, a 403 free-tier error, a 404 on a deleted function). No
# provider API reports that class of failure. It is recorded in cooldowns.db,
# which the daemon owns and acts on at request time -- the cooldown is the
# backoff, and the sync does not second-guess it.
if ! "$PYTHON" "$PROJECT_DIR/src/regenerate_config.py" --write --models "$MODELS_JSON"; then
    echo "[sync] ERROR: regeneration failed, restoring previous config" >&2
    cp "$BACKUP1" "$PROJECT_DIR/config.yaml"
    exit 1
fi

echo "[sync] validating config..."
if ! "$PYTHON" "$PROJECT_DIR/scripts/validate-config.py"; then
    echo "[sync] ERROR: invalid config, restoring previous one" >&2
    cp "$BACKUP1" "$PROJECT_DIR/config.yaml"
    exit 1
fi

# Structural validity is not the same as obeying the distribution rules, and
# only the second one needs the model list — which step 1 just wrote, so this is
# the one place the rules are enforced against real data instead of asserted
# from a transcript. Key-group completeness (the nvidia trio / commandcode
# pair), the auto-fallback terminator, vision+intelligence sync against the
# fetched records, and dead/invented ids all fail the sync here.
echo "[sync] checking distribution rules against $MODELS_JSON..."
if ! "$PYTHON" "$PROJECT_DIR/scripts/check-rules.py" \
        --config "$PROJECT_DIR/config.yaml" --models "$MODELS_JSON"; then
    echo "[sync] ERROR: config violates the distribution rules, restoring previous one" >&2
    cp "$BACKUP1" "$PROJECT_DIR/config.yaml"
    exit 1
fi

echo "[sync] config.yaml updated successfully"

# Commit and push any tracked files the sync changed. The nightly sync
# regenerates config.yaml (which is gitignored and never committed) and may
# update first-seen-cache.json when a new model appears or a month passes
# without a listing. Only tracked files are committed; config.yaml and
# cooldowns.db stay out of the tree by design.
if git -C "$PROJECT_DIR" diff --quiet -- first-seen-cache.json blacklisted-models.json intelligence-guess-cache.json; then
    echo "[sync] first-seen-cache.json unchanged, nothing to commit"
else
    echo "[sync] committing updated caches..."
    # Identify ourselves for the commit (systemd units have no user context).
    git -C "$PROJECT_DIR" config user.name "${SYNC_GIT_USER:-airouter-sync}"
    git -C "$PROJECT_DIR" config user.email "${SYNC_GIT_EMAIL:-airouter-sync@localhost}"
    git -C "$PROJECT_DIR" add first-seen-cache.json blacklisted-models.json intelligence-guess-cache.json
    git -C "$PROJECT_DIR" commit -m "sync: update cache state from $(date +%F)" >/dev/null
    echo "[sync] pushing commit..."
    # Refresh the remote-tracking ref so --force-with-lease has a baseline to
    # compare against. This repo has a single operator (the sync service), so
    # after filter-repo rewrote every commit hash when config.yaml was purged
    # from history, local master and origin/master no longer share an ancestor.
    # --force-with-lease then aborts if someone else pushed to origin in the
    # meantime, which is safer than a bare --force.
    git -C "$PROJECT_DIR" fetch origin >/dev/null
    git -C "$PROJECT_DIR" push --force-with-lease origin HEAD:master
    echo "[sync] commit pushed"
fi
