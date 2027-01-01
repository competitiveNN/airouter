#!/usr/bin/env bash
# Run every check in this repository, under a lock. The stages read-only
# relative to the working tree run CONCURRENTLY; the ones that write into it
# do not. See "WHY THE READ-ONLY STAGES RUN CONCURRENTLY" below for the
# partition and for what it is allowed to cost.
#
# PROFILES
#
# Two profiles, because agents run this script constantly and the full suite
# costs ~25 minutes of wall time (measured 2026-12-09 on this host: go test
# 310s, go test -race 318s, chaos 245s, opencode-routing-selftest 268s and
# config pytest 359s dominate; the whole thing is ~25min of wall time):
#
#   fast (DEFAULT) <30s  -- the critical path: tree fingerprint, build, vet,
#                           gofmt, a curated Go subset covering the gateway's
#                           core invariants (failover, SSE ordering, priority
#                           scoring, cycle exhaustion, dashboard ranking), the
#                           shell lints, config rules, and the gate's own
#                           integrity suite (scripts/test_gate_invariants.py),
#                           which validates this script's accounting machinery.
#   full                 -- EVERYTHING in the fast profile plus the full Go
#                           suites (-count=1 and -race), chaos load, the
#                           opencode routing selftest and every exclusive
#                           tree-writing stage (doc-verify, mutation-check,
#                           recovery-check, config pytest, sse-negative-check),
#                           and the live OpenCode routing check.
#
# Run `bash scripts/gate.sh` for fast, `bash scripts/gate.sh full` (or
# GATE_PROFILE=full bash scripts/gate.sh) for the complete suite. The full
# profile is what CI-grade confidence requires; fast is what a working agent
# needs between every edit. Nothing is silently dropped: fast prints the
# number of stages deferred to full, and the accounting guard still compares
# what actually ran against what this profile registered.
#
# Exit code semantics are IDENTICAL across profiles: 0 pass, 1 fail, 2 gate
# could not run, 3 invalid (tree changed mid-run). The only difference is
# which stages execute — and the summary says so.
#
# WHY THIS EXISTS
#
# Verification in this repository used to be ad-hoc: a shell one-liner in a
# background nohup job, retyped each time, with the results appended to a log.
# That arrangement produced three FALSE failures in one session -- the
# attribution self-test, the recovery self-test, and the attribution check all
# reported red while the code was fine.
#
# The cause was not a flaky test. It was a gate and a mutation probe running at
# the same time: the probe was deliberately reverting a fix to confirm a new
# assertion could fail, the gate read the tree mid-revert, and reported the
# deliberate damage as a regression. Nothing was wrong with the code and
# everything was wrong with the signal.
#
# Two things follow, and this script exists to enforce both:
#
#   1. Only one verification run may be in flight at a time. `flock` takes an
#      exclusive lock, so a second run waits instead of interleaving.
#   2. Nothing may modify the tree while a run is in flight. That cannot be
#      locked away from an external editor, so it is stated plainly here and
#      the run records the tree's hash at the start and checks it at the end. A
#      tree that changed underneath a run is reported as INVALID, not as a
#      failure -- the results describe a repository state that no longer exists,
#      and treating them as a pass or a fail is equally wrong.
#
# Exit 0 = every check passed and the tree did not change during the run.
# Exit 1 = at least one check failed.
# Exit 2 = the gate could not run (missing tool, lock unavailable).
# Exit 3 = the tree changed while the run was in progress; results are void.
set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
P="gate:"

# ---- A WRITABLE SCRATCH AND GO BUILD CACHE --------------------------------
#
# Every stage writes: the gate's own locks and batch dirs, go build's cache and
# temp files, the smoke stages' sockets. This host mounts /tmp read-only and
# $HOME/.cache (where `go env GOCACHE` and GOTMPDIR point) with it, so a bare
# run dies at "creating work dir" and at mktemp -- a gate that cannot run says
# nothing about the code. Fall back to /dev/shm, never to the repository: a
# build cache inside the worktree changes the tree the fingerprint at the end
# of this run has to hold still, and a tree that moved voids the whole run.
# The operator may still override any of these; the fallback only fires when
# the inherited value is unwritable.
_gate_scratch() {
  for d in /dev/shm "${TMPDIR:-}" "$HOME/.cache"; do
    [ -n "$d" ] || continue
    if mkdir -p "$d/airouter-gate" 2>/dev/null && [ -w "$d/airouter-gate" ]; then
      # The scratch dir must be able to execute helper programs: the fuzz
      # self-test builds an executable `go` stub there, and a noexec mount
      # (such as /dev/shm on this host) would make every one of those stubs
      # fail with EACCES even though the rest of the stage looks green.
      _probe="$d/airouter-gate/.execprobe.$$"
      if printf '#!/bin/sh\nexit 0\n' > "$_probe" 2>/dev/null && chmod +x "$_probe" 2>/dev/null && "$_probe" 2>/dev/null; then
        rm -f "$_probe"
        printf '%s\n' "$d/airouter-gate"
        return 0
      fi
      rm -f "$_probe"
    fi
  done
  return 1
}

if ! SCRATCH="$(_gate_scratch)"; then
  echo "$P cannot find a writable temp directory; set TMPDIR" >&2
  exit 2
fi
export TMPDIR="$SCRATCH"
GO_CACHE=""
if command -v go >/dev/null 2>&1; then
  GO_CACHE="$(go env GOCACHE 2>/dev/null || true)"
fi
if [ -z "$GO_CACHE" ] || ! mkdir -p "$GO_CACHE" 2>/dev/null || [ ! -w "$GO_CACHE" ]; then
  export GOCACHE="$TMPDIR/go-cache"
  mkdir -p "$GOCACHE" 2>/dev/null || true
fi
export GOTMPDIR="${GOTMPDIR:-$TMPDIR}"

LOCK="${TMPDIR}/airouter-gate.lock"

# ---- PROFILE ---------------------------------------------------------------
#
# fast (default) or full. The profile is chosen by the first argument or by
# GATE_PROFILE in the environment; the argument wins, because an explicit
# argument is the more immediate statement of intent. An unknown profile is a
# refusal (exit 2), never a silent fallback to fast: a run that quietly did
# less than the operator asked for is the same failure as a stage that quietly
# stopped running, and this script exists to prevent exactly that.
GATE_PROFILE="${GATE_PROFILE:-fast}"
case "${1:-}" in
  "") : ;;
  fast|full) GATE_PROFILE="$1" ;;
  *) echo "$P unknown profile '$1' (expected 'fast' or 'full')" >&2; exit 2 ;;
esac
# Serialises the stages that pick their OWN listening port. Not the gate: the
# gate's own lock is held for the whole run. This one is narrower, and its only
# job is to keep two port-picking stages from being handed the same port.
PORT_LOCK="${TMPDIR}/airouter-gate-ports.lock"

# Go is not always on PATH by default here; /usr/bin/go has been the wrong one.
if ! command -v go >/dev/null 2>&1 && [ -x /usr/lib/golang/bin/go ]; then
  PATH="/usr/lib/golang/bin:$PATH"
  export PATH
fi

for t in git python3 go flock; do
  command -v "$t" >/dev/null 2>&1 || { echo "$P $t not found" >&2; exit 2; }
done

# The config stages need pyyaml and pytest. The distro `python3` on this host is
# a bare interpreter (3.15, no pip, no site-packages for either), so invoking it
# directly made `config rules check`, `config pytest` and `mutation-check` fail
# with ModuleNotFoundError -- a red gate that says nothing about the code. Pick
# an interpreter that can import both, preferring a project venv, and fall back
# to python3 so the error names the real problem if none is available.
PYTHON="${GATE_PYTHON:-}"
if [ -z "$PYTHON" ]; then
  for candidate in "$REPO/.venv/bin/python" "$HOME/.venvs/airouter/bin/python"; do
    if [ -x "$candidate" ] && "$candidate" -c 'import yaml, pytest' 2>/dev/null; then
      PYTHON="$candidate"
      break
    fi
  done
fi
if [ -z "$PYTHON" ]; then
  PYTHON=python3
fi
if ! "$PYTHON" -c 'import yaml, pytest' 2>/dev/null; then
  echo "$P $PYTHON cannot import pyyaml and pytest; set GATE_PYTHON to an interpreter that can" >&2
  exit 2
fi

tree_fingerprint() {
  # HEAD plus the full worktree state. `git status` covers staged, unstaged and
  # untracked; hashing it catches a revert-and-restore cycle only if the content
  # differs, which is the case that matters.
  #
  # KNOWN LIMIT: this compares the tree at the START with the tree at the END.
  # It cannot see a write that happens DURING the run and is then reverted, and
  # that is not hypothetical. On 2026-09-30 five consecutive stages failed —
  # go test, go test -race, config pytest, mutation-check, config rules check —
  # all of them reading config.yaml, while config.yaml was rewritten at 19:04 and
  # restored at 19:05 to content byte-identical to config.yaml.bak. The
  # fingerprint matched at both ends, so the run was reported as ordinary
  # failures rather than INVALID RUN, and every stage passed on a re-run.
  #
  # The writer was NOT identified. `scripts/sync-models.sh` is the only thing
  # that creates config.yaml.bak, and a backup surviving means it exited without
  # reaching its `rm -f`; but the timer was inactive and no sync process was
  # running when the evidence was collected. Do not repeat the guess I did: two
  # other maki sessions were live on this machine, and I attributed the write to
  # one of them without checking its cwd. Both were elsewhere (`.config/maki`
  # and a different project). Check `readlink /proc/<pid>/cwd` before blaming a
  # process.
  #
  # The flock below serializes GATE runs against each other. It does not stop any
  # other writer. If stages fail in a cluster that all read one file, suspect a
  # concurrent writer before suspecting the code, and check mtimes before
  # re-running: a file whose mtime is older than the run was not touched by it.
  { git -C "$REPO" rev-parse HEAD; git -C "$REPO" status --porcelain -uall; } \
    | git hash-object --stdin 2>/dev/null || echo unknown
}

# Take the lock. The lock is on the file descriptor, so it is released on exit
# even if this script is killed; nothing has to clean up after a crash.
exec 9>"$LOCK" || { echo "$P cannot open $LOCK" >&2; exit 2; }
if ! flock -n 9; then
  echo "$P another verification run holds the lock; waiting..."
  flock 9 || { echo "$P could not acquire $LOCK" >&2; exit 2; }
fi

START_FP=$(tree_fingerprint)
[ "$START_FP" = "unknown" ] && { echo "$P cannot fingerprint the tree" >&2; exit 2; }

# Snapshot the mtimes of tracked paths, for DIAGNOSIS only. Deliberately NOT an
# invalidation rule: measured on 2026-09-30, a clean run of the `config pytest`
# stage alone advances the mtime of three tracked sources
# (fetch-free-models.py, regenerate_config.py, scripts/test_regenerate_config.py)
# with byte-identical content, and a full run advances five (those plus
# dist/README.md and proxy.go). A "mtime advanced => INVALID RUN" check would
# therefore fire on every single run, which is worse than no check at all.
#
# What it buys instead: when the run IS already void on content, this names which
# paths were rewritten, which is the difference between a triage that starts at
# the right file and one that starts by guessing. Written to $TMPDIR, never into
# the repository, for the reason the routing log is out of tree.
MTIME_SNAP="${TMPDIR}/airouter-gate-mtimes.$$"
tracked_mtimes() {
  # The `cd` is load-bearing, not decoration. `git -C "$REPO" ls-files` emits
  # paths RELATIVE to $REPO, but `xargs stat` resolves them against the current
  # working directory -- so run the pipeline inside $REPO. Without it, stat
  # cannot statx the files, the snapshot comes back EMPTY, `[ -s "$MTIME_SNAP" ]`
  # is false, and the diagnostic on the INVALID RUN path silently never fires.
  # It "worked" only because the gate is normally invoked from the repo root,
  # which is the worst possible property for a diagnostic that exists to be
  # trusted. Caught by test_invalid_run_names_the_paths_that_were_rewritten, which
  # drives this function from a temp repo whose CWD is not the repo.
  #
  # %.9Y (nanoseconds), not %Y (seconds). With second resolution a file that is
  # rewritten and restored inside the same second is indistinguishable from one
  # that was never touched -- and that is PRECISELY the write-then-restore case
  # this diagnostic exists to name. Measured: with %Y the snapshot of a file
  # rewritten 1.2s later was byte-identical, and the diagnostic stayed silent.
  ( cd "$REPO" && git ls-files -z 2>/dev/null \
      | xargs -0 -r stat -c '%.9Y %n' -- 2>/dev/null | sort )
}
tracked_mtimes >"$MTIME_SNAP" 2>/dev/null || :

# ---- WHERE A STAGE'S VERDICT COMES FROM ----------------------------------
#
# A stage's result is either (a) printed by the helper that ran it, or (b)
# recorded by a background job and replayed by gate_batch_end. Both paths must
# produce the SAME line and the SAME counter, because the accounting guard at
# the end of this file compares a total against a grep of the registrations
# and nothing else. A batch that printed green while counting nothing would
# read as a clean run of nothing, which is the failure this whole script
# exists to prevent.
#
# So the batch path does not have its own verdict logic. It records the exit
# status and the captured output to a file, and gate_report re-applies exactly
# the three helpers' rules to them. The rules are still in one place: here.

# GATE_BATCH_DIR is non-empty while a batch is open. Set to "" the helpers run
# the stage INLINE and print its verdict immediately, which is the shape
# scripts/test_gate_invariants.py extracts and drives with a synthetic stage
# table. Keep that path the default: the tests must be able to run a table
# without the batch, and the batch must not be able to change what a verdict
# MEANS.
GATE_BATCH_DIR=""
GATE_BATCH_NAMES=()
GATE_BATCH_MODES=()
GATE_BATCH_PIDS=()
GATE_BATCH_RUNNING=0
# How many stages may run at once. Bounded rather than unbounded because the
# machine this runs on is not guaranteed to have a core to spare: measured on
# 2026-10-20 the go test stages alone used a thread each and the host was
# already carrying its own load. Unbounded parallelism turns "the gate is
# faster" into "the gate is sometimes red for no reason".
GATE_BATCH_MAX="${GATE_BATCH_MAX:-6}"

# gate_defer <mode> <name> <cmd...>  mode: exit | live | empty
#
# Forks the stage and records its exit status and captured output. The wait is
# throttled here rather than at the joiner, so a long batch never holds more
# than GATE_BATCH_MAX live stages.
gate_defer() {
  local mode="$1" name="$2"; shift 2
  while [ "$GATE_BATCH_RUNNING" -ge "$GATE_BATCH_MAX" ]; do
    wait -n 2>/dev/null || true
    GATE_BATCH_RUNNING=$((GATE_BATCH_RUNNING - 1))
  done
  local idx=${#GATE_BATCH_NAMES[@]}
  GATE_BATCH_NAMES+=("$name")
  GATE_BATCH_MODES+=("$mode")
  (
    _batch_dir="$GATE_BATCH_DIR"
    unset GATE_BATCH_DIR GATE_BATCH_NAMES GATE_BATCH_MODES GATE_BATCH_PIDS GATE_BATCH_RUNNING

    out=$("$@" 2>&1); got=$?
    printf '%s\n' "$got" > "$_batch_dir/$idx.rc" 2>/dev/null
    printf '%s' "$out" > "$_batch_dir/$idx.out" 2>/dev/null
  ) &
  GATE_BATCH_PIDS+=("$!")
  GATE_BATCH_RUNNING=$((GATE_BATCH_RUNNING + 1))
}

gate_batch_begin() {
  GATE_BATCH_DIR="$(mktemp -d "${TMPDIR}/airouter-gate-batch.XXXXXX")" || {
    echo "$P cannot create a batch directory; running serially" >&2
    GATE_BATCH_DIR=""
    return 1
  }
  GATE_BATCH_NAMES=()
  GATE_BATCH_MODES=()
  GATE_BATCH_PIDS=()
  GATE_BATCH_RUNNING=0
  # A batch interrupted by a signal must not leave stages running: they outlive
  # this shell, keep whatever they were doing to the tree, and the next run's
  # fingerprint sees it. The trap is removed again in gate_batch_end.
  trap 'gate_batch_kill' EXIT
}

gate_batch_end() {
  local i n=0
  if [ ${#GATE_BATCH_PIDS[@]} -gt 0 ]; then
    n=${#GATE_BATCH_PIDS[@]}
    for ((i = 0; i < n; i++)); do
      wait "${GATE_BATCH_PIDS[$i]}" 2>/dev/null || true
    done
    # Replay in REGISTRATION order, so the printed order and the counter
    # below are exactly what a serial run of the same registrations gives.
    for ((i = 0; i < n; i++)); do
      gate_report "${GATE_BATCH_MODES[$i]}" "${GATE_BATCH_NAMES[$i]}" "$i"
    done
  fi
  if [ -n "$GATE_BATCH_DIR" ]; then
    rm -rf "$GATE_BATCH_DIR" 2>/dev/null
  fi
  trap - EXIT
  GATE_BATCH_DIR=""
  GATE_BATCH_NAMES=()
  GATE_BATCH_MODES=()
  GATE_BATCH_PIDS=()
  GATE_BATCH_RUNNING=0
}

# gate_report <mode> <name> <idx> -- the verdict, replayed.
#
# The mode names match the helper that registered the stage, not a new
# category, so a stage cannot acquire a verdict this script does not already
# apply somewhere.
gate_report() {
  local mode="$1" name="$2" idx="$3"
  local out got
  got=$(cat "$GATE_BATCH_DIR/$idx.rc" 2>/dev/null || echo 1)
  out=$(cat "$GATE_BATCH_DIR/$idx.out" 2>/dev/null || true)
  case "$mode" in
    empty)
      if [ -z "$out" ]; then
        PASSED=$((PASSED + 1))
        printf '  PASS  %s\n' "$name"
      else
        FAILED=$((FAILED + 1))
        FAILED_NAMES="$FAILED_NAMES $name"
        printf '  FAIL  %s (expected no output)\n' "$name"
        printf '%s\n' "$out" | head -5 | sed 's/^/          | /'
      fi
      ;;
    # run_live: exit 77 is a SKIP, not a failure.
    live)
      if [ "$got" -eq 0 ]; then
        PASSED=$((PASSED + 1))
        printf '  PASS  %s\n' "$name"
      elif [ "$got" -eq 77 ]; then
        SKIPPED=$((SKIPPED + 1))
        SKIPPED_NAMES="$SKIPPED_NAMES $name"
        printf '  SKIP  %s (could not be evaluated here; reason below)\n' "$name"
        printf '%s\n' "$out" | tail -2 | sed 's/^/          | /'
      else
        FAILED=$((FAILED + 1))
        FAILED_NAMES="$FAILED_NAMES $name"
        printf '  FAIL  %s\n' "$name"
        printf '%s\n' "$out" | tail -5 | sed 's/^/          | /'
      fi
      ;;
    # run: zero passes, anything else fails.
    *)
      if [ "$got" -eq 0 ]; then
        PASSED=$((PASSED + 1))
        printf '  PASS  %s\n' "$name"
      else
        FAILED=$((FAILED + 1))
        FAILED_NAMES="$FAILED_NAMES $name"
        printf '  FAIL  %s\n' "$name"
        printf '%s\n' "$out" | tail -3 | sed 's/^/          | /'
      fi
      ;;
  esac
}

# A batch interrupted by a signal must not leave stages running: they outlive
# this shell, keep the tree mutating, and the next run's fingerprint sees it.
# shellcheck disable=SC2329
gate_batch_kill() {
  trap - EXIT
  if [ -n "${GATE_BATCH_DIR:-}" ] && [ ${#GATE_BATCH_PIDS[@]} -gt 0 ]; then
    local p
    for p in "${GATE_BATCH_PIDS[@]}"; do
      kill "$p" 2>/dev/null || true
    done
  fi
  if [ -n "${GATE_BATCH_DIR:-}" ]; then
    rm -rf "$GATE_BATCH_DIR" 2>/dev/null
  fi
  GATE_BATCH_DIR=""
}

PASSED=0
FAILED=0
SKIPPED=0
SKIPPED_NAMES=""
FAILED_NAMES=""
# Stages this profile did NOT run because they belong to the other one.
#
# This is a fourth counter, and it exists so that "not run" is a REPORTED
# outcome rather than an absence. A fast run that ran 14 stages out of 26 must
# not read like a run that ran 14 stages out of 14 -- the difference between
# those two is the entire difference between a fast gate and a full one, and a
# summary that hides it makes the fast profile indistinguishable from a gate
# whose expensive stages had quietly stopped working.
#
# The accounting guard below adds DEFERRED to the three verdict counters, so
# every registered stage is still accounted for in every profile: a stage can
# be skipped, failed or deferred, but it cannot vanish.
DEFERRED=0
DEFERRED_NAMES=""
# Every stage is registered by one of exactly three helpers (or their
# _full-profile variants), and each of them increments exactly one of the
# counters above. The total is asserted at the end, because a fourth helper
# added later without a counter bump -- or one whose counter is bumped in only
# one of its branches -- makes stages vanish from the accounting while still
# running. The results would read complete and be short a stage, which is the
# same shape as a check that silently stopped running.
# Every stage is registered through one of the helpers below, and the count
# includes the full-profile wrappers: a stage registered with run_full() is
# registered all the same, and in the fast profile it is DEFERRED rather than
# run. Counting only the bare helpers would make the total shrink with the
# profile, and the accounting guard would then compare a fast run's 14
# accounted stages against a 26-stage expectation -- an accounting mismatch
# that is really just a profile difference, and a guard that cries wolf is a
# guard nobody reads.
REGISTERED=$(grep -cE '^(run |run_live |fmt_ok |run_full |run_live_full |fmt_ok_full )"' "$0")

# run <name> <command...>
run() {
  local name="$1"; shift
  if [ -n "${GATE_BATCH_DIR:-}" ]; then
    gate_defer exit "$name" "$@"
    return 0
  fi
  local out got
  out=$("$@" 2>&1); got=$?
  if [ "$got" -eq 0 ]; then
    PASSED=$((PASSED + 1))
    printf '  PASS  %s\n' "$name"
  else
    FAILED=$((FAILED + 1))
    FAILED_NAMES="$FAILED_NAMES $name"
    printf '  FAIL  %s\n' "$name"
    # Show enough of the failure to act on, and no more: a self-test prints its
    # own per-assertion detail, and dumping 40 lines of it here buries the
    # other 21 results.
    printf '%s\n' "$out" | tail -3 | sed 's/^/          | /'
  fi
}

fmt_ok() {
  # A check whose success is the ABSENCE of output, not a zero status.
  local name="$1"; shift
  if [ -n "${GATE_BATCH_DIR:-}" ]; then
    gate_defer empty "$name" "$@"
    return 0
  fi
  local out
  out=$("$@" 2>&1)
  if [ -z "$out" ]; then
    PASSED=$((PASSED + 1))
    printf '  PASS  %s\n' "$name"
  else
    FAILED=$((FAILED + 1))
    FAILED_NAMES="$FAILED_NAMES $name"
    printf '  FAIL  %s (expected no output)\n' "$name"
    printf '%s\n' "$out" | head -5 | sed 's/^/          | /'
  fi
}

# run_live <name> <command...> — a stage that needs the real provider
# credentials and network access, so it cannot run everywhere.
#
# Three states, not two, and the third is the point. A live stage that degraded
# to "pass" on a machine without credentials would be indistinguishable from one
# that actually verified the route, and that is precisely how a check stops
# being run: it looks green in every run and covers nothing. So:
#
#   exit 0  -> PASS, counted.
#   exit 77 -> SKIP, NOT counted as a pass, printed in its own colour-free
#              line and named again in the summary. A green gate on a machine
#              that skipped the live stage says so out loud.
#   other   -> FAIL, counted.
#
# A skip does not fail the run, because a checkout without provider keys is a
# legitimate state to be in. It is recorded rather than hidden.
run_live() {
  local name="$1"; shift
  if [ -n "${GATE_BATCH_DIR:-}" ]; then
    gate_defer live "$name" "$@"
    return 0
  fi
  local out got
  out=$("$@" 2>&1); got=$?
  if [ "$got" -eq 0 ]; then
    PASSED=$((PASSED + 1))
    printf '  PASS  %s\n' "$name"
  elif [ "$got" -eq 77 ]; then
    SKIPPED=$((SKIPPED + 1))
    SKIPPED_NAMES="$SKIPPED_NAMES $name"
    # Print the reason the CHECK gives, not a parenthetical this script
    # guessed. "No credentials on this machine" was the only reason exit 77
    # could ever mean when the helper was written; it stopped being the only
    # one when scripts/opencode-routing-check.sh grew a provider preflight,
    # after which a 429 FreeUsageLimitError also produced 77 -- a different
    # claim, described wrongly by a phrase saying the key was missing.
    # The two stderr lines tailed below are the reason; this line labels it.
    printf '  SKIP  %s (could not be evaluated here; reason below)\n' "$name"
    printf '%s\n' "$out" | tail -2 | sed 's/^/          | /'
  else
    FAILED=$((FAILED + 1))
    FAILED_NAMES="$FAILED_NAMES $name"
    printf '  FAIL  %s\n' "$name"
    printf '%s\n' "$out" | tail -5 | sed 's/^/          | /'
  fi
}

# ---- FULL-PROFILE STAGE HELPERS -------------------------------------------
#
# A stage that belongs to the full profile is registered through one of these
# three wrappers instead of the bare helper above. In the full profile they
# ARE the bare helper -- same verdict, same counter, same output line -- so
# there is only one implementation of what a verdict means.
#
# In the fast profile they do not run the command at all. They record that
# the stage was deferred, and the summary names how many and which.
#
# WHY NOT JUST DELETE THE STAGE
#
# Because "this check exists and did not run" and "this check does not exist"
# are different claims, and only one of them is true. A gate that prints
# "12 passed, 0 failed" for a run that executed 12 of 26 checks is a gate
# whose green line is a lie about coverage. So the fast profile says what it
# did not run, in the summary, in the same place a reader looks for the
# verdict.
#
# The wrappers deliberately share their names with the bare helpers plus a
# suffix, because scripts/test_gate_invariants.py extracts the helper
# definitions out of this file by name. A wrapper that does not share the
# shape would not be extracted, and the tests would then be testing a
# different file than the one that runs.
run_full() {
  if [ "$GATE_PROFILE" = "full" ]; then
    run "$@"
  else
    DEFERRED=$((DEFERRED + 1))
    DEFERRED_NAMES="$DEFERRED_NAMES $1"
  fi
}

fmt_ok_full() {
  if [ "$GATE_PROFILE" = "full" ]; then
    fmt_ok "$@"
  else
    DEFERRED=$((DEFERRED + 1))
    DEFERRED_NAMES="$DEFERRED_NAMES $1"
  fi
}

run_live_full() {
  if [ "$GATE_PROFILE" = "full" ]; then
    run_live "$@"
  else
    DEFERRED=$((DEFERRED + 1))
    DEFERRED_NAMES="$DEFERRED_NAMES $1"
  fi
}

echo "$P repository $REPO"
echo "$P tree $(git -C "$REPO" rev-parse --short HEAD) ($(git -C "$REPO" rev-list --count origin/master..HEAD 2>/dev/null || echo '?') unpushed)"
echo ""

# ------------------------------------------------------------------ code ----
# `go build ./...` is NOT in the batch, and it is the only stage that writes a
# file another stage then executes. It refreshes ./airouter, and
# opencode-routing-selftest copies that same binary while it stands up its
# gateway. Rewriting a binary that a concurrent process is reading is a race
# that produces a corrupt copy and a failure that has nothing to do with the
# code, and it is invisible afterwards. So the build runs first, alone, and the
# batch opens behind it.
run "go build ./..."          go build -C "$REPO/src" -o "$REPO/airouter" .

# ---- WHY THE READ-ONLY STAGES RUN CONCURRENTLY ---------------------------
#
# WHY THIS EXISTS
#
# Measured on 2026-10-20, a full SERIAL run of this file took 408s. The two Go
# test stages were 117s of that, the routing self-test 89s, and every one of
# them sat on well under a core while it waited on a subprocess. On a 20-core
# machine the gate was spending most of its wall-clock time idle, and the
# single thing that made it slow was that it ran its stages one after another.
#
# The same tree, same verdicts, run through the batch below took 193s: the
# 408s critical path compresses to the longest single stage plus the exclusive
# section, because the rest overlap. Measure it again before trusting the
# number -- it is a property of this machine's load as much as of this script.
#
# The partition below is not a guess and it is not "these look safe". It is a
# property each stage has relative to the WORKING TREE, because the whole run
# rests on one invariant: every stage sees the same repository, and the
# fingerprint at the end proves it did. A stage that writes into the tree
# breaks that invariant for anything reading the same file, and the failure it
# produces looks exactly like a defect. This repository has paid for that
# lesson at least once, in the five consecutive stages that all read one file
# while it was being rewritten (see the KNOWN LIMIT note on tree_fingerprint).
#
#   CONCURRENT -- reads the tree, writes nothing, and picks no port.
#   LOCKED, CONCURRENT -- opens port 0 and closes it to find a free port.
#     smoke_dashboard.sh and opencode-routing-selftest.sh do this, and two of
#     them handed the same port is a real failure mode: the loser takes the
#     "port already in use" refusal, which is a verdict about the machine and
#     not about the code. $PORT_LOCK serialises them against each other and
#     against nothing else, which is exactly what running them one after
#     another did.
#   EXCLUSIVE -- writes into the working tree. doc-verify-selftest rewrites
#     dist/README.md, sse-negative-check rewrites src/proxy.go, config pytest
#     rewrites three tracked sources, mutation-check plants defects, doc-verify
#     rewrites the dist bundle and patch, and recovery-check must read the
#     artifacts after that. None of them may share the run with another stage
#     that reads the same path.
#
# The verdict is unchanged. A batch writes each stage's exit status and its
# captured output to a file and replays them in registration order through the
# same rules, so the printed output and the counters are what a serial run of
# the same registrations produces. The accounting guard at the end of this file
# is what enforces that, and scripts/test_gate_invariants.py drives it.
gate_batch_begin

run "go vet ./..."           bash -c 'cd "$1/src" && go vet ./...' _ "$REPO"
fmt_ok "gofmt -l src is clean"  bash -c 'cd "$1/src" && gofmt -l .' _ "$REPO" 

# ---- THE CRITICAL GO SUBSET (fast profile) -------------------------------
#
# The full Go suite takes ~5 minutes and its -race twin another ~5. Between
# them they are 90% of the gate's wall time, and an agent that runs the gate
# after every edit pays that 10 minutes per edit.
#
# So the fast profile runs a CURATED SUBSET instead: the tests that cover the
# gateway's core invariants -- the fallback contract (no 500, ever), the SSE
# ordering contract, the priority scoring and ranking, the cycle-exhaustion
# visible failure, the dashboard's chain card, the attempt budgets and the
# session id. Measured 2026-12-09: 76 tests, 4.8s.
#
# WHAT THIS SUBSET IS NOT
#
# It is not a random sample and it is not "the tests that were fast". It is
# the set whose failure means the gateway is broken in a way a user would
# notice. A failure here is a failure of the product; a failure in a stage
# outside it is usually a failure of a harness, a fixture or a timing
# assumption -- which is why those stay in the full profile.
#
# The subset is a list of TEST NAME PREFIXES, and `go test -run` matches
# them as unanchored regular expressions. The prefixes are deliberately
# prefix-shaped rather than exact names: a new test whose name starts with
# one of them is INCLUDED automatically, so the subset cannot silently
# exclude a test that was added to a covered area.
#
# The exclusion is the expensive part. Three tests dominate the suite
# (TestBudgetExhaustionAnswersAVisibleFailure 121.8s,
# TestE2EChaoticNetworkLoad 49.5s, and three 30s stall tests), and
# `TestE2E` as a prefix would sweep them in. So the E2E entries below name
# the individual fallback contracts instead of the family.
#
# Every prefix here is checked against the Go sources by
# scripts/test_gate_invariants.py::test_the_critical_go_subset_matches_tests_that_exist,
# because `go test -run` with a pattern matching NOTHING exits 0 and takes no
# time -- a typo would make this stage a green no-op, which is the most
# expensive kind of silent failure.
GATE_CRITICAL_TESTS='TestE2E500FallbackNeverReturns500|TestE2EStreaming500FallbackNeverReturns500|TestE2EResponses500FallbackNeverReturns500|TestE2EResponsesSurfaceNeverReturns500|TestE2EResponsesSurfaceStreamingNeverReturns500|TestE2EDialRefusedNeverReturns500|TestE2EDialRefusedFailoverReasonIsTransport|TestE2EStreamingResetReplays|TestE2EFailoverReasonInstrumented|TestE2EFallbackLogLinePresent|TestE2EMidStreamFallbackLogLinePresent|TestIsRetryableForChain|TestFailoverReason|TestRouterScoreBreakdown|TestScoreNeverImproves|TestRepeatedErrorsDemoteScore|TestRecordSuccessRestoresRank|TestHostPenaltySurvives|TestDashboardChainCard|TestStreamSSE|TestSelectEndpoint|TestRouterSelectEndpoint|TestInitialPick|TestEstimateTokensFromBody|TestEstimateChatTokens|TestDefaultMaxTokens|TestBodySessionID|TestApplyAttemptTimeouts|TestFallbackBudget|TestBudgetStateAllows|TestBudgetStateScaled|TestAllDeadChainCycles|TestExhaustedSessionCycles|TestVisionChainStatus|TestUpstreamFailureMessage|TestMetricsOverflow|TestMetricsLabel|TestLabelEscape|TestHistogramInvariant|TestFullExposition|TestGoldenExpositions|TestSuccessRateIsNotPinned|TestAttemptHistoryStaysBounded|TestPersistedSaturatedRow'
run "go test -critical" bash -c 'cd "$1/src" && go test -run "$2" -count=1 ./...' _ "$REPO" "$GATE_CRITICAL_TESTS" 

# `go test` without -race and with it, because the race detector changes the
# timing and a suite that only ever runs one way has not been run both ways.
# Both are FULL-profile stages: they are the most expensive checks here, and
# the race detector's value is in catching a race that a normal run cannot
# see -- which is worth doing when something is EXPECTED to be broken, not on
# every keystroke.
run_full "go test -count=1"       bash -c 'cd "$1/src" && go test -count=1 ./...' _ "$REPO" 
run_full "go test -race -count=1" bash -c 'cd "$1/src" && go test -race -count=1 ./...' _ "$REPO" 
# Chaotic load tests are timing sensitive — the stall and mid-stream-reset
# paths rely on per-attempt timeouts that can race with the scheduler under
# heavy load. Run them five times so a per-run timing-dependent flake is
# surfaced rather than being smoothed over by a single green pass.
run_full "chaos-load-stability"  bash -c 'cd "$1/src" && go test -run "TestE2EChaotic" -count=5 -timeout=600s ./...' _ "$REPO"
# ------------------------------------------------------------ self-tests ----
run "fuzz-gate-selftest"         bash "$REPO/scripts/fuzz-gate-selftest.sh"
run "dist-freshness-selftest"    bash "$REPO/scripts/dist-freshness-selftest.sh"
run_full "recovery-check-selftest"    bash "$REPO/scripts/recovery-check-selftest.sh"
run "test-suite-selftest"        bash "$REPO/scripts/test-suite-selftest.sh"
# ---- WHY THERE ARE TWO ROUTING STAGES. DO NOT COLLAPSE THEM. ----
#
# `opencode-routing-selftest` and `live opencode routing` are not a duplicate
# pair and their similar sizes are coincidence. They have different upstreams,
# different credentials and different claims:
#
#   selftest — 127.0.0.1 via scripts/fake-opencode-upstream.py, dummy key.
#               Claims the CHECK's own guards hold: fixture validation, the
#               port pre-flight, the retry predicate and budget, the
#               provider pinning, and that each of those can fail.
#   live     — https://opencode.ai/zen/v1, the real key from .envrc.
#               Claims ROUTING works: four profiles, each adding a session on
#               the expected provider and model, streamed and non-streamed.
#
# Neither can stand in for the other. The fake cannot prove anything about
# opencode.ai, and the live stage exits 77 (SKIP) without a credential — so on
# a keyless machine or in CI it covers nothing, and a neutered live check would
# be found only by someone holding a key. That is why the hermetic one exists and
# why it is the one that runs the fault injection.
#
# If you are tempted to merge them into "one routing stage", note that the
# merged version would either need a key to run at all, or would stop testing
# the live provider. Neither is the same check.
#
# The selftest proves the LIVE check's guards can fail: it is hermetic (it stands
# the real gateway up against a fake upstream on loopback, with a dummy key), so
# it runs everywhere.
run_full "opencode-routing-selftest"  flock -x "$PORT_LOCK" bash "$REPO/scripts/opencode-routing-selftest.sh"
run "shell-lint"                 bash "$REPO/scripts/shell-lint.sh"
run "shell-lint-control"         bash "$REPO/scripts/shell-lint-control.sh"

# ---------------------------------------------------------------- end-to-end ----
# The Go suite proves the dashboard's ring, query and handlers behave in
# synthetic conditions; this proves the WIRING, which is where the dashboard
# was actually broken: the route registration in main.go, token recording
# reaching all four response paths, the ring actually ticking, and cooldowns
# reaching the chain-status panel. It is hermetic (fake upstream on loopback,
# dummy key) so it needs nothing this machine might not have, and it is
# therefore an ordinary stage rather than a `run_live` one.
#
# It does not perturb the tree: the config and the built binary both live in a
# mktemp dir, and the log it writes goes there too. The fingerprint comparison
# at the end of this script is what would catch it if that ever stopped being
# true — a log file inside the repo would show up as an untracked path and turn
# every subsequent run into INVALID RUN (exit 3).
run_full "smoke dashboard" flock -x "$PORT_LOCK" bash "$REPO/scripts/smoke_dashboard.sh"

# The chat page is the other surface the Go suite cannot reach. Every chat
# assertion in chat_test.go is a string pin on the chatHTML constant, which
# has no way to tell "the line exists" from "the line runs": the benchmark
# once persisted fine in code and never reached the chat history, and every
# pin stayed green. This runs the page's own script in node, against the real
# gateway and a fake upstream on loopback, and asserts the persistence and
# context contracts end to end -- including the reload, which is what the
# original bug actually broke.
#
# Same hygiene as the dashboard stage: it picks its own ports, so it takes
# $PORT_LOCK, and it writes nothing into the tree (config, built binary and
# log all live in a mktemp dir), so the fingerprint stays clean.
run_full "smoke chat" flock -x "$PORT_LOCK" bash "$REPO/scripts/smoke_chat.sh"

# ------------------------------------------------------------------ dist ----
# Stale-artifact detection for the generated handoff. The audit findings
# layer that used to sit here was removed: its input was docs/audit.md, an
# ephemeral audit artifact, and no audit file is ever committed.
run "dist-freshness-check"    bash "$REPO/scripts/dist-freshness-check.sh"
# The distribution rules the nightly model sync is supposed to follow, checked
# against the fetched model list: key-group completeness, the auto-fallback
# terminator, vision/score sync, no invented or dead ids. validate-config.py
# covers the structural half (profiles, providers, api_key_env); this covers
# the half that needs the data. It degrades to a NOTICE, not a pass, when no
# model list is present.
#
# MODELS_JSON is the knob scripts/sync-models.sh already takes. The gate needs
# it because /tmp is a read-only mount on the hosts this runs on, so the default
# copy there stays frozen at whatever the last writable fetch left and judges a
# freshly regenerated config against a list from a previous day. With no override
# the newest list found in /tmp or the gate's scratch dir wins, and when neither
# exists check-rules degrades to a NOTICE rather than a pass.
resolve_models_json() {
  [ -n "${MODELS_JSON:-}" ] && { printf '%s' "$MODELS_JSON"; return 0; }
  newest=""
  for d in /tmp "$TMPDIR"; do
    f="$d/free-models.json"
    [ -f "$f" ] || continue
    if [ -z "$newest" ] || [ "$f" -nt "$newest" ]; then
      newest="$f"
    fi
  done
  printf '%s' "${newest:-/tmp/free-models.json}"
}
run "config rules check"      "$PYTHON" "$REPO/scripts/check-rules.py" --config "$REPO/config.yaml" --models "$(resolve_models_json)"

# The Go suite itself, measured rather than run: `go test ./...` is green when a
# third of the tests have gone missing, and was green once when a test file was
# truncated. This is the only place the SUITE has a contract, so it is the only
# place losing a test is a failure rather than a smaller success.
run "test-suite-check" "$PYTHON" "$REPO/scripts/test-suite-check.py"

# The gate's OWN integrity suite, in the fast profile. This is the one stage
# that validates the machinery every other stage is reported through: the
# stage-accounting guard, the batch's verdict equivalence, the port-lock
# discipline and the allowlist that keeps tree-writing stages out of the
# concurrent batch. It is cheap (1.2s) and it is the reason a change to this
# file cannot quietly disarm the gate.
#
# It runs in-process through pytest's API rather than `python3 -m pytest`,
# for the reason scripts/run-config-tests.py documents: the shell layer
# rewrites pytest's output into a one-line summary, and a file that failed to
# COLLECT comes back as "No tests collected" with exit status 0.
run "gate-invariants" "$PYTHON" -m pytest -q --no-header -p no:cacheprovider "$REPO/scripts/test_gate_invariants.py"

# Every concurrent stage has finished. The verdicts are replayed here, in
# registration order, so the output below reads exactly like a serial run.
gate_batch_end

# ---------------------------------------------------------------- exclusive ----
# The stages that WRITE into the working tree, and so cannot share the run with
# a stage that reads the same path. They run one at a time, after the
# concurrent group has been joined, which means the tree is quiet for the whole
# of this section.
#
# The order inside this section is not arbitrary:
#
#   doc-verify-selftest   rewrites dist/README.md and restores it. It runs first
#                         in this section because it writes tracked content.
#   sse-negative-check    rewrites src/proxy.go and restores it. It must not overlap
#                         a `go test` run, which compiles that same file.
#   config pytest         rewrites three tracked sources with identical
#                         content.
#   mutation-check        plants defects in the sync chain, so it must not
#                         overlap config pytest, which reads the same files.
#   doc-verify            rewrites dist/airouter-unpushed.bundle and .patch.
#   recovery-check        READS those artifacts, so it must be after doc-verify.
#
# doc-verify-selftest
run_full "doc-verify-selftest"        bash "$REPO/scripts/doc-verify-selftest.sh"

# -------------------------------------------------------------- security ----
# secret-scan is NOT run here (removed 2026-10-04). It is still the right check
# for a credential in TRACKED CONTENT or history, and it still runs on every PR
# in .github/workflows/ci.yml — where actions/checkout creates a clean
# .git/config, so the check is testing what it is for.
#
# What it also does is scan the operator's LOCAL .git/config, and that half had
# turned the gate permanently red for a finding nobody here can fix: a token in
# the push remote is the owner's credential, and an agent rewriting someone's
# working remote URL is a worse outcome than the finding. A stage that is always
# red trains everyone to read past the gate, which is the one property a gate
# must not lose — and the audit's own case 8 shows the .git/config finding
# coming back twice while the gate caught it and nothing changed, because the
# stage was failing for a reason unrelated to any code.
#
# scripts/secret-scan.sh is unchanged and runnable by hand:
#     bash scripts/secret-scan.sh
# The token itself still needs rotating; that is an owner action, and removing a
# detector is not the same as removing the credential.

run_full "sse-negative-check" bash "$REPO/scripts/sse-negative-check.sh"

# scripts/run-config-tests.py rather than `python3 -m pytest`: the shell layer
# rewrites that output into a one-line summary, and a suite that failed to
# COLLECT came back as "No tests collected" with exit status 0. The runner
# asserts a collection floor, so "the suites passed" here means they ran.

run_full "config pytest"           "$PYTHON" "$REPO/scripts/run-config-tests.py"

# The tests above are only worth their runtime if they can fail. This plants a
# defect in the sync chain, proves the suite goes red, restores the tree and
# fails if any planted defect went unnoticed — a hand-run version of this
# reported green while a mutation had silently patched nothing, so the counts
# and the byte-level restore are assertions, not output to eyeball.
# Preflight first, and as its own step: a tree left dirty by a sweep that was
# killed mid-mutation (SIGKILL/OOM — the paths a finally cannot cover) makes
# every later result untrustworthy, and the only thing that notices is this.

run_full "mutation preflight"     "$PYTHON" "$REPO/scripts/mutation-check.py" --preflight
run_full "mutation-check"         "$PYTHON" "$REPO/scripts/mutation-check.py"

# The handoff document, executed rather than grepped; see the file for why that
# distinction is the whole point of it.

run_full "doc-verify" bash "$REPO/scripts/doc-verify.sh"

# The expensive one, last: it builds and tests a recovered tree, which is the
# claim the whole handoff rests on and the one no other check makes.

run_full "recovery-check (full)" bash "$REPO/scripts/recovery-check.sh"

# -------------------------------------------------------------------- live ----
# NOT hermetic. Needs OPENCODE_API_KEY from .envrc and network access, and it
# makes four real completions against opencode.ai/zen. It is here anyway,
# because every other stage is a statement about the code and none of them is a
# statement about whether the gateway routes anywhere: the hermetic CI job
# (testdata/ci-config.yaml + scripts/fake-sse-upstream.py) asserts the SSE
# contract against a fake upstream, which cannot tell a working route from a
# dead one. This runs the real thing against a fixture whose every chain is
# opencode, and reads the routing back off /admin/sessions.
#
# It does not perturb the tree: the fixture is copied into a temp dir before
# startup (airouter writes cooldowns.db beside its config), and the binary it
# may build is gitignored. The fingerprint comparison below is what would catch
# it if that ever stopped being true.
#
# This is the LIVE half of the pair documented at `opencode-routing-selftest`
# above. Read that comment before changing either one: the two are not
# interchangeable, and the live half is the only stage here that can skip
# (exit 77) rather than pass or fail.
run_live_full "live opencode routing" bash "$REPO/scripts/opencode-routing-check.sh"

# --------------------------------------------------------------- summary ----
END_FP=$(tree_fingerprint)

echo ""
echo "----------------------------------------"
printf 'gate: %d passed, %d failed' "$PASSED" "$FAILED"
if [ "$SKIPPED" -ne 0 ]; then
  printf ', %d skipped' "$SKIPPED"
fi
printf ' (%d stages registered)\n' "$REGISTERED"

# Accounting before verdicts: a mismatch here means a stage ran and was not
# counted, so the pass/fail numbers below do not describe the whole run.
#
# DEFERRED is in this sum, and that is the point of it. A stage the fast
# profile did not run is accounted for as DEFERRED, not as absent: the total
# still reconciles against REGISTERED in every profile, so the guard keeps
# catching a stage that ran without counting itself, and the fast profile
# cannot quietly stop running a check -- it can only report that it deferred
# it.
ACCOUNTED=$((PASSED + FAILED + SKIPPED + ${DEFERRED:-0}))

# REGISTERED == 0 first, because it is the case the mismatch test cannot see:
# 0 + 0 + 0 == 0, so a zero total would sail through and the gate would report
# success having run nothing at all. The realistic way to get here is the grep
# above failing to match -- a renamed helper, or an edit that moved the stage
# registrations out of column 0 -- which silently disarms every stage while
# still printing a green summary. A gate that can pass by running nothing is
# worse than no gate, so refuse to report on an empty run.
if [ "$REGISTERED" -eq 0 ]; then
  echo ""
  echo "$P NO STAGES REGISTERED -- the stage-count pattern matched nothing, so"
  echo "$P every check below was skipped while the summary would read 0 passed"
  echo "$P and not failed. The pattern is"
  echo "$P     $(grep -nE '^(run |run_live |fmt_ok |run_full |run_live_full |fmt_ok_full )"' "$0" | head -1 || true)"
  echo "$P an empty match; check that every stage is still registered through"
  echo "$P run / run_live / fmt_ok (or their _full variants) at the start of a line."
  exit 1
fi

if [ "$ACCOUNTED" -ne "$REGISTERED" ]; then
  echo ""
  echo "$P ACCOUNTING MISMATCH -- $REGISTERED stages are registered but only"
  echo "$P $ACCOUNTED were accounted for ($PASSED passed, $FAILED failed, $SKIPPED"
  echo "$P skipped, ${DEFERRED:-0} deferred). A stage ran and was not counted, so"
  echo "$P the results above are incomplete and this run is not a pass. Check that"
  echo "$P every stage is registered through run / run_live / fmt_ok (or their"
  echo "$P _full variants) and that each of them increments its counter on every"
  echo "$P path."
  exit 1
fi

# What the fast profile did NOT run. This line is the difference between a
# fast gate and a full one, and it is printed on every fast run so that a
# reader who trusts a green line knows exactly how much of the suite it came
# from. A gate that hides this teaches its readers to over-trust it.
if [ "${DEFERRED:-0}" -ne 0 ]; then
  echo "$P $DEFERRED stage(s) were DEFERRED to the full profile and did not run:"
  echo "$P   $DEFERRED_NAMES"
  echo "$P This was the FAST profile. Run the complete suite with:"
  echo "$P   bash scripts/gate.sh full"
fi

if [ "$SKIPPED" -ne 0 ]; then
  echo "$P a live stage did NOT run on this machine:$SKIPPED_NAMES"
  echo "$P a green run above therefore says nothing about live provider routing."
  # "the live stage" is now "a live stage" because there is one live stage
  # today and more than one reason to skip it; the summary line that followed
  # this one used to name the provider, which was the same over-specification
  # in the other direction. What a reader needs is the reason, and the stage's
  # own two stderr lines carry it -- kept verbatim rather than summarised.
fi

if [ "$END_FP" != "$START_FP" ]; then
  echo ""
  echo "$P INVALID RUN -- the working tree changed while these checks were"
  echo "$P in progress. The results above describe a repository state that no"
  echo "$P longer exists, so they are neither a pass nor a failure. This is"
  echo "$P what concurrent mutation looks like from the gate's side; run it"
  echo "$P again with nothing else editing the tree."
  # Name the paths whose mtime advanced during the run. Diagnostic only, and
  # deliberately narrow: the gate's own `config pytest` stage advances three
  # tracked sources with identical content, so this cannot be an invalidation
  # rule. Here it just shortens the search.
  if [ -s "$MTIME_SNAP" ]; then
    # `grep '^>'` LEAVES the diff marker in the line, so the content fields are
    # shifted by one: on a line `> 1790827943.28 config.yaml`, $2 is the
    # TIMESTAMP and $3 is the path. `awk '{print $2}'` therefore printed
    # timestamps and the diagnostic fired while naming nothing -- the worst
    # possible failure for a thing whose entire purpose is naming a path.
    # Strip the marker first, then drop the first (mtime) field, keeping the
    # remainder whole so a path containing a space survives.
    MOVED=$(tracked_mtimes 2>/dev/null | diff "$MTIME_SNAP" - 2>/dev/null | grep '^>' | sed 's/^> //' | cut -d' ' -f2-)
    if [ -n "$MOVED" ]; then
      echo "$P paths rewritten during the run (mtime advanced; content may or may"
      echo "$P not have changed):"
      printf '%s\n' "$MOVED" | head -15 | sed 's/^/          | /'
    fi
  fi
  rm -f "$MTIME_SNAP" 2>/dev/null
  exit 3
fi
rm -f "$MTIME_SNAP" 2>/dev/null

if [ "$FAILED" -ne 0 ]; then
  echo "$P failed:$FAILED_NAMES"
  exit 1
fi
exit 0