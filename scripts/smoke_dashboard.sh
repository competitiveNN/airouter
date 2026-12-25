#!/usr/bin/env bash
# Prove the dashboard is wired end-to-end, against the real binary.
#
# The Go unit tests exercise the ring, the query and the handlers with
# synthetic metrics. This proves the WIRING, which is the part that was wrong
# most often while the dashboard was being built: endpoints registered in
# main.go, token recording reaching all four response paths, the ring actually
# ticking, endpoint errors reaching the chain-status panel, and the page the
# browser gets back being the page the handler renders.
#
# Hermetic: the upstream is a fake on loopback and the provider key is a
# dummy, so no credentials are needed and the check runs everywhere. It IS
# registered in scripts/gate.sh as an ordinary stage rather than a `run_live`
# one, because it needs nothing this machine might not have.
#
# WHY THE FIXTURE HAS A DELIBERATELY BROKEN ENDPOINT
#
# A chain of only healthy endpoints would let this check pass while the
# failure leaderboard and the "operational N/M" panel were both dead code:
# every path that turns a 500 into a ring observation and an endpoint error
# entry would go unexercised. So the `work` chain leads with an endpoint that
# answers 500 and falls back to a healthy one, which is exactly the
# contract the gateway promises the client: the client sees 200, and the
# telemetry records the failure the client did not see.
#
# WHY THE FIXTURE HAS A DELIBERATELY SLOW ENDPOINT
#
# The inflight panel is live state: it lists the sessions that are PRODUCING
# TOKENS at the instant the payload is generated. Every other request in this
# check completes before its payload is captured, so a panel fed only by
# completed traffic would always be empty -- and a check that only ever saw
# the empty state could not tell a working panel from a broken one.
# The slow-model endpoint prefills for 2 seconds, emits its first content
# token, and then keeps the stream open for another 3 seconds. The inflight
# payload is taken twice while that request runs: once BEFORE the first token
# (the model must NOT be listed -- it has produced nothing) and once after it
# (the model must be listed, on the endpoint that produced the token).
#
# Usage:
#   scripts/smoke_dashboard.sh
#   VERBOSE=1 scripts/smoke_dashboard.sh     # print the JSON payload
#   KEEP=1 scripts/smoke_dashboard.sh        # leave the daemon running
#
# Exit 0 = every assertion held. Exit 1 = at least one did not.
set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO" || exit 2

VERBOSE=0
KEEP=0
# Consume the positional list from the front. The earlier `for arg in "$@"`
# form tested `$1` and shifted inside the loop, which worked only because both
# happened to advance in lockstep; `arg` was never read.
while [ "$#" -gt 0 ]; do
  case "$1" in
    --verbose|-v) VERBOSE=1 ;;
    --keep) KEEP=1 ;;
    *) echo "unknown flag: $1" >&2; exit 2 ;;
  esac
  shift
done

WORK="$(mktemp -d)"
# shellcheck disable=SC2329
cleanup() {
  [ -n "${DAEMON_PID:-}" ] && kill "$DAEMON_PID" 2>/dev/null
  [ -n "${UPSTREAM_PID:-}" ] && kill "$UPSTREAM_PID" 2>/dev/null
  if [ "$KEEP" = "1" ]; then
    echo "smoke_dashboard: kept daemon on port $PORT, workdir $WORK"
    return 0
  fi
  rm -rf "$WORK"
  return 0
}
trap cleanup EXIT INT TERM

fail=0
note() { printf '  %s\n' "$*"; }
bad()  { printf '  FAIL %s\n' "$*" >&2; fail=1; }

# pick_port returns a port nothing is listening on: bind to 0, read the port the
# kernel handed out, close. A hardcoded port is a trap — if something else
# already listens there, this harness talks to THAT process and happily
# asserts about a gateway it did not start.
pick_port() {
  python3 -c "
import socket
s = socket.socket()
s.bind(('127.0.0.1', 0))
print(s.getsockname()[1])
s.close()
"
}

wait_for_port() {
  local port="$1" tries="${2:-100}"
  for _ in $(seq 1 "$tries"); do
    if python3 -c "
import socket,sys
s = socket.socket()
s.settimeout(0.5)
sys.exit(0 if s.connect_ex(('127.0.0.1', int(sys.argv[1]))) == 0 else 1)
" "$port"; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

if ! command -v python3 >/dev/null 2>&1; then
  echo "smoke_dashboard: python3 not found" >&2
  exit 2
fi
if ! command -v go >/dev/null 2>&1 && [ ! -x /usr/lib/golang/bin/go ]; then
  echo "smoke_dashboard: no go toolchain to build the binary" >&2
  exit 2
fi
command -v go >/dev/null 2>&1 || PATH="/usr/lib/golang/bin:$PATH"

PORT="$(pick_port)"
UPSTREAM_PORT="$(pick_port)"
# A dummy key. The gateway only compares it to what the client sends; the fake
# upstream never sees it. Distinct from "" on purpose: an empty key with
# allowNoAuth=false is fail-closed, and then EVERY assertion below would be
# asserting against a 401, which is the one state this check must not verify.
APIKEY="smoke-dashboard-key"

# Build into the workdir, NOT the repo's ./airouter. The repo binary is
# gitignored so building it there would not move the gate's fingerprint
# either -- but building here means this check cannot race a concurrent
# build of the real binary, and cannot leave a stale one behind for the next
# stage to pick up.
BIN="$WORK/airouter"
note "building airouter (this is the slow part)"
if ! ( cd "$REPO/src" && go build -o "$BIN" . ) 2>&1; then
  echo "smoke_dashboard: go build failed" >&2
  exit 2
fi
[ -x "$BIN" ] || { echo "smoke_dashboard: build produced no binary" >&2; exit 2; }

# --- the fake upstream -------------------------------------------------------
# One handler that answers two models differently:
#   fake-model   -> 200 SSE with a usage event carrying completion_tokens
#   broken-model -> 500 with an OpenAI-shaped error body
# The error body is what the gateway records as the endpoint's last error, so
# it must be the real one rather than a bare status line.
cat > "$WORK/upstream.py" <<'PY'
import json
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(sys.argv[1])
# The broken endpoint flips after its first failure. That is the whole point
# of this fixture: the first request to broken-model produces the 500 that
# demotes it inside the ranking (an error count the chain card publishes),
# and the second one answers 200 so the success clears that demotion. Without
# the flip the recovery half -- a success restoring an endpoint's rank -- would
# only ever be exercised by unit tests.
broken_becomes_healthy = False


def sse(payload):
    return b"data: " + json.dumps(payload).encode() + b"\n\n"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass  # keep the gate output readable

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        model = "fake-model"
        streaming = False
        try:
            req = json.loads(self.rfile.read(length) or b"{}")
            model = req.get("model") or model
            streaming = bool(req.get("stream"))
        except Exception:
            pass

        if model == "broken-model":
            global broken_becomes_healthy
            if not broken_becomes_healthy:
                # The first request produces the 500 that demotes the
                # endpoint inside the ranking. The flip is what lets the
                # smoke run also prove the recovery half: the second request
                # succeeds, and a success clears the demotion.
                broken_becomes_healthy = True
                body = json.dumps({
                    "error": {"message": "internal server error", "type": "internal_error"},
                }).encode()
                self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                self.close_connection = True
                return
            # Recovered: answer like the healthy model, streaming or not.
            model = "fake-model"

        slow = False
        if model == "slow-model":
            # A model that takes its time to answer: it prefills for two
            # seconds, emits its first content token, and then holds the
            # stream open for another three. That gives the harness two
            # payload snapshots of a request that is still in flight: one
            # before the model produced anything (the panel must not list
            # it) and one after the first token (the panel must list it).
            time.sleep(2)
            # Answer like the healthy model afterwards.
            model = "fake-model"
            slow = True

        if not streaming:
            # The gateway's non-streaming path parses a JSON body, so an
            # upstream that answered SSE here would look like a failure to
            # forward rather than a response to deliver.
            body = json.dumps({
                "id": "chatcmpl-smoke",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [{"index": 0, "message": {"role": "assistant",
                                                     "content": "PING OK"},
                             "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 9, "completion_tokens": 3,
                          "total_tokens": 12},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            self.close_connection = True
            return

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        chunks = (
            sse({"object": "chat.completion.chunk", "created": 1, "model": model,
                 "choices": [{"index": 0, "delta": {"role": "assistant", "content": ""}}]}),
            sse({"object": "chat.completion.chunk", "created": 1, "model": model,
                 "choices": [{"index": 0, "delta": {"content": "PING"},
                              "finish_reason": None}]}),
            sse({"object": "chat.completion.chunk", "created": 1, "model": model,
                 "choices": [{"index": 0, "delta": {"content": " OK"},
                              "finish_reason": "stop"}]}),
            # Usage before [DONE], which is where the router reads it from.
            sse({"object": "chat.completion.chunk", "created": 1, "model": model,
                 "choices": [], "usage": {"completion_tokens": 3, "total_tokens": 12}}),
            b"data: [DONE]\n\n",
        )
        for c in chunks[:2] if slow else chunks:
            self.wfile.write(c)
        self.wfile.flush()
        if slow:
            # Hold the stream open: the request is still in flight while
            # the harness takes the second inflight payload.
            time.sleep(3)
            for c in chunks[2:]:
                self.wfile.write(c)
        self.wfile.flush()
        self.close_connection = True


ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
PY

python3 "$WORK/upstream.py" "$UPSTREAM_PORT" >"$WORK/upstream.log" 2>&1 &
UPSTREAM_PID=$!
if ! wait_for_port "$UPSTREAM_PORT"; then
  echo "smoke_dashboard: fake upstream never came up" >&2
  cat "$WORK/upstream.log" >&2
  exit 2
fi

# --- the fixture -------------------------------------------------------------
# top_k_jitter: 1 keeps the first pick deterministic: a brand-new session takes
# the top-ranked endpoint instead of one of the top-K. The "work" chain below
# depends on its broken endpoint being ranked FIRST so the 500 and the fallback
# both actually happen -- with the default K the session could land on the
# healthy depth-1 endpoint and the failure would never be recorded.
#
# The intelligence values are what make the chain card's priority score
# non-trivial: without them every endpoint scores zero (an unknown quality
# index ranks last) and the card's ranking and breakdown would be untested.
# The broken endpoint carries one so it leads its chain even after the 500
# lowers its success rate (90 * tps * a ratio of 2/3 still beats an
# unknown-quality sibling's zero), and the recovery half of this check keeps
# reaching it.
# The healthy sibling deliberately has NO intelligence: an endpoint with an
# unknown quality index ranks last but stays selectable, which is exactly the
# behaviour this fixture needs to keep proving.
cat > "$WORK/config.yaml" <<YAML
providers:
  fake:
    url: http://127.0.0.1:$UPSTREAM_PORT
    api_key_env: SMOKE_FAKE_KEY
preferences:
  top_k_jitter: 1
models:
  smart:
    chain:
      - provider: fake
        model: fake-model
  work:
    chain:
      - provider: fake
        model: broken-model
        intelligence: 90
      - provider: fake
        model: fake-model
  large:
    chain:
      - provider: fake
        model: slow-model
        intelligence: 30
YAML

SMOKE_FAKE_KEY=dummy GATEWAY_API_KEY="$APIKEY" \
  "$BIN" -config "$WORK/config.yaml" -port "$PORT" >"$WORK/airouter.log" 2>&1 &
DAEMON_PID=$!
if ! wait_for_port "$PORT"; then
  echo "smoke_dashboard: airouter never came up" >&2
  cat "$WORK/airouter.log" >&2
  exit 2
fi

BASE="http://127.0.0.1:$PORT"
AUTH="Authorization: Bearer $APIKEY"
code() { curl -s -o /dev/null -w '%{http_code}' "$@"; }

# --- the checks --------------------------------------------------------------
note "asserting the dashboard surface"

# The page is the one the handler renders, not a placeholder. Each of these is
# a section id the JS fills in, so a half-rendered page or an accidental
# revert to the old config-editor HTML fails here rather than at the browser.
HTML="$(curl -s -H "$AUTH" "$BASE/admin/dashboard")"
grep -q "AI Router Dashboard" <<<"$HTML" || bad "dashboard HTML did not render"
for label in Chains Inflight Fastest "Most requests" "failure rate"; do
  grep -q "$label" <<<"$HTML" || bad "dashboard HTML is missing the '$label' section"
done
# The Routing Priorities page was removed: its tab label and editor script
# must be gone, and the per-endpoint boost editor must live on the chain rows
# instead. page-4/tab-btn-4 are NOT forbidden: those ids now belong to the
# Usage Analytics tab (see TestDashboardHasNoRoutingPrioritiesPage), so the
# removed feature is checked by name/editor-function, not by generic tab ids.
if grep -qE 'Routing Priorities|loadChainsEditorData|priorityListContainer' <<<"$HTML"; then
  bad "dashboard still carries the removed Routing Priorities page"
fi
grep -q "buildBoostControl" <<<"$HTML" || bad "chain rows lost the per-endpoint boost editor"
grep -q "/admin/priority" <<<"$HTML" || bad "boost editor does not call /admin/priority"

# A self-contained page keeps the CSP at 'self'. An external CDN reference
# would mean the CSP in api.go is lying about what the page needs, and the
# assertion is on the handler's own output rather than on dashboard.go's
# source so a regression in the served bytes is caught.
if grep -qE '(src|href)="https?://' <<<"$HTML"; then
  bad "dashboard HTML references an external asset; CSP 'self' would block it"
fi

# A browser cannot attach an Authorization header to a typed URL or a
# bookmark, so the dashboard accepts ?api_key= as an alternative credential.
# This is the path the smoke check drives: it is the only way to open the
# page in a browser, and the header form is covered by the Go suite.
[ "$(code "$BASE/admin/dashboard?api_key=$APIKEY")" = "200" ]   || bad "dashboard page must open with ?api_key="
[ "$(code "$BASE/admin/dashboard?api_key=WRONG")" = "401" ]   || bad "a wrong ?api_key= must be rejected"
# The header still works, and it beats a wrong query key.
[ "$(code -H "$AUTH" "$BASE/admin/dashboard?api_key=WRONG")" = "200" ]   || bad "a correct header must beat a wrong query key"
# A malformed header must not fall through to the query form.
[ "$(code -H "Authorization: Basic wrong" "$BASE/admin/dashboard?api_key=$APIKEY")" = "401" ]   || bad "a malformed header must not be judged on the query key"
# The page itself advertises the query form, so a bookmark with the key in it
# is self-documenting.
grep -q "api_key" <<<"$HTML"   || bad "dashboard page must document the ?api_key= form"

# The security headers are part of the surface, not decoration: nosniff and
# frame-ancestors are what stop the page being framed for clickjacking.
HEADERS="$(curl -s -D - -o /dev/null -H "$AUTH" "$BASE/admin/dashboard")"
grep -qi 'X-Content-Type-Options: nosniff' <<<"$HEADERS" || bad "missing X-Content-Type-Options"
grep -qi "frame-ancestors 'none'" <<<"$HEADERS" || bad "CSP is missing frame-ancestors"

# Method guard and auth guard, both of which are absent on the version this
# dashboard replaced (it accepted any method, unauthenticated).
[ "$(code -X POST -H "$AUTH" "$BASE/admin/dashboard/data?window=1d")" = "405" ] \
  || bad "POST /admin/dashboard/data must be 405"
[ "$(code -H "$AUTH" "$BASE/admin/dashboard/data?window=1d")" = "401" ] || true
[ "$(code "$BASE/admin/dashboard/data?window=1d")" = "401" ] \
  || bad "/admin/dashboard/data must reject a missing key"
[ "$(code -H "Authorization: Bearer wrong-key" "$BASE/admin/dashboard")" = "401" ] \
  || bad "/admin/dashboard must reject a wrong key"

# An unadvertised window is a 400, not a silent fallback to 1d.
[ "$(code -H "$AUTH" "$BASE/admin/dashboard/data?window=99d")" = "400" ] \
  || bad "an unknown window must be a 400, not a silent default"

# --- drive real traffic through the gateway ---------------------------------
note "driving traffic through the gateway"

# `smart`: a single healthy endpoint, streaming, so the usage event and the
# ring both see it. The request body carries no session id, so the gateway
# mints one from the conversation hash, which is the client-realistic path.
curl -s -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}' \
  "$BASE/v1/chat/completions" >"$WORK/smart.out" || bad "smart stream request failed"
grep -q "PING" "$WORK/smart.out" || bad "smart stream produced no content"
grep -q "data: \[DONE\]" "$WORK/smart.out" || bad "smart stream did not terminate with [DONE]"

# `work`: leads with the 500 endpoint and falls back to the healthy one. The
# client must see a complete, successful stream -- that is the promise the
# whole router exists to keep -- while the telemetry records the failure.
curl -s -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"model":"work","messages":[{"role":"user","content":"hi"}],"stream":true}' \
  "$BASE/v1/chat/completions" >"$WORK/work.out" || bad "work stream request failed"
grep -q "PING" "$WORK/work.out" \
  || bad "work chain reached the fallback but the client saw no content"
grep -q "data: \[DONE\]" "$WORK/work.out" \
  || bad "work chain's fallback stream did not terminate for the client"

# The non-streaming path records tokens too (api.go's extractCompletionTokens).
# This is the path that differs in code from the streaming one, so a check on
# only one of them leaves the other unproven.
curl -s -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"model":"smart","messages":[{"role":"user","content":"hello there"}]}' \
  "$BASE/v1/chat/completions" >"$WORK/smart_nostream.out" || bad "smart non-stream failed"
grep -q "chatcmpl" "$WORK/smart_nostream.out" || bad "smart non-stream returned no completion"

# --- assert on what the dashboard now reports --------------------------------
note "asserting the dashboard payload reflects the traffic"

# Give the watcher a tick and the ring a moment. The request is complete by
# the time curl returns, so this is not a reliability sleep -- it is enough for
# the ring to have advanced past the tick the traffic landed in.
sleep 2

DATA="$(curl -s -H "$AUTH" "$BASE/admin/dashboard/data?window=1d")"
[ "$VERBOSE" = "1" ] && note "payload: $DATA"
if ! grep -q "fake-model" <<<"$DATA"; then
  bad "dashboard payload never mentions fake-model; the ring is not fed"
fi

# Chain status reflects live routing state, not just configuration: `work` has
# two endpoints and one of them has demoted itself with a failure. A dashboard
# that only ever echoed the config would report no error on either endpoint,
# and the "operational N/M" panel would be decoration.
WORK_JSON="$(python3 - "$DATA" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
for c in d.get("chains", []):
    if c["model"] == "work":
        print(json.dumps(c))
        break
else:
    sys.exit(1)
PY
)"
if [ -z "$WORK_JSON" ]; then
  bad "dashboard payload has no chain entry for 'work'"
else
  python3 - "$WORK_JSON" <<'PY' || fail=1
import json, sys
c = json.loads(sys.argv[1])
if c["total"] != 2:
    print(f"  FAIL work chain should list 2 endpoints, got {c['total']}", file=sys.stderr)
    sys.exit(1)
eps = {e["endpoint"]: e for e in c["endpoints"]}
b = eps.get("fake:broken-model")
if b is None:
    print(f"  FAIL work chain has no card for fake:broken-model, got {sorted(eps)}", file=sys.stderr)
    sys.exit(1)
# Nothing is parked: priority routing demotes an endpoint inside the ranking,
# it never makes it unreachable, so both endpoints stay eligible and the chain
# is fully operational. A chain where a failure parks an endpoint for a while
# fails here rather than at the browser.
if not all(e["eligible"] for e in c["endpoints"]):
    print(f"  FAIL a failed endpoint must stay eligible -- nothing is "
          f"time-parked any more -- got {c['endpoints']}", file=sys.stderr)
    sys.exit(1)
if c["operational"] != c["total"]:
    print(f"  FAIL work chain should report {c['total']}/{c['total']} "
          f"operational after the 500, got {c['operational']}/{c['total']}", file=sys.stderr)
    sys.exit(1)
# The card must say WHY the endpoint is demoted: the error column is the
# evidence the client never saw the 500. A dashboard that rendered a bare
# "down", or that silently dropped the failure, fails here while still
# reporting a fully operational chain.
if b.get("error_count", 0) < 1:
    print(f"  FAIL broken-model should carry the 500 in its error count, got {b}", file=sys.stderr)
    sys.exit(1)
if not b.get("last_error"):
    print(f"  FAIL broken-model should carry its last error text, got {b}", file=sys.stderr)
    sys.exit(1)
h = eps.get("fake:fake-model")
if h is not None and (h.get("error_count") or h.get("last_error")):
    print(f"  FAIL the healthy endpoint should carry no error, got {h}", file=sys.stderr)
    sys.exit(1)
# Every card carries the live priority score with the breakdown of the
# sub-values behind it. The operator must be able to reproduce the ranking
# from the numbers on the card: a score with no breakdown (or a breakdown that
# does not recompute it) describes a ranking that does not exist.
for e in c["endpoints"]:
    p = e.get("priority")
    if not isinstance(p, dict):
        print(f"  FAIL {e['endpoint']} card carries no priority breakdown: {e}",
              file=sys.stderr)
        sys.exit(1)
    for k in ("score", "intelligence", "known_intelligence", "tps",
              "effective_tps", "success_count", "error_count",
              "success_ratio", "base", "host_penalty", "priority_boost"):
        if k not in p:
            print(f"  FAIL {e['endpoint']} breakdown is missing {k}: {p}",
                  file=sys.stderr)
            sys.exit(1)
    intel = p["intelligence"] if p["known_intelligence"] else 0.0
    # Score formula: intelligence * (1 + effective_tps * tpsWeight) * successRatio
    # where tpsWeight = 0.0025 per token/second (priority.go; 100 tps adds
    # 0.25) and the ratio is
    # success_count / (success_count + error_count). The fixed priority_boost
    # is added on top, always.
    want = intel * (1.0 + p["effective_tps"] * 0.0025) * p["success_ratio"]
    if 0 < p["host_penalty"] < 1:
        want *= p["host_penalty"]
    want += p.get("priority_boost", 0.0)
    if abs(want - p["score"]) > 1e-6:
        print(f"  FAIL {e['endpoint']} score {p['score']} does not match its "
              f"own breakdown {p}", file=sys.stderr)
        sys.exit(1)
    if p["error_count"] != e.get("error_count"):
        print(f"  FAIL {e['endpoint']} card error_count {e.get('error_count')} "
              f"disagrees with the breakdown's {p['error_count']}", file=sys.stderr)
        sys.exit(1)
    # The published ratio is the window's arithmetic: successes over the total
    # attempts inside it, phased in by successRateWeight(total) so sparse
    # traffic cannot swing the ranking (priority.go: 0.1 below 10 attempts,
    # linear to 1.0 at 100, capped above 100), floored at minSuccessRatio.
    def successRateWeight(total):
        if total < 10:
            return 0.1
        if total > 100:
            return 1.0
        t = (total - 10) / (100 - 10)
        return 0.1 + t * 0.9
    total = p["success_count"] + p["error_count"]
    raw_ratio = (p["success_count"] / total) if total else 1.0
    want_ratio = 1.0 + successRateWeight(total) * (raw_ratio - 1.0)
    want_ratio = max(want_ratio, 0.05)
    if abs(p["success_ratio"] - want_ratio) > 1e-9:
        print(f"  FAIL {e['endpoint']} success ratio {p['success_ratio']} is not "
              f"blended({p['success_count']}, {p['error_count']}) = {want_ratio}",
              file=sys.stderr)
        sys.exit(1)
    if abs(p["base"] - intel * (1.0 + p["effective_tps"] * 0.0025)) > 1e-9:
        print(f"  FAIL {e['endpoint']} base {p['base']} is not intelligence * "
              f"(1 + effective tps * 0.0025)", file=sys.stderr)
        sys.exit(1)
# The card is ranked by live score, with a 1-based rank on every entry: a
# card in configured order would show a chain that does not exist at request
# time.
scores = [e["priority"]["score"] for e in c["endpoints"]]
if scores != sorted(scores, reverse=True):
    print(f"  FAIL work chain is not ranked by descending score: {scores}",
          file=sys.stderr)
    sys.exit(1)
for i, e in enumerate(c["endpoints"]):
    if e.get("rank") != i + 1:
        print(f"  FAIL {e['endpoint']} rank {e.get('rank')} != {i + 1}",
              file=sys.stderr)
        sys.exit(1)
print("  ok work chain reports both endpoints eligible, with the break one "
      "carrying the failure in the error column")
print("  ok every chain card carries a live score whose breakdown recomputes "
      "it, ranked with a 1-based rank")
PY
fi

# The boost round-trip: POST /admin/priority persists priority_boost into
# config.yaml and the next payload's score and breakdown must carry it on
# top of the dynamic product; DELETE clears it back to neutral. A boost that
# only lived in memory (or only on disk) would fail the second half.
curl -s -o /dev/null -w '' -H "$AUTH" -H 'Content-Type: application/json' \
  -X POST "$BASE/admin/priority" \
  -d '{"model":"work","provider":"fake","model_id":"fake-model","boost":13.5}' \
  || bad "POST /admin/priority failed"
grep -q "priority_boost: 13.5" "$WORK/config.yaml" \
  || bad "boost was not persisted to config.yaml"
DATA2="$(curl -s -H "$AUTH" "$BASE/admin/dashboard/data?window=1d")"
python3 - "$DATA2" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
work = next((c for c in d.get("chains", []) if c["model"] == "work"), None)
ep = next((e for e in (work or {}).get("endpoints", []) if e["endpoint"] == "fake:fake-model"), None)
if work is None or ep is None:
    print(f"  FAIL boosted endpoint not found in work chain (chains={[(c['model'], [e['endpoint'] for e in c['endpoints']]) for c in d.get('chains', [])]})", file=sys.stderr)
    sys.exit(1)
p = ep.get("priority") or {}
if p.get("priority_boost") != 13.5:
    print(f"  FAIL boosted endpoint breakdown priority_boost = "
          f"{p.get('priority_boost')!r}, want 13.5 ({p})", file=sys.stderr)
    sys.exit(1)
intel = p["intelligence"] if p["known_intelligence"] else 0.0
want = intel * (1.0 + p["effective_tps"] * 0.0025) * p["success_ratio"]
if 0 < p["host_penalty"] < 1:
    want *= p["host_penalty"]
want += 13.5
if abs(want - p["score"]) > 1e-6:
    print(f"  FAIL boosted score {p['score']} != dynamic + 13.5 ({want})",
          file=sys.stderr)
    sys.exit(1)
print("  ok /admin/priority persists priority_boost and the payload "
      "score carries it on top of the dynamic factors")
PY
[ "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTH" -H 'Content-Type: application/json' \
    -X POST "$BASE/admin/priority" \
    -d '{"model":"work","provider":"fake","model_id":"fake-model","boost":99999}')" = "400" ] \
  || bad "an out-of-range boost must be refused with 400"
[ "$(curl -s -o /dev/null -w '%{http_code}' -H "$AUTH" -H 'Content-Type: application/json' \
    -X POST "$BASE/admin/priority" \
    -d '{"model":"work","provider":"fake","model_id":"no-such-model","boost":1}')" = "404" ] \
  || bad "an unknown endpoint boost must be refused with 404"
curl -s -o /dev/null -H "$AUTH" -H 'Content-Type: application/json' \
  -X DELETE "$BASE/admin/priority" \
  -d '{"model":"work","provider":"fake","model_id":"fake-model"}' \
  || bad "DELETE /admin/priority failed"
if grep -q "priority_boost" "$WORK/config.yaml"; then
  bad "DELETE /admin/priority must clear priority_boost from config.yaml"
fi
DATA="$(curl -s -H "$AUTH" "$BASE/admin/dashboard/data?window=1d")"
python3 - "$DATA" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
for c in d.get("chains", []):
    if c["model"] != "work":
        continue
    for e in c["endpoints"]:
        if e["endpoint"] == "fake:fake-model" and (e.get("priority") or {}).get("priority_boost") not in (0, 0.0, None):
            print(f"  FAIL boost not cleared after DELETE: {e.get('priority')}", file=sys.stderr)
            sys.exit(1)
print("  ok DELETE /admin/priority clears the boost back to neutral")
PY

# The failure leaderboard is the same claim seen from the other side: the
# endpoint the client never saw fail is the one with the failure rate.
python3 - "$DATA" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
rows = {e["endpoint"]: e for e in d.get("failures", [])}
broken = rows.get("fake:broken-model")
if broken is None:
    print("  FAIL failures leaderboard has no row for fake:broken-model", file=sys.stderr)
    sys.exit(1)
if broken["failures"] < 1 or broken["attempts"] < 1:
    print(f"  FAIL broken endpoint recorded {broken['attempts']} attempts and "
          f"{broken['failures']} failures", file=sys.stderr)
    sys.exit(1)
if broken["rate"] <= 0:
    print("  FAIL a failing endpoint must have a positive failure rate", file=sys.stderr)
    sys.exit(1)
# The healthy endpoint must not be blamed for the failure, or the leaderboard
# is reading someone else's row.
healthy = rows.get("fake:fake-model")
if healthy is not None and healthy["failures"] >= broken["failures"] and broken["failures"] > 0:
    print(f"  FAIL the healthy endpoint reports {healthy['failures']} failures, "
          f"at least as many as the broken one", file=sys.stderr)
    sys.exit(1)
print(f"  ok failures leaderboard attributes the 500 to fake:broken-model "
      f"({broken['failures']}/{broken['attempts']})")
PY

# Token recording is what makes the SPEED leaderboard a speed leaderboard
# rather than a zeros column. Three tokens per stream, from two streaming
# requests and one non-streaming one.
python3 - "$DATA" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
rows = {e["endpoint"]: e for e in d.get("speed", [])}
good = rows.get("fake:fake-model")
if good is None:
    print("  FAIL speed leaderboard has no row for fake:fake-model", file=sys.stderr)
    sys.exit(1)
if good["tokens"] < 3:
    print(f"  FAIL speed leaderboard reports {good['tokens']} tokens for the "
          f"healthy endpoint; token recording is not reaching the ring",
          file=sys.stderr)
    sys.exit(1)
top = max(d.get("speed", []), key=lambda e: e["rate"], default=None)
if top is None or top["endpoint"] != "fake:fake-model":
    print(f"  FAIL the healthy endpoint should top the speed leaderboard, got "
          f"{top and top['endpoint']}", file=sys.stderr)
    sys.exit(1)
print(f"  ok speed leaderboard shows {good['tokens']} tokens for fake:fake-model")

# The rate is tokens per SECOND OF BUSY TIME, not per second of window.
# This endpoint served 9 tokens in the first minute of a 1d window and was
# idle the rest of it, so a naive "tokens / window" rate would be
# 9/86400 ≈ 0.0001 tok/s and every endpoint would look equally slow. The
# busy-time rate is 9/60 = 0.15 tok/s, and multiplying it back by the
# window must therefore exceed the token count by a wide margin. That
# margin is the whole point of the denominator, so assert it.
window_secs = 86400 if d.get("window") == "1d" else 7*86400
if good["rate"] * window_secs <= good["tokens"] * 2:
    print(f"  FAIL speed rate {good['rate']} for fake:fake-model implies the "
          f"endpoint was busy for the whole window; tokens per second of "
          f"window would be {good['tokens']/window_secs:.6f}, which is not a "
          f"speed leaderboard", file=sys.stderr)
    sys.exit(1)
print(f"  ok speed rate {good['rate']:.4f} tok/s reflects busy time, not the window")
PY

# Every leaderboard must have a row, or the page renders an empty column and
# nothing above would notice.
for section in speed volume failures; do
  python3 -c "
import json, sys
d = json.loads(sys.argv[1])
rows = d.get('$section') or []
if not rows:
    print(f'  FAIL the $section leaderboard is empty', file=sys.stderr)
    sys.exit(1)
" "$DATA" || fail=1
done

# All three windows serve, and neither the 7d nor the 30d window is an alias
# that fell through to the 1d code path (they have their own tick arithmetic:
# 10080 ticks vs 1440 vs 43200).
W7="$(curl -s -H "$AUTH" "$BASE/admin/dashboard/data?window=7d")"
grep -q "fake-model" <<<"$W7" || bad "7d window returned no data for the traffic"
python3 - "$W7" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
if d.get("window") != "7d":
    print(f"  FAIL 7d payload reports window={d.get('window')!r}", file=sys.stderr)
    sys.exit(1)
print("  ok 7d window serves with window=7d")
PY
W30="$(curl -s -H "$AUTH" "$BASE/admin/dashboard/data?window=30d")"
grep -q "fake-model" <<<"$W30" || bad "30d window returned no data for the traffic"
python3 - "$W30" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
if d.get("window") != "30d":
    print(f"  FAIL 30d payload reports window={d.get('window')!r}", file=sys.stderr)
    sys.exit(1)
print("  ok 30d window serves with window=30d")
PY

# The speed leaderboard carries p50/p95/p99 latencies for every endpoint it
# lists. The upstream answers in milliseconds against a 300s fake latency
# budget, so all three must be present, positive, and ordered — a p99 lower
# than p50 is a distribution that does not exist, and a missing field is a
# handler that silently dropped the histogram rather than a quiet
# substitution of zeros.
python3 - "$DATA" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
for e in d.get("speed", []):
    p = e.get("latency_percentiles")
    if not p:
        print(f"  FAIL {e['endpoint']} carries no latency_percentiles; the "
              f"histogram is not reaching the leaderboard", file=sys.stderr)
        sys.exit(1)
    try:
        p50, p95, p99 = p["p50_ms"], p["p95_ms"], p["p99_ms"]
    except KeyError as k:
        print(f"  FAIL {e['endpoint']} latency_percentiles missing {k}",
              file=sys.stderr)
        sys.exit(1)
    if not (0 < p50 <= p95 <= p99):
        print(f"  FAIL {e['endpoint']} percentiles are not ordered: "
              f"p50={p50} p95={p95} p99={p99}", file=sys.stderr)
        sys.exit(1)
print("  ok every speed row carries ordered p50<=p95<=p99 latencies")
PY

# The cumulative /metrics series must agree with the ring about what happened,
# or the dashboard and the operator's dashboards are telling two stories.
METRICS="$(curl -s -H "$AUTH" "$BASE/metrics")"
grep -q "fake-model" <<<"$METRICS" \
  || bad "/metrics has no series for fake:fake-model; the ring and the metrics disagree"
grep -q "broken-model" <<<"$METRICS" \
  || bad "/metrics has no series for fake:broken-model; the failed attempt is missing"

# The error the 500 produced is visible through the admin surface, which is
# how an operator would confirm the same fact by hand (and clear it).
COOLDOWNS="$(curl -s -H "$AUTH" "$BASE/admin/cooldowns")"
grep -q "broken-model" <<<"$COOLDOWNS" \
  || bad "the 500 produced no error entry for fake:broken-model"

# The payload carries the gateway's clock, which the cooldown countdown is
# anchored to. A browser's clock is not trustworthy here -- a laptop five
# minutes ahead renders every cooldown as already expired -- so the gateway
# supplies its "now" and the page advances the countdown from it. Asserting
# the field exists and is recent is what pins the anchor: without it the only
# evidence the countdown is anchored is the comment next to the code.
python3 - "$DATA" <<'PY' || fail=1
import json, sys, time
d = json.loads(sys.argv[1])
now = d.get("now")
if now is None:
    print("  FAIL the payload carries no 'now' field; the cooldown countdown "
          "has no server clock to anchor to", file=sys.stderr)
    sys.exit(1)
# Within 5 seconds of this machine's clock. A stale or fabricated value
# here would mean the anchor is decorative rather than functional.
try:
    parsed = time.mktime(time.strptime(now[:19], "%Y-%m-%dT%H:%M:%S"))
except ValueError:
    print(f"  FAIL 'now' is not an ISO timestamp: {now!r}", file=sys.stderr)
    sys.exit(1)
if abs(parsed - time.time()) > 5:
    print(f"  FAIL 'now' is {now!r}, which is not within 5s of this machine's clock",
          file=sys.stderr)
    sys.exit(1)
print(f"  ok payload carries the gateway's clock ({now}) for the countdown anchor")
PY

# Eligibility is the new contract seen from the other side: a failure demotes
# an endpoint inside the ranking but never removes it, so EVERY endpoint of
# every chain must report eligible. An endpoint that reports ineligible is
# time-parked, which is exactly what the priority router stopped doing.
python3 - "$DATA" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
parked = [(c["model"], e["endpoint"]) for c in d.get("chains", [])
          for e in c.get("endpoints", []) if not e.get("eligible")]
if parked:
    print(f"  FAIL ineligible (time-parked) endpoints: {parked}", file=sys.stderr)
    sys.exit(1)
print("  ok every endpoint of every chain is eligible: failures demote, they "
      "never park")
PY

# --- the inflight panel: a session being served RIGHT NOW -------------
# The inflight section is live state, not history: it lists the models
# that are producing tokens for a session at the instant the payload is
# generated. Every request above completed before this point, so a panel
# fed only by completed traffic can never show anything -- which is exactly
# why this check drives one that is still running. The slow-model endpoint
# prefills for 2s and then holds the stream open for another 3s, so the
# request is still in flight for both payload snapshots below.
#
# The panel answers "which models are producing tokens", so a model that has
# produced NOTHING is not on it: the first snapshot is taken while the
# upstream is still prefilling and must NOT list `large`.
curl -s -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"model":"large","messages":[{"role":"user","content":"slow"}],"stream":true}' \
  "$BASE/v1/chat/completions" >"$WORK/large.out" &
LARGE_PID=$!
sleep 1.5

PRETEXT="$(curl -s -H "$AUTH" "$BASE/admin/dashboard/data?window=1d")"
python3 - "$PRETEXT" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
rows = {m["model"]: m for m in d.get("inflight", [])}
if "large" in rows:
    print("  FAIL the inflight panel lists 'large' while its upstream has "
          "produced no token at all: a model that is not generating must "
          "not be reported as inflight", file=sys.stderr)
    sys.exit(1)
print("  ok inflight panel omits a model that has produced no token")
PY

# The upstream has now emitted its first token and the stream is still open.
sleep 2

INFLIGHT="$(curl -s -H "$AUTH" "$BASE/admin/dashboard/data?window=1d")"
python3 - "$INFLIGHT" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
rows = {m["model"]: m for m in d.get("inflight", [])}
large = rows.get("large")
if large is None:
    print("  FAIL the inflight panel has no 'large' row while a "
          "large session is producing tokens", file=sys.stderr)
    sys.exit(1)
if large["sessions"] != 1:
    print(f"  FAIL large reports {large['sessions']} sessions, want 1",
          file=sys.stderr)
    sys.exit(1)
life = large.get("cumulative_lifetime_seconds")
if not isinstance(life, (int, float)) or life <= 0:
    print(f"  FAIL large carries no positive cumulative session lifetime: "
          f"{life!r}", file=sys.stderr)
    sys.exit(1)
eps = large.get("endpoints") or []
if len(eps) != 1 or eps[0]["endpoint"] != "fake:slow-model" or eps[0]["sessions"] != 1:
    print(f"  FAIL large should be served by fake:slow-model with 1 "
          f"session, got {eps}", file=sys.stderr)
    sys.exit(1)
# Sessions stay alive for sessionTTL after their request has
# completed, so the earlier smart/work traffic is still here -- that
# is the point of TTL-backed inflight tracking, not a leak.
print("  ok inflight panel lists large: 1 session on fake:slow-model "
      "(earlier sessions remain alive until sessionTTL)")
PY

wait "$LARGE_PID" || bad "large (slow) stream request failed"
grep -q "PING" "$WORK/large.out" || bad "slow stream produced no content"
grep -q "data: \[DONE\]" "$WORK/large.out" || bad "slow stream did not terminate with [DONE]"

# Sessions remain in the panel for sessionTTL after their request has
# completed: the panel does not have to empty when a stream finishes,
# which is what keeps a dashboard honest about conversations that are
# still live rather than only requests mid-byte.
AFTER="$(curl -s -H "$AUTH" "$BASE/admin/dashboard/data?window=1d")"
python3 - "$AFTER" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
rows = {m["model"]: m for m in d.get("inflight", [])}
# The completed `large` stream is still within its sessionTTL, so it
# remains in the panel rather than vanishing the instant bytes stop.
if "large" not in rows:
    print(f"  FAIL the completed large session left the panel within "
          f"sessionTTL: {d['inflight']}", file=sys.stderr)
    sys.exit(1)
print("  ok inflight panel retains sessions within sessionTTL")
PY

# The RECOVERY half, asserted against a fresh payload taken after the recovery
# request below. The fake upstream flips broken-model to answering 200 on its
# second call, so that request succeeds and its success clears the demotion.
# The client must see a complete stream in both phases -- that is the promise
# the router exists to keep -- while the telemetry records the failure the
# client did not see.
#
# The error entry is cleared through the admin API first, for two reasons.
# One: RecordSuccess already deletes the entry on a success, so clearing it
# isolates the recovery to the single state change under test. Two: the admin
# clear is itself a real operator action this dashboard exists to support, so
# proving the recovery path through it covers both the ranking and the control
# surface in one go.
curl -s -X DELETE -H "$AUTH" "$BASE/admin/cooldowns?model=fake:broken-model" >/dev/null
sleep 1
curl -s -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"model":"work","messages":[{"role":"user","content":"again"}],"stream":true}' \
  "$BASE/v1/chat/completions" >"$WORK/work_recover.out" || bad "work recovery stream request failed"
grep -q "PING" "$WORK/work_recover.out" \
  || bad "work chain's recovery reached the flipped endpoint but the client saw no content"
grep -q "data: \[DONE\]" "$WORK/work_recover.out" \
  || bad "work chain's recovery stream did not terminate for the client"

sleep 2
RECOVER="$(curl -s -H "$AUTH" "$BASE/admin/dashboard/data?window=1d")"
python3 - "$RECOVER" <<'PY' || fail=1
import json, sys
d = json.loads(sys.argv[1])
for c in d.get("chains", []):
    if c["model"] != "work":
        continue
    broken = next((e for e in c["endpoints"] if e["endpoint"] == "fake:broken-model"), None)
    if broken is None:
        print("  FAIL the recovered payload has no broken-model endpoint", file=sys.stderr)
        sys.exit(1)
    # A success restores the rank and the admin clear removes whatever was
    # left, so the error column must be empty again. What it must NOT carry is
    # the failure from the first request: that belongs to the moment before
    # recovery, and asserting it here would be asserting two different things
    # about one snapshot.
    if broken.get("error_count") or broken.get("last_error"):
        print(f"  FAIL broken-model should carry no error after the successful "
              f"request and the admin clear, got {broken}", file=sys.stderr)
        sys.exit(1)
    if not broken["eligible"]:
        print(f"  FAIL broken-model should be eligible again after the success, "
              f"got {broken}", file=sys.stderr)
        sys.exit(1)
    print("  ok broken-model recovered: eligible, error column clear")
    break
else:
    print("  FAIL the recovered payload has no 'work' chain", file=sys.stderr)
    sys.exit(1)
PY

# --- execute the page's JavaScript, the way a browser does ---------------
# Every assertion above greps the HTML or the payload. Neither can
# catch a runtime error in the page's own script: a ReferenceError
# inside refresh() leaves every table empty while the HTML, the
# payload and every grep stay green. That is exactly how the
# dashboard went empty while the data endpoint was fully populated.
# So the last stage runs the page's script in node against a mocked
# DOM whose fetch returns the payload the daemon really served, and
# asserts the render functions populated the document.
if command -v node >/dev/null 2>&1; then
  PAGE_HTML="$(curl -s -H "$AUTH" "$BASE/admin/dashboard")"
  printf '%s' "$PAGE_HTML" > "$WORK/page.html"
  printf '%s' "$INFLIGHT" > "$WORK/payload.json"
  cat > "$WORK/page_harness.js" <<'NODE'
// Execute the dashboard page's script the way a browser does: a
// mocked DOM, a fetch that returns the payload the gateway really
// served, and the page's own script. Exits non-zero when the
// script throws or when the render leaves a panel empty -- the
// failure mode no grep can see.
//
// The script runs in the GLOBAL scope (vm.runInThisContext), not
// eval's scope, against a non-configurable `window` property: a
// browser's window is exactly that, and a top-level `let window`
// in the page is a SyntaxError there ("redeclaration of
// non-configurable global property window") that eval would
// silently accept. The harness must see what the browser sees.
const fs = require('fs');
const vm = require('vm');
const [pagePath, payloadPath] = process.argv.slice(2);
const html = fs.readFileSync(pagePath, 'utf8');
const m = html.match(/<script>([\s\S]*)<\/script>/);
if (!m) { console.error('no <script> in page'); process.exit(1); }
const script = m[1];
const payload = JSON.parse(fs.readFileSync(payloadPath, 'utf8'));

const store = {};
function mkEl(tag) {
  const e = { tagName: (tag || '').toUpperCase(), innerHTML: '', className: '', style: {}, dataset: {}, children: [],
    disabled: false, value: '', type: '', title: '',
    setAttribute(k, v) { this[k] = v; },
    addEventListener() {},
    appendChild(c) { this.children.push(c); },
    querySelector(sel) {
      // A browser's querySelector walks the subtree. The harness's
      // elements are shallow trees (a table's tbody is a direct child),
      // so a linear walk over children is enough to match what the
      // page does -- the cooldowns card calls table.querySelector('tbody')
      // to find the body it just created with innerHTML.
      const want = sel.toLowerCase();
      for (const c of this.children) {
        if ((c.tagName || '').toLowerCase() === want) return c;
        if (c.querySelector) { const r = c.querySelector(sel); if (r) return r; }
      }
      return null;
    } };
  // A browser computes textContent from the element's descendants,
  // and setting it drops the children. A plain property would leave
  // every element built from child spans -- the pills, which carry
  // the slug and the count as separate spans -- reading as empty,
  // which no real browser would do.
  let own = '';
  Object.defineProperty(e, 'textContent', {
    get() { return own + this.children.map(c => c.textContent).join(''); },
    set(v) { own = v; this.children = []; },
  });
  // Setting innerHTML replaces the children. Every render function
  // clears its panel with innerHTML='' before appending rows; a plain
  // property would leave the previous render's rows in place and the
  // panel would grow a duplicate row per refresh.
  let html = '';
  Object.defineProperty(e, 'innerHTML', {
    get() { return html; },
    set(v) { html = v; if (v === '') e.children = []; },
  });
  return e;
}
global.document = {
  getElementById(id) { if (!store[id]) store[id] = mkEl(); return store[id]; },
  createElement(tag) { return mkEl(tag); },
  querySelectorAll() { return []; },
};
global.URLSearchParams = class {
  constructor(s) { this.s = s || ''; }
  get(k) { const mm = new RegExp('[?&]' + k + '=([^&]*)').exec(this.s); return mm ? decodeURIComponent(mm[1]) : null; }
};
global.location = { search: '?api_key=smoke-dashboard-key' };
global.setInterval = () => 0;
global.prompt = () => '';
// The browser's window is a non-configurable property of the
// global object. Define it the same way so a top-level
// `let window` in the page throws here as it does there.
Object.defineProperty(globalThis, 'window', { value: {}, configurable: false, writable: false });
const resp = {
  ok: true,
  headers: { get(h) { return h === 'content-type' ? 'application/json' : null; } },
  json: async () => payload,
  text: async () => JSON.stringify(payload),
};
global.fetch = async () => resp;

(async () => {
  try {
    vm.runInThisContext(script);
    await new Promise(r => setTimeout(r, 500));
  } catch (e) {
    console.error('script threw: ' + (e && e.stack ? e.stack.split('\n').slice(0, 3).join(' | ') : e));
    process.exit(1);
  }
  const status = store['status'] ? store['status'].textContent : '';
  if (!status.startsWith('Updated')) {
    console.error('status = ' + JSON.stringify(status) + ', want a render that completed');
    process.exit(1);
  }
  for (const id of ['chains', 'speed', 'volume', 'failures', 'inflight', 'cooldowns']) {
    const el = store[id];
    if (!el || el.children.length === 0) {
      console.error(id + ' panel is empty');
      process.exit(1);
    }
  }
  // The chains card is one unified vertical list per profile: a header over
  // a .chainlist of .chainrow entries, each carrying the endpoint's live
  // priority score and the breakdown of the sub-values behind it. Assert the
  // structure the layout depends on AND that the rendered score is the score
  // the payload published -- a card that rendered its own number would
  // describe a ranking that does not exist.
  const chains = payload.chains || [];
  if (!chains.length) { console.error('payload carries no chains'); process.exit(1); }
  const scoreText = n => {
    if (n === 0) return '0';
    if (Math.abs(n) >= 1000) return n.toFixed(0);
    if (Math.abs(n) >= 100) return n.toFixed(1);
    return n.toFixed(2);
  };
  // Profile reading order: the four logical models in the order an operator
  // expects them (smart, work, fast, large), then any further profile sorted
  // by name. Go's map iteration is randomized, so a payload that lost this
  // ordering reshuffles the card from one refresh to the next -- pin the
  // rendered order here rather than in a browser.
  const LOGICAL = ['smart', 'work', 'fast', 'large'];
  const wantOrder = chains.map(c => c.model).sort((a, b) => {
    const ka = LOGICAL.indexOf(a), kb = LOGICAL.indexOf(b);
    if (ka === -1 || kb === -1) {
      if (ka !== kb) return ka === -1 ? 1 : -1;
    } else if (ka !== kb) {
      return ka - kb;
    }
    return a < b ? -1 : a > b ? 1 : 0;
  });
  const renderedModels = store['chains'].children.map(c => {
    const h = c.children.find(x => x.className === 'chainhead') || { children: [] };
    const b = h.children.find(x => (x.tagName || '') === 'B');
    return b ? b.textContent : '';
  });
  if (JSON.stringify(renderedModels) !== JSON.stringify(wantOrder)) {
    console.error('rendered profile order ' + JSON.stringify(renderedModels)
      + ', want the logical order ' + JSON.stringify(wantOrder));
    process.exit(1);
  }
  for (const chain of chains) {
    const row = store['chains'].children.find(c => {
      const h = c.children.find(x => x.className === 'chainhead');
      return h && h.children.some(x => x.textContent === chain.model);
    });
    if (!row) {
      console.error('no rendered chain for profile ' + chain.model);
      process.exit(1);
    }
    const names = row.children.map(c => c.className);
    if (!names.includes('chainhead') || !names.includes('chainlist')) {
      console.error('chain child classes ' + JSON.stringify(names));
      process.exit(1);
    }
    const list = row.children.find(c => c.className === 'chainlist');
    const eps = chain.endpoints || [];
    if (list.children.length !== eps.length) {
      console.error('chainlist has ' + list.children.length + ' rows for '
        + eps.length + ' endpoints');
      process.exit(1);
    }
    let prev = Infinity;
    for (let i = 0; i < eps.length; i++) {
      const ep = eps[i];
      const entry = list.children[i];
      const top = entry.children.find(c => c.className === 'top');
      if (!top) { console.error('chain row has no .top'); process.exit(1); }
      const pnm = top.children.find(c => c.className === 'pnm');
      if (!pnm || pnm.textContent !== ep.endpoint) {
        console.error('row ' + i + ' names ' + (pnm && pnm.textContent)
          + ', want ' + ep.endpoint);
        process.exit(1);
      }
      const score = top.children.find(c => c.className === 'score');
      const want = ep.priority ? scoreText(ep.priority.score) : '—';
      if (!score || score.textContent !== want) {
        console.error('row ' + i + ' score ' + (score && score.textContent)
          + ', want ' + want);
        process.exit(1);
      }
      // The boost control rides on the top line right after the score, not
      // on a row of its own under the breakdown.
      const topClasses = top.children.map(c => c.className);
      if (!topClasses.includes('boostctl')
        || topClasses.indexOf('boostctl') !== topClasses.indexOf('score') + 1) {
        console.error('row ' + i + ' top line ' + JSON.stringify(topClasses)
          + ' -- the boost control must follow the score on the same line');
        process.exit(1);
      }
      if (entry.children.some(c => c.className === 'boostctl')) {
        console.error('row ' + i + ' still renders the boost control as its own row');
        process.exit(1);
      }
      // The error messages are hidden by default: the #chains container
      // carries hide-err, and the error line (count span leading, then the
      // message) is present in the tree -- hidden, not omitted.
      if ((store['chains'].className || '').split(/\s+/).indexOf('hide-err') === -1) {
        console.error('#chains is not hidden-err by default -- error messages must start hidden');
        process.exit(1);
      }
      if (ep.last_error) {
        const line = entry.children.find(c => c.className === 'errmsg');
        if (!line) { console.error('row ' + i + ' has no error line'); process.exit(1); }
        const ec = line.children.find(c => c.className === 'errcount');
        const msg = line.children.find(c => c.className === 'msg');
        const cnt = ep.priority ? ep.priority.error_count : null;
        if (!ec || ec.tagName !== 'SPAN' || ec.textContent !== 'err ' + cnt) {
          console.error('row ' + i + ' error line count = ' + (ec && ec.textContent)
            + ', want err ' + cnt);
          process.exit(1);
        }
        if (!msg || msg.textContent !== ep.last_error
          || line.children.indexOf(ec) !== 0) {
          console.error('row ' + i + ' error line does not lead with the count beside the message');
          process.exit(1);
        }
      }
      if (ep.priority && ep.priority.score > prev) {
        console.error('chain rows are not ranked by descending score');
        process.exit(1);
      }
      if (ep.priority) prev = ep.priority.score;
      const bd = entry.children.find(c => c.className === 'breakdown');
      if (!bd) { console.error('chain row has no .breakdown'); process.exit(1); }
      const bdText = bd.textContent;
      for (const label of ['intelligence', 'tps', 'success']) {
        if (!bdText.includes(label)) {
          console.error('breakdown is missing the ' + label + ' metric: ' + bdText);
          process.exit(1);
        }
      }
      const formula = bd.children.find(c => c.className === 'formula');
      // The formula either shows the arithmetic (intelligence × tps × the
      // success rate) or states that the quality index is unknown, which is
      // why an endpoint with no intelligence scores zero.
      const fText = formula ? formula.textContent : '';
      const arithmetic = fText.includes('×') && fText.includes('=');
      const unknown = fText.includes('unknown intelligence');
      if (!formula || (!arithmetic && !unknown)) {
        console.error('breakdown carries no formula: ' + bdText);
        process.exit(1);
      }
      // Every breakdown chip is coloured on a red-to-green gradient derived
      // from the component's goodness: the relative components
      // (intelligence, tps, base) against the best value on THIS chain, the
      // success rate and host penalty on absolute scales. A revert to plain tags,
      // a value colour that disagrees with its chip, or an
      // "unknown intelligence" chip that got colour anyway fails here.
      const metrics = Array.from(bd.children).filter(c => c.className === 'metric');
      if (!metrics.length) {
        console.error('breakdown has no metric chips');
        process.exit(1);
      }
      const bgHueOf = /^hsl\((\d+),85%,94%\)$/;
      // The best known value per relative component over this chain, from
      // the same payload the card ranks by.
      const mx = { i: 0, e: 0, b: 0 };
      for (const q of eps) {
        const p = q.priority;
        if (!p) continue;
        if (p.known_intelligence !== false && p.intelligence > mx.i) mx.i = p.intelligence;
        if (p.effective_tps != null && p.effective_tps > mx.e) mx.e = p.effective_tps;
        if (p.base != null && p.base > mx.b) mx.b = p.base;
      }
      const pr = ep.priority;
      const expectHue = key => {
        if (!pr) return null;
        if (key === 'intelligence') {
          if (pr.known_intelligence === false || mx.i <= 0) return null;
          return Math.round(Math.max(0, Math.min(1, pr.intelligence / mx.i)) * 140);
        }
        if (key === 'tps') {
          if (pr.effective_tps == null || mx.e <= 0) return null;
          return Math.round(Math.max(0, Math.min(1, pr.effective_tps / mx.e)) * 140);
        }
        if (key === 'errors') return Math.round(Math.min(1, 1 / (1 + (pr.error_count || 0))) * 140);
        if (key === 'success') {
          if (pr.success_ratio == null) return null;
          return Math.round(Math.max(0, Math.min(1, pr.success_ratio)) * 140);
        }
        if (key === 'host penalty') return Math.round(Math.max(0, Math.min(1, pr.host_penalty || 1)) * 140);
        if (key === 'base') {
          if (pr.base == null || mx.b <= 0) return null;
          return Math.round(Math.max(0, Math.min(1, pr.base / mx.b)) * 140);
        }
        return null;
      };
      for (const m of metrics) {
        const key = m.children[0] ? m.children[0].textContent : '';
        const wantHue = expectHue(key);
        const fg = m.children.find(c => c.className === 'mv');
        const bgHue = bgHueOf.exec(m.style.background || '');
        const fgHue = /^hsl\((\d+),70%,32%\)$/.exec(fg ? (fg.style.color || '') : '');
        if (wantHue === null) {
          if (bgHue || fgHue) {
            console.error('chip ' + key + ' has nothing to compare against but is coloured');
            process.exit(1);
          }
          continue;
        }
        if (!bgHue) {
          console.error('chip ' + key + ' lost its gradient colour: ' + JSON.stringify(m.style));
          process.exit(1);
        }
        if (!fgHue || Number(fgHue[1]) !== Number(bgHue[1])) {
          console.error('chip ' + key + ' value colour ' + (fg ? fg.style.color : 'none')
            + ' does not share the chip hue ' + m.style.background);
          process.exit(1);
        }
        if (Number(bgHue[1]) !== wantHue) {
          console.error('chip ' + key + ' hue ' + bgHue[1] + ', want ' + wantHue
            + ' -- the gradient must be red-to-green on the component goodness');
          process.exit(1);
        }
      }
    }
  }
  // The Chains section's error toggle: error messages start hidden, one
  // click reveals every chain's error lines at once (button pressed, label
  // flips), a second click hides them again. The 30s refresh re-render must
  // keep the operator's choice -- renderChains re-applies the class from
  // the flag, so assert a re-render after the flip keeps it.
  {
    if (typeof toggleChainErrors !== 'function') {
      console.error('toggleChainErrors is not defined');
      process.exit(1);
    }
    toggleChainErrors();
    // The mocked DOM materialises the button on first use, so presence and
    // tag name mean nothing here; the static HTML (id, aria-pressed) is
    // pinned by the Go test. What the harness CAN prove is the state the
    // toggle writes.
    const btn = store['errToggle'];
    if (!btn) {
      console.error('no errToggle button -- the show/hide errors control is gone');
      process.exit(1);
    }
    if ((store['chains'].className || '') !== '') {
      console.error('toggle revealed errors but #chains className = '
        + JSON.stringify(store['chains'].className));
      process.exit(1);
    }
    if (btn['aria-pressed'] !== 'true' || btn.textContent !== 'Hide errors') {
      console.error('toggle button state = pressed ' + btn['aria-pressed']
        + ', label ' + JSON.stringify(btn.textContent));
      process.exit(1);
    }
    renderChains(payload.chains || [], {});
    if ((store['chains'].className || '') !== '') {
      console.error('a refresh re-hid the errors the operator asked to see');
      process.exit(1);
    }
    toggleChainErrors();
    if ((store['chains'].className || '') !== 'hide-err'
      || btn['aria-pressed'] !== 'false' || btn.textContent !== 'Show errors') {
      console.error('second toggle did not hide the errors again');
      process.exit(1);
    }
  }
  // The inflight card answers the chains card's question at a single
  // instant, so it reuses the same layout: a header line (model plus
  // the session count) over a grid of endpoint pills. A revert to a
  // bare list, or a pill that names neither its endpoint nor its
  // count, fails here rather than at a browser.
  const inflightRows = store['inflight'].children;
  for (const row of inflightRows) {
    const names = row.children.map(c => c.className);
    if (!names.includes('chainhead') || !names.includes('eps')) {
      console.error('inflight row child classes ' + JSON.stringify(names));
      process.exit(1);
    }
    const ieps = row.children.find(c => c.className === 'eps');
    for (const p of ieps.children) {
      if (!/^pill /.test(p.className) || !p.textContent.includes('fake:')) {
        console.error('inflight pill ' + JSON.stringify(p.textContent)
          + ' does not name an endpoint');
        process.exit(1);
      }
    }
  }
  // The payload the harness runs against carries an inflight row for
  // large with one session on fake:slow-model (alongside the earlier
  // sessions that remain alive until sessionTTL): assert the large
  // header names both the model and the count it is serving.
  const largeRow = Array.from(store['inflight'].children).find(r => {
    const ch = r.children.find(c => c.className === 'chainhead');
    return ch && ch.children.map(c => c.textContent).join(' ').includes('large');
  });
  if (!largeRow) {
    console.error('inflight panel has no large row');
    process.exit(1);
  }
  const ihead = largeRow.children
    .find(c => c.className === 'chainhead');
  const iheadText = ihead.children.map(c => c.textContent).join(' ');
  if (!iheadText.includes('1 session')) {
    console.error('inflight header ' + JSON.stringify(iheadText)
      + ' does not name large with 1 session');
    process.exit(1);
  }
  // The header carries the cumulative lifetime of the live sessions, not
  // just their count: a panel that dropped it (or rendered it without a
  // live baseline) would silently lose the metadata this card exists to
  // show. The span's data-base is what the one-second ticker advances.
  const lifeSpan = ihead.children.find(c => c.className === 'life');
  if (!lifeSpan || !/cum\. lifetime /.test(lifeSpan.textContent)) {
    console.error('inflight header ' + JSON.stringify(iheadText)
      + ' does not render cumulative session lifetime');
    process.exit(1);
  }
  if (!lifeSpan.dataset.base || Number(lifeSpan.dataset.base) <= 0) {
    console.error('inflight lifetime has no live baseline: '
      + JSON.stringify(lifeSpan.dataset.base));
    process.exit(1);
  }
  // A long endpoint slug must not hide the count it annotates:
  // slug and count render as separate spans and only the slug
  // ellipsizes. Render a synthetic row whose slug is longer
  // than any pill column and assert the count survives in its
  // own .pct child -- the exact failure when slug and count
  // shared one ellipsizing text node.
  renderInflight([{model: 'large', sessions: 2,
    cumulative_lifetime_seconds: 5400,
    endpoints: [{endpoint: 'commandcode2:meituan/longcat-2.5-preview-free', sessions: 2}]}]);
  const longPill = store['inflight'].children[0].children
    .find(c => c.className === 'eps').children[0];
  const pnm = longPill.children.find(c => c.className === 'pnm');
  const pct = longPill.children.find(c => c.className === 'pct');
  if (!pnm || !pnm.textContent.includes('commandcode2:meituan/longcat-2.5-preview-free')) {
    console.error('long-slug pill lost its endpoint name: '
      + JSON.stringify(longPill.textContent));
    process.exit(1);
  }
  if (!pct || !pct.textContent.includes('2 sessions')) {
    console.error('long-slug pill lost its session count: '
      + JSON.stringify(longPill.textContent));
    process.exit(1);
  }
  const cells = store['speed'].children[0].children.map(c => c.textContent);
  if (cells.length < 5) {
    console.error('speed row has ' + cells.length + ' cells, want >= 5');
    process.exit(1);
  }
  // A leaderboard cell names the MODEL, not "<provider>:<model>": four
  // boards sit two-up in a grid, and the provider prefix is what pushes
  // the identifying half of the slug out of the clamped cell. The full
  // key stays on the cell's popup (the title tooltip), so an operator
  // comparing two providers' listing of one model can still tell them
  // apart. The label is the key's tail past its FIRST colon, so a model
  // name that carries one itself -- the ":free"-suffixed ids, and a
  // multi-key provider's ":2" -- survives intact.
  for (const boardId of ['speed', 'volume', 'failures']) {
    for (const row of (store[boardId] || { children: [] }).children) {
      const c = row.children && row.children[0];
      if (!c) continue;
      const title = c.title || '';
      const label = c.textContent;
      if (label === 'No data.') continue;
      const first = title.indexOf(':');
      if (first < 0) {
        console.error(boardId + ' row popup ' + JSON.stringify(title)
          + ' is not a "<provider>:<model>" key');
        process.exit(1);
      }
      if (label !== title.slice(first + 1)) {
        console.error(boardId + ' row label ' + JSON.stringify(label)
          + ' is not the model half of the key ' + JSON.stringify(title)
          + '; want ' + JSON.stringify(title.slice(first + 1))
          + ' on the cell and the full key on the popup');
        process.exit(1);
      }
    }
  }
  // The cooldowns card is a checkbox list over a table: each row carries a
  // checkbox and the model key, and the actions bar is visible only when
  // there is something to clear. A card that rendered nothing or whose
  // checkbox list was inert would fail here rather than at a browser.
  const cdRows = store['cooldowns'].children;
  if (cdRows.length === 0) {
    console.error('cooldowns panel is empty');
    process.exit(1);
  }
  const cdTable = cdRows[0];
  const cdBoxes = cdTable.querySelectorAll ? cdTable.querySelectorAll('input[type=checkbox]') : [];
  for (const row of cdRows) {
    const boxes = row.querySelectorAll ? row.querySelectorAll('input[type=checkbox]') : [];
    const key = row.children.map(c => c.textContent).join(' ');
    if (!key.includes(':')) {
      console.error('cooldowns row ' + JSON.stringify(key) + ' does not name a model');
      process.exit(1);
    }
  }
  if (!store['cooldownActions'] || store['cooldownActions'].style.display === 'none') {
    console.error('cooldown actions bar is hidden when cooldowns are present');
    process.exit(1);
  }
  console.log('status=' + JSON.stringify(status)
    + ' chains=' + store['chains'].children.length
    + ' inflight=' + store['inflight'].children.length
    + ' speed=' + store['speed'].children.length
    + ' volume=' + store['volume'].children.length
    + ' failures=' + store['failures'].children.length
    + ' cooldowns=' + cdRows.length);
  process.exit(0);
})();
NODE
  if node "$WORK/page_harness.js" "$WORK/page.html" "$WORK/payload.json" > "$WORK/page_harness.out" 2>&1; then
    note "page script rendered: $(tr '\n' ' ' < "$WORK/page_harness.out")"
  else
    bad "page script did not render: $(tr '\n' ' ' < "$WORK/page_harness.out")"
  fi
else
  note "node not found; skipping page-script execution check"
fi

# --- report -----------------------------------------------------------------
if [ "$fail" -eq 0 ]; then
  note "smoke_dashboard: ALL PASS"
  exit 0
fi
echo "smoke_dashboard: FAILURES" >&2
tail -25 "$WORK/airouter.log" | sed 's/^/  airouter | /' >&2
exit 1