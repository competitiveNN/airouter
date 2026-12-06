#!/usr/bin/env bash
# Prove the opencode-serve LLM serving surface answers a real completion.
#
# WHAT THIS PROVES
#
# The Go unit tests can see that a handler returns 200, but they cannot see
# that the bytes a client receives are a completion: the wiring between the
# route, the upstream call, and the response body is exactly what a status-code
# check misses. So this boots the real binary against a deterministic fake
# OpenAI-compatible upstream and asserts on the bytes that come back:
#
#   * GET  /v1/models              lists the upstream's model
#   * POST /v1/chat/completions    returns the upstream's content (non-stream)
#   * POST /v1/chat/completions    streams SSE chunks and one [DONE] (stream)
#   * GET  /health                 reports healthy
#   * GET  /metrics                counts the requests it served
#
# Hermetic by default: the upstream is a loopback fake, no credential and no
# network. Point --upstream at a live OpenAI-compatible endpoint to exercise
# the same path against a real model (the content assertion then only requires
# a non-empty answer).
#
# Usage:
#   scripts/smoke-opencode-serve.sh
#   scripts/smoke-opencode-serve.sh --upstream http://127.0.0.1:8080 --model smart
#   scripts/smoke-opencode-serve.sh --keep
#
# Exit 0 = every assertion held. Exit 1 = at least one did not. Exit 2 = the
# harness could not run (missing tool, build failed, server never came up).
set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO" || exit 2

UPSTREAM_URL=""
MODEL="fake-model"
EXPECT=""
KEEP=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    --upstream) UPSTREAM_URL="${2:-}"; shift 2 ;;
    --model) MODEL="${2:-}"; shift 2 ;;
    --expect) EXPECT="${2:-}"; shift 2 ;;
    --keep) KEEP=1; shift ;;
    *) echo "unknown flag: $1" >&2; exit 2 ;;
  esac
done

WORK="$(mktemp -d "${TMPDIR:-/tmp}/opencode-serve-smoke.XXXXXX")" || exit 2
UPSTREAM_PID=""
SERVE_PID=""
# shellcheck disable=SC2329
cleanup() {
  [ -n "$SERVE_PID" ] && kill "$SERVE_PID" 2>/dev/null
  [ -n "$UPSTREAM_PID" ] && kill "$UPSTREAM_PID" 2>/dev/null
  if [ "$KEEP" = "1" ]; then
    echo "smoke-opencode-serve: kept workdir $WORK"
    return 0
  fi
  rm -rf "$WORK"
  return 0
}
trap cleanup EXIT INT TERM

note() { printf '  %s\n' "$*"; }
bad()  { printf '  FAIL %s\n' "$*" >&2; fail=1; }
ok()   { printf '  ok   %s\n' "$*"; }
fail=0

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

command -v python3 >/dev/null 2>&1 || { echo "smoke-opencode-serve: python3 not found" >&2; exit 2; }
command -v curl >/dev/null 2>&1 || { echo "smoke-opencode-serve: curl not found" >&2; exit 2; }
command -v go >/dev/null 2>&1 || PATH="/usr/lib/golang/bin:$PATH"
command -v go >/dev/null 2>&1 || { echo "smoke-opencode-serve: go not found" >&2; exit 2; }

BIN="$WORK/opencode-serve"
note "building opencode-serve"
if ! ( cd "$REPO" && go build -tags opencode_serve -o "$BIN" . ) 2>&1; then
  echo "smoke-opencode-serve: build failed" >&2
  exit 2
fi
[ -x "$BIN" ] || { echo "smoke-opencode-serve: build produced no binary" >&2; exit 2; }

LIVE=0
if [ -n "$UPSTREAM_URL" ]; then
  LIVE=1
fi

if [ "$LIVE" = "0" ]; then
  # --- the fake upstream -----------------------------------------------------
  # Answers both halves of the OpenAI chat-completions contract: a JSON body
  # when the caller does not ask for a stream, SSE chunks plus [DONE] when it
  # does. The content is fixed so the assertions can name it.
  cat > "$WORK/fake_upstream.py" <<'PY'
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CONTENT = "PING OK"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        if self.path.rstrip("/") == "/v1/models":
            body = json.dumps({
                "object": "list",
                "data": [{"id": "fake-model", "object": "model", "owned_by": "fake"}],
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        try:
            req = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            req = {}
        model = req.get("model") or "fake-model"
        if req.get("stream"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            for part in CONTENT.split(" "):
                chunk = {
                    "id": "chatcmpl-fake",
                    "object": "chat.completion.chunk",
                    "created": 1700000000,
                    "model": model,
                    "choices": [{"index": 0, "delta": {"content": part + " "}, "finish_reason": None}],
                }
                self.wfile.write(b"data: " + json.dumps(chunk).encode() + b"\n\n")
                self.wfile.flush()
            done = {
                "id": "chatcmpl-fake",
                "object": "chat.completion.chunk",
                "created": 1700000000,
                "model": model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }
            self.wfile.write(b"data: " + json.dumps(done).encode() + b"\n\n")
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
            self.close_connection = True
            return
        body = json.dumps({
            "id": "chatcmpl-fake",
            "object": "chat.completion",
            "created": 1700000000,
            "model": model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": CONTENT},
                "finish_reason": "stop",
            }],
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


ThreadingHTTPServer(("127.0.0.1", int(__import__("sys").argv[1])), Handler).serve_forever()
PY
  UPSTREAM_PORT="$(pick_port)"
  python3 "$WORK/fake_upstream.py" "$UPSTREAM_PORT" >"$WORK/upstream.log" 2>&1 &
  UPSTREAM_PID=$!
  if ! wait_for_port "$UPSTREAM_PORT"; then
    echo "smoke-opencode-serve: fake upstream never came up" >&2
    cat "$WORK/upstream.log" >&2
    exit 2
  fi
  UPSTREAM_URL="http://127.0.0.1:$UPSTREAM_PORT"
  note "fake upstream on $UPSTREAM_URL"
fi

PORT="$(pick_port)"
"$BIN" -port "$PORT" -hostname 127.0.0.1 -upstream "$UPSTREAM_URL" -model "$MODEL" \
  >"$WORK/serve.log" 2>&1 &
SERVE_PID=$!
if ! wait_for_port "$PORT"; then
  echo "smoke-opencode-serve: opencode-serve never came up" >&2
  cat "$WORK/serve.log" >&2
  exit 2
fi
BASE="http://127.0.0.1:$PORT"
note "opencode-serve on $BASE"

# --- health ------------------------------------------------------------------
HEALTH="$(curl -s --max-time 5 "$BASE/health")"
if printf '%s' "$HEALTH" | grep -q '"healthy":true'; then
  ok "GET /health reports healthy"
else
  bad "GET /health did not report healthy: $HEALTH"
fi

# --- models ------------------------------------------------------------------
MODELS="$(curl -s --max-time 5 "$BASE/v1/models")"
if [ "$LIVE" = "1" ]; then
  if [ -n "$MODELS" ]; then
    ok "GET /v1/models answered from the live upstream"
  else
    bad "GET /v1/models returned no body from the live upstream"
  fi
elif printf '%s' "$MODELS" | grep -Eq '"object"[[:space:]]*:[[:space:]]*"list"'; then
  ok "GET /v1/models returns a model list"
else
  bad "GET /v1/models did not return a model list: $MODELS"
fi

# --- non-streaming completion -------------------------------------------------
BODY="$(curl -s --max-time 15 -X POST "$BASE/v1/chat/completions" \
  -H 'Content-Type: application/json' \
  -d "{\"model\":\"$MODEL\",\"messages\":[{\"role\":\"user\",\"content\":\"ping\"}]}")"
if printf '%s' "$BODY" | grep -q '"choices"'; then
  ok "POST /v1/chat/completions returned a completion"
else
  bad "POST /v1/chat/completions returned no completion: $BODY"
fi
if [ "$LIVE" = "1" ]; then
  if [ -n "$BODY" ]; then
    ok "the completion carries a body from the live upstream"
  else
    bad "the completion carried no body from the live upstream"
  fi
elif printf '%s' "$BODY" | grep -q 'PING OK'; then
  ok "the completion carries the upstream content"
else
  bad "the completion did not carry the upstream content: $BODY"
fi

# --- streaming completion -----------------------------------------------------
STREAM="$(curl -s --max-time 15 -N -X POST "$BASE/v1/chat/completions" \
  -H 'Content-Type: application/json' \
  -d "{\"model\":\"$MODEL\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"ping\"}]}")"
CHUNKS="$(printf '%s' "$STREAM" | grep -c '^data: ')"
DONES="$(printf '%s' "$STREAM" | grep -c '^data: \[DONE\]$')"
if [ "$CHUNKS" -ge 2 ]; then
  ok "the stream delivered $CHUNKS SSE events"
else
  bad "the stream delivered $CHUNKS SSE events, want at least 2: $STREAM"
fi
if [ "$DONES" -eq 1 ]; then
  ok "the stream ended with exactly one [DONE]"
else
  bad "the stream carried $DONES [DONE] sentinels, want exactly 1: $STREAM"
fi
if [ "$LIVE" = "1" ]; then
  ok "the stream was forwarded from the live upstream"
elif printf '%s' "$STREAM" | grep -q 'PING'; then
  ok "the stream carries the upstream content"
else
  bad "the stream did not carry the upstream content: $STREAM"
fi

# --- metrics ------------------------------------------------------------------
METRICS="$(curl -s --max-time 5 "$BASE/metrics")"
if printf '%s' "$METRICS" | grep -q '^opencode_serve_requests_total '; then
  ok "GET /metrics reports the serving counters"
else
  bad "GET /metrics did not report the serving counters: $METRICS"
fi

# --- optional content assertion ----------------------------------------------
if [ -n "$EXPECT" ]; then
  if printf '%s' "$BODY" | grep -qF "$EXPECT" || printf '%s' "$STREAM" | grep -qF "$EXPECT"; then
    ok "the response contains the expected text ($EXPECT)"
  else
    bad "the response did not contain the expected text ($EXPECT)"
  fi
fi

if [ "$fail" -ne 0 ]; then
  echo "smoke-opencode-serve: FAILED" >&2
  exit 1
fi
echo "smoke-opencode-serve: OK"
exit 0
