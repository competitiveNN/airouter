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
#   scripts/smoke-opencode-serve.sh --config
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
CONFIG_MODE=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    --upstream) UPSTREAM_URL="${2:-}"; shift 2 ;;
    --config) CONFIG_MODE=1; shift ;;
    --model) MODEL="${2:-}"; shift 2 ;;
    --expect) EXPECT="${2:-}"; shift 2 ;;
    --keep) KEEP=1; shift ;;
    *) echo "unknown flag: $1" >&2; exit 2 ;;
  esac
done

# In provider mode the client asks for a "provider/model" id, not a bare
# model name: the server resolves the provider straight from the id.
if [ "$CONFIG_MODE" = "1" ] && [ "$MODEL" = "fake-model" ]; then
  MODEL="opencode/big-pickle"
fi

WORK="$(mktemp -d "${TMPDIR:-/tmp}/opencode-serve-smoke.XXXXXX")" || exit 2
UPSTREAM_PID=""
SERVE_PID=""
# The fake upstream appends every request it receives here, so the opencode
# gate (forced stream, CLI toolset, attribution headers) can be proved on
# what the upstream actually saw.
UPSTREAM_LOG="$WORK/upstream-requests.log"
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
if ! ( cd "$REPO/src" && go build -tags opencode_serve -o "$BIN" . ) 2>&1; then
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
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CONTENT = "PING OK"
# Optional third argument: a file to append every received request to, so the
# opencode free-tier gate can be proved on what the upstream actually saw.
REQLOG = sys.argv[2] if len(sys.argv) > 2 else None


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
        if REQLOG:
            with open(REQLOG, "a") as f:
                f.write(json.dumps({
                    "model": req.get("model"),
                    "stream": req.get("stream"),
                    "sys_len": len(json.dumps(req.get("messages") or [])),
                    "tools": [
                        (t.get("function") or {}).get("name")
                        for t in (req.get("tools") or []) if isinstance(t, dict)
                    ],
                    "ses": self.headers.get("x-opencode-session"),
                    "auth": bool(self.headers.get("Authorization")),
                }) + "\n")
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
  python3 "$WORK/fake_upstream.py" "$UPSTREAM_PORT" "$UPSTREAM_LOG" >"$WORK/upstream.log" 2>&1 &
  UPSTREAM_PID=$!
  if ! wait_for_port "$UPSTREAM_PORT"; then
    echo "smoke-opencode-serve: fake upstream never came up" >&2
    cat "$WORK/upstream.log" >&2
    exit 2
  fi
  UPSTREAM_URL="http://127.0.0.1:$UPSTREAM_PORT"
  note "fake upstream on $UPSTREAM_URL"
fi

# In provider mode the upstream logs every request it receives, so the gate
# (forced stream, attribution headers, injected system prompt) can be proved
# by asserting on what the upstream actually saw.
CONFIG_PATH="$WORK/config.yaml"
if [ "$CONFIG_MODE" = "1" ]; then
  : > "$UPSTREAM_LOG"
  cat > "$CONFIG_PATH" <<YML
providers:
  fake:
    url: $UPSTREAM_URL
    api_key_envs:
      - SMOKE_FAKE_KEY
  opencode:
    url: $UPSTREAM_URL
    api_key_envs:
      - OPENCODE_API_KEY
      - OPENCODE_API_KEY_2
models:
  fast:
    chain:
      - provider: fake
        model: fake-model
  work:
    chain:
      - provider: opencode
        model: big-pickle
YML
  note "wrote provider config $CONFIG_PATH"
fi

PORT="$(pick_port)"
if [ "$CONFIG_MODE" = "1" ]; then
  SMOKE_FAKE_KEY=abc OPENCODE_API_KEY=xyz OPENCODE_API_KEY_2=yz2 \
    "$BIN" -port "$PORT" -hostname 127.0.0.1 -config "$CONFIG_PATH" \
    >"$WORK/serve.log" 2>&1 &
else
  "$BIN" -port "$PORT" -hostname 127.0.0.1 -upstream "$UPSTREAM_URL" -model "$MODEL" \
    >"$WORK/serve.log" 2>&1 &
fi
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

# --- provider mode: the opencode gate, seen from the upstream ----------------
if [ "$CONFIG_MODE" = "1" ]; then
  if printf '%s' "$MODELS" | grep -q 'opencode/big-pickle'; then
    ok "GET /v1/models advertises provider/model ids"
  else
    bad "GET /v1/models did not advertise opencode/big-pickle: $MODELS"
  fi

  # The gate rewrites the body before it leaves: stream is forced on, the CLI
  # toolset is attached and the system prompt is injected. The upstream log
  # is the only place where that is observable.
  REQS="$(cat "$UPSTREAM_LOG" 2>/dev/null || true)"
  REQ_COUNT="$(printf '%s' "$REQS" | grep -c . || true)"
  if [ "$REQ_COUNT" -ge 2 ]; then
    ok "the upstream saw $REQ_COUNT requests"
  else
    bad "the upstream saw $REQ_COUNT requests, want at least 2"
  fi
  if printf '%s' "$REQS" | grep -q '"stream": true'; then
    ok "the gate forced stream=true on the upstream request"
  else
    bad "the gate did not force stream=true: $REQS"
  fi
  # The required toolset is the one the repo's own fake upstream enforces, so
  # the assertion follows the source of truth instead of a copied list.
  read -r -a GATE_TOOL_LIST <<< "$(grep -A4 '^GATE_TOOLS = (' scripts/fake-opencode-upstream.py | grep -o '"[a-z]*"' | tr -d '"')"
  MISSING=""
  for t in "${GATE_TOOL_LIST[@]}"; do
    if ! printf '%s' "$REQS" | grep -q "\"$t\""; then
      MISSING="$MISSING $t"
    fi
  done
  if [ -z "$MISSING" ]; then
    ok "the gate attached the official CLI toolset"
  else
    bad "the gate did not attach:$MISSING"
  fi
  if printf '%s' "$REQS" | grep -q '"ses": "ses_'; then
    ok "the upstream saw the canonical x-opencode-session"
  else
    bad "the upstream did not see a canonical x-opencode-session: $REQS"
  fi
  if printf '%s' "$REQS" | grep -q '"auth": true'; then
    ok "the upstream saw the provider credentials"
  else
    bad "the upstream did not see the provider credentials: $REQS"
  fi
  # The client's messages are one user turn; the gate prepends the CLI system
  # prompt, so the upstream must see more than the client sent.
  CLIENT_SYS_LEN="$(printf '%s' '{"role":"user","content":"ping"}' | wc -c)"
  UPSTREAM_SYS_LEN="$(printf '%s' "$REQS" | grep -o '"sys_len": [0-9]*' | head -1 | grep -o '[0-9]*$')"
  if [ -n "${UPSTREAM_SYS_LEN:-}" ] && [ "$UPSTREAM_SYS_LEN" -gt "$CLIENT_SYS_LEN" ]; then
    ok "the gate injected the system prompt (sys_len $UPSTREAM_SYS_LEN > $CLIENT_SYS_LEN)"
  else
    bad "the gate did not inject the system prompt (sys_len ${UPSTREAM_SYS_LEN:-none} vs $CLIENT_SYS_LEN)"
  fi
fi

# --- metrics ------------------------------------------------------------------
METRICS="$(curl -s --max-time 5 "$BASE/metrics")"
if printf '%s' "$METRICS" | grep -q '^opencode_serve_requests_total '; then
  ok "GET /metrics reports the serving counters"
else
  bad "GET /metrics did not report the serving counters: $METRICS"
fi

# --- native opencode API -----------------------------------------------------
# The official `opencode serve` server does NOT speak /v1/chat/completions: it
# drives models through a session API under /api. The same client must be able
# to drive this server through that API, so the session flow is proved here:
# create a session, queue a prompt, wait for the agent to go idle, and read
# the assistant's answer back out of the message list.
if [ "$CONFIG_MODE" = "1" ]; then
  INFO="$(curl -s --max-time 5 "$BASE/api/info")"
  if printf '%s' "$INFO" | grep -q '"version"' && printf '%s' "$INFO" | grep -q '"paths"'; then
    ok "GET /api/info reports the server identity"
  else
    bad "GET /api/info did not report the server identity: $INFO"
  fi

  API_MODELS="$(curl -s --max-time 5 "$BASE/api/model")"
  if printf '%s' "$API_MODELS" | grep -q '"providerID":"opencode"'; then
    ok "GET /api/model advertises the provider/model pairs"
  else
    bad "GET /api/model did not advertise the provider/model pairs: $API_MODELS"
  fi

  SESSION="$(curl -s --max-time 5 -X POST "$BASE/api/session" \
    -H 'Content-Type: application/json' \
    -d '{"model":{"providerID":"opencode","id":"big-pickle"},"title":"smoke"}')"
  SESSION_ID="$(printf '%s' "$SESSION" | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["id"])' 2>/dev/null || true)"
  if printf '%s' "$SESSION_ID" | grep -q '^ses_'; then
    ok "POST /api/session created a session with the official id shape"
  else
    bad "POST /api/session did not create a session: $SESSION"
  fi

  PROMPT_RESP="$(curl -s --max-time 5 -X POST "$BASE/api/session/$SESSION_ID/prompt" \
    -H 'Content-Type: application/json' -d '{"text":"ping"}')"
  if printf '%s' "$PROMPT_RESP" | grep -q '"type":"user"'; then
    ok "POST /api/session/{id}/prompt queued the message"
  else
    bad "POST /api/session/{id}/prompt did not queue the message: $PROMPT_RESP"
  fi

  WAIT_CODE="$(curl -s --max-time 30 -o /dev/null -w '%{http_code}' \
    -X POST "$BASE/api/experimental/session/$SESSION_ID/wait")"
  if [ "$WAIT_CODE" = "204" ]; then
    ok "POST /api/experimental/session/{id}/wait returned 204 when the agent was done"
  else
    bad "the wait route returned $WAIT_CODE, want 204"
  fi

  MESSAGES="$(curl -s --max-time 5 "$BASE/api/session/$SESSION_ID/message")"
  if printf '%s' "$MESSAGES" | grep -q '"type":"assistant"'; then
    ok "GET /api/session/{id}/message carries the assistant's answer"
  else
    bad "GET /api/session/{id}/message carried no assistant message: $MESSAGES"
  fi
  if printf '%s' "$MESSAGES" | grep -q 'PING OK'; then
    ok "the assistant's answer carries the upstream content"
  else
    bad "the assistant's answer did not carry the upstream content: $MESSAGES"
  fi

  DEL_CODE="$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' -X DELETE "$BASE/api/session/$SESSION_ID")"
  if [ "$DEL_CODE" = "204" ]; then
    ok "DELETE /api/session/{id} removed the session"
  else
    bad "DELETE /api/session/{id} returned $DEL_CODE, want 204"
  fi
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
