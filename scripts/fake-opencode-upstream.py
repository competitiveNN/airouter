#!/usr/bin/env python3
"""A fake OpenCode gateway that enforces the client-attribution headers.

WHY THIS EXISTS

The real `opencode.ai/zen/v1` cannot be used to test that airouter sends the
OpenCode client-attribution headers, for two independent reasons:

  1. `space-bunny-free` is the only model this key is entitled to, and it
     answers HTTP 200 **with or without** the headers. A live check asserting
     a 200 therefore passes even if `opencodeRequestHeaders()` were deleted.
  2. Every other model answers `403 FreeTierError` regardless, so there is no
     second model to make the headers load-bearing.

This fake closes that hole hermetically. With `--require-headers` (the default)
it reproduces the real upstream's contract: no (or malformed) attribution
headers => 403 FreeTierError, exactly as opencode.ai does. So a green
end-to-end run against this fake *is* the proof that the headers are emitted on
the wire, with no credential and no network.

It also serves both response modes, unlike scripts/fake-sse-upstream.py, which
always streams and so cannot back the non-stream half of the routing check.

Usage:
    python3 scripts/fake-opencode-upstream.py --port 9099
    python3 scripts/fake-opencode-upstream.py --port 9099 --no-require-headers
"""

from __future__ import annotations

import argparse
import json
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# The contract the real gateway enforces, and the one airouter must satisfy.
REQUIRED_HEADERS = {
    "x-opencode-client": "cli",
    "x-opencode-project": "default",
}
# Generated per request by airouter, so only the shape is checked, not a value.
REQUIRED_PATTERNS = {
    "x-opencode-request": re.compile(r"^msg_[0-9a-f]{12}[0-9A-Za-z]{14}$"),
}
# The canonical OpenCode session shape, `ses_<12 hex><14 base62>`.
#
# Measured live against opencode.ai/zen/v1 on 2026-10-01: a session id in ANY
# other shape -- absent, `ctx:<hex>`, or the `ses_`+32hex airouter used to send
# -- is answered with `403 FreeTierError` even when every other free-tier
# condition is satisfied. So the format is load-bearing, not cosmetic.
SESSION_PATTERN = re.compile(r"^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$")
# ... and since 2026-10-13 the shape alone is not enough. The gateway decodes
# the 12 hex characters as a KSUID value -- bit-inverted for a session id,
# plain for a message id -- and refuses an id whose decoded counter (the low
# 12 bits) is larger than a real client could mint in one millisecond.
# Measured live 2026-10-13: counters 0-60 are admitted, 70 and up answer
# `403 FreeTierError`. Random hex decodes to an arbitrary counter and so fails
# on ~every request, which is the regression that made every proxied
# free-model request fail until the ids became real KSUIDs.
KSUID_WIDTH = (1 << 48) - 1
KSUID_COUNTER_MAX = 64


def opencode_id_problem(kind: str, value: str) -> str | None:
    """Return why this id would be refused by the free-tier gate, or None.

    `kind` is "session" (descending KSUID) or "request" (ascending KSUID).
    """
    if kind == "session":
        if not SESSION_PATTERN.match(value):
            return f"{value!r} is not ses_<12hex><14base62>"
    elif not REQUIRED_PATTERNS["x-opencode-request"].match(value):
        return f"{value!r} is not msg_<12hex><14base62>"
    val = int(value[4:16], 16)
    if kind == "session":
        val = ~val & KSUID_WIDTH
    counter = val & 0xFFF
    if counter >= KSUID_COUNTER_MAX:
        return (f"{value!r} decodes to KSUID counter {counter}; the gate "
                f"refuses counters >= {KSUID_COUNTER_MAX}")
    return None

# The gate also inspects the body. Measured live 2026-12-03 against
# opencode.ai/inference/openai/v1 (big-pickle, attribution headers present):
#
#   * stream must be true;
#   * the first message must be the official CLI agent system prompt; and
#   * `tools` must be the official CLI toolset.
#
# The official prompt alone answers 429 FreeUsageLimitError, the official
# toolset alone answers 429, and the pair answers 200. A generic system
# prompt of any length answers 429, so the gate matches the prompt CONTENT.
# The client's own system prompt and tools may follow the official ones.
#
# Off by default: the routing check drives bare chat completions through
# airouter, which is a legitimate shape for a non-free request. Turn it on with
# --require-gate-body to prove a client satisfies the full contract.
GATE_TOOLS = (
    "edit", "glob", "grep", "question", "read", "shell", "skill",
    "subagent", "webfetch", "websearch", "write", "execute",
)
# The marker the official agent prompt carries (packages/core: the agent
# system prompt starts with this sentence).
GATE_SYSTEM_MARKER = "You are an AI agent running in OpenCode"


def _gate_body_problem(req: dict) -> str | None:
    """Return why this body would be rejected by the free-tier gate."""
    if not req.get("stream"):
        return "stream is not true"
    opts = req.get("stream_options")
    if not isinstance(opts, dict) or opts.get("include_usage") is not True:
        return "stream_options.include_usage is not true"
    messages = req.get("messages")
    if not isinstance(messages, list) or not messages:
        return "body has no messages array"
    first = messages[0]
    if not isinstance(first, dict):
        return "first message is not an object"
    content = first.get("content")
    if first.get("role") != "system" or not isinstance(content, str) \
            or GATE_SYSTEM_MARKER not in content:
        return (f"first message is not the official system prompt "
                f"(role={first.get('role')!r})")
    tools = req.get("tools")
    if not isinstance(tools, list):
        return "body has no tools array"
    names = set()
    schemas = {}
    for tool in tools:
        if not isinstance(tool, dict):
            continue
        # chat-completions nests the name under `function`; responses puts it flat
        fn = tool.get("function")
        name = fn.get("name") if isinstance(fn, dict) else tool.get("name")
        params = fn.get("parameters") if isinstance(fn, dict) else tool.get("parameters")
        if isinstance(name, str):
            names.add(name)
            if isinstance(params, dict):
                schemas.setdefault(name, params)
    missing = [n for n in GATE_TOOLS if n not in names]
    if missing:
        return f"tools is missing {','.join(missing)} (has {sorted(names)})"
    # The gate inspects the parameter SCHEMA, not just the name: measured
    # live against opencode.ai/inference/openai/v1 on 2026-10-15, a `read`
    # tool whose parameters is `{"type":"object","properties":{}}` is refused
    # with 403 FreeTierError, while one carrying any property passes. An
    # empty schema is exactly what airouter used to emit, so the fake has to
    # reject it too or the routing check would go green against a weaker
    # contract than production enforces.
    for name in GATE_TOOLS:
        params = schemas.get(name)
        if not isinstance(params, dict):
            return f"tool {name!r} has no parameters schema"
        props = params.get("properties")
        if not isinstance(props, dict) or not props:
            return (f"tool {name!r} parameters has no properties "
                    f"({json.dumps(params)})")
    return None

CHUNKS = ("PING", " OK")
DEFAULT_MODEL = "space-bunny-free"

# Request counter for --empty-first. Module-level so the handler (one instance,
# possibly on several threads) can share it without threading a value through.
_SERVED = 0


def _next_serve_index() -> int:
    global _SERVED
    _SERVED += 1
    return _SERVED


def free_tier_error(message: str) -> bytes:
    """The exact body opencode.ai returns, so a 403 here is recognisable."""
    return json.dumps(
        {
            "type": "error",
            "error": {
                "type": "FreeTierError",
                "message": message,
            },
        }
    ).encode()


def usage_limit_error(message: str) -> bytes:
    """The body opencode.ai returns when the free-tier gate refuses a request."""
    return json.dumps(
        {
            "type": "error",
            "error": {
                "type": "FreeUsageLimitError",
                "message": message,
            },
        }
    ).encode()


def event(payload: dict) -> bytes:
    return b"data: " + json.dumps(payload).encode() + b"\n\n"


def chunk(model: str, delta: dict, finish: str | None = None) -> bytes:
    return event(
        {
            "id": "chatcmpl-fake",
            "object": "chat.completion.chunk",
            "created": 1700000000,
            "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        }
    )


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    require_headers = True
    require_gate_body = False
    empty_first = 0

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003 - keep output readable
        pass

    def _attribution_problem(self) -> str | None:
        """Return why this request would be rejected upstream, or None."""
        ua = self.headers.get("User-Agent", "")
        if not ua.startswith("opencode/"):
            return f"User-Agent {ua!r} is not an opencode client"
        for name, want in REQUIRED_HEADERS.items():
            got = self.headers.get(name, "")
            if got != want:
                return f"{name}={got!r}, want {want!r}"
        for name, pattern in REQUIRED_PATTERNS.items():
            got = self.headers.get(name, "")
            if not pattern.match(got):
                return f"{name}={got!r} does not match {pattern.pattern}"
        session = self.headers.get("x-opencode-session", "")
        problem = opencode_id_problem("session", session)
        if problem:
            return f"x-opencode-session: {problem}"
        # For opencode providers, the routing backend reads x-opencode-session-id
        # (not X-Session-ID). The official CLI does NOT send X-Session-ID or
        # x-session-affinity for opencode providers. x-opencode-session-id must
        # match x-opencode-session.
        routing_session = self.headers.get("x-opencode-session-id", "")
        if not routing_session:
            return "x-opencode-session-id is absent; the routing backend sees no session"
        problem = opencode_id_problem("session", routing_session)
        if problem:
            return f"x-opencode-session-id: {problem}"
        if routing_session != session:
            return (f"x-opencode-session-id={routing_session!r} disagrees with "
                    f"x-opencode-session={session!r}")
        request_id = self.headers.get("x-opencode-request", "")
        problem = opencode_id_problem("request", request_id)
        if problem:
            return f"x-opencode-request: {problem}"
        return None

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        body = json.dumps(
            {"object": "list", "data": [{"id": DEFAULT_MODEL, "object": "model",
                                         "created": 1700000000, "owned_by": "opencode"}]}
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        model = DEFAULT_MODEL
        stream = False
        req: dict = {}
        try:
            length = int(self.headers.get("Content-Length") or 0)
            req = json.loads(self.rfile.read(length) or b"{}")
            model = req.get("model") or model
            stream = bool(req.get("stream"))
        except Exception:
            pass

        if self.require_gate_body:
            problem = _gate_body_problem(req)
            if problem:
                body = usage_limit_error(
                    "Free usage limit reached. Free models work in OpenCode "
                    "(https://opencode.ai)"
                )
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

        if self.require_headers:
            problem = self._attribution_problem()
            if problem:
                body = free_tier_error(
                    "OpenCode's free tier can only be used from within OpenCode"
                )
                self.send_response(403)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

        if stream:
            self._stream(model)
        else:
            self._complete(model)

    def _served_empty(self) -> bool:
        """True when this request should come back 200 with no content.

        Reproduces an artifact seen live on 2026-09-30 against
        opencode.ai/zen/v1: HTTP 200, no cooldown, no timeout, and no
        usable content. A harness that only treats non-200 as failure calls that a
        routing fault; it is an upstream artifact and must be retried.
        Both response modes reproduce it, because airouter's gate-body
        rewrite sends stream=true upstream for every chat completion.

        The preflight is excepted: it is a liveness probe whose only
        assertion is the status code, so an artifact here would be
        unobserved and would spend the --empty-first budget on a
        request nothing checks. The check marks its preflight with a
        private header for exactly this purpose.
        """
        if self.headers.get("x-opencode-preflight"):
            return False
        if not self.empty_first:
            return False
        return _next_serve_index() <= self.empty_first

    def _complete(self, model: str) -> None:
        empty = self._served_empty()
        message = {"role": "assistant", "content": "" if empty else "".join(CHUNKS)}
        if empty:
            # What the real gateway sends when a reasoning model spends the whole
            # budget before emitting anything.
            message["reasoning_content"] = "thinking"
        body = json.dumps(
            {
                "id": "chatcmpl-fake",
                "object": "chat.completion",
                "created": 1700000000,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "length" if empty else "stop",
                        "message": message,
                    }
                ],
                "usage": {"prompt_tokens": 12, "completion_tokens": 32 if empty else 3,
                          "total_tokens": 44 if empty else 15},
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _stream(self, model: str) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        empty = self._served_empty()
        body = b""
        if empty:
            # The streamed form of the artifact _complete reproduces:
            # the reasoning model spent the whole budget before emitting
            # any content, so the stream completes with no content
            # deltas at all -- a reasoning_content delta, then a
            # finish_reason "length" final chunk. airouter rewrites
            # every chat completion into the free-tier gate's shape
            # (stream=true), so this is the path the artifact takes.
            body += chunk(model, {"role": "assistant"})
            body += chunk(model, {"reasoning_content": "thinking"})
            body += chunk(model, {}, "length")
        else:
            body += chunk(model, {"role": "assistant", "content": ""})
            for text in CHUNKS:
                body += chunk(model, {"content": text})
            body += chunk(model, {}, "stop")
        body += event(
            {
                "id": "chatcmpl-fake",
                "object": "chat.completion.chunk",
                "created": 1700000000,
                "model": model,
                "choices": [],
                "usage": {"prompt_tokens": 12, "completion_tokens": 32 if empty else 3,
                          "total_tokens": 44 if empty else 15},
            }
        )
        body += b"data: [DONE]\n\n"
        self.wfile.write(body)
        self.wfile.flush()
        self.close_connection = True


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, default=9099)
    ap.add_argument("--delay", type=float, default=0.0, help="seconds to wait before responding")
    ap.add_argument(
        "--no-require-headers",
        action="store_true",
        help="serve every request, as space-bunny-free does; the negative control "
             "for the attribution assertion",
    )
    ap.add_argument(
        "--require-gate-body",
        action="store_true",
        help="also enforce the body half of the free-tier gate (stream=true, "
             "the official system prompt and the official toolset), as "
             "opencode.ai does since 2026-12-03",
    )
    ap.add_argument(
        "--empty-first",
        type=int,
        default=0,
        metavar="N",
        help="answer the first N requests with HTTP 200 and no "
             "content, reproducing the empty-completion artifact seen live",
    )
    args = ap.parse_args()

    if args.delay:
        time.sleep(args.delay)

    Handler.require_headers = not args.no_require_headers
    Handler.require_gate_body = args.require_gate_body
    Handler.empty_first = args.empty_first
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    srv.daemon_threads = True
    if not Handler.require_headers:
        mode = "accepting anything"
    elif Handler.require_gate_body:
        mode = "requiring attribution headers AND gate body"
    else:
        mode = "requiring attribution headers"
    print(f"fake-opencode-upstream on http://127.0.0.1:{args.port} ({mode})", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
