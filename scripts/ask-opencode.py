#!/usr/bin/env python3
"""Ask an OpenAI-compatible or opencode-native endpoint one question.

Two wire protocols are supported, so the same command can drive the local
opencode-serve, the airouter gateway, or the OFFICIAL `opencode serve`
server:

  openai    OpenAI-compatible chat completions (POST /v1/chat/completions).
            Used by the local opencode-serve and by airouter.
  opencode  The official opencode v2 session API (POST /api/session,
            POST /api/session/{id}/prompt, POST
            /api/experimental/session/{id}/wait, GET
            /api/session/{id}/message). The official server does NOT serve
            /v1/chat/completions, so it needs its own path.

Usage:
  scripts/ask-opencode.py "What is 2+2?" --model fast
  scripts/ask-opencode.py fast "What is 2+2?"
  echo "explain closures" | scripts/ask-opencode.py --model opencode/big-pickle
  scripts/ask-opencode.py --model smart --stream "write a haiku"

  # the official opencode server (native session API):
  scripts/ask-opencode.py --target opencode \
      --base http://127.0.0.1:4096 --password "$OPENCODE_SERVER_PASSWORD" \
      --model opencode/iceman-free "What is 2+2?"

  # the `opencode serve --service` process spawned by the official CLI:
  # discovered through the CLI's state file (~/.local/state/opencode/service.json
  # or $XDG_STATE_HOME/opencode/service.json), no --base/--password needed
  scripts/ask-opencode.py --target service --model opencode/big-pickle "What is 2+2?"

Options:
  --target, -t  Wire protocol: auto (default), openai, opencode, service.
                "auto" probes the base URL and picks the native opencode API
                when the server answers /api/info, otherwise the
                OpenAI-compatible one. "service" talks to the
                `opencode serve --service` process spawned by the official
                CLI: the base URL and password are read from the CLI's state
                file ($OPENCODE_SERVICE_JSON, $XDG_STATE_HOME/opencode/
                service.json, or ~/.local/state/opencode/service.json);
                --base/--password override it if given.
  --model, -m   Model id. For openai it is the upstream model id (or an
                airouter profile). For opencode it is "provider/model"
                (e.g. opencode/iceman-free); the provider part selects the
                provider and the model part the model.
  --variant     Model variant (reasoning effort, etc.) for the opencode
                target, e.g. "low".
  --base        Base URL (default: $OPENCODE_SERVE_URL or
                $AIROUTER_URL or http://127.0.0.1:4096).
  --system      Optional system message.
  --stream      Stream tokens as they arrive.
  --api-key     Bearer token (openai target). Default: $AIROUTER_API_KEY or
                empty.
  --username    Basic auth user (opencode target, default: opencode).
  --password    Basic auth password (opencode target). Default:
                $OPENCODE_SERVER_PASSWORD.
  --keep-session
                Do not delete the session created on an opencode target.
  --max-tokens  Cap on completion tokens (default: 256).
  --temperature Sampling temperature (default: 0.7).

Prints the assistant's reply to stdout and exits 0 on success.
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request

PROFILES = {"smart", "work", "fast", "large"}
TARGETS = ("auto", "openai", "opencode", "service")


def is_model_like(s: str) -> bool:
    return "/" in s or s in PROFILES


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("positional", nargs="*", help="prompt [model]  (or model prompt)")
    ap.add_argument("-m", "--model", default=None)
    ap.add_argument("-t", "--target", default=None, choices=TARGETS)
    ap.add_argument("--variant", default=None)
    ap.add_argument("--prompt", default=None)
    ap.add_argument("--base", default=None)
    ap.add_argument("--system", default=None)
    ap.add_argument("--stream", action="store_true")
    ap.add_argument("--api-key", default=None)
    ap.add_argument("--username", default=None)
    ap.add_argument("--password", default=None)
    ap.add_argument("--keep-session", action="store_true")
    ap.add_argument("--max-tokens", type=int, default=256)
    ap.add_argument("--temperature", type=float, default=0.7)
    args = ap.parse_args()

    # Resolve prompt + model from positionals.
    prompt = args.prompt
    model = args.model
    pos = list(args.positional)
    if len(pos) == 1:
        if prompt is None:
            prompt = pos[0]
    elif len(pos) >= 2:
        a, b = pos[0], pos[1]
        if is_model_like(a) and not is_model_like(b):
            model = model or a
            if prompt is None:
                prompt = b
        elif is_model_like(b) and not is_model_like(a):
            if prompt is None:
                prompt = a
            model = model or b
        else:
            # Ambiguous: treat first as prompt, second as model.
            if prompt is None:
                prompt = a
            model = model or b
    if prompt is None:
        if not sys.stdin.isatty():
            prompt = sys.stdin.read().strip()
        else:
            ap.error("a prompt is required (positional, --prompt, or stdin)")
    if model is None:
        model = os.environ.get("OPENCODE_MODEL", "fast")
    args.prompt = prompt
    args.model = model

    # Resolve the CLI-spawned `opencode serve --service` process, if asked for.
    # An explicit --base skips discovery entirely: the operator already said
    # which server to talk to, and a dead descriptor cannot be more right.
    service = None
    if args.target == "service" and args.base is None:
        service = read_service_descriptor()
    # Resolve base URL.
    if args.base is None:
        args.base = (
            service["url"]
            if service
            else (
                os.environ.get("OPENCODE_SERVE_URL")
                or os.environ.get("AIROUTER_URL")
                or "http://127.0.0.1:4096"
            )
        )
    # Resolve api key.
    if args.api_key is None:
        args.api_key = os.environ.get("AIROUTER_API_KEY") or ""
    # Resolve basic auth for the native opencode target.
    if args.username is None:
        args.username = os.environ.get("OPENCODE_SERVER_USERNAME", "opencode")
    if args.password is None:
        args.password = (
            service["password"]
            if service
            else os.environ.get("OPENCODE_SERVER_PASSWORD") or ""
        )
    if args.target is None:
        args.target = os.environ.get("OPENCODE_TARGET", "auto")
    return args


def service_state_path() -> str:
    """Path of the official CLI's `opencode serve --service` descriptor."""
    override = os.environ.get("OPENCODE_SERVICE_JSON")
    if override:
        return override
    state = os.environ.get("XDG_STATE_HOME") or os.path.join(
        os.path.expanduser("~"), ".local", "state"
    )
    return os.path.join(state, "opencode", "service.json")


def read_service_descriptor() -> dict:
    """Read the address and password of the CLI-spawned service.

    The official CLI records every service it spawns in
    $XDG_STATE_HOME/opencode/service.json: {"id", "version", "url", "pid",
    "password"}. It listens on a loopback port chosen by the CLI, so this
    file is the only portable way to find it. The PID is checked alive when
    present: a dead service answers nothing, and the operator should hear
    that rather than a connection error.
    """
    path = service_state_path()
    try:
        with open(path) as fh:
            data = json.load(fh)
    except FileNotFoundError:
        die(f"opencode service descriptor not found: {path} (is `opencode serve --service` running?)")
    except (OSError, json.JSONDecodeError) as e:
        die(f"could not read {path}: {e}")
    if not isinstance(data, dict):
        die(f"{path} is not a service descriptor")
    url = data.get("url")
    password = data.get("password")
    if not url or not password:
        die(f"{path} has no 'url'/'password': the service is misconfigured")
    pid = data.get("pid")
    if isinstance(pid, int) and pid > 0:
        try:
            os.kill(pid, 0)
        except OSError:
            die(
                f"opencode service (pid {pid}) is not running; "
                f"restart it with `opencode serve --service`"
            )
    return {"url": url, "password": password}


def build_messages(args) -> list:
    msgs = []
    if args.system:
        msgs.append({"role": "system", "content": args.system})
    msgs.append({"role": "user", "content": args.prompt})
    return msgs


# --- HTTP helpers ------------------------------------------------------------


def basic_auth_header(username: str, password: str) -> str:
    raw = f"{username}:{password}".encode()
    return "Basic " + base64.b64encode(raw).decode()


def http_json(
    url: str,
    method: str = "GET",
    body=None,
    headers=None,
    timeout: float = 120,
):
    """Perform a JSON request and return (status, decoded_json_or_None, raw_text)."""
    data = None
    hdrs = dict(headers or {})
    if body is not None:
        data = json.dumps(body).encode()
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", "replace")
            status = resp.status
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        status = e.code
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(f"request failed: {e}") from e
    try:
        return status, json.loads(raw), raw
    except json.JSONDecodeError:
        return status, None, raw


def die(message: str) -> None:
    sys.stderr.write(message.rstrip("\n") + "\n")
    sys.exit(1)


# --- target detection --------------------------------------------------------


def detect_target(args) -> str:
    """Pick the wire protocol for the configured base URL.

    The official opencode server answers /api/info with its identity; the
    OpenAI-compatible servers do not have that route (they answer 404 or the
    web UI's HTML). A server that answers /api/info is therefore driven with
    the native session API.
    """
    if args.target != "auto":
        return args.target
    base = args.base.rstrip("/")
    status, payload, _ = http_json(
        base + "/api/info",
        headers={"Authorization": basic_auth_header(args.username, args.password)},
        timeout=15,
    )
    if status == 200 and isinstance(payload, dict) and "version" in payload:
        return "opencode"
    return "openai"


# --- openai-compatible target ------------------------------------------------


def openai_headers(args) -> dict:
    hdrs = {"Content-Type": "application/json"}
    if args.api_key:
        hdrs["Authorization"] = "Bearer " + args.api_key
    return hdrs


def openai_payload(args, stream: bool) -> dict:
    return {
        "model": args.model,
        "messages": build_messages(args),
        "stream": stream,
        "max_tokens": args.max_tokens,
        "temperature": args.temperature,
    }


def openai_non_stream(args) -> str:
    url = args.base.rstrip("/") + "/v1/chat/completions"
    status, obj, raw = http_json(
        url,
        method="POST",
        body=openai_payload(args, False),
        headers=openai_headers(args),
    )
    if status != 200:
        die(f"HTTP {status}: {raw}")
    choices = (obj or {}).get("choices") or []
    if not choices:
        die(f"no choices in response: {raw}")
    msg = choices[0].get("message") or {}
    return msg.get("content") or ""


def openai_stream(args) -> str:
    url = args.base.rstrip("/") + "/v1/chat/completions"
    data = json.dumps(openai_payload(args, True)).encode()
    req = urllib.request.Request(url, data=data, headers=openai_headers(args), method="POST")
    out = []
    try:
        with urllib.request.urlopen(req, timeout=300) as resp:
            for raw in resp:
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if not line.startswith("data:"):
                    continue
                payload_str = line[len("data:"):].strip()
                if payload_str == "[DONE]":
                    break
                try:
                    obj = json.loads(payload_str)
                except json.JSONDecodeError:
                    continue
                for ch in obj.get("choices", []):
                    delta = ch.get("delta") or {}
                    piece = delta.get("content")
                    if piece:
                        out.append(piece)
                        sys.stdout.write(piece)
                        sys.stdout.flush()
    except urllib.error.HTTPError as e:
        die(f"HTTP {e.code}: {e.read().decode('utf-8', 'replace')}")
    except Exception as e:  # noqa: BLE001
        die(f"request failed: {e}")
    sys.stdout.write("\n")
    sys.stdout.flush()
    return "".join(out)


# --- native opencode target --------------------------------------------------


def model_ref(model: str, variant: str | None):
    """Map a model id onto the official server's Model.Ref.

    "provider/model" -> {"providerID": provider, "id": model}; a bare id is
    sent as-is with no provider, which leaves the server on its default
    provider.
    """
    ref = {}
    if "/" in model:
        provider, _, name = model.partition("/")
        ref["providerID"] = provider
        ref["id"] = name
    else:
        ref["id"] = model
    if variant:
        ref["variant"] = variant
    return ref


def oc_headers(args) -> dict:
    hdrs = {"Content-Type": "application/json"}
    if args.password:
        hdrs["Authorization"] = basic_auth_header(args.username, args.password)
    return hdrs


def oc_request(args, path: str, method: str = "GET", body=None, timeout: float = 120):
    url = args.base.rstrip("/") + path
    return http_json(url, method=method, body=body, headers=oc_headers(args), timeout=timeout)


def oc_create_session(args):
    payload = {"model": model_ref(args.model, args.variant)}
    status, obj, raw = oc_request(args, "/api/session", "POST", payload)
    if status != 200 or not isinstance(obj, dict) or "data" not in obj:
        die(f"could not create session: HTTP {status}: {raw}")
    return obj["data"]["id"]


def oc_prompt(args, session_id: str) -> None:
    status, obj, raw = oc_request(
        args, f"/api/session/{session_id}/prompt", "POST", {"text": args.prompt}
    )
    if status != 200:
        die(f"could not send prompt: HTTP {status}: {raw}")


def oc_wait(args, session_id: str, timeout: float = 300) -> None:
    """Block until the session goes idle.

    The official server exposes this as POST
    /api/experimental/session/{id}/wait, which answers 204 once the agent is
    done. A server that does not implement it falls back to polling the
    message list.
    """
    status, _, _ = oc_request(
        args,
        f"/api/experimental/session/{session_id}/wait",
        "POST",
        body={},
        timeout=timeout,
    )
    if status == 204 or status == 200:
        return
    # No wait route: poll until the session reports an idle message.
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, obj, _ = oc_request(args, f"/api/session/{session_id}/message")
        if status == 200 and isinstance(obj, dict):
            for msg in obj.get("data") or []:
                if msg.get("type") == "idle":
                    return
        time.sleep(0.5)
    die("timed out waiting for the session to finish")


def oc_messages(args, session_id: str):
    status, obj, raw = oc_request(args, f"/api/session/{session_id}/message")
    if status != 200 or not isinstance(obj, dict):
        die(f"could not read messages: HTTP {status}: {raw}")
    return obj.get("data") or []


def oc_assistant_text(messages) -> str:
    """Join the text parts of the newest assistant message.

    The official server returns the assistant's content as an array of parts
    (reasoning, text, tool calls); only the "text" parts are the answer.
    """
    for msg in reversed(messages):
        if msg.get("type") != "assistant":
            continue
        content = msg.get("content")
        if isinstance(content, str):
            return content
        if not isinstance(content, list):
            return ""
        parts = []
        for part in content:
            if isinstance(part, dict) and part.get("type") == "text":
                parts.append(part.get("text") or "")
        return "".join(parts)
    return ""


def oc_assistant_error(messages) -> str:
    """The error of the newest assistant message that failed, if any.

    The official server records a failed turn as an assistant message whose
    `error` field names what went wrong (the OpenAPI document's
    Session.Message.Assistant -> Session.StructuredError). Without this the
    failed turn leaves only the user message behind, and the CLI prints an
    EMPTY line: the refusal is invisible and reads like a model that chose
    to answer with nothing.
    """
    for msg in reversed(messages):
        if msg.get("type") != "assistant":
            continue
        error = msg.get("error")
        if not isinstance(error, dict):
            continue
        message = error.get("message") or ""
        kind = error.get("type") or ""
        status = error.get("status")
        parts = [p for p in (kind, message) if p]
        if status:
            parts.append(f"(HTTP {status})")
        return " ".join(parts)
    return ""


def oc_delete_session(args, session_id: str) -> None:
    if args.keep_session:
        return
    try:
        oc_request(args, f"/api/session/{session_id}", "DELETE")
    except RuntimeError:
        pass


def opencode_non_stream(args) -> str:
    session_id = oc_create_session(args)
    try:
        oc_prompt(args, session_id)
        oc_wait(args, session_id)
        messages = oc_messages(args, session_id)
        reply = oc_assistant_text(messages)
        if not reply:
            failure = oc_assistant_error(messages)
            if failure:
                die(f"the session failed: {failure}")
    finally:
        oc_delete_session(args, session_id)
    return reply


def opencode_stream(args) -> str:
    """Stream the answer by following the assistant message as it grows.

    The official server's event stream (/api/event) carries the deltas, but it
    is a global subscription: every session on the server shares it. Polling
    the session's own message list keeps the output scoped to this request,
    which is what a prompt-and-read CLI wants.
    """
    session_id = oc_create_session(args)
    printed = 0
    try:
        oc_prompt(args, session_id)
        deadline = time.time() + 300
        while time.time() < deadline:
            text = oc_assistant_text(oc_messages(args, session_id))
            if len(text) > printed:
                sys.stdout.write(text[printed:])
                sys.stdout.flush()
                printed = len(text)
            if _session_idle(args, session_id):
                break
            time.sleep(0.4)
        messages = oc_messages(args, session_id)
        text = oc_assistant_text(messages)
        if len(text) > printed:
            sys.stdout.write(text[printed:])
            printed = len(text)
        if not printed:
            failure = oc_assistant_error(messages)
            if failure:
                die(f"the session failed: {failure}")
    finally:
        oc_delete_session(args, session_id)
    sys.stdout.write("\n")
    sys.stdout.flush()
    return text


def _session_idle(args, session_id: str) -> bool:
    status, obj, _ = oc_request(args, f"/api/session/{session_id}/message")
    if status != 200 or not isinstance(obj, dict):
        return False
    for msg in obj.get("data") or []:
        if msg.get("type") == "idle":
            return True
    return False


# --- entry point -------------------------------------------------------------


def main() -> int:
    args = parse_args()
    target = detect_target(args)
    if target in ("opencode", "service"):
        if args.stream:
            opencode_stream(args)
        else:
            reply = opencode_non_stream(args)
            sys.stdout.write(reply)
            if reply and not reply.endswith("\n"):
                sys.stdout.write("\n")
            sys.stdout.flush()
        return 0
    if args.stream:
        openai_stream(args)
    else:
        reply = openai_non_stream(args)
        sys.stdout.write(reply)
        if reply and not reply.endswith("\n"):
            sys.stdout.write("\n")
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())
