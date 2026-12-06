#!/usr/bin/env python3
"""Ask an OpenAI-compatible endpoint (opencode-serve or airouter) one question.

Usage:
  scripts/ask-opencode.py "What is 2+2?" --model fast
  scripts/ask-opencode.py fast "What is 2+2?"
  echo "explain closures" | scripts/ask-opencode.py --model opencode/big-pickle
  scripts/ask-opencode.py --model smart --stream "write a haiku"

Options:
  --model, -m   Model id (default: fast). For opencode-serve this is the
                upstream's model id; for airouter it is a profile (smart/work/
                fast/large) or a concrete model.
  --base        Base URL (default: $OPENCODE_SERVE_URL or
                $AIROUTER_URL or http://127.0.0.1:4096).
  --system      Optional system message.
  --stream      Stream tokens as they arrive.
  --api-key     Bearer token (default: $AIROUTER_API_KEY or
                $OPENCODE_SERVER_PASSWORD or empty).
  --max-tokens  Cap on completion tokens (default: 256).
  --temperature Sampling temperature (default: 0.7).

Prints the assistant's reply to stdout and exits 0 on success.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

PROFILES = {"smart", "work", "fast", "large"}


def is_model_like(s: str) -> bool:
    return "/" in s or s in PROFILES


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("positional", nargs="*", help="prompt [model]  (or model prompt)")
    ap.add_argument("-m", "--model", default=None)
    ap.add_argument("--prompt", default=None)
    ap.add_argument("--base", default=None)
    ap.add_argument("--system", default=None)
    ap.add_argument("--stream", action="store_true")
    ap.add_argument("--api-key", default=None)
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

    # Resolve base URL.
    if args.base is None:
        args.base = (
            os.environ.get("OPENCODE_SERVE_URL")
            or os.environ.get("AIROUTER_URL")
            or "http://127.0.0.1:4096"
        )
    # Resolve api key.
    if args.api_key is None:
        args.api_key = (
            os.environ.get("AIROUTER_API_KEY")
            or os.environ.get("OPENCODE_SERVER_PASSWORD")
            or ""
        )
    return args


def build_messages(args) -> list:
    msgs = []
    if args.system:
        msgs.append({"role": "system", "content": args.system})
    msgs.append({"role": "user", "content": args.prompt})
    return msgs


def non_stream(args) -> str:
    payload = {
        "model": args.model,
        "messages": build_messages(args),
        "stream": False,
        "max_tokens": args.max_tokens,
        "temperature": args.temperature,
    }
    url = args.base.rstrip("/") + "/v1/chat/completions"
    data = json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    if args.api_key:
        req.add_header("Authorization", "Bearer " + args.api_key)
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            obj = json.loads(resp.read())
    except urllib.error.HTTPError as e:
        sys.stderr.write(f"HTTP {e.code}: {e.read().decode('utf-8', 'replace')}\n")
        sys.exit(1)
    except Exception as e:  # noqa: BLE001
        sys.stderr.write(f"request failed: {e}\n")
        sys.exit(1)
    choices = obj.get("choices") or []
    if not choices:
        sys.stderr.write(f"no choices in response: {json.dumps(obj)}\n")
        sys.exit(1)
    msg = choices[0].get("message") or {}
    return msg.get("content") or ""


def stream(args) -> str:
    payload = {
        "model": args.model,
        "messages": build_messages(args),
        "stream": True,
        "max_tokens": args.max_tokens,
        "temperature": args.temperature,
    }
    url = args.base.rstrip("/") + "/v1/chat/completions"
    data = json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    if args.api_key:
        req.add_header("Authorization", "Bearer " + args.api_key)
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
        sys.stderr.write(f"HTTP {e.code}: {e.read().decode('utf-8', 'replace')}\n")
        sys.exit(1)
    except Exception as e:  # noqa: BLE001
        sys.stderr.write(f"request failed: {e}\n")
        sys.exit(1)
    sys.stdout.write("\n")
    sys.stdout.flush()
    return "".join(out)


def main() -> int:
    args = parse_args()
    if args.stream:
        stream(args)
    else:
        reply = non_stream(args)
        sys.stdout.write(reply)
        if reply and not reply.endswith("\n"):
            sys.stdout.write("\n")
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())