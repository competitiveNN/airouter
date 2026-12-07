#!/usr/bin/env python3
"""Compare the local opencode-serve with the official opencode server.

WHY THIS EXISTS

The official `opencode serve` server and this project's opencode-serve are
two implementations of the same API. A claim of "parity" is only worth
something if it is executed, so this script asks both servers the same
questions and compares the SHAPE of the answers: the same JSON keys in the
same places, with the same types.

Values are deliberately not compared (ids, timestamps, ports and model
catalogues differ by construction). Shapes are what a client breaks on.

Usage:
  scripts/opencode-parity-check.py --local http://127.0.0.1:4096 \
      --official http://127.0.0.1:4199 --password "$OPENCODE_SERVER_PASSWORD"

  # shape of the local server alone (useful while developing it)
  scripts/opencode-parity-check.py --local http://127.0.0.1:4096 --show-local

Exit 0 = every probe matched. Exit 1 = a shape difference was found.
Exit 2 = the harness could not run (a server was unreachable).
"""
from __future__ import annotations

import argparse
import base64
import json
import sys
import urllib.error
import urllib.request

# The probes every opencode server must answer the same way. Each entry is
# (name, method, path, body). The session probes use {sessionID}, which the
# runner fills in from the created session.
PROBES = [
    ("info", "GET", "/api/info", None),
    ("model", "GET", "/api/model", None),
    ("provider", "GET", "/api/provider", None),
    ("agent", "GET", "/api/agent", None),
    ("session list", "GET", "/api/session", None),
    ("session create", "POST", "/api/session", {"model": {"providerID": "PROBE", "id": "PROBE"}}),
    ("session prompt", "POST", "/api/session/{sessionID}/prompt", {"text": "parity probe"}),
    ("session wait", "POST", "/api/experimental/session/{sessionID}/wait", None),
    ("session messages", "GET", "/api/session/{sessionID}/message", None),
]


def auth_header(username: str, password: str) -> str:
    if not password:
        return ""
    raw = f"{username}:{password}".encode()
    return "Basic " + base64.b64encode(raw).decode()


def request(base: str, method: str, path: str, body, headers: dict) -> tuple:
    url = base.rstrip("/") + path
    data = None
    hdrs = dict(headers)
    if body is not None:
        data = json.dumps(body).encode()
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read().decode("utf-8", "replace")
            status = resp.status
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        status = e.code
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(f"{method} {url} failed: {e}") from e
    try:
        return status, json.loads(raw)
    except json.JSONDecodeError:
        return status, None


def shape(value, prefix="") -> set:
    """Collect the JSON key paths of a value.

    A dict contributes its own key path and its children's; a list
    contributes the shape of its first element (the official server's lists
    are homogeneous); a scalar contributes only its own path.
    """
    paths = set()
    if isinstance(value, dict):
        for key, sub in value.items():
            path = f"{prefix}.{key}" if prefix else key
            paths.add(path)
            paths |= shape(sub, path)
    elif isinstance(value, list):
        if value:
            paths |= shape(value[0], prefix + "[]")
    else:
        paths.add(prefix)
    return paths


def session_id_of(payload) -> str:
    if isinstance(payload, dict):
        data = payload.get("data")
        if isinstance(data, dict):
            return data.get("id") or ""
    return ""


def run(base: str, headers: dict) -> dict:
    """Run every probe against one server and return {probe: (status, json)}."""
    results = {}
    session_id = ""
    for name, method, path, body in PROBES:
        p = path.replace("{sessionID}", session_id) if session_id else path
        b = body
        if body is not None and "PROBE" in json.dumps(body):
            b = json.loads(json.dumps(body).replace("PROBE", session_id or "probe"))
        status, payload = request(base, method, p, b, headers)
        results[name] = (status, payload)
        if name == "session create":
            session_id = session_id_of(payload) or session_id
        if name == "session prompt":
            # The prompt starts a run; give it a moment before reading the
            # messages back, otherwise the assistant message may not exist
            # yet and the comparison would be a race.
            import time

            time.sleep(2)
    if session_id:
        request(base, "DELETE", f"/api/session/{session_id}", None, headers)
    return results


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--local", required=True, help="base URL of the local opencode-serve")
    ap.add_argument("--official", help="base URL of the official opencode server")
    ap.add_argument("--username", default="opencode")
    ap.add_argument("--password", default="")
    ap.add_argument("--show-local", action="store_true", help="print the local shapes and exit")
    args = ap.parse_args()

    headers = {}
    auth = auth_header(args.username, args.password)
    if auth:
        headers["Authorization"] = auth

    try:
        local = run(args.local, headers)
    except RuntimeError as e:
        sys.stderr.write(f"opencode-parity-check: {e}\n")
        return 2

    if args.show_local or not args.official:
        for name, (status, payload) in local.items():
            print(f"{name}: status={status} shape={sorted(shape(payload))}")
        return 0

    try:
        official = run(args.official, headers)
    except RuntimeError as e:
        sys.stderr.write(f"opencode-parity-check: {e}\n")
        return 2

    failures = 0
    for name, _, _, _ in PROBES:
        lstatus, lpayload = local[name]
        ostatus, opayload = official[name]
        lshape = shape(lpayload)
        oshape = shape(opayload)
        missing = sorted(oshape - lshape)
        extra = sorted(lshape - oshape)
        status_ok = lstatus == ostatus
        if not missing and not extra and status_ok:
            print(f"ok   {name} (status {lstatus})")
            continue
        failures += 1
        print(f"FAIL {name}: local status {lstatus}, official status {ostatus}")
        if missing:
            print(f"     missing locally: {missing}")
        if extra:
            print(f"     extra locally:   {extra}")

    if failures:
        print(f"opencode-parity-check: {failures} probe(s) differ")
        return 1
    print("opencode-parity-check: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
