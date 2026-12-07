#!/usr/bin/env python3
"""Regression tests for scripts/ask-opencode.py's `service` target.

The official CLI spawns `opencode serve --service`, records its loopback URL
and password in $XDG_STATE_HOME/opencode/service.json, and expects its own
clients to discover it there. It has to be proven, not asserted in a comment:
a discovery path that only ever ran by hand is silent when it breaks (a
missing file, a dead pid, a moved state dir), and every one of those is a
command-line failure, not a code failure.

WHAT IS TESTED

1. The service target reads the descriptor and authenticates against the
   discovered URL: a fake server records the Authorization header it was
   handed.
2. A dead pid in the descriptor is refused with a clear message -- not a
   connection error against a port nothing listens on.
3. A missing descriptor fails closed.
4. An explicit --base/--password still overrides discovery, so a service
   started by hand (not by the CLI) stays reachable.

The fake server answers only the routes the CLI uses, so the flow exercised
is the real one: create session, prompt, wait, read messages, delete.
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / "scripts" / "ask-opencode.py"


class FakeOpencode(BaseHTTPRequestHandler):
    """The subset of the official /api surface ask-opencode.py drives."""

    seen: dict[str, object] = {}

    def log_message(self, *args):  # keep pytest output clean
        pass

    def _reply(self, status: int, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path == "/api/session":
            FakeOpencode.seen["auth"] = self.headers.get("Authorization", "")
            return self._reply(200, {"data": {"id": "ses_test"}})
        if self.path == "/api/session/ses_test/prompt":
            return self._reply(
                200,
                {
                    "data": {
                        "id": "msg_prompt",
                        "sessionID": "ses_test",
                        "time": {"created": 1},
                        "type": "user",
                        "payload": {"text": "hi"},
                        "delivery": "steer",
                    }
                },
            )
        if self.path == "/api/experimental/session/ses_test/wait":
            return self.send_response(204) or self.end_headers()
        return self._reply(404, {"_tag": "NotFoundError", "message": "not found"})

    def do_GET(self):
        if self.path == "/api/session/ses_test/message":
            return self._reply(
                200,
                {
                    "data": [
                        {
                            "id": "msg_idle",
                            "time": {"created": 1},
                            "type": "idle",
                            "outcome": "succeeded",
                        },
                        {
                            "id": "msg_asst",
                            "time": {"created": 2},
                            "type": "assistant",
                            # The official shape is an array of parts
                            # (opencode_serve_api.go: ocMessagePart), never an
                            # object: the parser joins the "text" parts, so a
                            # shape the server never emits reads as an empty
                            # answer and the test silently proves nothing.
                            "content": [
                                {"type": "reasoning", "text": "thinking"},
                                {"type": "text", "text": "service ok"},
                            ],
                        },
                        {
                            "id": "msg_user",
                            "time": {"created": 3},
                            "type": "user",
                            "content": [{"type": "text", "text": "hi"}],
                        },
                    ]
                },
            )
        return self._reply(404, {"_tag": "NotFoundError", "message": "not found"})

    def do_DELETE(self):
        return self._reply(200, {})


def _run(args: list[str], env_extra: dict[str, str] | None) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env.pop("OPENCODE_SERVE_URL", None)
    env.pop("AIROUTER_URL", None)
    env.pop("OPENCODE_SERVER_PASSWORD", None)
    env.pop("OPENCODE_TARGET", None)
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(REPO),
        timeout=60,
    )


def _descriptor(tmp_path: Path, **overrides) -> Path:
    payload = {
        "id": "opencode-service",
        "version": "2.4.5",
        "url": "http://127.0.0.1:0",
        "pid": os.getpid(),
        "password": "descriptor-password",
    }
    payload.update(overrides)
    path = tmp_path / "service.json"
    path.write_text(json.dumps(payload))
    return path


def test_service_target_discovers_and_authenticates(tmp_path):
    server = HTTPServer(("127.0.0.1", 0), FakeOpencode)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        port = server.server_address[1]
        desc = _descriptor(tmp_path, url=f"http://127.0.0.1:{port}")
        r = _run(
            ["--target", "service", "--model", "opencode/big-pickle", "--prompt", "hi"],
            {"OPENCODE_SERVICE_JSON": str(desc)},
        )
        assert r.returncode == 0, r.stderr
        assert r.stdout.strip() == "service ok", r.stdout
        header = FakeOpencode.seen.get("auth", "")
        wanted = "Basic " + base64.b64encode(b"opencode:descriptor-password").decode()
        assert header == wanted, header
    finally:
        server.shutdown()


def test_service_target_dead_pid_is_refused(tmp_path):
    desc = _descriptor(tmp_path, pid=2147483647)
    r = _run(
        ["--target", "service", "--prompt", "hi"],
        {"OPENCODE_SERVICE_JSON": str(desc)},
    )
    assert r.returncode == 1, r.stderr
    assert "not running" in r.stderr, r.stderr
    assert "opencode serve --service" in r.stderr, r.stderr
    # The password is a secret: a refusal naming it leaks it into the log.
    assert "descriptor-password" not in r.stderr, r.stderr


def test_service_target_missing_descriptor_fails_closed(tmp_path):
    r = _run(
        ["--target", "service", "--prompt", "hi"],
        {"OPENCODE_SERVICE_JSON": str(tmp_path / "absent.json")},
    )
    assert r.returncode == 1, r.stderr
    assert "descriptor not found" in r.stderr, r.stderr


def test_service_target_explicit_base_and_password_win(tmp_path):
    # The descriptor is deliberately poisoned (dead pid, wrong password): an
    # explicit --base/--password must win over discovery, so the CLI never
    # reads the file when the operator named the server.
    server = HTTPServer(("127.0.0.1", 0), FakeOpencode)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        port = server.server_address[1]
        desc = _descriptor(tmp_path, pid=2147483647)
        r = _run(
            [
                "--target",
                "service",
                "--model",
                "opencode/big-pickle",
                "--prompt",
                "hi",
                "--base",
                f"http://127.0.0.1:{port}",
                "--password",
                "manual",
            ],
            {"OPENCODE_SERVICE_JSON": str(desc)},
        )
        assert r.returncode == 0, r.stderr
        assert r.stdout.strip() == "service ok", r.stdout
        header = FakeOpencode.seen.get("auth", "")
        wanted = "Basic " + base64.b64encode(b"opencode:manual").decode()
        assert header == wanted, header
    finally:
        server.shutdown()