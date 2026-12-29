"""``scripts/edge_ui.py`` signs every coordinator call, and reports refusals.

A local HTTP server stands in for the coordinator. It checks each request with
the real ``Verifier`` and a real keyring, so these tests cover the bytes that
``requests`` sends. Design: ``docs/security/compute-coordinator-auth.md``.
"""

from __future__ import annotations

import json
import re
import secrets
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from scripts import edge_ui
from utils import coordinator_auth as ca

KEY_ID = "edge-desk"
ROUTES = [
    (re.compile(r"^/workers/register$"), "/workers/register"),
    (re.compile(r"^/workers/\d+/heartbeat$"), "/workers/{worker_id}/heartbeat"),
    (re.compile(r"^/jobs$"), "/jobs"),
    (re.compile(r"^/jobs/claim$"), "/jobs/claim"),
    (re.compile(r"^/jobs/\d+/start$"), "/jobs/{job_id}/start"),
    (re.compile(r"^/jobs/\d+/complete$"), "/jobs/{job_id}/complete"),
]
JOB = {"id": 7, "name": "ask", "params": {"prompt": "?"}}


class StopLoop(BaseException):
    """Ends ``poll_loop``, which catches every ``Exception``."""


@pytest.fixture
def coordinator(monkeypatch):
    secret = secrets.token_hex(32)
    keyring = ca.parse_keyring({"keys": [
        {"key_id": KEY_ID, "roles": ["worker"], "hosts": ["edge-desk"], "secrets": [secret]},
    ]})
    verifier = ca.Verifier(
        lambda: (keyring, None), allowed_networks=ca.parse_networks(ca.DEFAULT_ALLOWED_NETWORKS),
    )
    seen: list[tuple[str, str, int, str]] = []

    class Handler(BaseHTTPRequestHandler):
        def _handle(self) -> None:
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            path = self.path.split("?")[0]
            template = next(t for pattern, t in ROUTES if pattern.match(path))
            decision = verifier.verify(
                self.command, (self.command, template), self.path, body, self.headers,
                self.client_address[0],
            )
            seen.append((self.command, template, decision.status, decision.reason))
            answer = {"/workers/register": {"id": 3}, "/jobs": [JOB], "/jobs/claim": JOB}.get(template, {})
            payload = json.dumps(answer).encode()
            self.send_response(decision.status)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = _handle

        def log_message(self, *_args) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(edge_ui, "coordinator_url", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setattr(edge_ui, "worker_id", 3)
    monkeypatch.setattr(edge_ui, "pending_jobs", [])
    monkeypatch.setattr(edge_ui, "completed_jobs", [])
    monkeypatch.setattr(edge_ui, "HEARTBEAT_INTERVAL", 0)
    monkeypatch.setattr(edge_ui, "COORDINATOR_AUTH", {"auth": ca.RequestSigner(KEY_ID, secret)})
    yield seen
    server.shutdown()
    server.server_close()


def poll_once(monkeypatch) -> None:
    def stop(_seconds) -> None:
        raise StopLoop

    monkeypatch.setattr(edge_ui.time, "sleep", stop)
    with pytest.raises(StopLoop):
        edge_ui.poll_loop()


def test_every_call_is_signed(monkeypatch, coordinator) -> None:
    assert edge_ui.register_worker(edge_ui.coordinator_url, "edge-desk") == 3
    poll_once(monkeypatch)
    assert edge_ui.pending_jobs == [JOB]
    assert edge_ui.submit_response(7, "answer, with a comma and \u00e9", "model") is True

    assert {(method, route) for method, route, _, _ in coordinator} == {
        ("POST", "/workers/register"),
        ("POST", "/workers/{worker_id}/heartbeat"),
        ("GET", "/jobs"),
        ("POST", "/jobs/claim"),
        ("POST", "/jobs/{job_id}/start"),
        ("POST", "/jobs/{job_id}/complete"),
    }
    assert {(status, reason) for _, _, status, reason in coordinator} == {(200, "signed")}
    assert edge_ui.pending_jobs == []
    assert [job["job_id"] for job in edge_ui.completed_jobs] == [7]


def test_a_refused_result_is_not_shown_as_submitted(monkeypatch, coordinator) -> None:
    monkeypatch.setattr(edge_ui, "COORDINATOR_AUTH", {})
    monkeypatch.setattr(edge_ui, "pending_jobs", [JOB])
    assert edge_ui.submit_response(7, "answer", "model") is False
    assert coordinator[-1] == ("POST", "/jobs/{job_id}/complete", 401, "unsigned request")
    assert edge_ui.pending_jobs == [JOB]
    assert edge_ui.completed_jobs == []


def test_a_copy_without_the_repo_runs_unsigned_but_not_with_a_key(monkeypatch) -> None:
    monkeypatch.setitem(edge_ui.sys.modules, "utils.coordinator_auth", None)  # import fails
    monkeypatch.delenv("COMPUTE_COORDINATOR_KEY_ID", raising=False)
    monkeypatch.delenv("COMPUTE_COORDINATOR_SECRET", raising=False)
    assert edge_ui._coordinator_auth_kwargs() == {}
    monkeypatch.setenv("COMPUTE_COORDINATOR_KEY_ID", KEY_ID)
    with pytest.raises(SystemExit):
        edge_ui._coordinator_auth_kwargs()
