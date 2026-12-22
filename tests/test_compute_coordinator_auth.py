"""The compute coordinator's sign-in modes, through the real FastAPI app.

``off`` must leave every endpoint as it was; ``report`` must log and count but
refuse nothing; ``enforce`` must refuse. The database is a fake: refused
requests never reach it, and allowed ones hit a fake that answers the worker
binding lookups and the endpoint's own statements. Design:
``docs/security/compute-coordinator-auth.md``.
"""

from __future__ import annotations

import json
import secrets
from contextlib import contextmanager
from typing import Any

import pytest
from fastapi.testclient import TestClient

from config import settings
from scripts import compute_coordinator as coordinator
from utils import coordinator_auth as ca

LOOPBACK = ("127.0.0.1", 50000)
TAILNET = ("100.70.1.2", 50000)
LAN = ("192.168.1.50", 50000)

WORKERS = {3: "x99-hex-w1", 4: "i7gen10-w1"}
JOBS = {7: 3, 8: 4}


class FakeCursor:
    def __init__(self, log: list) -> None:
        self.log = log
        self.row: Any | None = None

    def execute(self, sql: str, params=None) -> None:
        self.log.append((sql, params))
        self.row = None
        if sql.startswith("SELECT hostname FROM compute_workers"):
            host = WORKERS.get(params[0])
            self.row = (host,) if host else None
        elif sql.startswith("SELECT assigned_worker FROM compute_jobs"):
            self.row = (JOBS[params[0]],) if params[0] in JOBS else None

    def fetchone(self):
        return self.row

    def fetchall(self):
        return []


class FakeConn:
    def __init__(self, log: list) -> None:
        self.log = log

    def cursor(self, cursor_factory=None) -> FakeCursor:
        return FakeCursor(self.log)

    def commit(self) -> None:
        pass


@pytest.fixture
def db(monkeypatch) -> list:
    statements: list = []

    @contextmanager
    def fake_db_conn(autocommit: bool = False):
        yield FakeConn(statements)

    monkeypatch.setattr(coordinator, "db_conn", fake_db_conn)
    return statements


@pytest.fixture
def keys(tmp_path, monkeypatch) -> dict[str, str]:
    issued = {name: secrets.token_hex(32) for name in ("x99-hex", "producer", "operator", "audit")}
    doc = {"keys": [
        {"key_id": "x99-hex", "roles": ["worker"], "hosts": ["x99-hex", "x99-hex-w*"],
         "secrets": [issued["x99-hex"]]},
        {"key_id": "producer", "roles": ["producer"], "secrets": [issued["producer"]]},
        {"key_id": "operator", "roles": ["operator"], "secrets": [issued["operator"]]},
        {"key_id": "audit", "roles": ["reader"], "secrets": [issued["audit"]]},
    ]}
    path = tmp_path / "keyring.json"
    path.write_text(json.dumps(doc))
    monkeypatch.setattr(settings, "COMPUTE_COORDINATOR_KEYRING", str(path), raising=False)
    return issued


def use_mode(monkeypatch, mode: str) -> None:
    monkeypatch.setattr(settings, "COMPUTE_COORDINATOR_AUTH_MODE", mode, raising=False)
    coordinator.reset_auth_state()


@pytest.fixture(autouse=True)
def fresh_auth_state():
    coordinator.reset_auth_state()
    yield
    coordinator.reset_auth_state()


def client(address=LOOPBACK) -> TestClient:
    # No `with`: the startup hook would try to create tables.
    return TestClient(coordinator.app, client=address)


def send(c: TestClient, method: str, url: str, *, key: tuple[str, str] | None = None,
         body: dict | None = None, params: dict | None = None, headers: dict | None = None):
    """Send like the real callers do: through ``requests``-style signing of the exact bytes."""
    content = json.dumps(body).encode() if body is not None else b""
    request = c.build_request(method, url, params=params, content=content or None,
                              headers={"content-type": "application/json"} if body is not None else None)
    if key is not None:
        target = request.url.raw_path.decode("ascii")
        request.headers.update(ca.RequestSigner(*key).headers(method, target, content))
    if headers:
        request.headers.update(headers)
    return c.send(request)


# ── off: nothing changes ──────────────────────────────────────


def test_off_mode_needs_no_signature_and_touches_no_keyring(monkeypatch, db) -> None:
    use_mode(monkeypatch, "off")
    monkeypatch.setattr(settings, "COMPUTE_COORDINATOR_KEYRING", "/nonexistent/keyring.json", raising=False)
    response = send(client(LAN), "POST", "/workers/3/heartbeat", params={"active_jobs": 1})
    assert response.status_code == 200
    assert [sql for sql, _ in db] == [coordinator.worker_heartbeat_with_active_jobs_update_sql()]
    assert coordinator._auth_verifier is None  # the guard returned before building anything


def test_default_mode_is_off() -> None:
    fresh = type(settings)()
    assert fresh.COMPUTE_COORDINATOR_AUTH_MODE == "off"


# ── report: logs, refuses nothing ─────────────────────────────


def test_report_mode_lets_unsigned_requests_through_and_counts_them(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "report")
    c = client(LOOPBACK)
    assert send(c, "POST", "/workers/3/heartbeat").status_code == 200
    signed = send(c, "POST", "/workers/3/heartbeat", key=("x99-hex", keys["x99-hex"]))
    assert signed.status_code == 200

    report = send(c, "GET", "/auth/report").json()
    assert report["mode"] == "report"
    outcomes = {(e["outcome"], e["reason"], e["key_id"], e["route"]): e["count"] for e in report["entries"]}
    assert outcomes[("would_refuse", "unsigned request", "-", "/workers/{worker_id}/heartbeat")] == 1
    assert outcomes[("allowed", "signed", "x99-hex", "/workers/{worker_id}/heartbeat")] == 1


def test_report_mode_survives_a_missing_keyring(monkeypatch, db) -> None:
    use_mode(monkeypatch, "report")
    monkeypatch.setattr(settings, "COMPUTE_COORDINATOR_KEYRING", "", raising=False)
    response = send(client(), "POST", "/workers/3/heartbeat", headers={
        ca.HEADER_KEY_ID: "x99-hex", ca.HEADER_TIMESTAMP: "1", ca.HEADER_NONCE: "0" * 32,
        ca.HEADER_SIGNATURE: "0" * 64,
    })
    assert response.status_code == 200


# ── enforce ───────────────────────────────────────────────────


def test_enforce_refuses_unsigned_and_lan_callers_before_the_database(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    assert send(client(), "POST", "/jobs/7/complete",
                body={"job_id": 7, "worker_id": 3, "output": {"score": 9}}).status_code == 401
    lan = send(client(LAN), "POST", "/jobs/7/complete", key=("x99-hex", keys["x99-hex"]),
               body={"job_id": 7, "worker_id": 3})
    assert lan.status_code == 403
    assert db == []


def test_enforce_accepts_a_signed_worker_result_for_its_own_job(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    response = send(client(TAILNET), "POST", "/jobs/7/complete", key=("x99-hex", keys["x99-hex"]),
                    body={"job_id": 7, "worker_id": 3, "output": {"score": 0.4}})
    # The fake job has no state row, so the endpoint itself 404s: the guard let it through.
    assert response.status_code == 404
    assert any(sql.startswith("SELECT assigned_worker") for sql, _ in db)


def test_enforce_refuses_a_result_for_another_workers_job(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    response = send(client(TAILNET), "POST", "/jobs/8/complete", key=("x99-hex", keys["x99-hex"]),
                    body={"job_id": 8, "worker_id": 3, "output": {"score": 0.9}})
    assert response.status_code == 403
    assert response.json()["detail"] == "job is not assigned to this worker"
    assert not any("compute_results" in sql for sql, _ in db)


def test_enforce_refuses_a_tampered_result_body(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    c = client(TAILNET)
    original = json.dumps({"job_id": 7, "worker_id": 3, "output": {"score": 0.1}}).encode()
    request = c.build_request("POST", "/jobs/7/complete", content=original,
                              headers={"content-type": "application/json"})
    request.headers.update(ca.RequestSigner("x99-hex", keys["x99-hex"]).headers("POST", "/jobs/7/complete", original))
    tampered = c.build_request("POST", "/jobs/7/complete", content=original.replace(b"0.1", b"0.9"),
                               headers=dict(request.headers))
    response = c.send(tampered)
    assert response.status_code == 401 and response.json()["detail"] == "bad signature"


def test_enforce_limits_roles(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    c = client()
    job = {"job_type": "BACKTEST", "name": "x"}
    assert send(c, "POST", "/jobs", key=("x99-hex", keys["x99-hex"]), body=job).status_code == 403
    assert send(c, "POST", "/jobs/7/assimilate", key=("producer", keys["producer"])).status_code == 403
    assert send(c, "POST", "/jobs/7/validate", key=("audit", keys["audit"])).status_code == 403
    assert send(c, "GET", "/auth/report", key=("audit", keys["audit"])).status_code == 200


def test_enforce_refuses_a_worker_registering_another_host(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    body = {"hostname": "gridz4", "tailscale_ip": "100.70.1.2"}
    response = send(client(TAILNET), "POST", "/workers/register", key=("x99-hex", keys["x99-hex"]), body=body)
    assert response.status_code == 403
    assert db == []


def test_enforce_refuses_a_claim_as_another_worker(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    response = send(client(TAILNET), "POST", "/jobs/claim", key=("x99-hex", keys["x99-hex"]),
                    params={"worker_id": 4, "exclude_types": "HUMAN_LLM_QUERY,DATA_PULL"})
    assert response.status_code == 403
    assert response.json()["detail"] == "key does not own this worker"


def test_enforce_refuses_a_replayed_job_submission(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    c = client()
    content = json.dumps({"job_type": "BACKTEST", "name": "x", "priority": "bad"}).encode()
    headers = {"content-type": "application/json",
               **ca.RequestSigner("producer", keys["producer"]).headers("POST", "/jobs", content)}
    first = c.post("/jobs", content=content, headers=headers)
    assert first.status_code == 422  # past the guard; the body itself is invalid
    replay = c.post("/jobs", content=content, headers=headers)
    assert replay.status_code == 401 and replay.json()["detail"] == "replayed nonce"


def test_enforce_without_a_keyring_fails_closed(monkeypatch, db) -> None:
    use_mode(monkeypatch, "enforce")
    monkeypatch.setattr(settings, "COMPUTE_COORDINATOR_KEYRING", "", raising=False)
    response = send(client(), "GET", "/jobs", key=("audit", secrets.token_hex(32)))
    assert response.status_code == 503
    assert send(client(), "GET", "/health").status_code == 200


def test_unknown_mode_counts_as_enforce(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforced")
    assert coordinator.auth_mode() == "enforce"
    assert send(client(), "GET", "/jobs").status_code == 401


def test_health_stays_open_in_enforce(monkeypatch, keys) -> None:
    use_mode(monkeypatch, "enforce")
    assert send(client(LAN), "GET", "/health").status_code == 200


# ── grid-api must not leak or rewrite the coordinator's sign-in settings ──


def test_grid_api_settings_endpoints_redact_the_coordinator_secret() -> None:
    """grid-api shares the coordinator host's .env, which holds a coordinator key."""
    from api.routers import config as config_router
    from api.routers import system as system_router

    secret_fields = {name for name in type(settings).model_fields
                     if name.startswith("COMPUTE_COORDINATOR_") and name.endswith("SECRET")}
    assert secret_fields == {"COMPUTE_COORDINATOR_SECRET"}
    assert secret_fields <= config_router._SENSITIVE_FIELDS
    assert secret_fields <= system_router._SECRET_FIELDS
    coordinator_fields = {name for name in type(settings).model_fields
                          if name.startswith("COMPUTE_COORDINATOR_")}
    assert coordinator_fields <= system_router._COORDINATOR_AUTH_FIELDS


def test_grid_api_settings_read_masks_a_configured_coordinator_secret(monkeypatch) -> None:
    from api.routers import config as config_router
    from api.routers import system as system_router

    value = secrets.token_hex(32)
    monkeypatch.setattr(settings, "COMPUTE_COORDINATOR_SECRET", value, raising=False)
    assert "COMPUTE_COORDINATOR_SECRET" not in config_router.get_config(_token="t")["config"]
    shown = system_router.get_settings(_token="t")["settings"]["COMPUTE_COORDINATOR_SECRET"]
    assert shown == "***"


@pytest.mark.parametrize("payload", [
    {"COMPUTE_COORDINATOR_AUTH_MODE": "off"},
    {"COMPUTE_COORDINATOR_KEYRING": "/tmp/k.json"},
    {"compute_coordinator_auth_mode": "off"},       # the loader ignores case
    {" COMPUTE_COORDINATOR_AUTH_MODE": "off"},
    {"export COMPUTE_COORDINATOR_AUTH_MODE": "off"},
    {"db_password": "x"},
    {"NOT_A_SETTING": "x"},
    {"COMPUTE_YIELD_TO_OCMRI": "false\nCOMPUTE_COORDINATOR_AUTH_MODE=off"},
    {"COMPUTE_YIELD_TO_OCMRI": "false\rCOMPUTE_COORDINATOR_AUTH_MODE=off"},
    {"COMPUTE_YIELD_TO_OCMRI": "false\x00"},
    {"COMPUTE_YIELD_TO_OCMRI": "$(touch /tmp/x)"},
    {"COMPUTE_YIELD_TO_OCMRI": "`id`"},
    {"COMPUTE_YIELD_TO_OCMRI": "${DB_PASSWORD}"},
    {"COMPUTE_YIELD_TO_OCMRI": "false true"},
    {"COMPUTE_YIELD_TO_OCMRI": "'false'"},
    {"COMPUTE_YIELD_TO_OCMRI": '"false"'},
    {"COMPUTE_YIELD_TO_OCMRI": "false\\"},
    {"COMPUTE_YIELD_TO_OCMRI": "false # comment"},
    {"COMPUTE_YIELD_TO_OCMRI": "false;id"},
])
def test_grid_api_settings_write_cannot_set_blocked_fields(payload) -> None:
    """POST /api/v1/system/settings refuses the whole request; .env is not opened."""
    from fastapi import HTTPException as FastAPIHTTPException

    from api.routers import system as system_router

    with pytest.raises(FastAPIHTTPException) as info:
        system_router.update_settings(payload, _token="t")
    assert info.value.status_code == 400
    assert len(info.value.detail["refused"]) == 1


def test_grid_api_settings_write_still_accepts_a_plain_setting() -> None:
    from api.routers import system as system_router

    updates, refused = system_router.settings_updates(
        {"COMPUTE_YIELD_TO_OCMRI": True, "settings": {}},
    )
    assert (updates, refused) == ({"COMPUTE_YIELD_TO_OCMRI": "True"}, [])
    url = "http://100.64.0.1:8080/v1,https://example.test/a_b-c?"[:-1]
    assert system_router.settings_updates({"COMPUTE_COORDINATOR_ALLOWED_NETWORKS": url})[1]  # blocked key
    assert system_router.settings_updates({"COMPUTE_YIELD_TO_OCMRI": url}) == (
        {"COMPUTE_YIELD_TO_OCMRI": url}, [],
    )
