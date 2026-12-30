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

import psycopg2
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
#: Jobs requeued and re-claimed after the guard looked: what the endpoint's
#: ``SELECT ... FOR UPDATE`` sees instead of ``JOBS``.
RECLAIMED: dict[int, int] = {}
#: When set, the guard's worker lookup fails as a database error would.
LOOKUP_FAILS: list[bool] = []
#: Job states the endpoints' own ``SELECT state`` reads see. A job missing here
#: has no row, so its transition raises 404.
STATES: dict[int, str] = {}


class FakeCursor:
    def __init__(self, log: list) -> None:
        self.log = log
        self.row: Any | None = None

    def execute(self, sql: str, params=None) -> None:
        self.log.append((sql, params))
        self.row = None
        if sql.startswith("SELECT hostname FROM compute_workers"):
            if LOOKUP_FAILS:
                raise psycopg2.OperationalError("server closed the connection unexpectedly")
            host = WORKERS.get(params[0])
            self.row = (host,) if host else None
        elif sql == coordinator.JOB_OWNER_LOCK_SQL:
            owners = {**JOBS, **RECLAIMED}
            self.row = (owners[params[0]],) if params[0] in owners else None
        elif sql.startswith("SELECT assigned_worker FROM compute_jobs"):
            self.row = (JOBS[params[0]],) if params[0] in JOBS else None
        elif sql.startswith("SELECT state FROM compute_jobs"):
            self.row = (STATES[params[0]],) if params[0] in STATES else None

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
        self.log.append(("COMMIT", None))

    def rollback(self) -> None:
        self.log.append(("ROLLBACK", None))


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
    RECLAIMED.clear()
    LOOKUP_FAILS.clear()
    STATES.clear()
    yield
    coordinator.reset_auth_state()
    RECLAIMED.clear()
    LOOKUP_FAILS.clear()
    STATES.clear()


@pytest.fixture(autouse=True)
def env_file(tmp_path, monkeypatch):
    """Every settings write in this module lands in a temp file, never the checkout's .env."""
    from api.routers import system as system_router

    path = tmp_path / ".env"
    monkeypatch.setattr(system_router, "env_file_path", lambda: str(path))
    return path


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
    from api import settings_exposure
    from api.routers import system as system_router

    secret_fields = {name for name in type(settings).model_fields
                     if name.startswith("COMPUTE_COORDINATOR_") and name.endswith("SECRET")}
    assert secret_fields == {"COMPUTE_COORDINATOR_SECRET"}
    assert all(settings_exposure.is_masked_setting(name) for name in secret_fields)
    coordinator_fields = {name for name in type(settings).model_fields
                          if name.startswith("COMPUTE_COORDINATOR_")}
    assert not coordinator_fields & set(settings_exposure.API_WRITABLE_SETTINGS)
    assert all(system_router.settings_updates({name: "x"})[1] for name in coordinator_fields)


def test_grid_api_settings_read_masks_a_configured_coordinator_secret(monkeypatch) -> None:
    from api.routers import config as config_router
    from api.routers import system as system_router

    value = secrets.token_hex(32)
    monkeypatch.setattr(settings, "COMPUTE_COORDINATOR_SECRET", value, raising=False)
    assert config_router.get_config(_token="t")["config"]["COMPUTE_COORDINATOR_SECRET"] == "***"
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
    {"LOG_LEVEL": "false\nCOMPUTE_COORDINATOR_AUTH_MODE=off"},
    {"LOG_LEVEL": "false\rCOMPUTE_COORDINATOR_AUTH_MODE=off"},
    {"LOG_LEVEL": "false\x00"},
    {"LOG_LEVEL": "$(touch /tmp/x)"},
    {"LOG_LEVEL": "`id`"},
    {"LOG_LEVEL": "${DB_PASSWORD}"},
    {"LOG_LEVEL": "false true"},
    {"LOG_LEVEL": "'false'"},
    {"LOG_LEVEL": '"false"'},
    {"LOG_LEVEL": "false\\"},
    {"LOG_LEVEL": "false # comment"},
    {"LOG_LEVEL": "false;id"},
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

    updates, refused = system_router.settings_updates({"LOG_LEVEL": "INFO", "settings": {}})
    assert (updates, refused) == ({"LOG_LEVEL": "INFO"}, [])
    url = "http://100.64.0.1:8080/v1,https://example.test/a_b-c?"[:-1]
    assert system_router.settings_updates({"COMPUTE_COORDINATOR_ALLOWED_NETWORKS": url})[1]  # not writable
    assert system_router.settings_updates({"LOG_LEVEL": url})[1]  # not a log level


def test_grid_api_settings_write_goes_to_the_patched_file_only(env_file) -> None:
    from api.routers import system as system_router

    result = system_router.update_settings({"LOG_LEVEL": "DEBUG"}, _token="t")
    assert result["status"] == "updated"
    assert env_file.read_text() == "LOG_LEVEL=DEBUG\n"


# ── Reviewer notes on #1868 ───────────────────────────────────


def test_enforce_refuses_a_result_after_the_job_was_reclaimed(monkeypatch, keys, db) -> None:
    """The guard saw job 7 as worker 3's; by the endpoint's row lock it is worker 4's."""
    use_mode(monkeypatch, "enforce")
    RECLAIMED[7] = 4
    response = send(client(TAILNET), "POST", "/jobs/7/complete", key=("x99-hex", keys["x99-hex"]),
                    body={"job_id": 7, "worker_id": 3, "output": {"score": 0.4}})
    assert response.status_code == 409
    assert response.json()["detail"] == "job is no longer assigned to this worker"
    assert not any("compute_results" in sql or sql.startswith("UPDATE compute_jobs") for sql, _ in db)


def test_enforce_does_not_ack_another_workers_recorded_result(monkeypatch, keys, db) -> None:
    """Re-claimed by worker 4 and completed by it: worker 3's retry is not acknowledged."""
    use_mode(monkeypatch, "enforce")
    monkeypatch.setattr(coordinator, "completion_already_recorded", lambda cur, job_id: "COMPLETED")
    RECLAIMED[7] = 4
    response = send(client(TAILNET), "POST", "/jobs/7/complete", key=("x99-hex", keys["x99-hex"]),
                    body={"job_id": 7, "worker_id": 3})
    assert response.status_code == 409
    assert not any("compute_results" in sql or sql.startswith("UPDATE") for sql, _ in db)


def test_enforce_still_acks_the_owners_own_retry(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    monkeypatch.setattr(coordinator, "completion_already_recorded", lambda cur, job_id: "COMPLETED")
    response = send(client(TAILNET), "POST", "/jobs/7/complete", key=("x99-hex", keys["x99-hex"]),
                    body={"job_id": 7, "worker_id": 3})
    assert (response.status_code, response.json()["status"]) == (200, "already_recorded")


def test_enforce_refuses_a_start_after_the_job_was_reclaimed(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    RECLAIMED[7] = 4
    response = send(client(TAILNET), "POST", "/jobs/7/start", key=("x99-hex", keys["x99-hex"]),
                    params={"worker_id": 3})
    assert response.status_code == 409
    assert not any(sql.startswith("UPDATE compute_jobs") for sql, _ in db)


def test_report_mode_counts_a_reclaimed_result_and_lets_it_through(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "report")
    RECLAIMED[7] = 4
    response = send(client(TAILNET), "POST", "/jobs/7/complete", key=("x99-hex", keys["x99-hex"]),
                    body={"job_id": 7, "worker_id": 3})
    assert response.status_code != 409  # the endpoint went on (the fake job has no state row: 404)
    entries = coordinator._auth_report.snapshot()
    assert any(e["reason"] == "job is no longer assigned to this worker"
               and e["outcome"] == "would_refuse" for e in entries)


def test_off_mode_skips_the_owner_lock(monkeypatch, db) -> None:
    use_mode(monkeypatch, "off")
    RECLAIMED[7] = 4
    send(client(), "POST", "/jobs/7/complete", body={"job_id": 7, "worker_id": 3})
    assert not any(sql == coordinator.JOB_OWNER_LOCK_SQL for sql, _ in db)


@pytest.mark.parametrize("mode,status", [("enforce", 503), ("report", 200)])
def test_a_database_error_in_the_worker_check_fails_closed(monkeypatch, keys, db, mode, status) -> None:
    use_mode(monkeypatch, mode)
    LOOKUP_FAILS.append(True)
    response = send(client(TAILNET), "POST", "/workers/3/heartbeat", key=("x99-hex", keys["x99-hex"]))
    assert response.status_code == status
    if mode == "enforce":
        assert response.json()["detail"] == "worker check unavailable: OperationalError"
        assert not any(sql.startswith("UPDATE compute_workers") for sql, _ in db)


def test_signature_covers_the_raw_path_not_the_decoded_one(monkeypatch, keys, db) -> None:
    """``/jobs/%37/start`` routes as job 7; only the bytes actually sent verify."""
    use_mode(monkeypatch, "enforce")
    c = client(TAILNET)
    raw, decoded = "/jobs/%37/start?worker_id=3", "/jobs/7/start?worker_id=3"
    for target, expected in ((raw, 200), (decoded, 401)):
        request = c.build_request("POST", "http://testserver" + raw)
        assert request.url.raw_path.decode() == raw
        request.headers.update(ca.RequestSigner("x99-hex", keys["x99-hex"]).headers("POST", target, b""))
        response = c.send(request)
        if expected == 401:
            assert (response.status_code, response.json()["detail"]) == (401, "bad signature")
        else:
            assert response.status_code != 401, response.text  # past the guard


def test_request_target_uses_raw_path_and_query() -> None:
    scope = {"raw_path": b"/jobs/%37/start", "path": "/jobs/7/start", "query_string": b"worker_id=3"}
    assert coordinator.request_target(scope) == "/jobs/%37/start?worker_id=3"
    assert coordinator.request_target({"path": "/health", "query_string": b""}) == "/health"


# ── Review note on #1877: the endpoints must commit ──────────


def test_enforce_signed_start_commits_the_transition(monkeypatch, keys, db) -> None:
    """start_job is one transaction since #1877; without its commit every start is lost."""
    use_mode(monkeypatch, "enforce")
    STATES[7] = "DISPATCHED"
    response = send(client(TAILNET), "POST", "/jobs/7/start", key=("x99-hex", keys["x99-hex"]),
                    params={"worker_id": 3})
    assert response.status_code == 200, response.text
    sqls = [sql for sql, _ in db]
    assert sqls[-1] == "COMMIT"
    assert any(sql.startswith("UPDATE compute_jobs SET state=") for sql in sqls[:-1])


def test_enforce_signed_result_commits_the_completion(monkeypatch, keys, db) -> None:
    use_mode(monkeypatch, "enforce")
    STATES[7] = "IN_PROGRESS"
    response = send(client(TAILNET), "POST", "/jobs/7/complete", key=("x99-hex", keys["x99-hex"]),
                    body={"job_id": 7, "worker_id": 3, "output": {"score": 0.4}})
    assert response.status_code == 200, response.text
    sqls = [sql for sql, _ in db]
    assert sqls[-1] == "COMMIT"
    assert any(sql.startswith("INSERT INTO compute_results") for sql in sqls[:-1])
