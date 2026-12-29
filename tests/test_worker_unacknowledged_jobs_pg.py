"""A coordinator restart just after a claim does not make a job run twice, on PostgreSQL.

The worker's real start/run/report code against the real coordinator app and tables. The unit
tests (tests/test_worker_unacknowledged_jobs.py) script the coordinator's answers; this proves the
answers themselves: a claim and a later read of the job carry the same ``dispatched_at``, a result
is refused until the start is recorded, and a requeued claim is seen as lost.

Skips without GRID_TEST_DB_URL (the "PostgreSQL tests" workflow sets it and fails on a skip).
"""

from __future__ import annotations

import os
from uuid import uuid4

import psycopg2
import pytest
import requests
from fastapi.testclient import TestClient
from psycopg2 import sql as pg_sql

import scripts.compute_coordinator as coordinator
from scripts import compute_job_reaper as reaper
from scripts import worker

pytestmark = pytest.mark.xdist_group("postgres")
BASE = "http://coordinator"


class Link:
    """``requests`` as the worker calls it, wired to the coordinator app; ``down`` refuses calls."""

    def __init__(self, client):
        self.client, self.down, self.refused = client, 0, 0

    def _send(self, method, url, **kwargs):
        if self.down:
            self.down -= 1
            self.refused += 1
            raise requests.ConnectionError("connection refused")
        answer = self.client.request(method, url.removeprefix(BASE), params=kwargs.get("params"),
                                     json=kwargs.get("json"))
        response = requests.Response()
        response.status_code, response._content = answer.status_code, answer.content
        return response

    def post(self, url, **kwargs):
        return self._send("POST", url, **kwargs)

    def get(self, url, **kwargs):
        return self._send("GET", url, **kwargs)


@pytest.fixture
def grid(monkeypatch):
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        pytest.skip("GRID_TEST_DB_URL is required for disposable PostgreSQL proof")
    params = psycopg2.extensions.parse_dsn(url)
    if params.get("host") not in {"localhost", "127.0.0.1"} or "test" not in params.get("dbname", ""):
        pytest.fail("needs a local disposable test database")
    schema = "unacked_" + uuid4().hex[:12]
    admin = psycopg2.connect(url)
    admin.autocommit = True
    admin.cursor().execute(pg_sql.SQL("CREATE SCHEMA {}").format(pg_sql.Identifier(schema)))
    monkeypatch.setattr(coordinator, "get_conn",
                        lambda: psycopg2.connect(url, options=f"-csearch_path={schema}"))
    monkeypatch.setattr(worker.time, "sleep", lambda _s: None)
    with TestClient(coordinator.app) as client:
        link = Link(client)
        monkeypatch.setattr(worker.requests, "post", link.post)
        monkeypatch.setattr(worker.requests, "get", link.get)
        worker_id = client.post("/workers/register", json={
            "hostname": "w", "tailscale_ip": "127.0.0.1", "cpu_cores": 1, "ram_gb": 1.0,
            "max_concurrent": 1}).json()["id"]
        created = client.post("/jobs", json={"job_type": "BACKTEST", "name": "batch", "params": {}})
        assert created.status_code == 200, created.text
        yield link, worker_id
    admin.cursor().execute(pg_sql.SQL("DROP SCHEMA {} CASCADE").format(pg_sql.Identifier(schema)))
    admin.close()


def _claim(worker_id):
    return worker.claim_next_job(BASE, worker_id, False, False, "HUMAN_LLM_QUERY")


def _rows(statement):
    conn = coordinator.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(statement)
        return cur.fetchall()
    finally:
        conn.close()


@pytest.mark.parametrize("outage", [1, 2, 9])
def test_a_restart_after_the_claim_runs_the_job_once(grid, monkeypatch, outage):
    link, worker_id = grid
    runs = []
    monkeypatch.setattr(worker, "execute_job", lambda job, _u: runs.append(job["id"]) or {"output": {"n": 1}})
    job = _claim(worker_id)
    link.down = outage
    assert worker.run_claimed_job(job, BASE, worker_id) is True
    assert link.refused == outage and runs == [job["id"]]
    assert _rows("SELECT state FROM compute_jobs") == [("COMPLETED",)]
    assert _rows("SELECT output FROM compute_results") == [({"n": 1},)]
    assert _claim(worker_id)["status"] == "no_jobs"


@pytest.mark.parametrize("outage", [1, 2, 9])
def test_a_restart_before_the_report_keeps_the_result(grid, monkeypatch, outage):
    link, worker_id = grid

    def execute(_job, _url):
        link.down = outage
        return {"output": {"n": 1}}

    monkeypatch.setattr(worker, "execute_job", execute)
    assert worker.run_claimed_job(_claim(worker_id), BASE, worker_id) is True
    assert link.refused == outage
    assert _rows("SELECT output, error FROM compute_results") == [({"n": 1}, None)]


def test_a_requeued_job_claimed_again_by_the_same_worker_is_a_different_claim(grid):
    """Only dispatched_at tells the two claims apart: same job, same worker, same state."""
    _link, worker_id = grid
    first = _claim(worker_id)
    conn = coordinator.get_conn()
    with conn, conn.cursor() as cur:
        reaper.requeue_stale_jobs(cur, [first], reason="test")
        cur.execute("UPDATE compute_workers SET active_jobs = 0")
    conn.close()
    assert worker.claim_status(BASE, first, worker_id) == "lost"
    second = _claim(worker_id)
    assert second["id"] == first["id"]
    assert worker.claim_status(BASE, first, worker_id) == "lost"
    assert worker.claim_status(BASE, second, worker_id) == "claimed"


def test_a_result_postgres_cannot_store_is_recorded_as_failed(grid, monkeypatch):
    """jsonb refuses NUL. The job ran, so it ends FAILED instead of being left to run again."""
    link, worker_id = grid
    link.client = TestClient(coordinator.app, raise_server_exceptions=False)
    monkeypatch.setattr(worker, "execute_job", lambda *_a: {"output": {"stdout": "a\x00b"}})
    assert worker.run_claimed_job(_claim(worker_id), BASE, worker_id) is True
    assert _rows("SELECT state FROM compute_jobs") == [("FAILED",)]
    [(error,)] = _rows("SELECT error FROM compute_results")
    assert "could not be recorded" in error
