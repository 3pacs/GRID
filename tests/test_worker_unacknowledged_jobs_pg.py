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
        # requests builds the query and body, as it does for the worker (a None parameter is dropped).
        sent = requests.Request(method, url, params=kwargs.get("params"), json=kwargs.get("json")).prepare()
        answer = self.client.request(method, sent.path_url, content=sent.body,
                                     headers={"content-type": "application/json"})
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
    waits = iter(range(50))
    monkeypatch.setattr(worker, "_retry_wait", lambda _n: next(waits, None) is None and pytest.fail("kept retrying"))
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


def _requeue(job):
    """The reaper takes the job back; the worker's own count is cleared so it can claim again."""
    conn = coordinator.get_conn()
    with conn, conn.cursor() as cur:
        reaper.requeue_stale_jobs(cur, [job], reason="test")
        cur.execute("UPDATE compute_workers SET active_jobs = 0")
    conn.close()


@pytest.mark.parametrize("mode", ["off", "report"])
def test_an_earlier_claim_can_neither_start_nor_finish_the_same_workers_later_one(grid, monkeypatch, mode):
    """Only dispatched_at tells the two claims apart: same job, same worker, same state. The stale
    call is refused on its first try, with no read in between, whatever the sign-in mode."""
    link, worker_id = grid
    monkeypatch.setattr(coordinator, "auth_mode", lambda: mode)
    monkeypatch.setattr(worker, "execute_job", lambda *_a: pytest.fail("ran a claim it had lost"))
    first = _claim(worker_id)
    assert first["dispatched_at"]
    _requeue(first)
    assert worker.claim_status(BASE, first, worker_id) == "lost"
    second = _claim(worker_id)
    assert second["id"] == first["id"] and second["dispatched_at"] != first["dispatched_at"]

    assert worker.run_claimed_job(first, BASE, worker_id) is False
    assert worker.claim_status(BASE, second, worker_id) == "claimed", "the stale start moved the new claim"
    assert worker.start_claimed_job(second, BASE, worker_id) is True
    stale = worker._result_payload(first, worker_id, {"n": "stale"})
    assert worker.report_result(first, BASE, worker_id, stale) is False
    assert _rows("SELECT count(*) FROM compute_results") == [(0,)]
    good = worker._result_payload(second, worker_id, {"n": "new"})
    assert worker.report_result(second, BASE, worker_id, good) is True
    # Nor does a finished later claim read as the earlier one's own result.
    assert worker.report_result(first, BASE, worker_id, stale) is False
    assert worker.claim_status(BASE, first, worker_id) == "lost"
    assert _rows("SELECT output FROM compute_results") == [({"n": "new"},)]


def test_another_worker_naming_the_same_claim_time_is_refused(grid):
    link, worker_id = grid
    job = _claim(worker_id)
    other = link.post(f"{BASE}/workers/register", json={
        "hostname": "w2", "tailscale_ip": "127.0.0.1", "cpu_cores": 1, "ram_gb": 1.0}).json()["id"]
    answer = link.post(f"{BASE}/jobs/{job['id']}/start",
                       params={"worker_id": other, "claimed_at": job["dispatched_at"]})
    assert answer.status_code == 409
    assert worker.claim_status(BASE, job, worker_id) == "claimed"


def test_a_worker_that_sends_no_claim_time_is_served_as_before(grid):
    link, worker_id = grid
    job = _claim(worker_id)
    started = link.post(f"{BASE}/jobs/{job['id']}/start", params={"worker_id": worker_id})
    done = link.post(f"{BASE}/jobs/{job['id']}/complete", json={"job_id": job["id"], "worker_id": worker_id})
    assert (started.status_code, done.status_code) == (200, 200)


@pytest.mark.parametrize("result", [{"output": {"stdout": "a\x00b"}}, {"error": "a\x00b"}, {"output": {"s": "\ud800"}}])
def test_a_result_postgres_cannot_store_is_recorded_as_failed(grid, monkeypatch, result):
    """The coordinator answers 422, not 500, and the job ends FAILED instead of being sent for ever."""
    _link, worker_id = grid
    monkeypatch.setattr(worker, "execute_job", lambda *_a: result)
    assert worker.run_claimed_job(_claim(worker_id), BASE, worker_id) is True
    assert _rows("SELECT state FROM compute_jobs") == [("FAILED",)]
    [(error,)] = _rows("SELECT error FROM compute_results")
    assert "could not be recorded" in error and "422" in error
