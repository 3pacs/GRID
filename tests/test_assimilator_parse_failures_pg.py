"""The assimilator's retry cap holds whatever a submitted result says, on PostgreSQL.

The count of failed extractions used to sit in ``compute_results.metrics``,
which the submitter fills in through ``/jobs/{id}/complete``: a large negative
``parse_failures`` postponed the cap for good, and a value that is not a
number made every count fail, so the response was retried forever.

This runs the coordinator's real tables and its real ``complete_job`` against
a disposable schema. Skips without GRID_TEST_DB_URL (the "PostgreSQL tests"
workflow sets it and fails on a skip).
"""

from __future__ import annotations

import os
from uuid import uuid4

import psycopg2
import pytest
from fastapi import HTTPException
from psycopg2 import sql as pg_sql

import scripts.assimilator as assimilator
import scripts.compute_coordinator as coordinator

pytestmark = pytest.mark.xdist_group("postgres")


@pytest.fixture
def connect(monkeypatch):
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        pytest.skip("GRID_TEST_DB_URL is required for disposable PostgreSQL proof")
    params = psycopg2.extensions.parse_dsn(url)
    if params.get("host") not in {"localhost", "127.0.0.1"} or "test" not in params.get("dbname", ""):
        pytest.fail("needs a local disposable test database")

    schema = "assimilator_" + uuid4().hex[:12]
    admin = psycopg2.connect(url)
    admin.autocommit = True
    admin.cursor().execute(pg_sql.SQL("CREATE SCHEMA {}").format(pg_sql.Identifier(schema)))

    def _connect():
        return psycopg2.connect(url, options=f"-csearch_path={schema}")

    monkeypatch.setattr(coordinator, "get_conn", _connect)
    coordinator.init_tables()
    yield _connect

    admin.cursor().execute(pg_sql.SQL("DROP SCHEMA {} CASCADE").format(pg_sql.Identifier(schema)))
    admin.close()


def _query(connect, statement: str, params: tuple = ()) -> list[tuple]:
    conn = connect()
    try:
        cur = conn.cursor()
        cur.execute(statement, params)
        rows = cur.fetchall()
        conn.commit()
        return rows
    finally:
        conn.close()


def _submitted_result(connect, metrics: dict) -> tuple[int, int]:
    """One finished job whose submitter sent ``metrics``: (job id, result id)."""
    [(worker_id,)] = _query(
        connect,
        "INSERT INTO compute_workers (hostname, tailscale_ip) VALUES (%s, '127.0.0.1') RETURNING id",
        (uuid4().hex,),
    )
    [(job_id,)] = _query(
        connect,
        "INSERT INTO compute_jobs (job_type, name, state) "
        "VALUES ('HUMAN_LLM_QUERY', 'q', 'IN_PROGRESS') RETURNING id",
    )
    coordinator.complete_job(job_id, coordinator.JobResult(
        job_id=job_id, worker_id=worker_id, output={"response": "raw"}, metrics=metrics,
    ))
    [(result_id,)] = _query(connect, "SELECT id FROM compute_results WHERE job_id=%s", (job_id,))
    return job_id, result_id


@pytest.mark.parametrize(
    "metrics",
    [{}, {"parse_failures": -1_000_000}, {"parse_failures": 9}, {"parse_failures": "never"}],
    ids=["nothing", "postponed", "rushed", "not-a-number"],
)
def test_the_count_ignores_what_the_submitter_sent(connect, metrics):
    job_id, result_id = _submitted_result(connect, metrics)

    counts = [assimilator.record_parse_failure(job_id, result_id) for _ in range(3)]

    assert counts == [1, 2, 3]
    assert _query(connect, "SELECT metrics FROM compute_results WHERE id=%s", (result_id,)) == [(metrics,)]
    assert _query(connect, "SELECT state FROM compute_jobs WHERE id=%s", (job_id,)) == [("COMPLETED",)]


def test_each_response_has_its_own_count(connect):
    first, second = _submitted_result(connect, {}), _submitted_result(connect, {})

    assert assimilator.record_parse_failure(*first) == 1
    assert assimilator.record_parse_failure(*first) == 2
    assert assimilator.record_parse_failure(*second) == 1


def test_submitting_again_does_not_reset_the_count(connect):
    job_id, result_id = _submitted_result(connect, {})
    assert assimilator.record_parse_failure(job_id, result_id) == 1

    [(worker_id,)] = _query(connect, "SELECT max(id) FROM compute_workers")
    again = coordinator.complete_job(job_id, coordinator.JobResult(
        job_id=job_id, worker_id=worker_id, metrics={"parse_failures": -5},
    ))

    assert again["status"] == "already_recorded"
    assert assimilator.record_parse_failure(job_id, result_id) == 2


def test_the_coordinator_never_writes_the_rows_that_are_counted(connect):
    """No request can forge a failure: COMPLETED → COMPLETED is refused."""
    job_id, _result_id = _submitted_result(connect, {})
    conn = connect()
    try:
        with pytest.raises(HTTPException):
            coordinator.transition_job(conn.cursor(), job_id, coordinator.JobState.COMPLETED, "x")
    finally:
        conn.close()
