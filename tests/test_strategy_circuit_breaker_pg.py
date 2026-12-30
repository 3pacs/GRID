"""Real-PostgreSQL proof: a breaker that opens alerts once, whoever else fails with it.

``record_failure`` used to read the row, decide, and write it back in separate
transactions. Two executors could both read two failures, both write OPEN and
both send the alert, and a failure recorded while OPEN restarted the cooldown.

Throwaway schema per test, dropped afterwards. No mail is sent.
"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Iterator
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import make_url

from trading.circuit_breaker import BreakerState, StrategyCircuitBreaker

pytestmark = pytest.mark.xdist_group("postgres")


@pytest.fixture
def engine() -> Iterator[Engine]:
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        pytest.skip("GRID_TEST_DB_URL is required for the disposable PostgreSQL proof")
    parsed = make_url(url)
    if parsed.host not in {"localhost", "127.0.0.1"} or "test" not in (parsed.database or ""):
        pytest.fail("the breaker proof requires a local disposable test database")
    schema = "breaker_" + uuid4().hex[:12]
    eng = create_engine(url, connect_args={"options": f"-csearch_path={schema} -ctimezone=UTC"})
    with eng.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA {schema}"))
    try:
        StrategyCircuitBreaker(eng, threshold=3, cooldown_hours=1)._ensure_table()
        yield eng
    finally:
        with eng.begin() as conn:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        eng.dispose()


@pytest.fixture
def alerts(monkeypatch) -> list[tuple]:
    sent: list[tuple] = []
    monkeypatch.setattr(StrategyCircuitBreaker, "_send_alert", lambda _self, *args: sent.append(args))
    return sent


def _breaker(engine: Engine) -> StrategyCircuitBreaker:
    return StrategyCircuitBreaker(engine, threshold=3, cooldown_hours=1)


def _set(engine: Engine, state: str, failures: int) -> None:
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO paper_strategy_breaker_state (strategy_id, state, consecutive_failures, opened_at) "
            "VALUES ('s', :state, :n, CASE WHEN :state = 'CLOSED' THEN NULL ELSE NOW() - INTERVAL '10 minutes' END)"
        ), {"state": state, "n": failures})


def test_a_new_strategy_opens_on_the_third_failure_and_alerts_once(engine, alerts):
    breaker = _breaker(engine)
    seen = []
    for _ in range(3):
        breaker.record_failure("s", "x", "ValueError")
        info = breaker.get_state("s")
        seen.append((info["state"], info["consecutive_failures"], info["opened_at"] is not None))
    assert seen == [(BreakerState.CLOSED, 1, False), (BreakerState.CLOSED, 2, False),
                    (BreakerState.OPEN, 3, True)]
    assert alerts == [("s", 3, "ValueError")]


def test_a_failure_while_open_is_counted_without_alert_or_longer_halt(engine, alerts):
    _set(engine, "OPEN", 3)
    breaker = _breaker(engine)
    before = breaker.get_state("s")
    breaker.record_failure("s", "x", "ValueError")
    after = breaker.get_state("s")
    assert (after["state"], after["consecutive_failures"]) == (BreakerState.OPEN, 4)
    assert after["opened_at"] == before["opened_at"]
    assert alerts == []


def test_a_failure_on_probation_opens_again_with_a_new_cooldown(engine, alerts):
    _set(engine, "HALF_OPEN", 3)
    breaker = _breaker(engine)
    before = breaker.get_state("s")
    breaker.record_failure("s", "x", "ValueError")
    after = breaker.get_state("s")
    assert after["state"] == BreakerState.OPEN
    assert after["opened_at"] > before["opened_at"]
    assert alerts == [("s", 4, "ValueError")]


@pytest.mark.parametrize("state, failures", [("CLOSED", 2), ("HALF_OPEN", 3)])
def test_two_executors_failing_together_send_one_alert(engine, alerts, state, failures):
    """A is held at COMMIT with the row locked while B records its own failure."""
    _set(engine, state, failures)
    a_engine = create_engine(engine.url, connect_args={
        "options": "-csearch_path=" + _schema_of(engine) + " -ctimezone=UTC"})
    a_wrote, release = threading.Event(), threading.Event()

    @event.listens_for(a_engine, "commit")
    def _hold(_conn):
        a_wrote.set()
        assert release.wait(20)

    errors: list[BaseException] = []

    def run(eng):
        try:
            _breaker(eng).record_failure("s", "x", "ValueError")
        except BaseException as exc:  # noqa: BLE001 — surfaced below
            errors.append(exc)

    a = threading.Thread(target=run, args=(a_engine,))
    b = threading.Thread(target=run, args=(engine,))
    try:
        a.start()
        assert a_wrote.wait(20)
        b.start()
        assert _someone_waits_for_a_lock(engine), "B was never blocked behind A"
        release.set()
        a.join(20)
        b.join(20)
    finally:
        release.set()
        a_engine.dispose()

    assert errors == []
    info = _breaker(engine).get_state("s")
    assert (info["state"], info["consecutive_failures"]) == (BreakerState.OPEN, failures + 2)
    assert alerts == [("s", failures + 1, "ValueError")]


def _schema_of(engine: Engine) -> str:
    with engine.connect() as conn:
        return conn.execute(text("SELECT current_schema()")).scalar_one()


def _someone_waits_for_a_lock(engine: Engine) -> bool:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with engine.connect() as conn:
            if conn.execute(text(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                "AND wait_event_type = 'Lock' AND query LIKE '%paper_strategy_breaker_state%'"
            )).scalar_one():
                return True
        time.sleep(0.02)
    return False
