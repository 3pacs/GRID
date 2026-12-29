"""PostgreSQL proof of ``risk_breaker_state_20261229`` and ``oracle.breaker_store``."""

from __future__ import annotations

import importlib.util
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text

from oracle.breaker_pending import BreakerEvent, PendingEvents
from oracle.breaker_store import BreakerStateUnavailable, BreakerStore
from oracle.risk import CircuitBreaker

MIGRATION = Path(__file__).resolve().parents[1] / "migrations/versions/risk_breaker_state_20261229.py"


@pytest.fixture(autouse=True)
def _no_mail(monkeypatch):
    monkeypatch.setattr("alerts.email.send_alert", lambda *a: True)


@pytest.fixture
def migrated(monkeypatch, tmp_path):
    db_url = os.environ.get("GRID_TEST_DB_URL")
    if not db_url:
        pytest.skip("GRID_TEST_DB_URL is not configured")
    pytest.importorskip("alembic")
    spec = importlib.util.spec_from_file_location("risk_breaker_state_20261229", MIGRATION)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    admin = create_engine(db_url)
    schema = f"breaker_{uuid.uuid4().hex[:12]}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(admin.url, connect_args={"options": f"-csearch_path={schema}"})
    engine.pending_dir = tmp_path / "kill-switch"

    def upgrade() -> None:
        with engine.begin() as conn:
            monkeypatch.setattr(migration, "op", SimpleNamespace(execute=lambda sql: conn.execute(text(sql))))
            migration.upgrade()

    try:
        yield engine, upgrade
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def _new_process(engine) -> CircuitBreaker:
    return CircuitBreaker(store=BreakerStore(lambda: engine, PendingEvents(engine.pending_dir)))


def _run(engine, sql: str) -> None:
    with engine.begin() as conn:
        conn.execute(text(sql))


def test_state_survives_a_restart_and_a_second_upgrade(migrated):
    engine, upgrade = migrated
    upgrade()
    assert _new_process(engine).is_halted is False, "applying the migration switches nothing on"

    _new_process(engine).record_outcome("GROWTH", pnl=-6_000.0, position_delta=5.0, price=2.0)
    _new_process(engine).activate_kill_switch("bad fills", by="anik")
    upgrade()

    status = _new_process(engine).get_status()
    assert status["is_halted"] and status["halt_reason"] == "bad fills" and status["in_cooldown"]
    assert (status["daily_pnl"], status["total_exposure"], status["num_positions"]) == (-6_000.0, 10.0, 1)


def test_missing_table_missing_row_and_bad_values_are_all_stopped(migrated):
    engine, upgrade = migrated
    assert _new_process(engine).is_halted, "no table yet"
    upgrade()
    _run(engine, "UPDATE risk_breaker_state SET daily_pnl = 'NaN'")
    assert _new_process(engine).is_halted
    _run(engine, "DELETE FROM risk_breaker_state")
    assert _new_process(engine).is_halted

    # Saving an outcome puts the row back stopped; only a reset turns it off.
    _new_process(engine).record_outcome("GROWTH", pnl=1.0)
    assert _new_process(engine).get_status()["state_readable"] and _new_process(engine).is_halted
    _new_process(engine).reset_kill_switch("checked", by="anik")
    assert _new_process(engine).is_halted is False


def test_a_reset_restores_a_lost_row(migrated):
    engine, upgrade = migrated
    upgrade()
    _run(engine, "DELETE FROM risk_breaker_state")
    _new_process(engine).reset_kill_switch("checked", by="anik")
    assert _new_process(engine).is_halted is False


def test_losses_recorded_at_the_same_time_are_all_counted(migrated):
    engine, upgrade = migrated
    upgrade()
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda _: _new_process(engine).record_outcome("GROWTH", pnl=-100.0), range(24)))
    assert _new_process(engine).get_status()["daily_pnl"] == -2_400.0


def test_a_locked_row_stops_instead_of_hanging(migrated):
    engine, upgrade = migrated
    upgrade()
    with engine.begin() as conn:
        conn.execute(text("LOCK TABLE risk_breaker_state IN ACCESS EXCLUSIVE MODE"))
        assert _new_process(engine).is_halted
    assert _new_process(engine).is_halted is False


def test_a_failed_stop_reaches_a_new_process_and_then_the_database_once(migrated):
    engine, upgrade = migrated
    upgrade()
    with engine.begin() as conn:
        conn.execute(text("SELECT 1 FROM risk_breaker_state FOR UPDATE"))
        with pytest.raises(BreakerStateUnavailable, match="every GRID process") as failed:
            _new_process(engine).activate_kill_switch("stop now", by="anik")
        assert "UPDATE" not in str(failed.value) and "SELECT" not in str(failed.value)
        # The old row still says off and can be read; the file stops the others.
        assert _new_process(engine).is_halted
    assert _new_process(engine).get_status()["halt_reason"] == "stop now"
    assert list(engine.pending_dir.glob("*.json")) == []
    _new_process(engine).reset_kill_switch("fixed", by="anik")
    assert _new_process(engine).is_halted is False


def test_a_loss_whose_commit_answer_was_lost_counts_once(migrated):
    engine, upgrade = migrated
    upgrade()
    event = BreakerEvent("outcome", "result of -100.00", "record_outcome", regime="X", pnl=-100.0)
    breaker = _new_process(engine)
    breaker._write(lambda: breaker._apply_outcome(event), event)
    PendingEvents(engine.pending_dir).save(event)  # the caller never heard that it was saved
    status = _new_process(engine).get_status()
    assert status["daily_pnl"] == -100.0 and list(engine.pending_dir.glob("*.json")) == []


@pytest.mark.parametrize("bad", [
    """positions = '{"a": {"size": 1, "price": 0}}'""",
    """positions = '{"a": {"size": 1e308, "price": 1e308}}'""",
    """positions = '{"a": {"size": 1}}'""",
    "pnl_day = 'infinity'",
    "total_pnl = 'infinity'",
])
def test_saved_values_that_make_no_sense_stop(migrated, bad):
    engine, upgrade = migrated
    upgrade()
    _run(engine, f"UPDATE risk_breaker_state SET {bad.replace(':', chr(92) + ':')}")
    assert _new_process(engine).get_status()["state_readable"] is False
