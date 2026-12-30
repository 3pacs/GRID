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
from sqlalchemy.exc import IntegrityError

from oracle.breaker_pending import BreakerEvent, PendingEvents
from oracle.breaker_store import BreakerStateUnavailable, BreakerStore
from oracle.order_book import OrderRefused
from tests.kill_switch_fakes import opening
from oracle.risk import CircuitBreaker

VERSIONS = Path(__file__).resolve().parents[1] / "migrations/versions"
MIGRATIONS = ("risk_breaker_state_20261229", "risk_order_book_20261229", "risk_real_cap_20261229")


@pytest.fixture(autouse=True)
def _no_mail(monkeypatch):
    monkeypatch.setattr("alerts.email.send_alert", lambda *a: True)


@pytest.fixture
def migrated(monkeypatch, tmp_path):
    db_url = os.environ.get("GRID_TEST_DB_URL")
    if not db_url:
        pytest.skip("GRID_TEST_DB_URL is not configured")
    pytest.importorskip("alembic")
    migrations = []
    for name in MIGRATIONS:
        spec = importlib.util.spec_from_file_location(name, VERSIONS / f"{name}.py")
        migrations.append(importlib.util.module_from_spec(spec))
        spec.loader.exec_module(migrations[-1])
    admin = create_engine(db_url)
    schema = f"breaker_{uuid.uuid4().hex[:12]}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(admin.url, connect_args={"options": f"-csearch_path={schema}"})
    engine.pending_dir = tmp_path / "kill-switch"

    def upgrade() -> None:
        with engine.begin() as conn:
            for migration in migrations:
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
    assert not _buy(engine, str(uuid.uuid4()), 1.0), "what was held before is not entered yet"
    _open_book(engine)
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
    """order_book = '{"orders": {}}'""",
    """order_book = '{"orders": {}, "holdings": {"a:b": {"qty": 1, "cost": -5}}, "clocks": {}, "opened": ""}'""",
    "order_book = '{}'", "order_book = 'null'", "order_book = '[]'", "order_book = 'false'",
])
def test_saved_values_that_make_no_sense_stop(migrated, bad):
    engine, upgrade = migrated
    upgrade()
    _run(engine, f"UPDATE risk_breaker_state SET {bad.replace(':', chr(92) + ':')}")
    assert _new_process(engine).get_status()["state_readable"] is False


@pytest.mark.parametrize("bad", ["'NaN'", "'Infinity'", "-1", "1e12"])
def test_a_cap_that_makes_no_sense_is_refused_and_would_stop(migrated, bad):
    engine, upgrade = migrated
    upgrade()
    statement = f"UPDATE risk_breaker_state SET real_money_cap = {bad}"
    with pytest.raises(IntegrityError):
        _run(engine, statement)
    assert _new_process(engine).get_status()["state_readable"] is True
    if bad != "1e12":  # even without the check, the reader does not take it
        _run(engine, "ALTER TABLE risk_breaker_state DROP CONSTRAINT risk_breaker_state_real_money_cap_check")
        _run(engine, statement)
        assert _new_process(engine).get_status()["state_readable"] is False


def _open_book(engine) -> None:
    _new_process(engine).change_order_book(lambda b: b.open_with(opening()), reason="nothing held", market="opening", by="anik")


    _new_process(engine).set_real_money_cap(50_000.0, reason="test", by="anik")


def _buy(engine, order_id: str, usd: float) -> bool:
    def write(book):
        book.open(order_id, venue="v", market="v:X", side="buy", usd=usd, qty=0.0, ref="")

    try:
        _new_process(engine).reserve_order(write, usd=usd, reason="open", market="v:X")
    except OrderRefused:
        return False
    return True


def test_orders_sent_at_the_same_time_share_one_limit(migrated):
    engine, upgrade = migrated
    upgrade()
    assert not _buy(engine, str(uuid.uuid4()), 1.0), "what was held before is not entered yet"
    _open_book(engine)
    with ThreadPoolExecutor(8) as pool:
        sent = list(pool.map(lambda i: _buy(engine, str(uuid.uuid4()), 9_000.0), range(12)))
    assert sum(sent) == 5, "five times $9,000 fit under $50,000"
    assert _new_process(engine).get_status()["orders_at_risk"] == 45_000.0


def test_a_lower_cap_holds_in_a_process_that_was_already_running(migrated):
    engine, upgrade = migrated
    upgrade()
    _open_book(engine)
    running = [_new_process(engine) for _ in range(8)]
    assert all(p.get_status()["real_money_cap_set"] for p in running), "each has read the old cap"
    _new_process(engine).set_real_money_cap(700.0, reason="lower", by="anik")

    def buy(process) -> bool:
        order = str(uuid.uuid4())
        try:
            process.reserve_order(
                lambda book: book.open(order, venue="v", market="v:X", side="buy", usd=300.0, qty=0.0, ref=""),
                usd=300.0, reason="open", market="v:X")
        except OrderRefused:
            return False
        return True

    with ThreadPoolExecutor(8) as pool:
        assert sum(pool.map(buy, running)) == 2


def test_an_order_step_is_saved_with_its_result(migrated):
    engine, upgrade = migrated
    upgrade()
    _open_book(engine)
    order = str(uuid.uuid4())
    assert _buy(engine, order, 100.0)
    _new_process(engine).change_order_book(lambda b: b.fill(order, 10, 90.0, True), reason="filled a", market="v:X")
    _new_process(engine).change_order_book(lambda b: b.settle("v:X", -90.0), reason="expired", market="v:X", by="anik")
    status = _new_process(engine).get_status()
    assert (status["daily_pnl"], status["orders_at_risk"]) == (-90.0, 0.0)
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT kind, changed_by, pnl FROM risk_breaker_events WHERE kind = 'order' ORDER BY event_at OFFSET 1")).all()
    assert [tuple(r) for r in rows] == [("order", "order_gate", 0.0), ("order", "order_gate", 0.0), ("order", "anik", -90.0)]
