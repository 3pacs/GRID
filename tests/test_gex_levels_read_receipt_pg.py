"""The read receipt's link between a daily row and its batch, on real PostgreSQL.

The receipt (``scripts/run_gex_levels_read_receipt.py``) rests on three facts
about PostgreSQL and the puller, which a stand-in cannot show:

* a batch registered and a daily row written in one transaction carry the same
  ``xmin``, and no other batch does;
* every later write of the row, even one that changes no value, gives it a new
  ``xmin``; a rolled-back write does not;
* a write that registers no batch (a repair, a spot update) leaves the row with
  no batch sharing its transaction.

These tests run the puller's real upsert (``ingestion.options._DAILY_SIGNALS_UPSERT_SQL``)
and the receipt's real snapshot against PostgreSQL, and one whole bracket from
snapshot to receipt. Skipped without GRID_TEST_DB_URL (or DB_URL).
"""
from __future__ import annotations

import json
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text

from scripts import run_gex_levels_read_receipt as rr

_DB_URL = os.environ.get("GRID_TEST_DB_URL") or os.environ.get("DB_URL")
pytestmark = pytest.mark.skipif(
    not _DB_URL, reason="requires disposable PostgreSQL via GRID_TEST_DB_URL or DB_URL"
)

_SCHEMA = "rc_gex_levels_read_receipt_test"
_SCHEMA_LOCK_KEY = 1589_2026_1211
NY = ZoneInfo("America/New_York")
SESSION = date(2026, 12, 14)
CHAIN_DAY = date(2026, 12, 11)

_DDL = [
    """
    CREATE TABLE options_daily_signals (
        id                      BIGSERIAL PRIMARY KEY,
        ticker                  TEXT NOT NULL,
        signal_date             DATE NOT NULL,
        put_call_ratio          DOUBLE PRECISION,
        max_pain                DOUBLE PRECISION,
        iv_skew                 DOUBLE PRECISION,
        total_oi                BIGINT,
        total_volume            BIGINT,
        near_expiry             DATE,
        spot_price              DOUBLE PRECISION,
        iv_atm                  DOUBLE PRECISION,
        iv_m90_put_v1           DOUBLE PRECISION,
        iv_m110_call_v1         DOUBLE PRECISION,
        wing_iv_metadata        JSONB,
        term_structure_slope    DOUBLE PRECISION,
        oi_concentration        DOUBLE PRECISION,
        created_at              TIMESTAMPTZ DEFAULT NOW(),
        UNIQUE (ticker, signal_date)
    )
    """,
    # The columns of options_append_only_20260930 plus spot_provider (#1299), as the puller writes them.
    """
    CREATE TABLE options_capture_batches (
        capture_batch_id     TEXT PRIMARY KEY,
        ticker               TEXT NOT NULL,
        snap_date            DATE NOT NULL,
        capture_ordinal      BIGINT NOT NULL CHECK (capture_ordinal > 0),
        capture_started_at   TIMESTAMPTZ NOT NULL,
        capture_completed_at TIMESTAMPTZ NOT NULL,
        row_count            INTEGER NOT NULL CHECK (row_count > 0),
        spot_price           DOUBLE PRECISION,
        capture_source       TEXT NOT NULL,
        spot_provider        TEXT,
        UNIQUE (ticker, snap_date, capture_ordinal)
    )
    """,
]


@pytest.fixture
def engine():
    eng = create_engine(_DB_URL, connect_args={"options": f"-csearch_path={_SCHEMA}"})
    lock = eng.connect()
    lock.execute(text("SELECT pg_advisory_lock(:k)"), {"k": _SCHEMA_LOCK_KEY})
    try:
        with eng.begin() as conn:
            conn.execute(text(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE"))
            conn.execute(text(f"CREATE SCHEMA {_SCHEMA}"))
            for statement in _DDL:
                conn.execute(text(statement))
        yield eng
        with eng.begin() as conn:
            conn.execute(text(f"DROP SCHEMA {_SCHEMA} CASCADE"))
    finally:
        lock.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": _SCHEMA_LOCK_KEY})
        lock.close()
        eng.dispose()


def _signal(batch_id: str | None, *, day: date = CHAIN_DAY, spot: float | None = 600.0, ticker: str = "SPY") -> dict:
    from ingestion.options import CALL_WING, PUT_WING

    return {
        "ticker": ticker, "sd": day.isoformat(), "pcr": 1.1, "mp": 598.0, "ivs": 0.05,
        "oi": 1_000_000, "vol": 500_000, "ne": (day + timedelta(days=3)).isoformat(),
        "spot": spot, "iv_atm": 0.16, PUT_WING: 0.2, CALL_WING: 0.14,
        "wing_meta": json.dumps({"source": "schwab", "capture_batch_id": batch_id}), "ts_slope": 0.01, "oi_conc": 0.03,
    }


def _register(conn: Any, source: str, ordinal: int, *, day: date = CHAIN_DAY, ticker: str = "SPY") -> str:
    batch_id = str(uuid4())
    conn.execute(
        text("INSERT INTO options_capture_batches (capture_batch_id, ticker, snap_date, capture_ordinal,"
             " capture_started_at, capture_completed_at, row_count, spot_price, capture_source, spot_provider)"
             " VALUES (:b, :t, :d, :o, clock_timestamp() - interval '3 seconds', clock_timestamp(), 10, 600.0, :s, 'schwab')"),
        {"b": batch_id, "t": ticker, "d": day, "o": ordinal, "s": source})
    return batch_id


def _capture(engine: Any, source: str, ordinal: int, *, writes_row: bool = True, **over: Any) -> str:
    """One capture as the puller publishes it: the batch and the daily row in one transaction."""
    from ingestion.options import _DAILY_SIGNALS_UPSERT_SQL

    with engine.begin() as conn:
        batch_id = _register(conn, source, ordinal, **{k: v for k, v in over.items() if k in ("day", "ticker")})
        if writes_row:
            conn.execute(_DAILY_SIGNALS_UPSERT_SQL, _signal(batch_id, **over))
    return batch_id


def _shown(engine: Any) -> dict[str, Any]:
    return rr.read_snapshot(engine, CHAIN_DAY - timedelta(days=14))[CHAIN_DAY.isoformat()]


def test_a_row_and_the_batch_that_wrote_it_share_one_transaction(engine) -> None:
    early = _capture(engine, "smart_scheduler", 1)
    first = _shown(engine)
    assert [b["capture_batch_id"] for b in first["batches"]] == [early] and first["named_batch"] == early
    closing = _capture(engine, "options_closing", 2)
    second = _shown(engine)
    assert second["xid"] != first["xid"]
    assert [(b["capture_batch_id"], b["capture_source"], b["spot_provider"], b["capture_ordinal"])
            for b in second["batches"]] == [(closing, "options_closing", "schwab", 2)]
    assert second["named_batch"] == closing and second["has_spot"] is True
    assert datetime.fromisoformat(second["batches"][0]["capture_completed_at"]).tzinfo is not None


def test_a_rewrite_that_changes_no_value_is_still_a_new_version(engine) -> None:
    from ingestion.options import _DAILY_SIGNALS_UPSERT_SQL

    batch = _capture(engine, "options_closing", 1)
    first = _shown(engine)
    with engine.begin() as conn:                      # the same values again, from a transaction with no batch
        conn.execute(_DAILY_SIGNALS_UPSERT_SQL, _signal(batch))
    second = _shown(engine)
    assert second["created_at"] == first["created_at"]          # the row's own clock does not see it
    assert second["xid"] != first["xid"] and second["batches"] == []   # the version does, and it has no batch
    assert second["named_batch"] == batch                       # the row still names the old batch: not enough alone


def test_a_spot_update_with_no_batch_leaves_the_row_without_one(engine) -> None:
    _capture(engine, "options_closing", 1)
    with engine.begin() as conn:                      # alerts/hundredx_digest.py updates the spot this way
        conn.execute(text("UPDATE options_daily_signals SET spot_price = 601.5 WHERE ticker = 'SPY' AND signal_date = :d"),
                     {"d": CHAIN_DAY})
    assert _shown(engine)["batches"] == []


def test_a_rolled_back_write_and_an_older_batch_that_keeps_the_row_change_nothing(engine) -> None:
    from ingestion.options import _DAILY_SIGNALS_UPSERT_SQL

    latest = _capture(engine, "options_closing", 2)
    first = _shown(engine)
    conn = engine.connect()
    conn.execute(_DAILY_SIGNALS_UPSERT_SQL, _signal(None, spot=1.0))
    conn.rollback()
    conn.close()
    # An older-started capture that commits later is registered but does not write the row (ingestion/options.py).
    _capture(engine, "smart_scheduler", 1, writes_row=False)
    assert _shown(engine) == first and first["batches"][0]["capture_batch_id"] == latest


def test_another_tickers_batch_in_the_same_transaction_is_not_taken(engine) -> None:
    from ingestion.options import _DAILY_SIGNALS_UPSERT_SQL

    with engine.begin() as conn:
        _register(conn, "smart_scheduler", 1, ticker="QQQ")
        spy = _register(conn, "smart_scheduler", 1)
        conn.execute(_DAILY_SIGNALS_UPSERT_SQL, _signal(spy))
    assert [b["capture_batch_id"] for b in _shown(engine)["batches"]] == [spy]


def test_a_row_without_a_spot_says_so_and_only_spy_is_read(engine) -> None:
    _capture(engine, "smart_scheduler", 1, spot=None)
    _capture(engine, "smart_scheduler", 1, ticker="QQQ")
    _capture(engine, "smart_scheduler", 1, day=CHAIN_DAY - timedelta(days=30))
    shown = rr.read_snapshot(engine, CHAIN_DAY - timedelta(days=14))
    assert list(shown) == [CHAIN_DAY.isoformat()] and shown[CHAIN_DAY.isoformat()]["has_spot"] is False


@pytest.mark.parametrize("spot, usable", [(600.0, True), (0.0, False), (-1.0, False), (None, False)])
def test_has_spot_means_a_spot_the_pinned_engine_would_take(engine, spot, usable) -> None:
    # The pinned _get_spot skips a zero and falls back to another source; the engine rejects one below zero.
    _capture(engine, "options_closing", 1, spot=spot)
    assert _shown(engine)["has_spot"] is usable


def test_the_snapshot_cannot_write(engine) -> None:
    _capture(engine, "options_closing", 1)
    seen: list[str] = []
    real_connect = engine.connect

    class _Spy:
        def __init__(self) -> None:
            self.conn = real_connect()

        def __enter__(self) -> Any:
            return self

        def __exit__(self, *exc: Any) -> None:
            self.conn.close()

        def execute(self, statement: Any, params: Any = None) -> Any:
            result = self.conn.execute(statement, params) if params is not None else self.conn.execute(statement)
            if "options_daily_signals" in str(statement):
                seen.append(self.conn.execute(text("SHOW transaction_read_only")).scalar())
            return result

        def rollback(self) -> None:
            self.conn.rollback()

    class _Engine:
        connect = staticmethod(_Spy)

    rr.read_snapshot(_Engine(), CHAIN_DAY - timedelta(days=14))
    assert seen == ["on"]


def _ny(hour: int, minute: int, second: int = 0) -> datetime:
    return datetime(SESSION.year, SESSION.month, SESSION.day, hour, minute, second, tzinfo=NY).astimezone(timezone.utc)


class _Morning:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, during: Any = None) -> None:
        self.now = _ny(8, 43)
        self.during = during
        self.log = tmp_path / "gex_levels_v1" / "gex_levels_v1.jsonl"
        self.log.parent.mkdir()
        self.log.write_bytes(b"")
        self.receipts = tmp_path / "receipts" / "read_receipts.jsonl"
        monkeypatch.setenv("GRID_GEX_LEVELS_LOG", str(self.log))
        monkeypatch.setenv("GRID_GEX_LEVELS_READ_RECEIPTS", str(self.receipts))
        self.slept = 0

    def clock(self) -> datetime:
        self.now += timedelta(milliseconds=10)
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept += 1
        self.now += timedelta(seconds=seconds)
        if self.slept == 120:                           # 08:45: a write, if any, then the pre-open's record
            if self.during is not None:
                self.during()
            record = {"kind": "preopen", "session_date": SESSION.isoformat(), "run_at": self.now.isoformat(),
                      "chain": {"snap_date": CHAIN_DAY.isoformat(), "created_at": self.now.isoformat()},
                      "code_sha": rr.PINNED_CODE_SHA, "excluded": False, "exclusion_reason": None,
                      "engine": {"available": True, "spot": 601.25, "regime": "LONG_GAMMA"},
                      # the first record of an empty log, as the pinned store writes it
                      "prev_sha256": None, "prereg_sha256": rr.PINNED_PREREG_SHA256}
            with open(self.log, "ab") as stream:
                stream.write((json.dumps(record) + "\n").encode())


def test_a_whole_bracket_links_the_closing_capture_and_reports_near_close(engine, tmp_path, monkeypatch, capsys) -> None:
    _capture(engine, "smart_scheduler", 1)
    closing = _capture(engine, "options_closing", 2)
    morning = _Morning(tmp_path, monkeypatch)
    assert rr.main([], engine=engine, now=morning.clock, sleep=morning.sleep) == 0
    report = json.loads(capsys.readouterr().out.split(" ", 1)[1])
    assert (report["status"], report["input"]) == ("LINKED", "near_close")
    receipt, = rr.read_receipts(morning.receipts)
    assert [b["capture_batch_id"] for b in receipt["batches"]] == [closing]
    assert rr.session_labels(morning.receipts, morning.log) == {SESSION.isoformat(): "near_close"}


def test_a_whole_bracket_with_a_write_at_the_wrong_moment_is_unknown(engine, tmp_path, monkeypatch, capsys) -> None:
    from ingestion.options import _DAILY_SIGNALS_UPSERT_SQL

    closing = _capture(engine, "options_closing", 1)

    def same_values_again() -> None:                    # same spot, same everything; only the version moves
        with engine.begin() as conn:
            conn.execute(_DAILY_SIGNALS_UPSERT_SQL, _signal(closing))

    morning = _Morning(tmp_path, monkeypatch, during=same_values_again)
    assert rr.main([], engine=engine, now=morning.clock, sleep=morning.sleep) == 0
    report = json.loads(capsys.readouterr().out.split(" ", 1)[1])
    assert (report["status"], report["input"]) == ("CHANGED", "unknown")
