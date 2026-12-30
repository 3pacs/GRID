"""The card's day-0 move on real PostgreSQL (GRID #1131, slice 2): bars stored as ``grid_d1_writer`` by the store's
own write path, receipted, then read back through the qualified reader **at the event's deadline D**.

The schema is the migration's own, built by the ``db`` fixture of ``tests/test_d1_visibility_receipts_pg.py`` in a
throwaway schema of ``GRID_TEST_DB_URL``. Without a test database the tests skip, unless
``REQUIRE_D1_RECEIPTS_PG=1`` (CI), which makes a skip a failure.

Two cases: an event whose D is far ahead (2036), so bars stored now are visible by D and the move reproduces; and an
event whose D has passed (2026-12-09), so bars stored now were not there at D and read as late.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy.engine import Engine

from analysis import d1_event_envelopes as DE
from analysis import d1_research_cards as RC
from analysis import d1_visibility as V
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR
from tests.test_d1_event_envelopes import ACC1, ENDED, decide_run, decision, read, row
from tests.test_d1_visibility_receipts_pg import db  # noqa: F401 - the migration-built schema fixture

pytestmark = pytest.mark.xdist_group("postgres")

PERMA = "US000000000777"


@pytest.fixture()
def writer(db: Engine) -> Engine:  # noqa: F811
    from tests.d1_forward_support import writer_engine_for

    eng = writer_engine_for(db)
    yield eng
    eng.dispose()


def _bar(day: date, close: str, retrieved: datetime) -> dict:
    return {"perma_ticker": PERMA, "request_ticker": "XMPL", "session_date": day, "open": None,
            "close": Decimal(close), "volume": Decimal(1000), "div_cash": Decimal(0), "split_factor": Decimal(1),
            "response_sha256": "d" * 64, "retrieved_at": retrieved}


def _store_bars(writer: Engine, bars: dict[date, str]) -> None:
    retrieved = ST.db_now(writer) - timedelta(seconds=1)
    stored = ST.store_rows(writer, PC.STORE, [_bar(d, c, retrieved) for d, c in bars.items()],
                           producer_version=PC.PRODUCER_VERSION, run_id="test")
    ST.receipt_keys(writer, PC.STORE, [s.key for s in stored], producer_version=PC.PRODUCER_VERSION,
                    run_id="test-receipt")


def _history(tmp_path: Path, accepted: datetime, day0: str, at: datetime):
    r = row(ACC1, retrieved=accepted + timedelta(minutes=3))
    r["acceptance_utc"] = accepted
    r["row_sha256"] = V.row_sha256("d1_edgar_filings", r)
    decide_run(tmp_path, "r1", [decision(ACC1, PERMA, day0=day0)])
    links, problems = DE.decision_links(tmp_path, at, [UR.PRODUCER_VERSION])
    assert problems == []
    return DE.history_from_read(read([r]), at, links=links[ACC1], listing=DE.LISTED_RECEIPT)


def test_bars_visible_by_d_reproduce_the_move_with_their_stored_hashes(writer: Engine, tmp_path: Path) -> None:
    accepted = datetime(2036, 6, 10, 15, 0, tzinfo=UTC)  # Tuesday, during the session: day 0 is that day
    day0, d, sessions = RC.move_plan(accepted)
    assert (day0, sessions) == (date(2036, 6, 10), [date(2036, 6, 9), date(2036, 6, 10)])
    _store_bars(writer, {date(2036, 6, 9): "40.00", date(2036, 6, 10): "42.00"})
    h = _history(tmp_path, accepted, "2036-06-10", d)
    moves = RC.read_moves(writer, [h], d, [PC.PRODUCER_VERSION])
    m = moves[h.event_id]
    assert m["state"] == RC.READ and Decimal(m["value"]) == Decimal("0.05") and m["read_at"] == d
    back = RD.read_bars(writer, [PERMA], sessions[0], sessions[-1], sessions, d, [PC.PRODUCER_VERSION])[PERMA]
    assert [b["content_sha256"] for b in m["bars"]] == [back[s].one["row_sha256"] for s in sessions]
    rec = RC.card_of(h, d, m)
    assert rec["kind"] == RC.CARD and rec["body"]["already_moved"]["value"] == m["value"]


def test_bars_stored_after_d_read_as_late_and_the_card_abstains(writer: Engine, tmp_path: Path) -> None:
    accepted = datetime(2026, 12, 9, 15, 0, tzinfo=UTC)  # Wednesday: day 0 that day, D at 01:00Z on 12-10
    day0, d, sessions = RC.move_plan(accepted)
    _store_bars(writer, {date(2026, 12, 8): "40.00", date(2026, 12, 9): "42.00"})  # stored now, after D
    at = ENDED + timedelta(minutes=1)
    h = _history(tmp_path, accepted, day0.isoformat(), at)
    m = RC.read_moves(writer, [h], at, [PC.PRODUCER_VERSION])[h.event_id]
    assert m["read_at"] == d < at and m["state"] == "BAR_LATE" and m["reproduced"] is False
    assert [b["status"] for b in m["bars"]] == [V.NOT_VISIBLE, V.NOT_VISIBLE]
    later = RD.read_bars(writer, [PERMA], sessions[0], sessions[-1], sessions, ST.db_now(writer),
                         [PC.PRODUCER_VERSION])[PERMA]
    assert all(later[s].one is not None for s in sessions)  # the same bars read now are visible: D is what counts
    rec = RC.card_of(h, at, m)
    assert rec["kind"] == RC.ABSTENTION and rec["body"]["abstention"]["reasons"][0]["reason"] == RC.MOVE_NOT_REPRODUCED


def test_bars_stored_after_d_but_before_the_cutoff_still_read_as_late(writer: Engine, tmp_path: Path) -> None:
    # note 1 on #1749: the cutoff is after the bars were stored, so only a read at D finds them late
    accepted = datetime(2026, 12, 9, 15, 0, tzinfo=UTC)
    day0, d, sessions = RC.move_plan(accepted)
    _store_bars(writer, {date(2026, 12, 8): "40.00", date(2026, 12, 9): "42.00"})
    at = ST.db_now(writer) + timedelta(minutes=1)  # after the bars' receipts
    at_cutoff = RD.read_bars(writer, [PERMA], sessions[0], sessions[-1], sessions, at, [PC.PRODUCER_VERSION])[PERMA]
    assert all(at_cutoff[s].one is not None for s in sessions)  # visible at the cutoff ...
    h = _history(tmp_path, accepted, day0.isoformat(), at)
    m = RC.read_moves(writer, [h], at, [PC.PRODUCER_VERSION])[h.event_id]
    assert m["read_at"] == d and m["state"] == "BAR_LATE" and m["reproduced"] is False  # ... but late at D
    assert RC.card_of(h, at, m)["kind"] == RC.ABSTENTION
