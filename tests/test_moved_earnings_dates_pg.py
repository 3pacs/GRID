"""An earnings date the provider has replaced is no longer shown, on PostgreSQL.

2027-01-01: UNH was listed for 2027-01-12 (last seen 12-21) and 2027-01-15 (seen 12-31), and every
reader returned both. Skips without GRID_TEST_DB_URL (the "PostgreSQL tests" workflow sets it and
fails on a skip).
"""

from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from ingestion.altdata import earnings_calendar as cal

pytestmark = pytest.mark.xdist_group("postgres")

OLD, NEW = date(2027, 1, 12), date(2027, 1, 15)
SEEN_OLD = datetime(2026, 12, 21, 6, tzinfo=timezone.utc)
SEEN_NEW = datetime(2026, 12, 31, 6, tzinfo=timezone.utc)


@pytest.fixture
def engine():
    url = os.environ.get("GRID_TEST_DB_URL")
    if not url:
        pytest.skip("GRID_TEST_DB_URL is required for disposable PostgreSQL proof")
    parsed = make_url(url)
    if parsed.host not in {"localhost", "127.0.0.1"} or "test" not in (parsed.database or ""):
        pytest.fail("needs a local disposable test database")
    schema = "moved_" + uuid4().hex[:12]
    admin = create_engine(url)
    with admin.begin() as conn:
        conn.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
    eng = create_engine(url, connect_args={"options": f"-csearch_path={schema} -ctimezone=UTC"})
    puller = cal.EarningsCalendarPuller.__new__(cal.EarningsCalendarPuller)
    puller.engine = eng
    puller._ensure_earnings_table()
    yield eng
    eng.dispose()
    with admin.begin() as conn:
        conn.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
    admin.dispose()


def _add(engine, day, seen, **values):
    row = {"t": "UNH", "day": day, "seen": seen, "est": 4.0, "act": None, "rev": None, "rev_act": None,
           "reported": False, "payload": '{"eps_estimate": 4.0}', **values}
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO earnings_calendar (ticker, earnings_date, eps_estimate, eps_actual, revenue_estimate, "
            "revenue_actual, reported, raw_payload, pull_timestamp) "
            "VALUES (:t, :day, :est, :act, :rev, :rev_act, :reported, CAST(:payload AS JSONB), :seen)"), row)


def _shown(engine):
    from intelligence.catalyst_aggregator import _read_earnings_events

    events = _read_earnings_events(engine, start=date(2026, 1, 1), end=date(2027, 12, 31))
    return sorted(e.event_date for e in events)


COPY = {"est": None, "payload": None, "reported": True}


@pytest.mark.parametrize("old, new, shown", [
    ({}, {}, [NEW]),                                                       # the date moved later
    ({"day": NEW}, {"day": OLD}, [OLD]),                                   # or earlier
    ({"est": None, "rev": 1e9, "payload": None}, {}, [NEW]),               # known from a revenue estimate only
    ({"est": None, "payload": None}, {}, [NEW]),                           # or with no figure at all
    ({"reported": None}, {}, [NEW]),
    ({}, {"reported": True, "act": 4.2}, [NEW]),                           # reported on the new day
    ({"day": NEW - timedelta(days=21)}, {}, [NEW]),
    ({"day": NEW - timedelta(days=22)}, {}, [NEW - timedelta(days=22), NEW]),   # too far apart to be the same report
    ({"day": NEW + timedelta(days=22)}, {}, [NEW, NEW + timedelta(days=22)]),
    ({}, {"seen": SEEN_OLD + timedelta(hours=2)}, [OLD, NEW]),             # one pull listed both
    ({"reported": True, "act": 4.2}, {}, [OLD, NEW]),                      # a report never disappears
    ({"act": 4.2}, {}, [OLD, NEW]),
    ({"reported": True}, {}, [OLD, NEW]),
    ({"rev_act": 1e9}, {}, [OLD, NEW]),
    ({}, {"t": "CVS"}, [OLD, NEW]),                                        # another company's date
    ({}, COPY, [OLD]),                                                     # a fiscal-period copy replaces nothing
])
def test_a_replaced_date_is_not_shown(engine, old, new, shown):
    _add(engine, **{"day": OLD, "seen": SEEN_OLD, **old})
    _add(engine, **{"day": NEW, "seen": SEEN_NEW, **new})
    assert _shown(engine) == shown


def test_a_date_the_provider_goes_back_to_is_shown_again(engine):
    _add(engine, OLD, SEEN_OLD)
    _add(engine, NEW, SEEN_NEW)
    with engine.begin() as conn:
        conn.execute(text("UPDATE earnings_calendar SET pull_timestamp = :seen WHERE earnings_date = :day"),
                     {"seen": SEEN_NEW + timedelta(days=1), "day": OLD})
    assert _shown(engine) == [OLD]


def test_every_upcoming_reader_shows_only_the_current_date(engine, monkeypatch):
    from intelligence import earnings_intel as ei
    from intelligence.adapters.earnings_adapter import EarningsAdapter
    from intelligence.catalyst_aggregator import proximity_score

    now = datetime.now(timezone.utc)
    old, new = now.date() + timedelta(days=2), now.date() + timedelta(days=6)
    _add(engine, old, now - timedelta(days=9))
    _add(engine, new, now - timedelta(hours=1))

    assert [r["earnings_date"] for r in cal.get_upcoming_earnings(engine)] == [new.isoformat()]
    assert [r["earnings_date"] for r in cal.get_earnings_history(engine, "UNH")] == [new.isoformat()]
    monkeypatch.setattr(ei, "_ensure_tables", lambda engine: None)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE IF NOT EXISTS earnings_predictions (id TEXT, ticker TEXT, earnings_date DATE, "
                          "predicted_direction TEXT, predicted_move_pct REAL, confidence REAL, verdict TEXT)"))
    assert [r["earnings_date"] for r in ei.get_earnings_calendar(engine)] == [new.isoformat()]
    upcoming = [s for s in EarningsAdapter()._build_signals(engine, now) if "upcoming" in s.provenance]
    assert [s.metadata["report_date"] for s in upcoming] == [new.isoformat()]

    with_old = proximity_score(engine, "UNH")
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM earnings_calendar WHERE earnings_date = :d"), {"d": old})
    assert proximity_score(engine, "UNH") == with_old               # the old date adds nothing


def test_the_stored_row_stays(engine):
    _add(engine, OLD, SEEN_OLD)
    _add(engine, NEW, SEEN_NEW)
    _shown(engine)
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM earnings_calendar")).scalar() == 2
