"""Readers that price a close: the price is the session's own, or nothing.

Eight readers had the defect below. Seven are changed and held to the rule
here. The eighth, ``intelligence/thesis_tracker.py::_get_spy_price_near``, is
not: its file is hash-frozen (``.github/workflows/oct25-native-compatibility.yml``)
and its scoring is held by ``THESIS_SCORING_HELD``. Section 4 records that it
still behaves the old way.

The defect (found 2026-12-09, measured read-only on griddb the same day): each
of these readers asked ``options_daily_signals`` for the newest row dated on
or before the day it was pricing and never checked that the row was that
day's. A ticker whose day the reader cannot see (``store.options_provenance``
hides a Schwab day from every reader that is not an admin request or the
Oracle) was therefore priced at an earlier day's intraday spot, ahead of any
real close. Of 42,761 CORRECT/WRONG verdicts the trust scorer stored from
2026-11-23, 26,344 were priced that way on the evaluation leg.

The rule pinned here (``evaluation.prices``, "One session's close"): a date
names one NYSE session; its price is its completed close when one is on
record, else the ``options_daily_signals`` row dated that same session, else
unavailable. For each reader: a hidden day does not fall back to an earlier
day; a same-day row is used (and labelled where the reader has a label); no
row gives the reader's own "unavailable". The controls run the statements the
readers used before, on the same data, and show the earlier day answering.

SQLite stands in for PostgreSQL: every statement the readers send here is
plain SQL, the provenance filter included. It proves the rule, not the plans.
"""

from __future__ import annotations

import ast
import json
import re
import sqlite3
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from evaluation import prices
from evaluation.prices import COMPLETED_CLOSE, DAILY_SIGNAL_SPOT
from ingestion.market_calendar import is_market_open
from intelligence import earnings_intel, event_sequence, forensics, pattern_engine, thesis_tracker, trust_scorer
from store.options_provenance import VISIBLE_DAILY_SIGNALS, visible_sql
from trading import options_tracker

ROOT = Path(__file__).resolve().parents[1]
UTC = timezone.utc
NY = ZoneInfo("America/New_York")

sqlite3.register_adapter(date, date.isoformat)
sqlite3.register_adapter(datetime, lambda d: d.isoformat(sep=" "))
sqlite3.register_converter("DATE", lambda raw: date.fromisoformat(raw.decode()[:10]))
sqlite3.register_converter("TIMESTAMPTZ", lambda raw: datetime.fromisoformat(raw.decode()))

# 2026-11-19 Thu .. 11-25 Wed are sessions; 11-26 is Thanksgiving; 11-27 Fri
# is a (half-day) session; 11-28 is a Saturday.
THU, FRI, MON, TUE, WED = (date(2026, 11, 19), date(2026, 11, 20), date(2026, 11, 23),
                           date(2026, 11, 24), date(2026, 11, 25))
THANKSGIVING, BLACK_FRIDAY, SATURDAY = date(2026, 11, 26), date(2026, 11, 27), date(2026, 11, 28)
LATER = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)

SCHEMA = (
    """CREATE TABLE options_capture_batches (
        capture_batch_id TEXT PRIMARY KEY, ticker TEXT, snap_date DATE, capture_ordinal INTEGER,
        spot_provider TEXT, clock_metadata TEXT)""",
    """CREATE TABLE options_daily_signals (
        ticker TEXT, signal_date DATE, spot_price REAL, wing_iv_metadata TEXT)""",
    "CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT)",
    """CREATE TABLE raw_series (
        id INTEGER PRIMARY KEY, series_id TEXT, source_id INTEGER, obs_date DATE, value REAL,
        pull_timestamp TIMESTAMPTZ, pull_status TEXT, raw_payload TEXT)""",
    """CREATE TABLE options_recommendations (
        id INTEGER PRIMARY KEY, ticker TEXT, direction TEXT, strike REAL, expiry DATE,
        entry_price REAL, target_price REAL, stop_loss REAL, outcome TEXT, actual_return REAL,
        closed_at TIMESTAMPTZ)""",
    """CREATE TABLE options_digest_calls (
        ticker TEXT, direction TEXT, expiry DATE, strike REAL, ask REAL, emailed_at TIMESTAMPTZ,
        score REAL)""",
)
SOURCES = {"TIINGO": 1, "yfinance": 2}


# ── The data ────────────────────────────────────────────────────────────────

@pytest.fixture
def db():
    engine = create_engine("sqlite://", connect_args={"detect_types": sqlite3.PARSE_DECLTYPES})
    with engine.begin() as conn:
        for ddl in SCHEMA:
            conn.execute(text(ddl))
        for name, source_id in SOURCES.items():
            conn.execute(text("INSERT INTO source_catalog (id, name) VALUES (:i, :n)"), {"i": source_id, "n": name})
    yield engine
    engine.dispose()


def signal(engine: Any, ticker: str, day: date, spot: float, *, schwab: bool = False) -> None:
    """One options_daily_signals row; ``schwab`` also registers the Schwab batch that hides the day."""
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO options_daily_signals (ticker, signal_date, spot_price, wing_iv_metadata) "
            "VALUES (:t, :d, :s, :w)"),
            {"t": ticker, "d": day, "s": spot, "w": json.dumps({"source": "schwab" if schwab else "cboe"})})
        conn.execute(text(
            "INSERT INTO options_capture_batches (capture_batch_id, ticker, snap_date, capture_ordinal, "
            "spot_provider, clock_metadata) VALUES (:id, :t, :d, 1, :p, :m)"),
            {"id": f"{ticker}-{day}-{'schwab' if schwab else 'cboe'}", "t": ticker, "d": day,
             "p": "schwab" if schwab else "cboe", "m": json.dumps({"provider": "schwab"}) if schwab else None})


def after_close(day: date, hour: int = 18) -> datetime:
    """An instant on ``day``'s evening in New York, as UTC."""
    return datetime.combine(day, time(hour, 30), NY).astimezone(UTC)


def close(engine: Any, ticker: str, day: date, value: float, *, source: str = "TIINGO",
          pulled: datetime | None = None) -> None:
    """One ``YF:{ticker}:close`` vintage, pulled after the session closed unless ``pulled`` says otherwise."""
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, pull_status) "
            "VALUES (:sid, :src, :d, :v, :p, 'SUCCESS')"),
            {"sid": f"YF:{ticker}:close", "src": SOURCES[source], "d": day, "v": value,
             "p": pulled or after_close(day)})


@pytest.fixture
def hidden(db):
    """SPY as on griddb: Thursday is the newest day a reader can see; Monday and Tuesday are Schwab days."""
    signal(db, "SPY", THU, 590.0)
    signal(db, "SPY", MON, 601.0, schwab=True)
    signal(db, "SPY", TUE, 605.0, schwab=True)
    return db


@pytest.fixture
def no_network(monkeypatch):
    """The live yfinance legs answer nothing and record what they were asked for."""
    asked: list[tuple[str, date]] = []

    def fake(ticker: str, day: date) -> None:
        asked.append((ticker, day))
        return None

    monkeypatch.setattr(options_tracker, "_fetch_yfinance_price", fake)
    monkeypatch.setattr(trust_scorer, "_fetch_yfinance_price", fake)
    return asked


# ── Controls: the statements the readers used before ────────────────────────

OLD_ON_OR_BEFORE = (
    "SELECT spot_price, signal_date FROM " + VISIBLE_DAILY_SIGNALS + " ods "
    "WHERE ticker = :t AND signal_date <= :d AND spot_price > 0 ORDER BY signal_date DESC LIMIT 1"
)
OLD_SETTLEMENT = (
    "SELECT spot_price, signal_date FROM " + VISIBLE_DAILY_SIGNALS + " ods "
    "WHERE ticker = :t AND signal_date <= :hi AND signal_date >= :lo AND spot_price > 0 "
    "ORDER BY signal_date DESC LIMIT 1"
)
OLD_RANGE = (
    "SELECT signal_date, spot_price FROM " + VISIBLE_DAILY_SIGNALS + " ods "
    "WHERE ticker = :t AND signal_date >= :s AND signal_date <= :e AND spot_price > 0 ORDER BY signal_date"
)


def test_control_the_old_statement_priced_a_hidden_day_at_an_earlier_day(hidden):
    """``_get_price_at_date``, ``_get_price_near_date`` and ``_get_price_near`` ran this; ``_get_spy_price_near`` still does."""
    with hidden.connect() as conn:
        for day in (MON, TUE):
            assert tuple(conn.execute(visible_sql(OLD_ON_OR_BEFORE), {"t": "SPY", "d": day}).fetchone()) == (590.0, THU)


def test_control_the_old_statement_gave_entry_and_exit_the_same_price(hidden):
    """Both legs of a score on hidden days read one row: a return of exactly zero, so WRONG."""
    with hidden.connect() as conn:
        entry = conn.execute(visible_sql(OLD_ON_OR_BEFORE), {"t": "SPY", "d": MON}).fetchone()[0]
        exit_ = conn.execute(visible_sql(OLD_ON_OR_BEFORE), {"t": "SPY", "d": TUE}).fetchone()[0]
    assert entry == exit_ == 590.0


def test_control_the_old_settlement_statement_settled_on_an_earlier_day(hidden):
    """``_settlement_spot`` allowed four days back: Monday's expiry settled on Thursday's spot."""
    with hidden.connect() as conn:
        row = conn.execute(visible_sql(OLD_SETTLEMENT),
                           {"t": "SPY", "hi": MON, "lo": MON - timedelta(days=4)}).fetchone()
    assert tuple(row) == (590.0, THU)


def test_control_the_old_range_statement_stopped_at_the_last_visible_day(hidden):
    """``_get_price_after``, ``_get_price_series`` and ``_get_price_moves``: the series just ended early."""
    signal(hidden, "SPY", date(2026, 11, 18), 580.0)
    with hidden.connect() as conn:
        rows = conn.execute(visible_sql(OLD_RANGE), {"t": "SPY", "s": date(2026, 11, 18), "e": TUE}).fetchall()
    assert [tuple(r) for r in rows] == [(date(2026, 11, 18), 580.0), (THU, 590.0)]
    assert (rows[-1][1] - rows[0][1]) / rows[0][1] == pytest.approx(0.01724, abs=1e-5)  # a "5-day" return


# ── The shared rule (evaluation.prices) ─────────────────────────────────────

def test_a_date_names_the_latest_session_on_or_before_it():
    assert prices.session_on_or_before(MON) == MON
    assert prices.session_on_or_before(SATURDAY) == BLACK_FRIDAY
    assert prices.session_on_or_before(THANKSGIVING) == WED
    assert prices.session_on_or_before(date(2026, 11, 22)) == FRI              # Sunday
    assert prices.session_on_or_before(SATURDAY, max_gap_days=0) is None       # never further than the bound


def test_a_session_closes_at_five_new_york_time():
    assert not prices.session_has_closed(MON, datetime(2026, 11, 23, 21, 59, tzinfo=UTC))
    assert prices.session_has_closed(MON, datetime(2026, 11, 23, 22, 0, tzinfo=UTC))
    assert not prices.session_has_closed(SATURDAY, LATER)                      # not a session at all


def test_an_open_session_names_the_closed_one_before_it():
    mid_session = datetime(2026, 11, 24, 16, 0, tzinfo=UTC)
    assert prices.closed_session_on_or_before(TUE, mid_session) == MON
    assert prices.closed_session_on_or_before(TUE, LATER) == TUE
    assert prices.closed_session_on_or_before(MON, datetime(2026, 11, 23, 16, 0, tzinfo=UTC)) == FRI
    assert prices.closed_session_on_or_before(date(2027, 6, 1), LATER) is None  # nothing closed within the bound


def test_session_closes_needs_a_tiingo_close_pulled_after_the_session(db):
    close(db, "AAA", MON, 100.0)                                               # TIINGO, 18:30 New York
    close(db, "AAA", TUE, 101.0, source="yfinance")                            # Yahoo alone: basis unknown
    close(db, "AAA", WED, 102.0, pulled=datetime(2026, 11, 25, 18, 0, tzinfo=UTC))  # 13:00 New York: mid-session
    with db.connect() as conn:
        assert prices.session_closes(conn, "AAA", start=THU, end=WED, as_of_ts=LATER) == {MON: 100.0}
        assert prices.session_close(conn, "AAA", MON, as_of_ts=LATER) == 100.0
        assert prices.session_close(conn, "AAA", TUE, as_of_ts=LATER) is None


def test_session_closes_refuses_a_label_whose_vintages_disagree(db):
    close(db, "AAA", MON, 100.0)
    close(db, "AAA", MON, 100.01, source="yfinance")                           # float noise: agrees
    close(db, "AAA", TUE, 1208.88)
    close(db, "AAA", TUE, 120.888, source="yfinance")                          # divided by a later split
    close(db, "AAA", WED, 50.0)
    close(db, "AAA", WED, 55.0, pulled=after_close(WED, 20))                   # two TIINGO vintages disagree
    with db.connect() as conn:
        assert prices.session_closes(conn, "AAA", start=MON, end=WED, as_of_ts=LATER) == {MON: 100.0}


def test_session_closes_sees_nothing_pulled_after_the_instant_asked(db):
    close(db, "AAA", MON, 100.0, pulled=after_close(TUE))
    with db.connect() as conn:
        assert prices.session_close(conn, "AAA", MON, as_of_ts=after_close(MON, 23)) is None
        assert prices.session_close(conn, "AAA", MON, as_of_ts=LATER) == 100.0


# ── 1. trading/options_tracker.py::_get_price_at_date ───────────────────────

def test_recommendation_price_hidden_day_does_not_fall_back(hidden, no_network):
    assert options_tracker._get_price_at_date(hidden, "SPY", MON) is None
    assert no_network == [("SPY", MON)]                                        # the last leg is asked for Monday only


def test_recommendation_price_uses_the_real_close(hidden, no_network):
    close(hidden, "SPY", MON, 600.25)
    assert options_tracker._get_price_at_date(hidden, "SPY", MON) == 600.25
    signal(hidden, "SPY", WED, 610.0)                                          # a day the reader can see
    close(hidden, "SPY", WED, 611.5)
    assert options_tracker._get_price_at_date(hidden, "SPY", WED) == 611.5     # the close, not the capture
    assert no_network == []


def test_recommendation_price_uses_the_days_own_capture(hidden, no_network):
    signal(hidden, "SPY", WED, 610.0)
    assert options_tracker._get_price_at_date(hidden, "SPY", WED) == 610.0


def test_recommendation_price_no_row_is_unavailable(db, no_network):
    assert options_tracker._get_price_at_date(db, "SPY", MON) is None


def test_recommendation_price_own_raw_row_only(db, no_network):
    close(db, "ZZZ", FRI, 10.0, source="yfinance")                             # Friday's Yahoo row
    assert options_tracker._get_price_at_date(db, "ZZZ", MON) is None          # does not answer for Monday
    assert options_tracker._get_price_at_date(db, "ZZZ", FRI) == 10.0


def test_recommendation_price_holiday_expiry_settles_on_the_session_before(db, no_network):
    close(db, "SPY", WED, 611.5)
    assert options_tracker._get_price_at_date(db, "SPY", THANKSGIVING) == 611.5


def test_recommendation_price_open_session_has_no_close(db, no_network):
    ahead = datetime.now(UTC).date() + timedelta(days=7)                       # its session cannot have closed
    signal(db, "SPY", prices.session_on_or_before(ahead), 999.0)
    assert options_tracker._get_price_at_date(db, "SPY", ahead) is None
    assert no_network == []                                                    # not even asked


def test_live_fetch_returns_the_days_own_bar_only(monkeypatch):
    frame = pd.DataFrame({"Close": [180.0, 190.0]}, index=pd.to_datetime(["2026-03-10", "2026-03-12"]))
    monkeypatch.setattr("yfinance.download", lambda *a, **k: frame)
    assert options_tracker._fetch_yfinance_price("AAPL", date(2026, 3, 11)) is None   # neither neighbour
    assert options_tracker._fetch_yfinance_price("AAPL", date(2026, 3, 12)) == 190.0


def test_expired_recommendation_waits_for_its_own_day(hidden, no_network):
    """Before: scored on Thursday's 590 (a 595 call expires worthless). Now: unscored until Monday has a price."""
    with hidden.begin() as conn:
        conn.execute(text(
            "INSERT INTO options_recommendations (id, ticker, direction, strike, expiry, entry_price) "
            "VALUES (1, 'SPY', 'CALL', 595, :e, 2.0)"), {"e": MON})
    assert options_tracker.score_expired_recommendations(hidden)["scored"] == 0
    with hidden.connect() as conn:
        assert conn.execute(text("SELECT outcome FROM options_recommendations WHERE id = 1")).scalar() is None

    close(hidden, "SPY", MON, 600.0)
    summary = options_tracker.score_expired_recommendations(hidden)
    assert (summary["scored"], summary["wins"]) == (1, 1)
    with hidden.connect() as conn:
        outcome, ret = conn.execute(text(
            "SELECT outcome, actual_return FROM options_recommendations WHERE id = 1")).fetchone()
    assert outcome == "WIN" and ret == pytest.approx(1.5)                      # (600 - 595 - 2) / 2


# ── 2. trading/options_tracker.py::_settlement_spot ─────────────────────────

AS_OF = date(2026, 12, 1)


def test_settlement_hidden_day_does_not_fall_back(hidden):
    assert options_tracker._settlement_spot(hidden, "SPY", MON, AS_OF) is None


def test_settlement_uses_the_real_close_and_says_so(hidden):
    close(hidden, "SPY", MON, 600.25)
    assert options_tracker._settlement_spot(hidden, "SPY", MON, AS_OF) == (600.25, MON, COMPLETED_CLOSE)


def test_settlement_uses_the_days_own_capture_and_says_so(hidden):
    signal(hidden, "SPY", WED, 610.0)
    assert options_tracker._settlement_spot(hidden, "SPY", WED, AS_OF) == (610.0, WED, DAILY_SIGNAL_SPOT)


def test_settlement_no_row_is_none(db):
    assert options_tracker._settlement_spot(db, "SPY", MON, AS_OF) is None


def test_settlement_reads_nothing_pulled_after_as_of(hidden):
    close(hidden, "SPY", MON, 600.25, pulled=datetime(2026, 12, 5, 12, 0, tzinfo=UTC))
    assert options_tracker._settlement_spot(hidden, "SPY", MON, AS_OF) is None
    assert options_tracker._settlement_spot(hidden, "SPY", MON, date(2026, 12, 6)) == (600.25, MON, COMPLETED_CLOSE)


def test_settlement_never_reads_a_session_after_as_of(db):
    close(db, "SPY", TUE, 605.0)
    assert options_tracker._settlement_spot(db, "SPY", TUE, MON) is None


def test_track_record_reports_a_hidden_expiry_unpriced_then_settled(hidden):
    with hidden.begin() as conn:
        conn.execute(text(
            "INSERT INTO options_digest_calls (ticker, direction, expiry, strike, ask, emailed_at, score) "
            "VALUES ('SPY', 'CALL', :e, 595, 2.0, :at, 6.0)"),
            {"e": MON, "at": datetime(2026, 11, 18, 15, 0, tzinfo=UTC)})

    call = options_tracker.load_digest_track_record(hidden, as_of=AS_OF)["calls"][0]
    assert (call["status"], call["return"], call["priced_on"], call["priced_basis"]) == ("UNPRICED", None, None, None)

    close(hidden, "SPY", MON, 600.0)
    call = options_tracker.load_digest_track_record(hidden, as_of=AS_OF)["calls"][0]
    assert (call["status"], call["priced_on"], call["priced_basis"]) == ("SETTLED", MON, COMPLETED_CLOSE)
    assert call["return"] == pytest.approx(1.5)                                # (600 - 595) / 2 - 1


# ── 3. intelligence/trust_scorer.py::_get_price_near_date ───────────────────

def test_trust_price_hidden_day_does_not_fall_back(hidden, no_network):
    assert trust_scorer._get_price_near_date(hidden, "SPY", MON, as_of=LATER) is None
    assert no_network == [("SPY", MON)]


def test_trust_price_entry_and_exit_get_their_own_closes(hidden, no_network):
    close(hidden, "SPY", MON, 600.0)
    close(hidden, "SPY", TUE, 606.0)
    assert trust_scorer._get_price_near_date(hidden, "SPY", MON, as_of=LATER) == 600.0
    assert trust_scorer._get_price_near_date(hidden, "SPY", TUE, as_of=LATER) == 606.0


def test_trust_price_uses_the_days_own_capture(hidden, no_network):
    signal(hidden, "SPY", WED, 610.0)
    assert trust_scorer._get_price_near_date(hidden, "SPY", WED, as_of=LATER) == 610.0


def test_trust_price_no_row_is_unavailable(db, no_network):
    assert trust_scorer._get_price_near_date(db, "SPY", MON, as_of=LATER) is None


def test_trust_price_weekend_names_fridays_session_and_no_older(db, no_network):
    close(db, "SPY", WED, 611.5)
    assert trust_scorer._get_price_near_date(db, "SPY", SATURDAY, as_of=LATER) is None   # Wednesday is not Friday
    close(db, "SPY", BLACK_FRIDAY, 615.0)
    assert trust_scorer._get_price_near_date(db, "SPY", SATURDAY, as_of=LATER) == 615.0


def test_trust_price_open_session_names_the_one_before_and_reads_nothing_later(db, no_network):
    mid_session = datetime(2026, 11, 24, 16, 0, tzinfo=UTC)
    signal(db, "SPY", TUE, 605.0)                                              # today's capture so far
    close(db, "SPY", TUE, 606.0, source="yfinance", pulled=datetime(2026, 11, 24, 15, 0, tzinfo=UTC))
    close(db, "SPY", MON, 600.0)
    assert trust_scorer._get_price_near_date(db, "SPY", TUE, as_of=mid_session) == 600.0
    assert trust_scorer._get_price_near_date(db, "SPY", TUE, as_of=LATER) == 605.0  # closed: its own row


def test_trust_price_sees_nothing_pulled_after_as_of(db, no_network):
    close(db, "SPY", MON, 600.0, pulled=after_close(WED))
    assert trust_scorer._get_price_near_date(db, "SPY", MON, as_of=after_close(TUE)) is None
    assert trust_scorer._get_price_near_date(db, "SPY", MON, as_of=LATER) == 600.0


def test_trust_price_raw_leg_is_bounded_to_the_session(db, no_network):
    close(db, "ZZZ", FRI, 10.0, source="yfinance")
    assert trust_scorer._get_price_near_date(db, "ZZZ", MON, as_of=LATER) is None       # 45 days back before
    close(db, "ZZZ", MON, 11.0, source="yfinance")
    assert trust_scorer._get_price_near_date(db, "ZZZ", MON, as_of=LATER) == 11.0
    close(db, "BTC", SATURDAY, 90000.0, source="yfinance")                     # prints on a non-NYSE day
    assert trust_scorer._get_price_near_date(db, "BTC", SATURDAY, as_of=LATER) == 90000.0


def test_trust_live_fetch_is_bounded_to_the_session():
    frame = pd.DataFrame({"Close": [100.0, 101.5, 110.0]},
                         index=pd.to_datetime(["2026-08-28", "2026-08-31", "2026-09-02"]))
    assert trust_scorer._last_close(frame, date(2026, 9, 1)) == 101.5          # unbounded: the day before
    assert trust_scorer._last_close(frame, date(2026, 9, 1), not_before=date(2026, 9, 1)) is None
    assert trust_scorer._last_close(frame, date(2026, 9, 2), not_before=date(2026, 9, 2)) == 110.0
    undated = pd.DataFrame({"Close": [1.0]}, index=[0])
    assert trust_scorer._last_close(undated, date(2026, 9, 1), not_before=date(2026, 9, 1)) is None


# ── 4. intelligence/thesis_tracker.py::_get_spy_price_near: NOT changed ─────
#
# The file's bytes are pinned by sha256 in both epochs of
# .github/workflows/oct25-native-compatibility.yml, so this reader keeps the
# old statement until that freeze's owner re-pins it. Its one caller,
# score_old_theses, is held by THESIS_SCORING_HELD and returns before any
# read, so nothing is scored through it today. These two are controls, not
# the rule: the first fails on the day the reader is fixed, which is the
# prompt to move it into the sections above.

def test_control_the_frozen_thesis_reader_still_prices_a_hidden_day_at_an_earlier_day(hidden):
    monday_afternoon = datetime(2026, 11, 23, 19, 0, tzinfo=UTC)
    with hidden.connect() as conn:
        assert thesis_tracker._get_spy_price_near(conn, monday_afternoon) == 590.0   # Thursday's spot


def test_thesis_scoring_is_held_so_the_frozen_reader_is_not_reached():
    class _Untouched:
        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"a held scorer must not touch the engine ({name})")

    assert thesis_tracker.THESIS_SCORING_HELD is True
    assert thesis_tracker.score_old_theses(_Untouched())["held"] is True


# ── 5. intelligence/earnings_intel.py::_get_price_near ──────────────────────

def test_earnings_price_hidden_day_does_not_fall_back(hidden):
    with hidden.connect() as conn:
        assert earnings_intel._get_price_near(conn, "SPY", MON) is None


def test_earnings_price_uses_the_real_close_then_the_days_own_capture(hidden):
    close(hidden, "SPY", MON, 600.25)
    signal(hidden, "SPY", WED, 610.0)
    with hidden.connect() as conn:
        assert earnings_intel._get_price_near(conn, "SPY", MON) == 600.25
        assert earnings_intel._get_price_near(conn, "SPY", WED) == 610.0
        assert earnings_intel._get_price_near(conn, "SPY", THANKSGIVING) == 610.0   # the session it names


def test_earnings_price_no_row_is_unavailable(db):
    close(db, "ZZZ", FRI, 10.0, source="yfinance")
    with db.connect() as conn:
        assert earnings_intel._get_price_near(conn, "SPY", MON) is None
        assert earnings_intel._get_price_near(conn, "ZZZ", MON) is None        # Friday's row is not Monday's
        assert earnings_intel._get_price_near(conn, "ZZZ", FRI) == 10.0


# ── 6. intelligence/pattern_engine.py::_get_price_after ─────────────────────

def test_pattern_return_series_that_stops_at_a_hidden_day_is_not_a_return(hidden):
    """Before: (590 - 580) / 580 over two visible days, reported as the 5-day return."""
    signal(hidden, "SPY", date(2026, 11, 18), 580.0)
    start = datetime(2026, 11, 18, 15, 0, tzinfo=UTC)
    assert pattern_engine._get_price_after(hidden, "SPY", start, days=5) is None


def test_pattern_return_runs_on_each_days_own_close(hidden):
    for day, value in ((date(2026, 11, 18), 580.0), (THU, 590.0), (FRI, 592.0), (MON, 600.0), (TUE, 609.0)):
        close(hidden, "SPY", day, value)
    start = datetime(2026, 11, 18, 15, 0, tzinfo=UTC)
    assert pattern_engine._get_price_after(hidden, "SPY", start, days=5) == pytest.approx((609.0 - 580.0) / 580.0)


def test_pattern_return_uses_own_day_captures_where_no_close_is_on_record(db):
    for day, value in ((THU, 590.0), (FRI, 592.0), (MON, 600.0), (TUE, 605.0)):
        signal(db, "SPY", day, value)
    close(db, "SPY", TUE, 606.0)                                               # the close wins on its own day
    assert pattern_engine._get_price_after(db, "SPY", THU, days=5) == pytest.approx((606.0 - 590.0) / 590.0)


def test_pattern_return_no_rows_or_a_late_first_price_is_unavailable(db):
    assert pattern_engine._get_price_after(db, "SPY", THU, days=5) is None
    close(db, "SPY", WED, 611.0)
    close(db, "SPY", BLACK_FRIDAY, 615.0)
    assert pattern_engine._get_price_after(db, "SPY", THU, days=5) is None     # first price six days late


# ── 7 and 8. The two series readers, on sessions relative to today ──────────

def _recent_sessions(count: int) -> list[date]:
    """The latest ``count`` sessions strictly before today (UTC), oldest first: all have closed."""
    out: list[date] = []
    day = datetime.now(UTC).date() - timedelta(days=1)
    while len(out) < count:
        if is_market_open(day):
            out.append(day)
        day -= timedelta(days=1)
    return out[::-1]


def _series(engine: Any, ticker: str = "SPY") -> list[tuple[date, float]]:
    return [(stamp.date(), value) for stamp, value in event_sequence._get_price_series(engine, ticker, days=20)]


def test_event_series_has_no_price_for_a_hidden_day(db):
    s1, s2, s3 = _recent_sessions(3)
    signal(db, "SPY", s1, 590.0)
    signal(db, "SPY", s2, 601.0, schwab=True)
    signal(db, "SPY", s3, 605.0, schwab=True)
    assert _series(db) == [(s1, 590.0)]                                        # absent, never carried forward


def test_event_series_takes_each_days_own_close_then_its_own_capture(db):
    s1, s2, s3 = _recent_sessions(3)
    signal(db, "SPY", s1, 590.0)
    close(db, "SPY", s1, 591.0)                                                # the close wins over the capture
    signal(db, "SPY", s2, 601.0, schwab=True)
    close(db, "SPY", s2, 600.0)                                                # hidden day, real close
    signal(db, "SPY", s3, 605.0)                                               # visible day, no close yet
    assert _series(db) == [(s1, 591.0), (s2, 600.0), (s3, 605.0)]


def test_event_series_no_rows_is_empty_and_raw_rows_are_the_last_resort(db):
    assert _series(db) == []
    s1, s2, _ = _recent_sessions(3)
    close(db, "ZZZ", s1, 10.0, source="yfinance")
    close(db, "ZZZ", s2, 11.0, source="yfinance")
    assert _series(db, "ZZZ") == [(s1, 10.0), (s2, 11.0)]


class _NoResolvedSeries:
    """``_get_price_moves`` asks resolved_series first, with ILIKE (PostgreSQL only): answer it empty."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine

    def connect(self) -> Any:
        outer = self

        class _Ctx:
            def __enter__(self) -> Any:
                self._conn = outer._engine.connect()
                return self

            def __exit__(self, *exc: Any) -> bool:
                self._conn.close()
                return False

            def execute(self, statement: Any, params: Any = None) -> Any:
                if "FROM resolved_series" in str(statement):
                    return self._conn.execute(text("SELECT 1 WHERE 1 = 0"))
                return self._conn.execute(statement, params or {})

        return _Ctx()


def _moves(engine: Any, ticker: str = "SPY") -> list[tuple[str, float, str]]:
    rows = forensics._get_price_moves(_NoResolvedSeries(engine), ticker, days=20)
    return [(r["date"], r["close"], r["basis"]) for r in rows]


def test_forensics_series_has_no_price_for_a_hidden_day(db):
    s1, s2, s3 = _recent_sessions(3)
    signal(db, "SPY", s1, 590.0)
    signal(db, "SPY", s2, 601.0, schwab=True)
    signal(db, "SPY", s3, 605.0, schwab=True)
    assert _moves(db) == [(str(s1), 590.0, DAILY_SIGNAL_SPOT)]


def test_forensics_series_takes_each_days_own_price_and_labels_it(db):
    s1, s2, s3 = _recent_sessions(3)
    signal(db, "SPY", s1, 590.0)
    close(db, "SPY", s1, 591.0)
    signal(db, "SPY", s2, 601.0, schwab=True)
    close(db, "SPY", s2, 600.0)
    signal(db, "SPY", s3, 606.0)
    rows = forensics._get_price_moves(_NoResolvedSeries(db), "spy", days=20)
    assert [(r["date"], r["close"], r["basis"]) for r in rows] == [
        (str(s1), 591.0, COMPLETED_CLOSE), (str(s2), 600.0, COMPLETED_CLOSE), (str(s3), 606.0, DAILY_SIGNAL_SPOT)]
    assert rows[2]["pct_change"] == pytest.approx(0.01) and rows[2]["direction"] == "up"


def test_forensics_series_no_rows_is_empty_and_raw_rows_are_the_last_resort(db):
    assert _moves(db) == []
    s1, _, _ = _recent_sessions(3)
    close(db, "ZZZ", s1, 10.0, source="yfinance")
    assert _moves(db, "ZZZ") == [(str(s1), 10.0, "raw_series")]


# ── The readers keep to the filtered relation, and to one day ───────────────

# (path, function, prices one day?). The seven changed readers.
READERS = (
    ("trading/options_tracker.py", "_get_price_at_date", True),
    ("trading/options_tracker.py", "_settlement_spot", True),
    ("intelligence/trust_scorer.py", "_get_price_near_date", True),
    ("intelligence/earnings_intel.py", "_get_price_near", True),
    ("intelligence/pattern_engine.py", "_get_price_after", False),
    ("intelligence/event_sequence.py", "_get_price_series", False),
    ("intelligence/forensics.py", "_get_price_moves", False),
)
FROZEN_READER = ("intelligence/thesis_tracker.py", "_get_spy_price_near")


def _function_source(path: str, name: str) -> str:
    source = (ROOT / path).read_text()
    found = [node for node in ast.walk(ast.parse(source))
             if isinstance(node, ast.FunctionDef) and node.name == name]
    assert len(found) == 1, (path, name, len(found))
    return ast.get_source_segment(source, found[0]) or ""


@pytest.mark.parametrize(("path", "name"), [r[:2] for r in READERS] + [FROZEN_READER])
def test_reader_reads_only_the_filtered_relation(path: str, name: str):
    """All eight, the frozen one included: the checks tests/test_options_closing_capture.py (#1589) makes."""
    source = _function_source(path, name)
    assert "VISIBLE_DAILY_SIGNALS" in source
    assert re.search(r"(?:FROM|JOIN)\s+options_daily_signals\b", source, re.IGNORECASE) is None
    assert "include_schwab" not in source


@pytest.mark.parametrize(("path", "name", "one_day"), READERS)
def test_changed_reader_asks_for_the_real_close_and_only_its_own_day(path: str, name: str, one_day: bool):
    source = _function_source(path, name)
    assert "session_close" in source                                           # the real close is asked first
    if one_day:
        assert "signal_date = :d" in source and "signal_date <=" not in source
        assert re.search(r"ORDER BY\s+signal_date\s+DESC", source, re.IGNORECASE) is None
