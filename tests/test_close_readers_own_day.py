"""Readers that price a close: the price is the session's own, or nothing.

Eight readers had the defect below. Six are changed and held to the rule
here. ``trading/options_tracker.py::_get_price_at_date`` was settled on main
instead (#1660, #1583): a recommendation settles on the expiry session's
settled close, and that reader is only the labelled fallback after the grace
(``tests/test_options_settle_close_1583.py``); section 1 records that the
fallback still reads the days before. The eighth,
``intelligence/thesis_tracker.py::_get_spy_price_near``, is not changed: its
file is hash-frozen (``.github/workflows/oct25-native-compatibility.yml``)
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
names one session, and a grade, a settlement or a return uses that session's
completed close or nothing. A close that is disputed, or on a share basis
nobody can establish, is refused, and no other price takes its place: not the
newest raw row, not a live fetch, not that day's intraday capture. The
capture appears only in ``forensics.py``, labelled, and only when no close is
on record at all. Prices either side of a split go onto one share basis. A
24/7 pair has its own calendar. The controls run the statements the readers
used before, on the same data, and show the earlier day answering.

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


def split(engine: Any, ticker: str, day: date, ratio: float) -> None:
    """A recorded ``ratio``-for-1 split effective on ``day``."""
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, pull_status) "
            "VALUES (:sid, 1, :d, :v, :p, 'SUCCESS')"),
            {"sid": f"YF:{ticker}:split_factor", "d": day, "v": ratio, "p": after_close(day - timedelta(days=5))})


@pytest.fixture
def hidden(db):
    """SPY as on griddb: Thursday is the newest day a reader can see; Monday and Tuesday are Schwab days."""
    signal(db, "SPY", THU, 590.0)
    signal(db, "SPY", MON, 601.0, schwab=True)
    signal(db, "SPY", TUE, 605.0, schwab=True)
    return db


@pytest.fixture
def no_network(monkeypatch):
    """The live yfinance leg that is left (options_tracker's) answers nothing."""
    asked: list[tuple[str, date]] = []

    def fake(ticker: str, day: date) -> None:
        asked.append((ticker, day))
        return None

    monkeypatch.setattr(options_tracker, "_fetch_yfinance_price", fake)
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
    """``_get_price_near_date`` and ``_get_price_near`` ran this; ``_get_spy_price_near`` still does."""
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
        assert prices.session_close(conn, "AAA", MON, as_of_ts=LATER).value == 100.0
        assert prices.session_close(conn, "AAA", TUE, as_of_ts=LATER).value is None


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
        assert prices.session_close(conn, "AAA", MON, as_of_ts=after_close(MON, 23)).value is None
        assert prices.session_close(conn, "AAA", MON, as_of_ts=LATER).value == 100.0


# ── 1. trading/options_tracker.py::_get_price_at_date ───────────────────────
#
# Not changed here. #1660 (#1583) settles a recommendation on the expiry
# session's settled close (``_settled_close_at_expiry``) and keeps this reader
# as the labelled fallback, used only when no close exists after the grace.
# tests/test_options_settle_close_1583.py covers both. The control below
# records what the fallback still does on a day these readers cannot see.

def test_control_the_labelled_fallback_can_still_take_an_earlier_day(hidden, no_network):
    """Monday is hidden: the fallback answers with Thursday's capture, and says which leg it was."""
    assert options_tracker._get_price_at_date(hidden, "SPY", MON) == (590.0, options_tracker.SETTLE_BASIS_CAPTURE)
    assert no_network == []


# ── 2. trading/options_tracker.py::_settlement_spot ─────────────────────────

AS_OF = date(2026, 12, 1)


def test_settlement_hidden_day_does_not_fall_back(hidden):
    assert options_tracker._settlement_spot(hidden, "SPY", MON, AS_OF) is None


def test_settlement_uses_the_real_close_and_says_so(hidden):
    close(hidden, "SPY", MON, 600.25)
    assert options_tracker._settlement_spot(hidden, "SPY", MON, AS_OF) == (600.25, MON, COMPLETED_CLOSE)


def test_settlement_does_not_settle_on_the_days_own_capture(hidden):
    signal(hidden, "SPY", WED, 610.0)
    assert options_tracker._settlement_spot(hidden, "SPY", WED, AS_OF) is None


def test_settlement_puts_the_close_back_on_the_strikes_shares(db):
    close(db, "SPY", MON, 60.0)
    split(db, "SPY", FRI, 10.0)
    assert options_tracker._settlement_spot(db, "SPY", MON, AS_OF, called_on=THU) == (600.0, MON, COMPLETED_CLOSE)
    assert options_tracker._settlement_spot(db, "SPY", MON, AS_OF, called_on=FRI) == (60.0, MON, COMPLETED_CLOSE)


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

def trust_price(engine: Any, ticker: str, day: date, as_of: datetime = LATER) -> float | None:
    return trust_scorer._get_price_near_date(engine, ticker, day, as_of=as_of)


def test_trust_price_is_the_days_own_close_or_nothing(hidden):
    assert trust_price(hidden, "SPY", MON) is None
    close(hidden, "SPY", MON, 600.0)
    close(hidden, "SPY", TUE, 606.0)
    assert (trust_price(hidden, "SPY", MON), trust_price(hidden, "SPY", TUE)) == (600.0, 606.0)


def test_trust_price_is_not_the_days_own_capture(hidden):
    signal(hidden, "SPY", WED, 610.0)
    assert trust_price(hidden, "SPY", WED) is None


@pytest.mark.parametrize("captures", [
    pytest.param([("TIINGO", 600.0), ("yfinance", 300.0)], id="sources_disagree"),
    pytest.param([("TIINGO", 600.0), ("TIINGO", 300.0)], id="tiingo_disagrees_with_itself"),
    pytest.param([("yfinance", 600.0)], id="yahoo_only"),
    pytest.param([("TIINGO", float("inf"))], id="not_finite"),
    pytest.param([("TIINGO", -5.0)], id="negative"),
])
def test_a_refused_close_is_not_replaced(db, captures):
    """A spot, a raw row and Friday's close are all there: none of them answers."""
    signal(db, "SPY", MON, 601.0)
    close(db, "SPY", FRI, 595.0)
    for source, value in captures:
        close(db, "SPY", MON, value, source=source)
    assert trust_price(db, "SPY", MON) is None
    with db.connect() as conn:
        assert earnings_intel._get_price_near(conn, "SPY", MON) is None
    assert options_tracker._settlement_spot(db, "SPY", MON, AS_OF) is None


def test_trust_price_weekend_names_fridays_session_and_no_older(db):
    close(db, "SPY", WED, 611.5)
    assert trust_price(db, "SPY", SATURDAY) is None                            # Wednesday is not Friday
    close(db, "SPY", BLACK_FRIDAY, 615.0)
    assert trust_price(db, "SPY", SATURDAY) == 615.0


def test_trust_price_half_day_close_counts_once_received_after_the_close(db):
    at = lambda hour: datetime.combine(BLACK_FRIDAY, time(hour, 30), NY).astimezone(UTC)  # noqa: E731
    close(db, "SPY", BLACK_FRIDAY, 614.0, pulled=at(12))                       # before the 13:00 close
    assert trust_price(db, "SPY", BLACK_FRIDAY) is None
    close(db, "SPY", BLACK_FRIDAY, 615.0, pulled=at(17))
    assert trust_price(db, "SPY", BLACK_FRIDAY) == 615.0


def test_trust_price_open_session_names_the_one_before_and_reads_nothing_later(db):
    mid_session = datetime(2026, 11, 24, 16, 0, tzinfo=UTC)
    close(db, "SPY", TUE, 606.0, pulled=datetime(2026, 11, 24, 15, 0, tzinfo=UTC))
    close(db, "SPY", MON, 600.0)
    assert trust_price(db, "SPY", TUE, mid_session) == 600.0
    assert trust_price(db, "SPY", TUE) is None                                 # closed; that capture came before


def test_trust_price_sees_nothing_pulled_after_as_of(db):
    close(db, "SPY", MON, 600.0, pulled=after_close(WED))
    assert trust_price(db, "SPY", MON, after_close(TUE)) is None
    assert trust_price(db, "SPY", MON) == 600.0


def test_a_date_names_the_same_session_whether_or_not_it_has_closed():
    assert prices.session_on_or_before(SATURDAY, ticker="SPY") == BLACK_FRIDAY
    assert prices.session_on_or_before(SATURDAY, ticker="BTC-USD") == SATURDAY


@pytest.mark.parametrize("ticker", ["BTC-USD", "BTC"])
def test_a_24_7_pair_is_priced_on_utc_days(db, ticker):
    midnight = datetime(2026, 11, 29, 0, 0, tzinfo=UTC)
    close(db, "BTC-USD", BLACK_FRIDAY, 90000.0, source="yfinance", pulled=midnight)
    close(db, "BTC-USD", SATURDAY, 91000.0, source="yfinance", pulled=midnight + timedelta(minutes=5))
    close(db, "BTC", SATURDAY, 40.0)                                           # the fund of that name
    assert trust_price(db, ticker, SATURDAY) == 91000.0                        # Saturday is its own session
    assert trust_price(db, ticker, SATURDAY, midnight - timedelta(minutes=1)) is None    # Friday's came later


def test_close_status_names_what_is_on_record(db):
    close(db, "SPY", THU, 590.0)
    close(db, "SPY", FRI, 592.0)
    close(db, "SPY", FRI, 59.2, source="yfinance")
    close(db, "SPY", MON, 600.0, source="yfinance")
    with db.connect() as conn:
        found = {day: prices.session_close(conn, "SPY", day, as_of_ts=LATER) for day in (THU, FRI, MON, TUE)}
    assert {day: (c.status, c.value) for day, c in found.items()} == {
        THU: ("completed", 590.0), FRI: ("conflict", None), MON: ("basis_unknown", None), TUE: ("missing", None)}


# ── 3b. trust_scorer.score_pending_signals: one share basis ─────────────────

def _score(engine: Any, monkeypatch: Any, signal_value: Any) -> tuple[str, float | None]:
    """Score one BUY dated 20 sessions ago and return its stored grade."""
    first, last = _signal_days()
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE signal_sources (id INTEGER PRIMARY KEY, source_type TEXT, source_id TEXT, ticker TEXT, "
            "signal_type TEXT, signal_date DATE, signal_value REAL, outcome TEXT, outcome_return REAL, "
            "scored_at TIMESTAMPTZ)"))
        conn.execute(text("INSERT INTO signal_sources VALUES (1, 'insider', 'x', 'SPY', 'BUY', :d, :v, "
                          "'PENDING', NULL, NULL)"), {"d": first, "v": signal_value})
    monkeypatch.setattr(trust_scorer, "_ensure_tables", lambda _engine: None)
    trust_scorer.score_pending_signals(engine)
    with engine.connect() as conn:
        return tuple(conn.execute(text("SELECT outcome, outcome_return FROM signal_sources")).one())


def _signal_days() -> tuple[date, date]:
    """A session, 14 days later (the insider window) also a session, both long closed."""
    day = datetime.now(UTC).date() - timedelta(days=20)
    while not (is_market_open(day) and is_market_open(day + timedelta(days=14))):
        day -= timedelta(days=1)
    return day, day + timedelta(days=14)


def test_a_split_between_the_two_closes_is_no_move(db, monkeypatch):
    first, last = _signal_days()
    close(db, "SPY", first, 1000.0)
    close(db, "SPY", last, 105.0)
    split(db, "SPY", last, 10.0)                                               # effective on the last day itself
    assert _score(db, monkeypatch, None) == ("CORRECT", 5.0)                   # as traded: -89.5%, WRONG


def test_a_price_from_the_signal_is_not_graded_across_a_split(db, monkeypatch):
    first, last = _signal_days()
    close(db, "SPY", last, 105.0)
    split(db, "SPY", first + timedelta(days=1), 10.0)
    assert _score(db, monkeypatch, 1000.0) == ("PENDING", None)


@pytest.mark.parametrize("own", [float("inf"), None])
def test_an_unusable_entry_is_left_pending(db, monkeypatch, own):
    close(db, "SPY", _signal_days()[1], 105.0)
    assert _score(db, monkeypatch, own) == ("PENDING", None)


def _score_at(engine: Any, monkeypatch: Any, now: datetime) -> tuple[str, float | None]:
    """Run the scorer as of ``now`` over the one stored signal and return its grade."""
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now

    monkeypatch.setattr(trust_scorer, "datetime", Clock)
    monkeypatch.setattr(trust_scorer, "_ensure_tables", lambda _engine: None)
    trust_scorer.score_pending_signals(engine)
    with engine.connect() as conn:
        return tuple(conn.execute(text("SELECT outcome, outcome_return FROM signal_sources")).one())


def _pending(engine: Any, source_type: str, ticker: str, day: date) -> None:
    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE signal_sources (id INTEGER PRIMARY KEY, source_type TEXT, source_id TEXT, ticker TEXT, "
            "signal_type TEXT, signal_date DATE, signal_value REAL, outcome TEXT, outcome_return REAL, "
            "scored_at TIMESTAMPTZ)"))
        conn.execute(text("INSERT INTO signal_sources VALUES (1, :s, 'x', :t, 'BUY', :d, NULL, 'PENDING', NULL, NULL)"),
                     {"s": source_type, "t": ticker, "d": day})


def test_a_window_ending_today_waits_for_todays_own_close(db, monkeypatch):
    """Monday 10:00 New York: Friday's close is there, but the window ends on Monday."""
    start = date(2026, 11, 16)                                                 # a Monday; 7 days on is MON
    _pending(db, "scanner", "SPY", start)
    close(db, "SPY", start, 580.0)
    close(db, "SPY", FRI, 575.0)                                               # would be a final WRONG
    ten = datetime.combine(MON, time(10, 0), NY).astimezone(UTC)
    assert _score_at(db, monkeypatch, ten) == ("PENDING", None)
    assert _score_at(db, monkeypatch, after_close(MON)) == ("PENDING", None)   # closed, its close not received
    close(db, "SPY", MON, 609.0, pulled=after_close(MON, 20))
    assert _score_at(db, monkeypatch, after_close(MON)) == ("PENDING", None)
    assert _score_at(db, monkeypatch, after_close(MON, 21)) == ("CORRECT", 5.0)


def test_a_window_ending_on_a_weekend_ends_on_fridays_close(db, monkeypatch):
    _pending(db, "scanner", "SPY", date(2026, 11, 14))                         # a Saturday; 7 days on is another
    close(db, "SPY", date(2026, 11, 13), 580.0)
    close(db, "SPY", FRI, 609.0)
    assert _score_at(db, monkeypatch, datetime(2026, 11, 21, 15, 0, tzinfo=UTC)) == ("CORRECT", 5.0)


def test_a_24_7_window_waits_for_its_utc_day_to_end(db, monkeypatch):
    start, end = date(2026, 11, 21), SATURDAY
    midnight = datetime(2026, 11, 29, 0, 0, tzinfo=UTC)
    _pending(db, "scanner", "BTC-USD", start)
    for day, value, pulled in ((start, 100.0, midnight - timedelta(days=6)),
                               (BLACK_FRIDAY, 90.0, midnight - timedelta(days=1))):
        close(db, "BTC-USD", day, value, source="yfinance", pulled=pulled)
    assert _score_at(db, monkeypatch, midnight - timedelta(hours=2)) == ("PENDING", None)
    close(db, "BTC-USD", end, 105.0, source="yfinance", pulled=midnight + timedelta(minutes=5))
    assert _score_at(db, monkeypatch, midnight + timedelta(minutes=10)) == ("CORRECT", 5.0)


def test_a_90_day_window_can_still_wait_for_its_close(db, monkeypatch):
    """Its close comes on the evening of day 90 or later, when every other signal has expired."""
    start = TUE - timedelta(days=90)
    _pending(db, "sec_filing", "SPY", start)
    close(db, "SPY", start, 580.0)
    assert _score_at(db, monkeypatch, datetime(2026, 11, 24, 15, 0, tzinfo=UTC)) == ("PENDING", None)
    assert _score_at(db, monkeypatch, datetime(2026, 11, 25, 0, 30, tzinfo=UTC)) == ("PENDING", None)
    close(db, "SPY", TUE, 609.0, pulled=datetime(2026, 11, 25, 1, 10, tzinfo=UTC))
    assert _score_at(db, monkeypatch, datetime(2026, 11, 25, 3, 0, tzinfo=UTC)) == ("CORRECT", 5.0)


@pytest.mark.parametrize(("source_type", "age", "outcome"), [
    ("scanner", 90, "PENDING"), ("scanner", 91, "EXPIRED"), ("sec_filing", 97, "PENDING"), ("sec_filing", 98, "EXPIRED")])
def test_when_an_ungraded_signal_expires(db, monkeypatch, source_type, age, outcome):
    _pending(db, source_type, "SPY", TUE - timedelta(days=age))
    assert _score_at(db, monkeypatch, datetime(2026, 11, 24, 23, 0, tzinfo=UTC))[0] == outcome


def test_a_split_is_seen_however_long_the_window(db, monkeypatch):
    """The split book is read from the oldest entry a pending signal can have, not a fixed 100 days."""
    monkeypatch.setitem(trust_scorer.EVALUATION_WINDOWS, "scanner", 120)
    start = TUE - timedelta(days=120)
    while not is_market_open(start):
        start -= timedelta(days=1)
    _pending(db, "scanner", "SPY", TUE - timedelta(days=120))
    close(db, "SPY", start, 1000.0)
    split(db, "SPY", TUE - timedelta(days=115), 10.0)
    close(db, "SPY", TUE, 105.0)
    assert _score_at(db, monkeypatch, after_close(TUE, 20)) == ("CORRECT", 5.0)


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


def test_earnings_price_is_the_close_of_the_session_it_names(hidden):
    close(hidden, "SPY", MON, 600.25)
    close(hidden, "SPY", WED, 610.5)
    signal(hidden, "SPY", BLACK_FRIDAY, 615.0)
    with hidden.connect() as conn:
        assert earnings_intel._get_price_near(conn, "SPY", MON) == 600.25
        assert earnings_intel._get_price_near(conn, "SPY", THANKSGIVING) == 610.5
        assert earnings_intel._get_price_near(conn, "SPY", BLACK_FRIDAY) is None       # a capture is no close


def test_earnings_move_is_measured_on_one_share_basis(db):
    close(db, "SPY", MON, 600.0)
    close(db, "SPY", WED, 63.0)
    with db.connect() as conn:
        assert earnings_intel._earnings_move_pct(conn, "SPY", TUE) == pytest.approx(-89.5)
    split(db, "SPY", TUE, 10.0)
    with db.connect() as conn:
        assert earnings_intel._earnings_move_pct(conn, "SPY", TUE) == pytest.approx(5.0)
        assert earnings_intel._earnings_move_pct(conn, "SPY", WED) is None             # no close on Tuesday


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
    # Five days after Wednesday is Monday: Tuesday's close, though on record, is past the window.
    assert pattern_engine._get_price_after(hidden, "SPY", start, days=5) == pytest.approx((600.0 - 580.0) / 580.0)


def test_pattern_return_waits_for_the_windows_last_session(db, monkeypatch):
    class Clock(datetime):
        at = datetime.combine(TUE, time(10, 0), NY).astimezone(UTC)

        @classmethod
        def now(cls, tz=None):
            return cls.at

    monkeypatch.setattr(pattern_engine, "datetime", Clock)
    for day, value in ((THU, 590.0), (FRI, 592.0), (MON, 600.0), (TUE, 606.0)):
        close(db, "SPY", day, value)
    assert pattern_engine._get_price_after(db, "SPY", THU, days=5) is None
    Clock.at = after_close(TUE, 19)
    assert pattern_engine._get_price_after(db, "SPY", THU, days=5) == pytest.approx((606.0 - 590.0) / 590.0)


def test_pattern_return_does_not_start_or_end_on_a_capture_or_a_refused_close(db):
    signal(db, "SPY", THU, 590.0)
    for day, value in ((FRI, 592.0), (MON, 600.0), (TUE, 606.0)):
        close(db, "SPY", day, value)
    assert pattern_engine._get_price_after(db, "SPY", THU, days=5) is None     # Friday does not stand in
    close(db, "SPY", THU, 590.0, source="yfinance")
    assert pattern_engine._get_price_after(db, "SPY", THU, days=5) is None
    close(db, "SPY", THU, 590.0)
    assert pattern_engine._get_price_after(db, "SPY", THU, days=5) == pytest.approx((606.0 - 590.0) / 590.0)


def test_pattern_return_is_measured_on_one_share_basis(db):
    for day, value in ((THU, 590.0), (FRI, 592.0), (MON, 60.0), (TUE, 60.6)):
        close(db, "SPY", day, value)
    split(db, "SPY", MON, 10.0)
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


def test_event_series_holds_completed_closes_only(db):
    s1, s2, s3 = _recent_sessions(3)
    assert _series(db) == []
    signal(db, "SPY", s1, 590.0)
    close(db, "SPY", s1, 591.0)
    signal(db, "SPY", s2, 601.0)                                               # an intraday capture
    close(db, "SPY", s3, 605.0, source="yfinance")                             # Yahoo alone
    assert _series(db) == [(s1, 591.0)]


def test_event_series_is_on_the_newest_share_basis(db):
    s1, s2, _ = _recent_sessions(3)
    close(db, "SPY", s1, 1000.0)
    close(db, "SPY", s2, 101.0)
    split(db, "SPY", s2, 10.0)
    assert _series(db) == [(s1, 100.0), (s2, 101.0)]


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


def test_forensics_series_refuses_a_disputed_close_even_with_a_capture(db):
    assert _moves(db) == []
    s1, s2, _ = _recent_sessions(3)
    for day in (s1, s2):
        signal(db, "SPY", day, 590.0)
    close(db, "SPY", s1, 591.0)
    close(db, "SPY", s1, 59.1, source="yfinance")
    close(db, "ZZZ", s1, 10.0, source="yfinance")
    assert _moves(db) == [(str(s2), 590.0, DAILY_SIGNAL_SPOT)]                 # nothing on record for that close
    assert _moves(db, "ZZZ") == []


def test_forensics_series_is_on_the_newest_share_basis(db):
    s1, s2, _ = _recent_sessions(3)
    close(db, "SPY", s1, 1000.0)
    signal(db, "SPY", s2, 101.0)
    split(db, "SPY", s2, 10.0)
    assert _moves(db) == [(str(s1), 100.0, COMPLETED_CLOSE), (str(s2), 101.0, DAILY_SIGNAL_SPOT)]


# ── The readers keep to the filtered relation, and to one day ───────────────

# (path, function): the six changed readers.
READERS = (
    ("trading/options_tracker.py", "_settlement_spot"),
    ("intelligence/trust_scorer.py", "_get_price_near_date"),
    ("intelligence/earnings_intel.py", "_get_price_near"),
    ("intelligence/pattern_engine.py", "_get_price_after"),
    ("intelligence/event_sequence.py", "_get_price_series"),
    ("intelligence/forensics.py", "_get_price_moves"),
)
FROZEN_READER = ("intelligence/thesis_tracker.py", "_get_spy_price_near")
SETTLED_ON_MAIN_READER = ("trading/options_tracker.py", "_get_price_at_date")     # #1660: the labelled fallback


def _function_source(path: str, name: str) -> str:
    source = (ROOT / path).read_text()
    found = [node for node in ast.walk(ast.parse(source))
             if isinstance(node, ast.FunctionDef) and node.name == name]
    assert len(found) == 1, (path, name, len(found))
    return ast.get_source_segment(source, found[0]) or ""


@pytest.mark.parametrize(("path", "name"), [*READERS, FROZEN_READER, SETTLED_ON_MAIN_READER])
def test_reader_reads_only_the_filtered_relation(path: str, name: str):
    """All eight, the frozen one and main's fallback included: the checks tests/test_options_closing_capture.py (#1589) makes."""
    source = _function_source(path, name)
    if name in ("_get_price_moves", "_get_spy_price_near", "_get_price_at_date"):
        assert "VISIBLE_DAILY_SIGNALS" in source
    else:
        assert "DAILY_SIGNALS" not in source                                   # prices no day from a capture
    assert re.search(r"(?:FROM|JOIN)\s+options_daily_signals\b", source, re.IGNORECASE) is None
    assert "include_schwab" not in source


@pytest.mark.parametrize(("path", "name"), READERS)
def test_changed_reader_asks_for_the_real_close_and_nothing_raw_or_live(path: str, name: str):
    source = _function_source(path, name)
    assert "session_close" in source
    assert "FROM raw_series" not in source and "yfinance" not in source.replace("resolved_series", "")
