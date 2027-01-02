"""Realized outcomes at the module interface (evaluation/realized_outcomes.py).

``realize`` is tested with the in-memory adapter: every rule case of the
live rule, oracle_expiry_close_v3 from PR 3 (session choice, non-trading
expiry, no session, grace, splits, crypto, thresholds, directions, Held / No
data entries, lookahead); the cases where oracle_expiry_close_v2_1 (still a
Rescore rule) differs name it. ``grade_due_predictions`` and ``rescore_predictions`` run on a
SQLite stand-in through the Postgres adapter (``store.observations`` SQL is
portable); the PostgreSQL-only checks live in test_realized_outcomes_pg.py.
"""

from __future__ import annotations

import math
import sqlite3
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, event, text

import evaluation.realized_outcomes as ro
from evaluation.realized_outcomes import (
    CloseVintage,
    InMemorySettledMarket,
    Prediction,
    SplitEvent,
    grade_due_predictions,
    realize,
    rescore_predictions,
)
from oracle.entry_price_policy import (
    NULL_WRITE_POLICY,
    SCORE_NOTE_ENTRY_NULL,
)

NY = ZoneInfo("America/New_York")
UTC = timezone.utc

sqlite3.register_adapter(date, date.isoformat)
sqlite3.register_adapter(datetime, lambda d: d.isoformat(sep=" "))
sqlite3.register_converter("DATE", lambda b: date.fromisoformat(b.decode()))

# 2026-10-30 Fri, 10-31 Sat, 11-01 Sun, 11-02 Mon, 11-03 Tue.
FRI, SAT, SUN, MON, TUE = (date(2026, 10, 30), date(2026, 10, 31), date(2026, 11, 1),
                           date(2026, 11, 2), date(2026, 11, 3))
CREATED = datetime(2026, 10, 20, 14, 0, tzinfo=UTC)


def _ny(d: date, hh: int, mm: int = 0) -> datetime:
    return datetime.combine(d, time(hh, mm), NY)


def _v(ticker: str, d: date, value: float, *, received: datetime | None = None,
       source: str = "TIINGO") -> CloseVintage:
    return CloseVintage(ticker, d, value, source, received or _ny(d, 19, 30).astimezone(UTC))


def _market(*vintages: CloseVintage, splits: dict | None = None) -> InMemorySettledMarket:
    closes: dict[str, list[CloseVintage]] = {}
    for v in vintages:
        closes.setdefault(v.ticker, []).append(v)
    return InMemorySettledMarket(closes, splits or {})


def _pred(expiry: date, *, ticker: str = "SPY", direction: str = "CALL", entry=100.0,
          expected: float | None = 2.0, created=CREATED, policy: str | None = None,
          pid: str = "p") -> Prediction:
    return Prediction(id=pid, ticker=ticker, direction=direction, entry_price=entry,
                      expiry=expiry, created_at=created, expected_move_pct=expected,
                      null_write_policy=policy, model_name="m")


AFTER = datetime(2026, 11, 4, 1, tzinfo=UTC)


# ── session choice ──────────────────────────────────────────────────────────

@pytest.mark.parametrize(("expiry", "session"), [
    (TUE, TUE),                                   # trading day: itself
    (SAT, FRI), (SUN, FRI),                       # weekend: previous close
    (date(2026, 11, 26), date(2026, 11, 25)),     # Thanksgiving -> Wednesday
    (date(2026, 4, 3), date(2026, 4, 2)),         # Good Friday -> Thursday
    (date(2026, 4, 5), date(2026, 4, 2)),         # Easter Sunday -> Thursday
])
def test_expiry_session_is_the_last_session_on_or_before_expiry(expiry, session):
    market = _market(_v("SPY", session, 103.0), _v("SPY", session + timedelta(days=1), 90.0),
                     _v("SPY", session - timedelta(days=1), 90.0))
    created = datetime.combine(session - timedelta(days=10), time(14), UTC)
    out = realize(_pred(expiry, created=created), market, now=datetime(2026, 12, 31, tzinfo=UTC))
    assert (out.status, out.session_date, out.raw_close) == ("verdict", session, 103.0)


def test_trading_day_without_its_close_never_falls_back_to_an_earlier_close():
    market = _market(_v("SPY", MON, 752.10))
    inside = realize(_pred(TUE), market, now=datetime(2026, 11, 5, tzinfo=UTC))
    assert (inside.status, inside.raw_close, inside.session_date) == ("pending", None, TUE)
    after = realize(_pred(TUE), market, now=datetime(2026, 11, 8, tzinfo=UTC))
    assert (after.status, after.reason, after.note) == ("no_data", "no_price", ro.NOTE_NO_PRICE)


def test_the_production_failure_expiry_day_at_midnight_stays_pending():
    """What closed 15,792 rows on 2026-11-06: a run at 00:00Z on the expiry date."""
    out = realize(_pred(TUE), _market(), now=datetime(2026, 11, 3, 0, 0, 7, tzinfo=UTC))
    assert out.status == "pending"


def test_grace_window_runs_from_the_session_settling():
    settled = ro.session_settled_utc("SPY", TUE)
    assert realize(_pred(TUE), _market(), now=settled + timedelta(days=4, seconds=-1)).status == "pending"
    assert realize(_pred(TUE), _market(), now=settled + timedelta(days=4)).status == "no_data"
    assert realize(_pred(TUE), _market(), now=settled + timedelta(days=1), grace_days=0).status == "no_data"


def test_weekend_expiry_prices_at_the_saturday_midnight_run():
    out = realize(_pred(SAT), _market(_v("SPY", FRI, 755.72)),
                  now=datetime(2026, 10, 31, 0, 0, 7, tzinfo=UTC))
    assert (out.status, out.raw_close, out.session_date) == ("verdict", 755.72, FRI)


def test_created_after_the_session_closed_is_no_data_no_session():
    """Created Saturday, expiring Sunday: no session between the two."""
    out = realize(_pred(SUN, created=datetime(2026, 10, 31, 9, tzinfo=UTC)),
                  _market(_v("SPY", FRI, 755.72)), now=AFTER)
    assert (out.status, out.reason, out.note, out.session_date) == (
        "no_data", "no_session", ro.NOTE_NO_SESSION, FRI)


@pytest.mark.parametrize("day", [date(2026, 11, 27), date(2026, 12, 24)])
def test_half_day_session_closes_at_one_eastern(day):
    assert ro.session_close_utc("SPY", day) == _ny(day, 13).astimezone(UTC)
    out = realize(_pred(day, created=_ny(day, 13, 1)), _market(_v("SPY", day, 101.0)),
                  now=_ny(day, 20))
    assert out.reason == "no_session"


def test_day_before_observed_independence_holiday_is_not_an_invented_half_day():
    day = date(2026, 7, 2)
    assert ro.session_close_utc("SPY", day) == _ny(day, 16).astimezone(UTC)


def test_close_series_is_the_raw_close_never_adjusted():
    assert ro.close_series_id("AAPL") == "YF:AAPL:close"
    assert ro.close_series_id("DXY") == "YF:DX-Y.NYB:close"


def test_no_session_within_the_lookback_is_no_data():
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(ro, "is_market_open", lambda d: False)
        out = realize(_pred(TUE), _market(_v("SPY", TUE, 101.0)), now=AFTER)
    assert (out.status, out.note) == ("no_data", ro.NOTE_NO_PRICE)


# ── which vintage counts: settled, received by now, source order ───────────

def test_vintage_received_after_the_grading_instant_is_ignored():
    """Lookahead: the close exists in the store but was not known at ``now``."""
    late = _v("SPY", TUE, 101.0, received=_ny(TUE, 21))
    out = realize(_pred(TUE), _market(late), now=_ny(TUE, 20))
    assert out.status == "pending"
    assert realize(_pred(TUE), _market(late), now=_ny(TUE, 22)).raw_close == 101.0


def test_intraday_capture_is_never_a_close_and_latest_settled_vintage_wins_under_v2_1():
    """v2_1 reads the latest settled vintage; v3 refuses vintages that differ (below)."""
    v21 = ro.V2_1
    market = _market(_v("SPY", TUE, 120.0, received=_ny(TUE, 11)),
                     _v("SPY", TUE, 101.0, received=_ny(TUE, 17, 5)),
                     _v("SPY", TUE, 101.5, received=_ny(TUE, 23)))
    assert realize(_pred(TUE), market, now=_ny(TUE, 12), rule=v21).status == "pending"
    assert realize(_pred(TUE), market, now=_ny(TUE, 18), rule=v21).raw_close == 101.0
    out = realize(_pred(TUE), market, now=_ny(TUE, 23, 30), rule=v21)
    assert out.raw_close == 101.5 and out.evidence == (market.close_vintages(
        "SPY", start=TUE, end=TUE, known_at=AFTER, settled_after=None)[2],)


def test_v2_1_takes_tiingo_first_then_yfinance_per_date_never_blended():
    v21 = ro.V2_1
    both = _market(_v("SPY", TUE, 101.0), _v("SPY", TUE, 99.0, source="yfinance"))
    assert realize(_pred(TUE), both, now=AFTER, rule=v21).evidence[0].source == "TIINGO"
    only_yf = _market(_v("SPY", TUE, 99.0, source="yfinance"))
    out = realize(_pred(TUE), only_yf, now=AFTER, rule=v21)
    assert (out.raw_close, out.evidence[0].source) == (99.0, "yfinance")


def test_unusable_values_and_dates_after_expiry_are_not_closes():
    market = _market(_v("SPY", TUE, 0.0), _v("SPY", TUE, math.nan, source="yfinance"),
                     _v("SPY", date(2026, 11, 4), 101.0))
    assert realize(_pred(TUE), market, now=AFTER).status == "pending"


def test_settled_closes_choose_per_date_like_realize():
    market = _market(_v("SPY", MON, 98.0), _v("SPY", TUE, 120.0, received=_ny(TUE, 11)),
                     _v("SPY", TUE, 99.0, source="yfinance"),
                     _v("SPY", FRI, 97.0, received=_ny(TUE, 23)))
    got = ro.settled_closes(market, "SPY", start=FRI, end=TUE, known_at=_ny(TUE, 20), rule=ro.V2_1)
    assert {d: (v.value, v.source) for d, v in got.items()} == {
        MON: (98.0, "TIINGO"), TUE: (99.0, "yfinance")}


def test_settled_closes_takes_no_default_rule():
    """A pre-trade read names its rule, so switching LIVE_RULE never moves it silently."""
    with pytest.raises(TypeError, match="rule"):
        ro.settled_closes(_market(), "SPY", start=TUE, end=TUE, known_at=AFTER)  # type: ignore[call-arg]


# ── splits: the close goes onto the entry's share basis ────────────────────

NVDA_SPLIT = SplitEvent("NVDA", date(2024, 6, 10), 10.0, "TIINGO",
                        datetime(2024, 6, 1, tzinfo=UTC))


def test_split_between_creation_and_expiry_rebases_the_close():
    created = datetime(2024, 6, 5, 15, tzinfo=UTC)
    market = _market(_v("NVDA", date(2024, 6, 12), 125.20),
                     splits={"NVDA": [NVDA_SPLIT]})
    out = realize(_pred(date(2024, 6, 12), ticker="NVDA", entry=1224.40, created=created,
                        expected=1.0), market, now=datetime(2024, 6, 14, tzinfo=UTC))
    assert out.verdict == "hit" and out.split_factor == pytest.approx(10.0)
    assert out.close_in_entry_basis == pytest.approx(1252.0)
    assert out.raw_close == 125.20
    assert out.move_pct == pytest.approx((1252.0 - 1224.40) / 1224.40 * 100)
    assert "x10 split" in out.note and ro.SPLIT_RULE in out.note


def test_creation_on_the_split_day_is_already_on_the_post_split_basis():
    created = _ny(date(2024, 6, 10), 10).astimezone(UTC)
    market = _market(_v("NVDA", date(2024, 6, 12), 125.20), splits={"NVDA": [NVDA_SPLIT]})
    out = realize(_pred(date(2024, 6, 12), ticker="NVDA", entry=122.0, created=created),
                  market, now=datetime(2024, 6, 14, tzinfo=UTC))
    assert out.split_factor == 1.0 and out.close_in_entry_basis == 125.20


def test_yfinance_vintage_pulled_after_a_later_split_is_restored_to_as_traded_under_v2_1():
    """v2_1 prices a lone Yahoo close; v3 needs a Tiingo anchor (test_v3_rebases_... below)."""
    later = SplitEvent("NVDA", date(2024, 7, 1), 2.0, "TIINGO", datetime(2024, 6, 20, tzinfo=UTC))
    vintage = _v("NVDA", date(2024, 6, 12), 62.60, source="yfinance",
                 received=datetime(2024, 7, 2, tzinfo=UTC))
    out = realize(_pred(date(2024, 6, 12), ticker="NVDA", entry=120.0,
                        created=datetime(2024, 6, 11, 15, tzinfo=UTC)),
                  _market(vintage, splits={"NVDA": [later]}),
                  now=datetime(2024, 7, 3, tzinfo=UTC), rule=ro.V2_1)
    assert out.close_in_entry_basis == pytest.approx(125.20)


def test_a_split_recorded_after_the_grading_instant_is_not_applied():
    unknown = SplitEvent("NVDA", date(2024, 6, 10), 10.0, "TIINGO",
                         datetime(2024, 6, 20, tzinfo=UTC))
    out = realize(_pred(date(2024, 6, 12), ticker="NVDA", entry=1224.40,
                        created=datetime(2024, 6, 5, 15, tzinfo=UTC)),
                  _market(_v("NVDA", date(2024, 6, 12), 125.20), splits={"NVDA": [unknown]}),
                  now=datetime(2024, 6, 14, tzinfo=UTC))
    assert out.split_factor == 1.0 and out.verdict == "miss"


# ── crypto ──────────────────────────────────────────────────────────────────

def test_crypto_trades_every_day_and_settles_at_the_end_of_the_utc_day():
    assert ro.close_series_id("BTC") == "YF:BTC-USD:close"
    day_end = datetime(2026, 11, 1, tzinfo=UTC)
    early = _v("BTC", SAT, 70_000.0, received=day_end - timedelta(minutes=1))
    settled = _v("BTC", SAT, 71_000.0, received=day_end + timedelta(minutes=5))
    pred = _pred(SAT, ticker="BTC", entry=69_000.0)
    assert realize(pred, _market(early), now=day_end + timedelta(hours=1)).status == "pending"
    out = realize(pred, _market(early, settled), now=day_end + timedelta(hours=1))
    assert (out.session_date, out.raw_close, out.verdict) == (SAT, 71_000.0, "hit")


# ── thresholds ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize(("direction", "close", "expected", "verdict"), [
    ("CALL", 106.0, 10.0, "hit"),        # >= half the expected move
    ("CALL", 102.0, 10.0, "partial"),    # the called way, less than half
    ("CALL", 98.0, 10.0, "miss"),
    ("PUT", 102.0, -10.0, "miss"),
    ("PUT", 94.0, -10.0, "hit"),
    ("CALL", 100.0, 1.0, "miss"),        # a flat close is a miss
    ("PUT", 100.0, 1.0, "miss"),
    ("CALL", 100.1, 0.0, "hit"),         # a stated zero is a direction-only threshold
    ("CALL", 100.1, None, "partial"),    # a missing estimate defaults to 1%
    ("CALL", 100.5, None, "hit"),
])
def test_verdict_thresholds(direction, close, expected, verdict):
    out = realize(_pred(TUE, direction=direction, expected=expected),
                  _market(_v("SPY", TUE, close)), now=AFTER)
    assert out.verdict == verdict
    sign = 1 if direction == "CALL" else -1
    assert out.pnl_pct == pytest.approx(sign * (close - 100.0))  # unrounded percent points


def test_verdict_note_keeps_the_v2_format_and_names_the_rule_that_graded_it():
    market = _market(_v("SPY", TUE, 101.0))
    out = realize(_pred(TUE), market, now=AFTER)                       # the live rule
    assert out.note == ("Entry $100.00 → Actual $101.00 (+1.0%) "
                        "[close 2026-11-03 TIINGO, oracle_expiry_close_v3]")
    assert (out.rule_version, out.graded_at) == ("oracle_expiry_close_v3", AFTER)
    old = realize(_pred(TUE), market, now=AFTER, rule=ro.V2_1)
    assert old.note == out.note.replace("oracle_expiry_close_v3", "oracle_expiry_close_v2_1")
    assert old.rule_version == "oracle_expiry_close_v2_1"


# ── direction: read, never rewritten ───────────────────────────────────────

@pytest.mark.parametrize(("direction", "close", "verdict"), [
    ("BULLISH", 103.0, "hit"), ("BEARISH", 97.0, "hit"),
    ("BULLISH", 97.0, "miss"), ("BEARISH", 103.0, "miss"),
])
def test_bullish_and_bearish_are_graded_as_call_and_put(direction, close, verdict):
    out = realize(_pred(TUE, direction=direction), _market(_v("SPY", TUE, close)), now=AFTER)
    assert out.verdict == verdict


@pytest.mark.parametrize("direction", ["NEUTRAL", "NONE", "pending_analysis", "call", "", None])
def test_other_directions_are_no_data_direction_not_gradeable(direction):
    out = realize(_pred(TUE, direction=direction), _market(_v("SPY", TUE, 103.0)), now=AFTER)
    assert (out.status, out.reason, out.note) == (
        "no_data", "direction_not_gradeable", ro.NOTE_DIRECTION_NOT_GRADEABLE)


def test_sql_direction_lists_follow_the_mapping():
    assert ro.GRADEABLE_DIRECTION_SQL == "('BEARISH', 'BULLISH', 'CALL', 'PUT')"
    assert ro.LONG_DIRECTION_SQL == "('BULLISH', 'CALL')"


# ── entry price: Held or No data, decided before any division ──────────────

def test_honest_null_entry_is_no_data_with_the_policy_note():
    out = realize(_pred(TUE, entry=None, policy=NULL_WRITE_POLICY), _market(), now=AFTER)
    assert (out.status, out.reason, out.note) == ("no_data", "entry_not_measured",
                                                  SCORE_NOTE_ENTRY_NULL)


@pytest.mark.parametrize(("entry", "policy", "reason"), [
    (None, None, "unmarked_null_entry_price"),
    (None, "something_else", "unmarked_null_entry_price"),
    (0.0, NULL_WRITE_POLICY, "legacy_entry_price"),
    (-5.0, None, "legacy_entry_price"),
    (math.nan, None, "legacy_entry_price"),
])
def test_untrusted_entry_is_held_whatever_the_direction(entry, policy, reason):
    for direction in ("CALL", "NEUTRAL"):
        out = realize(_pred(TUE, entry=entry, policy=policy, direction=direction),
                      _market(_v("SPY", TUE, 103.0)), now=AFTER)
        assert (out.status, out.reason, out.verdict) == ("held", reason, None)


def test_entry_is_settled_before_the_market_is_read():
    class Exploding:
        def close_vintages(self, *a, **kw):
            raise AssertionError("market read for an ungradeable prediction")

        split_events = close_vintages

    for pred in (_pred(TUE, entry=0.0), _pred(TUE, direction="NEUTRAL"),
                 _pred(TUE, entry=None, policy=NULL_WRITE_POLICY)):
        assert realize(pred, Exploding(), now=AFTER).status in {"held", "no_data"}


# ── argument errors ─────────────────────────────────────────────────────────

def test_naive_clock_unknown_rule_and_negative_grace_raise():
    pred, market = _pred(TUE), _market()
    with pytest.raises(ValueError, match="timezone-aware"):
        realize(pred, market, now=datetime(2026, 11, 4))
    with pytest.raises(ValueError, match="unknown grading rule"):
        realize(pred, market, now=AFTER, rule="oracle_expiry_close_v9")
    with pytest.raises(ValueError, match="unknown grading rule"):
        realize(pred, market, now=AFTER,
                rule=ro.GradingRule("oracle_expiry_close_v2_1", ("TIINGO",), "first_source", None))
    with pytest.raises(ValueError, match="historical name"):
        realize(pred, market, now=AFTER, rule="oracle_expiry_close_v2")
    with pytest.raises(ValueError, match="grace_days"):
        realize(pred, market, now=AFTER, grace_days=-1)
    assert realize(pred, market, now=AFTER, rule="oracle_expiry_close_v2_1").status == "pending"
    # PR 3 (Anik decided 2026-12-05): v3 is LIVE_RULE; v2_1 stays selectable for Rescores.
    assert ro.LIVE_RULE is ro.RULES["oracle_expiry_close_v3"] is ro.V3
    assert set(ro.RULES) == {"oracle_expiry_close_v2_1", "oracle_expiry_close_v3"}
    assert ro.RULES["oracle_expiry_close_v2_1"] is ro.V2_1
    assert ro.HISTORICAL_RULE_VERSIONS == {"oracle_expiry_close_v2"}


# ── oracle_expiry_close_v3: Tiingo anchors, Yahoo corroborates (LIVE_RULE from PR 3)

LATER = datetime(2026, 11, 4, 12, tzinfo=UTC)   # after a 23:00 New York receipt on TUE


def _v3(pred, market, now=AFTER, **kw):
    return realize(pred, market, now=now, rule=ro.V3, **kw)


def test_v3_tiingo_alone_prices_the_date_at_the_newest_tiingo_vintage():
    market = _market(_v("SPY", TUE, 103.00, received=_ny(TUE, 19)),
                     _v("SPY", TUE, 103.02, received=_ny(TUE, 23)))   # within 0.05%
    out = _v3(_pred(TUE), market, now=LATER)
    assert (out.status, out.verdict, out.raw_close) == ("verdict", "hit", 103.02)
    assert out.close.received_at == _ny(TUE, 23) and len(out.evidence) == 2
    assert out.rule_version == "oracle_expiry_close_v3" and "oracle_expiry_close_v3" in out.note


def test_v3_yahoo_alone_waits_then_is_no_data_split_basis_uncorroborated():
    market = _market(_v("SPY", TUE, 103.0, source="yfinance"))
    inside = _v3(_pred(TUE), market, now=_ny(TUE, 21))
    assert inside.status == "pending" and inside.evidence[0].source == "yfinance"
    after = _v3(_pred(TUE), market, now=datetime(2026, 11, 8, tzinfo=UTC))
    assert (after.status, after.reason, after.note) == (
        "no_data", "split_basis_uncorroborated", ro.NOTE_SPLIT_BASIS_UNCORROBORATED)
    assert [v.source for v in after.evidence] == ["yfinance"]
    # v2_1 would have priced the same Yahoo close; the live rule (v3) does not.
    assert realize(_pred(TUE), market, now=AFTER, rule=ro.V2_1).verdict == "hit"
    assert realize(_pred(TUE), market, now=datetime(2026, 11, 8, tzinfo=UTC)).reason == (
        "split_basis_uncorroborated")


def test_v3_yahoo_corroborates_within_tolerance_and_tiingo_prices():
    market = _market(_v("SPY", TUE, 103.00), _v("SPY", TUE, 103.04, source="yfinance"))
    out = _v3(_pred(TUE), market)
    assert (out.status, out.raw_close, out.close.source) == ("verdict", 103.00, "TIINGO")
    assert sorted(v.source for v in out.evidence) == ["TIINGO", "yfinance"]


def test_v3_sources_that_disagree_are_no_data_at_once_with_every_vintage_as_evidence():
    market = _market(_v("SPY", TUE, 103.00), _v("SPY", TUE, 103.10, source="yfinance"))  # 0.097%
    out = _v3(_pred(TUE), market, now=_ny(TUE, 21))        # inside the grace window
    assert (out.status, out.reason, out.note) == (
        "no_data", "sources_disagree", ro.NOTE_SOURCES_DISAGREE)
    assert {v.value for v in out.evidence} == {103.00, 103.10}
    corrected = _market(_v("SPY", TUE, 103.0, received=_ny(TUE, 19)),
                        _v("SPY", TUE, 104.0, received=_ny(TUE, 23)))
    assert _v3(_pred(TUE), corrected, now=LATER).reason == "sources_disagree"   # every vintage must agree


def test_v3_rebases_every_vintage_to_the_entry_basis_before_the_agreement_check():
    """NVDA 10:1 on 2024-06-10: TIINGO as traded 1208.88 vs a Yahoo pull after the split 120.888."""
    split = SplitEvent("NVDA", date(2024, 6, 10), 10.0, "TIINGO", datetime(2024, 6, 10, 23, tzinfo=UTC))
    day = date(2024, 6, 7)
    market = _market(_v("NVDA", day, 1208.88),
                     _v("NVDA", day, 120.888, source="yfinance", received=datetime(2026, 3, 29, tzinfo=UTC)),
                     splits={"NVDA": [split]})
    pred = _pred(day, ticker="NVDA", entry=1224.40, created=datetime(2024, 6, 5, 15, tzinfo=UTC))
    out = _v3(pred, market, now=datetime(2026, 4, 1, tzinfo=UTC))
    assert (out.status, out.close.source) == ("verdict", "TIINGO")
    assert out.close_in_entry_basis == pytest.approx(1208.88)
    assert out.verdict == "miss"
    # Raw values differ by ~900%; on one basis they agree. A genuine gap still refuses.
    wrong = _market(_v("NVDA", day, 1208.88),
                    _v("NVDA", day, 110.0, source="yfinance", received=datetime(2026, 3, 29, tzinfo=UTC)),
                    splits={"NVDA": [split]})
    assert _v3(pred, wrong, now=datetime(2026, 4, 1, tzinfo=UTC)).reason == "sources_disagree"


def test_v3_ignores_unsettled_and_late_vintages_like_v2_1():
    market = _market(_v("SPY", TUE, 120.0, received=_ny(TUE, 11)),              # intraday
                     _v("SPY", TUE, 103.0, received=_ny(TUE, 19)),
                     _v("SPY", TUE, 90.0, source="yfinance", received=_ny(TUE, 23)))  # after now
    out = _v3(_pred(TUE), market, now=_ny(TUE, 20))
    assert (out.status, out.raw_close, len(out.evidence)) == ("verdict", 103.0, 1)


@pytest.mark.parametrize(("symbol", "expected"), [
    ("^GSPC", True), ("^VIX", True), ("CL=F", True), ("EURUSD=X", True),
    ("BTC-USD", True), ("eth-usd", True), ("DX-Y.NYB", True),
    ("AAPL", False), ("BRK-B", False), ("ATD.TO", False), ("MOG.A", False),
    ("", False), (None, False),
])
def test_cannot_split_is_one_shared_symbol_shape_predicate(symbol, expected):
    from store.observations import cannot_split

    assert cannot_split(symbol) is expected


def test_v3_exempts_instruments_that_cannot_split_from_the_tiingo_anchor():
    """Anik 2026-12-03, "Yes, exempt them": crypto and DXY price on a Yahoo close."""
    day_end = datetime(2026, 11, 1, tzinfo=UTC)
    btc = _market(_v("BTC", SAT, 71_000.0, source="yfinance", received=day_end + timedelta(minutes=5)))
    out = _v3(_pred(SAT, ticker="BTC", entry=69_000.0), btc, now=day_end + timedelta(hours=1))
    assert (out.status, out.verdict, out.close.source) == ("verdict", "hit", "yfinance")
    dxy = _market(_v("DXY", TUE, 101.0, source="yfinance"))
    assert _v3(_pred(TUE, ticker="DXY"), dxy).close.source == "yfinance"
    # The same agreement check still applies to the exempt instruments.
    both = _market(_v("DXY", TUE, 101.0, source="yfinance"),
                   _v("DXY", TUE, 101.2, source="yfinance", received=_ny(TUE, 20)))
    assert _v3(_pred(TUE, ticker="DXY"), both).reason == "sources_disagree"


@pytest.mark.parametrize("with_tiingo", [False, True])
def test_v3_refuses_a_split_recorded_for_a_non_splitting_symbol_before_any_anchor(with_tiingo):
    """Codex HOLD 6167358572: the contradiction is refused first, Tiingo present or not."""
    split = SplitEvent("DX-Y.NYB", date(2026, 10, 1), 2.0, "yfinance", datetime(2026, 10, 2, tzinfo=UTC))
    vintages = [_v("DXY", TUE, 101.0, source="yfinance")]
    if with_tiingo:
        vintages.append(_v("DXY", TUE, 101.0))
    market = _market(*vintages, splits={"DXY": [split]})
    out = _v3(_pred(TUE, ticker="DXY"), market, now=_ny(TUE, 21))     # inside the grace window
    assert (out.status, out.reason, out.note) == (
        "no_data", "split_recorded_for_non_splitting_symbol", ro.NOTE_SPLIT_CONTRADICTS_NON_SPLITTING)
    assert len(out.evidence) == len(vintages)
    # The same data without the contradictory split prices on the anchor.
    clean = _market(*vintages)
    assert _v3(_pred(TUE, ticker="DXY"), clean).status == "verdict"


class _SplitStoreDown(InMemorySettledMarket):
    """A market whose split store fails: a no-close row must never ask it."""

    calls = 0

    def split_events(self, ticker, *, known_at):
        type(self).calls += 1
        raise RuntimeError("split store unavailable")


@pytest.mark.parametrize("rule", [ro.V2_1, ro.V3], ids=["v2_1", "v3"])
def test_a_row_without_a_settled_close_never_reads_the_split_book(rule):
    """Codex HOLD 6167358572: v2_1's order is close first, splits after."""
    _SplitStoreDown.calls = 0
    market = _SplitStoreDown({"SPY": [_v("SPY", TUE, 120.0, received=_ny(TUE, 11))]})  # intraday only
    inside = realize(_pred(TUE), market, now=_ny(TUE, 21), rule=rule)
    after = realize(_pred(TUE), market, now=datetime(2026, 11, 8, tzinfo=UTC), rule=rule)
    assert (inside.status, after.status, after.reason) == ("pending", "no_data", "no_price")
    assert ro.settled_closes(market, "SPY", start=TUE, end=TUE, known_at=AFTER, rule=rule) == {}
    assert _SplitStoreDown.calls == 0
    # Once a close exists the split book is read (once), and a failure propagates.
    priced = _SplitStoreDown({"SPY": [_v("SPY", TUE, 103.0)]})
    with pytest.raises(RuntimeError, match="split store unavailable"):
        realize(_pred(TUE), priced, now=AFTER, rule=rule)
    assert _SplitStoreDown.calls == 1


def test_settled_closes_under_v3_follow_the_same_choice():
    market = _market(_v("SPY", MON, 98.0, source="yfinance"),                   # Yahoo alone
                     _v("SPY", TUE, 103.0), _v("SPY", TUE, 103.01, source="yfinance"))
    got = ro.settled_closes(market, "SPY", start=MON, end=TUE, known_at=AFTER, rule=ro.V3)
    assert {d: (v.value, v.source) for d, v in got.items()} == {TUE: (103.0, "TIINGO")}


# ── grade_due_predictions on a SQLite stand-in ─────────────────────────────

_PRED_DDL = """
CREATE TABLE oracle_predictions (
    id TEXT PRIMARY KEY, created_at TEXT, ticker TEXT NOT NULL,
    direction TEXT NOT NULL, entry_price DOUBLE PRECISION,
    expiry DATE NOT NULL, confidence DOUBLE PRECISION, expected_move_pct DOUBLE PRECISION,
    model_name TEXT, verdict TEXT DEFAULT 'pending',
    actual_price DOUBLE PRECISION, actual_move_pct DOUBLE PRECISION, pnl_pct DOUBLE PRECISION,
    scored_at TEXT, score_notes TEXT, null_write_policy TEXT, recording_policy TEXT
)
"""


def _engine():
    eng = create_engine("sqlite://", connect_args={"detect_types": sqlite3.PARSE_DECLTYPES})

    @event.listens_for(eng, "connect")
    def _now(dbapi_conn, _record):
        dbapi_conn.create_function("NOW", 0, lambda: "2026-11-06 00:00:00")

    with eng.begin() as c:
        c.execute(text("CREATE TABLE source_catalog (id INTEGER PRIMARY KEY, name TEXT)"))
        c.execute(text(
            "CREATE TABLE raw_series (id INTEGER PRIMARY KEY, series_id TEXT, source_id INTEGER, "
            "obs_date DATE, value DOUBLE PRECISION, pull_timestamp TEXT, pull_status TEXT, "
            "raw_payload TEXT)"
        ))
        c.execute(text("INSERT INTO source_catalog (id, name) VALUES (1, 'TIINGO'), (2, 'yfinance')"))
        c.execute(text(_PRED_DDL))
        c.execute(text(
            "CREATE TABLE oracle_models (name TEXT PRIMARY KEY, predictions_made INTEGER DEFAULT 0, "
            "hits INTEGER DEFAULT 0, misses INTEGER DEFAULT 0, partials INTEGER DEFAULT 0, "
            "cumulative_pnl DOUBLE PRECISION DEFAULT 0, last_updated TEXT)"
        ))
        c.execute(text("INSERT INTO oracle_models (name) VALUES ('m')"))
    return eng


def _close(c, ticker: str, d: date, value: float, pulled: datetime, src: int = 1) -> None:
    c.execute(text(
        "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, pull_status) "
        "VALUES (:s, :src, :d, :v, :p, 'SUCCESS')"
    ), {"s": ro.close_series_id(ticker), "src": src, "d": d, "v": value,
        "p": pulled.astimezone(UTC)})


def _row(c, pid: str, ticker: str, expiry: date, *, entry=100.0, direction: str = "CALL",
         verdict: str = "pending", policy: str | None = NULL_WRITE_POLICY,
         expected: float = 2.0, notes: str | None = None) -> None:
    c.execute(text(
        "INSERT INTO oracle_predictions (id, created_at, ticker, direction, entry_price, expiry, "
        "confidence, expected_move_pct, model_name, verdict, null_write_policy, score_notes) "
        "VALUES (:id, '2026-10-20 14:00:00', :t, :d, :e, :x, 0.6, :exp, 'm', :v, :pol, :n)"
    ), {"id": pid, "t": ticker, "d": direction, "e": entry, "x": expiry, "exp": expected,
        "v": verdict, "pol": policy, "n": notes})


def _rows(eng) -> dict[str, tuple]:
    with eng.connect() as c:
        return {r[0]: tuple(r[1:]) for r in c.execute(text(
            "SELECT id, verdict, direction, actual_price, actual_move_pct, pnl_pct, score_notes "
            "FROM oracle_predictions"))}


def _seeded():
    eng = _engine()
    with eng.begin() as c:
        _row(c, "a-hit", "SPY", TUE)
        _row(c, "b-bull", "QQQ", MON, direction="BULLISH")
        _row(c, "c-neutral", "SPY", TUE, direction="NEUTRAL")
        _row(c, "d-legacy", "SPY", TUE, entry=0.0, policy=None)
        _row(c, "e-null", "SPY", TUE, entry=None)
        _row(c, "f-unmarked", "SPY", TUE, entry=None, policy=None)
        _row(c, "g-await", "IWM", TUE)
        _row(c, "h-future", "SPY", date(2026, 12, 18))
        _close(c, "SPY", TUE, 101.23456, _ny(TUE, 19))
        _close(c, "QQQ", MON, 97.0, _ny(MON, 19))
    return eng


def test_grading_run_writes_verdicts_and_no_data_and_leaves_the_rest():
    eng = _seeded()
    before = _rows(eng)
    committed: list = []
    run = grade_due_predictions(eng, now=_ny(TUE, 20), chunk_size=2,
                                on_committed=lambda won: committed.extend(won) or len(won))
    s = run.summary()
    assert (s["hits"], s["partials"], s["misses"], s["total"], s["scored"]) == (1, 0, 1, 2, 2)
    assert s["no_data"] == 2 and s["no_data_by_reason"] == {
        "direction_not_gradeable": 1, "entry_not_measured": 1}
    assert s["unscorable_entry_price"] == 1
    assert (s["held_legacy_entry_price"], s["held_unmarked_null_entry_price"]) == (1, 1)
    assert s["pending_price"] == 1 and s["lost_race"] == 0
    assert s["lessons_written"] == 2 and s["complete"] is True
    assert s["rule"] == "oracle_expiry_close_v3"
    assert s["graded_at"] == _ny(TUE, 20).astimezone(UTC).isoformat()
    assert s["processed"] == 7 and s["chunks"] == 4

    rows = _rows(eng)
    # Stored moves are rounded to 2 dp; the price is the close on the entry basis.
    assert rows["a-hit"][:5] == ("hit", "CALL", 101.23456, 1.23, 1.23)
    assert rows["b-bull"][:5] == ("miss", "BULLISH", 97.0, -3.0, -3.0)   # direction not rewritten
    # No data rows keep the legacy reason first, then name the rule and reason.
    assert rows["c-neutral"][0::5] == (
        "no_data", "Direction not gradeable [oracle_expiry_close_v3, reason=direction_not_gradeable]")
    assert rows["e-null"][0::5] == (
        "no_data", SCORE_NOTE_ENTRY_NULL + " [oracle_expiry_close_v3, reason=entry_not_measured]")
    for held in ("d-legacy", "f-unmarked", "g-await", "h-future"):
        assert rows[held] == before[held]
    assert sorted(g.prediction.id for g in committed) == ["a-hit", "b-bull"]
    assert {g.outcome.verdict for g in committed} == {"hit", "miss"}
    with eng.connect() as c:
        assert c.execute(text(
            "SELECT predictions_made, hits, misses, round(cumulative_pnl, 5) FROM oracle_models"
        )).one() == (2, 1, 1, round(1.23456 - 3.0, 5))


def test_a_print_labelled_unknown_is_not_a_close_kpti_parity_case():
    """The 3 production parity differences (2026-12-01): KPTI after its Nasdaq suspension.

    Tiingo rows after the 2026-11-10 last session are another listing's
    (dropped by every reader); the yfinance writer labels a print for a ticker
    with no session convention ``capture_state: UNKNOWN``. ``read_window``
    (v2) took that print; ``read_completed_closes`` (v2_1) refuses it, so the
    prediction is No data after the grace window instead of a Verdict.
    Under the live rule (v3) the unlabelled control print is still a close
    (it is read, so the date is "split basis uncorroborated", not "no price"),
    but a lone Yahoo close no longer prices a split-capable stock.
    """
    import json

    eng = _engine()
    friday = date(2026, 11, 13)
    with eng.begin() as c:
        _row(c, "kpti", "KPTI", date(2026, 11, 15), entry=0.20, direction="PUT")
        c.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, pull_timestamp, "
            "pull_status, raw_payload) VALUES ('YF:KPTI:close', 2, :d, 0.0254, :p, 'SUCCESS', :pl)"
        ), {"d": friday, "p": _ny(friday, 23).astimezone(UTC), "pl": json.dumps({
            "price_basis": "YF:KPTI:close", "capture_state": "UNKNOWN",
            "capture_reason": "daily_session_policy_unknown"})})
        # Control: the same print with no payload label is a close (read as evidence).
        _row(c, "control", "KPTX", date(2026, 11, 15), entry=0.20, direction="PUT")
        _close(c, "KPTX", friday, 0.0254, _ny(friday, 23), src=2)
    s = grade_due_predictions(eng, now=datetime(2026, 12, 1, 7, 40, tzinfo=UTC)).summary()
    assert (s["hits"], s["no_data_by_reason"]) == (
        0, {"no_price": 1, "split_basis_uncorroborated": 1})
    rows = _rows(eng)
    assert rows["kpti"][0::5] == (
        "no_data", "No price data at expiry [oracle_expiry_close_v3, reason=no_price, session=2026-11-13]")
    assert rows["control"][0::5] == ("no_data", ro.no_data_note(
        ro.NOTE_SPLIT_BASIS_UNCORROBORATED, "oracle_expiry_close_v3", "split_basis_uncorroborated", friday))


def test_live_grading_is_v3_and_v2_1_stays_a_rescore_rule():
    """PR 3 (Anik decided 2026-12-05): grade_due_predictions grades under oracle_expiry_close_v3.

    Disagreeing sources are No data at once; a lone Yahoo close on a stock
    waits out the grace window, then is No data "split basis uncorroborated";
    an instrument that cannot split prices on its Yahoo close; a Tiingo close
    prices as before. A v2_1 Rescore of the same rows still runs.
    """
    eng = _with_rescore_table(_engine())
    with eng.begin() as c:
        _row(c, "anchored", "SPY", TUE)
        _row(c, "disagree", "IWM", TUE)
        _row(c, "yahoo", "QQQ", TUE)
        _row(c, "dxy", "DXY", TUE)
        _close(c, "SPY", TUE, 103.0, _ny(TUE, 19))
        _close(c, "IWM", TUE, 103.0, _ny(TUE, 19))
        _close(c, "IWM", TUE, 105.0, _ny(TUE, 19, 30), src=2)
        _close(c, "QQQ", TUE, 103.0, _ny(TUE, 19), src=2)
        _close(c, "DXY", TUE, 103.0, _ny(TUE, 19), src=2)
    first = grade_due_predictions(eng, now=_ny(TUE, 20)).summary()     # inside the grace window
    assert first["rule"] == ro.LIVE_RULE.version == "oracle_expiry_close_v3"
    assert (first["hits"], first["no_data_by_reason"], first["pending_price"]) == (
        2, {"sources_disagree": 1}, 1)
    rows = _rows(eng)
    assert rows["disagree"][0::5] == ("no_data", ro.no_data_note(
        ro.NOTE_SOURCES_DISAGREE, "oracle_expiry_close_v3", "sources_disagree", TUE))
    assert rows["yahoo"][0] == "pending"
    assert rows["dxy"][0] == "hit" and "yfinance, oracle_expiry_close_v3]" in rows["dxy"][5]
    assert rows["anchored"][0] == "hit" and "TIINGO, oracle_expiry_close_v3]" in rows["anchored"][5]

    later = grade_due_predictions(eng, now=_ny(TUE + timedelta(days=5), 20)).summary()
    assert later["no_data_by_reason"] == {"split_basis_uncorroborated": 1}
    assert _rows(eng)["yahoo"][0::5] == ("no_data", ro.no_data_note(
        ro.NOTE_SPLIT_BASIS_UNCORROBORATED, "oracle_expiry_close_v3", "split_basis_uncorroborated", TUE))

    # v2_1 (first source wins) is still a Rescore rule: it would price both No data rows.
    rescore = rescore_predictions(eng, rule="oracle_expiry_close_v2_1",
                                  now=_ny(TUE + timedelta(days=5), 21)).summary()
    assert rescore["counts"]["hit"] == 4
    assert rescore["transitions"] == {"hit->hit": 2, "no_data->hit": 2}


def test_a_second_run_writes_nothing_new():
    eng = _seeded()
    grade_due_predictions(eng, now=_ny(TUE, 20))
    after_first = _rows(eng)
    again = grade_due_predictions(eng, now=_ny(TUE, 21)).summary()
    assert again["total"] == 0 and again["no_data"] == 0
    assert _rows(eng) == after_first


def test_lessons_are_never_emitted_when_the_chunk_commit_fails():
    eng = _seeded()

    class CommitFails:
        dialect = eng.dialect

        @contextmanager
        def begin(self):
            with eng.connect() as conn:
                trans = conn.begin()
                yield conn
                trans.rollback()
                raise RuntimeError("commit failed")

    emitted: list = []
    with pytest.raises(RuntimeError, match="commit failed"):
        grade_due_predictions(CommitFails(), now=_ny(TUE, 20), on_committed=emitted.extend)
    assert emitted == []
    assert {r[0] for r in _rows(eng).values()} == {"pending"}


def test_a_failed_market_read_rolls_back_the_chunk_and_raises_committed_chunks_stay():
    eng = _seeded()
    class FailsSecond(ro.PostgresSettledMarket):
        def close_vintages(self, ticker, **kw):
            if ticker == "SPY":
                raise RuntimeError("raw_series read failed")
            return super().close_vintages(ticker, **kw)

    with pytest.raises(RuntimeError, match="raw_series read failed"):
        grade_due_predictions(eng, now=_ny(TUE, 20), chunk_size=1, market_factory=FailsSecond)
    rows = _rows(eng)
    assert rows["b-bull"][0] == "miss"            # first chunk (MON) committed
    assert rows["a-hit"][0] == "pending"           # failing chunk rolled back


def test_max_rows_and_should_continue_stop_between_chunks_as_incomplete():
    eng = _seeded()
    probe = grade_due_predictions(eng, now=_ny(TUE, 20), chunk_size=1, max_rows=2).summary()
    assert (probe["processed"], probe["complete"]) == (2, False)
    stopped = grade_due_predictions(eng, now=_ny(TUE, 20), should_continue=lambda: False)
    assert (stopped.processed, stopped.complete) == (0, False)
    past = grade_due_predictions(eng, now=_ny(TUE, 20),
                                 deadline=datetime(2000, 1, 1, tzinfo=UTC))
    assert past.complete is False


def test_live_grader_refuses_a_naive_clock_and_takes_no_rule():
    with pytest.raises(ValueError, match="timezone-aware"):
        grade_due_predictions(_engine(), now=datetime(2026, 11, 4))
    with pytest.raises(TypeError):
        grade_due_predictions(_engine(), now=AFTER, rule="oracle_expiry_close_v2_1")  # type: ignore[call-arg]


def test_a_stale_selection_loses_the_race_and_counts_nothing():
    eng = _engine()
    with eng.begin() as c:
        _row(c, "race", "SPY", TUE)
        _close(c, "SPY", TUE, 103.0, _ny(TUE, 19))
        stale = c.execute(text(
            "SELECT id, ticker, direction, entry_price, expiry, created_at, expected_move_pct, "
            "null_write_policy, model_name, confidence FROM oracle_predictions")).fetchall()
    assert grade_due_predictions(eng, now=_ny(TUE, 20)).summary()["hits"] == 1

    class StaleSelection:
        def __init__(self, conn):
            self.conn = conn

        def execute(self, stmt, params=None):
            if "FROM oracle_predictions" in str(stmt) and str(stmt).lstrip().startswith("SELECT id,"):
                return SimpleNamespace(fetchall=lambda: stale)
            return self.conn.execute(stmt, params or {})

    @contextmanager
    def stale_begin():
        with eng.begin() as conn:
            yield StaleSelection(conn)

    won: list = []
    s = grade_due_predictions(SimpleNamespace(begin=stale_begin), now=_ny(TUE, 20),
                              on_committed=won.extend,
                              market_factory=lambda conn: ro.PostgresSettledMarket(conn.conn)).summary()
    assert (s["total"], s["lost_race"], won) == (0, 1, [])
    with eng.connect() as c:
        assert c.execute(text("SELECT predictions_made, hits FROM oracle_models")).one() == (1, 1)


# ── rescore_predictions: append-only ───────────────────────────────────────
#
# SQLite stand-in of the table after migration op_rescores_no_data_20261203
# (its PostgreSQL CHECKs and append-only triggers are proved in
# tests/test_rescores_no_data_migration_pg.py).

_RESCORE_DDL_AFTER_MIGRATION = """
CREATE TABLE oracle_prediction_rescores (
    prediction_id TEXT NOT NULL, scoring_version TEXT NOT NULL,
    score_class TEXT NOT NULL CHECK (score_class = 'exploratory_hindsight'),
    official BOOLEAN NOT NULL DEFAULT FALSE CHECK (official = FALSE),
    prior_verdict TEXT NOT NULL, prior_score_notes TEXT,
    status TEXT NOT NULL DEFAULT 'verdict' CHECK (status IN ('verdict', 'no_data')),
    verdict TEXT CHECK (verdict IN ('hit', 'partial', 'miss')), reason TEXT,
    entry_price DOUBLE PRECISION, actual_price DOUBLE PRECISION,
    actual_move_pct DOUBLE PRECISION, pnl_pct DOUBLE PRECISION, price_session_date DATE,
    price_source TEXT, price_pull_timestamp TEXT, expiry_rule TEXT NOT NULL, notes TEXT,
    evidence TEXT, rescored_at TEXT NOT NULL,
    PRIMARY KEY (prediction_id, scoring_version)
)
"""


def _with_rescore_table(eng):
    with eng.begin() as c:
        c.execute(text(_RESCORE_DDL_AFTER_MIGRATION))
    return eng


def _seed_rescore(eng, close: float = 103.0) -> None:
    with eng.begin() as c:
        _row(c, "r-1", "SPY", TUE, verdict="no_data", notes=ro.NOTE_NO_PRICE)
        _row(c, "r-2", "SPY", TUE, verdict="hit", direction="NEUTRAL")
        _row(c, "r-3", "IWM", TUE, verdict="miss")            # no close stored: No data
        _row(c, "r-4", "SPY", TUE, verdict="miss", entry=0.0, policy=None)   # legacy: Held
        _row(c, "r-5", "SPY", TUE)                            # pending: not a candidate
        _close(c, "SPY", TUE, close, _ny(TUE, 19))


def test_rescore_dry_run_projects_and_writes_nothing():
    eng = _with_rescore_table(_engine())
    _seed_rescore(eng)
    before = _rows(eng)
    run = rescore_predictions(eng, rule="oracle_expiry_close_v2_1", now=AFTER + timedelta(days=5))
    s = run.summary()
    assert s["mode"] == "dry_run" and s["rows_appended"] == 0
    assert s["counts"] == {
        "already_rescored": 0, "hit": 1, "held:legacy_entry_price": 1,
        "no_data:direction_not_gradeable": 1, "no_data:no_price": 1, "rows_to_append": 3}
    assert s["transitions"] == {
        "no_data->hit": 1, "hit->no_data:direction_not_gradeable": 1,
        "miss->no_data:no_price": 1, "miss->held:legacy_entry_price": 1}
    assert _rows(eng) == before
    with eng.connect() as c:
        assert c.execute(text("SELECT COUNT(*) FROM oracle_prediction_rescores")).scalar() == 0


def test_rescore_apply_appends_verdicts_and_no_data_once_and_never_touches_predictions():
    import json

    eng = _with_rescore_table(_engine())
    _seed_rescore(eng, close=103.123456)
    before = _rows(eng)
    now = AFTER + timedelta(days=5)
    # v2_1 is no longer live but stays selectable for a Rescore.
    first = rescore_predictions(eng, rule=ro.V2_1, scoring_version="t_v1", now=now, apply=True)
    second = rescore_predictions(eng, rule=ro.V2_1, scoring_version="t_v1", now=now, apply=True)
    assert first.rows_appended == 3 and second.rows_appended == 0
    assert second.counts["already_rescored"] == 3
    assert _rows(eng) == before
    with eng.connect() as c:
        rows = {r[0]: r[1:] for r in c.execute(text(
            "SELECT prediction_id, status, verdict, reason, official, score_class, entry_price, "
            "actual_price, actual_move_pct, pnl_pct, price_session_date, price_source, "
            "expiry_rule, prior_verdict, notes, evidence FROM oracle_prediction_rescores"))}
    assert set(rows) == {"r-1", "r-2", "r-3"}                # Held r-4 is counted, not appended
    hit = rows["r-1"]
    assert hit[:9] == ("verdict", "hit", None, 0, "exploratory_hindsight", 100.0, 103.123456,
                       3.1235, 3.1235)
    assert (str(hit[9]), hit[10], hit[11], hit[12]) == (
        "2026-11-03", "TIINGO", "oracle_expiry_close_v2_1", "no_data")
    evidence = json.loads(hit[14])
    assert evidence["vintages"] == [{"source": "TIINGO", "obs_date": "2026-11-03", "value": 103.123456,
                                     "received_at": _ny(TUE, 19).astimezone(UTC).isoformat()}]
    assert evidence["rule"] == "oracle_expiry_close_v2_1" and evidence["split_factor"] == 1.0
    no_price = rows["r-3"]
    assert no_price[:9] == ("no_data", None, "no_price", 0, "exploratory_hindsight", 100.0,
                            None, None, None)
    assert no_price[13] == ro.no_data_note(ro.NOTE_NO_PRICE, "oracle_expiry_close_v2_1",
                                           "no_price", TUE)
    assert json.loads(no_price[14])["vintages"] == []
    assert rows["r-2"][:3] == ("no_data", None, "direction_not_gradeable")


def test_rescore_apply_refuses_before_the_migration():
    import scripts.score_oracle_trades as sot

    with pytest.raises(RuntimeError, match="op_rescores_no_data_20261203"):
        rescore_predictions(_engine(), rule=ro.LIVE_RULE, now=AFTER, apply=True)
    legacy = _engine()
    with legacy.begin() as c:
        c.execute(text(sot._RESCORE_DDL))                     # the pre-migration shape
    with pytest.raises(RuntimeError, match="op_rescores_no_data_20261203"):
        rescore_predictions(legacy, rule=ro.LIVE_RULE, now=AFTER, apply=True)
    assert rescore_predictions(legacy, rule=ro.LIVE_RULE, now=AFTER).rows_appended == 0  # dry run ok
    with pytest.raises(ValueError, match="unknown grading rule"):
        rescore_predictions(_engine(), rule="nope", now=AFTER)


def test_v3_rescore_reports_per_reason_counts_and_appends_no_data():
    eng = _with_rescore_table(_engine())
    with eng.begin() as c:
        _row(c, "t", "SPY", TUE, verdict="hit")                   # TIINGO + agreeing Yahoo
        _row(c, "y", "QQQ", TUE, verdict="miss")                  # Yahoo alone
        _row(c, "d", "IWM", TUE, verdict="hit")                   # disagreeing sources
        _close(c, "SPY", TUE, 103.0, _ny(TUE, 19))
        _close(c, "SPY", TUE, 103.03, _ny(TUE, 23), src=2)
        _close(c, "QQQ", TUE, 98.0, _ny(TUE, 23), src=2)
        _close(c, "IWM", TUE, 103.0, _ny(TUE, 19))
        _close(c, "IWM", TUE, 105.0, _ny(TUE, 23), src=2)
    run = rescore_predictions(eng, rule=ro.V3, now=AFTER + timedelta(days=5), apply=True)
    assert run.summary()["counts"] == {
        "already_rescored": 0, "hit": 1, "no_data:sources_disagree": 1,
        "no_data:split_basis_uncorroborated": 1, "rows_to_append": 3}
    with eng.connect() as c:
        rows = {r[0]: r[1:] for r in c.execute(text(
            "SELECT prediction_id, status, reason, scoring_version, price_source, expiry_rule "
            "FROM oracle_prediction_rescores"))}
    assert rows["t"] == ("verdict", None, "oracle_expiry_close_v3", "TIINGO", "oracle_expiry_close_v3")
    assert rows["y"][:2] == ("no_data", "split_basis_uncorroborated")
    assert rows["d"][:2] == ("no_data", "sources_disagree")
