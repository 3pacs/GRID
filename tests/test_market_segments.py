"""``segment`` and ``trade_date`` in ingestion/market_segments.py: 23-hour equity trading and its two clocks."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from ingestion.market_calendar import is_market_open
from ingestion.market_segments import segment, trade_date

NY = ZoneInfo("America/New_York")


def _et(stamp: str) -> datetime:
    return datetime.fromisoformat(stamp).replace(tzinfo=NY)


@pytest.mark.parametrize(("stamp", "expected"), [
    # The launch: Sunday 2026-12-06, 21:00 ET.
    ("2026-12-06 20:59:59", "closed"),
    ("2026-12-06 21:00:00", "overnight"),
    ("2026-12-07 03:59:59", "overnight"),
    ("2026-12-07 04:00:00", "pre"),
    ("2026-12-07 09:29:59", "pre"),
    ("2026-12-07 09:30:00", "rth"),
    ("2026-12-07 15:59:59", "rth"),
    ("2026-12-07 16:00:00", "post"),
    ("2026-12-07 19:59:59", "post"),
    ("2026-12-07 20:00:00", "closed"),     # the pause
    ("2026-12-07 21:00:00", "overnight"),
    # Before the launch there was no overnight session.
    ("2026-12-03 21:30:00", "closed"),
    ("2026-12-04 03:00:00", "closed"),
    ("2026-12-04 04:00:00", "pre"),
    # The weekend.
    ("2026-12-11 21:00:00", "closed"),     # Friday evening
    ("2026-12-12 12:00:00", "closed"),
    ("2026-12-13 03:00:00", "closed"),
    ("2026-12-13 21:00:00", "overnight"),  # Sunday evening
    # Early close before a holiday, no session that evening or on the holiday.
    ("2026-12-24 02:00:00", "overnight"),
    ("2026-12-24 12:59:59", "rth"),
    ("2026-12-24 13:00:00", "post"),
    ("2026-12-24 16:59:59", "post"),
    ("2026-12-24 17:00:00", "closed"),
    ("2026-12-24 21:00:00", "closed"),
    ("2026-12-25 02:00:00", "closed"),
    ("2026-12-25 10:00:00", "closed"),
    ("2026-12-25 21:00:00", "closed"),
    # A Monday holiday: trading resumes at 21:00 ET that evening, not on Sunday.
    ("2027-01-17 21:00:00", "closed"),
    ("2027-01-18 10:00:00", "closed"),
    ("2027-01-18 21:00:00", "overnight"),
])
def test_equity_segments(stamp: str, expected: str) -> None:
    assert segment(_et(stamp), "equity") == expected
    assert segment(_et(stamp).astimezone(timezone.utc), "equity") == expected


@pytest.mark.parametrize(("stamp", "equity_option", "index_etf_option"), [
    ("2026-12-08 09:29:59", "outside_rth", "outside_rth"),
    ("2026-12-08 09:30:00", "rth", "rth"),
    ("2026-12-08 16:00:00", "outside_rth", "rth"),
    ("2026-12-08 16:14:59", "outside_rth", "rth"),
    ("2026-12-08 16:15:00", "outside_rth", "outside_rth"),
    ("2026-12-08 22:00:00", "outside_rth", "outside_rth"),  # equities trade, options do not
    ("2026-12-24 13:00:00", "outside_rth", "rth"),
    ("2026-12-24 13:15:00", "outside_rth", "outside_rth"),
    ("2026-12-25 10:00:00", "outside_rth", "outside_rth"),
])
def test_options_answer_only_for_regular_hours(stamp: str, equity_option: str, index_etf_option: str) -> None:
    assert segment(_et(stamp), "equity_option") == equity_option
    assert segment(_et(stamp), "index_etf_option") == index_etf_option


@pytest.mark.parametrize(("stamp", "exchange", "trf"), [
    # Before the change neither clock rolls in the evening.
    ("2026-12-03 21:30:00", "2026-12-03", "2026-12-03"),
    ("2026-12-05 21:30:00", "2026-12-07", "2026-12-05"),
    # The change, Sunday 2026-12-06: TRFs from 20:00 ET, exchanges from 21:00.
    ("2026-12-06 19:59:59", "2026-12-07", "2026-12-06"),
    ("2026-12-06 20:00:00", "2026-12-07", "2026-12-07"),
    # An ordinary evening: the clocks disagree for one hour.
    ("2026-12-08 19:59:59", "2026-12-08", "2026-12-08"),
    ("2026-12-08 20:00:00", "2026-12-08", "2026-12-09"),
    ("2026-12-08 20:59:59", "2026-12-08", "2026-12-09"),
    ("2026-12-08 21:00:00", "2026-12-09", "2026-12-09"),
    ("2026-12-09 00:00:00", "2026-12-09", "2026-12-09"),
    # TRF trade dates include Saturdays, Sundays and holidays; exchange trade dates never do.
    ("2026-12-11 20:30:00", "2026-12-11", "2026-12-12"),
    ("2026-12-11 21:00:00", "2026-12-14", "2026-12-12"),
    ("2026-12-12 20:00:00", "2026-12-14", "2026-12-13"),
    ("2026-12-24 20:30:00", "2026-12-24", "2026-12-25"),
    ("2026-12-24 21:00:00", "2026-12-28", "2026-12-25"),
    ("2026-12-31 21:00:00", "2027-01-04", "2027-01-01"),
    ("2027-01-18 21:00:00", "2027-01-19", "2027-01-19"),
])
def test_the_two_trade_date_clocks(stamp: str, exchange: str, trf: str) -> None:
    assert trade_date(_et(stamp)) == date.fromisoformat(exchange)
    assert trade_date(_et(stamp), "exchange") == date.fromisoformat(exchange)
    assert trade_date(_et(stamp), "trf") == date.fromisoformat(trf)
    assert trade_date(_et(stamp).astimezone(timezone.utc), "trf") == date.fromisoformat(trf)


def test_the_boundaries_follow_new_york_through_a_clock_change() -> None:
    # 21:00 ET is 02:00 UTC in winter and 01:00 UTC in summer.
    assert trade_date(datetime(2027, 3, 12, 1, 59, tzinfo=timezone.utc)) == date(2027, 3, 11)
    assert trade_date(datetime(2027, 3, 12, 2, 0, tzinfo=timezone.utc)) == date(2027, 3, 12)
    assert trade_date(datetime(2027, 3, 16, 0, 59, tzinfo=timezone.utc)) == date(2027, 3, 15)
    assert trade_date(datetime(2027, 3, 16, 1, 0, tzinfo=timezone.utc)) == date(2027, 3, 16)


def test_every_open_equity_segment_belongs_to_the_trading_day_it_is_dated() -> None:
    """Half-hour steps over a year: an open segment's exchange trade date is a trading day, one session per date."""
    opens: dict[date, datetime] = {}
    ts, end = _et("2026-12-07 00:00").astimezone(timezone.utc), _et("2027-12-31 00:00").astimezone(timezone.utc)
    while ts < end:
        if segment(ts, "equity") != "closed":
            day = trade_date(ts)
            assert is_market_open(day), ts
            assert ts - opens.setdefault(day, ts) < timedelta(hours=23), ts
        ts += timedelta(minutes=30)
    assert len(opens) > 250


def test_unanswerable_questions_are_refused() -> None:
    naive = datetime(2026, 12, 8, 12, 0)
    for call in (lambda: segment(naive, "equity"), lambda: trade_date(naive), lambda: trade_date(date(2026, 12, 8))):
        with pytest.raises(ValueError, match="timezone-aware"):
            call()
    with pytest.raises(ValueError, match="instrument class"):
        segment(_et("2026-12-08 12:00"), "future")
    with pytest.raises(ValueError, match="clock"):
        trade_date(_et("2026-12-08 12:00"), "utc")
