"""Session segments and trade dates for 23-hour US equity trading.

Nasdaq and NYSE Arca began an overnight session on Sunday 2026-12-06 at 21:00 ET, whose trades carry the
next day's trade date. FINRA's Trade Reporting Facilities (TRFs, off-exchange prints) changed their trade
date the same evening, on another clock: 20:00 ET, on every calendar day (FINRA Regulatory Notice 26-25).
The two disagree from 20:00 to 21:00 ET and on every day the exchanges are closed.

Pure functions over the rule calendar in ``ingestion/market_calendar.py``. They live beside that file, not in
it, because its sha256 is part of the qualified forward-D1 versions (``docs/research/d1-qualified-versions.json``)
and any edit to it stops those producers.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from ingestion.market_calendar import is_market_open, market_close_time, next_trading_day

_NEW_YORK = ZoneInfo("America/New_York")

#: First trade date with an overnight session; that session opened at 21:00 ET the evening before.
OVERNIGHT_FIRST_TRADE_DATE = date(2026, 12, 7)

SEGMENT_OVERNIGHT = "overnight"      # 21:00 ET the evening before, to 04:00
SEGMENT_PRE = "pre"                  # 04:00 to 09:30
SEGMENT_RTH = "rth"                  # 09:30 to the regular close
SEGMENT_POST = "post"                # the regular close to 20:00 (17:00 after an early close)
SEGMENT_CLOSED = "closed"            # no equity session, the 20:00 to 21:00 pause included
SEGMENT_OUTSIDE_RTH = "outside_rth"  # options only

INSTRUMENT_EQUITY = "equity"
INSTRUMENT_EQUITY_OPTION = "equity_option"
INSTRUMENT_INDEX_ETF_OPTION = "index_etf_option"
#: How long after the equity close each options class keeps trading (16:15, or 13:15 after an early close).
_OPTION_CLOSE_LAG = {
    INSTRUMENT_EQUITY_OPTION: timedelta(0),
    INSTRUMENT_INDEX_ETF_OPTION: timedelta(minutes=15),
}

CLOCK_EXCHANGE = "exchange"
CLOCK_TRF = "trf"


def _new_york(ts: datetime) -> datetime:
    if not isinstance(ts, datetime) or ts.utcoffset() is None:
        raise ValueError("timezone-aware timestamp required")
    return ts.astimezone(_NEW_YORK)


def segment(ts: datetime, instrument_class: str) -> str:
    """The session segment ``ts`` falls in, one of the ``SEGMENT_*`` values. Intervals include their start.

    ``"equity"`` answers with every equity segment. The two options classes answer only ``"rth"`` or
    ``"outside_rth"``: early (07:30 ET) and global options hours apply to a list of classes that is not kept
    here, so "outside regular hours" does not mean "closed" for them.

    This is the clock, not the trade condition: a closing cross prints after 16:00:00 and reads ``"post"``.
    """
    local = _new_york(ts)
    day, clock = local.date(), local.time()
    close = datetime.combine(day, market_close_time(day)) if is_market_open(day) else None
    if instrument_class in _OPTION_CLOSE_LAG:
        if close is None:
            return SEGMENT_OUTSIDE_RTH
        end = (close + _OPTION_CLOSE_LAG[instrument_class]).time()
        return SEGMENT_RTH if time(9, 30) <= clock < end else SEGMENT_OUTSIDE_RTH
    if instrument_class != INSTRUMENT_EQUITY:
        raise ValueError(f"unknown instrument class: {instrument_class!r}")

    if clock >= time(21, 0):
        opens_for = day + timedelta(days=1)
        overnight = opens_for >= OVERNIGHT_FIRST_TRADE_DATE and is_market_open(opens_for)
        return SEGMENT_OVERNIGHT if overnight else SEGMENT_CLOSED
    if close is None:
        return SEGMENT_CLOSED
    if clock < time(4, 0):
        return SEGMENT_OVERNIGHT if day >= OVERNIGHT_FIRST_TRADE_DATE else SEGMENT_CLOSED
    if clock < time(9, 30):
        return SEGMENT_PRE
    if clock < close.time():
        return SEGMENT_RTH
    post_end = time(20, 0) if close.time() == time(16, 0) else time(17, 0)
    return SEGMENT_POST if clock < post_end else SEGMENT_CLOSED


def trade_date(ts: datetime, clock: str = CLOCK_EXCHANGE) -> date:
    """The trade date in force at ``ts`` on the exchanges' clock or on the TRFs'.

    ``"exchange"`` rolls at 21:00 ET and only ever names a trading day: from Friday 21:00 through the weekend
    it is the next session's date. ``"trf"`` rolls at 20:00 ET to the next calendar day, so it can name a
    Saturday, a Sunday or a holiday. Before 2026-12-06 neither rolls in the evening.

    This is GRID's own answer. A vendor's reported trade date is a separate fact: store it beside this one.
    """
    if clock not in (CLOCK_EXCHANGE, CLOCK_TRF):
        raise ValueError(f"unknown trade-date clock: {clock!r}")
    local = _new_york(ts)
    day, following = local.date(), local.date() + timedelta(days=1)
    rolls_at = time(21, 0) if clock == CLOCK_EXCHANGE else time(20, 0)
    if following >= OVERNIGHT_FIRST_TRADE_DATE and local.time() >= rolls_at:
        day = following
    return day if clock == CLOCK_TRF else next_trading_day(day)
