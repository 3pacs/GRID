"""Trading-calendar views of a mixed price panel for cross-sectional signals.

``build_price_panel`` returns one dates x tickers panel holding US-listed
equities and ETFs beside instruments that print every day (crypto, and
futures with Sunday bars). Before 2026-12-01 the factor signals published by
``alpha_research.adapters.signal_adapter`` ran on that panel as it stood and
ranked only its last row. Equities have no close on a weekend, a market
holiday or a session still in progress, while those instruments do, so:

* ``pct_change(fill_method=None)`` gave every equity a NaN return on the
  first session after a weekend or holiday, and on any row a 24/7 print
  created for a day with no equity close;
* the last row was usually "today" (a 24/7 print or a partial intraday
  value), so equities were blank there and dropped from the ranking.

Measured on production 2026-12-01 (read-only): the registry held directional
``dual_horizon_equity`` rows for 131 tickers on 11-24..11-26 and for the 20
crypto tickers alone on 11-23 (a Monday) and every day from 11-27 (the day
after Thanksgiving) through 12-01. SPY never appeared: ``spy_full`` is written
only from the receipted close, so it was blank on every in-progress row on
which other tickers already carried a partial value.

This module splits the panel by calendar and keeps only rows whose prices are
final at the decision instant:

* :func:`split_by_trading_calendar`: equities (no prints off the XNYS
  calendar) versus continuous instruments.
* :func:`completed_equity_sessions`: XNYS sessions whose close is complete at
  ``now`` (17:00 New York receipt-completeness policy; not the exchange close).
* :func:`completed_utc_days`: calendar days that ended (UTC) before ``now``.
* :func:`latest_cross_section`: each ticker's newest value within the last
  rows, with the date it describes, so a close that lands later than its
  peers (SPY) is still ranked from its own last completed session.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from zoneinfo import ZoneInfo

import pandas as pd

from analysis.factory_session_calendar import FactoryCalendar, PINS
from evaluation.prices import US_CLOSE_COMPLETE_AFTER

#: A column with at least this many values on non-XNYS dates in the panel is a
#: continuous (24/7 or Sunday-bar) instrument. Three, not one, so a single
#: stray weekend row on a stock does not move it out of the equity universe.
CONTINUOUS_MIN_OFF_SESSION_PRINTS = 3

#: How many rows back :func:`latest_cross_section` may reach for a ticker
#: whose newest row is blank: one session (a close that lands after its peers').
DEFAULT_MAX_LAG_ROWS = 1


def _day(stamp: object) -> date:
    return stamp.date() if hasattr(stamp, "date") else stamp  # type: ignore[return-value]


@lru_cache(maxsize=1)
def _xnys_calendar() -> FactoryCalendar:
    return FactoryCalendar(pins=PINS)


def split_by_trading_calendar(prices: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """``(equities, continuous)``: the panel's columns by whether they print off the XNYS calendar.

    Both keep every row of ``prices``; callers cut rows with the functions below.
    """
    if prices.empty:
        return prices.copy(), prices.copy()
    off_session = [_xnys_calendar().for_day(_day(stamp).isoformat()) is None for stamp in prices.index]
    off_counts = prices.loc[off_session].notna().sum() if any(off_session) else pd.Series(0, index=prices.columns)
    continuous = [col for col in prices.columns if int(off_counts.get(col, 0)) >= CONTINUOUS_MIN_OFF_SESSION_PRINTS]
    equities = [col for col in prices.columns if col not in continuous]
    return prices[equities], prices[continuous]


def _on_completed_spine(prices: pd.DataFrame, days: list[date]) -> pd.DataFrame:
    """Preserve observation date labels, including known-but-missing dates."""
    labeled = prices.copy(deep=False)
    labeled.index = pd.DatetimeIndex([_day(stamp) for stamp in prices.index], name=prices.index.name)
    if not labeled.index.is_unique:
        raise ValueError("price panel has duplicate observation dates")
    return labeled.reindex(pd.DatetimeIndex(days, name=prices.index.name))


def completed_equity_sessions(prices: pd.DataFrame, now: datetime) -> pd.DataFrame:
    """Reindex to XNYS sessions completed at the decision instant.

    The exchange calendar, not the last vendor date, sets the right edge.
    An omitted session, including the latest one, occupies a NaN row and
    consumes one session of lag. Off-calendar or in-progress prints never
    enter the result. Use the existing 17:00 New York data-eligibility gate,
    including on early closes; it is not the actual exchange close time.
    """
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    if not len(prices.index):
        return prices.copy()
    start = min(_day(stamp) for stamp in prices.index)
    end = now.astimezone(ZoneInfo("America/New_York")).date()
    calendar = _xnys_calendar()
    calendar.validate_window(start.isoformat(), end.isoformat())
    days = []
    for n in range((end - start).days + 1):
        day = start + timedelta(days=n)
        admission = datetime.combine(day, US_CLOSE_COMPLETE_AFTER, tzinfo=ZoneInfo("America/New_York"))
        if admission <= now and calendar.for_day(day.isoformat()) is not None:
            days.append(day)
    return _on_completed_spine(prices, days)


def completed_utc_days(prices: pd.DataFrame, now: datetime) -> pd.DataFrame:
    """Reindex continuous instruments to ended UTC days, leaving NaN gaps."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    if not len(prices.index):
        return prices.copy()
    start = min(_day(stamp) for stamp in prices.index)
    today = now.astimezone(timezone.utc).date()
    days = [start + timedelta(days=i) for i in range((today - start).days)]
    return _on_completed_spine(prices, days)


def latest_cross_section(
    signal_panel: pd.DataFrame, max_lag_rows: int = DEFAULT_MAX_LAG_ROWS,
) -> tuple[pd.Series, pd.Series]:
    """Each ticker's newest non-NaN value within the last ``max_lag_rows + 1`` rows.

    Returns ``(values, dates)`` indexed by ticker; ``dates`` is the row date
    each value describes. ``max_lag_rows=0`` is the old behaviour: the last
    row alone.
    """
    if signal_panel.empty:
        empty = pd.Series(dtype=float)
        return empty, pd.Series(dtype=object)
    tail = signal_panel.iloc[-(max(0, int(max_lag_rows)) + 1):]
    values: dict[str, float] = {}
    dates: dict[str, date] = {}
    for col in tail.columns:
        series = tail[col].dropna()
        if len(series):
            values[col] = float(series.iloc[-1])
            dates[col] = _day(series.index[-1])
    return pd.Series(values, dtype=float), pd.Series(dates, dtype=object)
