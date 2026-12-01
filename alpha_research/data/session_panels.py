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
  ``now`` (``evaluation.prices.us_listed_close_boundary``, 17:00 New York).
* :func:`completed_utc_days`: calendar days that ended (UTC) before ``now``.
* :func:`latest_cross_section`: each ticker's newest value within the last
  rows, with the date it describes, so a close that lands later than its
  peers (SPY) is still ranked from its own last completed session.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import pandas as pd

from evaluation.prices import us_listed_close_boundary
from ingestion.market_calendar import is_market_open

#: A column with at least this many values on non-XNYS dates in the panel is a
#: continuous (24/7 or Sunday-bar) instrument. Three, not one, so a single
#: stray weekend row on a stock does not move it out of the equity universe.
CONTINUOUS_MIN_OFF_SESSION_PRINTS = 3

#: How many rows back :func:`latest_cross_section` may reach for a ticker
#: whose newest row is blank: one session (a close that lands after its peers').
DEFAULT_MAX_LAG_ROWS = 1


def _day(stamp: object) -> date:
    return stamp.date() if hasattr(stamp, "date") else stamp  # type: ignore[return-value]


def split_by_trading_calendar(prices: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """``(equities, continuous)``: the panel's columns by whether they print off the XNYS calendar.

    Both keep every row of ``prices``; callers cut rows with the functions below.
    """
    if prices.empty:
        return prices.copy(), prices.copy()
    off_session = [not is_market_open(_day(stamp)) for stamp in prices.index]
    off_counts = prices.loc[off_session].notna().sum() if any(off_session) else pd.Series(0, index=prices.columns)
    continuous = [col for col in prices.columns if int(off_counts.get(col, 0)) >= CONTINUOUS_MIN_OFF_SESSION_PRINTS]
    equities = [col for col in prices.columns if col not in continuous]
    return prices[equities], prices[continuous]


def completed_equity_sessions(prices: pd.DataFrame, now: datetime) -> pd.DataFrame:
    """Rows that are XNYS sessions whose close is complete at ``now``.

    Weekends, holidays and today's session before 17:00 New York are dropped,
    whatever partial values they hold. A completed session with no closes at
    all stays (all NaN): an outage is a gap, not a reason to compute returns
    across two sessions as if they were adjacent.
    """
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    keep = []
    for stamp in prices.index:
        boundary = us_listed_close_boundary(_day(stamp))
        keep.append(boundary is not None and boundary <= now)
    return prices.loc[keep]


def completed_utc_days(prices: pd.DataFrame, now: datetime) -> pd.DataFrame:
    """Rows dated before ``now``'s UTC day: daily bars of 24/7 instruments that have ended."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    today = now.astimezone(timezone.utc).date()
    return prices.loc[[_day(stamp) < today for stamp in prices.index]]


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
