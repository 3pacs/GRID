"""ETF flow over a window: the one read of the ``ETF_FLOW:<T>:{5d,20d,accel}`` series.

What the series are
-------------------
``ingestion/altdata/institutional_flows.py`` (the only writer) stores, per ETF
and New York session date ``d``:

* ``5d``    — the sum of ``Close x Volume`` over the 5 sessions ending ``d``;
* ``20d``   — the same over 20 sessions;
* ``accel`` — ``5d(d)`` minus the ``5d`` five sessions earlier.

``Close`` is yfinance's adjusted close (``auto_adjust=True``). The quantity is
**unsigned dollar volume**: how much traded, not which way money moved. There
is no NAV or creation/redemption data behind it. Every value this module
returns carries that unit by name (:data:`UNITS`), so no caller can mistake
it for a signed flow or mix it with ``dollar_flows.amount_usd``, which stores
a scaled (x0.003) estimate under a different contract.

The vintage rule
----------------
``raw_series`` keeps every vintage: the writer re-stores a recent date when its
value changed. One rule picks the value of a date, for every caller:

* ``pull_status = 'SUCCESS'`` only;
* the newest vintage, ties on ``pull_timestamp`` broken by the higher
  ``raw_series.id``;
* known by the end of the UTC day ``as_of`` (pulled by then), or, with
  ``as_of_ts``, pulled at or before that instant. A date first received
  later is not returned, and a later revision does not replace what was held.

On production's DDL two vintages of one date from one source cannot share a
``pull_timestamp`` (``uq_raw_series_composite``), and rows from a second
source make the read fail closed (``MixedSourceError``); the id tiebreak makes
the rule total wherever neither holds (test fixtures, a future DDL).

That is :func:`store.observations.read_window_known_at` with ``lag=None`` (pull
evidence only) and ``id_tiebreak=True``; this module adds the window, the ETF
discovery and the unit, and owns no SQL for the values themselves.

The window
----------
``sessions=N`` counts New York exchange sessions
(:mod:`ingestion.market_calendar`): the window ends at ``as_of`` and starts at
the ``N``-th most recent session on or before it, so a holiday or weekend does
not shorten it. ``start=`` is a calendar lower bound kept for readers that
already bounded their read by calendar days and must return the same numbers
(``analysis.money_flow_engine.etf_flow_evidence.known_5d_flows``); new readers
use ``sessions``. Either way no host clock is read: ``as_of`` is required.

This module reads only; it never writes.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any

from sqlalchemy import text

from ingestion.market_calendar import is_market_open
from store.observations import Observation, read_window_known_at

METRICS: tuple[str, ...] = ("5d", "20d", "accel")

UNITS: Mapping[str, str] = {
    "5d": "unsigned dollar volume (USD, adjusted close x volume, 5 sessions)",
    "20d": "unsigned dollar volume (USD, adjusted close x volume, 20 sessions)",
    "accel": "change in 5-session unsigned dollar volume (USD, 5d minus the 5d five sessions earlier)",
}

VINTAGE_RULE = (
    "SUCCESS only; newest pull_timestamp, ties by highest raw_series id; "
    "pulled by the end of UTC day as_of (or at/before as_of_ts)"
)

# Upper bound on a session count (about eight years), so a wrong argument fails
# instead of walking the calendar back indefinitely.
_MAX_SESSIONS = 2000


def series_id(ticker: str, metric: str) -> str:
    """``ETF_FLOW:<TICKER>:<metric>``, as the writer stores it."""
    _check_metric(metric)
    return f"ETF_FLOW:{ticker}:{metric}"


def _check_metric(metric: str) -> None:
    if metric not in METRICS:
        raise ValueError(f"unknown ETF flow metric {metric!r}; expected one of {METRICS}")


def session_window_start(as_of: date, sessions: int) -> date:
    """The first exchange session of the ``sessions`` sessions ending on or before ``as_of``."""
    if not 1 <= sessions <= _MAX_SESSIONS:
        raise ValueError(f"sessions must be between 1 and {_MAX_SESSIONS}, got {sessions}")
    day = as_of
    found = 0
    while True:
        if is_market_open(day):
            found += 1
            if found == sessions:
                return day
        day -= timedelta(days=1)


@dataclass(frozen=True)
class EtfFlowValue:
    """One ETF's value of one metric on one session date, with its unit and receipt."""

    ticker: str
    metric: str
    observation: Observation
    unit: str

    @property
    def value(self) -> float:
        return self.observation.value

    @property
    def obs_date(self) -> date:
        return self.observation.obs_date

    @property
    def known_at(self) -> date | None:
        """The UTC date the value was first held by (its pull), never later than ``as_of``."""
        return self.observation.known_at

    @property
    def pull_timestamp(self) -> datetime | None:
        return self.observation.pull_timestamp


@dataclass(frozen=True)
class EtfFlowWindow:
    """Every ETF's held values of one metric in ``[start, as_of]``, oldest first per ETF."""

    metric: str
    unit: str
    as_of: date
    as_of_ts: datetime | None
    start: date
    sessions: int | None
    vintage_rule: str
    by_ticker: Mapping[str, tuple[EtfFlowValue, ...]] = field(default_factory=dict)

    def latest(self) -> dict[str, EtfFlowValue]:
        """Each ETF's newest held date in the window. An ETF with nothing held is absent."""
        return {ticker: values[-1] for ticker, values in self.by_ticker.items() if values}

    def observations(self) -> dict[str, list[Observation]]:
        """The underlying observations per ETF (the shape ``read_window_known_at`` returns)."""
        return {ticker: [v.observation for v in values] for ticker, values in self.by_ticker.items()}


def _discover_series(conn: Any, metric: str, start: date, as_of: date) -> list[str]:
    """Every ``ETF_FLOW:*:<metric>`` series with a SUCCESS row dated in ``[start, as_of]``."""
    rows = conn.execute(
        text(
            "SELECT DISTINCT series_id FROM raw_series "
            "WHERE series_id LIKE :pattern AND obs_date >= :start AND obs_date <= :end "
            "AND pull_status = 'SUCCESS'"
        ),
        {"pattern": f"ETF_FLOW:%:{metric}", "start": start, "end": as_of},
    ).fetchall()
    return sorted(str(row[0]) for row in rows)


def read_etf_flow_window(
    conn: Any,
    *,
    as_of: date,
    metric: str = "5d",
    sessions: int | None = None,
    start: date | None = None,
    tickers: Iterable[str] | None = None,
    as_of_ts: datetime | None = None,
) -> EtfFlowWindow:
    """ETF flow values of ``metric`` held by the end of ``as_of`` over a window.

    Give exactly one of ``sessions`` (a count of New York exchange sessions
    ending on or before ``as_of``) or ``start`` (a calendar lower bound).
    ``tickers`` limits the read; by default every ETF with a SUCCESS row of
    ``metric`` dated in the window. ``as_of_ts`` (timezone-aware, before the
    end of ``as_of``'s UTC day) answers what was held at that instant.

    Raises :class:`store.observations.MixedSourceError` if a series' held rows
    come from more than one source: the writer is the only source.
    """
    _check_metric(metric)
    if sessions is not None and start is not None:
        raise ValueError("give exactly one of sessions= or start=")
    if as_of_ts is not None and as_of_ts.utcoffset() is None:
        raise ValueError("as_of_ts must be timezone-aware")
    if sessions is not None:
        window_start = session_window_start(as_of, sessions)
    elif start is not None:
        window_start = start
    else:  # neither bound given
        raise ValueError("give exactly one of sessions= or start=")

    if tickers is None:
        series_ids = _discover_series(conn, metric, window_start, as_of)
    else:
        series_ids = [series_id(ticker, metric) for ticker in tickers]

    unit = UNITS[metric]
    by_ticker: dict[str, tuple[EtfFlowValue, ...]] = {}
    for sid in series_ids:
        observations = read_window_known_at(
            conn, sid, as_of=as_of, lag=None, start=window_start, as_of_ts=as_of_ts, id_tiebreak=True,
        )
        if observations:
            ticker = sid.split(":")[1]
            by_ticker[ticker] = tuple(EtfFlowValue(ticker, metric, o, unit) for o in observations)

    return EtfFlowWindow(
        metric=metric,
        unit=unit,
        as_of=as_of,
        as_of_ts=as_of_ts,
        start=window_start,
        sessions=sessions,
        vintage_rule=VINTAGE_RULE,
        by_ticker=by_ticker,
    )
