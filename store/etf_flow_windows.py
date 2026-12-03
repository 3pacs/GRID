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
(``analysis.money_flow_engine.etf_flow_evidence.known_5d_flows``), and for
``intelligence.dollar_flows._normalize_etf_flows``, which restates per-date rows
over the same calendar window as every other ``dollar_flows`` source; new
readers use ``sessions``. Either way no host clock is read: ``as_of`` is required.

One span, one value per ETF (owner decision Q2, 2026-12-03)
------------------------------------------------------------
The stored values are rolling sums, so adding the 5d values of consecutive
dates counts each session up to five times. A reader asking for "the flow
over a span" gets each ETF's **latest** value of one metric instead
(:func:`read_etf_flow_span`): a span of up to 5 sessions ("last week") reads
the latest ``5d``; a longer span reads the latest ``20d``. The latest value
must be dated inside the metric's own session count before ``as_of`` (5 or
20 sessions), so a writer that stopped is absent, not stale. A span longer
than 20 sessions is represented by its last 20 (``covers_sessions``).
:func:`sessions_in_span` turns a calendar lookback into a session count.

This module reads only; it never writes.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text

from ingestion.market_calendar import is_market_open
from store.observations import Observation, known_at_cutoff, read_window_known_at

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

SPAN_RULE = (
    "one value per ETF: the latest 5d value for a span of up to 5 sessions, the latest 20d value "
    "for a longer span; dated within that metric's own 5 or 20 sessions before as_of"
)

# Upper bound on a session count (about eight years), so a wrong argument fails
# instead of walking the calendar back indefinitely.
_MAX_SESSIONS = 2000
# The same bound for a calendar lookback.
_MAX_SPAN_DAYS = 2920
# The session count each span metric covers.
_METRIC_SESSIONS: Mapping[str, int] = {"5d": 5, "20d": 20}


def series_id(ticker: str, metric: str) -> str:
    """``ETF_FLOW:<TICKER>:<metric>``, as the writer stores it."""
    _check_metric(metric)
    return f"ETF_FLOW:{ticker}:{metric}"


def _check_metric(metric: str) -> None:
    if metric not in METRICS:
        raise ValueError(f"unknown ETF flow metric {metric!r}; expected one of {METRICS}")


def _check_sessions(sessions: Any) -> None:
    """``sessions`` is a plain ``int`` in ``[1, _MAX_SESSIONS]``: not a bool, float or string."""
    if isinstance(sessions, bool) or not isinstance(sessions, int):
        raise ValueError(f"sessions must be an int, got {type(sessions).__name__} {sessions!r}")
    if not 1 <= sessions <= _MAX_SESSIONS:
        raise ValueError(f"sessions must be between 1 and {_MAX_SESSIONS}, got {sessions}")


def session_window_start(as_of: date, sessions: int) -> date:
    """The first exchange session of the ``sessions`` sessions ending on or before ``as_of``."""
    _check_sessions(sessions)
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

    Every argument is checked before the calendar is walked or the database
    read, so a bad one raises ``ValueError`` whatever the data holds: an empty
    ``tickers``, ETFs with no series and a populated window are refused alike.
    ``as_of_ts`` follows :func:`store.observations.known_at_cutoff`, the rule
    the per-series read applies.

    Raises :class:`store.observations.MixedSourceError` if a series' held rows
    come from more than one source: the writer is the only source.
    """
    _check_metric(metric)
    if (sessions is None) == (start is None):
        raise ValueError("give exactly one of sessions= or start=")
    if sessions is not None:
        _check_sessions(sessions)
    known_at_cutoff(as_of, as_of_ts)
    if isinstance(tickers, str):
        raise ValueError("tickers must be an iterable of tickers, not one string")
    asked = None if tickers is None else tuple(tickers)

    window_start = session_window_start(as_of, sessions) if sessions is not None else start

    if asked is None:
        series_ids = _discover_series(conn, metric, window_start, as_of)
    else:
        series_ids = [series_id(ticker, metric) for ticker in asked]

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


# ── One value per ETF over a span (Q2) ─────────────────────────────────────


def _check_days(days: Any) -> None:
    if isinstance(days, bool) or not isinstance(days, int):
        raise ValueError(f"days must be an int, got {type(days).__name__} {days!r}")
    if not 1 <= days <= _MAX_SPAN_DAYS:
        raise ValueError(f"days must be between 1 and {_MAX_SPAN_DAYS}, got {days}")


def sessions_in_span(as_of: date, days: int) -> int:
    """Exchange sessions in the calendar span ``(as_of - days, as_of]``, at least 1.

    A span that holds no session (one weekend day) counts as one: it stands
    for the latest session before it.
    """
    _check_days(days)
    return max(1, sum(1 for back in range(days) if is_market_open(as_of - timedelta(days=back))))


def span_metric(sessions: int) -> str:
    """The metric that stands for a span of ``sessions`` sessions: ``5d`` up to 5, else ``20d``."""
    _check_sessions(sessions)
    return "5d" if sessions <= _METRIC_SESSIONS["5d"] else "20d"


@dataclass(frozen=True)
class EtfFlowSpan:
    """Each ETF's one value for a span of ``span_sessions`` sessions ending at ``as_of``."""

    as_of: date
    as_of_ts: datetime | None
    span_sessions: int
    metric: str
    unit: str
    covers_sessions: int
    window_start: date
    vintage_rule: str
    rule: str
    latest: Mapping[str, EtfFlowValue] = field(default_factory=dict)

    def total(self) -> float | None:
        """The sum over ETFs of their one value (``None`` when no ETF has one). Same unit."""
        return sum(v.value for v in self.latest.values()) if self.latest else None


def read_etf_flow_span(
    conn: Any,
    *,
    as_of: date,
    sessions: int,
    tickers: Iterable[str] | None = None,
    as_of_ts: datetime | None = None,
) -> EtfFlowSpan:
    """Each ETF's flow over the ``sessions`` sessions ending on or before ``as_of`` (:data:`SPAN_RULE`).

    The metric is :func:`span_metric`; the value is the ETF's latest one held
    (:data:`VINTAGE_RULE`) and dated within that metric's own 5 or 20 sessions
    before ``as_of``. Arguments are checked as :func:`read_etf_flow_window`
    checks them, before any read.
    """
    metric = span_metric(sessions)
    covers = _METRIC_SESSIONS[metric]
    window = read_etf_flow_window(
        conn, as_of=as_of, metric=metric, sessions=covers, tickers=tickers, as_of_ts=as_of_ts,
    )
    return EtfFlowSpan(
        as_of=as_of,
        as_of_ts=as_of_ts,
        span_sessions=sessions,
        metric=metric,
        unit=window.unit,
        covers_sessions=covers,
        window_start=window.start,
        vintage_rule=window.vintage_rule,
        rule=SPAN_RULE,
        latest=window.latest(),
    )


# ── The payload of the vintage a value was read from ───────────────────────

_PAYLOAD_SQL = (
    "SELECT r.obs_date, r.pull_timestamp, r.id, r.raw_payload FROM raw_series r "
    "JOIN source_catalog sc ON sc.id = r.source_id "
    "WHERE r.series_id = :sid AND r.pull_status = 'SUCCESS' AND r.value IS NOT NULL "
    "AND r.obs_date >= :lo AND r.obs_date <= :hi"
)


def _utc_instant(ts: Any) -> datetime | None:
    if ts is None:
        return None
    if not isinstance(ts, datetime):
        try:
            ts = datetime.fromisoformat(str(ts))
        except ValueError:
            return None
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


def _as_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _payload_dict(raw: Any) -> dict[str, Any]:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return {}
    return raw if isinstance(raw, dict) else {}


def read_etf_flow_payloads(conn: Any, values: Iterable[EtfFlowValue]) -> dict[tuple[str, date], dict[str, Any]]:
    """The ``raw_payload`` of the exact vintage each value was read from, keyed ``(series_id, obs_date)``.

    The vintage is the one :data:`VINTAGE_RULE` chose: SUCCESS, the value's
    own ``pull_timestamp``, the highest ``raw_series.id`` at that instant. A
    payload that is not a JSON object reads as ``{}``.
    """
    by_series: dict[str, list[EtfFlowValue]] = {}
    for value in values:
        by_series.setdefault(value.observation.series_id, []).append(value)

    out: dict[tuple[str, date], dict[str, Any]] = {}
    for sid, held in by_series.items():
        dates = [v.obs_date for v in held]
        rows = conn.execute(text(_PAYLOAD_SQL), {"sid": sid, "lo": min(dates), "hi": max(dates)}).fetchall()
        best: dict[tuple[date, datetime | None], tuple[int, Any]] = {}
        for obs_date, pull_ts, row_id, raw_payload in rows:
            key = (_as_date(obs_date), _utc_instant(pull_ts))
            if key not in best or int(row_id) > best[key][0]:
                best[key] = (int(row_id), raw_payload)
        for value in held:
            found = best.get((value.obs_date, _utc_instant(value.pull_timestamp)))
            out[(sid, value.obs_date)] = _payload_dict(found[1]) if found else {}
    return out
