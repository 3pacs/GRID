"""Receipt-aware ETF flow evidence for the flow map.

``ETF_FLOW:<ticker>:5d`` rows in ``raw_series`` can carry more than one
vintage of a date: the writer revises a recent date whose value changed, and
it stores a date no earlier than the day after it. The materialized
``etf_flows`` table (and the ``dollar_flows`` rows derived from the same
series) keep only the newest value, with no record of when it was received:
they are current views.

A flow map built for a past ``as_of`` must not read a current view, or a
later correction leaks into the past (Codex review 6084431576: 403 first seen
on 20 November, corrected to 490 on the 24th, re-materialized, came back as
490 for ``as_of`` = 20 November). Every builder that takes ``as_of`` goes
through here for a past date:

* ``known_5d_flows`` reads the raw series through
  ``store.etf_flow_windows.read_etf_flow_window`` (the one ETF-flow window
  read, over ``store.observations.read_window_known_at``) with pull evidence
  only: the newest vintage pulled by the end of the UTC day ``as_of``; a date
  first received later is not returned.
* ``is_historical`` says when that is required. On or after today's UTC date
  a builder may keep reading its current view.

Since slice F PR 2 the market and crypto layers' ETF nodes read
``store.etf_flow_windows.read_etf_flow_span`` for every ``as_of`` (one value
per ETF, never a sum of overlapping windows) and no current view at all;
``RAW_SOURCE`` and ``utc_today`` remain shared from here.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime, timezone
from typing import Any

from store.etf_flow_windows import read_etf_flow_window
from store.observations import Observation

RAW_SOURCE = "raw_series:ETF_FLOW:*:5d"


def _utc_today() -> date:
    """Today's UTC date. One name so a test can set it."""
    return datetime.now(timezone.utc).date()


def utc_today() -> date:
    """The flow map's default ``as_of``, on the clock ``is_historical`` uses.

    A builder that defaulted to ``date.today()`` would, on a host whose local
    date is behind UTC, hand its own default to ``is_historical`` as a past
    date and withhold today's view.
    """
    return _utc_today()


def is_historical(as_of: date) -> bool:
    """True when ``as_of`` is a past date: current views must not be read."""
    return as_of < _utc_today()


def known_5d_flows(
    conn: Any,
    as_of: date,
    start: date,
    tickers: Iterable[str] | None = None,
) -> dict[str, list[Observation]]:
    """5-day ETF flow observations in ``[start, as_of]`` held by the end of ``as_of``.

    Keyed by ticker, each list in date order. A ticker with nothing held by
    then is absent. ``tickers`` limits the read; default every ETF flow series.
    ``start`` is a calendar bound, kept so its callers' numbers do not change;
    the vintage rule is ``store.etf_flow_windows.VINTAGE_RULE``.
    """
    window = read_etf_flow_window(
        conn, as_of=as_of, metric="5d", start=start,
        tickers=None if tickers is None else list(tickers),
    )
    return window.observations()
