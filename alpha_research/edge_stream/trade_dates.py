"""Daily bars filed under their trade date, whichever way the vendor stamps them.

Polygon (now Massive) stamped a daily bar at 00:00 ET of its date until overnight trading began. From the
2026-12-07 bar on, ``t`` is 21:00 ET on the evening *before* the bar's date (vendor docs, "custom bars"; read off
SPY on 2026-12-26: Monday 12-07's bar is stamped Sunday 12-06 21:00). ``data.PolygonDailySource`` takes the ET
calendar date of ``t``, so it files every such bar one day early. Open and close are still the regular session's,
and the request range already means trade dates, so the date is the only thing to put right.

``data.py`` is hashed into every open registration and must stay equal to the sealed tree's copy
(docs/reference/EDGE_STREAM.md, "What a tree does not freeze"). So this is the adapter that section asks for: it
restates ``t`` as midnight ET of the trade date in the vendor's *answer*, and the hashed source then runs as it is,
for the live families and for a sealed look alike. ``tests/test_edge_stream_trade_dates.py`` pins its bytes.
"""

from __future__ import annotations

import sqlite3
from datetime import date, datetime, timedelta, timezone

from .data import ET, NYSE_HOLIDAYS, PolygonDailySource, PolygonMinuteSource, SourceError

#: The first trade date whose daily bar is stamped on the evening before.
EVENING_STAMP_FROM = date(2026, 12, 7)
#: The corrected bars' own cache file, beside the minute bars'. ``bars.sqlite3`` keeps the rows filed under the old
#: dates; nothing here reads or changes them, so an older release running before or after this one cannot mix them in.
CACHE_NAME = "daily-trade-dates.sqlite3"


def trade_date(t_ms: int, otc: bool = False) -> date:
    """The trade date of a daily bar stamped ``t_ms``. The vendor documents three forms: midnight ET of the date before
    the change; from it on, 21:00 ET the evening before, and 08:00 ET of the date for a bar flagged ``otc``. Any other
    stamp, or a day the exchange was closed, is refused, never guessed."""
    at = datetime.fromtimestamp(t_ms / 1000, tz=timezone.utc).astimezone(ET)
    clock = (at.hour, at.minute, at.second, at.microsecond)
    if clock == (21, 0, 0, 0) and not otc:
        day, changed = at.date() + timedelta(days=1), True
    elif clock == (8, 0, 0, 0) and otc:
        day, changed = at.date(), True
    elif clock == (0, 0, 0, 0):
        day, changed = at.date(), False
    else:
        raise SourceError(f"daily bar stamped {at.isoformat()}: not a form the vendor documents")
    if changed != (day >= EVENING_STAMP_FROM):
        raise SourceError(f"daily bar stamped {at.isoformat()}: the wrong form for {day}")
    if day.weekday() > 4 or day.isoformat() in NYSE_HOLIDAYS:
        raise SourceError(f"daily bar stamped {at.isoformat()} falls on {day}, not a session")
    return day


def restate(results: list[dict]) -> list[dict]:
    """The vendor's daily bars with ``t`` at midnight ET of the trade date; nothing else is touched."""
    out, seen = [], set()
    for r in results:
        day = trade_date(r["t"], otc=r.get("otc") is True)
        if day in seen:
            raise SourceError(f"two daily bars for {day}")
        seen.add(day)
        midnight = datetime(day.year, day.month, day.day, tzinfo=ET)
        out.append({**r, "t": int(midnight.timestamp() * 1000)})
    return out


class _RestatedDaily:
    """The minute source as ``PolygonDailySource`` uses it (clock, request, cache), with the daily answers restated and
    the cache in its own file."""

    def __init__(self, minute: PolygonMinuteSource) -> None:
        self._source = minute
        self._cache = minute.cache_path.with_name(CACHE_NAME)

    @property
    def now(self) -> datetime | None:
        return self._source.now

    def _db(self) -> sqlite3.Connection:
        return sqlite3.connect(self._cache)

    def _get(self, path: str) -> dict:
        body = self._source._get(path)
        return {**body, "results": restate(body.get("results") or [])}


class TradeDatedDailySource(PolygonDailySource):
    """``PolygonDailySource`` over restated bars, cached apart from the rows filed under the old dates."""

    def __init__(self, minute: PolygonMinuteSource) -> None:
        super().__init__(_RestatedDaily(minute))
