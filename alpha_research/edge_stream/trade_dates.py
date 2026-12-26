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

from datetime import date, datetime, timedelta, timezone

from .data import ET, PolygonDailySource, PolygonMinuteSource, SourceError

#: The first trade date whose daily bar is stamped on the evening before.
EVENING_STAMP_FROM = date(2026, 12, 7)
#: Names this dating rule in the cache, so bars cached under the old dates are dropped exactly once.
DATING_RULE = "trade-date/1"


def trade_date(t_ms: int) -> date:
    """The trade date of a daily bar stamped ``t_ms``. A stamp of any other form is refused, never guessed."""
    at = datetime.fromtimestamp(t_ms / 1000, tz=timezone.utc).astimezone(ET)
    clock = (at.hour, at.minute, at.second, at.microsecond)
    if clock == (0, 0, 0, 0):
        day = at.date()
    elif clock == (21, 0, 0, 0) and at.date() + timedelta(days=1) >= EVENING_STAMP_FROM:
        day = at.date() + timedelta(days=1)
    else:
        raise SourceError(f"daily bar stamped {at.isoformat()}: neither midnight nor the evening before its date")
    if day.weekday() > 4:
        raise SourceError(f"daily bar stamped {at.isoformat()} falls on a weekend ({day})")
    return day


def restate(results: list[dict]) -> list[dict]:
    """The vendor's daily bars with ``t`` at midnight ET of the trade date; nothing else is touched."""
    out, seen = [], set()
    for r in results:
        day = trade_date(r["t"])
        if day in seen:
            raise SourceError(f"two daily bars for {day}")
        seen.add(day)
        midnight = datetime(day.year, day.month, day.day, tzinfo=ET)
        out.append({**r, "t": int(midnight.timestamp() * 1000)})
    return out


class _RestatedDaily:
    """The minute source as ``PolygonDailySource`` uses it (cache, clock, request), daily answers restated."""

    def __init__(self, minute: PolygonMinuteSource) -> None:
        self._source = minute

    @property
    def now(self) -> datetime | None:
        return self._source.now

    def _db(self):
        return self._source._db()

    def _get(self, path: str) -> dict:
        body = self._source._get(path)
        return {**body, "results": restate(body.get("results") or [])}


class TradeDatedDailySource(PolygonDailySource):
    """``PolygonDailySource`` over restated bars. Rows it cached under the old dates are dropped once."""

    def __init__(self, minute: PolygonMinuteSource) -> None:
        super().__init__(_RestatedDaily(minute))
        with minute._db() as db:
            db.execute("CREATE TABLE IF NOT EXISTS daily_dating (rule TEXT PRIMARY KEY, applied_at TEXT)")
            if db.execute("SELECT 1 FROM daily_dating WHERE rule = ?", (DATING_RULE,)).fetchone() is None:
                # ``end`` is exclusive: a row ending on the first evening-stamped date holds no such bar
                db.execute("DELETE FROM daily WHERE end > ?", (EVENING_STAMP_FROM.isoformat(),))
                db.execute("INSERT OR IGNORE INTO daily_dating VALUES (?, ?)",
                           (DATING_RULE, datetime.now(timezone.utc).isoformat()))
