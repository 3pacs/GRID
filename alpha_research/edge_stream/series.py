"""Daily GRID series a daily-signal family reads, as GRID held them at an instant.

A daily-signal family (``kind == "daily"``, e.g. DP1, SK1, SK2) decides at a fixed time on
each session from daily closes and from series GRID stores (FINRA short-volume ratios, Cboe
SKEW, the Cboe equity put/call ratio). Those series arrive late and irregularly: on
2026-12-09 FINRA's ratio for 12-08 was first pulled at 22:48 UTC, after the next session's
close, and Cboe's SKEW for 12-08 at 14:48 UTC the next morning, after the open. So a value
counts on a decision day only if GRID had pulled it by the decision instant:
:func:`store.observations.read_window_known_at` with ``as_of_ts`` (pull evidence only, the
latest vintage pulled by then). A re-pull or a late backfill after the instant never reaches
the decision.

This module is in ``families.EVALUATION_MODULES``: what it admits decides a verdict, so a
change to it abandons an open daily-signal registration instead of judging it on other data.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Protocol

from .data import SourceError

Obs = tuple  # (obs_date ISO string, value)
FullObs = tuple  # (obs_date ISO string, value, pulled_at UTC ISO string or None): the vintage a decision read


class SeriesSource(Protocol):
    def ready(self) -> str | None:
        """``None`` when the source can be read, else why not (the cycle defers, seals nothing)."""

    def known(self, series_id: str, source: str, start: date, cutoff: datetime) -> list[Obs]:
        """Observations of ``series_id`` dated ``start``..``cutoff``'s date that GRID had pulled by
        ``cutoff`` (timezone-aware), oldest first, one per date (the latest vintage pulled by then)."""

    def known_full(self, series_id: str, source: str, start: date, cutoff: datetime) -> list[FullObs]:
        """As :meth:`known`, each observation with the pull instant of the vintage read (for the manifest)."""


def _utc(cutoff: datetime) -> datetime:
    if cutoff.utcoffset() is None:
        raise ValueError("cutoff must be timezone-aware")
    return cutoff.astimezone(timezone.utc)


class StaticSeriesSource:
    """For tests and dry runs: ``{series_id: [(obs_date, value, first_pull_utc_iso), ...]}``.
    A value is known from its pull instant on (one vintage per date)."""

    def __init__(self, rows: dict[str, list[tuple[str, float, str]]], why_not_ready: str | None = None) -> None:
        self._rows = rows
        self._why = why_not_ready

    def ready(self) -> str | None:
        return self._why

    def known(self, series_id: str, source: str, start: date, cutoff: datetime) -> list[Obs]:
        return [(d, v) for d, v, _ in self.known_full(series_id, source, start, cutoff)]

    def known_full(self, series_id: str, source: str, start: date, cutoff: datetime) -> list[FullObs]:
        cut = _utc(cutoff)
        out = []
        for d, v, pulled in sorted(self._rows.get(series_id, [])):
            if start.isoformat() <= d <= cut.date().isoformat() and datetime.fromisoformat(pulled) <= cut:
                out.append((d, float(v), datetime.fromisoformat(pulled).astimezone(timezone.utc).isoformat()))
        return out


class GridSeriesSource:
    """griddb ``raw_series`` through ``store.observations`` (SUCCESS rows only, one source, PIT at an
    instant). Reads are cached per (series, source, start, cutoff) for the life of the object."""

    def __init__(self, engine_factory=None) -> None:
        self._engine_factory = engine_factory
        self._engine = None
        self._why: str | None = None
        self._cache: dict[tuple, list[FullObs]] = {}

    def _get_engine(self):
        if self._engine is None:
            factory = self._engine_factory
            if factory is None:
                from db import get_engine as factory  # GRID's engine; imported late so tests need no DB
            self._engine = factory()
        return self._engine

    def ready(self) -> str | None:
        if self._why is None:
            try:
                from sqlalchemy import text

                with self._get_engine().connect() as conn:
                    conn.execute(text("SELECT 1"))
            except Exception as exc:  # no DB: the cycle defers daily families, seals nothing
                self._why = f"griddb not readable: {type(exc).__name__}"
                return self._why
            self._why = ""
        return self._why or None

    def known(self, series_id: str, source: str, start: date, cutoff: datetime) -> list[Obs]:
        return [(d, v) for d, v, _ in self.known_full(series_id, source, start, cutoff)]

    def known_full(self, series_id: str, source: str, start: date, cutoff: datetime) -> list[FullObs]:
        from store.observations import read_window_known_at

        cut = _utc(cutoff)
        key = (series_id, source, start.isoformat(), cut.isoformat())
        if key not in self._cache:
            try:
                with self._get_engine().connect() as conn:
                    rows = read_window_known_at(conn, series_id, as_of=cut.date(), lag=None, source=source,
                                                start=start, as_of_ts=cut, id_tiebreak=True)
            except Exception as exc:
                raise SourceError(f"{series_id}: {type(exc).__name__}: {exc}") from exc
            self._cache[key] = [(o.obs_date.isoformat(), float(o.value),
                                 o.pull_timestamp.astimezone(timezone.utc).isoformat() if o.pull_timestamp else None)
                                for o in rows]
        return list(self._cache[key])
