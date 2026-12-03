"""Recordable misses: which failures get a postmortem record. The one home of that rule.

A **Recordable miss** (GLOSSARY.md) is a failure the postmortem pipeline records:

* **Prediction**: a row of the visible Oracle view (``VISIBLE_ORACLE_PREDICTIONS``; Schwab
  private-use rows are never visible) with verdict ``miss``, a finite ``pnl_pct`` (a measured 0
  counts), a gradeable direction (CALL, PUT, BULLISH, BEARISH: the realized-outcome module's
  ``GRADEABLE_DIRECTIONS``), ``scored_at`` set, and an id outside AstroGrid (``astrogrid:%``).
* **Trade**: an ``options_recommendations`` row with outcome LOSS or EXPIRED and a finite
  ``actual_return`` (``|x| < 1e300``, compared in NUMERIC).

Before this module (2026-12-03) about ten places spelled that rule, and not the same way: the
parallel runner and the writer accepted AstroGrid, no selector checked the direction, and the
windows read ``date.today()`` or ``CURRENT_DATE``.

Interface (everything else is implementation):

* :func:`refusal` / :func:`is_recordable` -- the rule in Python, for one row.
* :class:`Window` -- which miss instants a caller asks about, always derived from an aware
  ``now``: ``since <= miss_at < before`` and ``miss_at <= now``. A miss is dated by its own
  instant: a prediction's ``scored_at``, a trade's ``closed_at``.
* :func:`population_sql` -- the rule in SQL, built once here: ``(from_where, params)`` for a
  source, a window and optionally "no postmortem yet". :func:`records_sql` joins the postmortem
  records to it (the batch's narration phase selects through it).
* :class:`MissStore` -- the seam the callers read the population through, with two adapters:
  :class:`PostgresMissStore` (the SQL above) and :class:`InMemoryMissStore` (plain rows and
  :func:`refusal`). PostgreSQL proves both select the same rows
  (``tests/test_miss_population_pg.py``).

Callers: ``intelligence.postmortem`` (the nightly batch selector and its waiting count,
``postmortem_coverage`` and the writer guard) and ``scripts/postmortem_backfill.py``.
``oracle/trace_evolver.py`` reads stored postmortems and scored predictions with its own
``dedup_keep`` filter; that is a reader's concern, not this rule.
"""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Protocol

from sqlalchemy import text
from sqlalchemy.engine import Engine

from evaluation.realized_outcomes import GRADEABLE_DIRECTION_SQL, GRADEABLE_DIRECTIONS
from store.options_provenance import (
    ORACLE_PRIVATE_USE_KEY,
    ORACLE_PRIVATE_USE_SCHWAB,
    VISIBLE_ORACLE_PREDICTIONS,
)

__all__ = [
    "ASTROGRID_ID_PREFIX",
    "FINITE_ACTUAL_RETURN_SQL",
    "FINITE_PNL_PCT_SQL",
    "PREDICTIONS",
    "PREDICTION_MISS_VERDICT",
    "SOURCES",
    "TRADES",
    "TRADE_FAILURE_OUTCOMES",
    "Candidate",
    "Coverage",
    "InMemoryMissStore",
    "MissStore",
    "PostgresMissStore",
    "Window",
    "finite_or_none",
    "is_recordable",
    "miss_at_of",
    "miss_at_sql",
    "population_sql",
    "records_sql",
    "refusal",
]

PREDICTIONS = "predictions"
TRADES = "trades"
SOURCES: tuple[str, ...] = (PREDICTIONS, TRADES)

ASTROGRID_ID_PREFIX = "astrogrid:"
PREDICTION_MISS_VERDICT = "miss"
TRADE_FAILURE_OUTCOMES: tuple[str, ...] = ("LOSS", "EXPIRED")
# Above this a stored return is not a return (and NaN/Infinity, which PostgreSQL orders above every
# finite NUMERIC, are excluded by the same comparison). The SQL twin is FINITE_ACTUAL_RETURN_SQL.
_MAX_ABS_RETURN = 1e300

# ── The rule in SQL ──────────────────────────────────────────────────────────────────────────────
#
# Fixed module constants only: no caller value is ever spliced into the text; every value is a
# bound parameter.

# In PostgreSQL NaN compares equal to itself, so NOT IN excludes it. A measured 0 stays.
_NON_FINITE_FLOAT8_SQL = "'NaN'::float8, 'Infinity'::float8, '-Infinity'::float8"
FINITE_PNL_PCT_SQL = "pnl_pct IS NOT NULL AND pnl_pct::float8 NOT IN (" + _NON_FINITE_FLOAT8_SQL + ")"
# options_recommendations.actual_return is unconstrained NUMERIC: compared in NUMERIC, never cast to
# float8 (a value such as 1e400 makes the cast raise and abort the whole selection).
FINITE_ACTUAL_RETURN_SQL = "actual_return IS NOT NULL AND ABS(actual_return) < 1e300"

_PREDICTION_FROM = "FROM " + VISIBLE_ORACLE_PREDICTIONS + " src"
_PREDICTION_RULE = (
    "src.verdict = '" + PREDICTION_MISS_VERDICT + "'"
    " AND src.pnl_pct IS NOT NULL AND src.pnl_pct::float8 NOT IN (" + _NON_FINITE_FLOAT8_SQL + ")"
    " AND src.direction IN " + GRADEABLE_DIRECTION_SQL
    + " AND src.scored_at IS NOT NULL"
    " AND src.id NOT LIKE '" + ASTROGRID_ID_PREFIX + "%'"
)
_TRADE_FROM = "FROM options_recommendations src"
_TRADE_RULE = (
    "src.outcome IN ('" + "', '".join(TRADE_FAILURE_OUTCOMES) + "')"
    " AND src.actual_return IS NOT NULL AND ABS(src.actual_return) < 1e300"
)


@dataclass(frozen=True)
class _SourceSql:
    from_sql: str
    rule_sql: str
    miss_at: str          # the column that dates the miss
    record_key: str       # the trade_postmortems column that points at the source row


_SQL: Mapping[str, _SourceSql] = {
    PREDICTIONS: _SourceSql(_PREDICTION_FROM, _PREDICTION_RULE, "src.scored_at", "prediction_id"),
    TRADES: _SourceSql(_TRADE_FROM, _TRADE_RULE, "src.closed_at", "trade_id"),
}
_UNRECORDED_SQL = {
    name: "NOT EXISTS (SELECT 1 FROM trade_postmortems tp_r WHERE tp_r." + s.record_key + " = src.id)"
    for name, s in _SQL.items()
}
_RECORDED_SQL = {
    name: "EXISTS (SELECT 1 FROM trade_postmortems tp_r WHERE tp_r." + s.record_key + " = src.id)"
    for name, s in _SQL.items()
}


def _source(source: str) -> _SourceSql:
    try:
        return _SQL[source]
    except KeyError:
        raise ValueError(f"unknown miss source {source!r}; expected one of {SOURCES}") from None


# ── The window: always from an aware now ─────────────────────────────────────────────────────────


def _aware(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be a timezone-aware datetime, got {value!r}")
    return value.astimezone(timezone.utc)


def _start_of_utc_day(day: date) -> datetime:
    return datetime.combine(day, time.min, timezone.utc)


@dataclass(frozen=True)
class Window:
    """The miss instants a caller asks about: ``since <= miss_at < before`` and ``miss_at <= now``.

    ``now`` is required and aware; there is no default clock here. A miss dated after ``now`` is
    never in a window (the postmortem store refuses a record written before its own miss, so such
    a row could only be selected again and again). ``since`` and ``before`` are optional.
    """

    now: datetime
    since: datetime | None = None
    before: datetime | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "now", _aware(self.now, "now"))
        if self.since is not None:
            object.__setattr__(self, "since", _aware(self.since, "since"))
        if self.before is not None:
            object.__setattr__(self, "before", _aware(self.before, "before"))

    @classmethod
    def last_days(cls, now: datetime, days: int) -> Window:
        """The ``days`` before ``now``, both ends inclusive: ``now - days <= miss_at <= now``."""
        if int(days) < 0:
            raise ValueError("days must be >= 0")
        now_utc = _aware(now, "now")
        return cls(now=now_utc, since=now_utc - timedelta(days=int(days)))

    @classmethod
    def between_dates(cls, now: datetime, *, on_or_after: date | None = None, before: date | None = None) -> Window:
        """Calendar-date bounds (the backfill's ``--scored-after`` / ``--scored-before``), as UTC days."""
        return cls(
            now=now,
            since=_start_of_utc_day(on_or_after) if on_or_after is not None else None,
            before=_start_of_utc_day(before) if before is not None else None,
        )

    def contains(self, miss_at: Any) -> bool:
        """True when ``miss_at`` is a known instant inside the window (fails closed on None)."""
        when = _as_utc(miss_at)
        if when is None or when > self.now:
            return False
        if self.since is not None and when < self.since:
            return False
        if self.before is not None and when >= self.before:
            return False
        return True

    def sql(self, column: str) -> tuple[str, dict[str, Any]]:
        """``" AND <column> ..."`` and its bound parameters. ``column`` is a module constant."""
        clause = " AND " + column + " <= :mp_now"
        params: dict[str, Any] = {"mp_now": self.now}
        if self.since is not None:
            clause += " AND " + column + " >= :mp_since"
            params["mp_since"] = self.since
        if self.before is not None:
            clause += " AND " + column + " < :mp_before"
            params["mp_before"] = self.before
        return clause, params


def population_sql(source: str, window: Window, *, unrecorded: bool = False) -> tuple[str, dict[str, Any]]:
    """``("FROM <rows> src WHERE <rule> AND <window>[ AND <no postmortem yet>]", params)``.

    The one place the recordable-miss rule is written in SQL. Callers add only their projection,
    ordering and limit (alias ``src``; the miss instant is :func:`miss_at_sql`).
    """
    s = _source(source)
    window_sql, params = window.sql(s.miss_at)
    sql = s.from_sql + " WHERE " + s.rule_sql + window_sql
    if unrecorded:
        sql += " AND " + _UNRECORDED_SQL[source]
    return sql, params


def records_sql(source: str, window: Window) -> tuple[str, dict[str, Any]]:
    """``("FROM trade_postmortems tp JOIN (<population>) pop ON ...", params)``: the postmortem
    records whose source row is a recordable miss of ``source`` inside ``window``.

    Built on :func:`population_sql`, so a record of an AstroGrid, non-gradeable, unscored or
    private-use source, or of a miss dated outside the window (after ``now`` included), is never
    joined. Callers add ``WHERE`` with their own record predicates (alias ``tp``) and may read
    ``pop.miss_at``.
    """
    s = _source(source)
    from_where, params = population_sql(source, window)
    sql = (
        "FROM trade_postmortems tp JOIN (SELECT src.id AS miss_id, " + s.miss_at + " AS miss_at "
        + from_where + ") pop ON pop.miss_id = tp." + s.record_key
    )
    return sql, params


def miss_at_sql(source: str) -> str:
    """The column (alias ``src``) that dates a miss of ``source``."""
    return _source(source).miss_at


# ── The rule in Python ───────────────────────────────────────────────────────────────────────────


def finite_or_none(value: Any) -> float | None:
    """``float(value)`` when it is a finite number, else None (missing, blank, bool or NaN/inf)."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _as_utc(value: Any) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    return None


def _hidden_private_use(flow_context: Any) -> bool:
    """The Python twin of the visible view's filter: hidden iff ``private_use`` is "schwab"."""
    return isinstance(flow_context, Mapping) and flow_context.get(ORACLE_PRIVATE_USE_KEY) == ORACLE_PRIVATE_USE_SCHWAB


def refusal(source: str, row: Mapping[str, Any]) -> str | None:
    """Why ``row`` is not a recordable miss of ``source``, or None when it is.

    ``row`` maps column names to values (a prediction: ``id``, ``verdict``, ``pnl_pct``,
    ``direction``, ``scored_at`` and, when the row was not read through the visible view,
    ``flow_context``; a trade: ``outcome`` and ``actual_return``). The window is not part of the
    rule; see :class:`Window`.
    """
    if source == PREDICTIONS:
        ident = row.get("id")
        if not isinstance(ident, str):
            return "no prediction id"
        if ident.startswith(ASTROGRID_ID_PREFIX):
            return "an AstroGrid prediction"
        if _hidden_private_use(row.get("flow_context")):
            return "a private-use prediction (not in the visible view)"
        if row.get("verdict") != PREDICTION_MISS_VERDICT:
            return f"verdict {row.get('verdict')!r} is not a miss"
        if finite_or_none(row.get("pnl_pct")) is None:
            return f"no finite recorded return (pnl_pct={row.get('pnl_pct')!r})"
        if row.get("direction") not in GRADEABLE_DIRECTIONS:
            return f"direction {row.get('direction')!r} is not gradeable"
        if row.get("scored_at") is None:
            return "not scored (scored_at is NULL)"
        return None
    if source == TRADES:
        if row.get("outcome") not in TRADE_FAILURE_OUTCOMES:
            return f"outcome {row.get('outcome')!r} is not a failure"
        value = finite_or_none(row.get("actual_return"))
        if value is None or abs(value) >= _MAX_ABS_RETURN:
            return f"no finite recorded return (actual_return={row.get('actual_return')!r})"
        return None
    raise ValueError(f"unknown miss source {source!r}; expected one of {SOURCES}")


def is_recordable(source: str, row: Mapping[str, Any]) -> bool:
    """True when ``row`` is a recordable miss of ``source`` (see :func:`refusal`)."""
    return refusal(source, row) is None


def miss_at_of(source: str, row: Mapping[str, Any]) -> datetime | None:
    """The instant that dates ``row``'s miss (UTC), or None."""
    return _as_utc(row.get("scored_at" if source == PREDICTIONS else "closed_at"))


# ── The store seam ───────────────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Candidate:
    """One recordable miss with no postmortem yet."""

    id: Any
    miss_at: datetime | None


@dataclass(frozen=True)
class Coverage:
    """A window's recordable misses: how many, how many have a postmortem, how many are narrated."""

    eligible: int
    recorded: int
    narrated: int


class MissStore(Protocol):
    """Where the callers read the recordable-miss population. Every method takes the window."""

    def unrecorded(self, source: str, window: Window, *, limit: int | None = None) -> list[Candidate]:
        """Recordable misses with no postmortem, newest miss first (ties: higher id first)."""
        ...

    def count_unrecorded(
        self, source: str, window: Window, *, bound: int | None = None, timeout_ms: int | None = None,
    ) -> int:
        """How many :meth:`unrecorded` would return, counted up to ``bound`` (None: all).

        ``timeout_ms`` bounds the count's statement where the adapter has statements."""
        ...

    def unrecorded_page(
        self, source: str, window: Window, *, after: tuple[datetime, Any] | None, page_size: int,
    ) -> list[Candidate]:
        """One keyset page of :meth:`unrecorded`, strictly after ``(miss_at, id)`` in that order."""
        ...

    def unrecorded_by_month(self, source: str, window: Window) -> dict[str, int]:
        """:meth:`unrecorded` counted by UTC month of the miss (``YYYY-MM``)."""
        ...

    def coverage(self, source: str, window: Window) -> Coverage:
        """Recordable misses in the window, recorded and narrated."""
        ...


def _narrated_sql(source: str) -> str:
    # The narration predicate belongs to the postmortem module; imported on use (no import cycle).
    from intelligence.postmortem import UNNARRATED_SQL

    return (
        "EXISTS (SELECT 1 FROM trade_postmortems tp WHERE tp." + _source(source).record_key
        + " = src.id AND NOT " + UNNARRATED_SQL + ")"
    )


class PostgresMissStore:
    """:class:`MissStore` over PostgreSQL: the SQL of :func:`population_sql`."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def _run(self, sql: str, params: dict[str, Any], *, timeout_ms: int | None = None) -> Any:
        with self.engine.connect() as conn:
            if timeout_ms is not None:
                # Transaction-local, like SET LOCAL, but with the value bound rather than spliced.
                conn.execute(text("SELECT set_config('statement_timeout', :mp_timeout, true)"),
                             {"mp_timeout": f"{int(timeout_ms)}ms"})
            return conn.execute(text(sql), params).fetchall()

    def unrecorded(self, source: str, window: Window, *, limit: int | None = None) -> list[Candidate]:
        from_where, params = population_sql(source, window, unrecorded=True)
        col = miss_at_sql(source)
        sql = "SELECT src.id, " + col + " " + from_where + " ORDER BY " + col + " DESC, src.id DESC"
        if limit is not None:
            sql += " LIMIT :mp_limit"
            params["mp_limit"] = int(limit)
        return [Candidate(r[0], _as_utc(r[1])) for r in self._run(sql, params)]

    def count_unrecorded(
        self, source: str, window: Window, *, bound: int | None = None, timeout_ms: int | None = None,
    ) -> int:
        from_where, params = population_sql(source, window, unrecorded=True)
        inner = "SELECT 1 " + from_where
        if bound is not None:
            inner += " LIMIT :mp_bound"
            params["mp_bound"] = int(bound)
        rows = self._run("SELECT COUNT(*) FROM (" + inner + ") AS waiting", params, timeout_ms=timeout_ms)
        return int(rows[0][0] or 0)

    def unrecorded_page(
        self, source: str, window: Window, *, after: tuple[datetime, Any] | None, page_size: int,
    ) -> list[Candidate]:
        from_where, params = population_sql(source, window, unrecorded=True)
        col = miss_at_sql(source)
        keyset = ""
        if after is not None:
            keyset = " AND (" + col + ", src.id) < (:mp_after_at, :mp_after_id)"
            params.update(mp_after_at=after[0], mp_after_id=after[1])
        params["mp_page"] = int(page_size)
        sql = ("SELECT src.id, " + col + " " + from_where + keyset
               + " ORDER BY " + col + " DESC, src.id DESC LIMIT :mp_page")
        return [Candidate(r[0], _as_utc(r[1])) for r in self._run(sql, params)]

    def unrecorded_by_month(self, source: str, window: Window) -> dict[str, int]:
        from_where, params = population_sql(source, window, unrecorded=True)
        col = miss_at_sql(source)
        rows = self._run(
            "SELECT to_char(date_trunc('month', " + col + " AT TIME ZONE 'UTC'), 'YYYY-MM') AS m, COUNT(*) "
            + from_where + " GROUP BY 1 ORDER BY 1",
            params,
        )
        return {str(r[0]): int(r[1]) for r in rows}

    def coverage(self, source: str, window: Window) -> Coverage:
        from_where, params = population_sql(source, window)
        rows = self._run(
            "SELECT COUNT(*), COUNT(*) FILTER (WHERE " + _RECORDED_SQL[source] + "),"
            " COUNT(*) FILTER (WHERE " + _narrated_sql(source) + ") " + from_where,
            params,
        )
        eligible, recorded, narrated = (int(v or 0) for v in rows[0])
        return Coverage(eligible, recorded, narrated)


@dataclass
class InMemoryMissStore:
    """:class:`MissStore` over plain rows, using :func:`refusal` and :meth:`Window.contains`.

    ``predictions`` / ``trades``: dicts with the columns :func:`refusal` reads plus ``closed_at``
    for trades. ``records``: dicts with ``prediction_id`` or ``trade_id`` and ``narrated`` (bool).
    """

    predictions: list[dict[str, Any]] = field(default_factory=list)
    trades: list[dict[str, Any]] = field(default_factory=list)
    records: list[dict[str, Any]] = field(default_factory=list)

    def _rows(self, source: str) -> Sequence[Mapping[str, Any]]:
        _source(source)
        return self.predictions if source == PREDICTIONS else self.trades

    def _recorded_ids(self, source: str, *, narrated_only: bool = False) -> set[Any]:
        key = _source(source).record_key
        return {
            r.get(key) for r in self.records
            if r.get(key) is not None and (not narrated_only or r.get("narrated"))
        }

    def _eligible(self, source: str, window: Window) -> list[Mapping[str, Any]]:
        return [
            row for row in self._rows(source)
            if is_recordable(source, row) and window.contains(miss_at_of(source, row))
        ]

    def _unrecorded_sorted(self, source: str, window: Window) -> list[Candidate]:
        done = self._recorded_ids(source)
        out = [Candidate(row["id"], miss_at_of(source, row)) for row in self._eligible(source, window)
               if row["id"] not in done]
        return sorted(out, key=lambda c: (c.miss_at, c.id), reverse=True)

    def unrecorded(self, source: str, window: Window, *, limit: int | None = None) -> list[Candidate]:
        rows = self._unrecorded_sorted(source, window)
        return rows if limit is None else rows[: int(limit)]

    def count_unrecorded(
        self, source: str, window: Window, *, bound: int | None = None, timeout_ms: int | None = None,
    ) -> int:
        n = len(self._unrecorded_sorted(source, window))
        return n if bound is None else min(n, int(bound))

    def unrecorded_page(
        self, source: str, window: Window, *, after: tuple[datetime, Any] | None, page_size: int,
    ) -> list[Candidate]:
        rows = self._unrecorded_sorted(source, window)
        if after is not None:
            rows = [c for c in rows if (c.miss_at, c.id) < after]
        return rows[: int(page_size)]

    def unrecorded_by_month(self, source: str, window: Window) -> dict[str, int]:
        months = Counter(c.miss_at.strftime("%Y-%m") for c in self._unrecorded_sorted(source, window))
        return dict(sorted(months.items()))

    def coverage(self, source: str, window: Window) -> Coverage:
        eligible = [row["id"] for row in self._eligible(source, window)]
        recorded = self._recorded_ids(source)
        narrated = self._recorded_ids(source, narrated_only=True)
        return Coverage(
            eligible=len(eligible),
            recorded=sum(1 for i in eligible if i in recorded),
            narrated=sum(1 for i in eligible if i in narrated),
        )
