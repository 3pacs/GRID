"""The as-of read of the decision market-state record (``market_state_daily``).

One rule, from #1191: a consumer uses a row only once it was written. It joins
on ``computed_at`` at or before its own decision time, never on the session
the row describes. A version replaced later is read from the archive
(``market_state_daily_revisions``) while it stood, so a replay before a
revision sees the original.

This module holds that statement once. The desk brief
(``analysis/desk_brief_sources.market_state``) binds the same statements; the
regime classifier reads through :func:`read_decision_record`. It never names
the display-only provisional table (#1312): a decision path reads
``market_state_daily`` only.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any

from sqlalchemy import DateTime, bindparam, inspect, text
from sqlalchemy.engine import Engine

# datetime.UTC is 3.11+. The hourly cron steps run the host's 3.10 system Python
# (scripts/grid_cron_env.sh), so this module must import there.
UTC = timezone.utc

# The newest session, on or before :d, whose version stood at the clock :t:
# from the current table (written at or before :t) and from the archive
# (written at or before :t, superseded after it). The time predicates come
# before the LIMIT; ties break on the clock, then the current row, then the
# newest archive row.
DECISION_ASOF_SQL = text(
    "SELECT as_of_date, computed_at, rule, record, superseded_at, src FROM ("
    " SELECT as_of_date, computed_at, rule, record, CAST(NULL AS TIMESTAMP) AS superseded_at, 0 AS src,"
    " CAST(0 AS BIGINT) AS rid FROM market_state_daily WHERE as_of_date <= :d AND computed_at <= :t"
    " UNION ALL"
    " SELECT as_of_date, computed_at, rule, record, superseded_at, 1 AS src, id AS rid"
    " FROM market_state_daily_revisions WHERE as_of_date <= :d AND computed_at <= :t AND superseded_at > :t"
    ") AS stood ORDER BY as_of_date DESC, computed_at DESC, src, rid DESC LIMIT 1"
).bindparams(bindparam("t", type_=DateTime()))
# The same read without the archive (before its migration, or when reading it fails): a replay then falls back to
# an older session, never to a revision.
DECISION_CURRENT_SQL = text(
    "SELECT as_of_date, computed_at, rule, record, CAST(NULL AS TIMESTAMP) AS superseded_at, 0 AS src"
    " FROM market_state_daily WHERE as_of_date <= :d AND computed_at <= :t"
    " ORDER BY as_of_date DESC, computed_at DESC LIMIT 1"
).bindparams(bindparam("t", type_=DateTime()))

_UTC_NAMES = ("UTC", "Etc/UTC", "GMT")


@dataclass(frozen=True)
class DecisionRecord:
    """One stored version of a session's decision record, as it stood at the reader's clock."""
    session: date
    computed_at: datetime            # timezone-aware UTC: when the database wrote this version
    rule: str
    record: dict[str, Any]
    from_archive: bool               # True when a later version has replaced it since the clock
    superseded_at: datetime | None


@dataclass(frozen=True)
class DecisionRead:
    """The outcome of one as-of read: a record, or why there is none."""
    record: DecisionRecord | None
    problem: str | None = None       # None with no record means no version stood at the clock
    archive_checked: bool = True


def stored_clock(raw: Any) -> datetime:
    """A stored ``computed_at`` (naive UTC, or text on SQLite) as a timezone-aware UTC instant."""
    clock = raw if isinstance(raw, datetime) else datetime.fromisoformat(str(raw))
    return clock.replace(tzinfo=UTC) if clock.utcoffset() is None else clock.astimezone(UTC)


def _stored_date(raw: Any) -> date:
    if isinstance(raw, datetime):
        return raw.date()
    return raw if isinstance(raw, date) else date.fromisoformat(str(raw)[:10])


def read_decision_record(engine: Engine, *, on_or_before: date, known_at: datetime) -> DecisionRead:
    """The newest session on or before ``on_or_before`` whose record version stood at ``known_at``.

    ``known_at`` must be timezone-aware; a naive clock raises ``ValueError`` before any read. Read-only (a READ ONLY
    transaction on PostgreSQL). Otherwise it never raises: a failed
    read returns a :class:`DecisionRead` with the problem named and no record, so a caller treats every input as
    missing.
    """
    if known_at.utcoffset() is None:
        raise ValueError("known_at must be timezone-aware")
    params = {"d": on_or_before, "t": known_at.astimezone(UTC).replace(tzinfo=None)}
    archive_checked = True
    try:
        with engine.connect() as conn:
            def begin() -> str | None:
                if conn.dialect.name != "postgresql":
                    return None
                conn.execute(text("SET TRANSACTION READ ONLY"))
                tz = conn.execute(text("SHOW TimeZone")).scalar()
                return None if str(tz) in _UTC_NAMES else f"session TimeZone {tz}; computed_at not readable as UTC"

            if (bad_tz := begin()) is not None:
                return DecisionRead(None, bad_tz)
            row = None
            try:
                has_archive = inspect(conn).has_table("market_state_daily_revisions")
            except Exception:  # noqa: BLE001 -- the archive is optional; the current table still answers
                has_archive = False
                archive_checked = False
            if has_archive:
                try:
                    row = conn.execute(DECISION_ASOF_SQL, params).first()
                except Exception:  # noqa: BLE001 -- same fallback as a missing archive
                    has_archive = False
                    archive_checked = False
                    conn.rollback()            # a failed statement ends the transaction on PostgreSQL
                    if (bad_tz := begin()) is not None:
                        return DecisionRead(None, bad_tz, archive_checked)
            if not has_archive:
                row = conn.execute(DECISION_CURRENT_SQL, params).first()
    except Exception as exc:  # noqa: BLE001 -- a decision path degrades to "no record", never to a crash
        return DecisionRead(None, f"read failed ({type(exc).__name__})", archive_checked)
    if row is None:
        return DecisionRead(None, None, archive_checked)
    try:
        body = row[3] if isinstance(row[3], dict) else json.loads(row[3])
        if not isinstance(body, dict):
            return DecisionRead(None, "stored record is not a JSON object", archive_checked)
        from_archive = row[5] == 1
        return DecisionRead(
            DecisionRecord(
                session=_stored_date(row[0]), computed_at=stored_clock(row[1]), rule=str(row[2]), record=body,
                from_archive=from_archive,
                superseded_at=stored_clock(row[4]) if from_archive and row[4] is not None else None,
            ),
            None, archive_checked,
        )
    except Exception as exc:  # noqa: BLE001
        return DecisionRead(None, f"stored record unreadable ({type(exc).__name__})", archive_checked)


# Every session in [:a, :b] with the version that stood at the clock :t: the same two sources and the same time
# predicates as DECISION_ASOF_SQL, without the LIMIT. The newest standing version of each session comes first.
HISTORY_ASOF_SQL = text(
    "SELECT as_of_date, computed_at, rule, record, superseded_at, src FROM ("
    " SELECT as_of_date, computed_at, rule, record, CAST(NULL AS TIMESTAMP) AS superseded_at, 0 AS src,"
    " CAST(0 AS BIGINT) AS rid FROM market_state_daily"
    " WHERE as_of_date >= :a AND as_of_date <= :b AND computed_at <= :t"
    " UNION ALL"
    " SELECT as_of_date, computed_at, rule, record, superseded_at, 1 AS src, id AS rid"
    " FROM market_state_daily_revisions"
    " WHERE as_of_date >= :a AND as_of_date <= :b AND computed_at <= :t AND superseded_at > :t"
    ") AS stood ORDER BY as_of_date, computed_at DESC, src, rid DESC"
).bindparams(bindparam("t", type_=DateTime()))
HISTORY_CURRENT_SQL = text(
    "SELECT as_of_date, computed_at, rule, record, CAST(NULL AS TIMESTAMP) AS superseded_at, 0 AS src"
    " FROM market_state_daily WHERE as_of_date >= :a AND as_of_date <= :b AND computed_at <= :t"
    " ORDER BY as_of_date, computed_at DESC"
).bindparams(bindparam("t", type_=DateTime()))


@dataclass(frozen=True)
class HistoryRead:
    """Every session's record in a date range as it stood at the reader's clock, or why there is none."""
    records: tuple[DecisionRecord, ...]   # one per session, oldest first
    problem: str | None = None
    archive_checked: bool = True
    unreadable: int = 0                   # sessions whose stored record could not be parsed; they are left out


def read_decision_history(engine: Engine, *, start: date, end: date, known_at: datetime) -> HistoryRead:
    """One record per session in ``[start, end]``: the version that stood at ``known_at``.

    The same rule as :func:`read_decision_record`, for a range. ``known_at`` must be timezone-aware; a naive clock
    raises ``ValueError`` before any read. Read-only. Otherwise it never raises: a failed read returns no records
    with the problem named. A session whose record was first written after ``known_at`` is absent.
    """
    if known_at.utcoffset() is None:
        raise ValueError("known_at must be timezone-aware")
    params = {"a": start, "b": end, "t": known_at.astimezone(UTC).replace(tzinfo=None)}
    archive_checked = True
    try:
        with engine.connect() as conn:
            def begin() -> str | None:
                if conn.dialect.name != "postgresql":
                    return None
                conn.execute(text("SET TRANSACTION READ ONLY"))
                tz = conn.execute(text("SHOW TimeZone")).scalar()
                return None if str(tz) in _UTC_NAMES else f"session TimeZone {tz}; computed_at not readable as UTC"

            if (bad_tz := begin()) is not None:
                return HistoryRead((), bad_tz)
            rows = None
            try:
                has_archive = inspect(conn).has_table("market_state_daily_revisions")
            except Exception:  # noqa: BLE001 -- the archive is optional; the current table still answers
                has_archive = False
                archive_checked = False
            if has_archive:
                try:
                    rows = conn.execute(HISTORY_ASOF_SQL, params).fetchall()
                except Exception:  # noqa: BLE001 -- same fallback as a missing archive
                    has_archive = False
                    archive_checked = False
                    conn.rollback()
                    if (bad_tz := begin()) is not None:
                        return HistoryRead((), bad_tz, archive_checked)
            if not has_archive:
                rows = conn.execute(HISTORY_CURRENT_SQL, params).fetchall()
    except Exception as exc:  # noqa: BLE001 -- a decision path degrades to "no history", never to a crash
        return HistoryRead((), f"read failed ({type(exc).__name__})", archive_checked)
    records: list[DecisionRecord] = []
    seen: set[date] = set()
    unreadable = 0
    for row in rows or ():
        try:
            session = _stored_date(row[0])
            if session in seen:        # an older standing version of a session already taken
                continue
            seen.add(session)
            body = row[3] if isinstance(row[3], dict) else json.loads(row[3])
            if not isinstance(body, dict):
                unreadable += 1
                continue
            from_archive = row[5] == 1
            records.append(DecisionRecord(
                session=session, computed_at=stored_clock(row[1]), rule=str(row[2]), record=body,
                from_archive=from_archive,
                superseded_at=stored_clock(row[4]) if from_archive and row[4] is not None else None,
            ))
        except Exception:  # noqa: BLE001 -- one bad row is left out and counted
            unreadable += 1
    return HistoryRead(tuple(records), None, archive_checked, unreadable)
