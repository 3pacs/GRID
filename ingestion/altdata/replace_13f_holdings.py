"""Put the rebuilt 13F quarters in place of the stored ones, and undo it.

``rebuild_13f_holdings.py`` read the filings again into a side table. This
module moves a rebuilt quarter into ``institutional_holdings``:

* Only a quarter recorded as ``read`` is replaced. Rows that already agree are
  not touched. A row that differs is updated in place (its ``id`` is quoted as
  provenance elsewhere), a stored ticker the filing does not hold is deleted, and
  a missing one is inserted.
* A ``carried`` or ``withheld`` quarter keeps its rows and gets an ``unverified``
  mark in ``institutional_holdings_checks``. So does a ``read`` quarter without a
  single row to put in place.
* Every changed row is copied to ``institutional_holdings_replaced`` first, with
  its own ``created_at`` and the time it was replaced. A row that is written gets
  that time as ``created_at``: the correction was not known before. A read of a
  past instant can use both.
* A quarter is one transaction. A run can stop anywhere, and the next one goes on.

A quarter is left alone, unmarked and reported when it is not the one that was
read again: its rows were added, removed or filed later since, it is stored under
another holder name, or the side table does not hold what the rebuild recorded.

``undo`` puts a run's quarters back row by row. It leaves a quarter that a later
filing has rewritten since.
"""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timezone
from typing import Any, Callable, Iterator

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from ingestion.altdata import institutional_flows as _flows_13f

LIVE_SOURCE = "sec_13f_live"
REPLACED, UNVERIFIED = "replaced", "unverified"

_FIELDS = ("cusip", "shares_held", "value_usd", "filed_date")

_QUARTERS_SQL = text(
    "SELECT q.cik, q.report_date, q.status, q.reason, q.filed_date, q.rows_written, q.stored_rows "
    "FROM institutional_holdings_rebuild_quarters q "
    "WHERE NOT EXISTS (SELECT 1 FROM institutional_holdings_checks c "
    "                  WHERE c.cik = q.cik AND c.report_date = q.report_date) "
    "ORDER BY q.cik, q.report_date DESC"
)
_STORED = (
    "SELECT id, holder_name, ticker, cusip, shares_held, value_usd, filed_date, source, created_at "
    "FROM institutional_holdings WHERE cik = :cik AND report_date = :report_date AND source = '" + LIVE_SOURCE + "'"
)
_STORED_SQL, _STORED_LOCKED_SQL = text(_STORED), text(_STORED + " FOR UPDATE")
_REBUILT_SQL = text(
    "SELECT holder_name, ticker, cusip, shares_held, value_usd, filed_date "
    "FROM institutional_holdings_rebuild WHERE cik = :cik AND report_date = :report_date"
)
_UPDATE_SQL = text(
    "UPDATE institutional_holdings SET cusip = :cusip, shares_held = :shares_held, value_usd = :value_usd, "
    "filed_date = :filed_date, created_at = :created_at WHERE id = :id"
)
_DELETE_SQL = text("DELETE FROM institutional_holdings WHERE id = :id")
_INSERT_SQL = text(
    "INSERT INTO institutional_holdings "
    "(cik, holder_name, ticker, cusip, shares_held, value_usd, report_date, filed_date, source, created_at) "
    "VALUES (:cik, :holder_name, :ticker, :cusip, :shares_held, :value_usd, :report_date, :filed_date, :source, :created_at) "
    "RETURNING id"
)
_PUT_BACK_SQL = text(
    "INSERT INTO institutional_holdings "
    "(id, cik, holder_name, ticker, cusip, shares_held, value_usd, report_date, filed_date, source, created_at) "
    "VALUES (:id, :cik, :holder_name, :ticker, :cusip, :shares_held, :value_usd, :report_date, :filed_date, :source, :created_at)"
)
_ARCHIVE_SQL = text(
    "INSERT INTO institutional_holdings_replaced "
    "(run_id, row_id, change, cik, report_date, holder_name, ticker, cusip, shares_held, value_usd, filed_date, "
    " source, created_at, replaced_at) "
    "VALUES (:run_id, :id, :change, :cik, :report_date, :holder_name, :ticker, :cusip, :shares_held, :value_usd, :filed_date, "
    " :source, :created_at, :replaced_at)"
)
_MARK_SQL = text(
    "INSERT INTO institutional_holdings_checks (cik, report_date, status, reason, filed_date, run_id, checked_at) "
    "VALUES (:cik, :report_date, :status, :reason, :filed_date, :run_id, :checked_at)"
)
_MARKS_OF_RUN_SQL = text(
    "SELECT cik, report_date, status, filed_date FROM institutional_holdings_checks "
    "WHERE run_id = :run_id ORDER BY cik, report_date"
)
_UNMARK_SQL = text(
    "DELETE FROM institutional_holdings_checks WHERE cik = :cik AND report_date = :report_date AND run_id = :run_id"
)
_ARCHIVED_SQL = text(
    "SELECT row_id AS id, change, cik, report_date, holder_name, ticker, cusip, shares_held, value_usd, filed_date, "
    "source, created_at FROM institutional_holdings_replaced "
    "WHERE run_id = :run_id AND cik = :cik AND report_date = :report_date"
)
_RUN_EXISTS_SQL = text("SELECT 1 FROM institutional_holdings_replaced WHERE run_id = :run_id LIMIT 1")


def _date(value: Any) -> date | None:
    return _flows_13f._parse_13f_date(value)


def _content(row: dict[str, Any]) -> tuple[Any, ...]:
    """What a row states. The writer stores zero shares as NULL, so the two are one."""
    return row["cusip"], row["shares_held"] or 0, row["value_usd"], _date(row["filed_date"])


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class HoldingsReplacement:
    """Plans, applies and undoes the replacement. ``plan`` writes nothing."""

    def __init__(self, engine: Engine, now: Callable[[], datetime] = _utc_now) -> None:
        self._engine = engine
        self._now = now

    def plan(self) -> Counter[str]:
        """What ``apply`` would do, counted in quarters and rows. Read-only."""
        counts: Counter[str] = Counter()
        with self._engine.connect() as conn:
            for quarter in self._quarters(conn):
                status, detail, changes = self._decide(conn, quarter, lock=False)
                self._count(counts, status, detail, changes)
        return counts

    def apply(self, run_id: str, max_quarters: int | None = None) -> Counter[str]:
        """Replace or mark every quarter without a mark. Returns the same counts as ``plan``."""
        counts: Counter[str] = Counter()
        with self._engine.connect() as conn:
            quarters = list(self._quarters(conn))
        for done, quarter in enumerate(quarters):
            if max_quarters is not None and done >= max_quarters:
                break
            with self._engine.begin() as conn:
                status, detail, changes = self._decide(conn, quarter, lock=True)
                if status in (REPLACED, UNVERIFIED):
                    self._write(conn, run_id, quarter, status, detail, changes)
            self._count(counts, status, detail, changes)
        return counts

    def undo(self, run_id: str) -> Counter[str]:
        """Put back what ``apply`` changed under ``run_id``, and take its marks away.

        Raises:
            ValueError: no row was replaced and no quarter marked under this id.
        """
        with self._engine.connect() as conn:
            marks = [dict(row) for row in conn.execute(_MARKS_OF_RUN_SQL, {"run_id": run_id}).mappings()]
            if not marks and conn.execute(_RUN_EXISTS_SQL, {"run_id": run_id}).first() is None:
                raise ValueError(f"no run {run_id!r}")
        counts: Counter[str] = Counter()
        for mark in marks:
            key = {"cik": mark["cik"], "report_date": mark["report_date"]}
            with self._engine.begin() as conn:
                stored = self._stored(conn, key, lock=True)
                if mark["status"] == REPLACED:
                    if any(_date(row["filed_date"]) > _date(mark["filed_date"]) for row in stored if row["filed_date"]):
                        counts["quarters left: a later filing rewrote them"] += 1
                        continue
                    archived = [dict(r) for r in conn.execute(_ARCHIVED_SQL, {**key, "run_id": run_id}).mappings()]
                    self._put_back(conn, archived)
                    counts["rows put back"] += len(archived)
                conn.execute(_UNMARK_SQL, {**key, "run_id": run_id})
                counts[f"quarters no longer {mark['status']}"] += 1
        return counts

    # ── one quarter ──────────────────────────────────────────────────────────

    @staticmethod
    def _quarters(conn: Connection) -> Iterator[dict[str, Any]]:
        return iter([dict(row) for row in conn.execute(_QUARTERS_SQL).mappings()])

    @staticmethod
    def _stored(conn: Connection, key: dict[str, Any], lock: bool) -> list[dict[str, Any]]:
        sql = _STORED_LOCKED_SQL if lock and conn.dialect.name == "postgresql" else _STORED_SQL
        return [dict(row) for row in conn.execute(sql, key).mappings()]

    def _decide(
        self, conn: Connection, quarter: dict[str, Any], lock: bool,
    ) -> tuple[str, str | None, list[tuple[str, dict[str, Any], dict[str, Any] | None]]]:
        """``(status, reason, changes)``; a change is ``(kind, stored or new row, new content)``."""
        key = {"cik": quarter["cik"], "report_date": quarter["report_date"]}
        if quarter["status"] == "error":
            return "left", "the rebuild has not read it yet", []
        stored = self._stored(conn, key, lock)
        filed = [d for d in (_date(row["filed_date"]) for row in stored) if d]
        quarter["stored_filed"] = max(filed, default=None)
        if len(stored) != quarter["stored_rows"]:
            return "left", "its stored rows were added or removed since the rebuild", []
        if quarter["status"] != "read":
            return UNVERIFIED, quarter["reason"], []

        rebuilt = {row["ticker"]: dict(row) for row in conn.execute(_REBUILT_SQL, key).mappings()}
        if len(rebuilt) != quarter["rows_written"]:
            return "left", "the side table does not hold what the rebuild recorded", []
        if not rebuilt:
            return UNVERIFIED, "the filing was read, but no share line has a known ticker", []
        if quarter["stored_filed"] and quarter["stored_filed"] > _date(quarter["filed_date"]):
            return "left", "a later filing is stored than the rebuild read", []
        if {row["holder_name"] for row in stored} != {row["holder_name"] for row in rebuilt.values()}:
            return "left", "it is stored under another holder name", []

        changes: list[tuple[str, dict[str, Any], dict[str, Any] | None]] = []
        for row in stored:
            new = rebuilt.pop(row["ticker"], None)
            if new is None:
                changes.append(("deleted", row, None))
            elif _content(new) != _content(row):
                changes.append(("updated", row, new))
        changes += [("inserted", {**new, "source": LIVE_SOURCE}, None) for new in rebuilt.values()]
        return REPLACED, None, changes

    @staticmethod
    def _count(counts: Counter[str], status: str, detail: str | None, changes: list[Any]) -> None:
        counts[f"quarters left: {detail}" if status == "left" else f"quarters {status}"] += 1
        for kind, row, new in changes:
            counts[f"rows {kind}"] += 1
            if kind == "updated" and new["value_usd"] is None and row["value_usd"] is not None:
                counts["rows updated that lose their dollar value"] += 1

    def _write(
        self, conn: Connection, run_id: str, quarter: dict[str, Any], status: str, reason: str | None, changes: list[Any],
    ) -> None:
        now = self._now()
        key = {"cik": quarter["cik"], "report_date": quarter["report_date"]}
        archive, updates, deletes = [], [], []
        for kind, row, new in changes:
            if kind == "inserted":
                row = {**row, "created_at": now}
                row["id"] = conn.execute(_INSERT_SQL, {**row, **key}).scalar_one()
            elif kind == "updated":
                updates.append({"id": row["id"], "created_at": now, **{f: new[f] for f in _FIELDS}})
            else:
                deletes.append({"id": row["id"]})
            archive.append({**row, **key, "run_id": run_id, "change": kind, "replaced_at": now})
        for sql, rows in ((_ARCHIVE_SQL, archive), (_UPDATE_SQL, updates), (_DELETE_SQL, deletes)):
            if rows:
                conn.execute(sql, rows)
        conn.execute(_MARK_SQL, {
            **key, "status": status, "reason": reason, "run_id": run_id, "checked_at": now,
            "filed_date": quarter["filed_date"] if status == REPLACED else quarter["stored_filed"],
        })

    @staticmethod
    def _put_back(conn: Connection, archived: list[dict[str, Any]]) -> None:
        by_kind = {kind: [r for r in archived if r["change"] == kind] for kind in ("inserted", "updated", "deleted")}
        if by_kind["inserted"]:
            conn.execute(_DELETE_SQL, [{"id": row["id"]} for row in by_kind["inserted"]])
        if by_kind["updated"]:
            conn.execute(_UPDATE_SQL, [
                {f: row[f] for f in ("id", "created_at", *_FIELDS)} for row in by_kind["updated"]])
        if by_kind["deleted"]:
            conn.execute(_PUT_BACK_SQL, [{k: v for k, v in row.items() if k != "change"} for row in by_kind["deleted"]])
