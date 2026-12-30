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

``plan`` decides, ``apply`` only does what a saved plan says. The plan holds a
fingerprint of every quarter's stored rows (each field, the ids and
``created_at``) and of the rebuild's record and rows. ``apply`` compares both
again inside the transaction, under the lock the live 13F writer takes too, and
leaves a quarter alone when either is another one.

The rebuild kept no fingerprint of what was stored when it read a filing. So a
quarter is also left alone when any of its rows was written by a later
transaction than the rebuild's record of it. The live writer updates in place
without a new ``created_at``, and PostgreSQL's row version (``xmin``) shows it.
This is a surrogate, not a proof: ``xmin`` gives the order in which transactions
began, not in which they committed, and a restore from a dump loses it. So don't
run the rebuild or the live writer beside a replacement, and rebuild again after
a restore.

A quarter is left alone, unmarked and reported as well when rows were added or
removed since the rebuild, a later filing is stored, it stands under another
holder name, or the side table does not hold what the rebuild recorded.

The table allows one row per holder name, ticker and report date, whoever the
filer and whatever the source. So a quarter is left alone too when a row it would
add has that key and belongs to another filer or another source: the insert would
fail, and the run would stop there with every later quarter undone.

``undo`` puts a run's quarters back row by row. It touches a quarter only while
it is exactly what ``apply`` left, and only if the result is exactly what was
there before; anything else is left as it is and reported.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Callable

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from ingestion.altdata import institutional_flows as _flows_13f
from ingestion.altdata.sec_13f_live import lock_quarter

LIVE_SOURCE = "sec_13f_live"
REPLACED, UNVERIFIED, LEFT = "replaced", "unverified", "left"
PLAN_FORMAT = "13f-holdings-replacement/1"

_FIELDS = ("cusip", "shares_held", "value_usd", "filed_date")

_QUARTERS = (
    "SELECT q.cik, q.report_date, q.status, q.reason, q.filed_date, q.rows_written, q.stored_rows, "
    "q.accession, q.rebuilt_at "
    "FROM institutional_holdings_rebuild_quarters q "
    "WHERE NOT EXISTS (SELECT 1 FROM institutional_holdings_checks c "
    "                  WHERE c.cik = q.cik AND c.report_date = q.report_date) "
)
_QUARTERS_SQL = text(_QUARTERS + "ORDER BY q.cik, q.report_date DESC")
_QUARTER_SQL = text(_QUARTERS + "AND q.cik = :cik AND q.report_date = :report_date")
_STORED = (
    "SELECT id, holder_name, ticker, cusip, shares_held, value_usd, filed_date, source, created_at "
    "FROM institutional_holdings WHERE cik = :cik AND report_date = :report_date AND source = '" + LIVE_SOURCE + "'"
)
_STORED_SQL, _STORED_LOCKED_SQL = text(_STORED), text(_STORED + " FOR UPDATE")
# The tickers of a holder name and report date that are not this quarter's own stored rows.
_HELD_ELSEWHERE_SQL = text(
    "SELECT ticker FROM institutional_holdings "
    "WHERE holder_name = :holder_name AND report_date = :report_date "
    "AND (COALESCE(cik, '') <> :cik OR COALESCE(source, '') <> '" + LIVE_SOURCE + "')"
)
HELD_ELSEWHERE = "another filer or source holds the holder name, ticker and date of a row it would add"
# A row written by a later transaction than the rebuild's record of its quarter.
_WRITTEN_SINCE_SQL = text(
    "SELECT COUNT(*) FROM institutional_holdings h JOIN institutional_holdings_rebuild_quarters q "
    "ON q.cik = h.cik AND q.report_date = h.report_date "
    "WHERE h.cik = :cik AND h.report_date = :report_date AND h.source = '" + LIVE_SOURCE + "' "
    "AND age(h.xmin) <= age(q.xmin)"
)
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
    "INSERT INTO institutional_holdings_checks (cik, report_date, status, reason, filed_date, before_sha, after_sha, "
    " rebuild_sha, run_id, checked_at) "
    "VALUES (:cik, :report_date, :status, :reason, :filed_date, :before_sha, :after_sha, "
    " :rebuild_sha, :run_id, :checked_at)"
)
_MARKS_OF_RUN_SQL = text(
    "SELECT cik, report_date, status, before_sha, after_sha FROM institutional_holdings_checks "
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


def _date(value: Any) -> date | None:
    return _flows_13f._parse_13f_date(value)


def _content(row: dict[str, Any]) -> tuple[Any, ...]:
    """What a row states. The writer stores zero shares as NULL, so the two are one."""
    return row["cusip"], row["shares_held"] or 0, row["value_usd"], _date(row["filed_date"])


def _plain(value: Any) -> Any:
    """One spelling per value, whatever type the driver hands back."""
    if isinstance(value, (int, float, Decimal)):
        return format(Decimal(str(value)).normalize(), "f")
    if isinstance(value, datetime):
        return (value.astimezone(timezone.utc) if value.tzinfo else value).isoformat()
    return None if value is None else str(value)


def fingerprint(rows: list[dict[str, Any]], *, by: str = "id") -> str:
    """SHA-256 over every field of the rows, in the order of ``by``."""
    plain = [{key: _plain(value) for key, value in row.items()} for row in sorted(rows, key=lambda row: row[by])]
    return hashlib.sha256(json.dumps(plain, sort_keys=True).encode()).hexdigest()


def plan_id(plan: dict[str, Any]) -> str:
    """The run a plan makes: the same plan carries on the same run."""
    return "13f-" + hashlib.sha256(json.dumps(plan["quarters"], sort_keys=True).encode()).hexdigest()[:16]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class HoldingsReplacement:
    """Plans, applies and undoes the replacement. ``plan`` writes nothing."""

    def __init__(self, engine: Engine, now: Callable[[], datetime] = _utc_now) -> None:
        self._engine = engine
        self._now = now

    def plan(self) -> tuple[dict[str, Any], Counter[str]]:
        """What to do per quarter, for ``apply``, and the same counted. Read-only."""
        counts: Counter[str] = Counter()
        quarters = []
        with self._engine.connect() as conn:
            for quarter in self._quarters(conn):
                decision = self._decide(conn, quarter)
                self._count(counts, decision)
                if decision["status"] != LEFT:
                    quarters.append({
                        "cik": quarter["cik"], "report_date": str(_date(quarter["report_date"])),
                        **{key: decision[key] for key in ("status", "before_sha", "rebuild_sha")}})
        return {"format": PLAN_FORMAT, "made_at": self._now().isoformat(), "quarters": quarters}, counts

    def apply(self, plan: dict[str, Any], max_quarters: int | None = None) -> Counter[str]:
        """Do what ``plan`` says for each of its quarters without a mark. Returns counts like it.

        Raises:
            ValueError: ``plan`` is not a plan of this module.
            RuntimeError: a quarter did not end as decided. It is rolled back and the run stops.
        """
        if plan.get("format") != PLAN_FORMAT:
            raise ValueError(f"not a {PLAN_FORMAT} plan")
        run_id = plan_id(plan)
        planned = {(q["cik"], q["report_date"]): q for q in plan["quarters"]}
        counts: Counter[str] = Counter()
        with self._engine.connect() as conn:
            quarters = [q for q in self._quarters(conn) if (q["cik"], str(_date(q["report_date"]))) in planned]
        for listed in quarters[:max_quarters]:
            key = {"cik": listed["cik"], "report_date": listed["report_date"]}
            wanted = planned[key["cik"], str(_date(key["report_date"]))]
            with self._engine.begin() as conn:
                lock_quarter(conn, key["cik"], _date(key["report_date"]))
                # The list is from before the lock: another run may have marked the
                # quarter since, or a rebuild recorded it again.
                current = conn.execute(_QUARTER_SQL, key).mappings().first()
                if current is None:
                    counts["quarters left: it was marked or its record removed meanwhile"] += 1
                    continue
                quarter = dict(current)
                decision = self._decide(conn, quarter, lock=True)
                if decision["status"] != LEFT and any(decision[k] != wanted[k] for k in ("status", "before_sha", "rebuild_sha")):
                    decision = {"status": LEFT, "reason": "it is not what the plan saw", "changes": []}
                if decision["status"] != LEFT:
                    self._write(conn, run_id, quarter, decision)
            self._count(counts, decision)
        return counts

    def undo(self, run_id: str) -> Counter[str]:
        """Put back what ``apply`` changed under ``run_id``, and take its marks away.

        Raises:
            ValueError: no quarter is marked under this id.
            RuntimeError: a quarter would not end as it was. It is rolled back and the undo stops.
        """
        with self._engine.connect() as conn:
            marks = [dict(row) for row in conn.execute(_MARKS_OF_RUN_SQL, {"run_id": run_id}).mappings()]
        if not marks:
            raise ValueError(f"no quarter is marked by run {run_id!r}")
        counts: Counter[str] = Counter()
        for mark in marks:
            key = {"cik": mark["cik"], "report_date": mark["report_date"]}
            with self._engine.begin() as conn:
                lock_quarter(conn, mark["cik"], _date(mark["report_date"]))
                if mark["status"] == REPLACED:
                    if fingerprint(self._stored(conn, key, lock=True)) != mark["after_sha"]:
                        counts["quarters left: they changed after the replacement"] += 1
                        continue
                    archived = [dict(r) for r in conn.execute(_ARCHIVED_SQL, {**key, "run_id": run_id}).mappings()]
                    self._put_back(conn, archived)
                    if fingerprint(self._stored(conn, key)) != mark["before_sha"]:
                        raise RuntimeError(f"undo of {mark['cik']} {mark['report_date']} does not give the old rows")
                    counts["rows put back"] += len(archived)
                conn.execute(_UNMARK_SQL, {**key, "run_id": run_id})
                counts[f"quarters no longer {mark['status']}"] += 1
        return counts

    # ── one quarter ──────────────────────────────────────────────────────────

    @staticmethod
    def _quarters(conn: Connection) -> list[dict[str, Any]]:
        return [dict(row) for row in conn.execute(_QUARTERS_SQL).mappings()]

    @staticmethod
    def _stored(conn: Connection, key: dict[str, Any], lock: bool = False) -> list[dict[str, Any]]:
        sql = _STORED_LOCKED_SQL if lock and conn.dialect.name == "postgresql" else _STORED_SQL
        return [dict(row) for row in conn.execute(sql, key).mappings()]

    def _decide(self, conn: Connection, quarter: dict[str, Any], lock: bool = False) -> dict[str, Any]:
        """``status``, ``reason``, ``changes`` and the fingerprints they rest on.

        A change is ``(kind, stored or new row, new content)``.
        """
        def left(reason: str) -> dict[str, Any]:
            return {"status": LEFT, "reason": reason, "changes": []}

        key = {"cik": quarter["cik"], "report_date": quarter["report_date"]}
        if quarter["status"] == "error":
            return left("the rebuild has not read it yet")
        stored = self._stored(conn, key, lock)
        if len(stored) != quarter["stored_rows"]:
            return left("its stored rows were added or removed since the rebuild")
        if conn.dialect.name == "postgresql" and conn.execute(_WRITTEN_SINCE_SQL, key).scalar_one():
            return left("a stored row was written after the rebuild read it")

        rows = [dict(row) for row in conn.execute(_REBUILT_SQL, key).mappings()]
        decided = {
            "status": UNVERIFIED, "reason": quarter["reason"], "changes": [], "before_sha": fingerprint(stored),
            "rebuild_sha": fingerprint([{**quarter, "rows": fingerprint(rows, by="ticker")}], by="cik"),
            "filed_date": max((d for d in (_date(row["filed_date"]) for row in stored) if d), default=None),
        }
        if quarter["status"] != "read":
            return decided
        rebuilt = {row["ticker"]: row for row in rows}
        if len(rebuilt) != quarter["rows_written"]:
            return left("the side table does not hold what the rebuild recorded")
        if not rebuilt:
            return {**decided, "reason": "the filing was read, but no share line has a known ticker"}
        if decided["filed_date"] and decided["filed_date"] > _date(quarter["filed_date"]):
            return left("a later filing is stored than the rebuild read")
        if {row["holder_name"] for row in stored} != {row["holder_name"] for row in rows}:
            return left("it is stored under another holder name")

        changes: list[tuple[str, dict[str, Any], dict[str, Any] | None]] = []
        for row in stored:
            new = rebuilt.pop(row["ticker"], None)
            if new is None:
                changes.append(("deleted", row, None))
            elif _content(new) != _content(row):
                changes.append(("updated", row, new))
        changes += [("inserted", {**new, "source": LIVE_SOURCE}, None) for new in rebuilt.values()]
        if self._held_elsewhere(conn, key, list(rebuilt.values())):
            return left(HELD_ELSEWHERE)
        return {**decided, "status": REPLACED, "reason": None, "changes": changes, "filed_date": quarter["filed_date"],
                "content": {row["ticker"]: _content(row) for row in rows}}

    @staticmethod
    def _held_elsewhere(conn: Connection, key: dict[str, Any], added: list[dict[str, Any]]) -> bool:
        """Whether a row to add has the unique key of a row outside this quarter's stored ones."""
        tickers: dict[str, set[str]] = {}
        for row in added:
            tickers.setdefault(row["holder_name"], set()).add(row["ticker"])
        return any(
            names.intersection(conn.execute(_HELD_ELSEWHERE_SQL, {**key, "holder_name": holder}).scalars())
            for holder, names in tickers.items())

    @staticmethod
    def _count(counts: Counter[str], decision: dict[str, Any]) -> None:
        status = decision["status"]
        counts[f"quarters left: {decision['reason']}" if status == LEFT else f"quarters {status}"] += 1
        for kind, row, new in decision["changes"]:
            counts[f"rows {kind}"] += 1
            if kind == "updated" and new["value_usd"] is None and row["value_usd"] is not None:
                counts["rows updated that lose their dollar value"] += 1

    def _write(self, conn: Connection, run_id: str, quarter: dict[str, Any], decision: dict[str, Any]) -> None:
        now = self._now()
        key = {"cik": quarter["cik"], "report_date": quarter["report_date"]}
        archive, updates, deletes = [], [], []
        for kind, row, new in decision["changes"]:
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
        after = self._stored(conn, key)
        if decision["status"] == REPLACED and {row["ticker"]: _content(row) for row in after} != decision["content"]:
            raise RuntimeError(f"{key['cik']} {key['report_date']} does not hold the rebuilt rows after the replacement")
        conn.execute(_MARK_SQL, {
            **key, "run_id": run_id, "checked_at": now, "after_sha": fingerprint(after),
            **{k: decision[k] for k in ("status", "reason", "filed_date", "before_sha", "rebuild_sha")},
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
