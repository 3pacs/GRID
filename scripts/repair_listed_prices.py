#!/usr/bin/env python3
"""Hide listed wrong ``resolved_series`` rows and restore listed lost prices.

Dry run by default. Every row it may touch is named in a reviewed row list
(``docs/research/r1-receipts/price-repair-20261230.json``); the tool never looks for rows
itself, so what was reviewed is what runs.

Why (GRID#1084). ``ticker_metrics_daily`` closes, tagged TWELVEDATA, were copied into three
adjusted or futures panels: ``gold_full`` received the price of the stock that trades as GOLD,
``hon_full`` and ``mmm_full`` received prices that are not split- or dividend-adjusted. And
the November outlier rule hid SIRI's real price of 2023-07-20, leaving that day empty.

What it writes, in one transaction:

* one ``resolved_series_retractions`` row per listed wrong row;
* one new ``resolved_series`` row per restored day. Value and source come from the listed
  ``raw_series`` row; vintage and release date are the UTC day of the run, because that is
  when this value became readable again.

No row is updated or deleted, and reads ``as_of`` an earlier day are unchanged. Retractions
cannot be removed, so every check runs twice, first read-only and then under a table lock that
makes other writers wait (readers don't). It refuses, and rolls everything back, unless:

* it is connected to the primary database named by ``--expect-database``;
* the listed wrong rows, the row that must be served instead of each, and the raw row behind each
  restored day still hash to the list's digest (id, day, vintage, source and value);
* none of the wrong rows is already hidden, and each restored day has no visible price;
* the exact listed number of rows is written (a conflict is an error, never skipped);
* a point-in-time read as of the run's UTC day serves exactly the listed replacement on every
  affected day and the restored value on every restored day, before and after the writes.

After the commit a read-only transaction checks the result again. The receipt file says STARTED
until the run ends. If a run is interrupted, don't repeat it: a dry run says ALREADY_APPLIED
when it committed and DRY_RUN when it didn't.

    python scripts/repair_listed_prices.py --out /private/dry-run.json
    python scripts/repair_listed_prices.py --out /private/applied.json --apply \\
        --expect-digest <sha256> --expect-database <name/identifier, as the dry run prints it>
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from pathlib import Path
from time import monotonic
from typing import Any, TextIO

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from store.pit import retraction_cutoff

DEFAULT_LIST = Path(__file__).resolve().parent.parent / "docs/research/r1-receipts/price-repair-20261230.json"
SCHEMA = "listed-price-repair/2"
DB_WINDOW_START = time(3, 30)
DB_WINDOW_END = time(10, 30)

# Conflicts with every writer's lock and with a second repair, not with readers. Without it a new
# row or retraction could change what is served between the checks and the commit. The waits are
# short because writers queue behind a waiting lock, and the options puller gives up after 5 s.
_LOCK_TABLES_SQL = text("LOCK TABLE resolved_series, resolved_series_retractions IN SHARE ROW EXCLUSIVE MODE")
LOCK_TIMEOUT_MS = 2_000
LOCKED_STATEMENT_TIMEOUT_MS = 3_000
MAX_LOCKED_SECONDS = 10.0  # for all statements together; past it nothing is committed
READ_STATEMENT_TIMEOUT_MS = 60_000
_LOCK_RAW_SQL = text("SELECT id FROM raw_series WHERE id = ANY(:ids) ORDER BY id FOR SHARE")
_DATABASE_SQL = text("""
    SELECT current_database() || '/' || (SELECT system_identifier FROM pg_control_system()) AS name,
           pg_is_in_recovery() AS standby
""")
# The database's own UTC day: the clock that stamps retracted_at.
_TODAY_SQL = text("SELECT (now() AT TIME ZONE 'UTC')::date")
_ROWS_SQL = text("""
    SELECT rs.id, fr.name AS feature, rs.feature_id, rs.obs_date, rs.vintage_date, rs.value,
           sc.name AS source
    FROM resolved_series rs
    JOIN feature_registry fr ON fr.id = rs.feature_id
    JOIN source_catalog sc ON sc.id = rs.source_priority_used
    WHERE rs.id = ANY(:ids)
    ORDER BY rs.id
""")
_RAW_SQL = text("""
    SELECT r.id, r.series_id, r.obs_date, r.value, r.pull_status, r.source_id, sc.name AS source
    FROM raw_series r
    JOIN source_catalog sc ON sc.id = r.source_id
    WHERE r.id = ANY(:ids)
    ORDER BY r.id
""")
_HIDDEN_SQL = text("""
    SELECT rr.run_tag, count(*) AS n
    FROM resolved_series rs
    JOIN resolved_series_retractions rr
      ON rr.feature_id = rs.feature_id AND rr.obs_date = rs.obs_date AND rr.vintage_date = rs.vintage_date
    WHERE rs.id = ANY(:ids)
    GROUP BY rr.run_tag
""")
# What store/pit.py serves for each day as of :today (LATEST_AS_OF), as if the :without rows were hidden.
_SERVED_SQL = text("""
    SELECT DISTINCT ON (rs.feature_id, rs.obs_date) rs.feature_id, rs.obs_date, rs.id
    FROM resolved_series rs
    WHERE rs.feature_id = ANY(:fids) AND rs.obs_date = ANY(:days) AND rs.id <> ALL(:without)
      AND rs.obs_date <= :today AND rs.release_date <= :today AND rs.vintage_date <= :today
      AND NOT EXISTS (
          SELECT 1 FROM resolved_series_retractions rr
          WHERE rr.feature_id = rs.feature_id AND rr.obs_date = rs.obs_date
            AND rr.vintage_date = rs.vintage_date AND rr.retracted_at <= :cutoff)
    ORDER BY rs.feature_id, rs.obs_date, rs.vintage_date DESC
""")
_FEATURE_SQL = text("SELECT id FROM feature_registry WHERE name = :name")
_HIDE_SQL = text("""
    INSERT INTO resolved_series_retractions (feature_id, obs_date, vintage_date, reason, run_tag)
    SELECT rs.feature_id, rs.obs_date, rs.vintage_date, :reason, :run_tag
    FROM resolved_series rs
    WHERE rs.id = ANY(:ids)
""")
_RESTORE_SQL = text("""
    INSERT INTO resolved_series
        (feature_id, obs_date, release_date, vintage_date, value, source_priority_used,
         conflict_flag, conflict_detail)
    SELECT :fid, r.obs_date, (now() AT TIME ZONE 'UTC')::date, (now() AT TIME ZONE 'UTC')::date,
           r.value, r.source_id, FALSE, CAST(:detail AS jsonb)
    FROM raw_series r
    WHERE r.id = :raw_id
    RETURNING id
""")
_RESTORED_SQL = text("""
    SELECT rs.id
    FROM resolved_series rs
    JOIN raw_series r ON r.id = :raw_id
    WHERE rs.feature_id = :fid AND rs.obs_date = r.obs_date AND rs.value = r.value
      AND rs.source_priority_used = r.source_id
      AND rs.conflict_detail ->> 'repair_run_tag' = :run_tag
""")


class Refused(RuntimeError):
    """A check failed; nothing was written."""


@dataclass(frozen=True)
class HiddenRow:
    entry: str  # the list's entry: one reason and one source
    feature: str
    source: str
    row_id: int
    obs_date: date
    vintage_date: date
    replacement_id: int | None  # the row a read must serve once this one is hidden; None: a restored day


@dataclass(frozen=True)
class RestoredDay:
    feature: str
    raw_id: int
    series_id: str
    source: str
    obs_date: date
    reason: str


@dataclass(frozen=True)
class RowList:
    run_tag: str
    digest: str
    hide: tuple[HiddenRow, ...]
    reasons: dict[str, str]
    changes_served: dict[str, int]
    restore: tuple[RestoredDay, ...]


def load_list(path: Path) -> RowList:
    doc = json.loads(path.read_text(encoding="utf-8"))
    if doc.get("schema") != SCHEMA:
        raise Refused(f"{path} is not a {SCHEMA} list")
    hide: list[HiddenRow] = []
    reasons: dict[str, str] = {}
    served: dict[str, int] = {}
    # An entry is named after its panel, or names the panel and the source itself.
    for name, entry in doc["hide"].items():
        rows = [HiddenRow(name, entry.get("feature", name), entry.get("source", doc["source"]), int(i),
                          date.fromisoformat(o), date.fromisoformat(v), None if k is None else int(k))
                for i, o, v, k in entry["rows"]]
        if not entry["reason"].strip() or len(rows) != entry["count"]:
            raise Refused(f"{name}: the list needs a reason and {entry['count']} rows, has {len(rows)}")
        hide += rows
        reasons[name] = entry["reason"]
        served[name] = int(entry["days_served_price_changes"])
    restore = tuple(RestoredDay(r["feature"], int(r["raw_id"]), r["series_id"], r["source"],
                                date.fromisoformat(r["obs_date"]), r["reason"]) for r in doc["restore"])
    hidden_ids = {r.row_id for r in hide}
    if len(hidden_ids) != len(hide) or len({r.raw_id for r in restore}) != len(restore):
        raise Refused("the list names a row twice")
    kept: dict[tuple[str, date], int | None] = {(d.feature, d.obs_date): None for d in restore}
    if len(kept) != len(restore):
        raise Refused("the list restores a day twice")
    restored_days = set(kept)
    for r in hide:
        day = (r.feature, r.obs_date)
        if r.replacement_id in hidden_ids or (r.replacement_id is None) != (day in restored_days):
            raise Refused(f"{r.feature} {r.obs_date}: needs one row to serve, listed or restored")
        if kept.setdefault(day, r.replacement_id) != r.replacement_id:
            raise Refused(f"{r.feature} {r.obs_date}: the list names two rows to serve")
    if not doc["run_tag"].strip():
        raise Refused("the list has no run tag")
    return RowList(doc["run_tag"], doc["digest"], tuple(hide), reasons, served, restore)


def digest_lines(lines: set[str]) -> str:
    return hashlib.sha256("\n".join(sorted(lines)).encode("utf-8")).hexdigest()


def check_window(now: datetime) -> None:
    t = now.astimezone(timezone.utc).time()
    if DB_WINDOW_START <= t <= DB_WINDOW_END:
        raise Refused("inside the 03:30-10:30 UTC database window")


def _begin(conn: Connection, *, read_only: bool) -> None:
    if read_only:
        conn.execute(text("SET TRANSACTION READ ONLY"))
    timeout = READ_STATEMENT_TIMEOUT_MS if read_only else LOCKED_STATEMENT_TIMEOUT_MS
    conn.execute(text("SELECT set_config('statement_timeout', :ms, true)"), {"ms": str(timeout)})
    conn.execute(text("SELECT set_config('lock_timeout', :ms, true)"), {"ms": str(LOCK_TIMEOUT_MS)})


def _check_rows(conn: Connection, rows: RowList) -> tuple[dict[str, int], str]:
    """Feature ids and the live digest; refuses when a listed row is not what was reviewed."""
    fids: dict[str, int] = {}
    lines: set[str] = set()
    live = {r.id: r for r in conn.execute(
        _ROWS_SQL, {"ids": sorted({i for r in rows.hide for i in (r.row_id, r.replacement_id) if i is not None})})}
    for want in rows.hide:
        for kind, row_id in (("hide", want.row_id), ("keep", want.replacement_id)):
            if row_id is None:
                continue
            r = live.get(row_id)
            if r is None or (r.feature, r.obs_date) != (want.feature, want.obs_date):
                raise Refused(f"row {row_id} is not the listed {want.feature} {want.obs_date}")
            lines.add(f"{kind}|{r.feature}|{r.id}|{r.obs_date}|{r.vintage_date}|{r.source}|{float(r.value)!r}")
        wrong = live[want.row_id]
        if (wrong.vintage_date, wrong.source) != (want.vintage_date, want.source):
            raise Refused(f"row {want.row_id} is {wrong.source} of {wrong.vintage_date}, not the listed one")
        fids[want.feature] = wrong.feature_id
    raw = {r.id: r for r in conn.execute(_RAW_SQL, {"ids": [d.raw_id for d in rows.restore]})}
    for day in rows.restore:
        r = raw.get(day.raw_id)
        if r is None or (r.series_id, r.source, r.obs_date) != (day.series_id, day.source, day.obs_date):
            raise Refused(f"raw row {day.raw_id} is not the listed {day.source} {day.series_id} {day.obs_date}")
        if r.pull_status != "SUCCESS":
            raise Refused(f"raw row {day.raw_id} is {r.pull_status}")
        fid = conn.execute(_FEATURE_SQL, {"name": day.feature}).scalar()
        if fid is None:
            raise Refused(f"no feature {day.feature}")
        fids[day.feature] = fid
        lines.add(f"restore|{day.feature}|{r.id}|{r.series_id}|{r.obs_date}|{r.source}|{float(r.value)!r}")
    return fids, digest_lines(lines)


def _served(conn: Connection, rows: RowList, fids: dict[str, int], today: date,
            without: list[int]) -> dict[tuple[int, date], int]:
    days = sorted({r.obs_date for r in rows.hide} | {d.obs_date for d in rows.restore})
    return {(r.feature_id, r.obs_date): r.id for r in conn.execute(_SERVED_SQL, {
        "fids": sorted(set(fids.values())), "days": days, "without": without,
        "today": today, "cutoff": retraction_cutoff(today)})}


def _restored_ids(conn: Connection, rows: RowList, fids: dict[str, int]) -> dict[tuple[int, date], int]:
    """The rows this list restored, by day; each must still equal its raw row."""
    out = {}
    for d in rows.restore:
        for row_id in conn.execute(_RESTORED_SQL, {"raw_id": d.raw_id, "fid": fids[d.feature],
                                                   "run_tag": rows.run_tag}).scalars():
            out[fids[d.feature], d.obs_date] = row_id
    return out


def _already_applied(conn: Connection, rows: RowList, fids: dict[str, int]) -> bool:
    """False when nothing of the list is done, True when all of it is; anything between refuses."""
    hidden = {r.run_tag: int(r.n) for r in conn.execute(_HIDDEN_SQL, {"ids": [h.row_id for h in rows.hide]})}
    restored = len(_restored_ids(conn, rows, fids))
    if not hidden and not restored:
        return False
    if hidden == ({rows.run_tag: len(rows.hide)} if rows.hide else {}) and restored == len(rows.restore):
        return True
    raise Refused(f"some listed rows are already hidden or restored: hidden={hidden}, restored={restored}")


def _check_served(rows: RowList, fids: dict[str, int], served: dict[tuple[int, date], int],
                  restored: dict[tuple[int, date], int]) -> None:
    """Every affected day serves its listed replacement; every restored day the restored row, or nothing yet."""
    want = [(r.feature, r.obs_date, r.replacement_id) for r in rows.hide if r.replacement_id is not None]
    want += [(d.feature, d.obs_date, restored.get((fids[d.feature], d.obs_date))) for d in rows.restore]
    for feature, day, row_id in want:
        got = served.get((fids[feature], day))
        if got != row_id:
            raise Refused(f"{feature} {day}: a read would serve row {got}, not {row_id}")


def _check_all(conn: Connection, rows: RowList, today: date) -> tuple[str, dict[str, int], dict[str, Any]]:
    """``READY`` or ``ALREADY_APPLIED``, the feature ids, and what was measured; refuses on any difference."""
    fids, live_digest = _check_rows(conn, rows)
    if live_digest != rows.digest:
        raise Refused(f"the listed rows changed since the review: live digest {live_digest}")
    served = _served(conn, rows, fids, today, [])
    if _already_applied(conn, rows, fids):
        _check_served(rows, fids, served, _restored_ids(conn, rows, fids))
        return "ALREADY_APPLIED", fids, {"live_digest": live_digest}
    changes = dict.fromkeys(rows.changes_served, 0)
    for r in rows.hide:
        changes[r.entry] += served.get((fids[r.feature], r.obs_date)) == r.row_id
    if changes != rows.changes_served:
        raise Refused(f"days whose served price changes: listed {rows.changes_served}, found {changes}")
    _check_served(rows, fids, _served(conn, rows, fids, today, [r.row_id for r in rows.hide]), {})
    return "READY", fids, {"live_digest": live_digest, "days_served_price_changes": changes}


def _write(conn: Connection, rows: RowList, fids: dict[str, int]) -> dict[tuple[int, date], int]:
    hidden = 0
    for entry, reason in rows.reasons.items():
        ids = [r.row_id for r in rows.hide if r.entry == entry]
        hidden += conn.execute(_HIDE_SQL, {"ids": ids, "reason": reason, "run_tag": rows.run_tag}).rowcount
    restored: dict[tuple[int, date], int] = {}
    for day in rows.restore:
        detail = json.dumps({"repair_run_tag": rows.run_tag, "raw_series_id": day.raw_id, "reason": day.reason})
        for row_id in conn.execute(_RESTORE_SQL, {"fid": fids[day.feature], "raw_id": day.raw_id,
                                                  "detail": detail}).scalars():
            restored[fids[day.feature], day.obs_date] = row_id
    if (hidden, len(restored)) != (len(rows.hide), len(rows.restore)):
        raise Refused(f"wrote {hidden} and {len(restored)} rows, expected {len(rows.hide)} and {len(rows.restore)}")
    return restored


def run(engine: Engine, rows: RowList, *, apply: bool, expect_digest: str | None = None,
        expect_database: str | None = None,
        now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> dict[str, Any]:
    check_window(now())
    if apply and expect_digest != rows.digest:
        raise Refused("--expect-digest is not the digest of this list")
    out: dict[str, Any] = {"run_tag": rows.run_tag, "listed_digest": rows.digest, "apply": apply,
                           "rows_to_hide": len(rows.hide), "days_to_restore": len(rows.restore),
                           "hidden": 0, "restored": 0, "started_at": now().isoformat(timespec="seconds")}
    with engine.connect() as conn, conn.begin():
        _begin(conn, read_only=True)
        database = conn.execute(_DATABASE_SQL).one()
        if apply and (database.name != expect_database or database.standby):
            raise Refused(f"connected to {database.name} (standby: {database.standby}), not {expect_database}")
        today = conn.execute(_TODAY_SQL).scalar_one()
        state, _, measured = _check_all(conn, rows, today)
        out |= {"database": database.name, "as_of": today.isoformat()} | measured
    if state == "ALREADY_APPLIED" or not apply:
        return out | {"result": state if state == "ALREADY_APPLIED" else "DRY_RUN"}

    with engine.connect() as conn, conn.begin():
        _begin(conn, read_only=False)
        conn.execute(_LOCK_TABLES_SQL)
        locked_at = monotonic()
        conn.execute(_LOCK_RAW_SQL, {"ids": [d.raw_id for d in rows.restore]})
        if conn.execute(_DATABASE_SQL).one().name != expect_database:
            raise Refused("the second connection reached another database")
        if conn.execute(_TODAY_SQL).scalar_one() != today:
            raise Refused("the UTC day changed during the run")
        state, fids, _ = _check_all(conn, rows, today)
        if state != "READY":
            raise Refused("another run applied this list first")
        restored = _write(conn, rows, fids)
        _check_served(rows, fids, _served(conn, rows, fids, today, []), restored)
        check_window(now())
        locked_seconds = monotonic() - locked_at
        if locked_seconds > MAX_LOCKED_SECONDS:
            raise Refused(f"held the lock for {locked_seconds:.1f} s; rolled back")
    out |= {"result": "APPLIED", "hidden": len(rows.hide), "restored": len(restored),
            "finished_at": now().isoformat(timespec="seconds"), "locked_seconds": round(locked_seconds, 2), "verified_after_commit": False}
    try:
        with engine.connect() as conn, conn.begin():
            _begin(conn, read_only=True)
            if conn.execute(_DATABASE_SQL).one().name != expect_database:
                raise Refused("the check after the commit reached another database")
            out["verified_after_commit"] = _check_all(conn, rows, today)[0] == "ALREADY_APPLIED"
    except Exception as exc:  # committed all the same: the receipt must say so
        out["verification_problem"] = str(exc)
    return out


def _receipt(fh: TextIO, body: dict[str, Any]) -> str:
    """Replace the receipt's text and put it on disk."""
    out = json.dumps(body, sort_keys=True, indent=1) + "\n"
    fh.seek(0)
    fh.truncate()
    fh.write(out)
    fh.flush()
    os.fsync(fh.fileno())
    return out


def main(argv: list[str] | None = None, engine: Engine | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--list", type=Path, default=DEFAULT_LIST)
    p.add_argument("--out", type=Path, required=True, help="receipt file; must not exist")
    p.add_argument("--apply", action="store_true", help="write (needs both --expect options)")
    p.add_argument("--expect-digest", default=None)
    p.add_argument("--expect-database", default=None, help="name/identifier, as the dry run prints it")
    a = p.parse_args(argv)
    # Opened first: a run whose receipt cannot be written must not write anything else.
    fd = os.open(a.out, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    folder = os.open(a.out.parent, os.O_RDONLY)
    try:
        os.fsync(folder)  # the new file's name survives a power cut too
    finally:
        os.close(folder)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        _receipt(fh, {"result": "STARTED", "apply": a.apply,
                      "if_this_stays": "the run was interrupted; a dry run says whether it committed"})
        try:
            if engine is None:
                from db import get_engine

                engine = get_engine()
            result = run(engine, load_list(a.list), apply=a.apply, expect_digest=a.expect_digest,
                         expect_database=a.expect_database)
            rc = 0 if result.get("verified_after_commit", True) else 3
        except Refused as exc:
            result, rc = {"result": "REFUSED", "why": str(exc)}, 2
        except Exception as exc:
            _receipt(fh, {"result": "ERROR", "apply": a.apply, "why": type(exc).__name__,
                          "next": "a dry run says whether it committed; don't repeat --apply before that"})
            raise
        print(_receipt(fh, result), end="")
    return rc


if __name__ == "__main__":
    sys.exit(main())
