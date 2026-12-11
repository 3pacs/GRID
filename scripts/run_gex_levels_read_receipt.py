#!/usr/bin/env python3
"""Decision-time read receipt for the GEX-levels v1 paper log's pre-open (one a session day).

Why. The v1 pre-open takes its reference spot from the SPY row of
``options_daily_signals`` for its chain's day. That row is one mutable row and
the pre-open's record does not say which write of it was read, so a report
cannot say whether a session's input was the near-close capture
(``options_closing``, GRID#1589) or an earlier one. The trial's note
(``docs/paper_log/gex-levels-v1-note-20261208-ref-mismatch.md``) adopts this
standard: a session's input is reported as near-close or other only with "a
contemporaneous receipt identifying the reference row and its attributable
batch"; otherwise it is unknown. This runner writes that receipt. It changes
nothing the trial owns: not the pinned code, not its cron line, not its log,
not the registration, and it never takes the trial's lock.

How the read is bracketed. The pre-open is started by cron at 08:45 New York
and its record carries ``run_at``, a clock it reads before any database call.

1. Before 08:44:30 this runner notes the log's size, reads the row's version
   (snapshot 1), and then reads the host clock: ``opened_at``.
2. It waits for one new complete ``preopen`` line in the log.
3. It reads the host clock, ``closed_at``, and then the row's version again
   (snapshot 2).

The record's ``run_at`` must lie between ``opened_at`` and ``closed_at``, both
read on this host, so every read the pre-open made came after snapshot 1 and,
its record being written, before snapshot 2. The row's version is its
``xmin`` (the id of the transaction that wrote it) and ``ctid``. An update
always makes a new version with a new ``xmin``, and transaction ids are never
reused inside a day, so the same version in both snapshots means no other
version was committed in between: the pre-open read exactly that version.

How the version is tied to a batch. The puller registers a capture batch and
writes the daily row in one transaction (``ingestion/options.py``), so the
batch's ``xmin`` is the row's ``xmin``, and batches cannot be updated or
deleted (``options_append_only_20260930``). The receipt names the batch of the
row's ticker and day whose ``xmin`` equals the row's. A row last written by
anything that registered no batch (a repair, a digest's spot update) has none,
and the receipt says so. The row's own ``wing_iv_metadata.capture_batch_id``
must not contradict the batch found.

What is read. From the log: ``kind``, ``session_date``, ``run_at`` and
``chain.snap_date`` of the new line, nothing else (no level, price or
outcome). From the database, in a read-only transaction: version ids, the
row's write time, whether it has a spot, and the batch's id, writer, provider,
ordinal and completion time. No price and no chain value is read or stored.

Statuses (one receipt line each; only ``LINKED`` gives a label):
``LINKED`` (the version was the same in both snapshots and exactly one batch
shares its transaction), ``CHANGED`` (the row was written between the
snapshots), ``NO_BATCH``, ``AMBIGUOUS_BATCH``, ``INCONSISTENT`` (the row names
a different batch), ``NO_ROW``, ``ROW_HAS_NO_SPOT`` (the pinned engine then
takes its spot elsewhere), ``NO_REFERENCE_ROW`` (the pre-open selected no
chain), ``NO_PREOPEN_RECORD`` and ``NOT_BRACKETED``. ``label`` turns a receipt
into ``near_close``, ``other`` or ``unknown``; a session with no receipt, or
more than one, is unknown (``session_labels``). Nothing is ever filled in
afterwards: a session whose pre-open ran without this runner stays unknown.

The receipts file is its own append-only, hash-chained JSON-lines file
(``prev_sha256`` is the SHA-256 of the previous line), outside the trial's log
directory and outside its vault mirror. ``--verify`` checks the chain.

A run outside the opening window (a weekday 08:30:00 to 08:44:30 New York)
prints ``GEX_LEVELS_READ_RECEIPT {"status": "REFUSED", ...}`` and touches
nothing. ``--check`` reads one snapshot and prints what it shows (row count,
the latest row's day and how many batches share its transaction), opening no
bracket and writing nothing. Exit status 0 for every outcome; an unexpected
error propagates.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import sys
import time as _time
from collections.abc import Callable, Mapping
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

TICKER = "SPY"
NEAR_CLOSE_SOURCE = "options_closing"      # scripts/run_options_closing.py CLOSING_CAPTURE_SOURCE
NEW_YORK = ZoneInfo("America/New_York")
# The trial's cron line starts the pre-open at 08:45:00 New York. The bracket must be open before it.
OPENS_FROM = time(8, 30)
OPENS_UNTIL = time(8, 44, 30)
# The pre-open took 1 to 3 s on every run read (2026-12-10: 13:45:01 to 13:45:03 UTC). Ten minutes
# past its start is far outside that; a record that late is not this bracket's.
WAITS_UNTIL = time(8, 55)
POLL_SECONDS = 1.0
LOOKBACK = timedelta(days=14)              # the chain's day is the previous session; two weeks covers any gap
LOG_DEFAULT = "/data/grid/paper_log/gex_levels_v1/gex_levels_v1.jsonl"
RECEIPTS_DEFAULT = "/data/grid/paper_log/gex_levels_v1_read_receipts/read_receipts.jsonl"

LINKED = "LINKED"

# One statement, so the row and its batches come from one snapshot of the database.
_SNAPSHOT_SQL = (
    "SELECT ods.signal_date, ods.xmin::text AS xid, ods.ctid::text AS ctid, ods.created_at,"
    " (ods.spot_price IS NOT NULL) AS has_spot,"
    " ods.wing_iv_metadata->>'capture_batch_id' AS named_batch,"
    " COALESCE((SELECT json_agg(json_build_object("
    "'capture_batch_id', b.capture_batch_id::text, 'capture_source', b.capture_source,"
    " 'spot_provider', b.spot_provider, 'capture_ordinal', b.capture_ordinal,"
    " 'capture_completed_at', b.capture_completed_at) ORDER BY b.capture_ordinal)"
    " FROM options_capture_batches b"
    " WHERE b.ticker = ods.ticker AND b.snap_date = ods.signal_date"
    " AND b.xmin::text = ods.xmin::text), '[]'::json) AS batches"
    " FROM options_daily_signals ods"
    " WHERE ods.ticker = :ticker AND ods.signal_date >= :since"
    " ORDER BY ods.signal_date"
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    return value.isoformat() if isinstance(value, (datetime, date)) else str(value)


def log_path() -> Path:
    return Path(os.getenv("GRID_GEX_LEVELS_LOG", "").strip() or LOG_DEFAULT)


def receipts_path() -> Path:
    return Path(os.getenv("GRID_GEX_LEVELS_READ_RECEIPTS", "").strip() or RECEIPTS_DEFAULT)


def refusal(moment: datetime) -> str | None:
    """Why a bracket must not be opened at ``moment``, or None. Reads the clock only."""
    local = moment.astimezone(NEW_YORK)
    if local.weekday() >= 5:
        return "not a weekday in New York"
    if not OPENS_FROM <= local.time() < OPENS_UNTIL:
        return (f"outside the opening window ({OPENS_FROM:%H:%M:%S} to {OPENS_UNTIL:%H:%M:%S} New York;"
                f" now {local:%H:%M:%S} New York, {moment.astimezone(timezone.utc):%H:%M:%S}Z)")
    return None


def read_snapshot(engine: Any, since: date) -> dict[str, dict[str, Any]]:
    """The version of each recent SPY daily row and the batches sharing its transaction, keyed by day.

    Read-only: the transaction is declared so before its first read and is rolled back.
    """
    from sqlalchemy import text

    with engine.connect() as conn:
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL statement_timeout = '20s'"))
        rows = conn.execute(text(_SNAPSHOT_SQL), {"ticker": TICKER, "since": since}).mappings().all()
        conn.rollback()
    out: dict[str, dict[str, Any]] = {}
    for row in rows:
        batches = row["batches"]
        if isinstance(batches, str):
            batches = json.loads(batches)
        out[_iso(row["signal_date"])] = {
            "signal_date": _iso(row["signal_date"]), "xid": str(row["xid"]), "ctid": str(row["ctid"]),
            "created_at": _iso(row["created_at"]), "has_spot": bool(row["has_spot"]),
            "named_batch": row["named_batch"],
            "batches": [{key: _iso(batch.get(key)) if key == "capture_completed_at" else batch.get(key)
                         for key in ("capture_batch_id", "capture_source", "spot_provider",
                                     "capture_ordinal", "capture_completed_at")}
                        for batch in (batches or [])],
        }
    return out


def new_preopen_lines(path: Path, offset: int) -> tuple[list[dict[str, Any]], int]:
    """The ``preopen`` records in the complete lines after ``offset``, and how many complete lines did not parse.

    Only ``kind``, ``session_date``, ``run_at`` and ``chain.snap_date`` are taken from a line, with
    the line's own offset and SHA-256 so a receipt points at one exact record without copying it.
    """
    with open(path, "rb") as stream:
        stream.seek(offset)
        data = stream.read()
    found: list[dict[str, Any]] = []
    unparsed = 0
    position = offset
    for raw in data.split(b"\n")[:-1]:          # the last piece is an unfinished line, or empty
        start, position = position, position + len(raw) + 1
        try:
            record = json.loads(raw)
        except ValueError:
            unparsed += 1
            continue
        if not isinstance(record, dict) or record.get("kind") != "preopen":
            continue
        chain = record.get("chain")
        found.append({
            "session_date": record.get("session_date"), "run_at": record.get("run_at"),
            "chain_snap_date": chain.get("snap_date") if isinstance(chain, dict) else None,
            "log_offset": start, "line_sha256": hashlib.sha256(raw).hexdigest(),
        })
    return found, unparsed


def _parse_clock(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def judge(*, session_date: str, opened_at: datetime, closed_at: datetime,
          preopen: list[dict[str, Any]], unparsed: int,
          before: Mapping[str, dict[str, Any]], after: Mapping[str, dict[str, Any]] | None,
          ) -> tuple[str, str, dict[str, Any] | None, dict[str, Any] | None]:
    """(status, reason, row at open, row at close) for one bracket. Pure: no clock, file or database."""
    if unparsed:
        return "NOT_BRACKETED", f"{unparsed} new log line(s) did not parse", None, None
    if not preopen:
        return "NO_PREOPEN_RECORD", "no pre-open record was written while the bracket was open", None, None
    if len(preopen) > 1:
        return "NOT_BRACKETED", f"{len(preopen)} pre-open records were written while the bracket was open", None, None
    record = preopen[0]
    if record.get("session_date") != session_date:
        return "NOT_BRACKETED", "the pre-open record is for another session", None, None
    run_at = _parse_clock(record.get("run_at"))
    if run_at is None or not opened_at <= run_at <= closed_at:
        return "NOT_BRACKETED", "the pre-open's own start time is not inside the bracket", None, None
    if after is None:
        return "NOT_BRACKETED", "the closing snapshot could not be read", None, None
    day = record.get("chain_snap_date")
    if not isinstance(day, str) or not day:
        return "NO_REFERENCE_ROW", "the pre-open selected no chain, so it read no reference row", None, None
    first, second = before.get(day), after.get(day)
    if first is None and second is None:
        return "NO_ROW", "no daily row exists for the chain's day", None, None
    if first != second:
        return "CHANGED", "the row was written between the two snapshots", first, second
    if not first["has_spot"]:
        return "ROW_HAS_NO_SPOT", "the row has no spot, so the pre-open did not take its reference from it", first, second
    batches = first["batches"]
    if not batches:
        return "NO_BATCH", "no capture batch shares the transaction that wrote this row version", first, second
    if len(batches) > 1:
        return "AMBIGUOUS_BATCH", f"{len(batches)} capture batches share the row version's transaction", first, second
    named = first.get("named_batch")
    if named is not None and named != batches[0]["capture_batch_id"]:
        return "INCONSISTENT", "the row names a different batch from the one sharing its transaction", first, second
    return LINKED, "one row version in both snapshots, written in one transaction with one batch", first, second


def label(receipt: Mapping[str, Any]) -> str:
    """``near_close``, ``other`` or ``unknown`` for one receipt. Only a LINKED receipt gives a label."""
    batches = receipt.get("batches")
    if receipt.get("status") != LINKED or not isinstance(batches, list) or len(batches) != 1:
        return "unknown"
    source = batches[0].get("capture_source") if isinstance(batches[0], Mapping) else None
    if not isinstance(source, str) or not source:
        return "unknown"
    return "near_close" if source == NEAR_CLOSE_SOURCE else "other"


def read_receipts(path: Path) -> list[dict[str, Any]]:
    """Every receipt, in order, after checking the hash chain. Raises ValueError on a broken file."""
    receipts: list[dict[str, Any]] = []
    previous: str | None = None
    if not path.exists():
        return receipts
    data = path.read_bytes()
    if data and not data.endswith(b"\n"):
        raise ValueError("the receipts file ends in an unfinished line")
    for number, raw in enumerate(data.split(b"\n")[:-1], start=1):
        try:
            receipt = json.loads(raw)
        except ValueError as exc:
            raise ValueError(f"receipt line {number} does not parse") from exc
        if not isinstance(receipt, dict) or receipt.get("prev_sha256") != previous:
            raise ValueError(f"receipt line {number} breaks the hash chain")
        previous = hashlib.sha256(raw).hexdigest()
        receipts.append(receipt)
    return receipts


def session_labels(path: Path) -> dict[str, str]:
    """session_date -> label, from a verified receipts file. Two receipts for one session make it unknown."""
    seen: dict[str, list[str]] = {}
    for receipt in read_receipts(path):
        if isinstance(receipt.get("session_date"), str):
            seen.setdefault(receipt["session_date"], []).append(label(receipt))
    return {day: labels[0] if len(labels) == 1 else "unknown" for day, labels in seen.items()}


def append_receipt(path: Path, receipt: dict[str, Any]) -> dict[str, Any]:
    """Append ``receipt`` as one chained line and sync it. The existing file must verify first."""
    path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    existing = read_receipts(path)                       # a broken file is never appended to
    previous = None
    if existing:
        previous = hashlib.sha256(path.read_bytes().split(b"\n")[-2]).hexdigest()
    line = dict(receipt, prev_sha256=previous)
    payload = (json.dumps(line, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, payload)
        os.fsync(fd)
    finally:
        os.close(fd)
    return line


def _acquire(path: Path) -> int | None:
    """An exclusive non-blocking flock beside the receipts file, or None when another run holds it."""
    path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def _report(payload: dict[str, Any]) -> None:
    print("GEX_LEVELS_READ_RECEIPT " + json.dumps(payload, sort_keys=True, default=str), flush=True)


def _verify(path: Path) -> int:
    try:
        receipts = read_receipts(path)
    except ValueError as exc:
        _report({"status": "BROKEN", "reason": str(exc), "receipts": str(path)})
        return 1
    counts: dict[str, int] = {}
    for day_label in session_labels(path).values():
        counts[day_label] = counts.get(day_label, 0) + 1
    _report({"status": "VERIFIED", "receipts": str(path), "lines": len(receipts), "sessions": counts})
    return 0


def _check(engine: Any, snapshot: Callable[[date], dict[str, dict[str, Any]]] | None, moment: datetime) -> int:
    """A control for the install: can this runner see the log and read a snapshot? Writes nothing."""
    paper_log = log_path()
    if snapshot is None:
        if engine is None:
            from db import get_engine

            engine = get_engine()
        shown = read_snapshot(engine, moment.astimezone(NEW_YORK).date() - LOOKBACK)
    else:
        shown = snapshot(moment.astimezone(NEW_YORK).date() - LOOKBACK)
    latest = shown[max(shown)] if shown else None
    _report({"status": "CHECKED", "paper_log_present": paper_log.is_file(), "rows": len(shown),
             "latest_row": None if latest is None else {
                 "signal_date": latest["signal_date"], "has_spot": latest["has_spot"],
                 "batches_sharing_its_transaction": len(latest["batches"]),
                 "writers": sorted({str(batch.get("capture_source")) for batch in latest["batches"]})},
             "would_open_a_bracket_now": refusal(moment) is None})
    return 0


def main(argv: list[str] | None = None, *, engine: Any = None,
         now: Callable[[], datetime] | None = None,
         sleep: Callable[[float], None] = _time.sleep,
         snapshot: Callable[[date], dict[str, dict[str, Any]]] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--verify", action="store_true",
                        help="check the receipts file's hash chain and count labels; opens no bracket")
    parser.add_argument("--check", action="store_true",
                        help="read one snapshot and say what it shows; opens no bracket and writes nothing")
    args = parser.parse_args(argv)
    receipts = receipts_path()
    if args.verify:
        return _verify(receipts)
    if args.check:
        return _check(engine, snapshot, (now or _utc_now)())

    clock = now or _utc_now
    moment = clock()
    why = refusal(moment)
    if why is not None:
        _report({"status": "REFUSED", "reason": why})
        return 0
    paper_log = log_path()
    if not paper_log.is_file():
        _report({"status": "REFUSED", "reason": "the paper log is not there"})
        return 0
    lock = _acquire(receipts.with_name(receipts.name + ".lock"))
    if lock is None:
        _report({"status": "REFUSED", "reason": "another receipt run holds the lock"})
        return 0
    try:
        read_receipts(receipts)                           # a broken receipts file stops the run before any read
        if snapshot is None:
            if engine is None:
                from db import get_engine

                engine = get_engine()
            bound = engine

            def snapshot(since: date) -> dict[str, dict[str, Any]]:
                return read_snapshot(bound, since)

        session_day = moment.astimezone(NEW_YORK).date()
        since = session_day - LOOKBACK
        offset = paper_log.stat().st_size
        before = snapshot(since)
        opened_at = clock()                               # read after snapshot 1 returned
        if refusal(opened_at) is not None:
            # The first snapshot took so long that the pre-open may already have started.
            _report({"status": "REFUSED", "reason": "the bracket could not be opened before the pre-open's start"})
            return 0
        deadline = datetime.combine(session_day, WAITS_UNTIL, NEW_YORK)
        while True:
            preopen, unparsed = new_preopen_lines(paper_log, offset)
            if preopen or unparsed or clock() >= deadline:
                break
            sleep(POLL_SECONDS)
        closed_at = clock()                               # read before snapshot 2 is asked for
        after: dict[str, dict[str, Any]] | None
        try:
            after = snapshot(since)
        except Exception as exc:  # noqa: BLE001 - the receipt records that the bracket did not close
            after, failure = None, type(exc).__name__
        else:
            failure = None
        # Only a record seen before ``closed_at`` is inside the bracket. A line that arrives while
        # snapshot 2 is being read may come from a pre-open that read after it, so it voids the bracket.
        if new_preopen_lines(paper_log, offset) != (preopen, unparsed):
            status, reason, row, row_at_close = (
                "NOT_BRACKETED", "the paper log gained a line while the bracket was closing", None, None)
        else:
            status, reason, row, row_at_close = judge(
                session_date=session_day.isoformat(), opened_at=opened_at, closed_at=closed_at,
                preopen=preopen, unparsed=unparsed, before=before, after=after)
            if failure is not None and after is None and status == "NOT_BRACKETED":
                reason = f"{reason} ({failure})"
        written = append_receipt(receipts, {
            "kind": "read_receipt", "receipt_version": 1, "ticker": TICKER,
            "session_date": session_day.isoformat(), "status": status, "reason": reason,
            "bracket": {"opened_at": opened_at.isoformat(), "closed_at": closed_at.isoformat(),
                        "log_offset": offset},
            "preopen": preopen[0] if len(preopen) == 1 else None,
            "row": {k: v for k, v in row.items() if k != "batches"} if row else None,
            "row_at_close": {k: v for k, v in row_at_close.items() if k != "batches"} if row_at_close else None,
            "batches": row["batches"] if row else [],
            "writer": "scripts/run_gex_levels_read_receipt.py",
            "writer_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "written_at": clock().isoformat(),
        })
        _report({"status": status, "reason": reason, "session_date": written["session_date"],
                 "input": label(written)})
        return 0
    finally:
        try:
            fcntl.flock(lock, fcntl.LOCK_UN)
        finally:
            os.close(lock)


if __name__ == "__main__":
    sys.exit(main())
