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
version was committed in between. A stable version says what the row was
while the pre-open ran. It does not say the pre-open read it; that comes from
the record itself (next paragraph).

Whether the pre-open read a reference at all. The pinned pre-open
(``paper_log/gex_levels/preopen.py`` at ``07e1fc16``) records its chain before
its stale-chain gate and returns there without calling the engine, and the
engine can fail before it has a spot. So the runner derives one yes/no from
the new line, ``reference_measured``: yes only when the line was written by
the pinned release, its exit is not one of those that come before the
reference (``market_closed``, ``late_preopen``, ``no_chain``, ``stale_chain``,
``engine_unavailable``), and its engine result is available and carries a
finite reference above zero. An exclusion that comes after the reference
(``ref_mismatch``, ``data_unavailable``) does not undo the read. A missing,
odd or unrecognised field is a no. The reference itself is never copied.

How the version is tied to a batch. The puller registers a capture batch and
writes the daily row in one transaction (``ingestion/options.py``), so the
batch's ``xmin`` is the row's ``xmin``, and batches cannot be updated or
deleted (``options_append_only_20260930``). The receipt names the batch of the
row's ticker and day whose ``xmin`` equals the row's. A row last written by
anything that registered no batch (a repair, a digest's spot update) has none,
and the receipt says so. The row's own ``wing_iv_metadata.capture_batch_id``
must not contradict the batch found. This holds for the puller's write path as
it is at this commit and is evidence for that path only; it is not a general
lineage key.

What is read. From the new log line: ``kind``, ``session_date``, ``run_at``,
``chain.snap_date``, ``code_sha``, ``excluded``, ``exclusion_reason`` and the
yes/no above; nothing else is kept (no level, price or outcome). From the
database, in a read-only transaction: version ids, the row's write time,
whether it has a spot the pinned engine would take (present and above zero),
and the batch's id, writer, provider, ordinal and completion time. No price
and no chain value is stored.

Statuses (one receipt line each; only ``LINKED`` gives a label):
``LINKED`` (the version was the same in both snapshots and exactly one batch
shares its transaction), ``CHANGED`` (the row was written between the
snapshots), ``NO_BATCH``, ``AMBIGUOUS_BATCH``, ``INCONSISTENT`` (the row names
a different batch), ``NO_ROW``, ``ROW_HAS_NO_SPOT`` (the pinned engine then
takes its spot elsewhere), ``NO_REFERENCE_ROW`` (the pre-open selected no
chain), ``NO_MEASURED_REFERENCE`` (the record does not show that the engine
produced a reference), ``NO_PREOPEN_RECORD`` and ``NOT_BRACKETED``.

The label. ``session_labels`` is the only function a report may use. A session
is ``near_close`` or ``other`` only when it has exactly one receipt, that
receipt is ``LINKED``, the paper log verifies, and the receipt's pre-open line
(offset and SHA-256) is the line the trial itself uses for that session today:
the last ``preopen`` line for the date (pinned ``postclose._find_latest_preopen``
and ``reading.load_session_pairs``). "Verifies" is the pinned release's own
check (``storage.verify_chain``), made on the one read of the log that the
effective lines are taken from: the first record carries the registration's
SHA-256 and every record carries the SHA-256 of the line before it. So a
change anywhere in the log, also one that leaves the session's own line and
its place untouched, takes every label away. A later pre-open line for the
same date, a log that is missing, broken or ends in an unfinished line, no
receipt or two receipts all give ``unknown``. Nothing is ever filled in
afterwards: a session whose pre-open ran without this runner stays unknown.

The receipts file is its own append-only, hash-chained JSON-lines file
(``prev_sha256`` is the SHA-256 of the previous line), outside the trial's log
directory and outside its vault mirror. ``--verify`` checks the chain.

A run outside the opening window (a weekday 08:30:00 to 08:44:30 New York)
prints ``GEX_LEVELS_READ_RECEIPT {"status": "REFUSED", ...}`` and touches
nothing. ``--check`` reads one snapshot and prints what it shows (row count,
the latest row's day and how many batches share its transaction) and whether
the paper log verifies, opening no bracket and writing nothing. Exit status 0 for every outcome; an unexpected
error propagates.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import math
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

# The attestation below is an argument about one piece of code: the trial's pinned release.
PINNED_CODE_SHA = "07e1fc162e9f1cf9e28eaa104ac7f461a90a75dd"
# The pinned pre-open's exclusions (paper_log/gex_levels/preopen.py and config.py at that commit).
# These return before the engine has produced a measured reference ...
EXITS_BEFORE_REFERENCE = frozenset({"market_closed", "late_preopen", "no_chain", "stale_chain", "engine_unavailable"})
# ... and these come after it, so they do not undo the read.
EXITS_AFTER_REFERENCE = frozenset({"data_unavailable", "ref_mismatch"})
# The registration's SHA-256, which the log's first record must carry (pinned
# ``paper_log/gex_levels/config.py`` PREREG_SHA256; a test holds the two equal).
PINNED_PREREG_SHA256 = "ce9b55e27913626a0259852ce1f39d81616b7cbe64fddc43bcaa4513c3ffcf77"

# One statement, so the row and its batches come from one snapshot of the database.
_SNAPSHOT_SQL = (
    "SELECT ods.signal_date, ods.xmin::text AS xid, ods.ctid::text AS ctid, ods.created_at,"
    # The pinned _get_spot takes the row's spot only when it is present and not zero, and the engine
    # rejects one below zero. So "a spot the engine would take" is: above zero. A yes/no, never the value.
    " COALESCE(ods.spot_price > 0, false) AS has_spot,"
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


def attest_reference(record: Mapping[str, Any]) -> tuple[bool, str]:
    """Does this pre-open line show that the pinned engine produced a measured reference? (yes/no, why).

    Checked against the pinned release's own flow, not assumed: the chain is recorded before the
    stale-chain gate, and ``engine`` is recorded before the availability gate. Anything missing,
    odd or unrecognised is a no. The reference itself is looked at only to see that it is a finite
    number above zero; it is never returned.
    """
    if record.get("code_sha") != PINNED_CODE_SHA:
        return False, "the record was not written by the pinned release, whose exits this check knows"
    excluded, reason = record.get("excluded"), record.get("exclusion_reason")
    if excluded is True:
        if not isinstance(reason, str):                   # a list or an object here is a no, not an error
            return False, "the pre-open's exclusion is not one this check knows"
        if reason in EXITS_BEFORE_REFERENCE:
            return False, f"the pre-open stopped at {reason}, before the engine produced a reference"
        if reason not in EXITS_AFTER_REFERENCE:
            return False, "the pre-open's exclusion is not one this check knows"
    elif excluded is not False or reason is not None:
        return False, "the record's exclusion fields are not the pinned shape"
    chain = record.get("chain")
    if not isinstance(chain, dict) or not isinstance(chain.get("snap_date"), str) or not chain["snap_date"]:
        return False, "the record names no chain day"
    engine = record.get("engine")
    if not isinstance(engine, dict) or engine.get("available") is not True:
        return False, "the record does not show an available engine result"
    reference = engine.get("spot")
    if (isinstance(reference, bool) or not isinstance(reference, (int, float))
            or not math.isfinite(reference) or reference <= 0):
        return False, "the engine result carries no measured reference"
    if not isinstance(engine.get("regime"), str) or not engine["regime"]:
        return False, "the engine result is not the pinned success shape"
    return True, "the engine result is available and carries a measured reference"


def _exit_name(value: Any) -> str | None:
    """The record's exclusion name if it is one of the pinned ones; never free text."""
    if value is None:
        return None
    known = isinstance(value, str) and value in EXITS_BEFORE_REFERENCE | EXITS_AFTER_REFERENCE
    return value if known else "unrecognised"


def new_preopen_lines(path: Path, offset: int) -> tuple[list[dict[str, Any]], int]:
    """The ``preopen`` records in the complete lines after ``offset``, and how many complete lines did not parse.

    Kept from a line: ``session_date``, ``run_at``, ``chain.snap_date``, ``code_sha``, ``excluded``,
    the exclusion's name, and the yes/no of ``attest_reference`` with its reason; plus the line's own
    offset and SHA-256, so a receipt points at one exact record without copying it.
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
        measured, note = attest_reference(record)
        found.append({
            "session_date": record.get("session_date"), "run_at": record.get("run_at"),
            "chain_snap_date": chain.get("snap_date") if isinstance(chain, dict) else None,
            "code_sha": record.get("code_sha") if isinstance(record.get("code_sha"), str) else None,
            "excluded": record.get("excluded") if isinstance(record.get("excluded"), bool) else None,
            "exclusion_reason": _exit_name(record.get("exclusion_reason")),
            "reference_measured": measured, "reference_note": note,
            "log_offset": start, "line_sha256": hashlib.sha256(raw).hexdigest(),
        })
    return found, unparsed


def verified_preopen_lines(path: Path) -> tuple[dict[str, dict[str, Any]] | None, str | None]:
    """(session_date -> the pre-open line the trial uses for that session, None), or (None, why not).

    One read of the whole log; both answers come from those same bytes.

    First the log must verify the way the pinned release verifies it (``storage.verify_chain``): it
    ends in a finished line, every line is a record, the first record carries the registration's
    SHA-256, and every record's ``prev_sha256`` is the SHA-256 of the line before it. A break
    anywhere, however far from a session's own line, means no session can be given a label.

    Then the trial's own rule, in the pinned release: the last ``preopen`` line for a date wins
    (``postclose._find_latest_preopen``, ``reading.load_session_pairs``).

    Every line is hashed and parsed; nothing of a line is kept but its place and its SHA-256.
    """
    try:
        data = path.read_bytes()
    except OSError:
        return None, "the paper log is missing or cannot be read"
    if data and not data.endswith(b"\n"):
        return None, "the paper log ends in an unfinished line"
    lines: dict[str, dict[str, Any]] = {}
    previous: str | None = None
    position = number = 0
    for raw in data.split(b"\n")[:-1]:
        start, position = position, position + len(raw) + 1
        line = raw.rstrip(b"\r")                          # what the pinned store hashes (storage._iter_raw_lines)
        if not line:
            continue                                      # the pinned reader skips empty lines too
        number += 1
        try:
            record = json.loads(line)
        except ValueError:
            return None, f"paper log record {number} does not parse"
        if not isinstance(record, dict):
            return None, f"paper log record {number} is not a record"
        if record.get("prev_sha256") != previous:
            return None, f"paper log record {number} does not carry the SHA-256 of the line before it"
        if number == 1 and record.get("prereg_sha256") != PINNED_PREREG_SHA256:
            return None, "the paper log's first record does not carry the registration's SHA-256"
        previous = hashlib.sha256(line).hexdigest()
        if record.get("kind") == "preopen" and isinstance(record.get("session_date"), str):
            day = record["session_date"]
            lines[day] = {"log_offset": start, "line_sha256": hashlib.sha256(raw).hexdigest(),
                          "preopen_lines": lines.get(day, {}).get("preopen_lines", 0) + 1}
    return lines, None


def effective_preopen_lines(path: Path) -> dict[str, dict[str, Any]] | None:
    """``verified_preopen_lines`` without the reason: None when the log is missing or does not verify."""
    return verified_preopen_lines(path)[0]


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
    if record.get("reference_measured") is not True:
        # A stable row and a matching batch say nothing if the pre-open never got as far as reading.
        return ("NO_MEASURED_REFERENCE",
                str(record.get("reference_note") or "the record does not show a measured reference"), None, None)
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
    return (LINKED, "the pre-open measured a reference; one row version in both snapshots, written in one"
                    " transaction with one batch", first, second)


def label(receipt: Mapping[str, Any]) -> str:
    """``near_close``, ``other`` or ``unknown`` for one receipt taken alone.

    Not enough for a report: the receipt must also be the session's only one and point at the line
    the trial uses for that session. Reports use ``session_labels``.
    """
    batches, preopen = receipt.get("batches"), receipt.get("preopen")
    if receipt.get("status") != LINKED or not isinstance(batches, list) or len(batches) != 1:
        return "unknown"
    if not isinstance(preopen, Mapping) or preopen.get("reference_measured") is not True:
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


def session_inputs(path: Path, paper_log: Path) -> dict[str, dict[str, str]]:
    """session_date -> {"input": label, "why": reason}, from a verified receipts file and the paper log.

    A label other than unknown needs all of: one receipt for the session; that receipt ``LINKED``
    with one named writer; the paper log, as it is now, verifying from its first record to its last;
    and the receipt's pre-open line (offset and SHA-256) equal to the line the trial uses for that
    session in those same bytes. A session with no receipt is not in the result: the caller reports
    it unknown.
    """
    seen: dict[str, list[dict[str, Any]]] = {}
    for receipt in read_receipts(path):
        if isinstance(receipt.get("session_date"), str):
            seen.setdefault(receipt["session_date"], []).append(receipt)
    effective, broken = verified_preopen_lines(paper_log)
    out: dict[str, dict[str, str]] = {}
    for day, receipts in seen.items():
        receipt = receipts[0]
        preopen = receipt.get("preopen")
        current = None if effective is None else effective.get(day)
        if len(receipts) != 1:
            verdict, why = "unknown", f"{len(receipts)} receipts for this session"
        elif label(receipt) == "unknown":
            verdict, why = "unknown", f"{receipt.get('status')}: {receipt.get('reason')}"
        elif effective is None:
            verdict, why = "unknown", f"the paper log does not verify: {broken}"
        elif current is None:
            verdict, why = "unknown", "the paper log has no pre-open line for this session"
        elif (preopen.get("log_offset"), preopen.get("line_sha256")) != (current["log_offset"], current["line_sha256"]):
            verdict, why = "unknown", ("the receipt's pre-open line is not the one the trial uses for this session"
                                       " (a later line replaced it, or the log changed)")
        else:
            verdict, why = label(receipt), "one LINKED receipt for the session's effective pre-open line"
        out[day] = {"input": verdict, "why": why}
    return out


def session_labels(path: Path, paper_log: Path) -> dict[str, str]:
    """session_date -> ``near_close``, ``other`` or ``unknown``. The only label a report may use."""
    return {day: found["input"] for day, found in session_inputs(path, paper_log).items()}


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
    for day_label in session_labels(path, log_path()).values():
        counts[day_label] = counts.get(day_label, 0) + 1
    lines, broken = verified_preopen_lines(log_path())
    _report({"status": "VERIFIED", "receipts": str(path), "lines": len(receipts), "sessions": counts,
             "paper_log_verified": lines is not None, "paper_log_problem": broken})
    return 0


def _check(engine: Any, snapshot: Callable[[date], dict[str, dict[str, Any]]] | None, moment: datetime) -> int:
    """A control for the install: can this runner see the log, does the log verify, and can it read a
    snapshot? Writes nothing."""
    paper_log = log_path()
    if snapshot is None:
        if engine is None:
            from db import get_engine

            engine = get_engine()
        shown = read_snapshot(engine, moment.astimezone(NEW_YORK).date() - LOOKBACK)
    else:
        shown = snapshot(moment.astimezone(NEW_YORK).date() - LOOKBACK)
    latest = shown[max(shown)] if shown else None
    lines, broken = verified_preopen_lines(paper_log)
    _report({"status": "CHECKED", "paper_log_present": paper_log.is_file(),
             "paper_log_verified": lines is not None, "paper_log_problem": broken, "rows": len(shown),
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
            "kind": "read_receipt", "receipt_version": 2, "ticker": TICKER,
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
        # The label as a report would see it now, not the receipt's own: a second receipt for the
        # session, or a line that is no longer the session's effective one, already makes it unknown.
        shown = session_inputs(receipts, paper_log).get(written["session_date"], {})
        _report({"status": status, "reason": reason, "session_date": written["session_date"],
                 "input": shown.get("input", "unknown")})
        return 0
    finally:
        try:
            fcntl.flock(lock, fcntl.LOCK_UN)
        finally:
            os.close(lock)


if __name__ == "__main__":
    sys.exit(main())
