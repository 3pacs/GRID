"""Regrade the signal results that were scored on an old options price.

Until ``store/options_age.py`` (#1985), ``trust_scorer._get_price_near_date`` priced a day from the
newest visible ``options_daily_signals`` row at or before it, at any age. Names captured from Schwab
since 2026-11-21 have no newer visible row, and earlier capture gaps did the same, so a signal could be
graded on a price weeks old. With the same old row on both legs the return is exactly 0 and the grade WRONG.

Anik chose on 2026-12-29 to regrade all of them and keep the old grades.

A row is touched only when all of this holds:
- its grade is CORRECT or WRONG and was written before ``--fix-live-at``;
- the old lookup, rebuilt from the stored rows, prices a leg more than ``OPTIONS_MAX_AGE_DAYS`` old;
- those old prices reproduce the stored return within 0.01 points, so the old price is what graded it;
- both days have their own completed public close: the close of the NYSE session the day names (that day, or the
  session before a weekend or holiday), received after that session ended. Tiingo must hold it and every stored
  capture, Yahoo's included, must agree (``read_completed_closes_on_basis``). An earlier session never stands in.
  This is #1601's rule for new grades, so regraded and new grades are priced alike;
- no recorded split and no split-sized jump lies between those closes, and a price from the signal itself is on the same basis
  as that day's close.
Anything else keeps its stored grade and is counted by reason. ``rescore_source_type`` is not used: it
resets rows to PENDING, and every row over 90 days old would then become EXPIRED.

The new grade uses the scorer's own direction and threshold, and ``scored_at`` becomes the time of the
regrade, because that is when the new grade became known. Trust scores are not written here; the next trust
cycle recomputes them from the grades. This corrects past grades; it is no evidence that a signal wins.

Dry run (READ ONLY, one REPEATABLE READ snapshot) unless ``--apply``. Its summary gives ``plan_digest``, the hash
of ``--fix-live-at`` and of every change with its inputs. ``--apply`` needs that digest in ``--expect``, so it
writes exactly the reviewed plan or nothing. All in one transaction: a row whose grade or signal (source, ticker,
date, type, details) changed since the read rolls all of it back.

``--evidence FILE`` (gzip CSV, mode 0600, never overwritten) gets the old and new grades and is on disk before
anything is written. ``FILE.receipt.json`` holds the database, the time, the hashes and the state: ``writing``,
then ``committed`` or ``rolled_back``. ``writing`` left behind means the outcome is unknown. ``--undo FILE`` checks
the receipt, the file's hash and the database, and restores every row, or none if one no longer holds the regrade.

No Schwab row is read. Prints one JSON summary.
Exit codes: 0 done; 4 another plan than the reviewed one; 5 affected grades newer than ``--fix-live-at`` (the fix
is not live); 6 a row changed, rolled back; 7 the undo's receipt, file or database does not match.
"""

from __future__ import annotations

import argparse
import bisect
import csv
import gzip
import hashlib
import importlib.util
import io
import json
import math
import os
import sys
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

if __name__ == "__main__" and importlib.util.find_spec("config") is None:
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from evaluation.prices import us_listed_close_boundary
from evaluation.realized_outcomes import yf_symbol
from ingestion.altdata.quiverquant_identity import is_calendar_dated_leftover
from ingestion.market_calendar import is_market_open
from intelligence.trust_scorer import (
    QQ_GOV_CONTRACTS,
    EVALUATION_WINDOWS,
    MOVE_THRESHOLD_PCT,
    _extract_price,
    _infer_signal_direction,
)
from store.observations import read_completed_closes_on_basis, read_splits
from store.options_age import OPTIONS_MAX_AGE_DAYS
from store.options_provenance import VISIBLE_DAILY_SIGNALS, visible_sql

RETURN_TOLERANCE = 0.01
SPLIT_JUMP = 1.4       # two neighbouring closes this far apart are treated as a split, not a move
BASIS_RATIO = 1.25     # a signal's own price this far from that day's close is on another basis
CLOSE_SOURCES = ("yfinance", "TIINGO")
SESSION_MAX_GAP_DAYS = 4       # a weekend and a holiday, as in #1601
BATCH = 5_000
NOT_JUDGED = ("not_affected", "not_trust_evidence", "no_scoring_time")
FIELDS = ("id", "source_type", "ticker", "signal_date", "signal_hash", "old_outcome", "old_return", "old_scored_at",
          "new_outcome", "new_return", "entry_day", "entry_price", "eval_day", "eval_price")
# What the grade was judged on besides the grade itself. JSON, so no session setting changes the text.
_SIGNAL_HASH = "md5(jsonb_build_array(source_type, source_id, ticker, signal_date, signal_type, signal_value)::text)"

_ROWS_SQL = "SELECT " + _SIGNAL_HASH + """ AS signal_hash,
           id, source_type, ticker, signal_type, signal_date, signal_value, outcome, outcome_return, scored_at
    FROM signal_sources
    WHERE outcome IN ('CORRECT', 'WRONG') AND outcome_return IS NOT NULL AND ticker = :t
    ORDER BY id
"""
_TICKERS_SQL = """
    SELECT DISTINCT ticker FROM signal_sources
    WHERE outcome IN ('CORRECT', 'WRONG') AND ticker IS NOT NULL ORDER BY ticker
"""
_SPOTS_SQL = (
    "SELECT signal_date, spot_price FROM " + VISIBLE_DAILY_SIGNALS + " ods "
    "WHERE ticker = :t AND spot_price > 0 ORDER BY signal_date"
)
_UPDATE_SQL = """
    UPDATE signal_sources SET outcome = :outcome, outcome_return = :ret, scored_at = :at
    WHERE id = :id AND outcome = :was_outcome AND outcome_return IS NOT DISTINCT FROM CAST(:was_ret AS NUMERIC)
      AND scored_at = :was_at
      AND :signal_hash = """ + _SIGNAL_HASH
_DATABASE_SQL = """
    SELECT current_database() AS name, 'signal_sources'::regclass::oid::bigint AS table_oid,
           (SELECT system_identifier::text FROM pg_control_system()) AS cluster
"""


@dataclass(frozen=True)
class Series:
    """Prices by day, oldest first."""

    days: list[date]
    values: list[float]
    def on_or_before(self, day: date) -> tuple[date, float] | None:
        i = bisect.bisect_right(self.days, day)
        return (self.days[i - 1], self.values[i - 1]) if i else None


@dataclass(frozen=True)
class Closes:
    """The completed public closes of one ticker."""

    usable: dict[date, float]
    refused: dict[date, str]    # a close is on record but can't be used: the reason
    splits: tuple[date, ...]

    def named_by(self, day: date) -> tuple[date, float] | str:
        """The close of the session ``day`` names, or why there is none."""
        for back in range(SESSION_MAX_GAP_DAYS + 1):
            session = day - timedelta(days=back)
            if is_market_open(session):
                if session in self.usable:
                    return session, self.usable[session]
                return self.refused.get(session, "no_completed_close")
        return "no_completed_close"

    def split_between(self, start: date, end: date) -> bool:
        return any(start < day <= end for day in self.splits)

    def jumps_between(self, start: date, end: date) -> bool:
        part = [self.usable[d] for d in sorted(self.usable) if start <= d <= end]
        return any(max(a, b) / min(a, b) >= SPLIT_JUMP for a, b in zip(part, part[1:]))


def _day(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


def _pct(entry: float, end: float) -> float:
    return (end - entry) / entry * 100.0


def _is_price(value: float) -> bool:
    return math.isfinite(value) and value > 0    # PostgreSQL's ``> 0`` lets NaN through


def judge(row: dict[str, Any], spots: Series, closes: Any) -> tuple[str, dict[str, Any] | None]:
    """``(reason, change)``: ``change`` only for reason ``"regrade"``. ``closes()`` gives the public closes."""
    signal_day = _day(row["signal_date"])
    if row["source_type"] == QQ_GOV_CONTRACTS and is_calendar_dated_leftover(signal_day, row["signal_value"]):
        return "not_trust_evidence", None    # the scorer and trust leave these out too
    if row["scored_at"] is None:
        return "no_scoring_time", None
    eval_day = signal_day + timedelta(days=EVALUATION_WINDOWS.get(row["source_type"], 7))
    own = _extract_price(row["signal_value"], source_type=row["source_type"])
    old_entry = (signal_day, own) if own is not None else spots.on_or_before(signal_day)
    old_end = spots.on_or_before(eval_day)

    def is_old(leg: tuple[date, float] | None, day: date) -> bool:
        return leg is not None and (day - leg[0]).days > OPTIONS_MAX_AGE_DAYS

    if not (is_old(old_end, eval_day) or (own is None and is_old(old_entry, signal_day))):
        return "not_affected", None
    stored = float(row["outcome_return"])
    if old_entry is None or old_end is None or not math.isfinite(stored) or (
            not (_is_price(old_entry[1]) and _is_price(old_end[1]))
            or abs(_pct(old_entry[1], old_end[1]) - stored) > RETURN_TOLERANCE):
        return "old_price_does_not_reproduce_the_grade", None

    direction = _infer_signal_direction(row["signal_type"], row["signal_value"])
    if direction == "unknown":
        return "direction_unknown", None
    series = closes()
    start, end = series.named_by(signal_day), series.named_by(eval_day)
    if isinstance(start, str) or isinstance(end, str):
        return (start if isinstance(start, str) else str(end)), None
    if series.split_between(start[0], end[0]):
        return "recorded_split", None
    if series.jumps_between(start[0], end[0]):
        return "split_sized_jump", None
    entry = start[1]
    if own is not None:
        if not _is_price(own) or max(own, entry) / min(own, entry) > BASIS_RATIO:
            return "signal_price_on_another_basis", None
        entry = own
    move = _pct(entry, end[1])
    if not math.isfinite(move):
        return "new_return_not_finite", None
    hit = move > MOVE_THRESHOLD_PCT if direction == "bullish" else move < -MOVE_THRESHOLD_PCT
    return "regrade", {
        "id": row["id"], "source_type": row["source_type"], "ticker": row["ticker"],
        "signal_date": signal_day.isoformat(), "signal_hash": row["signal_hash"], "old_outcome": row["outcome"],
        "old_return": str(row["outcome_return"]), "old_scored_at": row["scored_at"].isoformat(),
        "new_outcome": "CORRECT" if hit else "WRONG", "new_return": round(move, 4),
        "entry_day": (signal_day if own is not None else start[0]).isoformat(), "entry_price": entry,
        "eval_day": end[0].isoformat(), "eval_price": end[1],
    }


def _closes(conn: Connection, ticker: str, first: date, last: date) -> Closes:
    """The completed closes, as traded, of the sessions named by ``[first, last]``, and the recorded split days."""
    symbol = yf_symbol(ticker.strip().upper()).replace(".", "-")
    if symbol.endswith("-USD"):
        return Closes({}, {}, ())    # trades every day; a New York session is not its close
    found = read_completed_closes_on_basis(
        conn, symbol, start=first - timedelta(days=SESSION_MAX_GAP_DAYS), end=last, boundary=us_listed_close_boundary,
        sources=CLOSE_SOURCES, as_of_ts=datetime.now(timezone.utc), basis_date=None)
    # The shared reader lets Yahoo alone price what can't split (an index). This repair asks for Tiingo throughout.
    tiingo = {d for d, c in found.items() if any(v[1] == "TIINGO" for v in c.vintages)}
    return Closes(
        {d: c.value for d, c in found.items() if c.usable and d in tiingo},
        {d: "closes_disagree" if c.ambiguous else "only_yahoo_close"
         for d, c in found.items() if not (c.usable and d in tiingo)},
        tuple(e.effective_date for e in read_splits(conn, symbol)))


def _digest(changes: list[dict[str, Any]], fix_live_at: datetime) -> str:
    """The identity of a plan: ``--fix-live-at`` and every change with what it rests on, by id."""
    lines = [fix_live_at.astimezone(timezone.utc).isoformat()]
    lines += [json.dumps([str(c[f]) for f in FIELDS]) for c in changes]
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def plan(conn: Connection, fix_live_at: datetime) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """The changes, and counts. Reads only."""
    changes: list[dict[str, Any]] = []
    reasons: Counter[str] = Counter()
    kept: dict[str, Counter[str]] = defaultdict(Counter)
    after_fix = 0
    for (ticker,) in conn.execute(text(_TICKERS_SQL)).fetchall():
        spot_rows = conn.execute(visible_sql(_SPOTS_SQL), {"t": ticker}).fetchall()
        if not spot_rows:
            continue    # the old lookup never priced this name from options
        spots = Series([_day(r[0]) for r in spot_rows], [float(r[1]) for r in spot_rows])
        rows = [dict(r._mapping) for r in conn.execute(text(_ROWS_SQL), {"t": ticker})]
        if not rows:
            continue
        days = [_day(r["signal_date"]) for r in rows]
        cache: list[Closes] = []

        def closes(_t: str = ticker, _d: list[date] = days, _c: list[Closes] = cache) -> Closes:
            if not _c:
                longest = max(EVALUATION_WINDOWS.values())
                _c.append(_closes(conn, _t, min(_d), max(_d) + timedelta(days=longest)))
            return _c[0]

        for row in rows:
            reason, change = judge(row, spots, closes)
            if reason not in NOT_JUDGED and row["scored_at"] >= fix_live_at:
                after_fix += reason != "old_price_does_not_reproduce_the_grade"
                continue
            reasons[reason] += 1
            if change is not None:
                changes.append(change)
            elif reason not in NOT_JUDGED:
                kept[reason][row["source_type"]] += 1
    changes.sort(key=lambda c: c["id"])
    by_type: dict[str, Counter[str]] = defaultdict(Counter)
    for c in changes:
        by_type[c["source_type"]][f"{c['old_outcome']}->{c['new_outcome']}"] += 1
    return changes, {
        "to_change": len(changes), "plan_digest": _digest(changes, fix_live_at), "affected_after_fix": after_fix, "reasons": dict(reasons),
        "changes_by_type": {k: dict(v) for k, v in sorted(by_type.items())},
        "kept_by_type": {k: dict(v) for k, v in kept.items()},
    }


Planner = Callable[[Connection, datetime], tuple[list[dict[str, Any]], dict[str, Any]]]


def _write(conn: Connection, rows: list[dict[str, Any]]) -> int:
    """Update every row or raise: each must still hold exactly what was read."""
    conn.execute(text("SET LOCAL lock_timeout = '10s'"))
    done = 0
    for i in range(0, len(rows), BATCH):
        done += conn.execute(text(_UPDATE_SQL), rows[i:i + BATCH]).rowcount
    return done


def _sync_folder(path: Path) -> None:
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _save_new(path: Path, data: bytes) -> None:
    """Create ``path`` for its owner only and return once it is on disk. Never replaces a file."""
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    _sync_folder(path)


def _evidence_bytes(changes: list[dict[str, Any]]) -> bytes:
    out = io.StringIO(newline="")
    writer = csv.DictWriter(out, FIELDS)
    writer.writeheader()
    writer.writerows(changes)
    return gzip.compress(out.getvalue().encode())


def _receipt_path(evidence: str) -> Path:
    return Path(evidence + ".receipt.json")


def _set_state(evidence: str, receipt: dict[str, Any], state: str) -> None:
    """Swap in the receipt with its new state, whole or not at all."""
    receipt["state"] = state
    receipt[f"{state}_at"] = datetime.now(timezone.utc).isoformat()
    path = _receipt_path(evidence)
    part = path.with_name(f"{path.name}.{os.getpid()}.part")
    _save_new(part, json.dumps(receipt, indent=1).encode())
    os.replace(part, path)
    _sync_folder(path)


def _database(conn: Connection) -> dict[str, Any]:
    return dict(conn.execute(text(_DATABASE_SQL)).one()._mapping)


def _apply(engine: Engine, rows: list[dict[str, Any]], summary: dict[str, Any], evidence: str,
           receipt: dict[str, Any], done_state: str, undone_state: str) -> int:
    """Write all rows in one transaction and record in the receipt how it ended."""
    with engine.connect() as conn:
        try:
            if _database(conn) != receipt["database"]:
                raise RuntimeError("connected to another database than the one that was read")
            done = _write(conn, rows)
        except BaseException:
            conn.rollback()
            _set_state(evidence, receipt, undone_state)
            raise
        if done != len(rows):
            conn.rollback()
            _set_state(evidence, receipt, undone_state)
            summary["refused"] = f"{done} of {len(rows)} rows still held what was read; rolled back"
            return 6
        conn.commit()    # if this raises, the outcome is unknown and the receipt keeps its last state
    _set_state(evidence, receipt, done_state)
    summary["written"] = done
    return 0


def run(engine: Engine, *, fix_live_at: datetime, apply: bool = False, expect: str | None = None,
        evidence: str | None = None, planner: Planner = plan) -> tuple[dict[str, Any], int]:
    """Plan the regrade, and write it if ``apply`` and ``expect`` is this plan's digest.

    ``planner`` decides what changes; ``regrade_to_session_closes.py`` brings its own.
    """
    if apply and evidence is None:
        raise ValueError("--apply needs --evidence")
    with engine.connect() as conn:
        conn.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
        # Some close series hold many stored pulls of each day: 24 s was measured for one name.
        conn.execute(text("SET LOCAL statement_timeout = '300s'"))
        database = _database(conn)
        changes, summary = planner(conn, fix_live_at)
        conn.rollback()
    if evidence:
        data = _evidence_bytes(changes)
        _save_new(Path(evidence), data)
        summary["evidence_sha256"] = hashlib.sha256(data).hexdigest()
    if summary["affected_after_fix"]:
        summary["refused"] = "grades newer than the given time would still change: the fix is not live; nothing written"
        return summary, 5
    if not apply:
        return summary, 0
    if expect != summary["plan_digest"]:
        summary["refused"] = "this is not the plan given in --expect; nothing written"
        return summary, 4
    at = datetime.now(timezone.utc)
    summary["regraded_at"] = at.isoformat()
    receipt = {
        "state": "writing", "database": database, "regraded_at": at.isoformat(), "fix_live_at": fix_live_at.isoformat(),
        "plan_digest": summary["plan_digest"], "evidence_sha256": summary["evidence_sha256"], "rows": len(changes),
        **({"plan_inputs": summary["plan_inputs"]} if "plan_inputs" in summary else {}),
    }
    _save_new(_receipt_path(str(evidence)), json.dumps(receipt, indent=1).encode())
    return summary, _apply(engine, [{
        "id": c["id"], "signal_hash": c["signal_hash"], "outcome": c["new_outcome"], "ret": c["new_return"], "at": at,
        "was_outcome": c["old_outcome"], "was_ret": c["old_return"],
        "was_at": datetime.fromisoformat(c["old_scored_at"]),
    } for c in changes], summary, str(evidence), receipt, "committed", "rolled_back")


def undo(engine: Engine, evidence: str) -> tuple[dict[str, Any], int]:
    """Put every old grade back, or none: each row must still hold exactly what the regrade wrote."""
    receipt = json.loads(_receipt_path(evidence).read_text())
    data = Path(evidence).read_bytes()
    summary: dict[str, Any] = {"to_restore": receipt["rows"], "receipt_state": receipt["state"]}
    with engine.connect() as conn:
        database = _database(conn)
    saved = []
    if receipt["state"] not in ("committed", "writing"):    # "writing": the row checks below settle it
        summary["refused"] = f"the receipt says {receipt['state']}; nothing to undo"
    elif hashlib.sha256(data).hexdigest() != receipt["evidence_sha256"]:
        summary["refused"] = "the saved grades are not the file this regrade wrote"
    elif database != receipt["database"]:
        summary["refused"] = "this is not the database that was regraded"
    else:
        saved = list(csv.DictReader(io.StringIO(gzip.decompress(data).decode(), newline="")))
        if len(saved) != receipt["rows"]:
            summary["refused"] = "the saved grades and the receipt differ in number"
    if "refused" in summary:
        return summary, 7
    return summary, _apply(engine, [{
        "id": int(c["id"]), "signal_hash": c["signal_hash"], "outcome": c["old_outcome"],
        "ret": c["old_return"] or None,    # a missing return is saved as an empty cell
        "at": datetime.fromisoformat(c["old_scored_at"]), "was_outcome": c["new_outcome"],
        "was_ret": c["new_return"] or None, "was_at": datetime.fromisoformat(receipt["regraded_at"]),
    } for c in saved], summary, evidence, receipt, "undone", receipt["state"])


def _instant(raw: str) -> datetime:
    value = datetime.fromisoformat(raw)
    if value.tzinfo is None:
        raise argparse.ArgumentTypeError("give the time zone, for example 2026-12-30T01:00:00+00:00")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--fix-live-at", type=_instant, help="when #1985 went live on the host that scores")
    parser.add_argument("--evidence", help="new gzip CSV file for the old and new grades")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--expect", metavar="DIGEST", help="plan_digest of the reviewed dry run")
    parser.add_argument("--undo", metavar="FILE", help="restore the old grades saved in FILE")
    args = parser.parse_args(argv)
    from db import get_engine

    if args.undo:
        summary, code = undo(get_engine(), args.undo)
    else:
        if args.fix_live_at is None:
            parser.error("--fix-live-at is required")
        if args.apply and (args.evidence is None or args.expect is None):
            parser.error("--apply needs --evidence and --expect")
        summary, code = run(get_engine(), fix_live_at=args.fix_live_at, apply=args.apply,
                            expect=args.expect, evidence=args.evidence)
    print(json.dumps(summary, indent=1))
    return code


if __name__ == "__main__":
    sys.exit(main())
