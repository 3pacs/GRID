"""Regrade stored signal results that differ from the rule new grades follow (#1601).

``regrade_stale_price_signals.py`` corrected the grades that an old options price had made. Others stay wrong:
closes read from another day, returns whose own sign contradicts the grade (the direction fault fixed
2026-05-13), windows graded before their last day had closed. This applies #1601's rule to every stored grade:
both ends of the window are the completed close of the session that day names, on one share basis, with the
scorer's own direction, windows and threshold. ``tests/test_regrade_to_session_closes.py`` runs the scorer and
this on the same rows and wants the same grades.

A row is touched only when its grade is CORRECT or WRONG, was written before ``--rule-live-at`` (when #1601 went
live on the host that scores) and the rule gives the other grade. ``--returns-too`` adds the rows that keep
their grade but whose stored return is off by more than 0.01 points. Everything else stays as stored and is
counted by reason; nothing is set to PENDING, so nothing can expire. A repair is stricter than a new grade in
two ways, because nobody looks at a stored one again:
- a move of 1.4 times or more between neighbouring closes is taken for an unrecorded split;
- a price that came with the signal must be within 1.25 times of that day's own close, on record.

``--as-of`` is the instant the prices are read at, so the write can repeat the trial's reading exactly. The
``plan_digest`` covers it, both options, the database and every change, so ``--expect`` approves all of them at once.

``--earlier-receipt`` names the receipt of each regrade already made: it must say "committed", for this database.
Rows such a regrade wrote and this one would write again are counted in ``rewrites_earlier_regrade``; while there are
any, the earlier regrade can only be undone after this one. The scorer writes PENDING rows only and a row another
writer changed after the plan stops the write, so nothing needs to be paused.

The counts keep corrected rows, ``agrees`` and ``cannot_check`` apart. A share of CORRECT over all stored grades mixes
in rows nobody can check.

Planning, evidence, receipt, write and undo are ``regrade_stale_price_signals.py``'s: a dry run (READ ONLY, one
snapshot) unless ``--apply`` with the reviewed ``plan_digest`` in ``--expect``; one transaction, or nothing; the
old grades on disk before the write; ``--undo FILE`` puts them back. The exit codes are the same too.
This corrects past grades; it is no evidence that a signal wins.
"""

from __future__ import annotations

import argparse
import functools
import hashlib
import importlib.util
import json
import math
import os
import sys
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

if __name__ == "__main__" and importlib.util.find_spec("config") is None:
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sqlalchemy import text
from sqlalchemy.engine import Connection

from evaluation.prices import (
    CLOSE_COMPLETED,
    CLOSE_MISSING,
    SESSION_MAX_GAP_DAYS,
    SessionClose,
    in_basis_of,
    recorded_splits,
    session_close_states,
    session_has_closed,
    session_on_or_before,
)
from ingestion.altdata.quiverquant_identity import is_calendar_dated_leftover
from intelligence.trust_scorer import (
    EVALUATION_WINDOWS,
    MOVE_THRESHOLD_PCT,
    QQ_GOV_CONTRACTS,
    _extract_price,
    _infer_signal_direction,
    is_priceable_ticker,
)
from scripts.regrade_stale_price_signals import (
    _ROWS_SQL,
    _TICKERS_SQL,
    BASIS_RATIO,
    RETURN_TOLERANCE,
    SPLIT_JUMP,
    _database,
    _day,
    _digest,
    _instant,
    _is_price,
    _pct,
    run,
    undo,
)

METHOD = "session-closes/1"    # change it with any change to judge()
SAME = "same_grade"
SAME_OTHER_RETURN = "same_grade_other_return"
_NO_RETURN_SQL = "SELECT count(*) FROM signal_sources WHERE outcome IN ('CORRECT', 'WRONG') AND outcome_return IS NULL"


@dataclass(frozen=True)
class Prices:
    """One ticker's closes as known at the plan's instant."""

    closes: dict[date, SessionClose]
    splits: list | None    # None: a split is recorded for something that cannot split

    def at(self, session: date) -> SessionClose:
        return self.closes.get(session) or SessionClose(session, CLOSE_MISSING)

    def jumps_between(self, start: date, end: date) -> bool:
        """An unrecorded split: two neighbouring closes, on one basis, too far apart for a move."""
        part = [in_basis_of(c.value, d, start, self.splits or []) for d, c in sorted(self.closes.items())
                if start <= d <= end and c.value is not None]
        return any(max(a, b) / min(a, b) >= SPLIT_JUMP for a, b in zip(part, part[1:]))


def judge(row: dict[str, Any], prices: Any, as_of: datetime) -> tuple[str, dict[str, Any] | None]:
    """``(reason, change)``; ``change`` when the rule gives another grade or return. ``prices()`` reads the closes."""
    ticker, signal_day = row["ticker"], _day(row["signal_date"])
    if row["source_type"] == QQ_GOV_CONTRACTS and is_calendar_dated_leftover(signal_day, row["signal_value"]):
        return "not_trust_evidence", None    # the scorer and trust leave these out too
    if row["scored_at"] is None:
        return "no_scoring_time", None
    direction = _infer_signal_direction(row["signal_type"], row["signal_value"])
    if direction == "unknown":
        return "direction_unknown", None
    if not is_priceable_ticker(ticker):
        return "not_priceable", None
    eval_date = signal_day + timedelta(days=EVALUATION_WINDOWS.get(row["source_type"], 7))
    start, end = (session_on_or_before(day, ticker=ticker) for day in (signal_day, eval_date))
    if start is None or end is None:
        return "no_session", None
    if not session_has_closed(end, as_of, ticker=ticker):
        return "window_not_over", None

    series = prices()
    first, last = series.at(start), series.at(end)
    for leg, close in (("entry", first), ("end", last)):
        if close.status != CLOSE_COMPLETED or close.value is None:
            return f"{leg}_close_{close.status}", None
    if series.splits is None:
        return "split_basis_unknown", None
    if series.jumps_between(start, end):
        return "split_sized_jump", None
    entry, last_price = first.value, in_basis_of(last.value, end, start, series.splits)
    own = _extract_price(row["signal_value"], source_type=row["source_type"])
    if own is not None:
        if last_price != last.value:
            return "signal_price_across_a_split", None
        if not _is_price(own) or max(own, entry) / min(own, entry) > BASIS_RATIO:
            return "signal_price_on_another_basis", None
        entry = own
    move = _pct(entry, last_price)
    if not math.isfinite(move):
        return "new_return_not_finite", None
    hit = move > MOVE_THRESHOLD_PCT if direction == "bullish" else move < -MOVE_THRESHOLD_PCT
    outcome, stored = "CORRECT" if hit else "WRONG", float(row["outcome_return"])
    change = {
        "id": row["id"], "source_type": row["source_type"], "ticker": ticker, "signal_date": signal_day.isoformat(),
        "signal_hash": row["signal_hash"], "old_outcome": row["outcome"], "old_return": str(row["outcome_return"]),
        "old_scored_at": row["scored_at"].isoformat(), "new_outcome": outcome, "new_return": round(move, 4),
        "entry_day": (signal_day if own is not None else start).isoformat(), "entry_price": entry,
        "eval_day": end.isoformat(), "eval_price": last.value,
    }
    if outcome != row["outcome"]:
        # The stored return is right and still contradicts the grade: the grading was at fault, not the price.
        same_return = math.isfinite(stored) and abs(stored - move) <= RETURN_TOLERANCE
        return ("regrade_by_direction" if same_return else "regrade_by_price"), change
    if not math.isfinite(stored) or abs(stored - move) > RETURN_TOLERANCE:
        return SAME_OTHER_RETURN, change
    return SAME, None


def _prices(conn: Connection, ticker: str, first: date, last: date, as_of: datetime) -> Prices:
    start = first - timedelta(days=SESSION_MAX_GAP_DAYS)
    return Prices(session_close_states(conn, ticker, start=start, end=last, as_of_ts=as_of),
                  recorded_splits(conn, ticker, start=start, end=last, as_of_ts=as_of))


def plan(conn: Connection, rule_live_at: datetime, *, as_of: datetime,
         returns_too: bool = False,
         earlier: Sequence[dict[str, Any]] = ()) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """The changes, and counts. Reads only. ``earlier``: the receipts of the regrades already made."""
    if not rule_live_at <= as_of <= datetime.now(timezone.utc):
        raise ValueError("the rule must be live by the as-of instant, and that must not be in the future")
    database = _database(conn)
    for receipt in earlier:
        if receipt["state"] != "committed" or receipt["database"] != database:
            raise ValueError(f"an earlier receipt says {receipt['state']}, or is for another database")
    changes: list[dict[str, Any]] = []
    reasons: Counter[str] = Counter()
    kept: dict[str, Counter[str]] = defaultdict(Counter)
    after = 0
    longest = timedelta(days=max(EVALUATION_WINDOWS.values()))
    for (ticker,) in conn.execute(text(_TICKERS_SQL)).fetchall():
        rows = [dict(r._mapping) for r in conn.execute(text(_ROWS_SQL), {"t": ticker})]
        if not rows:
            continue
        days = [_day(r["signal_date"]) for r in rows]
        read = functools.lru_cache(maxsize=1)(functools.partial(
            _prices, conn, ticker, min(days), max(days) + longest, as_of))
        for row in rows:
            reason, change = judge(row, read, as_of)
            wanted = change is not None and (returns_too or reason != SAME_OTHER_RETURN)
            if row["scored_at"] is not None and row["scored_at"] >= rule_live_at:
                after += wanted
                reasons["graded_after_the_rule"] += 1
                continue
            reasons[reason] += 1
            if wanted:
                changes.append(change)
            elif reason != SAME:
                kept[reason][row["source_type"]] += 1
    no_return = int(conn.execute(text(_NO_RETURN_SQL)).scalar_one())
    if no_return:
        reasons["no_stored_return"] = no_return
    changes.sort(key=lambda c: c["id"])
    by_type: dict[str, Counter[str]] = defaultdict(Counter)
    for c in changes:
        by_type[c["source_type"]][f"{c['old_outcome']}->{c['new_outcome']}"] += 1
    inputs = {"method": METHOD, "rule_live_at": rule_live_at.astimezone(timezone.utc).isoformat(),
              "as_of": as_of.astimezone(timezone.utc).isoformat(), "returns_too": returns_too, "database": database}
    bound = json.dumps([inputs, _digest(changes, rule_live_at)], sort_keys=True, default=str)
    written = {datetime.fromisoformat(r["regraded_at"]) for r in earlier}
    agrees = reasons[SAME] + reasons[SAME_OTHER_RETURN]
    return changes, {
        "to_change": len(changes), "plan_digest": hashlib.sha256(bound.encode()).hexdigest(), "plan_inputs": inputs,
        "agrees": agrees, "cannot_check": sum(reasons.values()) - agrees - reasons["graded_after_the_rule"]
        - sum(n for reason, n in reasons.items() if reason.startswith("regrade_by_")),
        "rewrites_earlier_regrade": sum(datetime.fromisoformat(c["old_scored_at"]) in written for c in changes),
        "affected_after_fix": after, "reasons": dict(+reasons),
        "changes_by_type": {k: dict(v) for k, v in sorted(by_type.items())},
        "kept_by_type": {k: dict(v) for k, v in sorted(kept.items())},
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rule-live-at", type=_instant, help="when #1601 went live on the host that scores")
    parser.add_argument("--as-of", type=_instant, help="read prices as known then; default now")
    parser.add_argument("--earlier-receipt", action="append", default=[], metavar="FILE",
                        help="receipt of a regrade already made; repeat for each")
    parser.add_argument("--returns-too", action="store_true", help="also correct returns under an unchanged grade")
    parser.add_argument("--evidence", help="new gzip CSV file for the old and new grades")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--expect", metavar="DIGEST", help="plan_digest of the reviewed dry run")
    parser.add_argument("--undo", metavar="FILE", help="restore the old grades saved in FILE")
    args = parser.parse_args(argv)
    now = datetime.now(timezone.utc)
    if not args.undo:
        if args.rule_live_at is None:
            parser.error("--rule-live-at is required")
        if not args.rule_live_at <= (args.as_of or now) <= now:
            parser.error("--rule-live-at must not be after --as-of, nor --as-of in the future")
        if args.apply and not (args.evidence and args.expect and args.as_of and args.earlier_receipt):
            parser.error("--apply needs --evidence, --expect, --earlier-receipt and the reviewed run's --as-of")
    from db import get_engine

    if args.undo:
        summary, code = undo(get_engine(), args.undo)
    else:
        summary, code = run(
            get_engine(), fix_live_at=args.rule_live_at, apply=args.apply, expect=args.expect, evidence=args.evidence,
            planner=functools.partial(plan, as_of=args.as_of or now, returns_too=args.returns_too, earlier=[
                json.loads(Path(p).read_text()) for p in args.earlier_receipt]))
    print(json.dumps(summary, indent=1))
    return code


if __name__ == "__main__":
    sys.exit(main())
