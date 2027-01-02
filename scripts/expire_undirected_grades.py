"""Expire the stored grades of signals that name no direction.

Until #421 (2026-09-10) the scorer marked a signal it could not read as WRONG: an off-exchange volume, a lobbying
report, a new bill. Such a signal says nothing about up or down, so the grade is not a miss. The scorer now leaves it
PENDING and, once it is past its age limit, EXPIRED. This gives the old rows the same end: EXPIRED, without a return.

A row is touched only when its grade is CORRECT or WRONG, was written before ``--rule-live-at`` (when #421 went live on
the host that scores), the scorer's own reading finds no direction, and the scorer would have expired it by ``--as-of``.
Everything else stays as stored and is counted by reason.

Trust is not written here. The next trust cycle recounts it, and a feed left without any grade gets its prior back
(``trust_scorer._STORED_COUNTS_SQL``), so that code must be live first.

Planning, evidence, receipt, write and undo are ``regrade_stale_price_signals.py``'s: a dry run (READ ONLY, one
snapshot) unless ``--apply`` with the reviewed ``plan_digest`` in ``--expect``; one transaction, or nothing; the old
grades on disk before the write; ``--undo FILE`` puts them back. The exit codes are the same too. ``plan_digest``
covers the method, both instants, the database and every change.
"""

from __future__ import annotations

import argparse
import functools
import hashlib
import importlib.util
import json
import os
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from typing import Any

if __name__ == "__main__" and importlib.util.find_spec("config") is None:
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sqlalchemy import text
from sqlalchemy.engine import Connection

from ingestion.altdata.quiverquant_identity import is_calendar_dated_leftover
from intelligence.trust_scorer import QQ_GOV_CONTRACTS, EVALUATION_WINDOWS, _expires_after, _infer_signal_direction
from scripts.regrade_stale_price_signals import _SIGNAL_HASH, _database, _day, _digest, _instant, run, undo

METHOD = "expire-undirected/2"    # change it with any change to judge()
_ROWS_SQL = "SELECT " + _SIGNAL_HASH + """ AS signal_hash,
           id, source_type, ticker, signal_type, signal_date, signal_value, outcome, outcome_return, scored_at
    FROM signal_sources
    WHERE outcome IN ('CORRECT', 'WRONG')
"""


def judge(row: dict[str, Any], as_of: datetime) -> tuple[str, dict[str, Any] | None]:
    """``(reason, change)``; ``change`` only for reason ``"expire"``."""
    signal_day = _day(row["signal_date"])
    if row["source_type"] == QQ_GOV_CONTRACTS and is_calendar_dated_leftover(signal_day, row["signal_value"]):
        return "not_trust_evidence", None    # the scorer never expires these, and trust leaves them out
    if _infer_signal_direction(row["signal_type"], row["signal_value"]) != "unknown":
        return "has_direction", None
    if row["scored_at"] is None:
        return "no_scoring_time", None
    limit = _expires_after(EVALUATION_WINDOWS.get(row["source_type"], 7))
    if (as_of.astimezone(timezone.utc).date() - signal_day).days <= limit:
        return "not_past_the_age_limit", None
    old_return = row["outcome_return"]
    return "expire", {
        "id": row["id"], "source_type": row["source_type"], "ticker": row["ticker"],
        "signal_date": signal_day.isoformat(), "signal_hash": row["signal_hash"], "old_outcome": row["outcome"],
        "old_return": None if old_return is None else str(old_return), "old_scored_at": row["scored_at"].isoformat(),
        "new_outcome": "EXPIRED", "new_return": None,
        "entry_day": None, "entry_price": None, "eval_day": None, "eval_price": None,
    }


def plan(conn: Connection, rule_live_at: datetime, *, as_of: datetime) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """The changes, and counts. Reads only."""
    if not rule_live_at <= as_of <= datetime.now(timezone.utc):
        raise ValueError("the rule must be live by the as-of instant, and that must not be in the future")
    changes: list[dict[str, Any]] = []
    reasons: Counter[str] = Counter()
    by_type: dict[str, Counter[str]] = defaultdict(Counter)
    after = 0
    for found in conn.execute(text(_ROWS_SQL), execution_options={"yield_per": 5_000}):
        row = dict(found._mapping)
        reason, change = judge(row, as_of)
        if change is not None and row["scored_at"] >= rule_live_at:
            after += 1
            reason, change = "graded_after_the_rule", None
        reasons[reason] += 1
        if change is not None:
            changes.append(change)
            by_type[row["source_type"]][f"{row['outcome']}->EXPIRED"] += 1
    changes.sort(key=lambda c: c["id"])
    inputs = {"method": METHOD, "rule_live_at": rule_live_at.astimezone(timezone.utc).isoformat(),
              "as_of": as_of.astimezone(timezone.utc).isoformat(), "database": _database(conn)}
    bound = json.dumps([inputs, _digest(changes, rule_live_at)], sort_keys=True, default=str)
    return changes, {
        "to_change": len(changes), "plan_digest": hashlib.sha256(bound.encode()).hexdigest(), "plan_inputs": inputs,
        "affected_after_fix": after, "reasons": dict(reasons),
        "changes_by_type": {k: dict(v) for k, v in sorted(by_type.items())},
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rule-live-at", type=_instant, help="when #421 went live on the host that scores")
    parser.add_argument("--as-of", type=_instant, help="judge the age limit at this instant; default now")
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
        if args.apply and not (args.evidence and args.expect and args.as_of):
            parser.error("--apply needs --evidence, --expect and the reviewed run's --as-of")
    from db import get_engine

    if args.undo:
        summary, code = undo(get_engine(), args.undo)
    else:
        summary, code = run(get_engine(), fix_live_at=args.rule_live_at, apply=args.apply, expect=args.expect,
                            evidence=args.evidence, planner=functools.partial(plan, as_of=args.as_of or now))
    print(json.dumps(summary, indent=1))
    return code


if __name__ == "__main__":
    sys.exit(main())
