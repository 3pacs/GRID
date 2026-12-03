#!/usr/bin/env python3
"""READ ONLY parity of oracle_expiry_close_v2 (read_window) vs oracle_expiry_close_v2_1.

Both readers grade the same recently graded predictions at one instant: v2's
frozen ``read_window`` loader (scripts/score_oracle_trades.py) and this
module's ``PostgresSettledMarket`` (``read_completed_closes``). The report
separates outcomes that change (status, verdict or No data reason) from
outcomes that stay the same but rest on a different price or provenance:
the close value, the stored move (2 dp), the source, the receipt instant and
the split factor. Every gradeable direction counts (CALL, PUT, BULLISH,
BEARISH). On PostgreSQL every read shares one REPEATABLE READ, READ ONLY
snapshot; nothing is written.

    python -m scripts.realized_outcome_parity --days 45
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from collections.abc import Sequence
from datetime import date, datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

import evaluation.realized_outcomes as ro

# Every direction the live grader grades (CALL, PUT and their BULLISH /
# BEARISH aliases), from the same mapping the grader reads.
_GRADED_SQL = """
    SELECT id, ticker, direction, entry_price, expiry, created_at, expected_move_pct,
           null_write_policy, model_name, confidence
    FROM oracle_predictions
    WHERE verdict IN ('hit', 'partial', 'miss', 'no_data')
      AND direction IN """ + ro.GRADEABLE_DIRECTION_SQL + """
      AND expiry > :since AND expiry <= :today
    ORDER BY expiry, id
"""
# One snapshot for every read (PostgreSQL): under the default READ COMMITTED
# each SELECT sees its own snapshot, so a close ingested mid-run would read as
# a difference between the readers. Must be the transaction's first statement.
_SNAPSHOT_SQL = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
_MAX_EXAMPLES = 20


def _day(v: Any) -> date:
    if isinstance(v, datetime):
        return v.date()
    return v if isinstance(v, date) else date.fromisoformat(str(v)[:10])


def _old_market(conn: Any, tickers: Sequence[str], start: Any, end: Any,
                now: datetime) -> ro.InMemorySettledMarket:
    import scripts.score_oracle_trades as sot

    book = sot.load_expiry_closes(conn, list(tickers), start, end, as_of_ts=now)
    return ro.InMemorySettledMarket(
        {t: [ro.CloseVintage(t, d, o.value, o.source, o.pull_timestamp) for d, o in by_d.items()]
         for t, by_d in book.items()},
        sot.load_split_book(conn, list(tickers), as_of_ts=now),
    )


def _new_market(conn: Any, tickers: Sequence[str], start: Any, end: Any,
                now: datetime) -> ro.InMemorySettledMarket:
    pg = ro.PostgresSettledMarket(conn)
    return ro.InMemorySettledMarket(
        {t: list(pg.close_vintages(t, start=start, end=end, known_at=now,
                                   settled_after=lambda d, t=t: ro.session_settled_utc(t, d)))
         for t in tickers},
        {t: pg.split_events(t, known_at=now) for t in tickers},
    )


def _same_outcome_deltas(a: ro.RealizedOutcome, b: ro.RealizedOutcome) -> list[str]:
    if a.status != ro.STATUS_VERDICT:
        return []
    out = []
    if a.raw_close != b.raw_close:
        out.append("close")
    if round(a.move_pct, 2) != round(b.move_pct, 2):
        out.append("stored_move")
    va, vb = a.evidence[0], b.evidence[0]
    if va.source != vb.source:
        out.append("source")
    if va.received_at != vb.received_at:
        out.append("received_at")
    if abs((a.split_factor or 1.0) - (b.split_factor or 1.0)) > 1e-9:
        out.append("split_factor")
    return out


def parity(engine: Engine, *, days: int = 45, now: datetime | None = None) -> dict[str, Any]:
    """Grade recent graded predictions under both readers; return the report."""
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    pg = engine.dialect.name == "postgresql"
    with engine.connect() as conn:
        if pg:
            conn.execute(text(_SNAPSHOT_SQL))
            conn.execute(text("SET LOCAL statement_timeout = '600s'"))
        rows = conn.execute(text(_GRADED_SQL), {
            "since": (now - timedelta(days=days)).date(), "today": now.date(),
        }).fetchall()
        preds = [ro.Prediction(*r) for r in rows]
        tickers = sorted({p.ticker for p in preds})
        dates = [_day(p.expiry) for p in preds] or [now.date()]
        start, end = min(dates) - timedelta(days=7), max(dates)
        old = _old_market(conn, tickers, start, end, now)
        new = _new_market(conn, tickers, start, end, now)
        conn.rollback()

    counts: Counter = Counter()
    transitions: Counter = Counter()
    deltas: Counter = Counter()
    by_direction: Counter = Counter()
    max_close_rel = 0.0
    max_move_pp = 0.0
    changed: list[dict[str, Any]] = []
    same: list[dict[str, Any]] = []
    for p in preds:
        a = ro.realize(p, old, now=now, rule=ro.V2_1)
        b = ro.realize(p, new, now=now, rule=ro.V2_1)
        counts["predictions"] += 1
        by_direction[str(p.direction)] += 1
        if (a.status, a.verdict, a.reason) != (b.status, b.verdict, b.reason):
            counts["outcome_differs"] += 1
            transitions[f"{a.verdict or a.reason or a.status}->{b.verdict or b.reason or b.status}"] += 1
            if len(changed) < _MAX_EXAMPLES:
                changed.append({"id": p.id, "ticker": p.ticker, "expiry": str(p.expiry),
                                "old": [a.status, a.verdict, a.reason], "new": [b.status, b.verdict, b.reason],
                                "old_close": a.raw_close, "new_close": b.raw_close})
            continue
        kinds = _same_outcome_deltas(a, b)
        if not kinds:
            counts["identical"] += 1
            continue
        counts["same_outcome_other_price_or_provenance"] += 1
        deltas.update(kinds)
        max_close_rel = max(max_close_rel, abs(b.raw_close - a.raw_close) / a.raw_close)
        max_move_pp = max(max_move_pp, abs(b.move_pct - a.move_pct))
        if len(same) < _MAX_EXAMPLES:
            same.append({"id": p.id, "ticker": p.ticker, "expiry": str(p.expiry), "deltas": kinds,
                         "old": [a.raw_close, a.evidence[0].source, str(a.evidence[0].received_at)],
                         "new": [b.raw_close, b.evidence[0].source, str(b.evidence[0].received_at)]})
    return {
        "as_of": now.isoformat(),
        "days": days,
        "snapshot": "repeatable_read_read_only" if pg else "single_connection",
        "directions": sorted(ro.GRADEABLE_DIRECTIONS),
        "predictions_by_direction": dict(sorted(by_direction.items())),
        "counts": dict(sorted(counts.items())),
        "changed_outcomes": dict(sorted(transitions.items())),
        "same_outcome_deltas": dict(sorted(deltas.items())),
        "max_close_rel_diff": max_close_rel,
        "max_move_diff_pp": max_move_pp,
        "changed_examples": changed,
        "same_outcome_examples": same,
    }


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--days", type=int, default=45, help="expiries in the last N days (default 45)")
    args = ap.parse_args(argv)
    from sqlalchemy import create_engine

    from config import settings

    print(json.dumps(parity(create_engine(settings.DB_URL), days=args.days), indent=2, default=str))


if __name__ == "__main__":
    main()
