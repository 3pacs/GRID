"""Read-only parity count: the misses each postmortem caller selected before and after the one-rule change.

Slice E PR 1 (2026-12-03) moved every "which miss gets a postmortem" selector onto one rule
(``intelligence/miss_population.py``). This script counts, over one fixed window, the population each
caller would select under its own pre-change SQL (frozen below, verbatim apart from the alias and the
date parameter) and under the module, and explains the difference by reason. It writes nothing: the
whole run is one ``READ ONLY`` transaction under a statement timeout, rolled back at the end.

    python -m scripts.miss_population_parity --now 2026-12-03T00:00:00+00:00 --days 30

Callers: ``batch`` (unrecorded misses of the window), ``coverage`` (every recordable miss of the
window), ``backfill`` (unrecorded misses of any date) and ``runner`` (the retired
``scripts/parallel_postmortem_runner.py``; nothing selects through it after the change). The
pre-change windows were calendar dates (``date.today()`` / ``CURRENT_DATE`` minus ``days``); here that
date is the UTC date of ``--now``, so the run is repeatable. Rows a caller loses are classified:
``astrogrid``, ``direction`` (not CALL/PUT/BULLISH/BEARISH), ``unscored`` / ``undated``, ``after_now``
(dated after ``--now``), ``window_edge`` (between the old date cutoff and the new instant cutoff) or
``runner_retired`` (any other row the runner would have taken).

The database is ``GRID_PARITY_DB_URL`` when set (a disposable test server), else the GRID engine
(``db.get_engine``, the configured env file). No URL or credential is printed. Output: one JSON object.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import create_engine, text

from evaluation.realized_outcomes import GRADEABLE_DIRECTION_SQL
from intelligence.miss_population import PREDICTIONS, TRADES, Window, population_sql
from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS

STATEMENT_TIMEOUT_MS = 120_000

# ── The pre-change selectors, frozen (intelligence/postmortem.py, scripts/postmortem_backfill.py and
#    scripts/parallel_postmortem_runner.py at main a2ab80d2). Alias ``src``; ``:cutoff`` is a date. ──
_OLD_FINITE_PNL = "pnl_pct IS NOT NULL AND pnl_pct::float8 NOT IN ('NaN'::float8, 'Infinity'::float8, '-Infinity'::float8)"
_OLD_FINITE_RET = "actual_return IS NOT NULL AND ABS(actual_return) < 1e300"
_OLD_PRED_FROM = "FROM " + VISIBLE_ORACLE_PREDICTIONS + " src"
_OLD_TRADE_FROM = "FROM options_recommendations src"
_OLD_PRED_NOT_IN = " AND src.id NOT IN (SELECT prediction_id FROM trade_postmortems WHERE prediction_id IS NOT NULL)"
_OLD_TRADE_NOT_IN = " AND src.id NOT IN (SELECT trade_id FROM trade_postmortems WHERE trade_id IS NOT NULL)"

BEFORE: dict[str, dict[str, str]] = {
    "batch": {   # batch_postmortem phase 1 (without its per-run LIMIT)
        PREDICTIONS: _OLD_PRED_FROM + " WHERE src.verdict = 'miss' AND src.scored_at >= :cutoff AND "
        + _OLD_FINITE_PNL + " AND src.id NOT LIKE 'astrogrid:%'" + _OLD_PRED_NOT_IN,
        TRADES: _OLD_TRADE_FROM + " WHERE src.outcome IN ('LOSS', 'EXPIRED') AND src.closed_at >= :cutoff AND "
        + _OLD_FINITE_RET + _OLD_TRADE_NOT_IN,
    },
    "coverage": {   # postmortem_coverage's eligible count
        PREDICTIONS: _OLD_PRED_FROM + " WHERE src.verdict = 'miss' AND src.scored_at >= :cutoff AND "
        + _OLD_FINITE_PNL + " AND src.id NOT LIKE 'astrogrid:%'",
        TRADES: _OLD_TRADE_FROM + " WHERE src.outcome IN ('LOSS', 'EXPIRED') AND src.closed_at >= :cutoff AND "
        + _OLD_FINITE_RET,
    },
    "backfill": {   # postmortem_backfill count_unrecorded (no window; its "no date" bucket included)
        PREDICTIONS: _OLD_PRED_FROM + " WHERE src.verdict = 'miss' AND " + _OLD_FINITE_PNL
        + " AND src.id NOT LIKE 'astrogrid:%'"
        " AND NOT EXISTS (SELECT 1 FROM trade_postmortems tp WHERE tp.prediction_id = src.id)",
        TRADES: _OLD_TRADE_FROM + " WHERE src.outcome IN ('LOSS', 'EXPIRED') AND " + _OLD_FINITE_RET
        + " AND NOT EXISTS (SELECT 1 FROM trade_postmortems tp WHERE tp.trade_id = src.id)",
    },
    "runner": {   # parallel_postmortem_runner (CURRENT_DATE - days, here the fixed :cutoff; no AstroGrid filter)
        PREDICTIONS: _OLD_PRED_FROM + " WHERE src.verdict = 'miss' AND src.scored_at >= :cutoff AND "
        + _OLD_FINITE_PNL + _OLD_PRED_NOT_IN,
        TRADES: _OLD_TRADE_FROM + " WHERE src.outcome IN ('LOSS', 'EXPIRED') AND src.closed_at >= :cutoff AND "
        + _OLD_FINITE_RET + _OLD_TRADE_NOT_IN,
    },
}

_REASON_SQL = {
    PREDICTIONS: (
        "CASE WHEN o.id LIKE 'astrogrid:%' THEN 'astrogrid'"
        " WHEN o.direction IS NULL OR o.direction NOT IN " + GRADEABLE_DIRECTION_SQL + " THEN 'direction'"
        " WHEN o.scored_at IS NULL THEN 'unscored'"
        " WHEN o.scored_at > :mp_now THEN 'after_now'"
        " ELSE CAST(:else_reason AS text) END"
    ),
    TRADES: (
        "CASE WHEN o.closed_at IS NULL THEN 'undated'"
        " WHEN o.closed_at > :mp_now THEN 'after_now'"
        " ELSE CAST(:else_reason AS text) END"
    ),
}
_TABLE = {PREDICTIONS: "oracle_predictions", TRADES: "options_recommendations"}


def _after(caller: str, source: str, now: datetime, days: int) -> tuple[str, dict[str, Any]] | None:
    """The module's selection for ``caller`` (None: the caller no longer exists)."""
    if caller == "runner":
        return None
    window = Window(now=now) if caller == "backfill" else Window.last_days(now, days)
    return population_sql(source, window, unrecorded=caller != "coverage")


def compare(conn: Any, now: datetime, days: int) -> dict[str, Any]:
    """Before / after counts per caller and source, with the reasons for every row a caller loses."""
    cutoff = now.astimezone(timezone.utc).date() - timedelta(days=days)
    out: dict[str, Any] = {}
    for caller, sources in BEFORE.items():
        out[caller] = {}
        for source, before_sql in sources.items():
            after = _after(caller, source, now, days)
            # A row lost for none of the rule's reasons: the window moved (a date cutoff became an instant),
            # or, for the runner, the caller itself is gone.
            params: dict[str, Any] = {"cutoff": cutoff, "mp_now": now,
                                      "else_reason": "runner_retired" if after is None else "window_edge"}
            after_sql = "SELECT NULL::text AS id WHERE FALSE"
            if after is not None:
                after_from, after_params = after
                params.update(after_params)
                after_sql = "SELECT src.id::text AS id " + after_from
            ctes = "WITH b AS (SELECT src.id::text AS id " + before_sql + "), a AS (" + after_sql + ")"
            row = conn.execute(text(
                ctes + " SELECT (SELECT COUNT(*) FROM b), (SELECT COUNT(*) FROM a),"
                " (SELECT COUNT(*) FROM (SELECT id FROM b EXCEPT SELECT id FROM a) lost),"
                " (SELECT COUNT(*) FROM (SELECT id FROM a EXCEPT SELECT id FROM b) gained)"
            ), params).fetchone()
            reasons = conn.execute(text(
                ctes + " SELECT " + _REASON_SQL[source] + " AS reason, COUNT(*) FROM"
                " (SELECT id FROM b EXCEPT SELECT id FROM a) lost JOIN " + _TABLE[source]
                + " o ON o.id::text = lost.id GROUP BY 1 ORDER BY 1"
            ), params).fetchall()
            out[caller][source] = {
                "before": int(row[0]), "after": int(row[1]) if after is not None else None,
                "lost": int(row[2]), "gained": int(row[3]),
                "lost_by_reason": {str(r[0]): int(r[1]) for r in reasons},
            }
    return out


def run(engine: Any, now: datetime, days: int) -> dict[str, Any]:
    """``compare`` inside one READ ONLY transaction that is always rolled back."""
    with engine.connect() as conn:
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SELECT set_config('statement_timeout', :t, true)"), {"t": f"{STATEMENT_TIMEOUT_MS}ms"})
        try:
            result = compare(conn, now, days)
        finally:
            conn.rollback()
    return {"now": now.isoformat(), "days": int(days), "read_only": True, "callers": result}


def _parse_now(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError("--now needs a UTC offset, e.g. 2026-12-03T00:00:00+00:00")
    return parsed.astimezone(timezone.utc)


def _engine() -> Any:
    url = os.environ.get("GRID_PARITY_DB_URL")
    if url:
        return create_engine(url, pool_pre_ping=True)
    from db import get_engine

    return get_engine()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--now", type=_parse_now, required=True, help="Aware instant the window ends at.")
    ap.add_argument("--days", type=int, default=30, help="Window length for batch, coverage and runner.")
    args = ap.parse_args(argv)
    print(json.dumps(run(_engine(), args.now, args.days), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
