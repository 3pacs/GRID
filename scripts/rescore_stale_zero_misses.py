"""Rescore the stale-zero oracle misses of GRID#1583 under the live grading rule.

Owner's ruling on #1583 (2026-12-11): "rescore the 1,013 misses". These are
the predictions whose postmortem stores an exact 0 return: each is an
``oracle_predictions`` miss with ``pnl_pct = 0`` that the scorer of April
2026 produced from a stale price (exit equal to entry; see
``intelligence.postmortem.stored_return_fraction``).

What it does:

1. Selects the prediction ids (read only) and refuses unless their number is
   ``--expect``.
2. Takes a fingerprint of those ``oracle_predictions`` rows (count + sha256
   over every column, ordered by id), and refuses unless every id is a stored
   miss with ``pnl_pct = 0`` (the set the ruling names, and nothing else).
   Both are reads; nothing is written before these checks pass.
3. Runs :func:`evaluation.realized_outcomes.rescore_predictions` under
   ``LIVE_RULE`` for exactly those ids. Dry run (READ ONLY) unless
   ``--apply``; with ``--apply`` it appends one row per Verdict / No data to
   ``oracle_prediction_rescores`` (exploratory hindsight, never official,
   ON CONFLICT DO NOTHING, append-only by trigger).
4. Takes the fingerprint again and exits non-zero if it changed (that detects
   a change by anyone during the run; this script never writes those rows).
5. With ``--apply``: exits non-zero unless ``expect`` rescore rows of this
   scoring version now exist for the ids.

``oracle_predictions`` and ``oracle_models`` are never written. Prints one JSON
summary. Exit codes: 0 done; 3 the original rows changed; 4 wrong count; 5 a
selected id is not a stored miss with pnl_pct = 0; 6 short append.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import sys
from collections.abc import Sequence
from typing import Any

if __name__ == "__main__" and importlib.util.find_spec("config") is None:
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import Engine

from evaluation.realized_outcomes import LIVE_RULE, RESCORE_TABLE, rescore_predictions

# The #1583 set: a prediction postmortem whose stored actual_return is an exact
# number equal to 0 (PostgreSQL: full_analysis is JSONB).
STALE_ZERO_IDS_SQL = """
    SELECT DISTINCT tp.prediction_id
    FROM trade_postmortems tp
    WHERE tp.prediction_id IS NOT NULL
      AND (tp.full_analysis->>'actual_return') ~ '^-?[0-9.eE+-]+$'
      AND (tp.full_analysis->>'actual_return')::numeric = 0
    ORDER BY tp.prediction_id
"""

_ROWS_SQL = text(
    "SELECT * FROM oracle_predictions WHERE id IN :ids ORDER BY id"
).bindparams(bindparam("ids", expanding=True))

# Every selected id must be a stored miss with an exact 0 return.
_PRIOR_STATE_SQL = text(
    "SELECT COUNT(*) FROM oracle_predictions"
    " WHERE id IN :ids AND verdict = 'miss' AND pnl_pct = 0"
).bindparams(bindparam("ids", expanding=True))

_APPENDED_SQL = text(
    "SELECT COUNT(*) FROM oracle_prediction_rescores"
    " WHERE scoring_version = :v AND prediction_id IN :ids"
).bindparams(bindparam("ids", expanding=True))


def select_ids(engine: Engine) -> list[str]:
    """The #1583 stale-zero prediction ids, read in a READ ONLY transaction."""
    with engine.connect() as conn:
        if engine.dialect.name == "postgresql":
            conn.execute(text("SET TRANSACTION READ ONLY"))
        ids = [str(r[0]) for r in conn.execute(text(STALE_ZERO_IDS_SQL))]
        conn.rollback()
    return ids


def fingerprint(engine: Engine, ids: Sequence[str]) -> dict[str, Any]:
    """Count and sha256 of the ``oracle_predictions`` rows for ``ids`` (every column)."""
    digest = hashlib.sha256()
    count = 0
    with engine.connect() as conn:
        if engine.dialect.name == "postgresql":
            conn.execute(text("SET TRANSACTION READ ONLY"))
        result = conn.execute(_ROWS_SQL, {"ids": list(ids)})
        columns = list(result.keys())
        for row in result:
            digest.update(json.dumps(dict(zip(columns, row)), default=str,
                                     sort_keys=True).encode())
            digest.update(b"\n")
            count += 1
        conn.rollback()
    return {"rows": count, "sha256": digest.hexdigest()}


def stale_zero_misses(engine: Engine, ids: Sequence[str]) -> int:
    """How many of ``ids`` are stored misses with ``pnl_pct = 0``."""
    with engine.connect() as conn:
        if engine.dialect.name == "postgresql":
            conn.execute(text("SET TRANSACTION READ ONLY"))
        n = conn.execute(_PRIOR_STATE_SQL, {"ids": list(ids)}).scalar()
        conn.rollback()
    return int(n or 0)


def appended(engine: Engine, ids: Sequence[str], version: str) -> int:
    with engine.connect() as conn:
        n = conn.execute(_APPENDED_SQL, {"v": version, "ids": list(ids)}).scalar()
        conn.rollback()
    return int(n or 0)


def run(engine: Engine, *, expect: int, apply: bool,
        ids: Sequence[str] | None = None) -> tuple[dict[str, Any], int]:
    """Return (summary, exit code). ``ids`` overrides the selection (tests)."""
    ids = sorted(set(ids if ids is not None else select_ids(engine)))
    summary: dict[str, Any] = {"selected": len(ids), "expected": expect,
                               "rule": LIVE_RULE.version}
    if len(ids) != expect:
        summary["refused"] = f"selected {len(ids)} ids, expected {expect}; nothing run"
        return summary, 4
    before = fingerprint(engine, ids)
    summary["predictions_before"] = before
    misses = stale_zero_misses(engine, ids)
    summary["stored_zero_misses"] = misses
    if before["rows"] != expect or misses != expect:
        summary["refused"] = (f"{before['rows']} of {expect} ids are predictions and {misses} are "
                              "stored misses with pnl_pct = 0; nothing run")
        return summary, 5
    rescore = rescore_predictions(engine, rule=LIVE_RULE, prediction_ids=ids, apply=apply)
    summary["rescore"] = rescore.summary()
    after = fingerprint(engine, ids)
    summary["predictions_after"] = after
    summary["predictions_unchanged"] = before == after
    if apply:
        summary["rescore_rows_for_ids"] = appended(engine, ids, rescore.scoring_version)
    if before != after:
        summary["error"] = "oracle_predictions rows changed during the run"
        return summary, 3
    if apply and summary["rescore_rows_for_ids"] != expect:
        summary["error"] = (f"{summary['rescore_rows_for_ids']} rescore rows exist for the ids, "
                            f"expected {expect}")
        return summary, 6
    return summary, 0


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--expect", type=int, required=True,
                    help="Refuse unless exactly this many ids are selected (#1583: 1013).")
    ap.add_argument("--apply", action="store_true",
                    help=f"Append the outcomes to {RESCORE_TABLE}. Without it: a READ ONLY dry run.")
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    from config import settings

    summary, code = run(create_engine(settings.DB_URL), expect=args.expect, apply=args.apply)
    print(json.dumps(summary, indent=2, default=str, sort_keys=True))
    return code


if __name__ == "__main__":
    sys.exit(main())
