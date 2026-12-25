#!/usr/bin/env python3
"""Read the stored 13F quarters again into a side table, or compare the result.

``institutional_holdings`` is never written. See
``ingestion/altdata/rebuild_13f_holdings.py`` for what is read and why.

Usage:
    python scripts/rebuild_13f_holdings.py plan                      # what is left, no EDGAR request, no write
    python scripts/rebuild_13f_holdings.py run --max-quarters 20     # a trial
    python scripts/rebuild_13f_holdings.py run --max-minutes 60      # stops by itself; run again to carry on
    python scripts/rebuild_13f_holdings.py run --filers berkshire_hathaway
    python scripts/rebuild_13f_holdings.py compare                   # reads both tables
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

# Ensure repo root is importable.
_REPO_ROOT = str(Path(__file__).resolve().parent.parent)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)
os.chdir(_REPO_ROOT)

from db import get_engine  # noqa: E402
from ingestion.altdata.rebuild_13f_holdings import HoldingsRebuild  # noqa: E402
from ingestion.altdata.sec_13f_live import filer_by_key  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Rebuild stored 13F holdings into a side table.")
    parser.add_argument("action", choices=("plan", "run", "compare"))
    parser.add_argument("--filers", help="Comma-separated filer keys (default: every filer with stored rows).")
    parser.add_argument("--max-quarters", type=int, help="Stop after this many filer-quarters.")
    parser.add_argument("--max-minutes", type=float, help="Start no new filer-quarter after this long.")
    args = parser.parse_args(argv)

    filers = None
    if args.filers:
        keys = [key.strip() for key in args.filers.split(",") if key.strip()]
        filers = [filer_by_key(key) for key in keys]
        unknown = [key for key, filer in zip(keys, filers) if filer is None]
        if unknown:
            print(f"Unknown filer key: {', '.join(unknown)}")
            return 2

    rebuild = HoldingsRebuild(get_engine())
    if args.action == "plan":
        todo = rebuild.outstanding(filers)
        quarters = sum(len(q) for q in todo.values())
        print(f"{quarters} filer-quarters of {len(todo)} filers left, {sum(sum(q.values()) for q in todo.values())} stored rows")
        return 0
    if args.action == "run":
        outcomes = rebuild.run(
            filers, max_quarters=args.max_quarters,
            max_seconds=None if args.max_minutes is None else args.max_minutes * 60)
        print(", ".join(f"{n} {status}" for status, n in sorted(outcomes.items())) or "nothing left to read")
        return 1 if outcomes and set(outcomes) == {"error"} else 0

    result = rebuild.compare()
    print("status, unit from, filer-quarters, stored rows, rebuilt rows")
    for row in result["quarters"]:
        print("  " + " | ".join(str(v) for v in row))
    print("status, shares, value, lines, filer-quarters")
    for row in result["lines"]:
        print("  " + " | ".join(str(v) for v in row))
    return 0


if __name__ == "__main__":
    sys.exit(main())
