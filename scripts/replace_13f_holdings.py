#!/usr/bin/env python3
"""Put the rebuilt 13F quarters in place of the stored ones, or undo a run.

See ``ingestion/altdata/replace_13f_holdings.py``. ``apply`` and ``undo`` change
``institutional_holdings`` and need ``--yes``: on production that is the owner's
decision, after reading ``plan``.

Usage:
    python scripts/replace_13f_holdings.py plan                                # writes nothing
    python scripts/replace_13f_holdings.py apply --run-id NAME --yes --max-quarters 20
    python scripts/replace_13f_holdings.py apply --run-id NAME --yes           # carries on where it stopped
    python scripts/replace_13f_holdings.py undo --run-id NAME --yes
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
from ingestion.altdata.replace_13f_holdings import HoldingsReplacement  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replace stored 13F holdings with the rebuilt ones.")
    parser.add_argument("action", choices=("plan", "apply", "undo"))
    parser.add_argument("--run-id", help="Name of the run. Undo takes the same name.")
    parser.add_argument("--max-quarters", type=int, help="Stop after this many filer-quarters (apply).")
    parser.add_argument("--yes", action="store_true", help="Change the stored rows.")
    args = parser.parse_args(argv)
    if args.action != "plan" and not (args.yes and args.run_id):
        print(f"{args.action} changes institutional_holdings: it needs --run-id and --yes")
        return 2

    job = HoldingsReplacement(get_engine())
    if args.action == "plan":
        counts = job.plan()
    elif args.action == "apply":
        counts = job.apply(args.run_id, max_quarters=args.max_quarters)
    else:
        counts = job.undo(args.run_id)
    for what, number in sorted(counts.items()):
        print(f"{number:>9}  {what}")
    if not counts:
        print("nothing to do")
    return 0


if __name__ == "__main__":
    sys.exit(main())
