#!/usr/bin/env python3
"""Put the rebuilt 13F quarters in place of the stored ones, or undo a run.

See ``ingestion/altdata/replace_13f_holdings.py``. ``apply`` and ``undo`` change
``institutional_holdings`` and need ``--yes``: on production that is the owner's
decision about one saved plan. ``apply`` does what that plan says and nothing
else; it prints the run id that ``undo`` takes.

Usage:
    python scripts/replace_13f_holdings.py plan --save PLAN.json        # changes no table
    python scripts/replace_13f_holdings.py apply --plan PLAN.json --yes --max-quarters 20
    python scripts/replace_13f_holdings.py apply --plan PLAN.json --yes # carries on where it stopped
    python scripts/replace_13f_holdings.py undo --run-id ID --yes
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

# Ensure repo root is importable.
_REPO_ROOT = str(Path(__file__).resolve().parent.parent)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)
_CALLED_FROM = Path.cwd()
os.chdir(_REPO_ROOT)

from db import get_engine  # noqa: E402
from ingestion.altdata.replace_13f_holdings import HoldingsReplacement, plan_id  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replace stored 13F holdings with the rebuilt ones.")
    parser.add_argument("action", choices=("plan", "apply", "undo"))
    parser.add_argument("--save", type=Path, help="Write the plan here (plan). An existing file is not overwritten.")
    parser.add_argument("--plan", type=Path, help="The saved plan to carry out (apply).")
    parser.add_argument("--run-id", help="The run to take back (undo).")
    parser.add_argument("--max-quarters", type=int, help="Stop after this many filer-quarters (apply).")
    parser.add_argument("--yes", action="store_true", help="Change the stored rows.")
    args = parser.parse_args(argv)
    needed = {"plan": True, "apply": args.yes and args.plan, "undo": args.yes and args.run_id}
    if not needed[args.action]:
        print("apply needs --plan and --yes, undo needs --run-id and --yes: they change institutional_holdings")
        return 2

    if args.action == "plan":
        plan, counts = HoldingsReplacement(get_engine()).plan()
        if args.save:
            with (_CALLED_FROM / args.save).open("x", encoding="utf-8") as out:
                json.dump(plan, out)
        print(f"run id {plan_id(plan)}")
    elif args.action == "apply":
        plan = json.loads((_CALLED_FROM / args.plan).read_text(encoding="utf-8"))
        print(f"run id {plan_id(plan)}")
        counts = HoldingsReplacement(get_engine()).apply(plan, max_quarters=args.max_quarters)
    else:
        counts = HoldingsReplacement(get_engine()).undo(args.run_id)
    for what, number in sorted(counts.items()):
        print(f"{number:>9}  {what}")
    if not counts:
        print("nothing to do")
    return 0


if __name__ == "__main__":
    sys.exit(main())
