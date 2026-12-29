#!/usr/bin/env python3
"""Runner for the holder_deal_overlap detector.

Scans ``capital_flows`` announcement rows for acquisitions and
cross-references ``institutional_holdings`` 13F snapshots to find
filers that held both the acquirer and the target before the deal
was announced. See ``intelligence/holder_deal_overlap.py`` for logic.

Usage:
    python scripts/run_holder_deal_overlap.py
    python scripts/run_holder_deal_overlap.py --min-position-usd 1000000
    python scripts/run_holder_deal_overlap.py --verbose

Stored rows a run does not find any more are kept. To remove the ones the
stored data shows to be wrong, save a plan (reads only), read it, then apply
it. The plan file is also the backup:
    python scripts/run_holder_deal_overlap.py --plan-removal plan.json
    python scripts/run_holder_deal_overlap.py --remove plan.json --yes
    python scripts/run_holder_deal_overlap.py --restore plan.json --yes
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

from loguru import logger as log  # noqa: E402

from db import get_engine  # noqa: E402
from intelligence.holder_deal_overlap import (  # noqa: E402
    MIN_POSITION_USD,
    apply_removal,
    plan_removal,
    restore_removed,
    run,
)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Scan capital_flows acquisitions + institutional_holdings "
            "for pre-positioning cross-overlaps."
        ),
    )
    parser.add_argument(
        "--min-position-usd",
        type=float,
        default=MIN_POSITION_USD,
        help=(
            "Material-position floor (USD). Filer must hold at least "
            "this much on the weaker leg for the pre_position_flag to "
            "be set. Default: %(default)s"
        ),
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging.",
    )
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--plan-removal", type=Path, metavar="FILE", help="Save the rows to remove; changes nothing.")
    action.add_argument("--remove", type=Path, metavar="FILE", help="Delete a saved plan's rows, all or none.")
    action.add_argument("--restore", type=Path, metavar="FILE", help="Put a plan's rows back.")
    parser.add_argument("--yes", action="store_true", help="Required with --remove and --restore.")
    args = parser.parse_args()
    if (args.remove or args.restore) and not args.yes:
        parser.error("--remove and --restore change stored rows: add --yes")
    for name in ("plan_removal", "remove", "restore"):          # the runner changes directory
        if getattr(args, name):
            setattr(args, name, (_CALLED_FROM / getattr(args, name)).resolve())
    return args


def main() -> int:
    args = _parse_args()
    if args.verbose:
        from config import LOG_DIAGNOSE, scrubbed_stderr  # scrubs credentials, tracebacks included
        log.remove()  # after the config import: importing config adds its own console sink
        log.add(scrubbed_stderr, level="DEBUG", diagnose=LOG_DIAGNOSE)

    engine = get_engine()
    if args.plan_removal:
        plan = plan_removal(engine)
        with args.plan_removal.open("x", encoding="utf-8") as out:      # never over an earlier plan
            json.dump(plan, out, indent=1)
        for what, entries in plan.items():
            print(f"{what}: {len(entries)}")
            for e in entries:
                row = e["row"]
                print(f"  {e['id']} {row['filer_name']} {row['acquirer_ticker']}/{row['target_ticker']}: {e['reason']}")
        return 0
    if args.remove:
        print(f"removed: {apply_removal(engine, json.loads(args.remove.read_text(encoding='utf-8')))}")
        return 0
    if args.restore:
        print(f"restored: {restore_removed(engine, json.loads(args.restore.read_text(encoding='utf-8')))}")
        return 0
    stats = run(engine, min_position_usd=args.min_position_usd)

    print("holder_deal_overlap summary:")
    print(f"  deals_scanned:    {stats.get('deals_scanned', 0)}")
    print(f"  overlaps_written: {stats.get('overlaps_written', 0)}")
    print(f"  pre_positioned:   {stats.get('pre_positioned', 0)}")
    print(f"  quick_exits:      {stats.get('quick_exits', 0)}")
    print(f"  rows_not_found:   {stats.get('rows_not_found', 0)}")
    print(f"  signals_fired:    {stats.get('signals_fired', 0)}")
    if stats.get("errors"):
        print(f"  errors: {len(stats['errors'])}")
        for e in stats["errors"][:5]:
            print(f"    - {e}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
