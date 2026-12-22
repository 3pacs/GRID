#!/usr/bin/env python3
"""Read-only: the market-state record's ``sectors`` group beside the standalone desk rows (#1417).

Usage:
    python3 scripts/market_state_sectors_parity.py [--desk-db PATH] [--from YYYY-MM-DD] [--to YYYY-MM-DD]

For every stored ``market_state_daily`` record in the range whose ``sectors`` group is ``ok``, the standalone
``desk_state`` row the group names is read again from the desk-state SQLite file (opened ``mode=ro``), checked and
folded the same way (``intelligence/regime/desk_sectors.parity``), and every kept field must be equal. Records with
no group (written before market-state/6) or an unavailable group are counted by reason, not compared.

``--desk-db`` defaults to ``GRID_DESK_STATE_DB`` from settings. Prints one JSON object. Nothing is written: on
Postgres the records are read in a READ ONLY transaction (``spells.load_records``). Exits 0 when every compared
session agrees, 1 on any difference, 2 on a usage error or when there is no desk file to read.

This is the side-by-side #1417 asks for before any reader (the selector's close window, the desk brief) moves to
the group. Compared sessions can only be those written by a market-state/6 writer with the desk file configured.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


def _d(raw: str) -> date:
    return datetime.strptime(raw, "%Y-%m-%d").date()


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--desk-db", default=None, help="desk-state SQLite file (default: GRID_DESK_STATE_DB)")
    p.add_argument("--from", dest="start", type=_d, default=None, help="first session (inclusive)")
    p.add_argument("--to", dest="end", type=_d, default=None, help="last session (inclusive; default today)")
    return p


def main(argv: list[str] | None = None, engine=None) -> int:
    a = build_parser().parse_args(argv)
    if a.start and a.end and a.start > a.end:
        print("market-state-sectors-parity: --from is after --to", file=sys.stderr)
        return 2

    from intelligence.regime import desk_sectors as DS
    from intelligence.regime.spells import load_records

    path = a.desk_db or DS.configured_path()
    if not path or not Path(path).is_file():
        print(f"market-state-sectors-parity: no desk-state file (--desk-db or {DS.ENV_VAR})", file=sys.stderr)
        return 2
    if engine is None:
        from db import get_engine

        engine = get_engine()
    records = [(r.as_of, r.record) for r in load_records(engine, through=a.end or date.today())
               if a.start is None or r.as_of >= a.start]
    out = DS.parity(records, path)
    out["range"] = {"from": a.start.isoformat() if a.start else None,
                    "to": (a.end or date.today()).isoformat(), "records": len(records)}
    print(json.dumps(out, sort_keys=True, default=str))
    return 1 if out["disagree"] else 0


if __name__ == "__main__":
    sys.exit(main())
