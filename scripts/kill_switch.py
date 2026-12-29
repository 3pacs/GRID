"""Show or change the overall kill switch (``oracle/risk.py``).

    python scripts/kill_switch.py status
    python scripts/kill_switch.py on  --by anik --reason "why"
    python scripts/kill_switch.py off --by anik --reason "why"

The state is one database row, so a change reaches every GRID process at its
next check and stays through restarts and deploys. ``off`` also works when the
row is missing: it writes a new one. ``status`` exits 1 when the switch is on
or cannot be read.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from oracle.breaker_store import BreakerStateUnavailable  # noqa: E402
from oracle.risk import get_global_circuit_breaker  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    for name in ("on", "off"):
        change = sub.add_parser(name)
        change.add_argument("--by", required=True)
        change.add_argument("--reason", required=True)
    args = parser.parse_args(argv)

    breaker = get_global_circuit_breaker()
    try:
        if args.command == "on":
            breaker.activate_kill_switch(args.reason, by=args.by)
        elif args.command == "off":
            breaker.reset_kill_switch(args.reason, by=args.by)
    except BreakerStateUnavailable as exc:
        print(f"NOT SAVED: {exc}", file=sys.stderr)
        return 2
    status = breaker.get_status()
    print(json.dumps(status, indent=2))
    return 1 if args.command == "status" and status["is_halted"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
