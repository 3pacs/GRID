"""Phase-0 soak commands for the setup-agent runner.

    python -m intelligence.setup_agents probe --agent haiku --data-dir DIR
    python -m intelligence.setup_agents usage --data-dir DIR [--hours 24]

``probe`` sends one tiny fixed prompt through one agent (paced and ledgered
like any call) and prints the result as JSON. ``usage`` prints calls per
agent and status from the ledger. Neither schedules anything.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .runner import DEFAULT_SPECS, run, usage_summary

PROBE_PROMPT = "Reply with exactly the word: ready"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m intelligence.setup_agents")
    sub = parser.add_subparsers(dest="cmd", required=True)
    probe = sub.add_parser("probe", help="one tiny call through one agent")
    probe.add_argument("--agent", required=True, choices=sorted(DEFAULT_SPECS))
    probe.add_argument("--data-dir", required=True, type=Path)
    usage = sub.add_parser("usage", help="calls per agent from the ledger")
    usage.add_argument("--data-dir", required=True, type=Path)
    usage.add_argument("--hours", type=float, default=24.0)
    args = parser.parse_args(argv)

    if args.cmd == "probe":
        result = run(args.agent, PROBE_PROMPT, task="probe", data_dir=args.data_dir)
        print(json.dumps({
            "agent": result.agent, "status": result.status, "reason": result.reason,
            "answer": result.text[:200], "duration_s": round(result.duration_s, 2),
            "retry_after_s": round(result.retry_after_s, 1),
        }, indent=2))
        return 0 if result.status == "ok" else 1
    print(json.dumps(usage_summary(args.data_dir, since_s=args.hours * 3600), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
