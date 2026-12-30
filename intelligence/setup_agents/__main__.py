"""Phase-0 soak commands for the setup-agent runner.

    python -m intelligence.setup_agents probe --agent haiku --data-dir DIR
    python -m intelligence.setup_agents ask --agent haiku --task NAME --data-dir DIR [--timeout-s 60] < prompt
    python -m intelligence.setup_agents usage --data-dir DIR [--hours 24]

``probe`` sends one tiny fixed prompt through one agent (paced and ledgered
like any call) and prints the result as JSON. ``ask`` does the same with a
prompt read from stdin and prints the whole answer; it is how code outside
this repository uses the runner. ``usage`` prints calls per agent and status
from the ledger. None of them schedules anything.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .runner import DEFAULT_SPECS, ROLES, RunResult, install_stop_handlers, run, usage_summary

PROBE_PROMPT = "Reply with exactly the word: ready"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m intelligence.setup_agents")
    sub = parser.add_subparsers(dest="cmd", required=True)
    probe = sub.add_parser("probe", help="one tiny call through one agent")
    probe.add_argument("--agent", required=True, choices=sorted(DEFAULT_SPECS))
    probe.add_argument("--data-dir", required=True, type=Path)
    ask = sub.add_parser("ask", help="one call with the prompt on stdin")
    ask.add_argument("--agent", required=True, choices=sorted(DEFAULT_SPECS))
    ask.add_argument("--task", required=True, help="a short name for the ledger")
    ask.add_argument("--data-dir", required=True, type=Path)
    ask.add_argument("--timeout-s", type=int, help="a shorter limit than the agent's own; a caller with a "
                     "deadline sets it here, so that the CLI is stopped and the call is ledgered. "
                     "Refused for an agent that cannot be stopped early")
    ask.add_argument("--role", choices=ROLES, help="what the job needs: `reasoner` for a judgement, `runner` for "
                     "fetching and formatting. An agent with another role is refused")
    usage = sub.add_parser("usage", help="calls per agent from the ledger")
    usage.add_argument("--data-dir", required=True, type=Path)
    usage.add_argument("--hours", type=float, default=24.0)
    args = parser.parse_args(argv)

    if args.cmd in ("probe", "ask"):
        probing = args.cmd == "probe"
        install_stop_handlers()
        try:
            prompt = PROBE_PROMPT if probing else sys.stdin.buffer.read().decode("utf-8")
            result = run(
                args.agent, prompt, task="probe" if probing else args.task, data_dir=args.data_dir,
                deadline_s=None if probing else args.timeout_s, role=None if probing else args.role,
            )
        except Exception as exc:  # noqa: BLE001 - the caller reads JSON, not a traceback
            result = RunResult(args.agent, "failed", f"runner error {type(exc).__name__}")
        print(json.dumps({
            "agent": result.agent, "model": DEFAULT_SPECS[args.agent].model, "status": result.status, "reason": result.reason,
            "answer": result.text[:200] if probing else result.text, "duration_s": round(result.duration_s, 2),
            "retry_after_s": round(result.retry_after_s, 1),
        }, indent=2))
        return 0 if result.status == "ok" else 1
    print(json.dumps(usage_summary(args.data_dir, since_s=args.hours * 3600), indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
