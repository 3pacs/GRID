#!/usr/bin/env python3
"""Read grid-worker's drain receipt for the deploy (see DrainControl in scripts/worker.py).

Standard library only: the deploy runs it with the runner's own python3.

    worker_drain_receipt.py now
        Print the current wall-clock time. The deploy records it just before it
        asks for a drain, so a receipt written for an earlier request never counts.

    worker_drain_receipt.py check --file F --pid P [--since T]
        Exit 0   drained: a drain requested at or after T by process P, no job running.
        Exit 3   draining: the request is seen, a claimed job is still running.
        Exit 4   no usable receipt: missing, unreadable, another process's file,
                 or a protocol this script does not know. The worker cannot be
                 drained; it must not be signalled (an older worker dies on SIGUSR1).
        Exit 5   advertised but not (yet) draining for this request.
        Without --since, only "does process P speak the protocol" is answered:
        exit 0 when it does, 4 when it does not.
"""

from __future__ import annotations

import argparse
import json
import sys
import time

PROTOCOL = 1

DRAINED, DRAINING, NO_RECEIPT, NOT_DRAINING = 0, 3, 4, 5


def classify(receipt: object, pid: int, since: float | None) -> tuple[int, str]:
    if not isinstance(receipt, dict):
        return NO_RECEIPT, "status file is not a JSON object"
    if receipt.get("protocol") != PROTOCOL:
        return NO_RECEIPT, f"drain protocol {receipt.get('protocol')!r} is not {PROTOCOL}"
    if type(receipt.get("pid")) is not int or receipt["pid"] != pid:
        return NO_RECEIPT, f"status file belongs to pid {receipt.get('pid')!r}, not the running {pid}"
    if since is None:
        return DRAINED, "worker advertises the drain protocol"
    requested = receipt.get("drain_requested_at")
    updated = receipt.get("updated_at")
    active = receipt.get("active_jobs")
    if not receipt.get("draining") or not isinstance(requested, (int, float)):
        return NOT_DRAINING, "worker is not draining"
    if requested < since:
        return NOT_DRAINING, "drain was requested before this deploy asked"
    if not isinstance(updated, (int, float)) or updated < requested:
        return NOT_DRAINING, "receipt predates the drain request"
    if type(active) is not int or active < 0:
        return NOT_DRAINING, f"active job count {active!r} is unreadable"
    if active > 0 or receipt.get("drained") is not True:
        return DRAINING, f"{active} claimed job(s) still running"
    return DRAINED, "drained: no new claims, no job running"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("now")
    check = sub.add_parser("check")
    check.add_argument("--file", required=True)
    check.add_argument("--pid", type=int, required=True)
    check.add_argument("--since", type=float, default=None)
    args = parser.parse_args(argv)

    if args.cmd == "now":
        print(f"{time.time():.6f}")
        return 0
    try:
        with open(args.file, encoding="utf-8") as handle:
            receipt = json.load(handle)
    except FileNotFoundError:
        code, why = NO_RECEIPT, f"no status file at {args.file}"
    except (OSError, ValueError) as exc:
        code, why = NO_RECEIPT, f"status file unreadable: {exc}"
    else:
        code, why = classify(receipt, args.pid, args.since)
    print(why)
    return code


if __name__ == "__main__":
    sys.exit(main())
