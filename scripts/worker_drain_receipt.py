#!/usr/bin/env python3
"""Read grid-worker's drain receipt for the deploy (see DrainControl in scripts/worker.py).

Standard library only: the deploy runs it with the runner's own python3.

    worker_drain_receipt.py now
        Print the current wall-clock time. The deploy records it just before it
        asks for a drain, so a receipt written for an earlier request never counts.

    worker_drain_receipt.py check --file F --pid P [--since T] [--proc-root /proc]
        Exit 0   drained: a drain requested at or after T by process P, no job running.
        Exit 3   draining: the request is seen, a claimed job is still running, or it has
                 finished and the coordinator does not have its result yet.
        Exit 4   no usable receipt: missing, unreadable, another process's file,
                 or a protocol this script does not know. The worker cannot be
                 drained; it must not be signalled (an older worker dies on SIGUSR1).
                 "Another process" is judged by boot id and process start time as
                 well as pid: after a reboot or pid reuse a pre-protocol worker can
                 hold the pid an earlier worker wrote into a file that is still there.
        Exit 5   advertised but not (yet) draining for this request.
        Without --since, only "does process P speak the protocol" is answered:
        exit 0 when it does, 4 when it does not.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

PROTOCOL = 1

DRAINED, DRAINING, NO_RECEIPT, NOT_DRAINING = 0, 3, 4, 5


def process_identity(pid: int, proc_root: str = "/proc") -> tuple[str | None, int | None]:
    """(boot id, start time in clock ticks since boot) of *pid*; Nones where /proc lacks them.

    The same reading as process_identity() in scripts/worker.py, which writes it.
    """
    boot_id = start_ticks = None
    try:
        boot_id = Path(proc_root, "sys/kernel/random/boot_id").read_text().strip() or None
    except OSError:
        pass
    try:
        stat = Path(proc_root, str(pid), "stat").read_text()
        start_ticks = int(stat.rsplit(")", 1)[1].split()[19])
    except (OSError, IndexError, ValueError):
        pass
    return boot_id, start_ticks


def classify(receipt: object, pid: int, since: float | None,
             live: tuple[str | None, int | None] | None = None) -> tuple[int, str]:
    """*live* is the running process's (boot id, start ticks); every part must be known and match."""
    if not isinstance(receipt, dict):
        return NO_RECEIPT, "status file is not a JSON object"
    if receipt.get("protocol") != PROTOCOL:
        return NO_RECEIPT, f"drain protocol {receipt.get('protocol')!r} is not {PROTOCOL}"
    if type(receipt.get("pid")) is not int or receipt["pid"] != pid:
        return NO_RECEIPT, f"status file belongs to pid {receipt.get('pid')!r}, not the running {pid}"
    boot_id, start_ticks = live if live is not None else (None, None)
    if boot_id is None or start_ticks is None:
        return NO_RECEIPT, f"cannot read the boot id and start time of pid {pid}"
    if receipt.get("boot_id") != boot_id or type(receipt.get("start_ticks")) is not int \
            or receipt["start_ticks"] != start_ticks:
        return NO_RECEIPT, f"status file was written by an earlier process that had pid {pid}"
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
        return DRAINING, f"{active} claimed job(s) still running or not yet recorded by the coordinator"
    return DRAINED, "drained: no new claims, no job running"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("now")
    check = sub.add_parser("check")
    check.add_argument("--file", required=True)
    check.add_argument("--pid", type=int, required=True)
    check.add_argument("--since", type=float, default=None)
    check.add_argument("--proc-root", default=os.environ.get("GRID_WORKER_PROC_ROOT", "/proc"))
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
        code, why = classify(receipt, args.pid, args.since, process_identity(args.pid, args.proc_root))
    print(why)
    return code


if __name__ == "__main__":
    sys.exit(main())
