#!/usr/bin/env python3
"""Write the GEX native-volume snapshot (``ingestion.gex_native_volume``).

One Schwab ``/quotes`` and one ``/pricehistory`` call per run, read-only. Each
regular-session run also appends (receipt time, quote totalVolume) to a private
per-session file beside the snapshot (``quote-samples-<session>.jsonl``, 0600),
of which the scope gate reads back the pre-open one (see ``ingestion.gex_native_volume``;
the VWAP has been the bars' own again since 2026-12-16, and the samples stay as evidence). The
last run before the bell (within ``PRE_OPEN_WINDOW_S``) makes one ``/quotes``
call only and appends that reading as the pre-open sample; it writes no snapshot.
The snapshot is written atomically (mkstemp + fsync + os.replace) into a
directory the operator created for it: owned by this uid, mode 0700. The file
is mode 0600, which is what gex-watch's reader requires (both run as grid).

    python scripts/gex_native_volume_snapshot.py --out /data/agent-home/anikdang/gex-native-volume/snapshot.json
    python scripts/gex_native_volume_snapshot.py --out ... --loop 60     # every 60 s
    python scripts/gex_native_volume_snapshot.py --print                 # compute and print, write nothing
    python scripts/gex_native_volume_snapshot.py --dry-run --loop 60     # one line a minute: status and the
                                                                         # bars-vs-quote gap, no prices, no file

Exit 0 when a payload was produced, whatever its status ("closed",
"unreconciled" ... are honest outcomes); 1 on a Schwab or file error.
"""

from __future__ import annotations

import argparse
import json
import os
import stat
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion import gex_native_volume as nv


def write_private(path: Path, data: dict) -> None:
    parent = path.parent
    st = parent.lstat()
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid() or stat.S_IMODE(st.st_mode) & 0o077:
        raise SystemExit(f"{parent} must be a directory owned by this user with mode 0700")
    fd, tmp = tempfile.mkstemp(dir=parent, prefix=".snapshot-", suffix=".tmp")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(data, f, sort_keys=True, separators=(",", ":"), allow_nan=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def samples_path(out: Path, session: str) -> Path:
    return out.parent / f"quote-samples-{session}.jsonl"


def load_samples(path: Path | None) -> list[tuple[float, int]]:
    if path is None or not path.exists():
        return []
    got = []
    for line in path.read_text().splitlines():
        try:
            r = json.loads(line)
            got.append((float(r["t"]), int(r["q"])))
        except (ValueError, KeyError, TypeError):
            continue
    return got


def append_sample(path: Path, t: float, q: int) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, (json.dumps({"t": t, "q": q}) + "\n").encode())
        os.fsync(fd)
    finally:
        os.close(fd)


def pre_open_sample(client, out: Path | None, memory: list[tuple[float, int]] | None, now: float) -> bool:
    """One quote call (no history, no snapshot) on the run just before the bell; True when a sample was kept."""
    try:
        session = nv.pre_open_session(now)
    except (OSError, ValueError):
        return False
    if session is None or (out is None and memory is None):
        return False
    quote = client.quotes(nv.SYMBOL).get(nv.SYMBOL)
    receipt = nv._micro(time.time())
    total = getattr(quote, "total_volume", None)
    if type(total) is not int or total <= 0 or receipt >= session.opens.timestamp():
        return False
    if out is not None:
        append_sample(samples_path(out, nv._session(now).isoformat()), receipt, total)   # same file as the session's runs
    else:
        memory.append((receipt, total))
    return True


def run_once(client, out: Path | None, memory: list[tuple[float, int]] | None = None) -> tuple[dict, dict]:
    """``memory``: today's samples when nothing is written (--print / --dry-run loops keep them in memory)."""
    now = time.time()
    try:
        _, current, _ = nv.calendar_window(now)
    except (OSError, ValueError):
        current = None
    if current is None:
        # Known closure or unavailable pinned calendar: no Schwab calls and no
        # write (the private reader lets the previous snapshot age out) -- except
        # on the last run before today's bell, which takes one quote reading and
        # keeps it as the pre-open sample (the scope gate's since-open base).
        payload, info = nv.compute({}, None, now=now, receipt_at=now)
        info["pre_open_sample"] = pre_open_sample(client, out, memory, now)
        return nv.envelope(payload, nv.provenance([])), info
    quote = client.quotes(nv.SYMBOL).get(nv.SYMBOL)
    history = client.price_history(nv.SYMBOL, **nv.history_params(now))
    receipt = time.time()
    total = getattr(quote, "total_volume", None)
    spath = samples_path(out, nv._session(now).isoformat()) if out is not None else None
    earlier = load_samples(spath) if out is not None else list(memory or [])
    payload, info = nv.compute(history, total, now=time.time(), receipt_at=receipt, quote_samples=earlier)
    env = nv.envelope(payload, nv.provenance(info["bars"]))
    if type(total) is int and total > 0:
        if out is not None:
            append_sample(spath, nv._micro(receipt), total)
        elif memory is not None:
            memory.append((nv._micro(receipt), total))
    if out is not None:
        write_private(out, env)
    return env, info


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--out", type=Path, help="snapshot file (its directory must be 0700 and ours)")
    p.add_argument("--print", action="store_true", help="print the envelope; write nothing")
    p.add_argument("--dry-run", action="store_true", help="compute and log status + reconciliation only; write nothing")
    p.add_argument("--loop", type=float, default=0.0, help="repeat every N seconds")
    args = p.parse_args(argv)
    if not (args.print or args.dry_run) and args.out is None:
        p.error("pass --out, --print or --dry-run")
    from ingestion.schwab_market import (
        SchwabError,
        SchwabMarketClient,
    )

    client = SchwabMarketClient()
    memory: list[tuple[float, int]] = []
    while True:
        try:
            env, info = run_once(client, None if (args.print or args.dry_run) else args.out, memory)
            pl = env["payload"]
            r = info.get("reconciliation") or {}
            line = (f"{env['generated_at']} {pl['status']} {pl.get('reason') or '-'} "
                    f"bars={r.get('bars_total_volume')} quote={r.get('quote_total_volume')} "
                    f"diff={r.get('relative_difference')}")
            if r.get("gate_basis") == "since_open" and pl["status"] != "ready":
                line += f" since_open={r.get('since_open_difference')}"          # ready lines keep their exact form
            if info.get("pre_open_sample"):
                line += " pre_open_sample=kept"
            print(json.dumps(env, indent=1) if args.print else line, flush=True)
            gate = r.get("minute_gate")
            if gate:                                    # stderr; a pass above the band is a "partial" line, never "ready"
                gap = r.get("since_open_difference") if r.get("gate_basis") == "since_open" else r.get("relative_difference")
                print(f"{env['generated_at']} minute_gate {'passed' if gate['passed'] else 'refused'} "
                      f"basis={r.get('gate_basis')} gap={gap} block_median={gate['block_gap_median']} "
                      f"blocks={gate['blocks_judged']} above={gate['blocks_above_block_max']}", file=sys.stderr, flush=True)
            rc = 0
        except SchwabError as exc:
            print(f"schwab error: {type(exc).__name__}", file=sys.stderr, flush=True)
            rc = 1
        if args.loop <= 0:
            return rc
        time.sleep(args.loop)


if __name__ == "__main__":
    sys.exit(main())
