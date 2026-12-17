#!/usr/bin/env python3
"""Run M2-PUB-1 once, at R (2027-07-15T12:00Z). Registered record: docs/research/m2-pub-1-registration.json.

Start it a few minutes before R. It sleeps until just before R, takes the witness read (a snapshot acquired at or
before R), waits until R has passed, and takes the registered read (a snapshot acquired at or after R). It writes
``frozen-set.json`` (the frozen run and claim set, with its sha256) before it reads any verdict, then
``result.json``. It refuses to start more than 30 minutes before R or after R, so it cannot be used for an interim
read. Nothing schedules it: installing the run is a separate, owner-approved step.

It checks the study code against the tree sha256 recorded in docs/research/m2-pub-1-code.json and refuses on any
difference. Read only: every transaction is ``READ ONLY``; fund bars go through ``analysis.m2_d1_custody``.

    python scripts/m2_pub_1_study.py --out <dir> [--packet-root P] [--review-root V]
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from analysis import m2_pub_1 as P

START_WINDOW = timedelta(minutes=30)
WITNESS_LEAD = timedelta(seconds=20)
MAIN_LAG = timedelta(seconds=2)
K2_SERIES, K2_SOURCE = "YF:SPY:adj_close", "TIINGO"


def _sleep_until(t: datetime) -> None:
    while (left := (t - datetime.now(UTC)).total_seconds()) > 0:
        time.sleep(min(left, 5.0))


def _write_once(path: Path, data: bytes) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--packet-root", type=Path,
                    default=Path(os.environ.get("GRID_PUBLICATION_PACKET_ROOT", "~/research/publication-packets")).expanduser())
    ap.add_argument("--review-root", type=Path,
                    default=Path(os.environ.get("GRID_PUBLICATION_REVIEW_ROOT", "~/research/publication-reviews")).expanduser())
    a = ap.parse_args(argv)

    now = datetime.now(UTC)
    if not (P.R - START_WINDOW <= now < P.R - WITNESS_LEAD):
        print(f"refused: start between {P.R - START_WINDOW} and {P.R - WITNESS_LEAD} (now {now})", file=sys.stderr)
        return 2
    P.load_record()
    code = P.code_receipt()            # refuses if the study code differs from the tree recorded before W0
    calendar = P.load_calendar()
    a.out.mkdir(parents=True, exist_ok=False)
    started = time.monotonic()

    from db import get_engine
    from intelligence.regime.market_state_reader import read_decision_record
    from store.observations import read_window
    engine = get_engine()

    _sleep_until(P.R - WITNESS_LEAD)
    witness_runs, witness_at = P.witness_read(engine)
    _sleep_until(P.R + MAIN_LAG)
    receipts = P.read_receipts(a.packet_root, a.review_root, P.cohort_days())
    sel, frozen, manifest, outcomes = P.read_at_r(
        engine, witness_runs=witness_runs, witness_at=witness_at, receipts=receipts,
        write_frozen=lambda m: _write_once(a.out / "frozen-set.json", json.dumps(m, indent=2).encode() + b"\n"))
    rows = P.derive_rows(sel, frozen, outcomes)
    bars = P.spy_bars(engine, rows, calendar)

    k2: dict[int, tuple[list[tuple], object]] = {}
    regimes: dict = {}
    ro = P.readonly_rr(engine)
    with ro.connect() as conn:
        for r in rows:
            if not (P.is_c1(r) and r.state in P.ST.MATURED_DENOMINATOR):
                continue
            base = calendar.baseline_session(r.ident.stated_at)
            obs = read_window(conn, K2_SERIES, source=K2_SOURCE, start=base - timedelta(days=14), as_of=base,
                              as_of_ts=r.ident.stated_at)
            k2[r.ident.row_id] = ([(o.obs_date, o.value) for o in obs], base)
    for d in sorted(sel.heads):
        firsts = sorted(r.ident.stated_at for r in rows if P.is_c1(r) and r.ident.publication_day == d)
        if firsts:
            got = read_decision_record(engine, on_or_before=P.ny_date(firsts[0]), known_at=firsts[0])
            regimes[d] = P.regime_of(got.record.record if got.record else None)

    used = {"run_rows": len(sel.run_visibility), "claim_rows": len(frozen), "spy_bars": len(bars),
            "market_state_records": len(regimes), "receipt_files": sum(
                int(x.producer_sha256 is not None) + int(x.grader_sha256 is not None) for x in receipts.values())}
    inputs = P.Inputs(sel, rows, bars, calendar, k2, regimes, used)
    result = P.analyse(inputs)
    result["frozen_set_sha256"] = manifest["sha256"]
    result["code"] = code
    used["runtime_min"] = (time.monotonic() - started) / 60.0
    body = P.result_json(result)
    used["output_mb"] = len(body) / 1e6
    result["budget"] = P.budget_check(used)
    result["decision"] = P.decide(result["exclusions"], {"C1a": result["C1"]["C1a"], "C1b": result["C1"]["C1b"]},
                                  result["budget"])
    _write_once(a.out / "result.json", P.result_json(result))
    print(json.dumps({"decision": result["decision"], "frozen_set_sha256": manifest["sha256"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
