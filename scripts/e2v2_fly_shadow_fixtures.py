"""Generate the synthetic fly-shadow/1 parity fixture for the E2 v2 options cost class.

Runs the pinned fly-shadow/1 grader's own ``grade_day`` (gex repo,
``agentic-20261105/fly-shadow/fly_shadow.py``, git blob 8cfa03b1, unchanged in its
arithmetic since the grader's first commit 07e3f54) on synthetic quote lines, and
writes what it returns. No ledger, quote file or market data is read: every
quote below is made up here.

    python scripts/e2v2_fly_shadow_fixtures.py --gex-dir ~/dev/gex \
        --out tests/fixtures/e2_options/fly_shadow_parity_synthetic.json

The fixture is the parity oracle for ``evals/e2v2/options.py``
(``tests/test_e2v2_options_cost_class.py``). Regenerating it must give the same
bytes; the test pins its sha256.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import random
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

GRADER_REL = "agentic-20261105/fly-shadow"
PINNED_BLOBS = {
    "fly_shadow.py": "8cfa03b1141f4c8154911fe4443a764e2223d61e",
    "early_close.py": "6e64860f8d1f677f0e8d1932625056094411b019",
}
DAY = "2030-06-12"  # a synthetic day, never a graded session
ET = ZoneInfo("America/New_York")
UTC = ZoneInfo("UTC")


def git_blob_sha1(path: Path) -> str:
    data = path.read_bytes()
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def load_grader(gex_dir: Path):
    folder = gex_dir / GRADER_REL
    for name, want in PINNED_BLOBS.items():
        got = git_blob_sha1(folder / name)
        if got != want:
            raise SystemExit(f"{name} is blob {got}, not the pinned {want}")
    sys.path.insert(0, str(folder))
    return importlib.import_module("fly_shadow")


def minute(hm: str) -> datetime:
    h, m = int(hm[:2]), int(hm[3:])
    y, mo, d = (int(x) for x in DAY.split("-"))
    return datetime(y, mo, d, h, m, tzinfo=ET).astimezone(UTC)


def chain(K: float, quotes: dict[str, tuple[float, float]]) -> dict[str, list[float]]:
    """``{"sc": (bid, ask), ...}`` -> the grader's ``q`` keys for strike K and 5-point wings."""
    names = {"sc": f"C{K:g}", "sp": f"P{K:g}", "lc": f"C{K + 5:g}", "lp": f"P{K - 5:g}"}  # fly_shadow.key()
    return {names[n]: [float(b), float(a)] for n, (b, a) in quotes.items()}


def case(fs, name: str, *, K: float, spot_in: float, entry: dict, exit_spot: float | None, exit_q: dict | None,
         settle: float | None) -> dict:
    lines = {minute("15:00"): {"t": minute("15:00").isoformat(), "spot": spot_in, "q": chain(K, entry)}}
    if exit_q is not None:
        lines[minute("15:55")] = {"t": minute("15:55").isoformat(), "spot": exit_spot, "q": chain(K, exit_q)}
    bars = {} if settle is None else {minute("15:59"): {"t": minute("15:59").isoformat(), "c": settle, "v": 1000}}
    row = fs.grade_day(DAY, lines, bars, calendar={})
    return {
        "name": name,
        "K": K,
        "entry": {"spot": spot_in, "quotes": {n: list(v) for n, v in entry.items()}},
        "exit_1555": None if exit_q is None else {"spot": exit_spot,
                                                  "quotes": {n: list(v) for n, v in exit_q.items()}},
        "settle": settle,
        "fly_shadow": {k: row[k] for k in ("status", "reason", "k", "credit", "x2", "x3")},
    }


BASE = {"sc": (2.10, 2.15), "sp": (2.05, 2.10), "lc": (0.30, 0.35), "lp": (0.28, 0.33)}
EXIT = {"sc": (1.10, 1.14), "sp": (0.95, 0.99), "lc": (0.02, 0.03), "lp": (0.01, 0.02)}


def cases(fs) -> list[dict]:
    out = [
        case(fs, "quoted_exit_settle_inside_wings", K=500, spot_in=500.1, entry=BASE, exit_spot=500.4,
             exit_q=EXIT, settle=502.37),
        case(fs, "settle_on_short_strike_payoff_zero", K=500, spot_in=500.0, entry=BASE, exit_spot=500.0,
             exit_q=EXIT, settle=500.0),
        case(fs, "settle_beyond_upper_wing", K=500, spot_in=500.0, entry=BASE, exit_spot=504.0,
             exit_q={"sc": (3.9, 4.1), "sp": (0.0, 0.01), "lc": (0.05, 0.07), "lp": (0.0, 0.01)}, settle=507.5),
        case(fs, "settle_beyond_lower_wing", K=500, spot_in=500.0, entry=BASE, exit_spot=495.0,
             exit_q={"sc": (0.0, 0.01), "sp": (4.9, 5.1), "lc": (0.0, 0.01), "lp": (0.2, 0.25)}, settle=492.0),
        case(fs, "nonpositive_credit", K=500, spot_in=500.0,
             entry={"sc": (0.40, 0.45), "sp": (0.38, 0.43), "lc": (0.80, 0.85), "lp": (0.75, 0.80)},
             exit_spot=500.2, exit_q=EXIT, settle=500.6),
        case(fs, "zero_credit_exact", K=500, spot_in=500.0,
             entry={"sc": (1.00, 1.05), "sp": (1.00, 1.05), "lc": (0.50, 1.00), "lp": (0.50, 1.00)},
             exit_spot=500.1, exit_q=EXIT, settle=500.3),
        case(fs, "exit_missing_itm_short_call_intrinsic_plus_pad", K=500, spot_in=500.0, entry=BASE,
             exit_spot=501.3, exit_q={"sp": (0.10, 0.12), "lc": (0.01, 0.02), "lp": (0.0, 0.01)}, settle=501.4),
        case(fs, "exit_missing_otm_short_put_pad_only", K=500, spot_in=500.0, entry=BASE,
             exit_spot=501.3, exit_q={"sc": (1.30, 1.34), "lc": (0.01, 0.02), "lp": (0.0, 0.01)}, settle=501.2),
        case(fs, "exit_missing_wing_sold_for_zero", K=500, spot_in=500.0, entry=BASE,
             exit_spot=499.0, exit_q={"sc": (0.05, 0.07), "sp": (1.00, 1.04), "lc": (0.0, 0.01)}, settle=498.9),
        case(fs, "exit_missing_all_four", K=500, spot_in=500.0, entry=BASE, exit_spot=503.25, exit_q={},
             settle=503.0),
        case(fs, "entry_missing_leg_skipped", K=500, spot_in=500.0,
             entry={"sc": (2.10, 2.15), "sp": (2.05, 2.10), "lc": (0.30, 0.35)}, exit_spot=500.0, exit_q=EXIT,
             settle=500.0),
        case(fs, "entry_short_bid_zero_skipped", K=500, spot_in=500.0,
             entry={"sc": (0.0, 0.05), "sp": (2.05, 2.10), "lc": (0.30, 0.35), "lp": (0.28, 0.33)},
             exit_spot=500.0, exit_q=EXIT, settle=500.0),
        case(fs, "entry_wing_ask_zero_skipped", K=500, spot_in=500.0,
             entry={"sc": (2.10, 2.15), "sp": (2.05, 2.10), "lc": (0.0, 0.0), "lp": (0.28, 0.33)},
             exit_spot=500.0, exit_q=EXIT, settle=500.0),
        case(fs, "three_decimal_quotes", K=500, spot_in=500.0,
             entry={"sc": (2.105, 2.155), "sp": (2.045, 2.095), "lc": (0.305, 0.355), "lp": (0.285, 0.335)},
             exit_spot=500.7,
             exit_q={"sc": (0.995, 1.015), "sp": (0.305, 0.325), "lc": (0.015, 0.025), "lp": (0.005, 0.015)},
             settle=500.83),
        case(fs, "no_settle_bar_x3_absent", K=500, spot_in=500.0, entry=BASE, exit_spot=500.4, exit_q=EXIT,
             settle=None),
    ]
    rng = random.Random(20261216)
    for i in range(30):
        K = float(rng.choice([480, 495, 500, 512, 600, 705]))
        cents = lambda lo, hi: round(rng.uniform(lo, hi), 2)
        entry = {}
        for n, (lo, hi) in {"sc": (0.5, 4.0), "sp": (0.5, 4.0), "lc": (0.01, 1.2), "lp": (0.01, 1.2)}.items():
            bid = cents(lo, hi)
            entry[n] = (bid, round(bid + rng.choice([0.01, 0.02, 0.03, 0.05, 0.1]), 2))
        settle = round(K + rng.uniform(-8.0, 8.0), 2)
        exit_spot = round(settle + rng.uniform(-0.6, 0.6), 2)
        exit_q = {}
        for n in ("sc", "sp", "lc", "lp"):
            if rng.random() < 0.12:
                continue  # a missing exit quote: the registered substitution applies
            bid = cents(0.0, 6.0)
            exit_q[n] = (bid, round(bid + rng.choice([0.01, 0.02, 0.05]), 2))
        out.append(case(fs, f"random_{i:02d}", K=K, spot_in=K + 0.1, entry=entry, exit_spot=exit_spot,
                        exit_q=exit_q, settle=settle))
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--gex-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    fs = load_grader(args.gex_dir)
    doc = {
        "synthetic": True,
        "oracle": "fly-shadow/1 grade_day (gex agentic-20261105/fly-shadow/fly_shadow.py, blob "
                  f"{PINNED_BLOBS['fly_shadow.py']}; early_close.py blob {PINNED_BLOBS['early_close.py']}); "
                  "registration fe8318a",
        "fee_per_share_per_leg_side": fs.FEE,
        "wing": fs.WING,
        "missing_short_pad": fs.MISSING_SHORT_PAD,
        "day": DAY,
        "note": "Synthetic quotes only. x2 = the 15:55 quoted close (8 leg-sides of fees); x3 = the 15:59 "
                "intrinsic proxy (4 leg-sides). x1 is not exercised (no 15:50 line), so every row carries "
                "x1_no_line.",
        "cases": cases(fs),
    }
    args.out.write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    print(f"{len(doc['cases'])} cases -> {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
