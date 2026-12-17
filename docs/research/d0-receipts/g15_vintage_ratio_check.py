"""G15 retained evidence (contract d0-contract-v0 §5.1, §9 G15; issue #1129): receipt g15_vintage_ratio_check.

READ ONLY. Checks the named price version itself, the Tiingo small-cap store's sealed panel generation
g-55610e7331c3126c (Tiingo EOD, vintage 2026-11-19, manifest input ``tiingo.eod_incl_delisted``), on its
2026 rows only. No row dated before 2026-01-01 is parsed: a line whose date is earlier is skipped on its first
ten characters, so no development (2012-2018) or holdout (2019-2025) price, return or outcome is read. No D1
event, acceptance, universe or outcome is read. Nothing is written into the store.

What it measures (exception design §2.3, the invariance argument):

* every price file's bytes against the generation's own manifest (sha256), so the rows read are the sealed ones;
* for each pair of consecutive 2026 rows (s-1, s) in one file, the adjusted ratio adjClose_s / adjClose_{s-1}
  that a look would read today, against what an observer on the evening of s could compute from as-traded closes:
  - no action at s (divCash 0, splitFactor 1): close_s / close_{s-1};
  - cash dividend at s: close_s / (close_{s-1} - divCash_s);
  - split at s: close_s * splitFactor_s / close_{s-1};
  reported separately for pairs that sit before a later 2026 split or dividend in the same file (the adjustment
  of a later action has been applied to both closes; this is the measured half of the invariance argument);
* the relative difference |adjusted / as-traded - 1| in buckets, with the largest cases by permanent id and date.

It does not compare the vintage with any other read of Tiingo or with an exchange record; it shows that the
version's adjusted ratios are the as-traded ratios (adjusted for the action on the day itself), not that the
as-traded close is the official print.

Usage (run where the store is; prints one JSON object):
    python -I g15_vintage_ratio_check.py <store-dir> <expected-generation>
"""

from __future__ import annotations

import hashlib
import json
import math
import sys
from pathlib import Path

LO = "2026-01-01"  # inclusive; no earlier row is parsed
HEADER = "date,close,high,low,open,volume,adjClose,adjHigh,adjLow,adjOpen,adjVolume,divCash,splitFactor"
BUCKETS = (1e-12, 1e-9, 1e-6, 1e-4, 1e-3, 1e-2)


def bucket(rel: float) -> str:
    for b in BUCKETS:
        if rel <= b:
            return f"<= {b:g}"
    return f"> {BUCKETS[-1]:g}"


def num(x: str) -> float | None:
    try:
        v = float(x)
    except ValueError:
        return None
    return v if math.isfinite(v) else None


def main(store: Path, expected: str) -> dict:
    panel = store / "panel"
    generation = (panel / "CURRENT").read_text().strip()
    if generation != expected:
        raise SystemExit(f"CURRENT names {generation}, expected {expected}")
    gen_dir = panel / generation
    manifest_bytes = (gen_dir / "panel-manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    files = {k: v for k, v in manifest["files"].items() if k.startswith("prices/")}
    out: dict = {
        "receipt": "g15_vintage_ratio_check",
        "generation": generation,
        "panel_manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "price_files_in_manifest": len(files),
        "rows_parsed_from": LO,
        "hash_mismatches": 0,
        "files_with_2026_rows": 0,
        "rows_2026": 0,
        "rows_2026_blank_or_bad": 0,
        "pairs": {},
        "split_events_2026": [],
        "worst": [],
    }
    worst: list[tuple[float, str, str, str]] = []
    pairs: dict[str, dict[str, int]] = {}

    def add(kind: str, rel: float, perma: str, d: str) -> None:
        pairs.setdefault(kind, {}).setdefault(bucket(rel), 0)
        pairs[kind][bucket(rel)] += 1
        worst.append((rel, kind, perma, d))

    for rel_path in sorted(files):
        data = (gen_dir / rel_path).read_bytes()
        if hashlib.sha256(data).hexdigest() != files[rel_path]["sha256"]:
            out["hash_mismatches"] += 1
            continue
        perma = Path(rel_path).stem
        lines = data.decode("utf-8").splitlines()
        if lines[0] != HEADER:
            raise SystemExit(f"{rel_path}: unexpected header")
        rows = []
        for line in lines[1:]:
            if line[:10] < LO:  # earlier rows are skipped unparsed
                continue
            f = line.split(",")
            vals = [num(x) for x in f[1:]]
            rows.append((f[0][:10], vals))
        if not rows:
            continue
        out["files_with_2026_rows"] += 1
        out["rows_2026"] += len(rows)
        good = []
        for d, v in rows:
            close, adj, div, split = v[0], v[5], v[10], v[11]
            if None in (close, adj, div, split) or close <= 0 or adj <= 0 or split <= 0:
                out["rows_2026_blank_or_bad"] += 1
                good.append(None)
            else:
                good.append((d, close, adj, div, split))
        # dates of later actions in this file's 2026 rows
        split_dates = [g[0] for g in good if g and g[4] != 1.0]
        div_dates = [g[0] for g in good if g and g[3] != 0.0]
        for g in good:
            if g and g[4] != 1.0:
                out["split_events_2026"].append({"perma": perma, "date": g[0], "splitFactor": g[4]})
        for prev, cur in zip(good, good[1:]):
            if prev is None or cur is None:
                continue
            d = cur[0]
            adj_ratio = cur[2] / prev[2]
            later_split = any(x > d for x in split_dates)
            later_div = any(x > d for x in div_dates)
            if cur[4] != 1.0:
                kind, asof = "split_at_s", cur[1] * cur[4] / prev[1]
            elif cur[3] != 0.0:
                if prev[1] - cur[3] <= 0:
                    continue
                kind, asof = "dividend_at_s", cur[1] / (prev[1] - cur[3])
            else:
                kind, asof = "no_action", cur[1] / prev[1]
            rel = abs(adj_ratio / asof - 1)
            add(kind, rel, perma, d)
            if kind == "no_action" and later_split:
                add("no_action_before_later_2026_split", rel, perma, d)
            if kind == "no_action" and later_div and not later_split:
                add("no_action_before_later_2026_dividend_only", rel, perma, d)
            if kind == "no_action" and not later_div and not later_split:
                add("no_action_no_later_2026_action", rel, perma, d)
    out["pairs"] = {k: dict(sorted(v.items())) | {"n": sum(v.values())} for k, v in sorted(pairs.items())}
    out["split_events_2026_count"] = len(out["split_events_2026"])
    worst.sort(reverse=True)
    out["worst"] = [{"rel": r, "kind": k, "perma": p, "date": d} for r, k, p, d in worst[:60]]
    return out


if __name__ == "__main__":
    print(json.dumps(main(Path(sys.argv[1]), sys.argv[2]), indent=1, sort_keys=True))
