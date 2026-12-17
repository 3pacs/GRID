"""G15 retained evidence (contract d0-contract-v0 §5.1, §9 G15; issue #1129): receipt g15_vintage_vs_held.

READ ONLY. Compares the named price version, the sealed panel generation of the Tiingo small-cap store (Tiingo
EOD, vintage 2026-11-19, manifest input ``tiingo.eod_incl_delisted``), with the as-traded closes GRID itself held,
on 2026 sessions only (2026-01-01..2026-11-19). Reads the per-key rows of g15_vintage_vs_held.sql on stdin
(ticker, obs_date, class, value_at_d, first_value, latest_value; tab-separated). From the store it parses only
rows dated 2026-01-01 or later (earlier lines are skipped on their first ten characters), of files whose bytes
match the generation's manifest. No development or holdout price, no D1 event and no outcome is read.

The join is by ticker: the store's ticker for a company is Tiingo's as of the company's last traded day
(companies.csv). A ticker held by more than one company whose traded life covers the date is ambiguous and is
excluded and counted, never guessed. GRID's series that name no company with a 2026 row in the generation
(ETFs, depositary receipts, funds and anything outside Company.included) are counted as unmatched.

Prints one JSON object: per class, how many keys agree with the vintage's close (relative difference within
1e-9), and the disagreements, largest first. It also tallies, for companies that ended in 2026 (last traded day
2026-11-12 or earlier, more than five sessions before the vintage, the store's own rule), the keys compared in
the last 40 traded days of their life and the companies with any disagreement there: the stretch where a reused
ticker or a successor company can be served under the old one (receipts g15_supn_reread, §3.2's SGML).
"""

from __future__ import annotations

import csv
import hashlib
import json
import sys
from pathlib import Path

LO, HI = "2026-01-01", "2026-11-19"
ENDED_BY = "2026-11-12"   # last traded day on or before this: ended (more than 5 sessions before the vintage)
TAIL = 40                 # the last 40 traded days of an ended company's life
TOL = 1e-9
BUCKETS = (1e-9, 1e-6, 1e-4, 1e-3, 1e-2, 1e-1)


def bucket(rel: float) -> str:
    for b in BUCKETS:
        if rel <= b:
            return f"<= {b:g}"
    return f"> {BUCKETS[-1]:g}"


def main(store: Path, expected: str) -> dict:
    gen = (store / "panel" / "CURRENT").read_text().strip()
    if gen != expected:
        raise SystemExit(f"CURRENT names {gen}, expected {expected}")
    gdir = store / "panel" / gen
    mbytes = (gdir / "panel-manifest.json").read_bytes()
    files = json.loads(mbytes)["files"]
    life: dict[str, tuple[str, str, str]] = {}
    with open(store / "companies.csv", newline="") as fh:
        for row in csv.DictReader(fh):
            if f"prices/{row['perma']}.csv" in files and row["first_bar"] and row["last_bar"] >= LO:
                life[row["perma"]] = (row["ticker"], row["first_bar"], row["last_bar"])
    by_ticker: dict[str, list[str]] = {}
    for perma, (t, _, _) in life.items():
        by_ticker.setdefault(t, []).append(perma)
    closes: dict[str, dict[str, float]] = {}
    mismatched_files = 0

    def vintage(perma: str) -> dict[str, float]:
        nonlocal mismatched_files
        if perma not in closes:
            data = (gdir / f"prices/{perma}.csv").read_bytes()
            if hashlib.sha256(data).hexdigest() != files[f"prices/{perma}.csv"]["sha256"]:
                mismatched_files += 1
                closes[perma] = {}
            else:
                closes[perma] = {ln[:10]: float(ln.split(",")[1]) for ln in data.decode().splitlines()[1:]
                                 if LO <= ln[:10] <= HI and ln.split(",")[1]}
        return closes[perma]

    out: dict = {"receipt": "g15_vintage_vs_held", "generation": gen,
                 "panel_manifest_sha256": hashlib.sha256(mbytes).hexdigest(), "window": [LO, HI],
                 "tolerance_rel": TOL, "keys_read": 0, "keys_outside_window": 0, "unmatched_ticker": 0,
                 "unmatched_tickers": 0, "ambiguous_ticker": 0, "no_vintage_row": 0, "compared": {},
                 "disagreements": []}
    tails: dict[str, set[str]] = {}
    ended = {p for p, (_, _, last) in life.items() if last <= ENDED_BY}
    ended_tail = {"companies_ended_2026_with_a_file": len(ended), "companies_compared": 0,
                  "companies_compared_in_tail": 0, "keys_compared_in_tail": 0, "keys_disagreeing_in_tail": 0,
                  "companies_disagreeing_in_tail": []}
    ended_seen: set[str] = set()
    ended_tail_seen: set[str] = set()
    unmatched: set[str] = set()
    tickers_compared: set[str] = set()
    dis = []
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        ticker, d, klass, at_d, first, latest = line.split("\t")
        out["keys_read"] += 1
        if not (LO <= d <= HI):
            out["keys_outside_window"] += 1
            continue
        cands = [p for p in by_ticker.get(ticker, []) if life[p][1] <= d <= life[p][2]]
        if not by_ticker.get(ticker):
            out["unmatched_ticker"] += 1
            unmatched.add(ticker)
            continue
        if len(cands) != 1:
            out["ambiguous_ticker" if len(cands) > 1 else "no_vintage_row"] += 1
            continue
        v = vintage(cands[0]).get(d)
        if v is None or v <= 0:
            out["no_vintage_row"] += 1
            continue
        tickers_compared.add(ticker)
        perma = cands[0]
        in_tail = False
        if perma in ended:
            ended_seen.add(perma)
            if perma not in tails:
                tails[perma] = set(sorted(vintage(perma))[-TAIL:])
            in_tail = d in tails[perma]
        for name, val in (("value_at_d", at_d), ("first_value", first), ("latest_value", latest)):
            if not val:
                continue
            rel = abs(float(val) / v - 1)
            c = out["compared"].setdefault(klass, {}).setdefault(name, {"n": 0, "agree": 0, "buckets": {}})
            c["n"] += 1
            c["agree"] += rel <= TOL
            c["buckets"][bucket(rel)] = c["buckets"].get(bucket(rel), 0) + 1
            if in_tail and name == "first_value":
                ended_tail_seen.add(perma)
                ended_tail["keys_compared_in_tail"] += 1
                if rel > TOL:
                    ended_tail["keys_disagreeing_in_tail"] += 1
                    if ticker not in ended_tail["companies_disagreeing_in_tail"]:
                        ended_tail["companies_disagreeing_in_tail"].append(ticker)
            if rel > TOL:
                dis.append({"rel": rel, "ticker": ticker, "perma": cands[0], "obs_date": d, "class": klass,
                            "field": name, "grid": float(val), "vintage": v})
    dis.sort(key=lambda x: (-x["rel"], x["ticker"], x["obs_date"], x["field"]))
    out["disagreements_total"] = len(dis)
    out["disagreements"] = dis[:300]
    out["disagreeing_tickers"] = sorted({x["ticker"] for x in dis})
    out["unmatched_tickers"] = len(unmatched)
    out["tickers_compared"] = len(tickers_compared)
    out["hash_mismatches"] = mismatched_files
    ended_tail["companies_compared"] = len(ended_seen)
    ended_tail["companies_compared_in_tail"] = len(ended_tail_seen)
    out["ended_2026"] = ended_tail
    return out


if __name__ == "__main__":
    print(json.dumps(main(Path(sys.argv[1]), sys.argv[2]), indent=1, sort_keys=True))
