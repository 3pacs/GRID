"""G3 receipt (GRID#1129): counts from the one sealed run of ``analysis/d1_universe.py``. Reads no price file.

Inputs: the run's output directory (``universe.jsonl`` and ``summary.json``), the identity export it read, and the
small-cap store's company table (``companies.csv``: permanent id, Tiingo ticker, first and last traded day, written
by the store's build from the same generation). No close, volume, return, outcome or dollar-volume value is read
from these files or written by this script: only statuses, dates, tickers and identifiers are counted.

Counts written (the run PR's disclosures, #1620 review notes):
* events by status, by family x window x status, by acceptance year (New York) x family x status, and the share of
  each window's events each refusal costs;
* per-CIK reasons, and how many accessions had more than one filer CIK;
* identity: entities whose ticker rows overlap in time (same ticker twice, or two tickers at once), and resolved
  events whose entity had such an overlap on the session before or on the acceptance date;
* the acquirer residual: resolved events whose file's ticker the resolved entity did not hold on the acceptance
  date (nor on the session before), split by how long before the file's last day the entity's claim on that
  ticker began (within 30 days is the shape of an acquirer adopting a target's ticker; older is a rename);
* the stale-tail residual: resolved events where another entity's row for the file's ticker overlaps the file's
  traded life, and the subset where it holds that ticker on the session before;
* coverage: refusals by year for the store-limited statuses, and accessions whose CIK's tickers name only included
  companies with no price file in the store.

Usage:
    python -B docs/research/d0-receipts/g3_universe_receipt.py RUN_DIR IDENTIFIERS.jsonl COMPANIES.csv OUT.json
"""

from __future__ import annotations

import csv
import hashlib
import json
import sys
from collections import Counter, defaultdict
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from analysis import d1_universe as D
from intelligence.people_events_pipeline.rules import normalize_ticker

ET = ZoneInfo("America/New_York")
SCHEMA = "d1-universe-receipt/1"
#: statuses decided by what the store and the identity tables hold rather than by the floor
STORE_LIMITED = ("NO_SECURITY_MASTER", "NO_TICKER_AT_A", "NO_PRICE_FILE_AT_A", "FILE_NOT_OWNED",
                 "INSUFFICIENT_HISTORY", "MISSING_BAR", "BAD_BAR")


def _sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _year(acceptance_utc: str) -> str:
    return str(datetime.strptime(acceptance_utc, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=ZoneInfo("UTC"))
               .astimezone(ET).year)


def _day_a(acceptance_utc: str) -> str:
    return (datetime.strptime(acceptance_utc, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=ZoneInfo("UTC"))
            .astimezone(ET).date().isoformat())


def _nest(counter: Counter) -> dict:
    out: dict = {}
    for keys, n in sorted(counter.items()):
        d = out
        for k in keys[:-1]:
            d = d.setdefault(k, {})
        d[keys[-1]] = n
    return out


def _overlaps(a: D.TickerRow, b: D.TickerRow) -> bool:
    return a.valid_from <= (b.valid_to or "9999-12-31") and b.valid_from <= (a.valid_to or "9999-12-31")


def load_companies(path: Path) -> dict[str, dict]:
    with Path(path).open(newline="", encoding="utf-8") as f:
        return {r["perma"]: r for r in csv.DictReader(f)}


def receipt(run_dir: Path, identifiers: Path, companies_csv: Path) -> dict:
    run_dir = Path(run_dir)
    summary = json.loads((run_dir / "summary.json").read_text(encoding="utf-8"))
    rows = [json.loads(x) for x in (run_dir / "universe.jsonl").read_text(encoding="utf-8").splitlines()]
    if _sha(run_dir / "universe.jsonl") != summary["universe_jsonl_sha256"]:
        raise SystemExit("universe.jsonl does not hash to the summary's universe_jsonl_sha256")
    if _sha(identifiers) != summary["inputs"]["identifiers_sha256"]:
        raise SystemExit("the identity export is not the one the run read")
    ident = D.Identity(identifiers)
    comp = load_companies(companies_csv)
    with_prices = {p for p, c in comp.items() if c["included"] == "1" and int(c["bars"] or 0) > 0}
    if len(with_prices) != summary["inputs"]["panel_price_files"]:
        raise SystemExit("companies.csv does not list the run's panel price files")
    without_prices_by_ticker: dict[str, set[str]] = defaultdict(set)
    with_prices_by_ticker: dict[str, set[str]] = defaultdict(set)
    for p, c in comp.items():
        t = normalize_ticker(c["ticker"])
        if c["included"] != "1" or not t:
            continue
        (with_prices_by_ticker if p in with_prices else without_prices_by_ticker)[t].add(p)

    status = Counter(r["status"] for r in rows)
    by_window = Counter((r["window"], r["status"]) for r in rows)
    window_n = Counter(r["window"] for r in rows)
    cost = {w: {st: round(n / window_n[w], 6) for (ww, st), n in sorted(by_window.items()) if ww == w}
            for w in sorted(window_n)}
    year_family = Counter((_year(r["acceptance_utc"]), r["family"], r["status"]) for r in rows)
    cik_reasons = Counter(v for r in rows for v in r["reasons"].values())
    multi_cik = Counter(r["status"] for r in rows if len(r["ciks"]) > 1)

    # identity: overlapping rows per entity
    same_ticker, two_tickers = set(), set()
    for ent, trs in ident.tickers.items():
        for i, a in enumerate(trs):
            for b in trs[i + 1:]:
                if _overlaps(a, b):
                    (same_ticker if a.ticker == b.ticker else two_tickers).add(ent)

    resolved = [r for r in rows if r["perma"] is not None]
    overlap_events, acquirer, acquirer_s, stale_life, stale_s = Counter(), Counter(), Counter(), Counter(), Counter()
    acquirer_lead: Counter = Counter()
    for r in resolved:
        ent = ident.entity_of_cik[int(r["resolved_ciks"][0])]
        if len({ident.entity_of_cik[int(c)] for c in r["resolved_ciks"]}) != 1:
            raise SystemExit(f"{r['accession']}: resolved CIKs name two entities")
        day_a, s = _day_a(r["acceptance_utc"]), r["session_before"]
        trs = ident.tickers[ent]
        live = [t for t in trs if t.holds(s) or t.holds(day_a)]
        if any(_overlaps(a, b) for i, a in enumerate(live) for b in live[i + 1:]):
            overlap_events[r["status"]] += 1
        c = comp[r["perma"]]
        ft = normalize_ticker(c["ticker"])
        if not any(t.ticker == ft and t.holds(day_a) for t in trs):
            acquirer[r["status"]] += 1
            if not any(t.ticker == ft and t.holds(s) for t in trs):
                acquirer_s[r["status"]] += 1
            # how long before the file's last day the entity's claim on the file's ticker began: a claim that
            # begins at the file's end is the acquirer-adopts-target's-ticker shape; an older one is a rename
            lead = min((date.fromisoformat(c["last_bar"]) - date.fromisoformat(t.valid_from)).days
                       for t in trs if t.ticker == ft and t.holds(c["last_bar"]))
            acquirer_lead[(r["status"], "claim_began_0_30_days_before_file_end" if lead <= 30 else
                           "claim_began_31_400_days_before" if lead <= 400 else "claim_began_over_400_days_before")] += 1
        life = D.TickerRow(ft, c["first_bar"], c["last_bar"], False)
        others = [(e, t) for e, t in ident.holders.get(ft, []) if e != ent]
        if any(_overlaps(t, life) for _e, t in others):
            stale_life[r["status"]] += 1
            if any(t.holds(s) for _e, t in others):
                stale_s[r["status"]] += 1

    # coverage: CIKs whose ever-held tickers name only included companies with no price file
    no_file_only = Counter()
    for r in rows:
        if r["status"] != "NO_PRICE_FILE_AT_A":
            continue
        tick = set()
        for cik, why in r["reasons"].items():
            ent = ident.entity_of_cik.get(int(cik))
            if why == "NO_PRICE_FILE_AT_A" and ent is not None:
                tick |= {t.ticker for t in ident.tickers[ent]}
        if any(without_prices_by_ticker.get(t) for t in tick) and not any(with_prices_by_ticker.get(t) for t in tick):
            no_file_only[_year(r["acceptance_utc"])] += 1

    return {
        "schema": SCHEMA,
        "reads": "statuses, dates, tickers and identifiers only; no price file, close, volume, return, outcome or "
                 "dollar-volume value",
        "run": {"summary_sha256": _sha(run_dir / "summary.json"),
                "universe_jsonl_sha256": summary["universe_jsonl_sha256"],
                "module_sha256": summary["code"]["module_sha256"], "revision": summary["code"]["revision"]},
        "inputs": {"identifiers_sha256": _sha(identifiers), "companies_csv_sha256": _sha(companies_csv),
                   "companies_with_price_files": len(with_prices)},
        "events": len(rows), "members": sum(r["member"] for r in rows),
        "by_status": dict(sorted(status.items())),
        "by_window_status": _nest(Counter({(w, st): n for (w, st), n in by_window.items()})),
        "share_of_window_events": cost,
        "by_acceptance_year_family_status": _nest(year_family),
        "store_limited_by_year": _nest(Counter((_year(r["acceptance_utc"]), r["status"]) for r in rows
                                               if r["status"] in STORE_LIMITED)),
        "multiple_share_classes_by_year": dict(sorted(Counter(_year(r["acceptance_utc"]) for r in rows
                                                              if r["status"] == "MULTIPLE_SHARE_CLASSES").items())),
        "per_cik_reasons": dict(sorted(cik_reasons.items())),
        "accessions_with_several_ciks_by_status": dict(sorted(multi_cik.items())),
        "identity": {
            "entities_with_ticker_rows": len(ident.tickers),
            "entities_with_one_ticker_overlapping_itself": len(same_ticker),
            "entities_with_two_tickers_at_once": len(two_tickers),
            "resolved_events": len(resolved),
            "resolved_events_with_overlapping_rows_on_s_or_a_by_status": dict(sorted(overlap_events.items())),
            "acquirer_residual_ticker_not_held_at_a_by_status": dict(sorted(acquirer.items())),
            "acquirer_residual_nor_on_s_by_status": dict(sorted(acquirer_s.items())),
            "acquirer_residual_by_status_and_claim_start": _nest(acquirer_lead),
            "stale_tail_other_holder_during_file_life_by_status": dict(sorted(stale_life.items())),
            "stale_tail_other_holder_on_s_by_status": dict(sorted(stale_s.items())),
        },
        "coverage": {
            "no_price_file_and_only_unpriced_companies_under_the_ciks_tickers_by_year": dict(sorted(no_file_only.items())),
        },
    }


if __name__ == "__main__":
    out = Path(sys.argv[4])
    if out.exists():
        raise SystemExit(f"{out} exists")
    body = receipt(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]))
    out.write_text(json.dumps(body, indent=1, sort_keys=True) + "\n")
    print(json.dumps({k: body[k] for k in ("events", "members", "by_status")}, sort_keys=True))
