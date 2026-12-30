"""8-K acceptance times for index members only, for years the full backfill does not hold (GRID#1210).

Usage:
    python -m ingestion.member_earnings_backfill --list COMPANY_LIST_DIR --start-year 2010 --end-year 2011 --out NEW_DIR

``ingestion/edgar_acceptance_backfill.py`` holds every 8-K of 2012 to 2025. Marking members' earnings nights from 2010
needs the two years before it, for about 900 filers and not all of them. This runs that job's own four stages
unchanged (plan, fetch, extract, verify) and, after the plan, keeps only the filings of filers in a built company list.
The whole plan's hash and counts stay in ``plan.full.summary.json``. That job is named by hash in the D1 record of
qualified versions, so it is not edited. Free, read-only SEC EDGAR at its default rate; files only, outside the
repository; no database. An unfinished year holds what the SEC's index listed on the day it ran.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ingestion import edgar_acceptance_backfill as B


def member_ciks(company_list: Path) -> set[str]:
    rows = [json.loads(x) for x in (Path(company_list) / "members.jsonl").read_text().splitlines() if x]
    ciks = {f"{r['cik']:010d}" for r in rows if r["cik"] is not None}
    if not ciks:
        raise B.BackfillError(f"{company_list}: no member with a filer number")
    return ciks


def keep_members(out: Path, ciks: set[str]) -> dict:
    """Cut the plan to filings with at least one filer in ``ciks``, and to those filers. The full plan's summary is kept.

    A co-registrant outside the list is dropped from the planned row; ``extract`` then reads the member's own history."""
    full = json.loads((out / "plan.summary.json").read_text())
    if B.sha256_bytes((out / "plan.jsonl").read_bytes()) != full["plan_sha256"]:
        raise B.BackfillError("plan.jsonl does not match its summary: run into a new directory")
    kept = [B.Planned(p.accession, mine, p.form, p.filed) for p in B.load_plan(out)
            if (mine := tuple(c for c in p.ciks if c in ciks))]
    if not kept:
        raise B.BackfillError("no planned filing by a member")
    body = "".join(json.dumps({**p.__dict__, "ciks": list(p.ciks)}, sort_keys=True) + "\n" for p in kept).encode()
    B._atomic_write(out / "plan.full.summary.json", (json.dumps(full, indent=1, sort_keys=True) + "\n").encode())
    B._atomic_write(out / "plan.jsonl", body)
    summary = {**{k: full[k] for k in ("schema", "window")}, "planned_accessions": len(kept),
               "planned_ciks": len({c for p in kept for c in p.ciks}), "plan_sha256": B.sha256_bytes(body),
               "cut_from_plan_sha256": full["plan_sha256"], "member_ciks": len(ciks)}
    B._atomic_write(out / "plan.summary.json", (json.dumps(summary, indent=1, sort_keys=True) + "\n").encode())
    return summary


def run(company_list: Path, out: Path, start_year: int, end_year: int, fetch: B.Fetch, *, sample: int = 100) -> dict:
    """All four stages. A run that stopped is run again with the same arguments: pages already kept are not asked twice."""
    out, repo = Path(out).resolve(), Path(__file__).resolve().parents[1]
    if repo == out or repo in out.parents:
        raise B.BackfillError("--out is inside the repository")
    ciks = member_ciks(company_list)
    B.stage_plan(out, fetch, start_year, end_year)
    plan = keep_members(out, ciks)
    got = B.stage_fetch(out, fetch, start_year=start_year, end_year=end_year)
    rows = B.stage_extract(out)
    return {"plan": plan, "fetch": got, "extract": rows, "verify": B.stage_verify(out, fetch, sample=sample)}


def main(argv: list[str] | None = None, *, fetch: B.Fetch | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    ap.add_argument("--list", required=True, type=Path)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--start-year", required=True, type=int)
    ap.add_argument("--end-year", required=True, type=int)
    a = ap.parse_args(argv)
    try:
        got = run(a.list, a.out, a.start_year, a.end_year, fetch or B.make_http_fetch())
    except (B.BackfillError, OSError) as e:
        print(f"{'BLOCKED' if isinstance(e, B.Blocked) else 'ERROR'}: {e}", file=sys.stderr)
        return 3 if isinstance(e, B.Blocked) else 1
    print(json.dumps(got, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
