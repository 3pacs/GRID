"""Resolve the G2 job's missing accessions against the SEC archive (GRID#1129).

For each accession in ``missing.jsonl`` and each filer CIK the plan lists for it, three public archive
locations are requested: the filing header (``.hdr.sgml``), the complete submission (``.txt``) and the
filing index page (``-index.htm``). Free, read-only SEC EDGAR through the job's own fetcher (identity,
rate limit and 403 stop). Prints one JSON object. Only response status and content hashes are recorded.

Scope of the result: ``not_found_under_listed_filers`` means none of those three paths answers under any
CIK the index lists for the accession, and (from the job's own extract) no listed filer's submissions
history holds it. It does not search other registrants, so it does not prove the filing was never public.

Usage, from the repository root:
    python -B docs/research/d0-receipts/g2_edgar_acceptance_missing.py <out-dir> > g2_edgar_acceptance_missing.result.json
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
import ingestion.edgar_acceptance_backfill as B  # noqa: E402


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def main(out: Path) -> dict:
    missing_bytes = (out / "missing.jsonl").read_bytes()
    missing = [json.loads(line)["accession"] for line in missing_bytes.decode().splitlines() if line.strip()]
    want = set(missing)
    plan: dict[str, dict] = {}
    with (out / "plan.jsonl").open(encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r["accession"] in want:
                plan[r["accession"]] = r
    fetch = B.make_http_fetch()
    results = []
    for acc in missing:
        p = plan[acc]
        nodash = acc.replace("-", "")
        checks = []
        for cik in [str(int(c)) for c in p["ciks"]]:
            for kind, url in (("header", B.HEADER_URL.format(cik=cik, nodash=nodash, acc=acc)),
                              ("submission", f"https://www.sec.gov/Archives/edgar/data/{cik}/{nodash}/{acc}.txt"),
                              ("index", f"https://www.sec.gov/Archives/edgar/data/{cik}/{nodash}/{acc}-index.htm")):
                rec = {"kind": kind, "cik": cik, "url": url, "requested_at": _now()}
                try:
                    raw = fetch(url)
                    rec.update(status="found", sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw))
                    if kind == "header":
                        m = re.search(r"<ACCEPTANCE-DATETIME>(\d{14})", raw.decode("latin-1"))
                        rec["acceptance_et"] = m.group(1) if m else None
                except FileNotFoundError:
                    rec["status"] = "not_found"
                checks.append(rec)
        found = [c for c in checks if c["status"] == "found"]
        results.append({"accession": acc, "plan": p, "checks": checks,
                        "resolution": "found_in_archive" if found else "not_found_under_listed_filers"})
    return {
        "schema": "d0-g2-missing-resolution/1",
        "missing_jsonl_sha256": hashlib.sha256(missing_bytes).hexdigest(),
        "missing": len(missing),
        "resolutions": dict(Counter(r["resolution"] for r in results)),
        "statuses": {f"{k}/{s}": n for (k, s), n in sorted(Counter((c["kind"], c["status"]) for r in results
                                                                  for c in r["checks"]).items())},
        "results": results,
    }


if __name__ == "__main__":
    print(json.dumps(main(Path(sys.argv[1])), indent=1, sort_keys=True))
