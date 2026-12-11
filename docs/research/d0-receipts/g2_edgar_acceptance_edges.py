"""Two edge checks on the registered G2 EDGAR 8-K acceptance rows (GRID#1129, review notes N2 and N3 on #1617).

1. **Odd-date rows (N2).** Contract section 5.1 takes the acceptance datetime "from the filing header".
   The job takes it from the filer's submissions record and re-read only a random 200 headers. Most rows
   could disagree with their header in one of two ways: the filing date is earlier than the New York
   acceptance day, or the acceptance day falls outside both contract windows. This part re-reads the
   header of every such row and compares the two clocks the way the job's verify stage does.
2. **End of the holdout window (N3).** The plan selects filings by filing date up to 2025-12-31, but the
   section 5.2 windows run by acceptance date. An 8-K accepted after the 17:30 ET filing cut-off on
   2025-12-31 carries filing date 2026-01-02, so the plan never saw it. This part reads the SEC daily
   form index for 2026-01-02, re-reads the header of each 8-K and 8-K/A listed there, and lists those
   accepted on or before 2025-12-31 New York time, with their item numbers. It adds nothing to the
   registered rows; it measures how short the holdout's last acceptance day is.

Free, read-only SEC EDGAR through the job's own fetcher (identity, 5 requests/s, 403 stops the run).
Reads acceptance instants, filing dates, forms and item numbers only: no price, return or outcome.
Prints one JSON object.

Usage, from the repository root:
    python -B docs/research/d0-receipts/g2_edgar_acceptance_edges.py <out-dir> > g2_edgar_acceptance_edges.result.json
"""

from __future__ import annotations

import hashlib
import json
import sys
import time
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
import ingestion.edgar_acceptance_backfill as B  # noqa: E402

DEV = ("2012-01-01", "2018-12-31")
HOLDOUT = ("2019-01-01", "2025-12-31")
EDGE_FILE_DAY = date(2026, 1, 2)  # first business day after 2025-12-31 (2026-01-01 is a federal holiday)
F1_ITEMS = {"2.02"}
F2_ITEMS = {"1.01", "2.01", "1.02"}


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _window(day: str) -> str:
    if DEV[0] <= day <= DEV[1]:
        return "development"
    if HOLDOUT[0] <= day <= HOLDOUT[1]:
        return "holdout"
    return "outside"


def _family(items: set[str]) -> str:
    return "D1-F1" if items & F1_ITEMS else ("D1-F2" if items & F2_ITEMS else "other")


def _header(fetch, cik: int, acc: str) -> bytes:
    """One header. A server error that outlasts the fetcher's own retries gets one more try after a pause;
    if that fails too it is raised as ``ValueError`` and the row is recorded as unreadable. A 403 (``Blocked``)
    still stops the whole run, and a 404 is ``FileNotFoundError``."""
    url = B.HEADER_URL.format(cik=cik, nodash=acc.replace("-", ""), acc=acc)
    try:
        return fetch(url)
    except B.Blocked:
        raise
    except B.BackfillError:
        time.sleep(30)
    try:
        return fetch(url)
    except B.Blocked:
        raise
    except B.BackfillError as e:
        raise ValueError(f"server error twice: {e}") from e


def _header_items(sgml: str) -> list[str]:
    return sorted({ln.split(">", 1)[1].strip() for ln in sgml.splitlines() if ln.startswith("<ITEMS>")})


def odd_rows(out: Path, fetch) -> dict:
    rows_path = out / "acceptance_8k.jsonl"
    results = []
    reasons: Counter = Counter()
    with rows_path.open(encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            api_utc = B._parse_accept(r["acceptance_utc"])
            day = api_utc.astimezone(B.ET).date().isoformat()
            why = []
            if r["filing_date"] < day:
                why.append("filing_date_before_acceptance_day")
            if _window(day) == "outside":
                why.append("acceptance_day_outside_windows")
            if not why:
                continue
            reasons.update(why)
            rec = {"accession": r["accession"], "filing_date": r["filing_date"], "api_utc": r["acceptance_utc"],
                   "api_day_et": day, "why": why, "requested_at": _now()}
            try:
                raw = _header(fetch, int(r["ciks"][0]), r["accession"])
                hdr = B.parse_header_acceptance(raw.decode("latin-1"))
                rec.update(header_et=hdr.isoformat(), header_sha256=hashlib.sha256(raw).hexdigest(),
                           match=B._header_matches(hdr, api_utc))
            except (FileNotFoundError, ValueError) as e:
                rec.update(match=False, error=f"{type(e).__name__}: {e}")
            results.append(rec)
    return {
        "rows_sha256": hashlib.sha256(rows_path.read_bytes()).hexdigest(),
        "selected": len(results),
        "reasons": dict(sorted(reasons.items())),
        "matched": sum(1 for r in results if r["match"]),
        "mismatched_or_unreadable": sum(1 for r in results if not r["match"]),
        "results": results,
    }


def end_edge(fetch) -> dict:
    y, q = EDGE_FILE_DAY.year, (EDGE_FILE_DAY.month - 1) // 3 + 1
    listing = json.loads(fetch(B.DAILY_LIST_URL.format(y=y, q=q)))
    stem = f"form.{EDGE_FILE_DAY:%Y%m%d}.idx"
    names = [i["name"] for i in listing["directory"]["item"] if i["name"] in (stem, stem + ".gz")]
    if not names:
        raise B.BackfillError(f"no daily form index for {EDGE_FILE_DAY} in the SEC listing")
    name = sorted(names)[0]
    raw = fetch(B.DAILY_FILE_URL.format(y=y, q=q, name=name))
    planned = B.parse_form_idx(B._index_text(raw, name))
    seen: dict[str, B.Planned] = {}
    for p in planned:
        seen.setdefault(p.accession, p)
    checked, early = [], []
    for acc, p in sorted(seen.items()):
        rec = {"accession": acc, "cik": str(int(p.ciks[0])), "form": p.form, "filing_date": p.filed,
               "requested_at": _now()}
        try:
            hraw = _header(fetch, int(p.ciks[0]), acc)
            sgml = hraw.decode("latin-1")
            hdr = B.parse_header_acceptance(sgml)
            items = _header_items(sgml)
            rec.update(header_et=hdr.isoformat(), items=items, header_sha256=hashlib.sha256(hraw).hexdigest())
            if hdr.date() <= date(2025, 12, 31):
                early.append({**rec, "family": _family(set(items))})
        except (FileNotFoundError, ValueError) as e:
            rec["error"] = f"{type(e).__name__}: {e}"
        checked.append(rec)
    return {
        "daily_index": {"name": name, "sha256": hashlib.sha256(raw).hexdigest(), "rows_8k": len(planned),
                        "accessions_8k": len(seen)},
        "headers_read": sum(1 for r in checked if "header_et" in r),
        "headers_unreadable": sum(1 for r in checked if "error" in r),
        "accepted_on_or_before_2025_12_31_et": len(early),
        "by_family": dict(sorted(Counter(r["family"] for r in early).items())),
        "by_acceptance_day_et": dict(sorted(Counter(r["header_et"][:10] for r in early).items())),
        "accepted_by_2025_12_31": early,
        "unreadable": [r for r in checked if "error" in r],
    }


def main(out: Path) -> dict:
    fetch = B.make_http_fetch()
    return {
        "schema": "d0-g2-edge-checks/1",
        "input_id": "sec.edgar.8k_acceptance",
        "started_at": _now(),
        "odd_date_rows": odd_rows(out, fetch),
        "end_of_holdout_window": end_edge(fetch),
        "finished_at": _now(),
        "reads": "acceptance instants, filing dates, forms and item numbers only; no price, return or outcome",
    }


if __name__ == "__main__":
    print(json.dumps(main(Path(sys.argv[1])), indent=1, sort_keys=True))
