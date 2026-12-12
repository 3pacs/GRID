"""G15 venue rule, stage 1: the listing filings of every G2 filer, from G2's stored EDGAR histories (GRID#1129).

Read-only, filings only. Reads the EDGAR submissions histories the G2 job stored (``raw/submissions/*.json.gz``,
one per filer plus its older pages) and checks each file against G2's ``raw/submissions.manifest.jsonl`` sha256
before reading it; a file that does not match stops the run. No price, return, outcome, universe or acceptance row
is read, and nothing is fetched.

Writes JSON lines to stdout, sorted, one per kept filing:
``{"cik", "accession", "form", "filing_date", "accepted", "primary_document"}`` for
* every filing whose form is in :data:`FORMS` (any date): the listing (8-A12B), removal (25, 25-NSE), and
  registration-change (10-12B, 8-K12B, 15-12B) forms the venue rule reads, amendments included;
* every 8-K (not 8-K/A) filed 2019-05-02 .. 2025-12-31, the candidates for a cover-page read;
* every 10-K and 10-KT filed 2010-01-01 .. 2025-12-31, the candidates for an annual cover read (the fourth source,
  operator 2026-12-11). Their amendments (10-K/A, 10-KT/A) are never read; the summary counts them as ignored.
Then one summary line ``{"summary": ...}`` (files read, filers, counts by form, ignored amendments).

Usage (stdlib only, so it runs under ``python3 -I``):
    python3 -I g15_venue_filings.py G2_OUT_DIR | gzip > venue_filings.jsonl.gz
"""

from __future__ import annotations

import collections
import gzip
import hashlib
import json
import sys
from pathlib import Path

FORMS = ("8-A12B", "8-A12B/A", "25", "25/A", "25-NSE", "25-NSE/A", "10-12B", "10-12B/A", "8-K12B", "8-K12B/A",
         "15-12B", "15-12B/A")
COVER_FROM, COVER_TO = "2019-05-02", "2025-12-31"
ANNUAL, ANNUAL_AMENDMENTS = ("10-K", "10-KT"), ("10-K/A", "10-KT/A")
ANNUAL_FROM = "2010-01-01"


def main(g2: Path) -> None:
    manifest = {}
    for line in (g2 / "raw" / "submissions.manifest.jsonl").read_text().splitlines():
        r = json.loads(line)
        if r.get("status") == "OK":
            manifest[r["name"]] = r["sha256"]
    rows, seen, forms, files = [], set(), collections.Counter(), 0
    ignored, ignored_seen = collections.Counter(), set()
    for path in sorted((g2 / "raw" / "submissions").glob("*.json.gz")):
        raw = gzip.decompress(path.read_bytes())
        name = path.name[: -len(".gz")]
        if hashlib.sha256(raw).hexdigest() != manifest.get(name):
            raise SystemExit(f"{name}: sha256 does not match the G2 manifest")
        files += 1
        doc = json.loads(raw)
        block = doc["filings"]["recent"] if "filings" in doc else doc
        cik = name[3:13]
        for i, form in enumerate(block["form"]):
            day = block["filingDate"][i]
            if form in ANNUAL_AMENDMENTS and ANNUAL_FROM <= day <= COVER_TO:
                if (cik, block["accessionNumber"][i]) not in ignored_seen:
                    ignored_seen.add((cik, block["accessionNumber"][i]))
                    ignored[form] += 1
                continue
            if not (form in FORMS or (form == "8-K" and COVER_FROM <= day <= COVER_TO)
                    or (form in ANNUAL and ANNUAL_FROM <= day <= COVER_TO)):
                continue
            acc = block["accessionNumber"][i]
            if (cik, acc) in seen:
                continue
            seen.add((cik, acc))
            forms[form] += 1
            rows.append({"cik": cik, "accession": acc, "form": form, "filing_date": day,
                         "accepted": block["acceptanceDateTime"][i], "primary_document": block["primaryDocument"][i]})
    rows.sort(key=lambda r: (r["cik"], r["accepted"], r["accession"]))
    out = sys.stdout
    for r in rows:
        out.write(json.dumps(r, sort_keys=True) + "\n")
    out.write(json.dumps({"summary": {"files_read": files, "filers": len({r["cik"] for r in rows}),
                                      "by_form": dict(sorted(forms.items())), "rows": len(rows),
                                      "ignored_amendments": dict(sorted(ignored.items()))}}, sort_keys=True) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
