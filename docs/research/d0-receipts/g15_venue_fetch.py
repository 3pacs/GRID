"""G15 venue rule, stage 2: read the listing documents and the selected 8-K covers from EDGAR (GRID#1129).

Free, read-only SEC EDGAR through GRID's existing fetcher and identity (``ingestion.edgar_acceptance_backfill``:
``make_http_fetch``, the repository's SEC User-Agent, half the SEC's request rate, a stop on HTTP 403). Reads
filings only: no price, return, outcome, universe or acceptance row.

Input: stage 1's ``venue_filings.jsonl.gz``. Reads, per filer, every :data:`analysis.d1_listing_venue.REG_FORMS`
and :data:`~analysis.d1_listing_venue.REM_FORMS` document and the 8-K and 10-K covers ``cover_candidates`` selects. Each document is
kept as ``raw/<cik>/<accession>.gz`` with a line in ``raw.manifest.jsonl`` (url, bytes, sha256, retrieved_at,
status ``OK``, ``NOT_FOUND``, ``PAPER`` or ``ERROR``). Resumable: a document already read (with its file), not found
or on paper is not read again; an ``ERROR`` (retries exhausted on a server or network error) is read again on the
next run, and the last manifest line for a document is its status. HTTP 403 stops the run.

Usage, from the repository root:
    python -B docs/research/d0-receipts/g15_venue_fetch.py OUT_DIR
"""

from __future__ import annotations

import collections
import gzip
import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
from analysis import d1_listing_venue as V  # noqa: E402
from ingestion.edgar_acceptance_backfill import BackfillError, Blocked, make_http_fetch  # noqa: E402


def planned(out: Path) -> list[dict]:
    by = collections.defaultdict(list)
    with gzip.open(out / "venue_filings.jsonl.gz", "rt") as fh:
        for line in fh:
            r = json.loads(line)
            if "summary" not in r:
                by[r["cik"]].append(r)
    plan = []
    for cik in sorted(by):
        rows = by[cik]
        plan += [r for r in rows if r["form"] in V.REG_FORMS + V.REM_FORMS]
        plan += V.cover_candidates(rows)
    return plan


def main(out: Path) -> None:
    fetch = make_http_fetch()
    man_path = out / "raw.manifest.jsonl"
    done = {}
    if man_path.exists():
        for line in man_path.read_text().splitlines():
            r = json.loads(line)
            done[(r["cik"], r["accession"])] = r
    plan = planned(out)
    print(json.dumps({"planned": len(plan), "already": len(done)}), flush=True)
    with man_path.open("a") as man:
        for n, r in enumerate(plan, 1):
            key = (r["cik"], r["accession"])
            path = out / "raw" / r["cik"] / f"{r['accession']}.gz"
            if key in done and (done[key]["status"] in ("NOT_FOUND", "PAPER") or
                                (done[key]["status"] == "OK" and path.exists())):
                continue  # an ERROR is read again on the next run
            url = V.document_url(r["cik"], r["accession"], r["primary_document"])
            rec = {"cik": r["cik"], "accession": r["accession"], "form": r["form"], "url": url}
            if url is None:
                rec.update(status="PAPER")
            else:
                try:
                    body = fetch(url)
                except FileNotFoundError:
                    rec.update(status="NOT_FOUND", retrieved_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
                except Blocked:
                    raise  # HTTP 403: the SEC's fair-access block; stop, never retry around it
                except BackfillError as e:  # retries exhausted (5xx, network): recorded, read again next run
                    rec.update(status="ERROR", error=str(e)[-200:],
                               retrieved_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
                else:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    tmp = path.with_suffix(".tmp")
                    tmp.write_bytes(gzip.compress(body, mtime=0))
                    os.replace(tmp, path)
                    rec.update(status="OK", bytes=len(body), sha256=hashlib.sha256(body).hexdigest(),
                               retrieved_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
            man.write(json.dumps(rec, sort_keys=True) + "\n")
            man.flush()
            if n % 1000 == 0:
                print(json.dumps({"progress": n, "of": len(plan)}), flush=True)
    print(json.dumps({"done": True}), flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
