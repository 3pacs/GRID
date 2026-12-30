"""Forward D1 event counts from the 2026 SEC 8-K rows GRID already holds (#1129, forward-D1 readiness plan).

Read-only and counts only. One griddb session under ``SET TRANSACTION READ ONLY`` reads the
``earnings_events`` 8-K rows that the existing SEC collector wrote (filing dates from 2026-02-19). It reads
no price, volume, return or outcome, and no D1 holdout data: the query keeps only filings dated 2026-01-01 or later.

Each accession is counted once (its first stored row). Its family follows contract §5.1: Item 2.02 makes it
D1-F1; otherwise any of Items 1.01, 2.01 or 1.02 makes it D1-F2; anything else is ``other``. The output gives:

* ``weekly``: accessions and distinct CIKs per family per week (weeks start on Monday, by filing date);
* ``retrieval_lag_days``: per family, the days from the filing date to the UTC date the row was stored;
* ``stored_hour_utc``: for F1 and F2, the UTC hour the row was stored;
* ``totals``: accessions and distinct CIKs per family.

Run from a checkout whose ``db.get_engine`` reaches griddb:
``python docs/research/d0-receipts/d1_forward_counts.py > d1_forward_counts.result.json``.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

from sqlalchemy import text

FAMILY = (
    "CASE WHEN raw_payload->>'items' ~ '(^|[^0-9.])2\\.02' THEN 'D1-F1' "
    "WHEN raw_payload->>'items' ~ '(^|[^0-9.])(1\\.01|2\\.01|1\\.02)' THEN 'D1-F2' ELSE 'other' END"
)
BASE = (
    "SELECT DISTINCT ON (accession) accession, cik, filing_date, created_at, " + FAMILY + " AS fam "
    "FROM earnings_events WHERE event_type = '8-K' AND filing_date >= DATE '2026-01-01' "
    "ORDER BY accession, created_at"
)
QUERIES = {
    "weekly": "SELECT to_char(date_trunc('week', filing_date), 'YYYY-MM-DD') AS week, fam, count(*), "
              "count(DISTINCT cik) FROM (" + BASE + ") s GROUP BY 1, 2 ORDER BY 1, 2",
    "retrieval_lag_days": "SELECT fam, (created_at AT TIME ZONE 'UTC')::date - filing_date AS lag, count(*) "
                          "FROM (" + BASE + ") s GROUP BY 1, 2 ORDER BY 1, 2",
    "stored_hour_utc": "SELECT extract(hour FROM created_at AT TIME ZONE 'UTC')::int AS hour, count(*) "
                       "FROM (" + BASE + ") s WHERE fam <> 'other' GROUP BY 1 ORDER BY 1",
    "totals": "SELECT fam, count(*), count(DISTINCT cik), min(filing_date)::text, max(filing_date)::text "
              "FROM (" + BASE + ") s GROUP BY 1 ORDER BY 1",
}
QUERY_SHA256 = hashlib.sha256(json.dumps(QUERIES, sort_keys=True).encode()).hexdigest()


def main() -> None:
    from db import get_engine

    started = datetime.now(timezone.utc)  # noqa: UP017 -- the server interpreter is 3.10
    out: dict = {"schema": "d1-forward-counts/1", "query_sha256": QUERY_SHA256,
                 "reads": "earnings_events 8-K rows only (accession, cik, filing_date, created_at, items); "
                          "no price, volume, return or outcome; filing dates from 2026-01-01 only, so no D1 holdout data",
                 "measured_at": started.strftime("%Y-%m-%dT%H:%M:%SZ")}
    with get_engine().connect() as conn:
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET statement_timeout = '90s'"))
        for name, sql in QUERIES.items():
            out[name] = [[v if isinstance(v, (int, str)) or v is None else int(v) for v in row]
                         for row in conn.execute(text(sql)).fetchall()]
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
