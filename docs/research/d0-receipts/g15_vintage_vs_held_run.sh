#!/bin/bash
# Runs g15_vintage_vs_held.sql over the as-traded close series of every ticker that a company with 2026 rows in the
# named generation carries (companies.csv), 500 series per statement, read only, and pipes the rows into
# g15_vintage_vs_held_combine.py, which compares them with the named Tiingo vintage and prints one JSON object.
# The per-key rows are not kept. Expects libpq environment (PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD)
# already set; sets default_transaction_read_only=on and a 600 s statement_timeout.
# Usage: g15_vintage_vs_held_run.sh <query.sql> <combine.py> <store-dir> <generation> <python>
set -euo pipefail
sql="$1"; combine="$2"; store="$3"; gen="$4"; py="$5"
export PGOPTIONS="-c default_transaction_read_only=on -c statement_timeout=600s"
"$py" -I -c '
import csv, sys
seen = set()
for row in csv.DictReader(open(sys.argv[1] + "/companies.csv", newline="")):
    t = row["ticker"]
    if row["included"] == "1" and row["last_bar"] >= "2026-01-01" and t and "," not in t and t not in seen:
        seen.add(t)
        print(f"YF:{t}:close")
' "$store" | sort | split -l 500 - batch.
for b in batch.*; do
  psql -X -v ON_ERROR_STOP=1 -q -t -A -F $'\t' -v series="$(paste -sd, "$b")" -f "$sql"
done | "$py" -I "$combine" "$store" "$gen"
