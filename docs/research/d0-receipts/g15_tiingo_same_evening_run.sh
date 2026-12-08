#!/bin/bash
# Runs g15_tiingo_same_evening.sql once per calendar month of 2026-01-01..2026-11-25, read only.
# Expects libpq environment (PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD) already set; sets
# default_transaction_read_only=on and a 600 s statement_timeout. Writes one JSON line per chunk.
# Usage: g15_tiingo_same_evening_run.sh <query.sql> <out.jsonl>
set -euo pipefail
sql="$1"; out="$2"
export PGOPTIONS="-c default_transaction_read_only=on -c statement_timeout=600s"
: > "$out"
for m in 01 02 03 04 05 06 07 08 09 10 11; do
  lo="2026-$m-01"
  if [ "$m" = 11 ]; then hi="2026-11-25"; else hi=$(date -d "$lo +1 month -1 day" +%F); fi
  psql -X -v ON_ERROR_STOP=1 -q -t -A -v lo="$lo" -v hi="$hi" -f "$sql" >> "$out"
done
