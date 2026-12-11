#!/bin/bash
# G2 (GRID#1129): the exact job that produced the registered EDGAR 8-K acceptance files.
# Free, read-only SEC EDGAR (fair-access identity and rate from the module); files only under
# "$OUT", no database. Run from the repository root at the code revision the receipt records
# (54b98d77). Usage: g2_edgar_acceptance_run.sh <out-dir>
set -euo pipefail
OUT="$1"
for stage in plan fetch extract verify; do
  echo "$(date -u +%FT%TZ) START $stage"
  python -B -m ingestion.edgar_acceptance_backfill "$stage" --out "$OUT"
  echo "$(date -u +%FT%TZ) END $stage"
done
