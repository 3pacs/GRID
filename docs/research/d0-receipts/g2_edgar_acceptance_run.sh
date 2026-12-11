#!/bin/bash
# G2 (GRID#1129): the job that produced the registered EDGAR 8-K acceptance files.
#
# The copy that ran is run.sh in the output directory (its sha256 is in the receipt's "files"). It named
# private locations, so this copy takes them as arguments; the stages, the order and the log lines are
# the same. The two set-up steps that ran beside it are written out here too:
#   - the filer histories fetched on 2026-12-09 were hard-linked in, with their manifest; the fetch stage
#     reuses a stored file only when it matches that manifest's sha256, and fetches it again otherwise;
#   - the code revision was written to code_revision.txt before the first stage.
# The job then ran in the background with stdout and stderr to run.log in the output directory, which is
# what the exec line below does. Free, read-only SEC EDGAR (fair-access identity and rate from the
# module); files only under the output directory, no database.
#
# Usage, at the code revision the receipt records (54b98d77):
#   g2_edgar_acceptance_run.sh <repo-root> <python> <out-dir> [<earlier-out-dir>]
set -u
ROOT=$1
PY=$2
OUT=$3
OLD=${4:-}
mkdir -p "$OUT/raw" || exit 9
if [ -n "$OLD" ]; then
  cp -al "$OLD/raw/submissions" "$OUT/raw/submissions" || exit 9
  cp "$OLD/raw/submissions.manifest.jsonl" "$OUT/raw/submissions.manifest.jsonl" || exit 9
fi
git -C "$ROOT" rev-parse HEAD > "$OUT/code_revision.txt" || exit 9
cd "$ROOT" || exit 9
exec >> "$OUT/run.log" 2>&1
for stage in plan fetch extract verify; do
  echo "$(date -u +%FT%TZ) START $stage"
  "$PY" -B -m ingestion.edgar_acceptance_backfill "$stage" --out "$OUT"
  rc=$?
  echo "$(date -u +%FT%TZ) END $stage rc=$rc"
  [ $rc -ne 0 ] && exit $rc
done
echo "$(date -u +%FT%TZ) ALL DONE"
