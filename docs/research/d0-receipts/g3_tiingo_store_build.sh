#!/bin/bash
# G3 (GRID#1129): how the small-cap store the G3 run read was bound and built (GRID#1210; code at 7c998c7a,
# reviewed in #1294, 2026-11-21). The copy that ran named private locations; this copy takes them as arguments.
# Its bind and build steps, their order and their arguments are the same; it also kept copies of the earlier
# report and ran two count steps, which the G3 run does not read, so they are left out. No Tiingo key is set,
# so nothing is asked of Tiingo here: the price files were fetched before (company list as served 2026-11-19,
# bars from 2009-01-02, vintage 2026-11-19), and `bind-existing` ties them to that pull. `build` seals the
# panel generation the G3 run read (g-55610e7331c3126c) and writes the counts in g3_tiingo_store.result.json
# (universe-report.json).
#
# Usage:
#   g3_tiingo_store_build.sh <store-dir> <code-at-7c998c7a> <python>
set -u
cd "$1" || exit 9
export PYTHONPATH=$2
unset TIINGO_API_KEY TIINGO_KEY
PY="nice -n 10 $3 -B -m analysis.smallcap_universe"
META=raw/tiingo-fundamentals-meta-20261119.json
rm -f rebuild.done
step() { name=$1; shift; echo "$name start $(date -u +%FT%TZ)" >> rebuild.log; "$@" > "$name-20261121.out" 2>&1; rc=$?; echo "$name exit $rc $(date -u +%FT%TZ)" >> rebuild.log; [ $rc -eq 0 ] || { echo "$name failed $(date -u +%FT%TZ)" > rebuild.done; exit 1; }; }
step bind $PY bind-existing --meta $META --data-dir . --start 2009-01-02 --vintage 2026-11-19
step build $PY build --meta $META --data-dir .
echo "ok $(date -u +%FT%TZ)" > rebuild.done
