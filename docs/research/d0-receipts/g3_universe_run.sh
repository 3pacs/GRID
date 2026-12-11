#!/bin/bash
# G3 (GRID#1129): the one sealed run of the pinned universe builder, analysis/d1_universe.py (merged in #1620).
#
# The copy that ran is run.sh in the run directory (its sha256 is in the receipt). It named private locations,
# so this copy takes them as arguments; the checks, the command and the log lines are the same. It runs the
# builder from a private clone at the merged commit, so a deploy cannot change the code under it, and refuses
# to run unless the clone is clean, at that commit, and the module hashes to its pin. Files only: no database,
# no network. The builder writes, per event, membership, the 60-session median dollar volume and the reason for
# any exclusion; never a close, a volume, a return or an outcome (owner decision 2026-12-11 on #1129).
#
# Usage:
#   g3_universe_run.sh <run-dir> <release-checkout> <python> <acceptance_8k.jsonl> <identity.jsonl> \
#       <tiingo-meta.json> <smallcap-store>
set -u
BASE=$1
SRC=$2
PY=$3
EVENTS=$4
IDENT=$5
META=$6
STORE=$7
REV=7305013cb2dbc69bd09210e280d823c3ab7098e3
PIN=4ef3ac453b4f70ec42978697d058236a899c5d7b2ec7015c7ee8ba1951b6b8e5
exec >>"$BASE/run.log" 2>&1
echo "$(date -u +%FT%TZ) START"
if [ ! -d "$BASE/code" ]; then
  git clone -q --no-hardlinks "$SRC" "$BASE/code" || exit 9
fi
git -C "$BASE/code" checkout -q --detach "$REV" || exit 9
[ "$(git -C "$BASE/code" rev-parse HEAD)" = "$REV" ] || { echo "revision mismatch"; exit 9; }
[ -z "$(git -C "$BASE/code" status --porcelain)" ] || { echo "clone not clean"; exit 9; }
GOT=$(sha256sum "$BASE/code/analysis/d1_universe.py" | cut -d' ' -f1)
[ "$GOT" = "$PIN" ] || { echo "module sha $GOT != pin"; exit 9; }
echo "$REV" >"$BASE/code_revision.txt"
cd "$BASE/code" || exit 9
"$PY" -B -m analysis.d1_universe build \
  --events "$EVENTS" \
  --identifiers "$IDENT" \
  --meta "$META" \
  --data-dir "$STORE" \
  --out "$BASE/universe"
rc=$?
echo "$(date -u +%FT%TZ) END rc=$rc"
exit $rc
