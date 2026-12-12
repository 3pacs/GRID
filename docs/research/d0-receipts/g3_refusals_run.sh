#!/bin/bash
# G3 rulings A and B (GRID#1129, operator 2026-12-11, "Yes, all three"): the one sealed run of the pinned refusal and
# identity look-ahead measurement, analysis/d1_universe_refusals.py.
#
# The measurement is reviewed and merged before it runs; this script then runs it once, from a private clone at the
# merged commit, so a deploy cannot change the code under it. It refuses to run unless the clone is clean, at that
# commit, and the module hashes to its pin. The module checks each input against its own sha256 pin. Files only: no
# database, no network. It reads the sealed G3 run's event rows (never its dollar volumes), the security_master
# export and company list (ids, tickers, flags) that run read, the pinned XNYS session calendar in the clone (dates
# only, checked against its pin), and the EDGAR venue evidence. No price file, price, volume, return or outcome.
#
# The operator ruled on 2026-12-11 that the measurement reads the G3 outputs, security_master and EDGAR. It also
# reads the company list and the calendar, so it will not start without the address of the #1129 comment that
# records the operator's answer on those two inputs (the tenth argument), which it keeps with the run.
#
# What is checked here, and what is not (sixth review of #1671): every file the run imports is fixed by the clean
# clone at the merged commit; the module pin is a second check on the one file that measures. The operator's answer
# is checked for its form only. The counts PR quotes the comment, and its reviewer checks that it says what is claimed.
#
# Usage (the copy that runs and its receipt name the private locations; this copy takes them as arguments):
#   g3_refusals_run.sh <run-dir> <release-checkout> <python> <merged-commit> <module-sha256> \
#       <universe.jsonl> <identity.jsonl> <tiingo-meta.json> <venue_evidence.jsonl.gz> <operator-answer-url>
set -u
BASE=$1
SRC=$2
PY=$3
REV=$4
PIN=$5
UNIVERSE=$6
IDENT=$7
META=$8
VENUE=$9
ACK=${10:-}
[[ "$ACK" =~ ^https://github\.com/3pacs/GRID/issues/1129#issuecomment-[0-9]+$ ]] || {
  echo "the operator's answer on the company list and calendar (a #1129 comment address) is required" >&2; exit 9; }
mkdir -p "$BASE" || exit 9
exec >>"$BASE/run.log" 2>&1
echo "$(date -u +%FT%TZ) START rev=$REV pin=$PIN"
if [ ! -d "$BASE/code" ]; then
  git clone -q --no-hardlinks "$SRC" "$BASE/code" || exit 9
fi
git -C "$BASE/code" checkout -q --detach "$REV" || exit 9
[ "$(git -C "$BASE/code" rev-parse HEAD)" = "$REV" ] || { echo "revision mismatch"; exit 9; }
[ -z "$(git -C "$BASE/code" status --porcelain)" ] || { echo "clone not clean"; exit 9; }
GOT=$(sha256sum "$BASE/code/analysis/d1_universe_refusals.py" | cut -d' ' -f1)
[ "$GOT" = "$PIN" ] || { echo "module sha $GOT != pin"; exit 9; }
echo "$REV" >"$BASE/code_revision.txt"
echo "$ACK" >"$BASE/operator_answer.txt"
cd "$BASE/code" || exit 9
"$PY" -B -m analysis.d1_universe_refusals measure \
  --universe "$UNIVERSE" \
  --identifiers "$IDENT" \
  --meta "$META" \
  --venue "$VENUE" \
  --out "$BASE/refusals"
rc=$?
echo "$(date -u +%FT%TZ) END rc=$rc"
exit $rc
