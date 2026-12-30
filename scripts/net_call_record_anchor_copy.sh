#!/usr/bin/env bash
# Copy the net-call record's anchor file to the owner's vault, then check the record against the copy on GitHub.
#
#   usage: net_call_record_anchor_copy.sh [WITNESS_CLONE]
#
# Run by grid-net-call-record-anchor-copy.service. The anchor file holds counts, hashes and times, never a call, and it is the
# only file that leaves the server: the record itself is the owner's private view. A rebuilt or cut record shows only against
# such a copy (docs/paper_log/net-call-record-v1-preregistration.md, "What makes it checkable").
#
# Commit, append-only checks and push are scripts/e2_witness_sync.sh, pointed at this record's folder, log and lock.
# WITNESS_CLONE is a clone of 3pacs/obsidian-vault that only this job writes, never another job's clone.
#
# Environment overrides (tests): NET_CALL_LOG_DIR, NET_CALL_LOCK, NET_CALL_PYTHON, NET_CALL_OTHER_CLONES, and the E2_* ones.
# Exit codes: those of e2_witness_sync.sh (2 unsafe clone, 3 changes outside the folder, 4 not a pure append, 5 not pushed);
# 6 the record is not open or its anchor file is missing; 7 the record does not match the copy, or has stopped.
set -euo pipefail

CLONE="${1:-/home/grid/dev/obsidian-vault-netcallwitness}"
CODE="$(cd "$(dirname "$0")/.." && pwd)"
LOG_DIR="${NET_CALL_LOG_DIR:-/data/grid/paper_log/net_call_record_v1}"
LOCK="${NET_CALL_LOCK:-/tmp/grid-net-call-record.lock}"
PY="${NET_CALL_PYTHON:-/data/grid_v4/grid_venv-314/bin/python}"
OTHERS="${NET_CALL_OTHER_CLONES:-/home/grid/dev/obsidian-vault-e2witness /home/grid/dev/obsidian-vault-deskwitness /home/grid/dev/obsidian-vault}"
FILE="net_call_record_v1.anchors.jsonl"

export E2_WITNESS_FOLDER="05-GRID/Paper-Log/net-call-record" E2_WITNESS_NAME="net-call record" E2_WITNESS_TAG="net-call-witness"
export E2_BOARD_DIR="$LOG_DIR" E2_SCOREBOARD_LOCK="$LOCK"

fail() {  # fail CODE SLUG TEXT
  echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $E2_WITNESS_TAG: $3"
  if command -v agent-report >/dev/null 2>&1; then
    local body; body="$(mktemp)"
    printf 'Net-call record on %s: %s\n' "$(hostname -s)" "$3" > "$body"
    agent-report "$E2_WITNESS_TAG" "$E2_WITNESS_TAG-$2" "$body" >/dev/null 2>&1 || true
    rm -f "$body"
  fi
  exit "$1"
}

[ -d "$CLONE/.git" ] || fail 2 unsafe "refusing: $CLONE is not a git clone"
for other in $OTHERS; do
  [ "$(realpath "$CLONE")" != "$(realpath -m "$other")" ] || fail 2 unsafe "refusing: $CLONE belongs to another job"
done
[ -s "$LOG_DIR/$FILE" ] || fail 6 no-anchors "no anchor file in $LOG_DIR: the record is not open, or the file is gone"

# Under the record's own lock, so a run that is appending is never copied half-way.
(
  flock -w 60 8 || fail 5 busy "a run has held $LOCK for a minute; nothing copied"
  mkdir -p "$CLONE/$E2_WITNESS_FOLDER"
  cp -- "$LOG_DIR/$FILE" "$CLONE/$E2_WITNESS_FOLDER/$FILE"
) 8>"$LOCK"

bash "$CODE/scripts/e2_witness_sync.sh" "$CLONE"

# What counts is the copy on GitHub, not the one in the clone. Its content must be all that the record held a moment ago.
copy="$(mktemp)"
trap 'rm -f "$copy"' EXIT
git -C "$CLONE" show "origin/main:$E2_WITNESS_FOLDER/$FILE" > "$copy" 2>/dev/null || fail 5 unpushed "no copy on GitHub"
cmp -s "$copy" "$CLONE/$E2_WITNESS_FOLDER/$FILE" || fail 5 unpushed "the copy on GitHub is behind the record"

# `status` prints the newest call, which is private: keep only its exit code.
(cd "$CODE" && "$PY" -B -m scripts.net_call_record status --log-dir "$LOG_DIR" --anchor "$copy" >/dev/null 2>&1) \
  || fail 7 status "the copy is pushed, but status fails: the record does not match it, or a session was left out. Run status on the server"
echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $E2_WITNESS_TAG: the record matches its copy on GitHub"
