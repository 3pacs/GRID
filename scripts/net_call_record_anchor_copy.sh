#!/usr/bin/env bash
# Copy the net-call record's anchor file to the owner's vault, then check the record against the copy on GitHub.
#
#   usage: net_call_record_anchor_copy.sh [WITNESS_CLONE]
#
# Run by grid-net-call-record-anchor-copy.service. The anchor file holds counts, hashes and times, never a call, and it is the
# only file that leaves the server: the record itself is the owner's private view. A rebuilt or cut record shows only against
# such a copy (docs/paper_log/net-call-record-v1-preregistration.md, "What makes it checkable").
#
# Each run:
#   1. refuses, before writing anything, a clone that is another job's, is not on main, fetches from or pushes to anything but
#      3pacs/obsidian-vault, has a symlink on the way to the folder, or holds any change or file except this one and .gitattributes;
#   2. under the record's own lock, checks the record against its own anchor file, then copies that file into the clone. A record
#      that does not add up is never copied, so a broken file can't become the reference. One that merely stopped is copied;
#   3. lets scripts/e2_witness_sync.sh do the append-only checks, the commit and the push, on this record's folder, log and lock;
#   4. checks the record again, against the copy on GitHub.
#
# Environment overrides (tests): NET_CALL_LOG_DIR, NET_CALL_LOCK, NET_CALL_PYTHON, NET_CALL_OTHER_CLONES, NET_CALL_TEST_ORIGIN (the one
# other address allowed), and the E2_* ones.
# Exit codes: those of e2_witness_sync.sh (2 unsafe clone, 3 changes outside the folder, 4 not a pure append, 5 not pushed);
# 6 the record is not open, or does not add up; 7 copied and matching, but the record has stopped.
set -euo pipefail

CLONE="${1:-/home/grid/dev/obsidian-vault-netcallwitness}"
CODE="$(cd "$(dirname "$0")/.." && pwd)"
LOG_DIR="${NET_CALL_LOG_DIR:-/data/grid/paper_log/net_call_record_v1}"
LOCK="${NET_CALL_LOCK:-/tmp/grid-net-call-record.lock}"
PY="${NET_CALL_PYTHON:-/data/grid_v4/grid_venv-314/bin/python}"
OTHERS="${NET_CALL_OTHER_CLONES:-/home/grid/dev/obsidian-vault-e2witness /home/grid/dev/obsidian-vault-deskwitness /home/grid/dev/obsidian-vault}"
FILE="net_call_record_v1.anchors.jsonl"
FOLDER="05-GRID/Paper-Log/net-call-record"

export E2_WITNESS_FOLDER="$FOLDER" E2_WITNESS_NAME="net-call record" E2_WITNESS_TAG="net-call-witness"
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

# record_state [COPY]: 0 healthy, 1 a session was left out, 2 anything else. `status` prints the newest call, which is private, so
# nothing it says is passed on. A crash of Python also exits 1, so 1 counts only with the list of sessions `status` prints then.
record_state() {
  local out code=0
  out="$(cd "$CODE" && "$PY" -B -m scripts.net_call_record status --log-dir "$LOG_DIR" ${1:+--anchor "$1"} 2>/dev/null)" || code=$?
  if [ "$code" = 0 ]; then return 0; fi
  if [ "$code" = 1 ] && grep -q '"behind": \[$' <<<"$out"; then return 1; fi
  return 2
}

[ -d "$CLONE/.git" ] || fail 2 unsafe "refusing: $CLONE is not a git clone"
CLONE="$(realpath "$CLONE")"
for other in $OTHERS; do
  [ "$CLONE" != "$(realpath -m "$other")" ] || fail 2 unsafe "refusing: $CLONE belongs to another job"
done
[ "$(git -C "$CLONE" symbolic-ref --short -q HEAD || true)" = "main" ] || fail 2 unsafe "refusing: $CLONE is not on main"

# Where git would really fetch from and push to, after pushurl and insteadOf. An address is not printed: it could hold a token.
fetches="$(git -C "$CLONE" remote get-url --all origin 2>/dev/null)" || fail 2 origin "refusing: the clone has no origin"
pushes="$(git -C "$CLONE" remote get-url --push --all origin)"
while IFS= read -r url; do
  case "$url" in
    https://github.com/3pacs/obsidian-vault | https://github.com/3pacs/obsidian-vault.git) ;;
    git@github.com:3pacs/obsidian-vault | git@github.com:3pacs/obsidian-vault.git) ;;
    ssh://git@github.com/3pacs/obsidian-vault | ssh://git@github.com/3pacs/obsidian-vault.git) ;;
    *) [ -n "${NET_CALL_TEST_ORIGIN:-}" ] && [ "$url" = "$NET_CALL_TEST_ORIGIN" ] \
         || fail 2 origin "refusing: the clone fetches from or pushes to something other than 3pacs/obsidian-vault" ;;
  esac
done <<<"$fetches"$'\n'"$pushes"

[ "$(realpath -m "$CLONE/$FOLDER")" = "$CLONE/$FOLDER" ] || fail 2 unsafe "refusing: a symlink on the way to $FOLDER"
if [ -d "$CLONE/$FOLDER" ]; then
  odd="$(find "$CLONE/$FOLDER" -mindepth 1 ! \( -type f \( -name "$FILE" -o -name .gitattributes \) \) -printf '%P ')"
  [ -z "$odd" ] || fail 4 unexpected "refusing: $FOLDER holds something other than the anchor file: ${odd:0:200}"
fi
stray="$(git -C "$CLONE" status --porcelain=v1 -z --no-renames --untracked-files=all | tr '\0' '\n' | cut -c4- \
  | grep -vxF -e "$FOLDER/$FILE" -e "$FOLDER/.gitattributes" || true)"
[ -z "$stray" ] || fail 3 stray "refusing: the clone has other changes: ${stray:0:200}"

# Under the record's own lock, so a run that is appending is never checked or copied half-way.
(
  flock -w 60 8 || fail 5 busy "a run has held $LOCK for a minute; nothing copied"
  [ -s "$LOG_DIR/$FILE" ] || fail 6 no-anchors "no anchor file in $LOG_DIR: the record is not open, or the file is gone"
  state=0; record_state || state=$?
  [ "$state" -lt 2 ] || fail 6 invalid "nothing copied: status refuses the record or can't run. Run it on the server to see why"
  mkdir -p "$CLONE/$FOLDER"
  cp -- "$LOG_DIR/$FILE" "$CLONE/$FOLDER/$FILE"
) 8>"$LOCK"

bash "$CODE/scripts/e2_witness_sync.sh" "$CLONE"

# What counts is the copy on GitHub, not the one in the clone.
copy="$(mktemp)"
trap 'rm -f "$copy"' EXIT
git -C "$CLONE" show "origin/main:$FOLDER/$FILE" > "$copy" 2>/dev/null || fail 5 unpushed "no copy on GitHub"
cmp -s "$copy" "$CLONE/$FOLDER/$FILE" || fail 5 unpushed "the copy on GitHub is behind the record"
state=0; record_state "$copy" || state=$?
[ "$state" -lt 2 ] || fail 6 mismatch "the record does not match its copy on GitHub, or status can't run. Run it on the server to see why"
[ "$state" = 0 ] || fail 7 behind "the copy is pushed and matches, but the record left out a session. Run status on the server"
echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $E2_WITNESS_TAG: the record matches its copy on GitHub"
