#!/usr/bin/env bash
# Manual, atomic rollback of <live_path> to the release that was live
# immediately before the most recent successful deploy_release_swap.sh run.
#
# Why a separate script, not something deploy_release_swap.sh does itself:
# a restart or health-check failure AFTER a successful swap can have many
# different causes, some of which rolling back this same-generation release
# wouldn't fix at all (a bad systemd unit file, an unrelated host problem) --
# deciding to roll back is an operator call. This script exists so that once
# that call is made, executing it is fast and safe: it reuses the exact same
# atomic ln+mv swap deploy_release_swap.sh uses (a reader of <live_path>
# never observes a missing or half-updated directory).
#
# PREREQUISITE, enforced, not just documented: schema compatibility.
# --schema-compatible is an OPERATOR ACKNOWLEDGMENT that requires actual
# evidence gathered by a human -- it is NOT an automated compatibility
# check, and this script performs no such check itself (a symlink swap has
# no way to inspect schema compatibility). This script only repoints a
# symlink -- it CANNOT undo a committed database migration. If the deploy
# you're rolling back away from ran a migration that already committed, and
# that migration is not backward-compatible with the OLDER code, rolling
# back the files can break things exactly as badly as the failure you're
# trying to escape -- reverting files does not reverse a committed
# migration. Passing --schema-compatible is your claim that you checked
# this; the script trusts the flag, it does not verify the claim.
#
# Concurrency, and what it does NOT cover: this script takes the same
# per-<live_path> lock deploy_release_swap.sh does, so it can never run
# WHILE that script's own build+swap is in progress -- and every
# time-sensitive check below (does a rollback target still exist, is an
# activation still in progress) is performed AFTER acquiring that lock, not
# before, so nothing can change out from under the decision in the gap
# between checking and acting (an unlocked check could otherwise see a
# stale answer if a concurrent swap wrote a new marker or pruned the exact
# directory being rolled back to, in between).
#
# But the lock is released the moment deploy_release_swap.sh exits --
# deploy.yml's subsequent restart and health-verification steps for that
# release run AFTER the swap script has already exited, as separate steps
# holding no lock at all. To avoid racing THAT window -- rolling back while
# grid-api/grid-hermes are still being restarted or health-checked against
# the release this script is about to swap away from -- this script also
# checks <live_path>.releases/.activation-in-progress, written by
# deploy_release_swap.sh on every successful swap and cleared by
# deploy.yml's own last step (scripts/deploy_clear_activation_marker.sh,
# `if: always()`) once THAT deploy's activation is done.
#
# If that marker is present, this script REFUSES, period -- there is no
# staleness-based auto-proceed. Its age is reported for context, but age
# alone never decides anything: a marker being old is not proof the job
# actually crashed, only a guess. The only way past this refusal is
# --override-stuck-activation: a deliberate, SEPARATE acknowledgment from
# an operator who has positively confirmed (e.g. checked the Actions tab)
# that no deploy is actually running -- never inferred from elapsed time.
#
# Usage: deploy_release_rollback.sh <live_path> --schema-compatible [--override-stuck-activation]
#                                   [--switch <from_sha> <to_sha> <state> <services>]
#
# This script only repoints <live_path>. It restarts nothing, so every running
# service keeps the code it started with. To step GRID back and have the
# services follow, dispatch deploy.yml with rollback_to=<commit>: it checks the
# database first, calls this script with --switch, restarts the services and
# checks what each one runs.
#
# --switch names the release that must be live now and the one to go to, so a
# deploy that lands in between makes it refuse instead of moving to another
# release. Allowed targets: the recorded previous release, or the release the
# last --switch left (going forward again without a rebuild). When <to_sha> is
# already live because of the last --switch, only the marker below is renewed,
# so a run whose restarts failed can be repeated. It records the move in
# <live_path>.releases/.last-switch and writes .activation-in-progress for
# <to_sha>; the caller clears that marker, as after a deploy. <state> is the
# hash of .activation-in-progress, .previous-release, .last-switch and
# .last-switch-services as they were checked (deploy_state in
# scripts/release_switch.py). It is compared under the lock, so
# --override-stuck-activation covers that marker and no newer one. <services> is
# the list of services that have to move. It is stored as .last-switch-services
# under the same lock, once every check has passed.
#
# Reads <live_path>.releases/.previous-release (written by
# deploy_release_swap.sh after every successful swap) and repoints
# <live_path> at it. Exits non-zero, touching nothing, if that file is
# missing or no longer points at a directory that still exists (e.g.
# already pruned) -- there is no fallback guess.
#
# Exit status:
#   0  <live_path> now points at the recorded previous release (or already did)
#   1  nothing to roll back to (see the message on stderr for which case)
#   2  usage error
#   3  could not acquire the per-<live_path> lock -- a deploy build/swap is in progress
#   5  refused: --schema-compatible was not passed
#   6  refused: <live_path>.releases/.activation-in-progress is present and
#      --override-stuck-activation was not passed
#   7  refused: --switch does not fit what is live, recorded or on disk

set -euo pipefail

if [ "$#" -lt 1 ]; then
  echo "usage: $0 <live_path> --schema-compatible [--override-stuck-activation] [--switch <from_sha> <to_sha> <state> <services>]" >&2
  exit 2
fi

LIVE_PATH="$1"
shift

SCHEMA_ACK="false"
OVERRIDE_STUCK="false"
SWITCH_FROM=""
SWITCH_TO=""
SWITCH_STATE=""
SWITCH_SERVICES=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --schema-compatible) SCHEMA_ACK="true" ;;
    --override-stuck-activation) OVERRIDE_STUCK="true" ;;
    --switch)
      if [[ ! "${2:-}" =~ ^[0-9a-f]{40}$ ]] || [[ ! "${3:-}" =~ ^[0-9a-f]{40}$ ]] || [ "$2" = "$3" ]; then
        echo "--switch needs two different 40-character commits: <from_sha> <to_sha> <state> <services>" >&2
        exit 2
      fi
      if [[ ! "${4:-}" =~ ^[0-9a-f]{64}$ ]]; then
        echo "--switch needs the hash of the deploy records that were checked: <from_sha> <to_sha> <state> <services>" >&2
        exit 2
      fi
      SWITCH_FROM="$2"
      SWITCH_TO="$3"
      SWITCH_STATE="$4"
      SWITCH_SERVICES="${5:-}"
      if [ ! -f "$SWITCH_SERVICES" ]; then
        echo "--switch needs the file that lists the services to move: <from_sha> <to_sha> <state> <services>" >&2
        exit 2
      fi
      shift 4
      ;;
    *)
      echo "usage: $0 <live_path> --schema-compatible [--override-stuck-activation] [--switch <from_sha> <to_sha> <state> <services>]" >&2
      echo "unrecognized argument: $1" >&2
      exit 2
      ;;
  esac
  shift
done

if [ "$SCHEMA_ACK" != "true" ]; then
  cat >&2 << 'MSG'
refusing: --schema-compatible was not passed.

This flag is an OPERATOR ACKNOWLEDGMENT requiring actual evidence -- it is
NOT an automated compatibility check, and this script performs no such
check itself (there is no way to verify schema compatibility from a
symlink swap alone). This script only repoints a symlink; it CANNOT undo a
committed database migration. If the deploy you are rolling back away from
ran a migration that already committed, and that migration is not
backward-compatible with the OLDER code, rolling back the files can break
things exactly as badly as the failure you are trying to escape from --
reverting files does not reverse a committed migration.

Before passing --schema-compatible, gather actual evidence, e.g.:
  - check whether the deploy you're rolling back from ran any migration at all
  - if it did, check that migration's compatibility with the OLDER release's
    code (e.g. `alembic current` against what the older release expects)
  - when in doubt, ask before assuming a plain code rollback is safe

Passing this flag is your claim that you did this, not a system-verified
fact -- this script trusts it, it does not check it.

usage: deploy_release_rollback.sh <live_path> --schema-compatible [--override-stuck-activation]
MSG
  exit 5
fi

RELEASES_DIR="${LIVE_PATH}.releases"
MARKER="${RELEASES_DIR}/.previous-release"
INPROGRESS_MARKER="${RELEASES_DIR}/.activation-in-progress"
LOCK_FILE="${RELEASES_DIR}/.lock"
LOCK_WAIT_SECS="${DEPLOY_LOCK_WAIT_SECS:-600}"

mkdir -p "$RELEASES_DIR"
exec {lock_fd}>"$LOCK_FILE"
if ! flock -w "$LOCK_WAIT_SECS" "$lock_fd"; then
  echo "could not acquire deploy lock on $LOCK_FILE within ${LOCK_WAIT_SECS}s -- a deploy build/swap is in progress against $LIVE_PATH; wait for it to finish rather than rolling back mid-flight" >&2
  exit 3
fi

# Everything below is checked while HOLDING the lock, not before -- see
# header for why (closes the gap between an unlocked check and the action
# it justified).

LAST_SWITCH="${RELEASES_DIR}/.last-switch"
if [ -n "$SWITCH_TO" ]; then
  state_now="$(
    for name in .activation-in-progress .previous-release .last-switch .last-switch-services; do
      if [ -e "${RELEASES_DIR}/${name}" ]; then
        echo "$name $(sha256sum < "${RELEASES_DIR}/${name}" | cut -d' ' -f1)"
      else
        echo "$name absent"
      fi
    done | sha256sum | cut -d' ' -f1
  )"
  if [ "$state_now" != "$SWITCH_STATE" ]; then
    echo "refusing to switch: a deploy record in $RELEASES_DIR changed since it was checked" >&2
    exit 7
  fi
  live_now="$(readlink -f "$LIVE_PATH" 2>/dev/null || true)"
  recorded="$(cat "$MARKER" 2>/dev/null || true)"
  switched="$(cat "$LAST_SWITCH" 2>/dev/null || true)"
  target="${RELEASES_DIR}/${SWITCH_TO}"
  if [ "$live_now" = "$target" ] && [ "$switched" = "from=${SWITCH_FROM} to=${SWITCH_TO}" ]; then
    :  # repeating a switch that was made
  elif [ "$live_now" = "${RELEASES_DIR}/${SWITCH_FROM}" ] &&
       { [ "$recorded" = "$target" ] || [ "$switched" = "from=${SWITCH_TO} to=${SWITCH_FROM}" ] ||
         [ "$switched" = "from=${SWITCH_FROM} to=${SWITCH_TO}" ]; }; then
    :  # back to the previous release, forward again after a switch, or one that died before the move
  else
    echo "refusing to switch ${SWITCH_FROM} -> ${SWITCH_TO}: live is ${live_now##*/}, the recorded previous release is ${recorded##*/}, the last switch is '${switched:-none}'" >&2
    exit 7
  fi
  if [ ! -d "$target" ] || [ -L "$target" ] ||
     [ "$(git -C "$target" rev-parse HEAD 2>/dev/null || true)" != "$SWITCH_TO" ] ||
     [ -n "$(git --no-optional-locks -C "$target" -c core.fsmonitor=false status --porcelain --untracked-files=no 2>/dev/null || echo STATUS_FAILED)" ]; then
    echo "refusing to switch: ${SWITCH_TO} is not on disk as that exact commit with unedited tracked files" >&2
    exit 7
  fi
elif [ ! -f "$MARKER" ]; then
  echo "no $MARKER -- nothing recorded to roll back to (has a successful deploy_release_swap.sh run ever completed against $LIVE_PATH?)" >&2
  exit 1
fi

[ -n "$SWITCH_TO" ] || target="$(cat "$MARKER")"
if [ ! -d "$target" ]; then
  echo "recorded previous release '$target' no longer exists (already pruned?) -- refusing to roll back to it" >&2
  exit 1
fi

if [ -f "$INPROGRESS_MARKER" ]; then
  marker_epoch="$(stat -c %Y "$INPROGRESS_MARKER" 2>/dev/null || echo 0)"
  now_epoch="$(date +%s)"
  age=$(( now_epoch - marker_epoch ))
  marker_contents="$(cat "$INPROGRESS_MARKER" 2>/dev/null || true)"
  if [ "$OVERRIDE_STUCK" != "true" ]; then
    cat >&2 << MSG
refusing: $INPROGRESS_MARKER is present (${age}s old: ${marker_contents}).

This means deploy.yml's restart/health-verification steps for that release
may not have finished -- its own cleanup step, which removes this marker
once THAT deploy is done, is the only thing that clears it under normal
operation. Rolling back now could race that still-in-flight activation.

Age alone is never a reason to proceed -- an old marker is not proof the
job crashed, only a guess. If you have POSITIVELY CONFIRMED no deploy is
actually running against $LIVE_PATH right now (checked the Actions tab; or
the job crashed outright and its cleanup step never ran), you may override
this refusal with --override-stuck-activation. That is a deliberate,
separate acknowledgment, not something this script infers for you.
MSG
    exit 6
  fi
  echo "proceeding past $INPROGRESS_MARKER (${age}s old) -- --override-stuck-activation was passed" >&2
fi

current_target=""
if [ -L "$LIVE_PATH" ]; then
  current_target="$(readlink -f "$LIVE_PATH")"
fi

if [ -n "$SWITCH_TO" ]; then
  # Both before the move: a switch that dies halfway must be recorded and must
  # keep the next one out until someone has looked.
  services_tmp="${RELEASES_DIR}/.last-switch-services.tmp-$$"
  cp "$SWITCH_SERVICES" "$services_tmp"
  mv -T "$services_tmp" "${RELEASES_DIR}/.last-switch-services"
  printf 'from=%s to=%s\n' "$SWITCH_FROM" "$SWITCH_TO" > "$LAST_SWITCH"
  echo "label=$SWITCH_TO swapped_at=$(date -u +%Y-%m-%dT%H:%M:%SZ) rollback_from=$SWITCH_FROM" > "$INPROGRESS_MARKER"
fi

if [ "$current_target" = "$target" ]; then
  echo "$LIVE_PATH already points at $target -- nothing to do" >&2
  exit 0
fi

TMP_LINK="${LIVE_PATH}.rollback-$$"
ln -sfn "$target" "$TMP_LINK"
mv -T "$TMP_LINK" "$LIVE_PATH"
echo "rolled back: $LIVE_PATH -> $target (was $current_target)" >&2
if [ -z "$SWITCH_TO" ]; then
  echo "no service was restarted: each keeps running the release it started in until it is restarted" >&2
fi
