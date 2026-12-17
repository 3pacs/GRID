#!/usr/bin/env bash
# The read-only first step of the weekly grid-scheduler activation
# (.github/workflows/scheduler-weekly-activation.yml). It decides what the run
# is about: nothing to do, a candidate activation, a refusal, or "busy": the
# deployment state is moving, so nothing is inferred. It reads state only; it
# never restarts or writes anything.
#
# A plan is not permission to restart. Time passes and the host changes
# between this step and the mutation, so
# scripts/scheduler_weekly_activation_apply.sh checks everything again, inside
# the mutation step and before its first write, against what this plan saw.
#
# Background: a merge to main deploys a new release, but grid-scheduler keeps
# running the release it was last activated onto. The owner approved one
# weekly automatic activation on 2026-12-17; any other activation still needs
# deploy.yml's manual dispatch with the acknowledgement.
#
# Usage:
#   scheduler_weekly_activation_plan.sh <deploy_path> <active_state> <main_pid> \
#       <window_dow> <window_open_hhmm> <window_close_hhmm> <deploys_busy> \
#       [now_epoch]
#
#   deploy_path        the live release link (deploy.yml's $DEPLOY_PATH)
#   active_state       `systemctl is-active grid-scheduler`
#   main_pid           `systemctl show -p MainPID --value grid-scheduler`
#   window_dow         UTC weekday a restart may happen on, cron numbering (0 = Sunday)
#   window_open_hhmm   first UTC minute a restart may happen in, e.g. 0200
#   window_close_hhmm  first UTC minute it may no longer happen in, e.g. 0245
#   deploys_busy       how many deploy runs are queued or in progress, as
#                      scripts/scheduler_weekly_activation_deploy_queue.sh
#                      printed it; anything but an integer means "unknown"
#   now_epoch          the clock to judge the window by (default: now)
#
# It prints key=value lines on stdout (the workflow appends them to
# $GITHUB_OUTPUT):
#   action=noop        the scheduler already runs the live release
#   action=activate    it runs an older release and every check below passed
#   action=refuse      a check refused; reason= says which
#   action=busy        the deployment state is moving; reason= says how. No
#                      proof either way: not "current", not "behind"
#   live_release=      the resolved live release directory
#   live_sha=          that directory's Git HEAD
#   scheduler_release= the running scheduler's resolved working directory
#   scheduler_pid=     the PID this plan looked at
#
# Checks, in order:
#   1. Busy: a deploy run is queued or in progress (or the queue could not be
#      read), or <deploy_path>.releases/.activation-in-progress is present.
#      A deploy is about to move, or is moving, the live link: whatever this
#      run read would describe a state that is already going away.
#   2. The live link resolves to a direct child of <deploy_path>.releases that
#      is a Git checkout.
#   3. grid-scheduler is active. A stopped scheduler is an operator hold, not
#      something an unattended run may start.
#   4. No-op: the running process's working directory, resolved, equals the
#      resolved live release (the comparison deploy_verify_release_tree.sh
#      makes after a restart). Checks 5 and 6 do not apply to a no-op.
#   5. Forward only: the scheduler's current commit is an ancestor of the live
#      commit. Moving a writer back to an older release is a separate
#      decision (docs/runtime-preservation-bootstrap.md).
#   6. The clock is inside the restart window.
#   7. Busy, again: the live link and its commit are read a second time, and
#      the marker with them. If anything differs from the first read, a
#      deploy moved it while this script ran. This applies to a no-op too.
#
# Exit status:
#   0  action=noop, action=activate or action=busy
#   1  action=refuse -- see reason= and the ::error:: line on stderr
#   2  usage error
set -euo pipefail

if [ "$#" -lt 7 ] || [ "$#" -gt 8 ]; then
  echo "usage: $0 <deploy_path> <active_state> <main_pid> <window_dow> <window_open_hhmm> <window_close_hhmm> <deploys_busy> [now_epoch]" >&2
  exit 2
fi

# shellcheck source=scripts/scheduler_weekly_activation_checks.sh
. "$(dirname -- "${BASH_SOURCE[0]}")/scheduler_weekly_activation_checks.sh"

DEPLOY_PATH="$1"
ACTIVE_STATE="$2"
MAIN_PID="$3"
WINDOW_DOW="$4"
WINDOW_OPEN="$5"
WINDOW_CLOSE="$6"
DEPLOYS_BUSY="$7"
NOW_EPOCH="${8:-$(swa_now_epoch)}"

[[ "$WINDOW_DOW" =~ ^[0-6]$ ]] && [[ "$WINDOW_OPEN" =~ ^[0-9]{4}$ ]] &&
  [[ "$WINDOW_CLOSE" =~ ^[0-9]{4}$ ]] && [[ "$NOW_EPOCH" =~ ^[0-9]+$ ]] || {
  echo "window must be <dow 0-6> <HHMM> <HHMM> and now_epoch an integer" >&2
  exit 2
}

scheduler_release=""

emit() {
  printf 'action=%s\nlive_release=%s\nlive_sha=%s\nscheduler_release=%s\nscheduler_pid=%s\n' \
    "$1" "$SWA_LIVE_RELEASE" "$SWA_LIVE_SHA" "$scheduler_release" "$MAIN_PID"
}

refuse() {
  local reason
  reason="$(printf '%s' "$*" | tr '\n\r' '  ')"
  echo "::error::weekly scheduler activation refused: $reason" >&2
  emit refuse
  printf 'reason=%s\n' "$reason"
  exit 1
}

busy() {
  local reason
  reason="$(printf '%s' "$*" | tr '\n\r' '  ')"
  echo "busy / no proof: $reason" >&2
  emit busy
  printf 'reason=%s\n' "$reason"
  exit 0
}

# 1. Is the deployment state moving?
swa_deploys_idle "$DEPLOYS_BUSY" || busy "$SWA_REASON"
swa_no_marker "$DEPLOY_PATH" || busy "$SWA_REASON"

# 2. The live release.
swa_resolve_live "$DEPLOY_PATH" || refuse "$SWA_REASON"
live_release="$SWA_LIVE_RELEASE"
live_sha="$SWA_LIVE_SHA"

# 7, as a function: called before every answer that describes the live release.
still_the_same_live() {
  swa_no_marker "$DEPLOY_PATH" || busy "$SWA_REASON"
  swa_resolve_live "$DEPLOY_PATH" || busy "the live release could not be read a second time: $SWA_REASON"
  if [ "$SWA_LIVE_RELEASE" != "$live_release" ] || [ "$SWA_LIVE_SHA" != "$live_sha" ]; then
    busy "the live release changed while this run read it (first $live_release at $live_sha, then $SWA_LIVE_RELEASE at $SWA_LIVE_SHA)"
  fi
}

# 3. Only a running scheduler is moved.
[ "$ACTIVE_STATE" = "active" ] ||
  refuse "grid-scheduler is not active (state=${ACTIVE_STATE:-unknown}); a stopped scheduler is never started by this run"
[[ "$MAIN_PID" =~ ^[1-9][0-9]*$ ]] || refuse "grid-scheduler has no running MainPID (got '${MAIN_PID}')"

cwd="$(sudo -n readlink "/proc/${MAIN_PID}/cwd" 2>/dev/null || readlink "/proc/${MAIN_PID}/cwd" 2>/dev/null || true)"
[ -n "$cwd" ] || refuse "could not read the working directory of grid-scheduler pid $MAIN_PID"
scheduler_release="$(readlink -f -- "$cwd")"

# 4. Already on the live release: nothing to do.
if [ "$scheduler_release" = "$live_release" ]; then
  still_the_same_live
  echo "grid-scheduler (pid $MAIN_PID) already runs the live release $live_release (commit $live_sha)" >&2
  emit noop
  exit 0
fi

# 5. Forward only.
scheduler_sha="$(git -C "$scheduler_release" rev-parse --verify --quiet 'HEAD^{commit}' 2>/dev/null || true)"
[[ "$scheduler_sha" =~ ^[0-9a-f]{40}$ ]] ||
  refuse "cannot read a Git HEAD in the scheduler's current directory $scheduler_release"
git -C "$live_release" merge-base --is-ancestor "$scheduler_sha" "$live_sha" 2>/dev/null ||
  refuse "the scheduler's commit $scheduler_sha is not an ancestor of the live commit $live_sha; this run only moves the scheduler forward"

# 6. The restart window.
swa_window_ok "$NOW_EPOCH" "$WINDOW_DOW" "$WINDOW_OPEN" "$WINDOW_CLOSE" ||
  refuse "$SWA_REASON; a run that reaches its decision outside the window does not restart"

still_the_same_live
echo "grid-scheduler (pid $MAIN_PID) runs $scheduler_release (commit $scheduler_sha); the live release is $live_release (commit $live_sha)" >&2
emit activate
