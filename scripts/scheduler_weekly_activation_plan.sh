#!/usr/bin/env bash
# Decides what one run of the weekly automatic grid-scheduler activation
# (.github/workflows/scheduler-weekly-activation.yml) does: nothing, an
# activation, or a refusal. It reads state only; it never restarts or writes
# anything. The restart itself, the acknowledgement gate
# (scripts/scheduler_activation_gate.sh) and the post-restart checks stay in
# the workflow, as the same steps deploy.yml's manual activation runs.
#
# Background: a merge to main deploys a new release, but grid-scheduler keeps
# running the release it was last activated onto. The weekly run moves it to
# the live release (approved by the owner on 2026-12-17). Any other activation
# still needs deploy.yml's manual dispatch with the acknowledgement.
#
# Usage:
#   scheduler_weekly_activation_plan.sh <deploy_path> <active_state> <main_pid> \
#       <window_dow> <window_open_hhmm> <window_close_hhmm> [now_epoch]
#
#   deploy_path        the live release link (deploy.yml's $DEPLOY_PATH)
#   active_state       `systemctl is-active grid-scheduler`
#   main_pid           `systemctl show -p MainPID --value grid-scheduler`
#   window_dow         UTC weekday a restart may happen on, cron numbering (0 = Sunday)
#   window_open_hhmm   first UTC minute a restart may happen in, e.g. 0200
#   window_close_hhmm  first UTC minute it may no longer happen in, e.g. 0245
#   now_epoch          the clock to judge the window by (default: now)
#
# On exit 0 it prints key=value lines on stdout (the workflow appends them to
# $GITHUB_OUTPUT):
#   action=noop        the scheduler already runs the live release
#   action=activate    it runs an older release and every check below passed
#   live_release=      the resolved live release directory
#   live_sha=          that directory's Git HEAD
#   scheduler_release= the running scheduler's resolved working directory
#
# Checks, in order. Each refusal exits 1 before any action is printed:
#   1. The live link resolves to a direct child of <deploy_path>.releases that
#      is a Git checkout (the same shape deploy.yml's restart step requires).
#   2. grid-scheduler is active. A stopped scheduler is an operator hold, not
#      something an unattended run may start.
#   3. No-op: the running process's working directory, resolved, equals the
#      resolved live release (the comparison deploy_verify_release_tree.sh
#      makes after a restart). Nothing below applies to a no-op.
#   4. No <deploy_path>.releases/.activation-in-progress marker. A marker here
#      means a deploy did not finish; the rollback script refuses on it too.
#   5. Forward only: the scheduler's current commit is an ancestor of the live
#      commit. Moving a writer back to an older release is a separate
#      decision (docs/runtime-preservation-bootstrap.md).
#   6. The clock is inside the restart window. GitHub can start a scheduled
#      run late, and a restart cuts whatever the scheduler is running; a late
#      run must not restart outside the approved slot.
#
# Exit status:
#   0  action printed (noop or activate)
#   1  refused -- see the ::error:: line on stderr
#   2  usage error
set -euo pipefail

if [ "$#" -lt 6 ] || [ "$#" -gt 7 ]; then
  echo "usage: $0 <deploy_path> <active_state> <main_pid> <window_dow> <window_open_hhmm> <window_close_hhmm> [now_epoch]" >&2
  exit 2
fi

DEPLOY_PATH="$1"
ACTIVE_STATE="$2"
MAIN_PID="$3"
WINDOW_DOW="$4"
WINDOW_OPEN="$5"
WINDOW_CLOSE="$6"
NOW_EPOCH="${7:-$(date -u +%s)}"

refuse() { echo "::error::weekly scheduler activation refused: $*" >&2; exit 1; }

[[ "$WINDOW_DOW" =~ ^[0-6]$ ]] && [[ "$WINDOW_OPEN" =~ ^[0-9]{4}$ ]] &&
  [[ "$WINDOW_CLOSE" =~ ^[0-9]{4}$ ]] && [[ "$NOW_EPOCH" =~ ^[0-9]+$ ]] || {
  echo "window must be <dow 0-6> <HHMM> <HHMM> and now_epoch an integer" >&2
  exit 2
}

# 1. The live release.
live_release="$(readlink -f -- "$DEPLOY_PATH" 2>/dev/null || true)"
releases_root="$(readlink -f -- "${DEPLOY_PATH}.releases" 2>/dev/null || true)"
[ -n "$live_release" ] && [ -d "$live_release" ] || refuse "cannot resolve the live release from $DEPLOY_PATH"
[ -n "$releases_root" ] && [ "$(dirname -- "$live_release")" = "$releases_root" ] ||
  refuse "live release $live_release is not a direct child of ${DEPLOY_PATH}.releases"
live_sha="$(git -C "$live_release" rev-parse --verify --quiet 'HEAD^{commit}' 2>/dev/null || true)"
[[ "$live_sha" =~ ^[0-9a-f]{40}$ ]] || refuse "cannot read a Git HEAD in the live release $live_release"

# 2. Only a running scheduler is moved.
[ "$ACTIVE_STATE" = "active" ] ||
  refuse "grid-scheduler is not active (state=${ACTIVE_STATE:-unknown}); a stopped scheduler is never started by this run"
[[ "$MAIN_PID" =~ ^[1-9][0-9]*$ ]] || refuse "grid-scheduler has no running MainPID (got '${MAIN_PID}')"

cwd="$(sudo -n readlink "/proc/${MAIN_PID}/cwd" 2>/dev/null || readlink "/proc/${MAIN_PID}/cwd" 2>/dev/null || true)"
[ -n "$cwd" ] || refuse "could not read the working directory of grid-scheduler pid $MAIN_PID"
scheduler_release="$(readlink -f -- "$cwd")"

emit() {
  printf 'action=%s\nlive_release=%s\nlive_sha=%s\nscheduler_release=%s\n' \
    "$1" "$live_release" "$live_sha" "$scheduler_release"
}

# 3. Already on the live release: nothing to do.
if [ "$scheduler_release" = "$live_release" ]; then
  echo "grid-scheduler (pid $MAIN_PID) already runs the live release $live_release (commit $live_sha)" >&2
  emit noop
  exit 0
fi

# 4. An unfinished deploy.
marker="${DEPLOY_PATH}.releases/.activation-in-progress"
[ ! -e "$marker" ] ||
  refuse "$marker is present ($(cat -- "$marker" 2>/dev/null || true)); a deploy did not finish, so nothing is restarted"

# 5. Forward only.
scheduler_sha="$(git -C "$scheduler_release" rev-parse --verify --quiet 'HEAD^{commit}' 2>/dev/null || true)"
[[ "$scheduler_sha" =~ ^[0-9a-f]{40}$ ]] ||
  refuse "cannot read a Git HEAD in the scheduler's current directory $scheduler_release"
git -C "$live_release" merge-base --is-ancestor "$scheduler_sha" "$live_sha" 2>/dev/null ||
  refuse "the scheduler's commit $scheduler_sha is not an ancestor of the live commit $live_sha; this run only moves the scheduler forward"

# 6. The restart window.
now_dow="$(date -u -d "@${NOW_EPOCH}" +%w)"
now_hhmm="$(date -u -d "@${NOW_EPOCH}" +%H%M)"
if [ "$now_dow" != "$WINDOW_DOW" ] || [ "$((10#$now_hhmm))" -lt "$((10#$WINDOW_OPEN))" ] ||
   [ "$((10#$now_hhmm))" -ge "$((10#$WINDOW_CLOSE))" ]; then
  refuse "it is $(date -u -d "@${NOW_EPOCH}" '+%a %H:%M') UTC, outside the restart window (weekday ${WINDOW_DOW}, ${WINDOW_OPEN}-${WINDOW_CLOSE} UTC); a run that reaches its decision outside the window does not restart"
fi

echo "grid-scheduler (pid $MAIN_PID) runs $scheduler_release (commit $scheduler_sha); the live release is $live_release (commit $live_sha)" >&2
emit activate
