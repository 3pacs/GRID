#!/usr/bin/env bash
# Shared read-only checks for the weekly grid-scheduler activation. Sourced by
# scripts/scheduler_weekly_activation_plan.sh (the decision) and
# scripts/scheduler_weekly_activation_apply.sh (the re-validation inside the
# mutation step), so the two cannot disagree about what a check means.
#
# Nothing in this file writes, restarts or elevates. Each check returns 0 when
# it holds; otherwise it returns 1 and leaves one line in SWA_REASON.
#
# The clock is read through `date -u +%s` on PATH, on purpose: the tests put a
# stand-in there to move time between two reads of the same run.

# The callers read these; shellcheck cannot see that from here.
# shellcheck disable=SC2034
SWA_REASON=""
SWA_LIVE_RELEASE=""
SWA_LIVE_SHA=""

swa_now_epoch() { date -u +%s; }

# swa_clock_text <epoch>  ->  "Sun 02:44:10 UTC"
swa_clock_text() {
  local epoch="$1" names=(Sun Mon Tue Wed Thu Fri Sat)
  # 1970-01-01 was a Thursday (index 4 with Sunday = 0).
  printf '%s %02d:%02d:%02d UTC' "${names[$(((epoch / 86400 + 4) % 7))]}" \
    "$(((epoch % 86400) / 3600))" "$(((epoch % 3600) / 60))" "$((epoch % 60))"
}

# swa_window_ok <epoch> <dow 0-6, cron numbering> <open HHMM> <close HHMM>
# The close is exclusive. Arithmetic only, so the answer depends on nothing
# but the epoch it is given.
swa_window_ok() {
  local epoch="$1" dow="$2" open="$3" close="$4" now_dow now_hhmm
  now_dow=$(((epoch / 86400 + 4) % 7))
  # Whole hours times 100: the truncation is the point.
  # shellcheck disable=SC2017
  now_hhmm=$(((epoch % 86400) / 3600 * 100 + (epoch % 3600) / 60))
  if [ "$now_dow" -eq "$((10#$dow))" ] && [ "$now_hhmm" -ge "$((10#$open))" ] &&
     [ "$now_hhmm" -lt "$((10#$close))" ]; then
    return 0
  fi
  SWA_REASON="it is $(swa_clock_text "$epoch"), outside the restart window (weekday ${dow}, ${open}-${close} UTC)"
  return 1
}

# swa_resolve_live <deploy_path>
# Sets SWA_LIVE_RELEASE and SWA_LIVE_SHA. The live link must resolve to a
# direct child of <deploy_path>.releases that is a Git checkout: the same
# shape deploy.yml's restart step requires.
swa_resolve_live() {
  local deploy_path="$1" root
  SWA_LIVE_RELEASE="$(readlink -f -- "$deploy_path" 2>/dev/null || true)"
  SWA_LIVE_SHA=""
  root="$(readlink -f -- "${deploy_path}.releases" 2>/dev/null || true)"
  if [ -z "$SWA_LIVE_RELEASE" ] || [ ! -d "$SWA_LIVE_RELEASE" ]; then
    SWA_REASON="cannot resolve the live release from $deploy_path"
    return 1
  fi
  if [ -z "$root" ] || [ "$(dirname -- "$SWA_LIVE_RELEASE")" != "$root" ]; then
    SWA_REASON="live release $SWA_LIVE_RELEASE is not a direct child of ${deploy_path}.releases"
    return 1
  fi
  SWA_LIVE_SHA="$(git -C "$SWA_LIVE_RELEASE" rev-parse --verify --quiet 'HEAD^{commit}' 2>/dev/null || true)"
  if ! [[ "$SWA_LIVE_SHA" =~ ^[0-9a-f]{40}$ ]]; then
    SWA_REASON="cannot read a Git HEAD in the live release $SWA_LIVE_RELEASE"
    return 1
  fi
  return 0
}

# swa_deploys_idle <count>
# <count> is what scripts/scheduler_weekly_activation_deploy_queue.sh printed:
# the number of deploy runs queued or in progress. Only a plain 0 holds;
# anything that is not an integer means the queue could not be read.
swa_deploys_idle() {
  local count="$1"
  if ! [[ "$count" =~ ^[0-9]+$ ]]; then
    SWA_REASON="the deploy queue could not be read, so a deploy may be queued or running"
    return 1
  fi
  [ "$((10#$count))" -eq 0 ] && return 0
  SWA_REASON="$((10#$count)) deploy run(s) queued or in progress"
  return 1
}

# swa_no_marker <deploy_path>
# <deploy_path>.releases/.activation-in-progress means a deploy did not
# finish; the rollback script refuses on it too.
swa_no_marker() {
  local marker="${1}.releases/.activation-in-progress" label
  [ -e "$marker" ] || return 0
  label="$(head -n 1 -- "$marker" 2>/dev/null | tr -d '\r' || true)"
  # shellcheck disable=SC2034
  SWA_REASON="$marker is present (${label}); a deploy did not finish"
  return 1
}
