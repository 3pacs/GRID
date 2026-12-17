#!/usr/bin/env bash
# The mutation step of the weekly grid-scheduler activation
# (.github/workflows/scheduler-weekly-activation.yml), and its proof-only twin.
#
# The plan (scripts/scheduler_weekly_activation_plan.sh) is read earlier in the
# job. Between the plan and this step the clock moves, a job may start, the
# scheduler may be restarted by something else and a deploy may fail half-way.
# So nothing the plan found is trusted here. Every condition is checked again
# in this process, before its first write, against what the plan saw:
#
#   live       the live link still resolves to the plan's release directory,
#              a direct child of the release root, at the plan's commit
#   scheduler  grid-scheduler is active with the SAME MainPID the plan saw
#   marker     no <deploy_path>.releases/.activation-in-progress
#   gate       scripts/scheduler_activation_gate.sh accepts the acknowledgement
#              (the same gate script as deploy.yml's manual path)
#   idle       an idle proof confirms the scheduler's jobs are idle or drained
#   window     the clock is inside the restart window. Read last: the other
#              checks take time (the idle proof may take up to a minute), and
#              the clock must be the final thing looked at before a write or
#              a restart, not the first.
#
# Modes:
#   proof-only  Runs every check once, reports each result and what a restart
#               run would have done, and stops. It writes nothing to the host
#               and restarts nothing. Exit 0 whether the answer is
#               "would restart" or "would refuse": the report is the result.
#               A proof run is not serialized with deploys (it must never sit
#               in the deploy concurrency group, where it could displace a
#               waiting deploy), so it also asks whether the deployment state
#               moved under it: the live release or commit differs from the
#               plan's, the activation marker is present, or
#               --deploy-queue-probe reports a deploy queued or in progress
#               (or cannot answer, or was not given). Then the answer is
#               "busy / no proof", exit 0: nothing is inferred from a state
#               that is going away.
#   restart     All checks must hold, or it exits 1 before any write (a clean
#               skip: zero mutations, a failed run, no retry). Then it writes
#               the drop-in the way the manual path does, runs every check a
#               second time at the restart boundary, and only then restarts.
#
# The idle proof. grid-scheduler exposes no signal today that proves no job is
# running: its log shows only what already happened, pull_log RUNNING rows are
# written by some jobs only and survive a killed process, and the every-6-hours
# job runs relative to process start. Elapsed time and a schedule event are not
# evidence either. So --idle-proof names a script that must exit 0 only when
# the scheduler's jobs are proven idle or drained (it is given the PID). None
# exists yet, the workflow passes none, and without one restart mode refuses
# and proof-only reports "idle: not proven". Do not point it at a log tail.
# A proof that only observes can be overtaken between the check and the
# restart; one the scheduler must hold to start a job (and that this run can
# hold across the restart) cannot. The second kind is what "drained" means.
#
# The one thing this script takes back. If the second check refuses, or a
# command fails, after the drop-in was written and before the restart was
# issued, the unit would name a release the process does not run: a later
# crash-restart would then activate it outside the window, and the next deploy
# would fail its runtime-preservation gate. So in that case only, the script
# puts its own drop-in write back (the prior bytes, or no file), reloads, and
# checks the unit names what it named before. That is withdrawing a change
# that never took effect. It is not a rollback: once the restart is issued
# nothing is undone, here or in the workflow.
#
# Usage:
#   scheduler_weekly_activation_apply.sh --mode proof-only|restart \
#     --deploy-path PATH --live-release DIR --live-sha SHA --scheduler-pid PID \
#     --window-dow N --window-open HHMM --window-close HHMM \
#     --acknowledged true|false --dropin FILE --restart-ts-file FILE \
#     [--idle-proof SCRIPT] [--deploy-queue-probe SCRIPT] [--summary-file FILE]
#
#   --deploy-queue-probe is read in proof-only mode only. Restart mode does
#   not use it: how a restart run is serialized with deploys is not decided
#   here.
#
# It prints key=value lines on stdout (the workflow appends them to
# $GITHUB_OUTPUT):
#   mode=      proof-only | restart
#   outcome=   would-restart | would-refuse | busy   (proof-only, exit 0)
#              restarted                             (restart, exit 0)
#              refused                               (restart, exit 1, zero writes)
#              refused-at-restart-boundary           (restart, exit 1, drop-in withdrawn)
#              failed                                (restart, exit 1, a command failed)
#   reasons=   the checks that refused, "; "-joined
#   dropin_withdrawn=  not-needed | yes | NO
#
# Exit status: 0 as listed above, 1 refused or failed, 2 usage error.
set -euo pipefail

# shellcheck source=scripts/scheduler_weekly_activation_checks.sh
. "$(dirname -- "${BASH_SOURCE[0]}")/scheduler_weekly_activation_checks.sh"
GATE_SCRIPT="$(dirname -- "${BASH_SOURCE[0]}")/scheduler_activation_gate.sh"

usage() {
  echo "usage: $0 --mode proof-only|restart --deploy-path PATH --live-release DIR --live-sha SHA --scheduler-pid PID --window-dow N --window-open HHMM --window-close HHMM --acknowledged true|false --dropin FILE --restart-ts-file FILE [--idle-proof SCRIPT] [--deploy-queue-probe SCRIPT] [--summary-file FILE]" >&2
  exit 2
}

MODE="" DEPLOY_PATH="" EXPECT_LIVE="" EXPECT_SHA="" EXPECT_PID=""
WINDOW_DOW="" WINDOW_OPEN="" WINDOW_CLOSE="" ACKNOWLEDGED=""
DROPIN="" RESTART_TS_FILE="" IDLE_PROOF="" QUEUE_PROBE="" SUMMARY_FILE=""
while [ "$#" -gt 0 ]; do
  [ "$#" -ge 2 ] || usage
  case "$1" in
    --mode) MODE="$2" ;;
    --deploy-path) DEPLOY_PATH="$2" ;;
    --live-release) EXPECT_LIVE="$2" ;;
    --live-sha) EXPECT_SHA="$2" ;;
    --scheduler-pid) EXPECT_PID="$2" ;;
    --window-dow) WINDOW_DOW="$2" ;;
    --window-open) WINDOW_OPEN="$2" ;;
    --window-close) WINDOW_CLOSE="$2" ;;
    --acknowledged) ACKNOWLEDGED="$2" ;;
    --dropin) DROPIN="$2" ;;
    --restart-ts-file) RESTART_TS_FILE="$2" ;;
    --idle-proof) IDLE_PROOF="$2" ;;
    --deploy-queue-probe) QUEUE_PROBE="$2" ;;
    --summary-file) SUMMARY_FILE="$2" ;;
    *) usage ;;
  esac
  shift 2
done

case "$MODE" in proof-only | restart) ;; *) usage ;; esac
[ -n "$DEPLOY_PATH" ] && [ -n "$EXPECT_LIVE" ] && [ -n "$DROPIN" ] && [ -n "$RESTART_TS_FILE" ] || usage
[[ "$EXPECT_SHA" =~ ^[0-9a-f]{40}$ ]] && [[ "$EXPECT_PID" =~ ^[1-9][0-9]*$ ]] &&
  [[ "$WINDOW_DOW" =~ ^[0-6]$ ]] && [[ "$WINDOW_OPEN" =~ ^[0-9]{4}$ ]] && [[ "$WINDOW_CLOSE" =~ ^[0-9]{4}$ ]] || usage

say() { echo "$*" >&2; }
summary() {
  say "$*"
  if [ -n "$SUMMARY_FILE" ]; then echo "$*" >> "$SUMMARY_FILE"; fi
}

FAILED=()
CHECK_EPOCH=0

note() { # note <name> <ok|REFUSED> <detail>
  summary "- ${1}: **${2}** -- ${3}"
  if [ "$2" != "ok" ]; then FAILED+=("${1}: ${3}"); fi
}

# Every check, every time: a report that stops at the first refusal hides the
# others, and a proof-only run exists to show all of them.
run_checks() { # run_checks <when>
  local state pid rc
  FAILED=()
  summary "Checks ${1}:"

  if ! swa_resolve_live "$DEPLOY_PATH"; then
    note live REFUSED "$SWA_REASON"
  elif [ "$SWA_LIVE_RELEASE" != "$EXPECT_LIVE" ]; then
    note live REFUSED "the live release is now $SWA_LIVE_RELEASE, not the planned $EXPECT_LIVE"
  elif [ "$SWA_LIVE_SHA" != "$EXPECT_SHA" ]; then
    note live REFUSED "the live release is at commit $SWA_LIVE_SHA, not the planned $EXPECT_SHA"
  else
    note live ok "$SWA_LIVE_RELEASE at commit $SWA_LIVE_SHA, as planned"
  fi

  state="$(systemctl is-active grid-scheduler 2>/dev/null || true)"
  pid="$(systemctl show -p MainPID --value grid-scheduler 2>/dev/null || true)"
  if [ "$state" != "active" ]; then
    note scheduler REFUSED "grid-scheduler is not active (state=${state:-unknown})"
  elif [ "$pid" != "$EXPECT_PID" ]; then
    note scheduler REFUSED "grid-scheduler is now pid ${pid:-none}, not the pid $EXPECT_PID the plan saw"
  else
    note scheduler ok "active, still pid $EXPECT_PID"
  fi

  if swa_no_marker "$DEPLOY_PATH"; then
    note marker ok "no activation-in-progress marker"
  else
    note marker REFUSED "$SWA_REASON"
  fi

  if bash "$GATE_SCRIPT" "$ACKNOWLEDGED" > /dev/null 2>&1; then
    note gate ok "scheduler_activation_gate.sh accepted the acknowledgement"
  else
    note gate REFUSED "scheduler_activation_gate.sh refused (acknowledged=${ACKNOWLEDGED:-unset})"
  fi

  if [ -z "$IDLE_PROOF" ]; then
    note idle REFUSED "not proven: no idle proof is configured, and nothing else shows the scheduler's jobs are idle or drained"
  elif [ ! -f "$IDLE_PROOF" ]; then
    note idle REFUSED "not proven: the idle proof $IDLE_PROOF does not exist"
  else
    rc=0
    timeout 60 bash "$IDLE_PROOF" "$EXPECT_PID" > /dev/null 2>&1 || rc=$?
    if [ "$rc" -eq 0 ]; then
      note idle ok "$IDLE_PROOF confirmed the scheduler's jobs are idle"
    else
      note idle REFUSED "not proven: $IDLE_PROOF exited $rc"
    fi
  fi

  # The clock, last. Nothing but the decision follows this read.
  CHECK_EPOCH="$(swa_now_epoch)"
  if swa_window_ok "$CHECK_EPOCH" "$WINDOW_DOW" "$WINDOW_OPEN" "$WINDOW_CLOSE"; then
    note window ok "$(swa_clock_text "$CHECK_EPOCH"), inside weekday ${WINDOW_DOW} ${WINDOW_OPEN}-${WINDOW_CLOSE} UTC"
  else
    note window REFUSED "$SWA_REASON"
  fi
}

reasons() {
  local joined="" item
  for item in "${FAILED[@]}"; do joined="${joined:+$joined; }$item"; done
  printf '%s' "$joined" | tr '\n\r' '  '
}

WITHDRAWN="not-needed"
finish() { # finish <outcome> <exit status>
  printf 'mode=%s\noutcome=%s\nreasons=%s\ndropin_withdrawn=%s\n' "$MODE" "$1" "$(reasons)" "$WITHDRAWN"
  trap - EXIT
  exit "$2"
}

summary "### Weekly grid-scheduler activation: ${MODE}"
summary "Planned: move grid-scheduler (pid ${EXPECT_PID}) onto ${EXPECT_LIVE} (commit ${EXPECT_SHA})."

# ---------------------------------------------------------------- proof-only
if [ "$MODE" = "proof-only" ]; then
  run_checks "(proof-only; nothing is written or restarted)"

  # Did the deployment state move while this run read it? The queue is asked
  # last, after the live release and the marker were read above.
  MOVING=()
  for item in "${FAILED[@]}"; do
    case "$item" in live:* | marker:*) MOVING+=("$item") ;; esac
  done
  queue="unknown"
  if [ -n "$QUEUE_PROBE" ] && [ -f "$QUEUE_PROBE" ]; then
    queue="$(timeout 60 bash "$QUEUE_PROBE" 2>/dev/null || echo unknown)"
  fi
  if swa_deploys_idle "$queue"; then
    summary "- deploys: **ok** -- no deploy run queued or in progress"
  else
    summary "- deploys: **BUSY** -- $SWA_REASON"
    MOVING+=("deploys: $SWA_REASON")
  fi
  if [ "${#MOVING[@]}" -ne 0 ]; then
    FAILED=("${MOVING[@]}")
    summary "**Busy / no proof:** the deployment state was moving while this run read it ($(reasons)). Nothing is inferred from it, and nothing was written or restarted."
    finish busy 0
  fi

  if [ "${#FAILED[@]}" -eq 0 ]; then
    summary "**Proof-only result: a restart run would have restarted grid-scheduler now.** Nothing was written or restarted."
    finish would-restart 0
  fi
  summary "**Proof-only result: a restart run would have refused before any write** ($(reasons)). Nothing was written or restarted."
  finish would-refuse 0
fi

# ------------------------------------------------------------------- restart
run_checks "before any write"
if [ "${#FAILED[@]}" -ne 0 ]; then
  echo "::error::weekly scheduler activation refused before any write: $(reasons)" >&2
  summary "**Refused before any write.** Nothing was written or restarted, and nothing is retried."
  finish refused 1
fi

PRIOR_WORKDIR="$(systemctl show -p WorkingDirectory --value grid-scheduler)"
PENDING=0
HAD_DROPIN=0
BACKUP=""

# Puts this run's own drop-in write back. Only reached while PENDING=1, that
# is after the write and before the restart was issued.
withdraw_dropin() {
  local ok=yes
  if [ "$HAD_DROPIN" = 1 ]; then
    sudo cp -a -- "$BACKUP" "$DROPIN" || ok=NO
  else
    sudo rm -f -- "$DROPIN" || ok=NO
  fi
  sudo systemctl daemon-reload || ok=NO
  [ "$(systemctl show -p WorkingDirectory --value grid-scheduler 2>/dev/null || true)" = "$PRIOR_WORKDIR" ] || ok=NO
  WITHDRAWN="$ok"
  PENDING=0
  if [ "$ok" = yes ]; then
    summary "The drop-in this run wrote was withdrawn; the unit names ${PRIOR_WORKDIR} again. grid-scheduler was not restarted."
  else
    echo "::error::could not withdraw the drop-in at $DROPIN -- the unit may name $EXPECT_LIVE while the process runs $PRIOR_WORKDIR; check it by hand" >&2
    summary "**The drop-in could NOT be withdrawn.** The unit may name ${EXPECT_LIVE} while the process still runs ${PRIOR_WORKDIR}. Check it by hand."
  fi
}

RESTART_ISSUED=0
# shellcheck disable=SC2329  # invoked by the EXIT trap below
on_exit() {
  local status=$? where="before the restart was issued"
  if [ "$PENDING" = 1 ]; then withdraw_dropin; fi
  if [ "$RESTART_ISSUED" = 1 ]; then where="in the restart command itself; nothing is undone"; fi
  echo "::error::weekly scheduler activation failed (exit $status) $where" >&2
  summary "**Failed** (exit $status) $where."
  printf 'mode=%s\noutcome=failed\nreasons=%s\ndropin_withdrawn=%s\n' "$MODE" "a command failed with exit $status $where" "$WITHDRAWN"
  exit 1
}
trap on_exit EXIT

# The writes, as deploy.yml's manual restart step makes them. A mutable
# release link would select new code on any later Restart=always recovery, so
# the drop-in names the resolved release directory, never the link.
sudo mkdir -p "$(dirname -- "$DROPIN")"
if [ -f "$DROPIN" ]; then
  BACKUP="${DROPIN}.bak-$(date -u +%Y%m%dT%H%M%SZ)"
  sudo cp -a "$DROPIN" "$BACKUP"
  HAD_DROPIN=1
  summary "Prior scheduler drop-in backup: $BACKUP. Restoration requires a separate code/schema/writer decision; this file may contain a mutable path."
else
  summary "No prior scheduler drop-in. Restoration requires a separate code/schema/writer decision; removing this drop-in may expose a different base-unit path."
fi
PENDING=1
printf '%s\n' '[Service]' "WorkingDirectory=$EXPECT_LIVE" | sudo tee "$DROPIN" >/dev/null
sudo systemctl daemon-reload
test "$(systemctl show -p WorkingDirectory --value grid-scheduler)" = "$EXPECT_LIVE"

# The restart boundary: everything again, immediately before the restart.
run_checks "at the restart boundary"
if [ "${#FAILED[@]}" -ne 0 ]; then
  echo "::error::weekly scheduler activation refused at the restart boundary: $(reasons)" >&2
  withdraw_dropin
  summary "**Refused at the restart boundary.** grid-scheduler was not restarted, and nothing is retried."
  finish refused-at-restart-boundary 1
fi

# Recorded so the post-restart check searches only logs from this restart on.
printf '%s\n' "$CHECK_EPOCH" > "$RESTART_TS_FILE"
PENDING=0
RESTART_ISSUED=1
sudo systemctl restart grid-scheduler
summary "**grid-scheduler restart issued.** The post-restart checks follow; nothing is undone if they fail."
finish restarted 0
