#!/usr/bin/env bash
# Linux-only integration test. Uses a real process cwd and a fake systemctl.
set -euo pipefail
repo="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
source_swap="$repo/scripts/deploy_release_swap.sh"
box="$(mktemp -d)"
trap 'kill "${scheduler_pid:-}" "${activated_pid:-}" "${realtime_pid:-}" "${deleted_pid:-}" 2>/dev/null || true; rm -rf "$box"' EXIT
live="$box/grid_release"
root="${live}.releases"
mkdir -p "$box/cgroup/scheduler" "$box/cgroup/realtime/workers" "$box/proc"
touch "$box/cgroup/cgroup.controllers" "$box/cgroup/realtime/cgroup.procs"
# Only cgroup membership roots, the places of the shipped unit templates and of
# the saver, and the archive folder are substituted in this test copy. Process cwd
# and start-time identity inspection still use real /proc.
swap="$box/swap.sh"
sed -e "s|^CGROUP_ROOT=/sys/fs/cgroup$|CGROUP_ROOT=$box/cgroup|" \
    -e "s|^PROC_CGROUP_ROOT=/proc$|PROC_CGROUP_ROOT=$box/proc|" \
    -e "s|^UNIT_TEMPLATE_DIR=.*|UNIT_TEMPLATE_DIR=$repo/deploy/systemd|" \
    -e "s|^SAVE_UNIQUE=.*|SAVE_UNIQUE=$repo/scripts/release_save_unique.py|" \
    -e "s|^RELEASE_ARCHIVE_DIR=.*|RELEASE_ARCHIVE_DIR=$box/archive|" "$source_swap" > "$swap"
for line in "UNIT_TEMPLATE_DIR=$repo/deploy/systemd" "SAVE_UNIQUE=$repo/scripts/release_save_unique.py" "RELEASE_ARCHIVE_DIR=$box/archive"; do
  grep -qx "$line" "$swap"
done
mkdir -p "$root/scheduler-old" "$root/recovery-old" "$root/current" "$box/bin" \
  "$root/realtime-old/subdir" "$root/realtime-restart"
printf 'retained\n' > "$root/realtime-old/subdir/module.txt"
ln -s "$root/realtime-restart" "$box/realtime-config-link"
ln -s "$root/realtime-restart" "$root/realtime-alias"
for dir in scheduler-old recovery-old current; do
  printf '%s\n' "$dir" > "$root/$dir/marker.txt"
done
for dir in scheduler-old recovery-old; do
  git -C "$root/$dir" init -q
  git -C "$root/$dir" add marker.txt
  git -C "$root/$dir" -c user.name=Test -c user.email=test@example.invalid commit -qm initial
done
scheduler_sha="$(git -C "$root/scheduler-old" rev-parse HEAD)"
scheduler_tree="$(git -C "$root/scheduler-old" rev-parse 'HEAD^{tree}')"
recovery_sha="$(git -C "$root/recovery-old" rev-parse HEAD)"
recovery_tree="$(git -C "$root/recovery-old" rev-parse 'HEAD^{tree}')"
ln -s "$root/current" "$live"
cat > "$box/bin/systemctl" <<'SH'
#!/usr/bin/env bash
case "$*" in
  'list-unit-files --no-legend --no-pager grid-*.service'|'list-units --all --plain --no-legend --no-pager grid-*.service')
    [ "${TEST_INVENTORY_FAIL:-0}" != 1 ] || exit 1
    printf '%s\n' grid-scheduler.service grid-realtime.service grid-db.service grid-worker@.service grid-retired.service ${TEST_WATCHER_UNIT:+"$TEST_WATCHER_UNIT"} ;;
  'show --property=LoadState,MainPID,WorkingDirectory,ActiveState,ControlGroup,SubState,Type,RemainAfterExit,ExecMainPID -- '"${TEST_WATCHER_UNIT:-none}")
    # The unit has just exited: its last PID stays in ExecMainPID.
    printf 'LoadState=loaded\nMainPID=0\nWorkingDirectory=%s\nActiveState=%s\nControlGroup=%s\nSubState=%s\nType=simple\nRemainAfterExit=no\nExecMainPID=4242\n' \
      "$TEST_WATCHER_WORKDIR" "${TEST_WATCHER_STATE-activating}" "${TEST_WATCHER_CGROUP-}" "${TEST_WATCHER_SUBSTATE-auto-restart}" ;;
  'show --property=ExecCondition,ExecStartPre,ExecStart,ExecStartPost,ExecStop,ExecStopPost,Environment -- '"${TEST_WATCHER_UNIT:-none}")
    [ "${TEST_WATCHER_QUERY_FAIL:-0}" != 1 ] || exit 1
    # systemd leaves out command properties that are not set.
    printf 'ExecStart={ path=%s ; argv[]=%s ; ignore_errors=no ; start_time=[n/a] ; stop_time=[n/a] ; pid=4242 ; code=exited ; status=0 }\n' \
      "${TEST_WATCHER_COMMAND%% *}" "$TEST_WATCHER_COMMAND"
    [ -z "${TEST_WATCHER_EXTRA:-}" ] || printf '%s\n' "$TEST_WATCHER_EXTRA"
    printf 'Environment=%s\n' "${TEST_WATCHER_ENV-SCHWAB_PRIVATE_GEX_BOARD_ENABLED=true}" ;;
  'show --property=LoadState,MainPID,WorkingDirectory,ActiveState,ControlGroup,SubState,Type,RemainAfterExit,ExecMainPID -- grid-scheduler.service')
    printf 'LoadState=loaded\nMainPID=%s\nWorkingDirectory=%s\nActiveState=active\nControlGroup=/scheduler\nSubState=running\nType=simple\nRemainAfterExit=no\nExecMainPID=%s\n' "$TEST_SCHEDULER_PID" "$TEST_SCHEDULER_WORKDIR" "$TEST_SCHEDULER_PID" ;;
  'show --property=LoadState,MainPID,WorkingDirectory,ActiveState,ControlGroup,SubState,Type,RemainAfterExit,ExecMainPID -- grid-realtime.service')
    [ "${TEST_SHOW_FAIL:-0}" != 1 ] || exit 1
    if [ -n "${TEST_POST_SWAP_SHOW_FAIL_LABEL:-}" ] &&
       [ "$(readlink -f "${TEST_RELEASE_ROOT%.releases}")" = "$TEST_RELEASE_ROOT/$TEST_POST_SWAP_SHOW_FAIL_LABEL" ]; then
      exit 42
    fi
    # A short job whose process has ended by the time it is looked up, for as many
    # readings after the swap as the file says. Then it is set to start elsewhere.
    if [ -n "${TEST_ENDED_JOB:-}" ] &&
       [ "$(readlink -f "${TEST_RELEASE_ROOT%.releases}")" = "$TEST_RELEASE_ROOT/$TEST_ENDED_JOB" ]; then
      left="$(cat "$TEST_ENDED_JOB_READINGS")"
      if [ "$left" -gt 0 ]; then
        echo $((left - 1)) > "$TEST_ENDED_JOB_READINGS"
        printf 'LoadState=loaded\nMainPID=%s\nWorkingDirectory=%s\nActiveState=active\nControlGroup=/realtime\nSubState=running\nType=oneshot\nRemainAfterExit=no\nExecMainPID=%s\n' "$TEST_ENDED_JOB_PID" "$TEST_REALTIME_WORKDIR" "$TEST_ENDED_JOB_PID"
      else
        printf 'LoadState=loaded\nMainPID=0\nWorkingDirectory=%s\nActiveState=inactive\nControlGroup=\nSubState=dead\nType=oneshot\nRemainAfterExit=no\nExecMainPID=%s\n' "$TEST_RELEASE_ROOT/newly-set" "$TEST_ENDED_JOB_PID"
      fi
      exit 0
    fi
    printf 'LoadState=loaded\nMainPID=%s\nWorkingDirectory=%s\nActiveState=%s\nControlGroup=%s\nSubState=%s\nType=simple\nRemainAfterExit=no\nExecMainPID=%s\n' "$TEST_REALTIME_PID" "$TEST_REALTIME_WORKDIR" "$TEST_REALTIME_STATE" "$TEST_REALTIME_CGROUP" "${TEST_REALTIME_SUBSTATE-running}" "${TEST_REALTIME_EXEC_PID:-$TEST_REALTIME_PID}" ;;
  'show --property=LoadState,MainPID,WorkingDirectory,ActiveState,ControlGroup,SubState,Type,RemainAfterExit,ExecMainPID -- grid-db.service')
    printf 'LoadState=loaded\nMainPID=0\nWorkingDirectory=\nActiveState=active\nControlGroup=\nSubState=%s\nType=%s\nRemainAfterExit=%s\nExecMainPID=0\n' "${TEST_DB_SUBSTATE-exited}" "${TEST_DB_TYPE-oneshot}" "${TEST_DB_REMAIN-yes}" ;;
  'show --property=LoadState,MainPID,WorkingDirectory,ActiveState,ControlGroup,SubState,Type,RemainAfterExit,ExecMainPID -- grid-retired.service')
    # systemd 249's exact answer for a unit whose file is gone (grid-svr 2026-11-19).
    printf 'Type=\nRemainAfterExit=no\nMainPID=%s\nExecMainPID=%s\nControlGroup=%s\nWorkingDirectory=%s\nLoadState=%s\nActiveState=%s\nSubState=%s\n' \
      "${TEST_RETIRED_PID-0}" "${TEST_RETIRED_PID-0}" "${TEST_RETIRED_CGROUP-}" "${TEST_RETIRED_WORKDIR-}" \
      "${TEST_RETIRED_LOAD-not-found}" "${TEST_RETIRED_STATE-inactive}" "${TEST_RETIRED_SUBSTATE-dead}" ;;
  'show -p MainPID --value grid-scheduler') printf '%s\n' "$TEST_SCHEDULER_PID" ;;
  'show -p WorkingDirectory --value grid-scheduler') printf '%s\n' "$TEST_SCHEDULER_WORKDIR" ;;
  *) exit 1 ;;
esac
SH
chmod +x "$box/bin/systemctl"
export TEST_REAL_FIND="$(command -v find)" TEST_REAL_RM="$(command -v rm)" TEST_RELEASE_ROOT="$root"
export TEST_REAL_READLINK="$(command -v readlink)" TEST_SUDO_LOG="$box/sudo.log"
export TEST_REAL_CAT="$(command -v cat)"
cat > "$box/bin/cat" <<'SH'
#!/usr/bin/env bash
if [ "${TEST_CWD_READ_MODE:-}" = reused ] && [ "$*" = "-- /proc/$TEST_REALTIME_PID/stat" ] && [ -s "$TEST_SUDO_LOG" ]; then
  # The fixture process is sleep (a single-word comm); change only starttime.
  "$TEST_REAL_CAT" "$@" | awk '{$22=$22+1; print}'
else
  exec "$TEST_REAL_CAT" "$@"
fi
SH
chmod +x "$box/bin/cat"
cat > "$box/bin/readlink" <<'SH'
#!/usr/bin/env bash
if [ "${TEST_CWD_READ_MODE:-}" != '' ] && [ "$*" = "-v -- /proc/$TEST_REALTIME_PID/cwd" ]; then
  if [ "$TEST_CWD_READ_MODE" = vanished ]; then
    echo "readlink: /proc/$TEST_REALTIME_PID/cwd: No such file or directory" >&2
  else
    echo "readlink: /proc/$TEST_REALTIME_PID/cwd: Permission denied" >&2
  fi
  exit 1
fi
exec "$TEST_REAL_READLINK" "$@"
SH
cat > "$box/bin/sudo" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$TEST_SUDO_LOG"
[ "$*" = "-n -- readlink -- /proc/$TEST_REALTIME_PID/cwd" ] || exit 99
case "${TEST_CWD_READ_MODE:-}" in
  denied) echo 'SENSITIVE_TEST_DIAGNOSTIC' >&2; exit 1 ;;
  deleted) printf '/unavailable (deleted)\n' ;;
  vanished-after-denial) exit 1 ;;
  *) exec "$TEST_REAL_READLINK" -- "/proc/$TEST_REALTIME_PID/cwd" ;;
esac
SH
chmod +x "$box/bin/readlink" "$box/bin/sudo"
cat > "$box/bin/find" <<'SH'
#!/usr/bin/env bash
if [ "${TEST_FIND_PARTIAL_FAIL:-0}" = 1 ] && [ "$1" = "$TEST_RELEASE_ROOT" ]; then
  "$TEST_REAL_FIND" "$@"
  exit 42
fi
exec "$TEST_REAL_FIND" "$@"
SH
chmod +x "$box/bin/find"
cat > "$box/bin/rm" <<'SH'
#!/usr/bin/env bash
if [ -n "${TEST_RM_LOG:-}" ]; then printf '%s\n' "$*" >> "$TEST_RM_LOG"; fi
if [ "$1" = -rf ] && [ "${2:-}" = "${TEST_RM_FAIL_PATH:-}" ]; then exit 42; fi
exec "$TEST_REAL_RM" "$@"
SH
chmod +x "$box/bin/rm"
cat > "$box/build" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$2" > "$1/marker.txt"
SH
chmod +x "$box/build"
( cd "$root/scheduler-old" && exec sleep 300 ) &
scheduler_pid=$!
( cd "$root/realtime-old/subdir" && exec sleep 300 ) &
realtime_pid=$!
mkdir -p "$box/proc/$scheduler_pid" "$box/proc/$realtime_pid"
printf '0::/scheduler\n' > "$box/proc/$scheduler_pid/cgroup"
printf '0::/realtime/workers\n' > "$box/proc/$realtime_pid/cgroup"
printf '%s\n' "$scheduler_pid" > "$box/cgroup/scheduler/cgroup.procs"
printf '%s\n' "$realtime_pid" > "$box/cgroup/realtime/workers/cgroup.procs"
export TEST_SCHEDULER_PID="$scheduler_pid" TEST_SCHEDULER_WORKDIR="$root/scheduler-old"
export TEST_REALTIME_PID="$realtime_pid" TEST_REALTIME_WORKDIR="$box/realtime-config-link"
export TEST_REALTIME_STATE=active TEST_REALTIME_CGROUP=/realtime
export PATH="$box/bin:$PATH"
record="$root/.runtime-preservation"
printf 'scheduler=%s\nrecovery=%s\nscheduler_sha=%s\nscheduler_tree=%s\nrecovery_sha=%s\nrecovery_tree=%s\n' \
  "$root/scheduler-old" "$root/recovery-old" "$scheduler_sha" "$scheduler_tree" \
  "$recovery_sha" "$recovery_tree" > "$record"

fail_without_swap() {
  local expected="$1" label="$2"
  set +e
  bash "$swap" "$live" "$label" "$box/build" "$label" > "$box/log" 2>&1
  local rc=$?
  set -e
  test "$rc" -eq 5 || { cat "$box/log"; echo "expected preservation exit 5, got $rc" >&2; exit 1; }
  test "$(readlink -f "$live")" = "$expected"
  test ! -e "$root/$label"
}

# Missing record, then invalid/outside/missing targets all fail before build.
mv "$record" "$box/saved-record"
fail_without_swap "$root/current" missing-record
mv "$box/saved-record" "$record"
sed -i 's/^recovery=.*/recovery=relative/' "$record"
fail_without_swap "$root/current" relative-target
sed -i "s|^recovery=.*|recovery=$box/outside|" "$record"
mkdir -p "$box/outside"
fail_without_swap "$root/current" outside-target
sed -i "s|^recovery=.*|recovery=$root/gone|" "$record"
fail_without_swap "$root/current" missing-target
sed -i "s|^recovery=.*|recovery=$root/recovery-old|" "$record"
sed -i 's/^recovery_sha=.*/recovery_sha=0000000000000000000000000000000000000000/' "$record"
fail_without_swap "$root/current" wrong-recovery-sha
sed -i "s|^recovery_sha=.*|recovery_sha=$recovery_sha|" "$record"
sed -i 's/^recovery_tree=.*/recovery_tree=0000000000000000000000000000000000000000/' "$record"
fail_without_swap "$root/current" wrong-recovery-tree
sed -i "s|^recovery_tree=.*|recovery_tree=$recovery_tree|" "$record"
sed -i '/^recovery_sha=/d' "$record"
fail_without_swap "$root/current" missing-recovery-sha
sed -i "/^recovery_tree=/i recovery_sha=$recovery_sha" "$record"
printf '%s\n' altered > "$root/recovery-old/marker.txt"
fail_without_swap "$root/current" dirty-recovery-tree
git -C "$root/recovery-old" restore marker.txt
TEST_SCHEDULER_WORKDIR="$live" fail_without_swap "$root/current" mutable-unit
TEST_INVENTORY_FAIL=1 fail_without_swap "$root/current" failed-inventory
TEST_SHOW_FAIL=1 fail_without_swap "$root/current" failed-show
TEST_REALTIME_PID=0 TEST_REALTIME_CGROUP= fail_without_swap "$root/current" no-active-cgroup
TEST_DB_TYPE=simple fail_without_swap "$root/current" non-oneshot-active-empty
TEST_DB_REMAIN=no fail_without_swap "$root/current" non-remaining-oneshot
TEST_DB_SUBSTATE=running fail_without_swap "$root/current" running-oneshot-empty
TEST_DB_TYPE= fail_without_swap "$root/current" missing-oneshot-type
TEST_REALTIME_EXEC_PID=999999 fail_without_swap "$root/current" mismatched-exec-main-pid
printf '1:cpu:/realtime/workers\n' > "$box/proc/$realtime_pid/cgroup"
fail_without_swap "$root/current" unsupported-actual-cgroup
printf '0::/realtime/workers\n' > "$box/proc/$realtime_pid/cgroup"
TEST_REALTIME_CGROUP=/realtime/../scheduler fail_without_swap "$root/current" traversed-cgroup
ln -s "$box/cgroup/realtime" "$box/cgroup/linked"
TEST_REALTIME_CGROUP=/linked fail_without_swap "$root/current" linked-cgroup
mkdir "$box/cgroup/empty"
touch "$box/cgroup/empty/cgroup.procs"
TEST_REALTIME_PID=0 TEST_REALTIME_CGROUP=/empty fail_without_swap "$root/current" empty-active-cgroup

# A not-found unit is skipped only with no runtime at all; every other shape stays ambiguous.
TEST_RETIRED_STATE=active TEST_RETIRED_SUBSTATE=running fail_without_swap "$root/current" retired-still-active
TEST_RETIRED_PID=4242 fail_without_swap "$root/current" retired-with-pid
TEST_RETIRED_CGROUP=/retired fail_without_swap "$root/current" retired-with-cgroup
TEST_RETIRED_WORKDIR=/srv/old fail_without_swap "$root/current" retired-with-workdir
TEST_RETIRED_SUBSTATE=failed fail_without_swap "$root/current" retired-not-dead
TEST_RETIRED_LOAD=masked fail_without_swap "$root/current" masked-unit
TEST_RETIRED_LOAD=error fail_without_swap "$root/current" load-error-unit

# An existing candidate that is a retained runtime must never be erased.
set +e
bash "$swap" "$live" realtime-old "$box/build" bad > "$box/collision.log" 2>&1
collision_rc=$?
set -e
test "$collision_rc" -eq 5
test "$(cat "$root/realtime-old/subdir/module.txt")" = retained
test "$(readlink -f "$live")" = "$root/current"
set +e
TEST_REALTIME_WORKDIR="$root/realtime-alias" bash "$swap" "$live" realtime-alias "$box/build" bad > "$box/alias-collision.log" 2>&1
collision_rc=$?
set -e
test "$collision_rc" -eq 5
test -L "$root/realtime-alias"

# A deletion failure before the swap is still fatal and cannot activate new code.
mkdir "$root/stale-candidate"
set +e
TEST_RM_FAIL_PATH="$root/stale-candidate" bash "$swap" "$live" stale-candidate "$box/build" bad > "$box/pre-rm.log" 2>&1
pre_rm_rc=$?
set -e
test "$pre_rm_rc" -eq 42
test -d "$root/stale-candidate"
test "$(readlink -f "$live")" = "$root/current"
rm -rf "$root/stale-candidate"

# Deleted cwd fails before any build, even if the configured restart path exists.
mkdir "$box/deleted-cwd"
( cd "$box/deleted-cwd" && exec sleep 300 ) &
deleted_pid=$!
mkdir "$box/proc/$deleted_pid"
printf '0::/realtime/workers\n' > "$box/proc/$deleted_pid/cgroup"
for _ in {1..50}; do
  [ "$(readlink "/proc/$deleted_pid/cwd")" = "$box/deleted-cwd" ] && break
  sleep 0.02
done
rmdir "$box/deleted-cwd"
TEST_REALTIME_PID="$deleted_pid" fail_without_swap "$root/current" deleted-runtime
kill "$deleted_pid"
wait "$deleted_pid" 2>/dev/null || true
deleted_pid=

# Permission-only fallback is a numeric read-only lookup, never a sudo shell.
for mode in denied deleted vanished-after-denial; do
  TEST_CWD_READ_MODE="$mode" fail_without_swap "$root/current" "privileged-$mode"
  ! grep -q SENSITIVE_TEST_DIAGNOSTIC "$box/log"
done
: > "$TEST_SUDO_LOG"
TEST_CWD_READ_MODE=reused fail_without_swap "$root/current" privileged-pid-reused
grep -q 'runtime PID identity changed' "$box/log"
: > "$TEST_SUDO_LOG"
TEST_CWD_READ_MODE=vanished fail_without_swap "$root/current" vanished-no-escalation
test ! -s "$TEST_SUDO_LOG"

# Old scheduler dir sorts last by mtime; both protected identities survive
# two swaps and the ordinary retention budget still prunes stale current.
touch -d '2020-01-01 UTC' "$root/scheduler-old" "$root/recovery-old"
touch -d '2019-01-01 UTC' "$root/realtime-old" "$root/realtime-restart"
TEST_CWD_READ_MODE=allowed bash "$swap" "$live" next-1 "$box/build" next-1 > "$box/first.log" 2>&1
test -s "$TEST_SUDO_LOG"
test "$(sort -u "$TEST_SUDO_LOG")" = "-n -- readlink -- /proc/$TEST_REALTIME_PID/cwd"
test -d "$root/scheduler-old" && test -d "$root/recovery-old"
touch -d '2021-01-01 UTC' "$root/current"
bash "$swap" "$live" next-2 "$box/build" next-2 > "$box/second.log" 2>&1
test -d "$root/scheduler-old" && test -d "$root/recovery-old"
test "$(readlink -f "$live")" = "$root/next-2"
test ! -d "$root/current"
test "$(cat "/proc/$realtime_pid/cwd/module.txt")" = retained
test -d "$root/realtime-restart"

# A third swap retains a living descendant even with MainPID=0 and a distinct
# configured restart directory (the independent review's child-cwd regression).
TEST_REALTIME_PID=0 bash "$swap" "$live" next-3 "$box/build" next-3 > "$box/third.log" 2>&1
test "$(cat "/proc/$realtime_pid/cwd/module.txt")" = retained
test -d "$root/realtime-restart"
test ! -d "$root/next-1"

# Production-shaped escaped MainPID: declared system cgroup is empty, actual
# unified user scope contains the verified process. Preserve it without a
# service-name exemption, while still inspecting the declared group.
mkdir "$box/cgroup/escaped-user-scope"
printf '%s\n' "$realtime_pid" > "$box/cgroup/escaped-user-scope/cgroup.procs"
: > "$box/cgroup/realtime/workers/cgroup.procs"
printf '0::/escaped-user-scope\n' > "$box/proc/$realtime_pid/cgroup"
bash "$swap" "$live" escaped-main "$box/build" escaped-main > "$box/escaped.log" 2>&1
test "$(cat "/proc/$realtime_pid/cwd/module.txt")" = retained
test -d "$root/realtime-restart"

# Inactive service has no process, but its symlink-resolved restart tree survives.
kill "$realtime_pid"
wait "$realtime_pid" 2>/dev/null || true
realtime_pid=
export TEST_REALTIME_PID=0
export TEST_REALTIME_STATE=inactive TEST_REALTIME_CGROUP=
: > "$box/cgroup/realtime/workers/cgroup.procs"
bash "$swap" "$live" next-4 "$box/build" next-4 > "$box/inactive.log" 2>&1
test -d "$root/realtime-restart"

# Retrying the live label is a no-op, including when it is a protected path.
bash "$swap" "$live" next-4 "$box/build" overwritten > "$box/same.log" 2>&1
test "$(cat "$live/marker.txt")" = next-4

# After an acknowledged scheduler activation, the old record must stop the
# next deployment until the controller updates both approved identities.
( cd "$root/next-4" && exec sleep 300 ) &
activated_pid=$!
TEST_SCHEDULER_PID="$activated_pid" TEST_SCHEDULER_WORKDIR="$root/next-4" \
  fail_without_swap "$root/next-4" stale-after-activation
kill "$activated_pid"
wait "$activated_pid" 2>/dev/null || true
activated_pid=

# The two watchers exit on purpose after a swap and are between two runs while
# the prune runs. With the shipped command every unprotected release goes, not
# only the newest ones. The unit's group is gone or left empty.
shipped_command() { sed -n 's/^ExecStart=//p' "$repo/deploy/systemd/$1.template"; }
stale_releases() {
  mkdir -p "$root/stale-a" "$root/stale-b"
  touch -d '2018-01-01 UTC' "$root/stale-a" "$root/stale-b"
}
export TEST_WATCHER_WORKDIR="$live"
n=0
for gap in grid-gamma-time.service:auto-restart: grid-spy-band-flags.service:auto-restart: \
           grid-spy-band-flags.service:auto-restart:/empty grid-gamma-time.service:auto-restart-queued:; do
  IFS=: read -r unit substate cgroup <<< "$gap"
  n=$((n + 1)); label="gap-$n"
  stale_releases
  TEST_WATCHER_UNIT="$unit" TEST_WATCHER_SUBSTATE="$substate" TEST_WATCHER_CGROUP="$cgroup" \
    TEST_WATCHER_COMMAND="$(shipped_command "$unit")" \
    bash "$swap" "$live" "$label" "$box/build" "$label" > "$box/$label.log" 2>&1
  test "$(readlink -f "$live")" = "$root/$label"
  test ! -d "$root/stale-a" && test ! -d "$root/stale-b"
  test -d "$root/realtime-restart" && test -d "$root/scheduler-old" && test -d "$root/recovery-old"
  if grep -q 'pruning stopped' "$box/$label.log"; then cat "$box/$label.log" >&2; exit 1; fi
done

# A process still left in a watcher's group keeps its release through the gap.
mkdir "$root/gap-worker"
echo retained > "$root/gap-worker/module.txt"
touch -d '2018-01-01 UTC' "$root/gap-worker"
( cd "$root/gap-worker" && exec sleep 300 ) &
activated_pid=$!
printf '%s\n' "$activated_pid" > "$box/cgroup/empty/cgroup.procs"
stale_releases
TEST_WATCHER_UNIT=grid-gamma-time.service TEST_WATCHER_CGROUP=/empty \
  TEST_WATCHER_COMMAND="$(shipped_command grid-gamma-time.service)" \
  bash "$swap" "$live" gap-with-worker "$box/build" worker > "$box/gap-worker.log" 2>&1
test "$(cat "/proc/$activated_pid/cwd/module.txt")" = retained
test ! -d "$root/stale-a"
: > "$box/cgroup/empty/cgroup.procs"
kill "$activated_pid"
wait "$activated_pid" 2>/dev/null || true
activated_pid=

# Every other gap keeps the old answer and deletes nothing: another unit, a
# command or environment pinned to an old release, a different command, a
# command added around it, another working directory, a failed query, and a unit
# that is starting, stopping or active without a process.
stale_releases
refused_gap() {
  local why="$1" before
  shift
  before="$(readlink -f "$live")"
  export TEST_WATCHER_UNIT=grid-spy-band-flags.service
  TEST_WATCHER_COMMAND="$(shipped_command grid-spy-band-flags.service)"; export TEST_WATCHER_COMMAND
  (
    for pair in "$@"; do export "${pair?}"; done
    fail_without_swap "$before" "gap-$why"
  )
  unset TEST_WATCHER_UNIT TEST_WATCHER_COMMAND
  test -d "$root/stale-a" && test -d "$root/stale-b"
}
refused_gap other-unit TEST_WATCHER_UNIT=grid-other.service
refused_gap pinned-command "TEST_WATCHER_COMMAND=$root/stale-a/scripts/run.sh"
refused_gap other-command "TEST_WATCHER_COMMAND=/usr/bin/python3 -m scripts.watch_spy_bands"
refused_gap extra-argument "TEST_WATCHER_COMMAND=$(shipped_command grid-spy-band-flags.service) --once"
refused_gap start-pre 'TEST_WATCHER_EXTRA=ExecStartPre={ path=/bin/true ; argv[]=/bin/true ; ignore_errors=no }'
refused_gap stop-post 'TEST_WATCHER_EXTRA=ExecStopPost={ path=/bin/true ; argv[]=/bin/true ; ignore_errors=no }'
refused_gap pinned-environment "TEST_WATCHER_ENV=PYTHONPATH=$root/stale-a"
refused_gap other-workdir "TEST_WATCHER_WORKDIR=$root/realtime-restart"
refused_gap query-failure TEST_WATCHER_QUERY_FAIL=1
refused_gap starting TEST_WATCHER_SUBSTATE=start-pre
refused_gap stopping TEST_WATCHER_STATE=deactivating TEST_WATCHER_SUBSTATE=stop-sigterm
refused_gap active TEST_WATCHER_STATE=active
# The test-only switch can't be turned on from outside the script.
refused_gap ambient-switch test_only_skip_preservation=1 TEST_WATCHER_STATE=active
rm -rf "$root/stale-a" "$root/stale-b"

# What only an old release holds is saved before the release goes. One that
# can't be saved stays, and the next one still goes.
stale_releases
mkdir -p "$root/stale-a/outputs/research" "$root/stale-b/outputs"
echo '{"day": 1}' > "$root/stale-a/outputs/research/only.json"
echo mine > "$root/stale-b/outputs/clash.txt"
mkdir -p "$box/archive/stale-b/files/outputs"
echo other > "$box/archive/stale-b/files/outputs/clash.txt"
touch -d '2018-01-01 UTC' "$root/stale-a"
touch -d '2018-01-02 UTC' "$root/stale-b"
bash "$swap" "$live" save-first "$box/build" save > "$box/save.log" 2>&1
test ! -e "$root/stale-a"
test "$(cat "$box/archive/stale-a/files/outputs/research/only.json")" = '{"day": 1}'
(cd "$box/archive/stale-a" && cat SHA256SUMS-* | sha256sum --quiet -c -)
test "$(cat "$root/stale-b/outputs/clash.txt")" = mine
test "$(cat "$box/archive/stale-b/files/outputs/clash.txt")" = other
grep -qx "keeping $root/stale-b: what only it holds could not be saved" "$box/save.log"
if grep -q 'pruning stopped' "$box/save.log"; then cat "$box/save.log" >&2; exit 1; fi
rm -rf "$root/stale-b"

# A job that ends while the services are being read doesn't stop the clean-up:
# the reading is taken again, and a release that only the new one finds stays
# too. After four readings that fail, nothing is deleted.
sleep 0 &
ended_job_pid=$!
wait "$ended_job_pid"
export TEST_ENDED_JOB_PID="$ended_job_pid" TEST_ENDED_JOB_READINGS="$box/ended-job-readings"
echo 3 > "$TEST_ENDED_JOB_READINGS"
stale_releases
mkdir "$root/newly-set"
touch -d '2018-01-01 UTC' "$root/newly-set"
TEST_ENDED_JOB=ended-job bash "$swap" "$live" ended-job "$box/build" ended > "$box/ended-job.log" 2>&1
test "$(cat "$TEST_ENDED_JOB_READINGS")" = 0
test ! -e "$root/stale-a"
test ! -e "$root/stale-b"
test -d "$root/newly-set"
test -d "$root/scheduler-old"
test -d "$root/recovery-old"
if grep -q 'pruning stopped' "$box/ended-job.log"; then cat "$box/ended-job.log" >&2; exit 1; fi
echo 4 > "$TEST_ENDED_JOB_READINGS"
stale_releases
TEST_ENDED_JOB=ended-jobs bash "$swap" "$live" ended-jobs "$box/build" ended > "$box/ended-jobs.log" 2>&1
test "$(cat "$TEST_ENDED_JOB_READINGS")" = 0
test -d "$root/stale-a"
test -d "$root/stale-b"
grep -q 'unverifiable main process identity for grid-realtime.service' "$box/ended-jobs.log"
grep -q 'pruning stopped' "$box/ended-jobs.log"
rm -rf "$root/stale-a" "$root/stale-b" "$root/newly-set"

# Post-swap churn cannot turn success into a failed workflow build step. No
# deletion occurs, the new pointer/marker remain, and activation may continue.
mkdir "$root/unused-sentinel"
touch -d '2018-01-01 UTC' "$root/unused-sentinel"
TEST_POST_SWAP_SHOW_FAIL_LABEL=post-swap-churn TEST_RM_LOG="$box/churn-rm.log" \
  bash "$swap" "$live" post-swap-churn "$box/build" churn > "$box/churn.log" 2>&1
test -d "$root/unused-sentinel"
test ! -s "$box/churn-rm.log"
test "$(readlink -f "$live")" = "$root/post-swap-churn"
grep -q 'label=post-swap-churn ' "$root/.activation-in-progress"
grep -q '::warning::Release swap succeeded; pruning stopped' "$box/churn.log"

# A failed find must not yield a partially usable prune list after the swap.
# It likewise leaves the activation path successful and all old trees intact.
set +e
TEST_FIND_PARTIAL_FAIL=1 bash "$swap" "$live" partial-inventory "$box/build" partial > "$box/partial.log" 2>&1
partial_rc=$?
set -e
test "$partial_rc" -eq 0
test -d "$root/unused-sentinel"
test "$(readlink -f "$live")" = "$root/partial-inventory"
grep -q 'cannot completely inventory releases' "$box/partial.log"
grep -q '::warning::Release swap succeeded; pruning stopped' "$box/partial.log"
grep -q 'label=partial-inventory ' "$root/.activation-in-progress"

# Even a deletion error stops only cleanup, preserving later prune candidates.
mkdir "$root/failing-prune"
touch -d '2025-01-01 UTC' "$root/failing-prune"
TEST_RM_FAIL_PATH="$root/failing-prune" bash "$swap" "$live" rm-failure "$box/build" rm-failure > "$box/rm-failure.log" 2>&1
test -d "$root/failing-prune" && test -d "$root/unused-sentinel"
test "$(readlink -f "$live")" = "$root/rm-failure"
grep -q 'pruning stopped (status 42)' "$box/rm-failure.log"
grep -q 'label=rm-failure ' "$root/.activation-in-progress"
# Preserve an explicitly retired scheduler independently of existing recovery.
# With current-main's old prune predicate this directory is deleted after repin.
retention="$root/.runtime-retention"
printf 'rollback=%s\nrollback_sha=%s\nrollback_tree=%s\n' \
  "$root/scheduler-old" "$scheduler_sha" "$scheduler_tree" > "$retention"
cp "$retention" "$box/good-retention"
# Binary suffixes must not disappear inside Bash mapfile. Each refusal is
# before any candidate build or swap, against the real scheduler Git identity.
printf 'rollback=%s\nrollback_sha=%s\0HIDDEN_SHA\nrollback_tree=%s\n' \
  "$root/scheduler-old" "$scheduler_sha" "$scheduler_tree" > "$retention"
fail_without_swap "$root/rm-failure" nul-retention-sha
printf 'rollback=%s\nrollback_sha=%s\nrollback_tree=%s\0HIDDEN_TREE\n' \
  "$root/scheduler-old" "$scheduler_sha" "$scheduler_tree" > "$retention"
fail_without_swap "$root/rm-failure" nul-retention-tree
printf 'rollback=%s\0HIDDEN_PATH\nrollback_sha=%s\nrollback_tree=%s\n' \
  "$root/scheduler-old" "$scheduler_sha" "$scheduler_tree" > "$retention"
fail_without_swap "$root/rm-failure" nul-retention-path
printf 'rollback=%s\nrollback_sha=%s\nrollback_tree=%s' \
  "$root/scheduler-old" "$scheduler_sha" "$scheduler_tree" > "$retention"
fail_without_swap "$root/rm-failure" unterminated-retention
cp "$box/good-retention" "$retention"
printf 'extra=bad\n' >> "$retention"
fail_without_swap "$root/rm-failure" bad-retention-shape
cp "$box/good-retention" "$retention"
sed -i 's/^rollback_sha=.*/rollback_sha=0000000000000000000000000000000000000000/' "$retention"
fail_without_swap "$root/rm-failure" bad-retention-sha
cp "$box/good-retention" "$retention"
sed -i "s|^rollback=.*|rollback=$box/outside|" "$retention"
fail_without_swap "$root/rm-failure" outside-retention
cp "$box/good-retention" "$retention"
mv "$retention" "$box/retention-source"
ln -s "$box/retention-source" "$retention"
fail_without_swap "$root/rm-failure" linked-retention
rm "$retention"
cp "$box/good-retention" "$retention"
printf 'dirty\n' > "$root/scheduler-old/marker.txt"
fail_without_swap "$root/rm-failure" dirty-retention
git -C "$root/scheduler-old" restore marker.txt

# Now model the verified activation then postrestart record rewrite. Only the
# three scheduler fields change; all three recovery lines remain byte-identical.
# Earlier prune cases may remove next-4. Establish a dedicated checkout and
# live process here, after those destructive cases, rather than reuse it.
activated_dir="$root/activated-current"
mkdir "$activated_dir"
printf 'activated\n' > "$activated_dir/marker.txt"
git -C "$activated_dir" init -q
git -C "$activated_dir" add marker.txt
git -C "$activated_dir" -c user.name=Test -c user.email=test@example.invalid commit -qm activated
( cd "$activated_dir" && exec sleep 300 ) &
activated_pid=$!
for _ in {1..50}; do
  [ "$(readlink "/proc/$activated_pid/cwd")" = "$activated_dir" ] && break
  sleep 0.02
done
test "$(readlink "/proc/$activated_pid/cwd")" = "$activated_dir"
grep '^recovery' "$record" > "$box/recovery-before"
sed -i "s|^scheduler=.*|scheduler=$activated_dir|" "$record"
sed -i "s|^scheduler_sha=.*|scheduler_sha=$(git -C "$activated_dir" rev-parse HEAD)|" "$record"
sed -i "s|^scheduler_tree=.*|scheduler_tree=$(git -C "$activated_dir" rev-parse 'HEAD^{tree}')|" "$record"
kill "$scheduler_pid"
wait "$scheduler_pid" 2>/dev/null || true
scheduler_pid=
export TEST_SCHEDULER_PID="$activated_pid" TEST_SCHEDULER_WORKDIR="$activated_dir"
mkdir -p "$box/proc/$activated_pid"
printf '0::/scheduler\n' > "$box/proc/$activated_pid/cgroup"
printf '%s\n' "$activated_pid" > "$box/cgroup/scheduler/cgroup.procs"
touch -d '2010-01-01 UTC' "$root/scheduler-old"
bash "$swap" "$live" retained-after-repin "$box/build" retained > "$box/retained.log" 2>&1
test -d "$root/scheduler-old" && test -d "$root/recovery-old"
grep '^recovery' "$record" > "$box/recovery-after"
cmp "$box/recovery-before" "$box/recovery-after"

# The release grid-scheduler ran before its last activation stays, with nobody
# recording it by hand. Backups that name the running release, or one that is
# already gone, are passed over; the release before the previous one still goes.
stale_pair() {  # plain folders, which the clean-up is free to delete
  rm -rf "${root:?}/stale-a" "${root:?}/stale-b"
  mkdir "$root/stale-a" "$root/stale-b"
  echo untouched | tee "$root/stale-a/marker.txt" > "$root/stale-b/marker.txt"
  touch -d '2018-01-01 UTC' "$root/stale-a" "$root/stale-b"
}
backup_record() {  # stamp dir [path as written]: the record as the activation of that release left it
  local sha=0000000000000000000000000000000000000000 tree=0000000000000000000000000000000000000000
  if [ -d "$2/.git" ]; then sha="$(git -C "$2" rev-parse HEAD)"; tree="$(git -C "$2" rev-parse 'HEAD^{tree}')"; fi
  sed -e "s|^scheduler=.*|scheduler=${3:-$2}|" -e "s|^scheduler_sha=.*|scheduler_sha=$sha|" \
    -e "s|^scheduler_tree=.*|scheduler_tree=$tree|" "$record" > "$root/.runtime-preservation.bak-$1"
}
stale_pair
backup_record 20261201T000000Z "$root/stale-b"
backup_record 20261202T000000Z "$root/stale-a"
backup_record 20261203T000000Z "$root/already-gone"
backup_record 20261204T000000Z "$activated_dir"
bash "$swap" "$live" previous-scheduler "$box/build" previous > "$box/previous-scheduler.log" 2>&1
test -d "$root/stale-a"
test ! -d "$root/stale-b"
if grep -q 'pruning stopped' "$box/previous-scheduler.log"; then cat "$box/previous-scheduler.log" >&2; exit 1; fi

# Its name can't be deployed over either.
set +e
bash "$swap" "$live" stale-a "$box/build" overwrite > "$box/previous-collision.log" 2>&1
collision_rc=$?
set -e
test "$collision_rc" -eq 5
test "$(cat "$root/stale-a/marker.txt")" = untouched
grep -q 'protected runtime directory' "$box/previous-collision.log"

# The log says whether the kept release is still at the recorded commit.
rm -rf "$root/stale-a"
git clone -q --no-hardlinks "$activated_dir" "$root/stale-a"
backup_record 20261202T000000Z "$root/stale-a"
touch -d '2018-01-01 UTC' "$root/stale-a"
bash "$swap" "$live" previous-recorded "$box/build" previous > "$box/previous-recorded.log" 2>&1
grep -q "keeping $root/stale-a: grid-scheduler ran it before the current one\$" "$box/previous-recorded.log"
git -C "$root/stale-a" -c user.name=Test -c user.email=test@example.invalid commit -q --allow-empty -m moved
touch -d '2018-01-01 UTC' "$root/stale-a"
bash "$swap" "$live" previous-moved "$box/build" previous > "$box/previous-moved.log" 2>&1
test -d "$root/stale-a"
grep -q 'its commit is no longer the recorded one' "$box/previous-moved.log"

# When the newest backup isn't exactly what the activation writes, a new label
# still deploys, nothing is deleted, and no existing release is deployed over.
newest="$root/.runtime-preservation.bak-20261205T000000Z"
ln -s "$root/stale-b" "$root/linked-release"
for broken in linked dangling directory noncanonical trailing-slash linked-release outside empty cut-short extra-line \
              short-sha nul; do
  stale_pair
  rm -rf "$newest"
  case "$broken" in
    linked) ln -s "$root/.runtime-preservation.bak-20261204T000000Z" "$newest" ;;
    dangling) ln -s "$root/nowhere" "$newest" ;;
    directory) mkdir "$newest" ;;
    noncanonical) backup_record 20261205T000000Z "$root/stale-b" "$root/./stale-b" ;;
    trailing-slash) backup_record 20261205T000000Z "$root/stale-b" "$root/stale-b/" ;;
    linked-release) backup_record 20261205T000000Z "$root/stale-b" "$root/linked-release" ;;
    outside) backup_record 20261205T000000Z "$root/stale-b" "$box/proc" ;;
    empty) : > "$newest" ;;
    *) backup_record 20261205T000000Z "$root/stale-b"
       case "$broken" in
         cut-short) truncate -s -1 "$newest" ;;
         extra-line) echo more=1 >> "$newest" ;;
         short-sha) sed -i 's|^scheduler_sha=.|scheduler_sha=|' "$newest" ;;
         nul) printf '\0' >> "$newest" ;;
       esac ;;
  esac
  bash "$swap" "$live" "unknown-$broken" "$box/build" unknown > "$box/unknown.log" 2>&1
  test "$(readlink -f "$live")" = "$root/unknown-$broken"
  test -d "$root/stale-a"
  test -d "$root/stale-b"
  grep -q 'cannot tell which release grid-scheduler ran before; refusing prune' "$box/unknown.log"
done
set +e
bash "$swap" "$live" stale-b "$box/build" overwrite > "$box/unknown-collision.log" 2>&1
collision_rc=$?
set -e
test "$collision_rc" -eq 5
test "$(cat "$root/stale-b/marker.txt")" = untouched
rm -rf "$root"/.runtime-preservation.bak-* "$root/linked-release"

set +e
bash "$swap" "$live" scheduler-old "$box/build" overwrite > "$box/retention-collision.log" 2>&1
collision_rc=$?
set -e
test "$collision_rc" -eq 5
test "$(cat "$root/scheduler-old/marker.txt")" = scheduler-old
echo 'PASS: runtime/preservation gates, same-label no-op, stale activation refusal, retired scheduler rollback retention and collision/shape/path/SHA/dirt refusal'
