#!/usr/bin/env bash
# Install the five server_setup/ base units whose ExecStart now names the 3.14 venv (PR #1559) over the installed
# /etc/systemd/system copies, which still say /usr/bin/python3. The py314.conf drop-in already runs the same command,
# so the effective ExecStart does not change and nothing is restarted.
#
#   sudo bash install_base_units.sh check            read-only (default): classify all five, print each diff
#   sudo bash install_base_units.sh apply            capture, exact preflight, back up, write, daemon-reload
#   sudo bash install_base_units.sh restore RUN_DIR  put one apply run's before-images back, daemon-reload
#
# apply, in order:
#   1. capture all five installed units into a new run directory (mktemp -d under $BACKUP_ROOT, so each run gets a
#      unique timestamped directory; no earlier before-image is ever overwritten), cp -p -n, sha256-verified, with
#      a SHA256SUMS manifest; record each unit's MainPID and effective ExecStart (path + argv);
#   2. preflight all five before any write. A unit passes only if the installed file is byte-for-byte the repo file
#      with (a) the '# ' comment block directly above its single ExecStart removed and (b) the interpreter
#      $VENV_PY put back to $OLD_PY, or if it already equals the repo file. Any other difference in any of the
#      five aborts with exit 2 and writes nothing;
#   3. write the pending units one by one (live sha re-checked against the capture just before each write, repo
#      sha checked after). On any failure, stop, restore every unit this run touched from its before-image
#      (cp -p, sha-verified), skip daemon-reload, exit 1 (exit 4 if a restore itself failed);
#   4. only after every write succeeded: systemctl daemon-reload, then require the same MainPID, the same effective
#      ExecStart and NeedDaemonReload=no for all five (exit 3 otherwise). Never restarts, starts or stops a unit.
#
# Overridable for offline tests (tests/test_install_base_units.py): GRID_UNITS_SRC, GRID_UNITS_TARGET,
# GRID_UNITS_BACKUP_ROOT, GRID_UNITS_SYSTEMCTL, GRID_UNITS_INSTALL, GRID_UNITS_OWNER, GRID_UNITS_GROUP.
set -euo pipefail

UNITS=(grid-api grid-hermes grid-scheduler grid-coordinator grid-worker)
OLD_PY=/usr/bin/python3
VENV_PY=/data/grid_v4/grid_venv-314/bin/python

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SRC=${GRID_UNITS_SRC:-$here/../../server_setup}
TARGET=${GRID_UNITS_TARGET:-/etc/systemd/system}
BACKUP_ROOT=${GRID_UNITS_BACKUP_ROOT:-/var/backups/grid-py314-base-units}
SYSTEMCTL=${GRID_UNITS_SYSTEMCTL:-systemctl}
INSTALL=${GRID_UNITS_INSTALL:-install}
OWNER=${GRID_UNITS_OWNER:-root}
GROUP=${GRID_UNITS_GROUP:-root}

die() { echo "ABORT: $*" >&2; exit 2; }
sha() { sha256sum "$1" | cut -d' ' -f1; }

# The installed file the repo unit expects to replace: the repo unit without the '# ' comment block directly above
# its single ExecStart line, and with $OLD_PY back as that line's interpreter. Non-zero if the repo unit does not
# have exactly one ExecStart, naming $VENV_PY with arguments, under a non-empty comment block.
expected_installed() {
  awk -v venv="ExecStart=$VENV_PY " -v old="ExecStart=$OLD_PY " '
    { line[NR] = $0 }
    /^[[:space:]]*ExecStart[[:space:]]*=/ { n++; at = NR }
    END {
      if (n != 1 || index(line[at], venv) != 1 || length(line[at]) == length(venv)) exit 1
      top = at
      while (top > 1 && line[top - 1] ~ /^# /) top--
      if (top == at) exit 1
      for (i = 1; i <= NR; i++) {
        if (i >= top && i < at) continue
        if (i == at) print old substr(line[at], length(venv) + 1)
        else print line[i]
      }
    }' "$1"
}

# classify INSTALLED_COPY REPO_FILE -> prints installed | pending | MISMATCH
classify() {
  local inst=$1 repo=$2 exp
  if cmp -s "$inst" "$repo"; then echo installed; return; fi
  exp=$(mktemp)
  if expected_installed "$repo" > "$exp" && cmp -s "$inst" "$exp"; then echo pending; else echo MISMATCH; fi
  rm -f "$exp"
}

# preflight DIR_WITH_INSTALLED_COPIES: classifies all five, prints diffs, sets PENDING; returns 1 if any mismatch
preflight() {
  local dir=$1 u state bad=0
  PENDING=()
  for u in "${UNITS[@]}"; do
    state=$(classify "$dir/$u.service" "$SRC/$u.service")
    printf '%-9s %s.service\n' "$state" "$u"
    case $state in
      pending) PENDING+=("$u"); diff -u "$dir/$u.service" "$SRC/$u.service" | sed 's/^/    /' || true ;;
      installed) ;;
      *) bad=1; diff -u "$dir/$u.service" "$SRC/$u.service" | sed 's/^/    /' || true ;;
    esac
  done
  return "$bad"
}

check_files() {
  local u
  for u in "${UNITS[@]}"; do
    [[ -f "$SRC/$u.service" && ! -L "$SRC/$u.service" ]] || die "repo unit $SRC/$u.service missing or not a regular file"
    [[ -f "$TARGET/$u.service" && ! -L "$TARGET/$u.service" ]] || die "installed unit $TARGET/$u.service missing or not a regular file"
  done
}

# unit_state: one line per unit, MainPID + effective ExecStart path/argv + NeedDaemonReload
unit_state() {
  local u pid exe ndr
  for u in "${UNITS[@]}"; do
    pid=$("$SYSTEMCTL" show -p MainPID --value "$u.service")
    exe=$("$SYSTEMCTL" show -p ExecStart --value "$u.service" | grep -o 'path=[^;]*; argv\[\]=[^;]*' || true)
    ndr=$("$SYSTEMCTL" show -p NeedDaemonReload --value "$u.service")
    echo "$u MainPID=$pid ExecStart=[$exe] NeedDaemonReload=$ndr"
  done
}

lock_backup_root() {
  mkdir -p "$BACKUP_ROOT"
  chmod 0700 "$BACKUP_ROOT"
  exec 9>"$BACKUP_ROOT/.lock"
  flock -n 9 || die "another install_base_units.sh run holds $BACKUP_ROOT/.lock"
}

# restore_units RUN_DIR UNIT...: before-image back over each live unit (cp -p keeps mode, owner and mtime),
# sha-verified against the run's SHA256SUMS. Prints failures; returns 1 if any.
restore_units() {
  local run=$1 u want failed=0
  shift
  for u in "$@"; do
    want=$(awk -v f="$u.service" '$2 == f { print $1 }' "$run/SHA256SUMS")
    if [[ -n "$want" && "$(sha "$TARGET/$u.service" 2>/dev/null || true)" == "$want" ]]; then
      echo "restored  $u.service (already the before-image)"; continue
    fi
    if cp -p "$run/$u.service" "$TARGET/$u.service" && [[ -n "$want" && "$(sha "$TARGET/$u.service")" == "$want" ]]; then
      echo "restored  $u.service"
    else
      echo "RESTORE FAILED $u.service: copy $run/$u.service to $TARGET/$u.service by hand" >&2; failed=1
    fi
  done
  return "$failed"
}

do_check() {
  check_files
  if preflight "$TARGET"; then echo "preflight PASS (read-only; nothing written)"; else die "preflight FAILED: see diffs above"; fi
}

do_apply() {
  local u run b written=() s_live s_repo
  check_files
  [[ -w "$TARGET" ]] || die "$TARGET not writable (run with sudo)"
  lock_backup_root
  run=$(mktemp -d "$BACKUP_ROOT/run-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")
  echo "run directory: $run"

  # 1. capture all five before anything else
  : > "$run/SHA256SUMS"
  for u in "${UNITS[@]}"; do
    b="$run/$u.service"
    [[ ! -e "$b" ]] || die "before-image $b already exists"
    cp -p -n "$TARGET/$u.service" "$b"
    [[ "$(sha "$b")" == "$(sha "$TARGET/$u.service")" ]] || die "before-image of $u.service does not match the installed file"
    echo "$(sha "$b")  $u.service" >> "$run/SHA256SUMS"
  done
  chmod 0444 "$run/SHA256SUMS"
  (cd "$SRC" && for u in "${UNITS[@]}"; do sha256sum "$u.service"; done) > "$run/SOURCE.SHA256SUMS"
  unit_state > "$run/state.before"

  # 2. exact preflight on the captured copies, all five, before any write
  if ! preflight "$run"; then
    echo "preflight FAILED" > "$run/RESULT"
    die "preflight FAILED: nothing written (before-images kept in $run)"
  fi
  if [[ ${#PENDING[@]} -eq 0 ]]; then
    echo "nothing to write: all five already equal the repo units" | tee "$run/RESULT"
    return 0
  fi
  for u in "${UNITS[@]}"; do   # nothing moved between capture and the first write
    [[ "$(sha "$TARGET/$u.service")" == "$(sha "$run/$u.service")" ]] || die "$u.service changed since capture; nothing written"
  done

  # 3. write; on any failure stop and restore what this run touched
  for u in "${PENDING[@]}"; do
    written+=("$u")
    s_repo=$(sha "$SRC/$u.service")
    s_live=$(sha "$TARGET/$u.service")
    if [[ "$s_live" == "$(sha "$run/$u.service")" ]] \
       && "$INSTALL" -m 0644 -o "$OWNER" -g "$GROUP" "$SRC/$u.service" "$TARGET/$u.service" \
       && [[ "$(sha "$TARGET/$u.service")" == "$s_repo" ]]; then
      echo "wrote     $u.service"
    else
      echo "WRITE FAILED $u.service: restoring ${written[*]} from $run (no daemon-reload)" >&2
      if restore_units "$run" "${written[@]}"; then
        echo "write failed at $u; restored ${written[*]}" > "$run/RESULT"; exit 1
      fi
      echo "write failed at $u; RESTORE FAILED" > "$run/RESULT"; exit 4
    fi
  done

  # 4. reload only after every write succeeded; never restart
  "$SYSTEMCTL" daemon-reload || { echo "daemon-reload FAILED; files written. Roll back: sudo bash $0 restore $run" >&2; exit 5; }
  unit_state > "$run/state.after"
  diff -u "$run/state.before" "$run/state.after" | sed 's/^/    /' || true
  if ! cmp -s <(sed 's/ NeedDaemonReload=.*//' "$run/state.before") <(sed 's/ NeedDaemonReload=.*//' "$run/state.after") \
     || grep -qv 'NeedDaemonReload=no$' "$run/state.after"; then
    echo "after daemon-reload: MainPID / effective ExecStart changed or NeedDaemonReload!=no (see $run/state.*)" >&2
    echo "Roll back: sudo bash $0 restore $run" >&2
    echo "installed ${PENDING[*]}; post-check FAILED" > "$run/RESULT"; exit 3
  fi
  echo "installed ${PENDING[*]}; effective ExecStart and MainPID unchanged" | tee "$run/RESULT"
  echo "Roll back if ever needed: sudo bash $0 restore $run"
}

do_restore() {
  local run=${1:-} u s_live
  [[ -n "$run" && -f "$run/SHA256SUMS" ]] || die "usage: restore RUN_DIR (a run directory with SHA256SUMS)"
  check_files
  lock_backup_root
  for u in "${UNITS[@]}"; do   # verify every before-image and every live file before any write
    [[ "$(sha "$run/$u.service")" == "$(awk -v f="$u.service" '$2 == f { print $1 }' "$run/SHA256SUMS")" ]] \
      || die "before-image $run/$u.service does not match its SHA256SUMS entry"
    s_live=$(sha "$TARGET/$u.service")
    [[ "$s_live" == "$(sha "$run/$u.service")" || "$s_live" == "$(sha "$SRC/$u.service")" ]] \
      || die "$TARGET/$u.service is neither the before-image nor the repo unit; nothing restored"
  done
  restore_units "$run" "${UNITS[@]}" || exit 4
  "$SYSTEMCTL" daemon-reload
  echo "restored all five from $run; daemon-reload done, nothing restarted"
}

case ${1:-check} in
  check) do_check ;;
  apply) do_apply ;;
  restore) do_restore "${2:-}" ;;
  *) die "usage: $0 [check|apply|restore RUN_DIR]" ;;
esac
