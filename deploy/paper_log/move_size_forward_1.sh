#!/usr/bin/env bash
# ============================================================
# Move-size forecast, forward test 1: the evening and morning run.
# Rules: docs/research/move-size-forward-1-protocol.md
#
# Runs from an immutable `git -c core.autocrlf=false archive` extraction of the merge commit at
# /data/grid/paper_log/code/<sha>/ (VERSION file = that sha), because the log refuses any other version of its code. The database
# session is read-only. Appends to the hash-chained log; no orders, no database writes, no promotion.
#
# NOT installed by anything in this repo. The owner's yes comes first, and all of it has to happen before 2027-02-01 09:30 New York.
#
#   1. From any checkout, see whether GRID's stored prices would carry the test (read only, writes nothing). It names the stocks with
#      too little history, to be backfilled first, and the sessions on which VIX came too late:
#        python -m scripts.move_size_forward check
#   2. Extract the merge commit, write VERSION, and save GitHub's record of the merge:
#        gh api repos/3pacs/grid/pulls/<N> > /data/grid/paper_log/move_size_forward_1.merge.json
#   3. Open the test, once. It runs the same check and refuses if it fails:
#        MOVE_SIZE_FORWARD_COMMAND=open /bin/bash /data/grid/paper_log/code/<sha>/deploy/paper_log/move_size_forward_1.sh
#   4. Crontab lines (user grid; grid-svr cron ignores CRON_TZ, so UTC). After the 20:05 New York price pull and before the nightly
#      backup at 03:30Z; then 07:50 or 08:50 New York, the last chance before the open. Both are safe to repeat:
#
#   15 2 * * *  /usr/bin/flock -n /tmp/paper-log-move-size-forward-1.lock /bin/bash /data/grid/paper_log/code/<sha>/deploy/paper_log/move_size_forward_1.sh >> /data/grid/paper_log/move_size_forward_1/job.log 2>&1  # GRID-CRON-move-size-forward-1
#   50 12 * * * /usr/bin/flock -n /tmp/paper-log-move-size-forward-1.lock /bin/bash /data/grid/paper_log/code/<sha>/deploy/paper_log/move_size_forward_1.sh >> /data/grid/paper_log/move_size_forward_1/job.log 2>&1  # GRID-CRON-move-size-forward-1
#
#   5. Have something look at MOVE_SIZE_FORWARD_COMMAND=status once a day. It exits 1 and names the sessions when the job has stopped.
#
#   If the exchange announces that it stays shut on a day it was due to open, save its notice and record it from the installed copy
#   before the next scheduled session opens. After that, or without a notice that names the day, the day counts as missing data, and
#   the model has no forecasts for about 22 sessions:
#        python -m scripts.move_size_forward closure --log-dir /data/grid/paper_log/move_size_forward_1 --session <day> \
#            --source <https address of the notice> --notice <the saved page> --checked-by <name>
#
# Uninstall: delete those lines. Never delete the log: it is the permanent record.
# ============================================================
set -euo pipefail

CODE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
LOG_DIR="/data/grid/paper_log/move_size_forward_1"
ENV_FILE="${GRID_ENV_FILE:-/home/grid/grid_v4/grid_repo/.env}"
VENV_PYTHON="${GRID_VENV_PYTHON:-/data/grid_v4/venv/bin/python}"
COMMAND="${MOVE_SIZE_FORWARD_COMMAND:-run}"

if [[ ! -s "${CODE_ROOT}/VERSION" ]]; then
    echo "$(date -u +%FT%TZ) refused: ${CODE_ROOT}/VERSION missing (run only from an installed archive)" >&2
    exit 1
fi
ARGS=("${COMMAND}" --log-dir "${LOG_DIR}")
case "${COMMAND}" in
    open) ARGS+=(--merge-receipt "${LOG_DIR}.merge.json") ;;
    run|status) ;;
    *) echo "refused: MOVE_SIZE_FORWARD_COMMAND is open, run or status" >&2; exit 1 ;;
esac

cd "${CODE_ROOT}"
set +u  # .env is not written for nounset
set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a
set -u
echo "$(date -u +%FT%TZ) move_size_forward_1 ${COMMAND}, code $(cat "${CODE_ROOT}/VERSION")"
PYTHONPATH="${CODE_ROOT}" "${VENV_PYTHON}" -m scripts.move_size_forward "${ARGS[@]}"
