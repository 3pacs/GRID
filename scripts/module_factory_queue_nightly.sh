#!/usr/bin/env bash
# Run the next queued idea through the intraday module factory, once (analysis/module_factory_queue.py).
#
# Meant for a scheduler: one call runs at most one queue entry and records it on the factory ledger, or does nothing.
# The queue file must be the reviewed one: its sha256 is part of the scheduler's own configuration, and any other
# file is refused. Nothing here reads a database or the GRID env file.
#
# Serialization is the ledger's own lock, taken by the Python command before it opens the ledger
# (analysis/ledger_lock.py). This script holds no lock of its own, so two schedulers with different out roots on one
# ledger still meet at one lock.
#
# Required environment (no defaults: a wrong ledger, data folder or queue must be a refusal, not a guess):
#   FACTORY_PYTHON        interpreter with the factory's dependencies
#   FACTORY_DATA_DIR      staged development data (holds MANIFEST.json)
#   FACTORY_LEDGER        factory ledger file           FACTORY_ANCHOR   its anchor file
#   FACTORY_OUT_ROOT      folder for run files and run output
#   FACTORY_QUEUE_SHA256  sha256 of the reviewed queue file
#   FACTORY_DATA_MANIFEST_SHA256  sha256 of the approved stage's MANIFEST.json
#   FACTORY_CODE_SHA256   digest of the approved factory code (`status` prints it as code_sha256)
# Optional:
#   FACTORY_QUEUE                       the queue file (default: this tree's docs/research/module-factory-queue.json);
#                                       it is held to FACTORY_QUEUE_SHA256 like the default
#   FACTORY_OI_ARCHIVE, FACTORY_MACRO, FACTORY_VOLUME
#                                       frozen side inputs, for entries that name their hashes
#   FACTORY_QUEUE_LOG                   append the result line here as well as printing it
#   FACTORY_LEDGER_HEAD_SHA256          for a one-time run: the ledger head the run was approved on; any other head
#                                       is refused. A standing schedule cannot set it, since every run moves the head.
#   FACTORY_QUEUE_NOTIFY                executable called with one argument, a receipt of the run id and the ending
#                                       ("recorded", "held", "configuration refused" or "failed") and nothing from
#                                       the result. It is called for a
#                                       recorded run, a new hold, a configuration refusal or a failure, and never
#                                       twice running for the same line: not when idle, not for a hold already
#                                       reported ("repeat": true), not when another writer holds the lock. Its
#                                       failure never changes this script's exit.
# Exit: 0 a run was recorded or nothing was queued; 2 the queue is on hold (new or repeated); 75 another writer holds
#       the ledger's lock; 78 configuration; anything else is a failure of the command itself.

set -u
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd -P)"

for name in FACTORY_PYTHON FACTORY_DATA_DIR FACTORY_LEDGER FACTORY_ANCHOR FACTORY_OUT_ROOT FACTORY_QUEUE_SHA256 \
            FACTORY_DATA_MANIFEST_SHA256 FACTORY_CODE_SHA256; do
    if [[ -z "${!name:-}" ]]; then
        echo "[$(date -u +%FT%TZ)] module-factory-queue: ${name} is not set" >&2
        exit 78
    fi
done
if [[ ! -x "${FACTORY_PYTHON}" ]]; then
    echo "[$(date -u +%FT%TZ)] module-factory-queue: FACTORY_PYTHON is not executable" >&2
    exit 78
fi
mkdir -p "${FACTORY_OUT_ROOT}" || exit 78

args=(run --queue-sha256 "${FACTORY_QUEUE_SHA256}" --data-manifest-sha256 "${FACTORY_DATA_MANIFEST_SHA256}"
      --code-sha256 "${FACTORY_CODE_SHA256}" --data-dir "${FACTORY_DATA_DIR}" --ledger "${FACTORY_LEDGER}"
      --anchor "${FACTORY_ANCHOR}" --out-root "${FACTORY_OUT_ROOT}")
[[ -n "${FACTORY_LEDGER_HEAD_SHA256:-}" ]] && args+=(--ledger-head-sha256 "${FACTORY_LEDGER_HEAD_SHA256}")
[[ -n "${FACTORY_QUEUE:-}" ]] && args+=(--queue "${FACTORY_QUEUE}")
[[ -n "${FACTORY_OI_ARCHIVE:-}" ]] && args+=(--oi-archive "${FACTORY_OI_ARCHIVE}")
[[ -n "${FACTORY_MACRO:-}" ]] && args+=(--macro "${FACTORY_MACRO}")
[[ -n "${FACTORY_VOLUME:-}" ]] && args+=(--volume "${FACTORY_VOLUME}")

cd "${ROOT}" || exit 78
line="$(PYTHONPATH="${ROOT}" PYTHONDONTWRITEBYTECODE=1 "${FACTORY_PYTHON}" -m analysis.module_factory_queue "${args[@]}")"
rc=$?
case "${rc}" in
    0|2|75|78) ;;
    *) line="{\"ok\": false, \"failed\": \"module_factory_queue exit ${rc}\"}" ;;
esac
stamped="[$(date -u +%FT%TZ)] module-factory-queue: ${line}"
echo "${stamped}"
[[ -n "${FACTORY_QUEUE_LOG:-}" ]] && echo "${stamped}" >> "${FACTORY_QUEUE_LOG}"

last="${FACTORY_OUT_ROOT}/.last-notice"
if [[ -n "${FACTORY_QUEUE_NOTIFY:-}" && -x "${FACTORY_QUEUE_NOTIFY}" && "${rc}" != 75
      && "${line}" != *'"idle": true'* && "${line}" != *'"repeat": true'* ]]; then
    if [[ ! -f "${last}" || "$(cat "${last}")" != "${line}" ]]; then
        printf '%s\n' "${line}" > "${last}"
        # The notice says which run and how it ended. Nothing from the result leaves this host through it.
        run="no run"
        [[ "${line}" =~ \"run_id\":\ \"([A-Za-z0-9._-]+)\" ]] && run="${BASH_REMATCH[1]}"
        case "${rc}" in
            0) ending="recorded" ;;
            2) ending="held" ;;
            78) ending="configuration refused" ;;
            *) ending="failed" ;;
        esac
        "${FACTORY_QUEUE_NOTIFY}" "module-factory-queue: ${run}: ${ending}" >/dev/null 2>&1 || true
    fi
fi
exit "${rc}"
