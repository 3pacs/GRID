#!/usr/bin/env bash
# Run the next queued idea through the intraday module factory, once (analysis/module_factory_queue.py).
#
# Meant for a scheduler: one call runs at most one queue entry and records it on the factory ledger, or does nothing
# when the queue is empty. The queue file is the one in this tree, so what runs is what was reviewed and released.
# Nothing here reads a database or the GRID env file.
#
# Required environment (no defaults: a wrong ledger or data folder must be a refusal, not a guess):
#   FACTORY_PYTHON      interpreter with the factory's dependencies
#   FACTORY_DATA_DIR    staged development data (holds MANIFEST.json)
#   FACTORY_LEDGER      factory ledger file           FACTORY_ANCHOR   its anchor file
#   FACTORY_OUT_ROOT    folder for run files and run output
# Optional:
#   FACTORY_QUEUE                       another queue file (default: this tree's docs/research/module-factory-queue.json)
#   FACTORY_OI_ARCHIVE, FACTORY_MACRO   frozen side inputs, for entries that name their hashes
#   FACTORY_QUEUE_LOG                   append the result line here as well as printing it
#   FACTORY_QUEUE_NOTIFY                executable called with the result line as its one argument, after a recorded
#                                       run or a refusal (not when idle); its failure never changes this script's exit
# Exit: 0 a run was recorded or nothing was queued; 2 refused before declaring; 75 another run holds the lock;
#       78 configuration missing; anything else is the factory's own failure (the ledger then holds an abandoned run).

set -u
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd -P)"

for name in FACTORY_PYTHON FACTORY_DATA_DIR FACTORY_LEDGER FACTORY_ANCHOR FACTORY_OUT_ROOT; do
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
exec 9>"${FACTORY_OUT_ROOT}/.queue.lock" || exit 78
if ! flock -n 9; then
    echo "[$(date -u +%FT%TZ)] module-factory-queue: another run holds the lock" >&2
    exit 75
fi

args=(run --data-dir "${FACTORY_DATA_DIR}" --ledger "${FACTORY_LEDGER}" --anchor "${FACTORY_ANCHOR}" --out-root "${FACTORY_OUT_ROOT}")
[[ -n "${FACTORY_QUEUE:-}" ]] && args+=(--queue "${FACTORY_QUEUE}")
[[ -n "${FACTORY_OI_ARCHIVE:-}" ]] && args+=(--oi-archive "${FACTORY_OI_ARCHIVE}")
[[ -n "${FACTORY_MACRO:-}" ]] && args+=(--macro "${FACTORY_MACRO}")

cd "${ROOT}" || exit 78
line="$(PYTHONPATH="${ROOT}" PYTHONDONTWRITEBYTECODE=1 "${FACTORY_PYTHON}" -m analysis.module_factory_queue "${args[@]}")"
rc=$?
if (( rc != 0 && rc != 2 )); then
    line="{\"ok\": false, \"failed\": \"module_factory_queue exit ${rc}\"}"
fi
stamped="[$(date -u +%FT%TZ)] module-factory-queue: ${line}"
echo "${stamped}"
[[ -n "${FACTORY_QUEUE_LOG:-}" ]] && echo "${stamped}" >> "${FACTORY_QUEUE_LOG}"
if [[ -n "${FACTORY_QUEUE_NOTIFY:-}" && -x "${FACTORY_QUEUE_NOTIFY}" && "${line}" != *'"idle": true'* ]]; then
    "${FACTORY_QUEUE_NOTIFY}" "${line}" >/dev/null 2>&1 || true
fi
exit "${rc}"
