#!/usr/bin/env bash
# Read-only: how many runs of the deploy workflow are queued or in progress.
# Used by the weekly grid-scheduler proof run
# (.github/workflows/scheduler-weekly-activation.yml) to tell whether the
# deployment state is moving while it reads the host.
#
# The proof run is not in the deploy concurrency group, on purpose: a
# concurrency group keeps one pending run, so a run that joins it can displace
# a deploy that is waiting. It therefore cannot hold deploys off. It asks
# instead, before and after its reads, and reports "busy / no proof" when the
# answer is not a plain 0 both times.
#
# Prints one integer on stdout: the number of the newest 30 deploy.yml runs
# whose status is not "completed" (queued, in progress, waiting, pending).
#
# Exit status: 0 with the number; 1 when the queue could not be read (no
# token, the API did not answer, or the answer was not the expected JSON).
# Callers treat a failure as "unknown", which is busy, never as 0.
#
# Environment: GH_TOKEN, GITHUB_REPOSITORY, and GITHUB_API_URL (default
# https://api.github.com). It only sends one GET.
set -euo pipefail

: "${GH_TOKEN:?GH_TOKEN is required}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
API="${GITHUB_API_URL:-https://api.github.com}"

curl --fail --silent --show-error --max-time 20 \
  -H "Authorization: Bearer ${GH_TOKEN}" \
  -H "Accept: application/vnd.github+json" \
  "${API}/repos/${GITHUB_REPOSITORY}/actions/workflows/deploy.yml/runs?per_page=30" |
  python3 -c '
import json
import sys

runs = json.load(sys.stdin)["workflow_runs"]
if not isinstance(runs, list):
    raise SystemExit("workflow_runs is not a list")
print(sum(1 for run in runs if run["status"] != "completed"))
'
