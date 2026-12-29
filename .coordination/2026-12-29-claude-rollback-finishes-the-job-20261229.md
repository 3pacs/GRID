# 2026-12-29: going back to an older release restarts and checks the services

- Agent: Claude
- Branch: `claude/rollback-finishes-the-job-20261229`
- Base: `4613775b`

## What changed

- `deploy.yml`: new inputs `rollback_to` and `rollback_accept`. With `rollback_to` it skips the
  build, checks the older release, switches, and runs the deploy's own restart and verify steps
  against that commit. Normal deploys gain one warning-only report.
- `scripts/release_switch.py` (new): the comparison before a switch, the restart of services a
  deploy leaves alone, and the check of what each service runs afterwards.
- `scripts/deploy_release_rollback.sh`: `--switch <from> <to> <state> <services>`, used by the workflow.
  It refuses under the lock when a deploy record differs from the one that was checked. Without it the
  script behaves as before, and now says that it restarted nothing.
- `docs/SERVER-SERVICES.md`, `docs/DEPLOY.md`.

## What was verified

- `tests/test_release_switch.py`: the workflow steps as written, on real checkouts and real
  processes, with stand-ins for systemctl, sudo, curl and psycopg2.
- The comparison and the switch, back and forward, between GRID releases `8d253f3a` and `9e971750`
  against a local PostgreSQL 16.
- Nothing was run on the live server.

## What is left

- One live test, which needs the owner's own yes (issue #1110).
- grid-backlinker, grid-breaking-news, grid-extractor, grid-prefect-trust-scores and
  grid-surfacer-backfill still run releases from Nov 27 and Dec 9; the new report will name them.
