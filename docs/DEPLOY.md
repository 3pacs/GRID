# GRID Deploy — canonical reference

**A merge to `main` is the deploy.** `.github/workflows/deploy.yml` runs on every push to `main`. `scripts/deploy.py`, described below, only copies files into two older checkouts and does not change what `grid-api` or `grid-hermes` serve. Ad-hoc `scp` calls are forbidden either way.

## How `main` reaches the services

1. `verify` runs the critical tests on a GitHub-hosted runner.
2. `deploy` builds the pushed commit in its own directory (`scripts/deploy_release_swap.sh`): dependencies, PWA build, `alembic upgrade head`. Only when all of it succeeds does `/data/grid_v4/grid_release` point at the new release; a failed build leaves the previous one live.
3. It restarts services onto that path and checks that each one runs the deployed commit (`scripts/deploy_verify_release_tree.sh`).

| Path | What it is | Services |
|---|---|---|
| `/data/grid_v4/grid_release` | The live release, repointed by `deploy.yml` | `grid-api` and `grid-hermes` on every push to `main`; `grid-coordinator`, `grid-goal-worker`, `grid-worker` and `astrogrid-api` too, when already active and running from it |
| `/data/grid_v4/grid_release.releases/<commit>` | One exact release, which a later deploy does not move | `grid-scheduler`, `grid-intelligence` and `grid-realtime`, each moved only by manual dispatch with `activate_*` and its acknowledgement |
| `/data/grid_v4/grid_repo` (also reached as `/home/grid/grid_v4/grid_repo`) | A separate checkout that `deploy.yml` never writes to | Units in `server_setup/` name it as their base `WorkingDirectory`; a `zz-release-worktree.conf` drop-in moves a service onto the release |
| `/data/grid_v4/astrogrid_dedup` | An older checkout, formerly the `grid-api` tree. Not a symlink to or from `grid_repo` | `astrogrid-api` and `astrogrid-learning` in `server_setup/` (base paths; on the server, a drop-in moves both onto the release) |

A base unit file is not proof of where a service runs. Check the running process: `systemctl show <unit> -p MainPID -p WorkingDirectory`, then `readlink /proc/<MainPID>/cwd`. See `docs/SERVER-SERVICES.md`.

## Systemd unit drift verifier

`scripts/verify_systemd_units.py` compares every `*.service` and `*.timer` in `server_setup/` against the live systemd state on the host it's run on. It checks the runtime-relevant keys (`WorkingDirectory`, `EnvironmentFile`, `ExecStart`, `ExecStartPost`, `User`, `Restart`, …) and prints a per-unit drift report.

```bash
# Run on grid-svr — exits 0 if repo == live, 1 if any drift
python3 scripts/verify_systemd_units.py

# Show a sudo-able patch to push repo state into live
python3 scripts/verify_systemd_units.py --fix-direction repo-to-live

# Capture live state back into the repo (when an operator hand-edited live)
python3 scripts/verify_systemd_units.py --fix-direction live-to-repo
```

**Canonical base paths for the `grid-*` units**: `WorkingDirectory=/home/grid/grid_v4/grid_repo` and `EnvironmentFile=/home/grid/grid_v4/grid_repo/.env`. The earlier `…/grid_repo/grid/` paths in four units were typos — `grid_repo/grid/` exists but contains only a vestigial `migrations/` subdir, not the canonical scripts. `grid-hermes`, `grid-coordinator`, `grid-worker` were already corrected in live by hand; `grid-assimilator` still drifts in live and needs a `daemon-reload + restart` to pick up the repo paths.

**Drop-ins:** the base path is not the live path for a service that `deploy.yml` manages. A drop-in sets its `WorkingDirectory`, in one of two ways:

- **The live link**, `/data/grid_v4/grid_release`: the services that a push to `main` restarts. `deploy.yml` writes `zz-release-worktree.conf` for `grid-api` and `grid-hermes`. An operator wrote it for `grid-coordinator` and `grid-worker`, and `zz-release-tree.conf` for `grid-goal-worker` and `astrogrid-api`; the deploy only restarts those four, and only while they already name the link. `grid-worker` is drained first: the deploy sends it `SIGUSR1`, which stops its claims, and restarts it only once its status file (`/data/grid/run/worker-status.json`, see `DrainControl` in `scripts/worker.py`) says no claimed job is still running. A job that has finished counts as running until the coordinator has its result, or says the job is no longer this worker's (`report_result`). This matters because the deploy restarts the coordinator first. The file names the worker by pid, boot id and process start time, and the restart goes ahead only while that drained process is still the unit's main process. The deploy signals that pid itself (`/bin/kill`, same user). A drain the deploy never ends (its runner died) ends in the worker after `GRID_WORKER_DRAIN_MAX_S` (1800 s). A worker with no such file (one started before the drain protocol existed), or one still running a job after `GRID_WORKER_DRAIN_TIMEOUT_S` (300 s), is resumed with `SIGUSR2` and left on its old tree; the deploy logs the restart as deferred. A deferred worker needs a restart by hand once it runs no job.
- **One exact release**, `/data/grid_v4/grid_release.releases/<commit>`: `grid-scheduler`, `grid-intelligence` and `grid-realtime`. Their `activate_*` step resolves the link once and writes that directory into `zz-release-worktree.conf`. For `grid-intelligence` and `grid-realtime`, `scripts/resolve_pinned_release.sh` does the resolving; the `grid-scheduler` step has its own inline checks. A later deploy moves the link but not these units, so the configured directory keeps naming the release the process runs. Being behind the live release is normal for them until the next activation.

## `scripts/deploy.py` — what it does

It writes to `grid_repo` and `astrogrid_dedup` only, for services that still run from one of them. `--restart` restarts `grid-api` in place, still on `grid_release`, and `--smoke` runs the script from `astrogrid_dedup`, so neither tests the files just copied as `grid-api` would serve them.

1. **Resolves local paths** relative to the repo root.
2. **Computes SHA256** of each local file.
3. **scps to `/tmp/grid_deploy_staging/` on the server**, one staged file per target.
4. **Verifies the staging-side hash** matches the local hash (catches network corruption).
5. **For each file × each tree:** atomically install via `cp → mv` into the target path, then re-read the file and verify the post-install SHA256 equals the local SHA256. Any mismatch = the operation failed; no silent drift.
6. **Records the run** to `.grid_backups/deploy_log.jsonl` with both per-file hashes, snapshot dir (if any), restart status, smoke-test status.

## Common usage

```bash
# Copy a single file to both checkouts with hash verify
python3 scripts/deploy.py api/routers/flows.py

# Deploy multiple files
python3 scripts/deploy.py api/routers/flows.py analysis/sector_map.py

# Deploy with pre-image snapshot (safety net for destructive waves)
python3 scripts/deploy.py --snapshot api/routers/flows.py

# Deploy + restart grid-api
python3 scripts/deploy.py --restart api/routers/flows.py

# Full flow: snapshot + restart + smoke test
python3 scripts/deploy.py --snapshot --restart --smoke api/routers/flows.py

# Deploy all staged-in-git files (great for commit-driven workflows)
python3 scripts/deploy.py --staged

# Dry run (show what would happen, touch nothing)
python3 scripts/deploy.py --dry-run api/routers/flows.py
```

## Exit codes

| Code | Meaning |
|---|---|
| 0 | All files deployed, both trees verified, (optional smoke test passed) |
| 1 | Local file not found |
| 2 | Remote write failed (scp, mkdir, or mv) |
| 3 | Post-install hash mismatch (drift detected, run halted) |
| 4 | Smoke test failed (deploy succeeded, service may be broken) |
| 5 | SSH connection failure |

## Snapshots

Passing `--snapshot` captures the pre-image of every target file into:

```
/data/grid_v4/_backups/deploy_YYYYMMDD_HHMMSS/
├── grid_repo/<relative path>
└── astrogrid_dedup/<relative path>
```

If a deploy later turns out to be broken, `ssh grid@... "ls /data/grid_v4/_backups/"` shows every timestamped snapshot so you can roll back with a single `cp`.

That is for this script's own file copies. To step the live release back, see "Going back to an older release" in `docs/SERVER-SERVICES.md`.

The full dual-tree tarball backup (for whole-repo rollbacks) lives at `/data/grid_v4/_backups/dual_tree_YYYYMMDD_HHMMSS/`.

## Agent prompts

Backend work ends with a pull request; the preamble in `docs/AGENT_PROMPT_TEMPLATE.md` says so. A task that does have to write to one of the two older checkouts uses this tool instead of its own `scp` + `ssh cp` boilerplate. Agent return-value contract (task #88) includes `deploy_hash_verified: bool` so the dispatcher can reject any agent that claims a successful deploy without running through `deploy.py`.

## What this fix does NOT address

- **The drift between the two older checkouts is NOT resolved.** They are separate trees and were never unified; `grid-api` left them for `grid_release` instead.
- **Legacy bash scripts.** `deploy_to_grid_svr.sh` still exists for the [[Trial Gem Hunter]] install flow; it's annotated as LEGACY and should not gain new deploy steps.
- **Non-file state.** This tool only writes files. For the live release, `deploy.yml` installs dependencies and runs the alembic [[migrations|migrations]].

## Related tasks

- TAF-2: `scripts/dispatch_agent.py` enforces this tool in every agent call
- TAF-5: `scripts/smoke_endpoints.sh` — called by `deploy.py --smoke`
- TAF-8: timestamped backups before destructive waves (`--snapshot` flag is the foundation)
