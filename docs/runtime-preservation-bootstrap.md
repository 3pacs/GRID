# Release runtime preservation gate

The release swap now requires `/data/grid_v4/grid_release.releases/.runtime-preservation` before it builds or swaps a candidate. The file has exactly six lines:

```text
scheduler=/data/grid_v4/grid_release.releases/<immutable-running-scheduler-release>
recovery=/data/grid_v4/grid_release.releases/<immutable-pre-sequence-api-release>
scheduler_sha=<40-character-Git-SHA-of-scheduler-directory>
scheduler_tree=<40-character-Git-tree-of-scheduler-HEAD>
recovery_sha=<40-character-Git-SHA-of-recovery-directory>
recovery_tree=<40-character-Git-tree-of-recovery-HEAD>
```

The two directories must exist as canonical, direct children of the release root. Each must be a Git checkout whose HEAD and HEAD tree match the approved record, with no tracked-file changes; untracked runtime files may remain. The scheduler directory must also match the running `grid-scheduler` PID's resolved cwd, and the effective systemd `WorkingDirectory` must be that exact immutable directory. The script checks all of this while holding its deploy lock. It exits 5 before the build on a missing or invalid record, changed process, or mutable unit path. It retains both directories through every prune pass regardless of mtime, in addition to the candidate and immediate previous release.

Before the first automatic deploy, the release controller must obtain a **fresh** server-UTC bounded receipt: `readlink -f /data/grid_v4/grid_release`, a `find` inventory of the release root, `systemctl show grid-scheduler -p MainPID -p WorkingDirectory`, `/proc/<MainPID>/cwd`, Git HEAD in each release, API/Hermes process cwds and SHAs, on-disk scheduler unit/drop-ins, and Alembic version. Confirm the intended scheduler and recovery identities against that receipt. The historical #606/#624 receipt is not current authorization or a substitute for this check.

With a separate production configuration authorization, create the scheduler drop-in `zz-release-worktree.conf` with `WorkingDirectory=<resolved immutable running scheduler directory>`. Preserve the prior on-disk drop-in separately. Run `systemctl daemon-reload` **without restarting** the scheduler, then verify effective `WorkingDirectory` equals the immutable directory and the same PID, cwd, and SHA remain. Under the release lock, write the six-line record atomically (temporary file then rename) after rechecking the identities. Keep the pre-sequence API release as `recovery` through the full two-deployment sequence and acceptance window. If any identity is absent, outside the root, or different from the approved values, stop before merge.

An explicit `activate_scheduler=true` dispatch now writes the resolved immutable candidate release directory to the unit drop-in before the acknowledged restart. Once the activation verify steps pass, `scripts/deploy_refresh_runtime_preservation.sh` rewrites the record's scheduler fields under the deploy lock. It checks that the scheduler PID cwd and the effective `WorkingDirectory` are the new release, and that the release is a clean checkout of the deployed SHA. It keeps `recovery=` and its identity unchanged, re-verified, and keeps the previous record as `.runtime-preservation.bak-<UTC>`. On any mismatch it exits 5 without writing, so later deploys keep failing closed. (Before 2026-11-04 the record went stale after every activation and blocked the next deploy until it was rewritten by hand.) Changing `recovery=` is still a separate decision: update the record under the deploy lock and do not silently repurpose the old recovery path. `.previous-release` is only one-step metadata. Restoration requires a separate decision covering retained code identity, schema compatibility, writers, and process verification; this change performs no automatic rollback.

The weekly automatic activation (`.github/workflows/scheduler-weekly-activation.yml`, Sunday 02:00 UTC, approved by the owner on 2026-12-17) runs the same restart, verify and record-refresh steps against the live release's own HEAD, without building or swapping a release. It does nothing when the scheduler already runs the live release, and it refuses before any restart when the scheduler is stopped, a deploy left `.activation-in-progress` behind, the live release is not a descendant of the scheduler's commit, or the run reaches its decision outside Sunday 02:00–02:45 UTC (`scripts/scheduler_weekly_activation_plan.sh`). Any other activation still needs the manual dispatch with the acknowledgement.

Test on Linux with `bash tests/deploy/test_runtime_preservation.sh` and `bash tests/deploy/test_deploy_release_swap.sh`. Git Bash on Windows cannot run the `flock`-based integration tests faithfully.
