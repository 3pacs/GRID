### 2. Deployment — a merge to `main` ships the code

`.github/workflows/deploy.yml` runs on every push to `main`. It builds a release from the pushed commit, runs `alembic upgrade head`, points `/data/grid_v4/grid_release` at the new release, and restarts `grid-api` and `grid-hermes` on it (and `grid-coordinator`, `grid-goal-worker` and `grid-worker` when they already run from there). `grid-scheduler`, `grid-intelligence` and `grid-realtime` move only through a manual dispatch with its acknowledgement.

So backend work ends with a pull request. Do not write to `/data/grid_v4/grid_release`, and do not merge, release or restart: `AGENTS.md`, "Deployment and handoff", says who does.

`/data/grid_v4/grid_repo` and `/data/grid_v4/astrogrid_dedup` are two separate, older checkouts, not a symlink pair, and `deploy.yml` writes to neither. `scripts/deploy.py` copies files into those two only, so it changes nothing that `grid-api` or `grid-hermes` serves. Use it only when the task names a service that still runs from one of them (see `docs/DEPLOY.md`):

```bash
python3 scripts/deploy.py --snapshot path/to/file.py path/to/other.py
```

**Forbidden:** raw `scp`, `rsync`, `ssh cp`. They bypass hash verification + audit logging.
