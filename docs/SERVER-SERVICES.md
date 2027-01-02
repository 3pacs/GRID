# GRID Server Services — Quick Reference

All services run on `grid-svr` (Tailscale: `100.75.185.36`, user: `grid`).

## Deploy Pipeline (grid-api)

`grid-api` is **not** manually deployed — every push to `main` runs `.github/workflows/deploy.yml`:

1. **`verify`** (runs on GitHub-hosted `ubuntu-latest`): starts Postgres, runs
   `tests/test_api.py` and `tests/test_pit.py`.
2. **`deploy`** (runs on the self-hosted `grid-svr` runner, only if `verify` passed or was
   skipped): builds the pushed commit in its own directory (`scripts/deploy_release_swap.sh`:
   dependencies, `cd pwa && npm ci && npm run build`, `alembic upgrade head`) and points
   `/data/grid_v4/grid_release` at it only when all of that succeeds. It writes a systemd drop-in
   (`/etc/systemd/system/grid-api.service.d/zz-release-worktree.conf`) pointing `grid-api`'s
   `WorkingDirectory` at `/data/grid_v4/grid_release` and restarts the service. It then
   verifies `/api/v1/system/health`, that the built PWA (`pwa_dist/assets/...`) is served,
   and that `/openapi.json` lists the `actor-network`, `gold/stream`, and
   `conviction/sweeps/latest` routes.

So the **live `grid-api` tree is `/data/grid_v4/grid_release`**, kept in sync with `main` by
this workflow — not the dev/source checkout at `~/grid_v4/grid_repo/grid/` referenced
elsewhere on this page. The manual start/restart commands below still apply to the other
services (Postgres, llama.cpp, Crucix, Hermes Operator, Coordinator, Worker), and to
`grid-api` only if you're intentionally bypassing the automated deploy (e.g. local
debugging on the server).

## Going back to an older release

Dispatch `.github/workflows/deploy.yml` on `main` with `rollback_to` set to the full commit of the
release to go to. It needs the owner's word, like any release. It builds nothing and runs no database
migration (the restarted services read and write as usual). It:

1. **Compares** the older release with the live one (`scripts/release_switch.py preflight`) and
   refuses, changing nothing, when switching files would leave a difference: database changes the
   older code does not know or needs and lacks (or an unreadable database), Python package files
   (all releases share the installed packages), services the usual restarts skip, or a deploy that
   never finished. The refusal prints the list and a code. Once each line has been checked, run it
   again with `rollback_accept=<code>`. The code is bound to that list, the database revision, the
   package files and the exact deploy records, so any change needs a new look and a new code.
2. **Switches** `/data/grid_v4/grid_release` under the deploy lock
   (`scripts/deploy_release_rollback.sh --switch`), after comparing once more. A deploy, a marker or
   anything else that changed in between makes it refuse.
3. **Restarts and checks** the same services as a deploy, each against the older commit.
4. **Moves the rest.** Another service set to the live path that ran the abandoned release is
   restarted too. One pinned to that release (grid-scheduler, grid-intelligence, grid-realtime)
   stays on it with a warning, as does one the deploy steps skip because it is disabled (a held
   grid-worker is never restarted without its drain), and one that already ran another release is named and left alone. The
   run fails unless every other service that was running is up on the older release. A grid-worker too
   busy to be drained fails it, for example; dispatch the same rollback again once it is idle. A
   service that died in the first try is listed in the second, and has to be started by hand or
   accepted as down.

The smoke job then runs against the older release, as after a deploy, but installs no packages.

It can go to the release before the live one, and forward again to the release it left (same
dispatch, with that commit), without a rebuild.

**The next merge deploys `main` again**, with whatever was rolled back. Hold merges, or merge a
revert first. A normal deploy of the abandoned commit itself can also refuse (exit 5) while a
service is pinned to its directory; use `rollback_to` to go forward to it.

Every normal deploy deletes old releases that nothing uses, so only the release before the live one is
sure to be there. A merge between going back and going forward can delete the release that was left.

Run by itself, `deploy_release_rollback.sh` only moves the link and restarts nothing.

Done live once, on 2027-01-02: `54c57c3d` to `b450d628`
([run](https://github.com/3pacs/GRID/actions/runs/53328668987)) and forward again
([run](https://github.com/3pacs/GRID/actions/runs/53329271016)). Each took under a minute, with the API
down for about 10 seconds. The two releases had no database or package difference.

After every deploy the workflow also warns about services set to the live path that still run an
older release. Nothing restarts those: that is a restart by hand.

## Deploy Path (grid-hermes)

**A push to `main` deploys Hermes too.** After the API check passes,
`.github/workflows/deploy.yml` points `grid-hermes` at `/data/grid_v4/grid_release`
(the same `zz-release-worktree.conf` drop-in as `grid-api`), restarts it if it is active and
enabled, and verifies the tree it runs. An operator's stop or disable is a hold and is left alone.

**The rest of this section is history: how it worked before that step was added
(#487 and #490 shipped without running; see the comment above "Restart grid-hermes" in
the workflow).** Hermes then ran from its own checkout, and merging did not deploy it.

Verified read-only on 2026-09-11 (ops-exec runs
[34549441175](https://github.com/3pacs/GRID/actions/runs/34549441175) and
[34550741131](https://github.com/3pacs/GRID/actions/runs/34550741131)):

| Fact | Value |
|---|---|
| `WorkingDirectory` | `/home/grid/grid_v4/grid_repo` — a symlink to `/data/grid_v4/grid_repo` |
| `EnvironmentFile` | `/home/grid/grid_v4/grid_repo/.env` |
| `ExecStart` | `/usr/bin/python3 scripts/hermes_operator.py` |
| `/proc/<MainPID>/cwd` | `/data/grid_v4/grid_repo` |

Interpreter since 2026-11-04: `/data/grid_v4/grid_venv-314/bin/python` (CPython 3.14), set by the `py314.conf`
drop-in from `deploy/python314/cutover.sh`; the base units in `server_setup/` name the same interpreter. The
`/usr/bin/python3` above is the OS's 3.10, which GRID no longer runs on. Verified read-only on 2026-12-03:
`readlink /proc/<MainPID>/exe` for grid-api and grid-hermes is `cpython-3.14.9/bin/python3.14`. Install those five
base units with `deploy/python314/install_base_units.sh` (`check`, then `apply`; `restore RUN_DIR` rolls back): it
captures all five, refuses any difference beyond the interpreter swap and its comment, keeps a unique before-image per
run, restores on a partial write, and only daemon-reloads (no restart).

Note this is `…/grid_repo`, **not** `…/grid_repo/grid/` as older rows on this
page say.

Hermes updates its own tree from inside its cycle via
`scripts.hermes_operator.git_pull()`, which runs `git pull --ff-only origin main`
(see `tests/test_hermes_git_pull.py`). Two things follow, and both bite:

1. **`--ff-only` refuses once the tree carries local commits.** As of
   2026-09-11 the Hermes tree was **60 commits ahead of its last-known
   `origin/main`, 0 behind**, with several local `Merge /data/grid_v4/grid_release`
   commits and a dirty working tree. `HEAD` is not an ancestor of `origin/main`,
   so the self-pull cannot advance it — silently, since a refused pull is logged
   at `warning` and the cycle carries on.
2. **A pulled tree is not a running tree.** The process imports its modules at
   start, so new code only takes effect on `systemctl restart grid-hermes`.

**Getting a Hermes-side change live therefore took an operator**, in this order:

```bash
# 1. Reconcile the tree. This is an operator decision — the local commits and
#    the dirty working tree must be dealt with by hand. Do NOT blind-reset it:
#    those merges may carry changes that exist nowhere else.
cd /data/grid_v4/grid_repo && git status -sb && git log --oneline origin/main..HEAD

# 2. Once HEAD is an ancestor of origin/main again:
cd /data/grid_v4/grid_repo && git pull --ff-only origin main

# 3. Restart so the process picks up the new modules.
sudo systemctl restart grid-hermes

# 4. Confirm the cycle's resolution step is actually running.
journalctl -u grid-hermes -f | grep -iE 'Resolution|Resolver'
```

## Deploy Path (grid-scheduler)

A merge to `main` does **not** move `grid-scheduler`. It runs from one fixed release
directory (a `zz-release-worktree.conf` drop-in names it) and keeps running that release
until an activation restarts it onto the live one.

- **Manual, the only way today:** dispatch `.github/workflows/deploy.yml` with
  `activate_scheduler=true` and `acknowledge_scheduler_interruption=true`. The restart
  interrupts whatever the scheduler is running; the comments in that workflow say why it
  is gated.
- **Weekly, proof-only** (one automatic activation was approved by the owner on
  2026-12-17): `.github/workflows/scheduler-weekly-activation.yml`, Sunday 02:00 UTC. It
  builds and swaps nothing. Each run plans (a no-op when the scheduler's working directory
  already is the live release), then checks the UTC window, the live release and commit,
  the scheduler PID, the activation marker, the gate script and the idle proof, and writes
  what a restart run would have done to the job summary. **It restarts nothing.**
  It is **not** in the deploy concurrency group (`deploy-grid-release`): a run that joins
  that group can displace a deploy waiting in it. It has a group of its own and cannot
  hold deploys off, so it asks instead. When a deploy run is queued or in progress, the
  deploy queue cannot be read, the activation marker is present, or the live link or its
  commit changes between two reads, the run reports **"busy / no proof"** and succeeds.

To see where the scheduler runs: `systemctl show grid-scheduler -p MainPID -p
WorkingDirectory`, then `readlink /proc/<MainPID>/cwd` against
`readlink -f /data/grid_v4/grid_release`. The weekly run's job summary says the same.

### Why the weekly run does not restart yet

Nothing the scheduler exposes proves that no job is running:

| Signal | Why it is not proof |
|---|---|
| The service log (what the manual path prints before the acknowledgement) | It shows what already happened. A completion line does not show that nothing started after it. |
| `pull_log` rows with status `RUNNING` | Only pullers run through `PullContext` write one. Worker-thread jobs write a single row at completion, the candle cleanup and the TPS refresh write none, a killed process leaves its `RUNNING` row behind, and another service writes to the same table under the same node name. |
| `scheduler_last_run.json` | Dates of completed monthly and annual runs only. |
| The clock | Start times are registered; durations are not. One job runs every 6 hours counted from process start, so it has no fixed time at all. |

A schedule event is not such a signal either. So restarts stay off until a reviewed change
does both of these in the workflow file: sets `ACTIVATION_MODE` to `restart`, and sets
`IDLE_PROOF_SCRIPT` to a script that proves the scheduler's jobs are idle or drained (for
example a signal the scheduler itself holds while any job runs and that cannot outlive
the process). Either one alone restarts nothing. Both are constants pinned by
`tests/test_scheduler_weekly_activation.py`; there is no repository variable to flip.
A step in the workflow also fails any mode but proof-only, because the job is not
serialized with deploys. The change that enables restarts owns three decisions: how a
restart run is serialized with deploys, a reliable drain signal, and the time window.

When restarts are on, a refusal before the first write is a failed run with zero changes,
and nothing is retried. The script takes back only its own drop-in write, and only if the
second check refuses before the restart is issued. After a restart nothing is undone.

### grid-scheduler's registered jobs (UTC)

From `ingestion/scheduler.py` (`start_scheduler`); the host clock is UTC. New York slots
are shown for winter (UTC-5); in summer they are one hour earlier.

| When | Job |
|---|---|
| Every day 05:15, 05:35 | yfinance morning slot, ETF flows (both act only after a US session) |
| Every day 06:00, 06:30, 09:00 | monthly extended, annual and monthly BLS checks (each acts once per period) |
| Every day 10:00, 11:00 | TPS refresh |
| Every day 14:30 (09:30 New York), 16:00, 20:00, 22:00 | daily pulls; 20:00 also the Binance daily close |
| Mon–Fri 20:00 | daily pull group |
| Mon–Fri 23:15 | flow materialization (worker thread) |
| Tue–Sat 01:05 (Mon–Fri 20:05 New York) | Tiingo prices (worker thread) |
| Sun 02:00 | realtime-candle cleanup |
| Sun 03:00 | weekly pull group (no catch-up if interrupted) |
| Sun 10:00 | weekly SEC velocity |
| Every 6 hours from process start | business-news analysis (no fixed time) |

The longest stretches with no registered start: Sun 22:00 → Mon 05:15 (7 h 15), Tue–Sat
01:05 → 05:15 (4 h 10; 5 h 10 in summer), Sat 22:00 → Sun 02:00 (4 h) and every day
16:00 → 20:00 (4 h). A gap between start times is not an idle scheduler: it says nothing
about how long the job before it runs.

## Resolver Catch-Up Runbook

`resolved_series` is the PIT table every analytical surface reads. Its per-cycle
writer is Hermes cycle step 3b (`_run_resolution_step` →
`Resolver.resolve_pending`), which covers a 2-day window narrowed by a
watermark. Recovering a *gap* is a separate, operator-run job: walk the backlog
in bounded chunks of `raw_series.pull_timestamp`.

```bash
cd /data/grid_v4/grid_release

# Calibrate on ONE day first — every phase runs, nothing is written.
python -m normalization.resolver --since 2026-04-04 --until 2026-04-05 \
    --chunk-days 1 --workers 8 --dry-run

# Then write. Idempotent: re-running a chunk hits
# ON CONFLICT (feature_id, obs_date, vintage_date) DO NOTHING.
python -m normalization.resolver --since 2026-04-04 --until 2026-04-18 \
    --chunk-days 1 --workers 8
```

**Use `--chunk-days 1` for the backlog.** A historical window costs far more
than a recent one of the same width: the rolling 2-day window's distinct-series
scan is 2.2 s (index scan on `idx_raw_series_pull_timestamp`, buffers
half-cached), but a 7-day window five months back did not finish inside the
resolver's own 600 s statement timeout — `raw_series` is ~1.93 B rows and an old
week is a cold, scattered heap read. Widen only when a dry run shows headroom.

Run it in slices that fit inside the ≤ 25-minute `ops-exec` budget rather than
one long invocation. A chunk that fails is recorded with its date range and the
walk continues; the summary's `failed_ranges` lists exactly what to retry, and
the CLI prints a ready-to-paste retry line per failure. Because every insert is
`ON CONFLICT … DO NOTHING`, re-running an overlapping range is always safe.

## Services (Boot Order)

| # | Service | Port | Process | Location |
|---|---------|------|---------|----------|
| 1 | **PostgreSQL 14** (no TimescaleDB) | 5432 | Host cluster `14/main`, database `griddb` | See [server-config.md](server-config.md), "Database". `docker-compose.yml` (`grid_db`, PostgreSQL 15 + TimescaleDB) is for local development |
| 2 | **llama.cpp (Qwen3.8-27B, RTX 3090)** | 127.0.0.1:18081 | `grid-hermes-3090-oracle.service` (`llama-server`, CUDA) | `/data/fleet-software/llama.cpp/v0.4.0/build/bin/llama-server` (`100.75.185.36:8086` is `grid-oracle-forward-z4.socket`, a proxy to gridz4, not this GPU) |
| 3 | **Crucix** | 3117 | Node.js app | `~/grid_v4/Crucix/` (has own `.env`) |
| 4 | **GRID API (uvicorn)** | 8000 | `grid_venv-314/bin/python -m uvicorn api.main:app` | `/data/grid_v4/grid_release` (deployed tree — see [Deploy Pipeline](#deploy-pipeline-grid-api) below) |
| 5 | **Hermes Operator** | — | `grid_venv-314/bin/python scripts/hermes_operator.py` | `/data/grid_v4/grid_release` (see [Deploy Path (grid-hermes)](#deploy-path-grid-hermes)) |
| 6 | **Compute Coordinator** | 8100 | `uvicorn scripts.compute_coordinator:app` | `~/grid_v4/grid_repo/grid/` |
| 7 | **Compute Worker** | — | `grid_venv-314/bin/python scripts/worker.py` | `~/grid_v4/grid_repo/grid/` |

## Start Commands (Manual)

```bash
# 1. Database (auto-restarts via Docker)
cd ~/grid_v4/grid_repo/grid && docker compose up -d

# 2. llama.cpp (RTX 3090) is a systemd unit, not a manual script. Do not run
#    scripts/start_llamacpp.sh: it starts the retired :8080 server (see
#    "Retired: grid-llamacpp on :8080" below).
sudo systemctl start grid-hermes-3090-oracle

# 3. Crucix
cd ~/grid_v4/Crucix && node server.mjs &
# (verify: curl -s http://localhost:3117)

# 4. GRID API (bypasses the deploy.yml-managed systemd drop-in — see Deploy Pipeline above)
cd /data/grid_v4/grid_release && python3 -m uvicorn api.main:app --host 0.0.0.0 --port 8000 &

# 5. Hermes Operator (autonomous daemon)
cd ~/grid_v4/grid_repo/grid && python3 scripts/hermes_operator.py &
```

## Health Checks

```bash
pg_isready -U grid -d griddb                           # PostgreSQL
curl -s localhost:18081/health                          # llama.cpp, RTX 3090 (grid-hermes-3090-oracle)
curl -s localhost:3117                                  # Crucix
curl -s localhost:8000/api/v1/system/health             # GRID API
ps aux | grep hermes_operator                           # Hermes Operator
```

## Stop Commands

```bash
kill $(pgrep -f uvicorn)                  # GRID API
sudo systemctl stop grid-hermes-3090-oracle  # llama.cpp (RTX 3090)
kill $(pgrep -f hermes_operator)          # Hermes Operator
kill $(pgrep -f "node.*Crucix")           # Crucix
cd ~/grid_v4/grid_repo/grid && docker compose down  # PostgreSQL
```

## Restart All

```bash
kill $(pgrep -f uvicorn) $(pgrep -f hermes_operator) 2>/dev/null
cd ~/grid_v4/grid_repo/grid && docker compose up -d
sleep 2
sudo systemctl restart grid-hermes-3090-oracle   # llama.cpp (RTX 3090); never start_llamacpp.sh
sleep 5
cd /data/grid_v4/grid_release && python3 -m uvicorn api.main:app --host 0.0.0.0 --port 8000 &
sleep 3
cd ~/grid_v4/grid_repo/grid && python3 scripts/hermes_operator.py &
```

## Gemma Micro Models (CPU, ports 8082-8085)

| # | Service | Port | Model | Purpose |
|---|---------|------|-------|---------|
| 8 | **grid-micro-classifier** | 8082 | `gemma-4-e4b-signal-classifier.gguf` | Signal domain/urgency classification |
| 9 | **grid-micro-narrator** | 8083 | `gemma-4-e4b-anomaly-narrator.gguf` | One-line anomaly summaries |
| 10 | **grid-micro-extractor** | 8084 | `gemma-4-e4b-edgar-extractor.gguf` | Structured SEC filing extraction |
| 11 | **grid-micro-mapper** | 8085 | `gemma-4-e4b-knowledge-mapper.gguf` | Wiki-style knowledge entries with [[backlinks]] |

All run on CPU (`CUDA_VISIBLE_DEVICES=`), 4 threads each. Models at `/data/models/micro/`.

```bash
# Health check all micro models
for p in 8082 8083 8084 8085; do echo -n "Port $p: "; curl -s localhost:$p/health | head -c 50; echo; done
```

## Systemd Services

Service files in `server_setup/` — install with:
```bash
sudo cp server_setup/grid-*.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable grid-db grid-api grid-hermes grid-crucix \
  grid-micro-classifier grid-micro-narrator grid-micro-extractor grid-micro-mapper
sudo systemctl start grid-db grid-crucix grid-api grid-hermes \
  grid-micro-classifier grid-micro-narrator grid-micro-extractor grid-micro-mapper
```

## Retired: `grid-llamacpp` on :8080 (2026-09-10)

`grid-llamacpp.service` ran `Qwen3.6-27B-Q4_K_M.gguf` with `LLAMACPP_NGL=0` —
CPU-only inference holding **17.9 GB of RAM**. It was also the only thing GRID
ever asked for embeddings, via `HYPERSPACE_BASE_URL` defaulting to
`http://localhost:8080/v1`; llama-server was never started with `--embeddings`,
so every one of those calls returned **HTTP 501** and the unit's journal
contained nothing else.

The operator's directive of 2026-09-10 — *"there should be no CPU-only Qwens —
use another machine on the tailnet"* — retired it:

```bash
sudo systemctl disable --now grid-llamacpp
```

`server_setup/grid-llamacpp.service` was deleted from the repo so a future
`cp server_setup/grid-*.service` cannot resurrect it. **Do not recreate it.**
GPU inference is unaffected — it lives on :8086 behind the :8081 shim.

The host copy was not removed. Checked read-only on 2026-11-06:
`/etc/systemd/system/grid-llamacpp.service` (dated Jul 13) is still installed,
`UnitFileState=disabled`, `ActiveState=inactive`. The same holds for
`grid-llamacpp-batch.service` and `grid-llamacpp-oracle.service`. "Deleted"
above means the repo copy only. Removing the host files is an operator
decision; until then, keep them out of every `systemctl restart` line.

Where its traffic went:

| Old consumer of :8080 | Now |
|---|---|
| Embeddings (`hyperspace/embeddings.py`) | `llm.router.embed()` → `EMBED_PROVIDER_CHAIN` (gridz4 → koala → z400 → grid-svr Ollama, all `nomic-embed-text`) |
| `gemma` provider (`GEMMA_BASE_URL`) | Removed from every `_fallback_chain`; it had been `GEMMA_ENABLED=false` and dead already |
| Chat/REASON | Unaffected — `LLAMACPP_BASE_URL` already pointed at the RTX 3090 (`:8086`), not `:8080` |

### Embedding nodes — reachability probed 2026-09-10

| Node | Endpoint | State | Role |
|---|---|---|---|
| gridz4 | `gridz4:11434` | active, direct | **primary** — the "another machine on the tailnet" |
| koala | `koala:11434` | **offline, last seen 48d ago** | in chain, resumes automatically if it returns |
| z400 | `z400:11434` | **not a tailnet peer** | in chain, resumes automatically if it returns |
| grid-svr | `localhost:11434` | active | last resort — shares the RTX 3090 with the chat model |

`redbox:11434` has no Ollama (it serves llama.cpp on `:8080`); `ocr-node` and
`panda` have been offline 31 and 18 days.

Note `ollama_z4` (gridz4 **:11434**, Ollama) is a different daemon from
`llamacpp_z4` (gridz4 **:8080**, llama.cpp). Both live on gridz4.

Embedding health check:

```bash
# primary
curl -s -m 10 http://gridz4:11434/api/embeddings \
  -d '{"model":"nomic-embed-text","prompt":"probe"}' | head -c 80
# last resort
curl -s -m 10 http://localhost:11434/api/embeddings \
  -d '{"model":"nomic-embed-text","prompt":"probe"}' | head -c 80
```

## Public Access (Cloudflare Tunnel)

| Item | Value |
|------|-------|
| Domain | `grid.stepdad.finance` |
| Tunnel ID | `78b96513-f55f-42e0-a9ff-1915941e92cb` |
| Config | `/etc/cloudflared/config.yml` |
| Service | `cloudflared.service` (systemd, auto-starts on boot) |
| DNS | CNAME `grid` → `78b96513-f55f-42e0-a9ff-1915941e92cb.cfargotunnel.com` |
| Nameservers | Cloudflare (set in Namecheap) |

No port forwarding needed. Traffic flows: User → Cloudflare → tunnel → localhost:8000.

## Key Paths

| Item | Path |
|------|------|
| Repo (dev/source, pushed to `main`) | `~/grid_v4/grid_repo/grid/` |
| Repo (live `grid-api` tree, see [Deploy Pipeline](#deploy-pipeline-grid-api)) | `/data/grid_v4/grid_release` |
| Crucix | `~/grid_v4/Crucix/` |
| Crucix latest.json | `/data/grid_v4/Crucix/runs/latest.json` |
| GGUF Model (RTX 3090) | Qwen3.8-27B Ollama blob named in `grid-hermes-3090-oracle.service` (`--model`) |
| llama-server binary | `/data/fleet-software/llama.cpp/v0.4.0/build/bin/llama-server` |
| API logs | `/data/grid/logs/api.log` |
| Cron logs | `~/grid_v4/logs/cron/` |
| .env | `~/grid_v4/grid_repo/grid/.env` |
| DB credentials | `grid` / `$GRID_DB_PASSWORD` (see ~/.pgpass / .env on grid-svr) / `griddb` on localhost:5432 |

## Celestial/Astro Ingestion

Not a separate service. Five pullers run inside the scheduler (started by GRID API):
- `ingestion/celestial/lunar.py` — Lunar phases
- `ingestion/celestial/vedic.py` — Vedic/Jyotish astrology
- `ingestion/celestial/planetary.py` — Planetary aspects/retrogrades
- `ingestion/celestial/solar.py` — Solar activity/geomagnetic
- `ingestion/celestial/chinese.py` — Chinese calendar cycles

All compute deterministic features from pure math — no external APIs needed.

## yfinance captures (grid-scheduler)

The yfinance-only slot is registered every day at **05:15 UTC**. It runs only
when the previous UTC calendar day was a US trading session (Friday is
captured on Saturday; Sunday and the day after a closed session skip). The
domestic slots remain 13:30, 16:00, 20:00 and 22:00 UTC. Fixed **13:30 UTC is
09:30 EDT or 08:30 EST**. These slots retain raw snapshots; none promises an
exchange-opening print. The provider's daily-bar Open seen next morning is
a later observation of that field, not an observation made at market open.

For generic supported US-listed 2026 daily series, policy eligibility waits
until the next New York midnight (04:00 UTC in EDT, 05:00 UTC in EST). SPY
close preserves `spy_close_v1` / `post_utc_day_end_v1`, which waits until the
next **UTC midnight**. Crypto's explicit UTC-day policy includes weekends;
unsupported session policies remain UNKNOWN. Eligibility under any of these
policies does not certify provider finality. Raw snapshots can remain
INCOMPLETE or UNKNOWN and are distinct from qualified-close selection.

Scheduled yfinance windows are computed at call time from the last completed
session minus three calendar days. The separate SPY close-only fallback is
bounded by the existing four-calendar-day lookback and runs only when that
completed session is omitted from the requested window. Window inclusion
and an aggregate SUCCESS do not attest that a qualified target close exists.
The `YFinance_Daily` receipt preserves classification detail and appends
`slot_utc`, `purpose`, and intended `target_session`. A separate
`YFinance_Completed_SPY_Close` receipt reports the fallback's own outcome
(or SKIPPED when no fallback is requested); its rows and outcome do not alter
the main classification or freshness decision. These receipts add attribution,
not a repair for writer refusal classification; the #853 writer counter
repair remains a separate dependency.

The **05:15 UTC slot overlaps the documented 03:30–10:30 UTC backup window**.
Its impact requires operator assessment before activation. No schedule change
is implied here. A release exactly 90 minutes late is allowed; a release more
than 90 minutes late skips. This is a pre-start lateness guard, not a runtime
budget. The scheduler does not replay every missed firing; the next eligible
slot uses its call-time window, with no guarantee beyond the bounded lookback.

## Flow Materialization (grid-scheduler)

`ingestion/flow_materializer.py::sync_all` (insider_trades, congressional_trades, dark_pool_weekly, etf_flows, junction_point_readings, which the flows API reads) has other callers in source: grid-hermes's daily-intel `flow_materialize` task (held, and not running while grid-hermes is off) and a host systemd unit, `grid-flow-materializer.timer` (every 30 min, oneshot from the old checkout `/home/grid/grid_v4/grid_repo` at `5facbdf0`; documented in `docs/handoffs/2026-09-20/fable-hermes-daily-intel-resumable.md`, not tracked under `server_setup/`). Historical operator receipt **2026-10-19T06:53Z** reported it **LIVE** (enabled and active, last run 06:30:56Z SUCCESS). That is a dated observation, not a current-state verification; if still enabled, it keeps writing old-code, old-semantics rows every 30 minutes. `grid-scheduler` now also registers `run_flow_materialize_daily` weekdays at 23:15 UTC (after the 22:00Z domestic slot, outside the 03:30-10:30Z backup window). It has the same lateness guard as `run_daily_pulls`, a 60 s wait budget (the Hermes SQL-task budget) on a worker thread; timeout records FAILED and lets the scheduler loop continue, but does not cancel the worker or its writes. The worker retains its advisory lock until it finishes. Timeout and worker-exception receipts record unknown (`NULL`) rows because earlier per-table transactions may already have committed and a timed-out worker can keep writing. Deployed `pull_log.rows_inserted` nullability remains a schema verification gate. Uncertain advisory-lock acquisition or failed release invalidates the backend before closing its SQLAlchemy wrapper; if invalidation fails, cleanup attempts pool detachment and logs any unconfirmed discard. Normal pool return alone does not release a session advisory lock. The job also has a session-level Postgres advisory lock (`FLOW_MATERIALIZE_ADVISORY_LOCK_KEY`) held for the whole run (another holder means a "SKIPPED" receipt), and a `pull_log` receipt (`puller_name = 'FlowMaterialize_Daily'`; status, total rows, per-table counts and per-table errors in `error_message`). The lock only coordinates callers that take the same key; the old-checkout timer takes none, so **activation precondition: disable `grid-flow-materializer.timer` (`sudo systemctl disable --now grid-flow-materializer.timer`) in the same change window as the scheduler release**, (an operator step, not part of the scheduler release itself) or the two code versions will keep writing the same tables. Activation needs a grid-scheduler release/restart.

## SEC earnings collector and E2 scoreboard (host timers)

Owner: the Claude D-track session, named by Anik on 2026-11-25. The owner answers for the facts below.
Any change to a unit, timer, wrapper, env file or scorer version is a proposal to Anik, reviewed by Codex.
Facts verified read-only on 2026-11-25 around 03:10Z. Each is a dated observation, not a guarantee.

### `grid-earnings-events` (SEC filings + earnings transcripts)

- **Schedule:** `grid-earnings-events.timer`, `OnCalendar=*-*-* 06:00:00 UTC`, `Persistent=true`. The `.service` is a
  `User=grid` oneshot; it shows "disabled" because only the timer is enabled. A run takes about 5-10 minutes.
- **What runs:** host script `/usr/local/bin/grid-earnings-events.sh` (not tracked in this repo). It runs from
  `/data/grid_v4/grid_release` on `grid_venv-314`, loads `.env` from the old `grid_repo` checkout (#1242), and
  calls `python -m ingestion.earnings_events_puller --days-back 14 --av-max-calls 25`. Log:
  `/var/log/grid-earnings-events.log`, one `START` / `END rc=N` line pair per run.
- **Writes:** the `earnings_events` table on griddb only: 10-K / 10-Q / 8-K(/A) / 20-F / 40-F rows with SEC `items`,
  plus AlphaVantage transcripts. It does **not** write the company-documents archive (`ingestion/company_documents.py`).
  That archive has one writer, `scripts/ingest_company_document.py --archive`, which is run by hand. No
  primary post-commit readback receipt is produced anywhere, which is the input #1424's diagnostic expects.
- **Loaded code:** release tree at `b2629045` (equal to `origin/main` at the check). The `ingestion/earnings_events_puller.py`
  blob is `3ac71a55`, the same as main.
- **Last success:** the last 7 runs (2026-11-18 .. 2026-11-24) all ended `rc=0`. The latest was 2026-11-24T06:05:10Z (52 new filings).
- **Availability clock:** GRID ingest time, not SEC acceptance. An 8-K accepted after the close (about 21:05Z) reaches
  GRID about 9 h later, before the next open. One accepted before the open reaches GRID only after that session.

### `grid-e2-scoreboard` (E2 forward scoreboard, `evals/e2`)

- **Schedule:** `grid-e2-scoreboard.timer`, 15:00 and 23:15 UTC. Installed from
  `deploy/systemd/grid-e2-scoreboard.{service,timer}.template` on 2026-10-02 (timer file date). Drop-in `py314.conf`.
- **What runs:** `User=grid`, `WorkingDirectory=/data/grid_v4/grid_release`,
  `python -m evals.e2 run --board-dir /data/grid/evals/e2_scoreboard ...`. It reads the S10 forward log and the
  GEX-levels v1 paper log read-only and opens no database connection. `ExecStopPost` runs `scripts/e2_witness_sync.sh`,
  which commits the new anchor lines from a dedicated vault clone that only this job writes
  (`05-GRID/Paper-Log/e2/e2_scoreboard_e2-v1.anchors.jsonl`).
- **Writes:** `e2_scoreboard_e2-v1.jsonl` (append-only, hash-chained), its anchors, and the views `SCOREBOARD.md` /
  `latest_snapshot.json` in the board dir.
- **Version:** `e2-v1`, cost model `e2-costs-v1`. The E2 code last changed at `d00a24ab` (2026-10-01).
- **Last success:** 2026-11-24 23:15Z (`Result=success`). Vault witness commits land twice daily.
- **Known gap:** `e2-costs-v1` has no options class, which D0 §6.3 requires before D3 can score D2 through E2. The
  class is implemented as the sibling release `e2-v2` (`evals/e2v2/`, cost model `e2-costs-v2`; draft, merge
  pending). It has no ledger writer and no `run` command. This job does not use it: it stays `e2-v1` with
  `e2-costs-v1`. Pointing any scoreboard job at v2 is a scorer-version change and an owner proposal. See
  `docs/research/e2-options-cost-class-proposal-v0.md`.

## Forward D1 producers (host timers)

GRID #1129, plan §6 items 4, 5 and 6. Templates in `deploy/systemd/`. Installing them is the owner's approval of each
item: items 4 and 5 were installed on 2026-12-15 and 2026-12-16, and item 6 (the universe run) on 2026-12-16
(17:50 New York time). Runbook, choices and open notes: `docs/research/d1-forward-timers-v0.md`.

| Unit (`.service` + `.timer`) | Runs | When (New York time) |
|---|---|---|
| `grid-d1-edgar-poll` | `python -m ingestion.d1_forward.edgar_collector_v2 poll` | every 15 min, 06:00–19:30, Mon–Fri |
| `grid-d1-edgar-closing-poll` | the same poll (the session's scheduled run) | 19:45, Mon–Fri |
| `grid-d1-edgar-reconcile` | `edgar_collector_v2 reconcile --date <yesterday>` | 06:15, Tue–Sat |
| `grid-d1-price-capture` | `python -m ingestion.d1_forward.price_capture daily --scheduled` | 18:10 and 19:20, sessions only |
| `grid-d1-universe-snapshot` (item 6) | `python -m ingestion.d1_forward.universe_run snapshot --session <today>` | 19:52, sessions only, after the closing poll has ended |
| `grid-d1-universe-decide` (item 6) | `universe_run decide --session <today> --qualified <the record's versions>` | 20:01, sessions only, after the snapshot |

- **How they run.** `User=grid`, from `/data/grid_v4/grid_release`, on `grid_venv-314` (named in the units, so there is no `py314.conf` drop-in).
- **Environment.** The repo `.env`, plus `/etc/grid/d1-forward.env` (`root:root 0600`) with `GRID_D1_RUN_DIR` and `GRID_D1_WRITER_PASSWORD`.
- **Run records.** `/data/grid_v4/d1-forward` (`grid:grid 0700`).
- **Gates.** Every run refuses on a dirty release tree, or on code whose hashes differ from `docs/research/d1-qualified-versions.json`.
- **Stop.** `sudo systemctl disable --now <unit>.timer`.
- **Morning check** (proposed, NOT installed): `grid-d1-morning-check`, 07:00 New York time on weekdays, checks the previous
  session's D1 runs, reading only, and texts through `/home/grid/bin/push-anik` on red. Not a producer. Timers doc §11.

## S&P 500 member list refresh (host timer)

GRID #1311. Templates `deploy/systemd/grid-sp500-membership.{service,timer}.template`; NOT installed until the
operator installs them (the service template's header has the lines). Rule and readers:
`docs/reference/MARKET_STATE_RECORD.md`, "Member file".

| Unit (`.service` + `.timer`) | Runs | When (UTC) |
|---|---|---|
| `grid-sp500-membership` | `scripts/build_sp500_membership.py --runtime` | 21:05 and 22:35, every day |

- **What it does.** Two public downloads: the member-list change history and the current list of members. Only
  when the current list equals the history's last member set does it append any new change and move
  `checked_through` to today in the runtime file named by `GRID_SP500_MEMBERSHIP_PATH`. No database, no provider
  key. It never writes the committed `config/sp500_membership.json`, and refuses a path in a release tree, the
  releases directory or a checkout.
- **How it runs.** `User=grid`, from `/data/grid_v4/grid_release`, on `grid_venv-314` (named in the unit, so there
  is no `py314.conf` drop-in). `GRID_SP500_MEMBERSHIP_PATH` goes in the repo `.env`, which the market-state units
  read too: the same line turns the refresh on and points breadth at its file.
- **Reading the result.** `journalctl -u grid-sp500-membership.service -n 5`: one JSON line per run with `outcome`
  (`written`, `already_current`, `source_unreachable`, `source_refused`, `unconfirmed`, `not_configured`,
  `committed_unreadable`, `write_failed`). Exit 0 for the first two; 2, 3, 4 or 5 otherwise, and the runtime file
  is then left as it was. `unconfirmed` (5) means the two sources name different members: the line lists the names
  on each side, and the checked day stays where it was until a run finds them equal. Several such days in a row
  mean one source has stopped being kept up; breadth then reads `stale`, which is the honest answer. The next
  market-state record shows which file breadth read: `source_lineage.member_panel.membership.origin`.
- **Stop.** `sudo systemctl disable --now grid-sp500-membership.timer`. Blank the setting to send breadth back to
  the committed file.

## Cron Jobs

Installed via `bash scripts/setup_cron.sh`:
- **02:00 weekdays** — Autoresearch
- **06:00 weekdays** — Daily market briefing
- **06:30 weekdays** — AI analyst daily report
- **07:00 Monday** — Weekly market briefing
- **17:00 weekdays** — [[TradingAgents]] (if enabled)

## Alien Runner (Self-Hosted CI, Dell Precision 5810)

`alien` is a second GitHub Actions self-hosted runner, separate from `grid-svr`.
It runs only the test lane (`test.yml`: Lint, Backend Tests, Frontend Build) so
CI stops paying the ~10-minute `ubuntu-latest` pip-install / Postgres-pull tax
on every PR, and so a `grid-svr` runner stall (it has stalled before — see
`00-COMMON.md`) doesn't take out CI too. It never gets deploy credentials —
`deploy.yml`, `ops-exec.yml`, and `gemini-task.yml` stay pinned to
`[self-hosted, grid-svr]`.

Workflow jobs opt in via the `TEST_RUNNER` repository variable (Settings →
Secrets and variables → Actions → Variables): when set to any non-empty value,
`test.yml` targets `[self-hosted, tests]` — any runner carrying the `tests`
label (alien ×3, threadripper; see "Threadripper Runner" below); when unset,
jobs fall back to `ubuntu-latest` so CI never blocks on a runner host being
offline. Every `tests` runner must provide the same persistent Postgres
contract (PostgreSQL 15 + TimescaleDB, `grid`/`testpass`, `griddb_test`, UTC).

**The suite shards never run here.** Since 2026-11-26 the main suite runs as
two `Backend Tests suite (n/2)` jobs at the same time (`backend-tests-suite`
in `test.yml`, split by `tests/ci_scheduling.py`). That job is pinned to
`ubuntu-latest` whatever `TEST_RUNNER` says: on one self-hosted host both
shards would reset and write the same `griddb_test` at once (alien runs three
`tests` runners). `TEST_RUNNER` still routes Backend Tests contracts (the
PostgreSQL contract steps, the one routed job that resets `griddb_test`), the
Backend Tests aggregate (shard and contracts results, manifest check, #1352
witness; no database), Frontend Build and Lint. Letting the shards onto
self-hosted runners would first need one database per runner.


### Where it actually lives (verified 2026-09-11)

`alien` is a **Windows** host (tailnet name `precision5810`, Windows hostname
`ALIEN`, SSH lands in Git Bash as `owner`). The Linux runners do not run on
Windows: they live in the dedicated **WSL2 distro `GitHubActions`** (Ubuntu
24.04, systemd enabled, unprivileged `runner` user with rootless Docker, no
Windows interop/automount, egress guard). Run every command below as root
inside that distro, e.g. from an SSH session on alien:

```bash
wsl.exe -d GitHubActions -u root -- bash -s < setup-script.sh   # or interactive:
wsl.exe -d GitHubActions -u root
```

Runners follow the fleet layout `/opt/github-actions/<repo>/<runner-name>/`
owned by `runner`, with a systemd drop-in that orders them after the egress
guard and the `runner` user session. The GRID runner is
`/opt/github-actions/GRID/alien` → unit `actions.runner.3pacs-GRID.alien.service`.

**Boot contract:** WSL2 shuts the distro down when nothing holds it, which takes
every Linux runner on alien offline at once (all 19 sibling runners were
offline on 2026-09-10 for exactly this reason). The Windows scheduled task
`GitHubActions-WSL-Start` is what holds it open, and it **does exist** — an
earlier revision of this section said it was absent, which was wrong. Check
before concluding anything:

```bash
ssh alien 'MSYS_NO_PATHCONV=1 schtasks /query /tn GitHubActions-WSL-Start /v /fo LIST'
ssh alien 'powershell -NoProfile -Command "Get-ScheduledTaskInfo -TaskName GitHubActions-WSL-Start"'
```

`MSYS_NO_PATHCONV=1` is load-bearing: without it MSYS rewrites `/query` to
`C:/Program Files/Git/query` and `schtasks` fails with an argument error that
reads like "task not found". That is exactly how the false "absent" claim got
into this file.

As installed the task runs
`wsl.exe -d GitHubActions -u root --exec /usr/bin/sleep infinity` as `owner`
(LogonType S4U, RunLevel HighestAvailable, `ExecutionTimeLimit` PT0S).

**Its real failure mode is that it cannot recover on its own.** It has only a
boot trigger and a logon trigger, with `RestartOnFailure` Count 5 / Interval
PT1M. On 2026-09-02 it ran and exited 1, burned its five one-minute retries,
and then had nothing left to re-fire it — Windows `LastBootUpTime` was
2026-08-19, so across 22 days of uptime the distro stayed down and took every
runner with it. `schtasks /run /tn GitHubActions-WSL-Start` brings it straight
back up, which is the recovery action, not re-registration.

**Operator fix — add a repetition trigger to the existing task.** Do not
re-register it. `Set-ScheduledTask` keeps the triggers it already has and adds
a 15-minute repeat that runs forever; `MultipleInstancesPolicy` is already
`IgnoreNew`, so re-firing while the distro is healthy is a no-op (elevated
PowerShell on alien):

```powershell
$repeat = New-ScheduledTaskTrigger -Once -At (Get-Date) `
            -RepetitionInterval (New-TimeSpan -Minutes 15) `
            -RepetitionDuration ([TimeSpan]::MaxValue)
Set-ScheduledTask -TaskName GitHubActions-WSL-Start -Trigger @(
  (New-ScheduledTaskTrigger -AtStartup),
  (New-ScheduledTaskTrigger -AtLogOn),
  $repeat)

# The Task Scheduler operational log is disabled, which is why the 2026-09-02
# failure left no record at all. Turn it on so the next one is diagnosable.
wevtutil set-log Microsoft-Windows-TaskScheduler/Operational /enabled:true

Start-ScheduledTask -TaskName GitHubActions-WSL-Start
wsl.exe -l -v    # GitHubActions must say Running
```

Gotcha when testing this by hand from an SSH (Git Bash) session on alien: MSYS
rewrites leading-slash arguments, so `--exec /bin/sh -c ...` reaches wsl.exe as
`C:/Program Files/Git/usr/bin/sh` and fails with `execvpe ... No such file`.
Use `--exec sleep infinity` (no path) or `MSYS_NO_PATHCONV=1`.

**Do not set `TEST_RUNNER` while the distro is stopped.** Confirm
`wsl.exe -l -v` says `Running` and that
`gh api repos/3pacs/GRID/actions/runners` reports `alien` as `online` first.
With the variable set and the distro down, every PR's Lint / Backend Tests /
Frontend Build queues against an offline runner, and a job that is mid-run when
the distro idles out is cancelled (this happened to a foreign PR's Backend
Tests on 2026-09-11 01:15Z during activation testing). The way back is
`gh variable delete TEST_RUNNER -R 3pacs/GRID`, then cancel and re-run anything
already queued so it lands on `ubuntu-latest`.

### One-time setup (as root inside the `GitHubActions` distro)

```bash
# 1. PostgreSQL 15 + TimescaleDB — persistent service, not a per-run container.
#    The test job resets the schema (DROP SCHEMA public CASCADE; CREATE SCHEMA
#    public) instead of spinning up a fresh instance every run.
#    Differences from the generic recipe: no lsb_release in the distro (use
#    /etc/os-release); keys go in /etc/apt/keyrings with signed-by; TimescaleDB
#    is NOT in pgdg — it comes from Timescale's packagecloud repo and the
#    package is timescaledb-2-postgresql-15 (timescaledb-tune is in
#    timescaledb-tools and needs explicit --pg-config/--conf-path).
. /etc/os-release
install -d -m 0755 /etc/apt/keyrings
curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc | gpg --dearmor -o /etc/apt/keyrings/pgdg.gpg
echo "deb [signed-by=/etc/apt/keyrings/pgdg.gpg] https://apt.postgresql.org/pub/repos/apt ${VERSION_CODENAME}-pgdg main" > /etc/apt/sources.list.d/pgdg.list
curl -fsSL https://packagecloud.io/timescale/timescaledb/gpgkey | gpg --dearmor -o /etc/apt/keyrings/timescaledb.gpg
echo "deb [signed-by=/etc/apt/keyrings/timescaledb.gpg] https://packagecloud.io/timescale/timescaledb/ubuntu/ ${VERSION_CODENAME} main" > /etc/apt/sources.list.d/timescaledb.list
apt-get update
apt-get install -y postgresql-15 postgresql-client-15 timescaledb-2-postgresql-15 timescaledb-tools build-essential libpq-dev
timescaledb-tune --quiet --yes --pg-config=/usr/lib/postgresql/15/bin/pg_config --conf-path=/etc/postgresql/15/main/postgresql.conf
systemctl enable --now postgresql && systemctl restart postgresql
sudo -u postgres psql -c "CREATE ROLE grid LOGIN PASSWORD 'testpass';"
sudo -u postgres psql -c "CREATE DATABASE griddb_test OWNER grid;"
sudo -u postgres psql -d griddb_test -c "CREATE EXTENSION IF NOT EXISTS timescaledb;"
# matches the DB_URL the CI job already uses:
# postgresql://grid:testpass@localhost:5432/griddb_test
# Note: the job's `DROP SCHEMA public CASCADE` also drops the timescaledb
# extension (it lives in public). The test suite does not need it — the
# ubuntu-latest path uses a plain postgres:15 container — so this is fine.
# Pin the cluster and the test DB to UTC. The distro's system zone is
# America/Los_Angeles; the hosted postgres:15 container is UTC, and
# tests/test_regime_history_writer.py::TestStalenessFields compares Python's
# UTC date with Postgres current_date (it failed 164 == 165 on the first run).
sed -i "s/^timezone = .*/timezone = 'UTC'/; s/^log_timezone = .*/log_timezone = 'UTC'/" /etc/postgresql/15/main/postgresql.conf
sudo -u postgres psql -c "ALTER DATABASE griddb_test SET timezone TO 'UTC';"
pg_ctlcluster 15 main reload

# 2. Python 3.11 + Node 20
#    Both actions/setup-python@v6 and actions/setup-node@v6 provision their
#    own toolchain into the runner tool cache (_work/_tool) on first run and
#    reuse it afterwards, so a system install is a convenience, not a
#    requirement. Do NOT run the nodesource setup_20 script: the distro's
#    system Node (v22) is shared with the sibling runners for other repos.
apt-get install -y software-properties-common
add-apt-repository -y ppa:deadsnakes/ppa && apt-get update
apt-get install -y python3.11 python3.11-venv python3.11-dev

# 3. GitHub Actions runner — get a fresh registration token from
#    https://github.com/3pacs/GRID/settings/actions/runners/new, or
#    `gh api -X POST repos/3pacs/GRID/actions/runners/registration-token --jq .token`
#    (single-use, expires in ~1 hour; never write it to disk or a doc).
install -d -o runner -g runner /opt/github-actions/GRID/alien
su - runner -c 'cd /opt/github-actions/GRID/alien \
  && curl -sSLo r.tgz https://github.com/actions/runner/releases/download/v2.337.0/actions-runner-linux-x64-2.337.0.tar.gz \
  && tar xzf r.tgz && rm r.tgz'
/opt/github-actions/GRID/alien/bin/installdependencies.sh
su - runner -c 'cd /opt/github-actions/GRID/alien && ./config.sh --unattended \
  --url https://github.com/3pacs/GRID --token <REGISTRATION_TOKEN> \
  --name alien --labels self-hosted,alien,tests --work _work'
# The 2.337.0 tarball ships no top-level svc.sh; copy the identical script
# from any sibling runner directory (or use bin/runsvc.sh with a hand-written
# unit modelled on the siblings).
cp /opt/github-actions/obsidian-vault/precision5810-vault-linux/svc.sh /opt/github-actions/GRID/alien/svc.sh
cd /opt/github-actions/GRID/alien && ./svc.sh install runner
install -d /etc/systemd/system/actions.runner.3pacs-GRID.alien.service.d
cat > /etc/systemd/system/actions.runner.3pacs-GRID.alien.service.d/override.conf <<'CONF'
[Unit]
After=github-actions-egress-guard.service user@1000.service postgresql.service
Requires=github-actions-egress-guard.service user@1000.service
Wants=postgresql.service

[Service]
Environment=CI_ARTIFACT_ROOT=/var/lib/github-actions-artifacts
Environment=DOCKER_HOST=unix:///run/user/1000/docker.sock
Environment=XDG_RUNTIME_DIR=/run/user/1000
Environment=TZ=UTC
CONF
systemctl daemon-reload && systemctl enable --now actions.runner.3pacs-GRID.alien.service
journalctl -u actions.runner.3pacs-GRID.alien.service -n 5   # expect "Listening for Jobs"

# 4. Flip CI over once the runner shows "Idle" on the runners page (or
#    `gh api repos/3pacs/GRID/actions/runners` reports status "online"):
#    gh variable set TEST_RUNNER --body alien -R 3pacs/GRID
#    Setting it while no alien runner is online queues every PR's test jobs
#    indefinitely — check first, and delete the variable to fall back.
```

### Health / recovery

```bash
# Windows side (SSH to alien, Git Bash):
wsl.exe -l -v                                                  # GitHubActions must be Running
MSYS_NO_PATHCONV=1 schtasks /query /tn GitHubActions-WSL-Start /v /fo LIST   # boot contract
# Inside the distro (wsl.exe -d GitHubActions -u root):
systemctl status actions.runner.3pacs-GRID.alien --no-pager    # runner service
systemctl restart actions.runner.3pacs-GRID.alien              # if it drops off "Idle"
pg_isready -h localhost -U grid -d griddb_test                  # persistent test DB
# From anywhere with gh:
gh api repos/3pacs/GRID/actions/runners --jq '.runners[] | "\(.name) \(.status) busy=\(.busy)"'
```

To pull CI off alien without touching the workflow file, delete the
`TEST_RUNNER` repository variable — jobs fall back to `ubuntu-latest` on the
next run (a re-run of an already-queued run re-evaluates the variable too).

### Measured on 2026-09-11 (first activation, PR #450)

| Job | alien (warm tool cache) | ubuntu-latest |
|---|---|---|
| Lint | 1m56s | ~50s |
| Frontend Build | 1m26s | ~1m07s |
| Backend Tests (8,061 tests) | 14m58s job / 14m12s `Run tests` | 8m23s job / 6m47s `Run tests` |

alien's CPU is a Xeon E5-2698 v3 (2.3 GHz, 2014): roughly 2x slower per core
than the hosted VM, and pytest runs single-process. The ON_ALIEN branch was
verified (`Reset persistent Postgres (alien)` ran, `Start ephemeral Postgres
(hosted runner)` skipped), and the fallback was verified by deleting
`TEST_RUNNER` and re-running: jobs re-evaluate the variable and land on
`ubuntu-latest`. Two alien-only test failures were found and fixed:
`TestGauntlet::test_run_gauntlet` takes ~90 s there (pytest `--timeout` raised
60 -> 180 and the job `timeout-minutes` 15 -> 25 in `test.yml`), and the
timezone mismatch above. The handoff's "under 4 minutes" bar holds for Lint and
Frontend Build; Backend Tests will not get there on this CPU without
parallelising the suite (`pytest-xdist -n auto` across 24 cores, which needs
per-worker DB isolation first), so treat alien as a resilience/second-runner
win for the test lane, not a speed win, until that lands.

## Threadripper Runner (Self-Hosted CI, bare-metal Linux)

`threadripper` is a third test-lane host, added 2026-10-07. Unlike alien it is
plain Ubuntu 24.04 on bare metal (no WSL boot contract), so it does not go
offline when an SSH session closes. Same deal as alien: test lane only, no
deploy credentials, never targeted by `deploy.yml` / `ops-exec.yml` /
`gemini-task.yml`.

| | |
|---|---|
| Host | tailnet `threadripper` / `100.78.68.72`, LAN `192.168.0.227`; SSH as `grid` (passwordless sudo) |
| Hardware | Ryzen Threadripper 1950X (16c/32t), 62 GB RAM, 2× RTX A2000 12GB |
| Runner | `threadripper`, labels `self-hosted, Linux, X64, threadripper, tests, gpu` |
| Install | `/opt/github-actions/GRID/threadripper` (user `runner`), unit `actions.runner.3pacs-GRID.threadripper.service` |
| Work dir | `/work/actions/GRID-threadripper` (`/work` is a separate 469 GB LV; keep CI off the root disk) |
| Test DB | PostgreSQL 15.19 + TimescaleDB (PGDG + packagecloud apt repos, `timescaledb-tune` applied), `grid`/`testpass` owns `griddb_test` and its `public` schema, localhost scram-sha-256, `Etc/UTC` |
| Python | 3.11 from deadsnakes, plus `build-essential`, `libpq-dev` (setup-python still provisions its own tool-cache copy) |

**Thermal limits (2026-10-07).** At its BIOS 4.0 GHz all-core P0 with only two
fans, threadripper hard-froze twice ~3 min into a full 32-way suite (Tdie 85 °C,
board AUXTIN0 75 °C and climbing; journal just stops). `cpu-freq-cap.service`
caps every core at 2.8 GHz (P1, lower voltage) — at that cap the full suite ran
in 5m30s with Tdie peaking at 54 °C and the box stayed up. Keep the cap until
the BIOS overclock is reverted and case airflow is added. Safety nets: the
`sp5100_tco` hardware watchdog (systemd `RuntimeWatchdogSec=60`) resets the
board after a freeze (verified: frozen 07:23Z, back 07:26Z unattended),
`net-selfheal.timer` recovers the NIC/tailnet, and a USB NIC (`enx*`) is a DHCP
fallback.

Validated 2026-10-07 by running the backend suite exactly as `test.yml` does
against the persistent DB: 13,477 passed, 571 skipped; the only 2 failures need
`git ls-files` and came from validating a `git archive` copy (no `.git`).

The host also runs an OCMRI render-farm worker (user `grid`, `UMask=0077`,
staging on `/work/render-farm`) and holds the parked OCMRI backup replica on
`/archive` — neither is readable by `runner`; do not loosen those permissions
for CI.

```bash
ssh grid@100.78.68.72 'systemctl status actions.runner.3pacs-GRID.threadripper --no-pager'
ssh grid@100.78.68.72 'pg_isready -h localhost -U grid -d griddb_test'
gh api repos/3pacs/GRID/actions/runners --jq '.runners[] | "\(.name) \(.status) busy=\(.busy)"'
```

To take threadripper out of rotation without touching the workflow, stop its
runner service (`sudo systemctl stop actions.runner.3pacs-GRID.threadripper`);
queued `tests` jobs then go to alien.
