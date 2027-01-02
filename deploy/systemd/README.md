# GRID systemd units

This directory ships systemd unit templates. None of them is INSTALLED by
any code path, CI job or deploy workflow: the first install of a unit is always
an operator's `sudo install` (each template's header has the lines). Once a
unit is installed, a push deploy keeps it in sync with its template:
`scripts/check_systemd_unit_drift.sh --sync --strict` (the "Sync installed
systemd units" step of `.github/workflows/deploy.yml`) reinstalls any installed
unit whose template carries the line `# deploy-sync: managed` and whose
non-comment lines differ from the shipped file, then runs `daemon-reload`.
Templates without that line are compared and reported only, so a deliberate
local deviation (e.g. `grid-e2-scoreboard` running as a dedicated user) is
never reverted by a deploy. It never installs a new unit, never touches
`<unit>.d/` drop-ins, never restarts a running service (the deploy's own
restart steps or the operator do that) and reports templated instance units
(`name@.service`) without syncing them. Remaining drift is a workflow warning. Run it by hand to see drift without changing anything:

```bash
bash scripts/check_systemd_unit_drift.sh            # report (unit names + differing-line counts)
bash scripts/check_systemd_unit_drift.sh --verbose  # also the differing lines, Environment= values redacted
bash scripts/check_systemd_unit_drift.sh --sync     # reinstall drifted managed units
```

The deploy step never passes `--verbose`: unit contents must not land in CI logs.

* `grid-goal-worker@.service`: the idle-fleet goal worker (Day 1 of
  `docs/planning/IDLE-FLEET-AGENT-LOOP.md`).
* `grid-godview-{fed,cftc}.{service,timer}`: the god view pillar writers
  (materialization plan slice G7). See the section at the end.
* `grid-hypothesis-forward-log.{service,timer}`: the S10 hypothesis-loop
  forward log's daily run. See its section below.
* `grid-net-call-record.{service,timer}`: the net-call paper record. See its
  section below.

## `grid-goal-worker@.service`

A *templated* unit. One instance per Tailnet node, each with its own
env file. The `%i` placeholder identifies the instance and selects the
env file path — it has no effect on the worker's runtime identity.
The worker's actual `node_id`, `hardware_tier`, and `max_duty_cycle`
come from the env file.

### Per-node env file

Create `/etc/grid/goal-worker-<node>.env` on each node. Required keys:

```ini
# Identity reported to goal_queue.claimed_by and goal_results.node_id.
GRID_GOAL_WORKER_NODE_ID=gridz4

# One of: cpu, medium_gpu, large_gpu, vision.
# Determines which goals this node is eligible to claim.
GRID_GOAL_WORKER_HARDWARE_TIER=large_gpu

# Optional: restrict to specific goal_type values (comma-separated).
# Useful while only one handler exists (Day 1: score_active_hypothesis).
# GRID_GOAL_WORKER_GOAL_TYPES=score_active_hypothesis
```

Optional overrides (defaults shown in the unit file):

```ini
GRID_GOAL_WORKER_POLL_SECONDS=30
GRID_GOAL_WORKER_LEASE_SECONDS=600
GRID_GOAL_WORKER_MAX_DUTY_CYCLE=0.5
GRID_GOAL_WORKER_DUTY_WINDOW_S=300
GRID_GOAL_WORKER_HEARTBEAT_SEC=60

# Locked decision #1: cloud LLMs are refused by default. Set to 1 only
# when Anik explicitly approves a cloud-using goal class for this node.
GRID_GOAL_WORKER_ALLOW_CLOUD=0
```

GRID DB connection comes from the standard `config.py` settings
(`GRID_DB_*` env vars); no duplication here.

### Suggested per-node config

| Node       | Hardware              | tier         | duty | goal_types (Day 1)         |
|------------|-----------------------|--------------|------|-----------------------------|
| gridz4     | Blackwell 24G + A2000 | `large_gpu`  | 0.5  | score_active_hypothesis     |
| ocr-node   | RTX 2070S + 3050      | `vision`     | 0.5  | score_active_hypothesis     |
| z400       | A2000 12G             | `medium_gpu` | 0.5  | score_active_hypothesis     |
| redbox     | GTX 1060/1650         | `medium_gpu` | 0.3  | score_active_hypothesis     |
| koala      | CPU only              | `cpu`        | 0.5  | score_active_hypothesis     |
| p9d        | Blackwell 16G         | `large_gpu`  | --   | -- (Day 1: skip per plan)    |

p9d intentionally skipped on Day 1 — ComfyUI co-scheduling is empirical
and lives in Day 2-4 (locked decision #2).

### Install & enable

Day 1 PR is build-only. **Do not deploy yet.** Once approved, on each
node:

```bash
sudo install -m 0644 grid-goal-worker.service.template \
    /etc/systemd/system/grid-goal-worker@.service

sudo install -d -m 0750 -o root -g grid /etc/grid
sudoedit /etc/grid/goal-worker-$(hostname).env   # fill in values above
sudo chmod 0640 /etc/grid/goal-worker-$(hostname).env
sudo chown root:grid /etc/grid/goal-worker-$(hostname).env

sudo systemctl daemon-reload
sudo systemctl enable --now grid-goal-worker@$(hostname).service
sudo systemctl status grid-goal-worker@$(hostname).service
journalctl -u grid-goal-worker@$(hostname).service -f
```

### Verify

After a few minutes the worker should be claiming or polling. Check
the queue depth from any node with a GRID checkout:

```bash
psql "$GRID_DB_URL" -c "
  SELECT state, hardware_tier, COUNT(*) AS n
  FROM goal_queue
  GROUP BY state, hardware_tier
  ORDER BY state, hardware_tier;"
```

### Stop

```bash
sudo systemctl stop grid-goal-worker@$(hostname).service
```

The worker handles `SIGTERM` cleanly — in-flight goals complete, then
the next `claim_goal` returns the loop. No forcible kill is needed
unless the lease has to be reaped (it will be, automatically, on the
next worker startup or by the Day 2 reaper).

## `grid-causal-links.service` / `.timer` (templates, not installed)

Slice N2's scheduled writer for `causal_links`
(`scripts/run_causal_links.py` -> `intelligence/causal_links.py`). Each run
links recent insider / congressional trades to public events on the same
ticker that were knowable *before* the trade day, upserts them keyed on
`edge_key` with run id, code sha and known_at, and records the run in
`causal_link_runs`. The Timeline / Causal Map / Why views show those rows
with the last finished run's as-of time.

Prerequisite: `alembic upgrade head` has applied
`causal_links_provenance_20260927` (the script exits 2 without writing
otherwise). Installing the timer is the activation decision; the install
commands are in the service template's header. Try it first with
`python3 scripts/run_causal_links.py --dry-run --json`.

## `grid-dollar-flows.service` / `.timer` (templates, not installed)

Wave 3 item W3.3's scheduled writer for `dollar_flows`
(`scripts/run_dollar_flows.py` -> `intelligence/dollar_flows.py`'s
`normalize_all_flows`). Each run scans `signal_sources` + `raw_series` for
the last 7 days, converts every signal to an estimated USD amount, and
persists via a DELETE-then-INSERT over the touched date range. The
`#/geo-flows` view reads the result.

Three honesty guards (GRID-WAVE3-HELD-WRITERS-TRIAGE-20260927 §4.3, plus the
staleness bound added per PR #712 review), all counted in the run's summary
rather than silently absorbed:
  - A dark-pool row with no real VWAP observation (via
    `store/observations.py::read_latest` on `YF:{ticker}:close`,
    SUCCESS-only, PIT) is dropped, never fabricated from the old
    `_DEFAULT_VWAP_ESTIMATE` ($50 flat).
  - A dark-pool row whose only VWAP observation is older than 5 trading
    days (`intelligence.dollar_flows._VWAP_MAX_AGE_TRADING_DAYS`, via the
    real NYSE calendar in `ingestion/market_calendar.py`) is dropped rather
    than priced off a stale close.
  - A row whose `signal_date` (or, for 13F/ETF flows, `obs_date`) is in the
    future is dropped, never persisted.

Try it first with `python3 scripts/run_dollar_flows.py --dry-run --json` —
no DELETE/INSERT against `dollar_flows` happens in a dry run. Installing
the timer is the activation decision; the install commands are in the
service template's header.

## `grid-market-diary.service` / `.timer` (templates, not installed)

Wave 3 slice W3.1's scheduled writer for `market_diary`
(`scripts/run_market_diary.py` -> `intelligence/market_diary.py`). Each run
writes one entry: rule-based market-move / active-actor sections, an LLM
narrative over them, and a pre-open thesis verdict read from the last
`thesis_snapshots` row before 13:30Z that day (never computed at write
time — that was the look-ahead this slice fixed). The Market Diary view
shows the result.

**Before installing:** confirm the YF quarantine
(`raw_series_quarantined_20260926`) has actually been run against
`raw_series` on this host, then set `GRID_MARKET_DIARY_PRICES_ENABLED=true`
in `/home/grid/grid_v4/grid_repo/.env`. Until that flag is set, the job
still runs and still writes a diary entry (actors, pre-open thesis verdict,
narrative) — it just reports every price-dependent field as unavailable
instead of reading `raw_series`. Setting the flag does not bypass the
per-series freshness check: every price read still requires the newest
accepted observation to be dated exactly the target trading date, or that
entry is reported "no close for date" rather than a stale value.

Try it first with `python3 scripts/run_market_diary.py --dry-run --json`.

**Schedule: next morning, previous session (05:30Z Tue..Sat).** The timer
template fires Tue..Sat 05:30 UTC and the service runs
`run_market_diary.py --previous-session`, which targets the last US trading
day strictly before today (UTC), skipping weekends and market holidays, and
logs the chosen date. Reason: yfinance closes are read through
`read_daily_policy_n`, which only returns policy-eligible captures, and a close
becomes eligible only after the next New York midnight (04:00Z EDT / 05:00Z
EST). The old Mon..Fri 22:30Z evening run therefore found no qualified close
for today and printed "no close for date" for every index. The 05:30Z slot
depends on the 05:15Z yfinance morning capture in `ingestion/scheduler.py`;
if that slot moves, move this timer after it. `--date YYYY-MM-DD` still
overrides and `--previous-session` is off by default.

**Operator steps if the old 22:30Z timer is already installed** (no need to
reinstall the unit files; use a drop-in override on grid-svr):

```bash
sudo systemctl edit grid-market-diary.timer
```

In the editor that opens (creates
`/etc/systemd/system/grid-market-diary.timer.d/override.conf`), enter the
blank `OnCalendar=` line first — it clears the inherited schedule — then the
new value:

```ini
[Timer]
OnCalendar=
OnCalendar=Tue..Sat *-*-* 05:30:00 UTC
```

The service must also pass the flag, so refresh the service file from the
template (or add the same change in a
`grid-market-diary.service.d/override.conf` drop-in that blanks `ExecStart=`
and re-declares it with `--previous-session`), then:

```bash
sudo cp deploy/systemd/grid-market-diary.service.template /etc/systemd/system/grid-market-diary.service
sudo systemctl daemon-reload
sudo systemctl restart grid-market-diary.timer
systemctl list-timers grid-market-diary.timer     # NEXT should be a Tue..Sat ~05:30-05:35 UTC slot
systemctl cat grid-market-diary.timer             # shows the drop-in's OnCalendar lines
```

On a fresh install, copy the updated `.timer.template` as in the service
template header instead; no override is needed.

## `grid-analytics-snapshots` (service + timer) — NOT installed

Daily run of `scripts/run_analytics_snapshots.py`, which refreshes the
`analytical_snapshots` categories behind the discovery, associations,
snapshots and models views: `feature_engineering`, `orthogonality`,
`clustering` (global), `clustering_sector` (one row per sector of
`analysis/sector_map.py`, `subcategory` = sector name), `feature_importance`
and `options_scan` (a summary of the scan grid-scheduler already persists).
It writes nothing else: no ingestion, no resolver, no email, no
`feature_importance_log`, no hypothesis/weights/autoresearch tables, no LLM
calls. Every run tags each payload with a `provenance` block (release SHA,
as-of date, vintage policy, gate result, stale inputs it excluded).

Schedule: 10:45 UTC daily (`OnCalendar`, `Persistent=true`) — after
`grid-resolved-series-backfill.timer` (06:30 UTC; writes nothing since
2026-12-30, see `retired-20261230/`) and clear of the nightly
encrypted Postgres backup window (`grid-pg-backup.timer` fires 03:30 UTC
and recent runs have taken until roughly 10:05-10:30 UTC). Moved from the
original 07:15 UTC slot, which overlapped that window (systemd template
sweep, 2026-09-28 — supersedes the 09:15 UTC `timer.d/override.conf` on
grid-svr; drop that drop-in once this template is deployed). Runs from the
deployed release `/data/grid_v4/grid_release` as `User=grid` with the repo
`.env`, under `flock -n`, `TimeoutStartSec=3h`.

### Readiness gate (checked by the job on every run)

The job exits 3 without computing or writing anything unless **all** pass
(`SuccessExitStatus=3`, so a not-ready day is a clean skip):

| id | check |
|----|-------|
| G1 | table `resolved_series_retractions` exists (PR #683 migration) |
| G2 | it holds rows with `run_tag = $GRID_ANALYTICS_REQUIRED_RUN_TAG` (default `reresolve_20260927`) |
| G3 | the newest of those rows is older than `$GRID_ANALYTICS_SETTLE_MINUTES` (default 60) — the retraction insert has finished |
| G4 | the operator flag file `$GRID_ANALYTICS_READY_FLAG` (default `/data/grid/state/analytics-snapshots.ready`) exists and its first line is the run tag |
| G5 | `spy_full` has a PIT observation within `$GRID_ANALYTICS_MAX_RESOLVER_LAG_DAYS` (default 4) of the as-of date — the resolver refresh landed |

G4 is the explicit go: write it only after the re-resolve run order is
complete and `07_verify_retractions.sql` passed
(`GRID-RERESOLVE-PLAN-20260927` §5, step 8):

```bash
sudo install -d -m 0755 -o grid -g grid /data/grid/state
echo reresolve_20260927 | sudo -u grid tee /data/grid/state/analytics-snapshots.ready
```

Check the gate without computing anything (read-only):

```bash
cd /data/grid_v4/grid_release && set -a && . /home/grid/grid_v4/grid_repo/.env && set +a
python3 scripts/run_analytics_snapshots.py --check-only     # exit 0 = ready, 3 = not ready
python3 scripts/run_analytics_snapshots.py --dry-run        # compute, write nothing
```

### Install (owner decision — not done by the PR)

```bash
sudo install -m 0644 deploy/systemd/grid-analytics-snapshots.service.template \
    /etc/systemd/system/grid-analytics-snapshots.service
sudo install -m 0644 deploy/systemd/grid-analytics-snapshots.timer.template \
    /etc/systemd/system/grid-analytics-snapshots.timer
sudo systemctl daemon-reload
sudo systemctl start grid-analytics-snapshots.service   # one gated run first
journalctl -u grid-analytics-snapshots.service -n 200 --no-pager
sudo systemctl enable --now grid-analytics-snapshots.timer
```

Stop / roll back: `sudo systemctl disable --now grid-analytics-snapshots.timer`.
Rows it wrote are ordinary `analytical_snapshots` rows (identifiable by
`payload->'provenance'->>'job' = 'run_analytics_snapshots'`).

## `grid-regime-state-vectors` (service + timer) — NOT installed

Wave 3 W3.2's scheduled writer for `regime_state_vectors`
(`scripts/run_regime_state_vectors.py` -> `intelligence.regime.state_vector`).
It is the *only* writer of that table: the `/regime` and `/regime/analogs`
GET routes (`api/routers/intelligence_regime.py`) call
`get_or_compute_state_vector(..., persist=False)` and never write, computing
a vector in memory (`cached: false`) when nothing is cached for the
requested date instead of caching a possibly-partial or same-day one. Each
run computes and persists **only the prior completed trading session's**
vector (`resolve_target_date()`: `last_trading_day(today - 1 day)`, so it
can never pick up today's still-open or just-closed session regardless of
what time it runs), and only if the vector clears
`intelligence.regime.state_vector.MIN_CACHE_COMPLETENESS` (0.4).

Readers go through `store.observations.read_window` (SUCCESS-only,
vintage-collapsed, PIT) instead of raw `raw_series` queries, and the SPY
momentum/RSI dimensions prefer the resolved `spy_full` feature (via
`alpha_research.realized_alpha.resolve_spy_feature` + `store.pit.PITStore`)
over the raw `YF:SPY:close` series when it's available — the vector's
`price_basis` field records which one was actually used, and is `null` when
neither had data (an honest "unavailable", not a silent stale read).

Schedule: weekdays 23:00Z (`OnCalendar=Mon..Fri`, `Persistent=true`),
comfortably after the US market close.

**Deliberately excluded from this PR:** rebuilding the 1,927 existing
`regime_state_vectors` rows (computed 2026-05-08, before the YF quarantine)
through `compute_state_vector_series` into a scratch table and diffing/
swapping them in — per the Wave 3 triage report, "any history rebuild is a
data write that needs a separate GO" from the operator. Those rows are
untouched; only new rows (from the prior session onward, once this timer is
installed) use the PIT readers.

Try it first, read-only:

```bash
cd /data/grid_v4/grid_release && set -a && . /home/grid/grid_v4/grid_repo/.env && set +a
python3 scripts/run_regime_state_vectors.py --dry-run --json      # compute, write nothing
python3 scripts/run_regime_state_vectors.py --as-of 2026-09-24 --dry-run --json  # backfill preview
```

### Install (owner decision — not done by the PR)

```bash
sudo install -m 0644 deploy/systemd/grid-regime-state-vectors.service.template \
    /etc/systemd/system/grid-regime-state-vectors.service
sudo install -m 0644 deploy/systemd/grid-regime-state-vectors.timer.template \
    /etc/systemd/system/grid-regime-state-vectors.timer
sudo systemctl daemon-reload
sudo systemctl start grid-regime-state-vectors.service   # one real run first
journalctl -u grid-regime-state-vectors.service -n 50 --no-pager
sudo systemctl enable --now grid-regime-state-vectors.timer
```

Stop / roll back: `sudo systemctl disable --now grid-regime-state-vectors.timer`.
Rows it wrote are ordinary `regime_state_vectors` rows; there is no
provenance column to filter on (the table predates that convention), but
new rows carry a `price_basis` key inside the `vector` JSONB blob that the
2026-05-08 backfill's rows never had.

## `grid-godview-fed` / `grid-godview-cftc` (god view writers)

Oneshot services plus weekly timers that run
`scripts/run_godview_writers.py --pillar fed|cftc --code-sha-from-git` from
the deployed release tree `/data/grid_v4/grid_release`, as `grid`, with the
GRID env file `/home/grid/grid_v4/grid_repo/.env`, under a shared
`flock /tmp/grid-godview-writers.lock` (one writer at a time).

| Timer | Calendar (America/New_York) | UTC (EDT / EST) | Why |
|---|---|---|---|
| `grid-godview-fed.timer` | Thu 17:30, retry Fri 09:00; Fri 18:30 | 21:30 / 22:30; 22:30 / 23:30 | H.4.1 publishes Thu ~16:30 ET; FRED lands WALCL/WTREGEN ~30 min later. A Thursday Fed holiday (Thanksgiving) moves H.4.1 to Fri 16:30 ET; the Fri 18:30 run writes that week, and is a `noop` otherwise |
| `grid-godview-cftc.timer` | Fri 16:00, retry Sat 14:00; Mon + Tue 17:00 | 20:00 / 21:00; 21:00 / 22:00 | COT publishes Fri 15:30 ET; the puller moves to Fri >= 19:45 UTC + a Saturday retry (plan A1). Holiday weeks publish on the next federal business day after the Friday (usually Monday); the Mon/Tue runs pick those up, and are a `noop` in an ordinary week |

Every run writes a `godview_runs` row (`complete`, `noop`,
`partial_blocked_by_legacy`, `inputs_missing` or `failed`); exit codes are in
the script's docstring. `partial_blocked_by_legacy` exits 0: keys held by
legacy (NULL-provenance) rows are skipped until the A2 archive clears them.

**Activation is the owner's step (plan A3). Do not install before:** the G2
migration is applied (A2), the CFTC backfill under the new ids is done (A1)
for the cftc pillar, and a manual dry run on the host looks right:

```bash
cd /data/grid_v4/grid_release
set -a; . /home/grid/grid_v4/grid_repo/.env; set +a
python3 scripts/run_godview_writers.py --pillar fed  --code-sha-from-git --dry-run
python3 scripts/run_godview_writers.py --pillar cftc --code-sha-from-git --dry-run
systemd-analyze calendar 'Thu *-*-* 17:30:00 America/New_York'   # needs systemd >= 235
git -C /data/grid_v4/grid_release rev-parse HEAD                 # must work as grid
```

Then:

```bash
sudo install -m 0644 deploy/systemd/grid-godview-fed.service  /etc/systemd/system/
sudo install -m 0644 deploy/systemd/grid-godview-fed.timer    /etc/systemd/system/
sudo install -m 0644 deploy/systemd/grid-godview-cftc.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/grid-godview-cftc.timer   /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl start grid-godview-fed.service && journalctl -u grid-godview-fed.service -n 50
sudo systemctl enable --now grid-godview-fed.timer    # fed can go before cftc
sudo systemctl enable --now grid-godview-cftc.timer
```

## `grid-hypothesis-forward-log` (service + timer)

Daily run of `scripts.research_forward_log run` (S10; see
`analysis/research_forward_log.py` and
`docs/paper_log/hypothesis-forward-v1-preregistration.md`). Runs from the
deployed release `/data/grid_v4/grid_release` as `User=grid` with the repo
`.env`, under `flock -n`. Opens a read-only, short-statement-timeout DB
connection, reads only through the latest-vintage adapter
(`store/observations.py`), appends due prediction/outcome/verdict records
to the hash-chained, append-only JSONL log at
`/data/grid/paper_log/hypothesis_forward_v1/` (a persistent path outside
the per-commit release tree), and rewrites `STATUS.md`. No orders, no
weights, no promotion — every record carries `promotion_allowed: false`.
On an empty log (no admitted candidates yet) it writes only the header
record.

This unit supersedes the crontab + `git archive` install path proposed in
`deploy/paper_log/hypothesis_forward_v1.sh` for grid-svr (that script is
kept for reference / other hosts, but grid-svr's actual copy of the code
already lives at `/data/grid_v4/grid_release`, so a separate per-commit
archive under `/data/grid/paper_log/code/<sha>/` is unnecessary here).

Schedule: 11:30 UTC daily (`OnCalendar`, `Persistent=true`), well clear of
the nightly encrypted Postgres backup window (`grid-pg-backup.timer` fires
03:30 UTC and recent runs have taken until roughly 10:05-10:30 UTC;
`grid-analytics-snapshots.timer` was moved off its original 07:15 UTC slot
to 10:45 UTC for the same reason in the systemd template sweep,
2026-09-28).

### Verify before installing (read-only, no DB, writes nothing)

```bash
cd /data/grid_v4/grid_release
PYTHONPATH=/data/grid_v4/grid_release /usr/bin/python3 -m scripts.research_forward_log status --log-dir /tmp/some-throwaway-dir
```

`status` and `verify` never open a database connection and never write to
the log directory (`run` and `admit` are the only writing commands) — see
the module's own docstring before running anything else by hand.

### Install (owner decision)

```bash
sudo install -m 0644 deploy/systemd/grid-hypothesis-forward-log.service.template \
    /etc/systemd/system/grid-hypothesis-forward-log.service
sudo install -m 0644 deploy/systemd/grid-hypothesis-forward-log.timer.template \
    /etc/systemd/system/grid-hypothesis-forward-log.timer
sudo systemctl daemon-reload
sudo systemctl enable --now grid-hypothesis-forward-log.timer   # timer only — let the job fire on its own schedule, don't `systemctl start` the service by hand
systemctl list-timers grid-hypothesis-forward-log.timer
```

Stop / roll back: `sudo systemctl disable --now grid-hypothesis-forward-log.timer`.
Never delete `/data/grid/paper_log/hypothesis_forward_v1/hypothesis_forward_v1.jsonl`
— it is the permanent, append-only research record; archive it first if
v1 is ever abandoned (see the pre-registration's Integrity section).

## `grid-net-call-record.{service,timer}` (templates, not installed)

Logs GRID's one net call a day on SPY and QQQ before the close it is judged
from, and judges them once after 250 sessions (`scripts/net_call_record.py`;
rules: `docs/paper_log/net-call-record-v1-preregistration.md`). It reads the
database on a read-only connection and appends to one hash-chained file under
`/data/grid/paper_log/net_call_record_v1/`. It makes no order and writes no
table. The file is the owner's private view: nothing may serve it.

Runs in the window from 30 to 10 minutes before the close (12:31 to 12:41 on
half days) and at 21:30 New York for results, Monday to Friday. Install,
opening and stop steps are in the service template's header, and all of them
wait for the owner's yes. `status` exits 1 when the job has stopped.

The code the record rests on (`pinned` and `pinned_code` in
`docs/paper_log/net-call-record-v1.json`) must not change while the record is
open: the job refuses to run until it is put back. Changed rules
are a version 2 with its own file. Never delete the record.

`grid-net-call-record-anchor-copy.{service,timer}` copies the record's anchor
file (counts and hashes, no call) to `05-GRID/Paper-Log/net-call-record/` in the
owner's vault every Friday evening, and again on Saturday and Sunday in case
Friday's failed. `scripts/net_call_record_anchor_copy.sh` uses the E2 job's checks
(`scripts/e2_witness_sync.sh`) in its own clone,
`/home/grid/dev/obsidian-vault-netcallwitness`, then checks the record against
the copy on GitHub and fails when the record has stopped.

## `grid-e2-scoreboard.{service,timer}`

The E2 forward scoreboard (`evals/e2/`, milestone M2 of the evals plan):
twice a day it reads the S10 forward log and the GEX-levels v1 paper log
read-only, appends predictions, point-in-time resolutions, scores and a
snapshot to its own append-only, hash-chained ledger in
`/data/grid/evals/e2_scoreboard/`, and appends the ledger's anchor lines to
the vault witness file `05-GRID/Paper-Log/e2/` in its own clone
`/home/grid/dev/obsidian-vault-e2witness` (never the GEX mirror's
`obsidian-vault-paperlog`), which `scripts/e2_witness_sync.sh` commits and
pushes after each run. No database connection, no
orders. Templates only; installing them is an owner step (see the service
template header and `evals/e2/README.md`).

## `grid-options-dedicated.{service,timer}` (templates, not installed)

The schwab-mode full-universe options pull on its own timer
(`scripts/run_options_dedicated.py`). A full schwab-mode run is about 19 min:
about 80 Schwab calls at 2 s, plus about 160 Yahoo names × 6 expiries at ≥ 1 s,
with a 1,000-request Yahoo cap. That does not fit the smart scheduler's options
job: 840 s, inside a Hermes step pinned at 1,260 s. This unit gives the run its
own budget:

- a cooperative wall budget of 25 min;
- `TimeoutStartSec=35min` as the backstop. The unit is `Type=oneshot`, and
  `RuntimeMaxSec` has no effect on oneshot units.

It runs as `grid` from the release tree, with the repo `.env` and the 3.14 venv.
It takes no root actions.

**Inert until both switches are on.** Every run exits 0 with an
`OPTIONS_DEDICATED {"status": "REFUSED", ...}` line, touching no provider, DB or
lock, unless all of these hold:

- `GRID_OPTIONS_PRIMARY_PROVIDER=schwab`;
- `GRID_OPTIONS_SCHWAB_READERS=admin-only`;
- the provider selector confirms schwab;
- `GRID_OPTIONS_DEDICATED_TIMER=1`.

**What `GRID_OPTIONS_DEDICATED_TIMER=1` changes in schwab mode.** The smart
scheduler's options job, and the daily scheduler's slots from 10:20 New York
(16:00Z / 20:00Z / 22:00Z), hand their full-universe run to this unit. They
request nothing and report SKIPPED `dedicated_options_timer`; the daily
scheduler logs `Options daily pull handed off …`.

Three things stay as they are:

- **The 09:30 New York morning pull stays in grid-scheduler.** GEM's trigger
  (`scripts/gem_daily_capture.py`) waits for that pull's `Options daily pull
  complete` line, until its 10:20 New York deadline.
- **GEM and the oracle forward pass are not handed off.** They are subset
  writers.
- **Nothing changes without schwab mode or the flag.**

**Schedule.** Mon–Fri at 16:10Z and 20:10Z: the daily scheduler's in-session
UTC slots, 10 minutes later. The scheduler ran FRED, yfinance and Form 4 before
options, so the Yahoo tail still follows its yfinance price pull. 22:00Z is
always after the cash close and is not scheduled. In summer, 20:10Z is after the
close too, so that run logs a post-session skip. `Persistent=false`.

**What it honours.** Writer label `options_dedicated`, which gives it its own
tail cursor (`~/.local/state/grid/options_tail_cursor.options_dedicated.json`)
and its own 45-min Schwab gap. It passes no `deadline_at`, so the Yahoo budget
is the 1,000-request module cap, not a window size. The Yahoo pacing, 429 latch,
30-min hold marker (shared with the scheduler writers), cash-close cut-off and
cursor all apply. Names the wall budget does not reach are DEFERRED, and the
next slot reads them first. Exit 1 only when the run is FAILED.

**Writer policy.** `GRID_OPTIONS_AUTOMATIC_WRITER_POLICY` still applies: the
runner calls `automatic_options_capture_guard(engine, writer="options_dedicated")`.

- Unset or `legacy`: the run goes ahead.
- `daily_scheduler`: the dedicated writer is accepted only while the hand-off is
  active (the flag set and schwab mode confirmed), because it is then running
  the daily scheduler's handed-off slots. Any other writer is still refused.
- Any other value: refused (`invalid_options_writer_policy`).

A refused run exits 0 with an `OPTIONS_DEDICATED {"status": "REFUSED", "reason":
"writer policy: ..."}` line.

### Install (owner decision)

Check that the runner refuses before you enable anything. Run it read-only first:

```bash
cd /data/grid_v4/grid_release
sudo -u grid sh -c 'set -a; . /home/grid/grid_v4/grid_repo/.env; set +a; \
  /data/grid_v4/grid_venv-314/bin/python scripts/run_options_dedicated.py'
# without GRID_OPTIONS_DEDICATED_TIMER=1: OPTIONS_DEDICATED {"reason": "dedicated timer not declared: ...", "status": "REFUSED"}
```

Do these steps in this order. Each scheduler process reads the flag once, when it
starts. The dedicated unit reads the `.env` on every run. If the timer is enabled
while either scheduler still runs without the flag, that scheduler's 16:00Z or
20:00Z slot runs the full universe itself, and the 16:10Z or 20:10Z dedicated run
starts on top of it. Neither the per-writer Schwab hold nor the capture guard
catches that overlap.

1. Install the units, but do not enable the timer yet:

```bash
sudo install -m 0644 deploy/systemd/grid-options-dedicated.service.template \
    /etc/systemd/system/grid-options-dedicated.service
sudo install -m 0644 deploy/systemd/grid-options-dedicated.timer.template \
    /etc/systemd/system/grid-options-dedicated.timer
sudo systemctl daemon-reload
systemd-analyze verify /etc/systemd/system/grid-options-dedicated.service /etc/systemd/system/grid-options-dedicated.timer
```

2. Hand off. Set `GRID_OPTIONS_DEDICATED_TIMER=1` in
`/home/grid/grid_v4/grid_repo/.env` (schwab mode must already be on). Then restart
both scheduler processes so they read it:

```bash
sudo systemctl restart grid-hermes                       # smart scheduler (options job)
# grid-scheduler is in deploy/python314 NO_AUTO_RESTART: restart it when
# `journalctl -u grid-scheduler -f` shows it idle between passes.
sudo systemctl restart grid-scheduler
```

3. Only after both restarts, enable the timer:

```bash
sudo systemctl enable --now grid-options-dedicated.timer
systemctl list-timers grid-options-dedicated.timer      # NEXT: a weekday 16:10 or 20:10 UTC
```

First-run check, after a 16:10Z slot:

```bash
journalctl -u grid-options-dedicated.service -n 80 --no-pager | grep -E 'OPTIONS_DEDICATED|Yahoo request budget|resume'
journalctl -u grid-scheduler --since today | grep -E 'Options daily pull (complete|handed off)'
journalctl -u grid-hermes --since today | grep -E 'options skipped .*dedicated_options_timer'
```

### Roll back

Disable the timer first, so no dedicated run can overlap a scheduler that has
already taken the run back:

```bash
sudo systemctl disable --now grid-options-dedicated.timer
```

Then remove `GRID_OPTIONS_DEDICATED_TIMER` from the `.env` (or set it to anything
but `1`) and restart grid-hermes and grid-scheduler as above. Until both restarts,
the 16:00Z and 20:00Z slots are still handed off and the timer is off, so those
slots skip. That leaves a gap, not a double run.

## `grid-options-closing.{service,timer}` (templates, not installed)

One schwab-mode capture of SPY's option chain in the last minutes of the regular
session (`scripts/run_options_closing.py`).

**Why.** `options_snapshots` shows the newest batch of the day and
`options_daily_signals.spot_price` is overwritten by each run, so a reader of
"yesterday's chain" gets whatever was captured last. To 2026-11-06 (Yahoo) that
was an after-close capture carrying the regular close. From 2026-11-11 to 11-19
(Cboe) it was an evening capture carrying an after-hours price. Since 2026-11-23
(Schwab) nothing is requested after the cash close, and the writers that capture
SPY run on UTC slots and scheduler passes, so it has landed between 14:23 and
15:33 New York. The GEX-levels v1 paper log excludes a session when that spot is
more than 0.25% from the previous close (`ref_mismatch`): nine sessions from
2026-11-12 to 2026-12-07, five on a Cboe evening capture and four on a Schwab
afternoon one (`docs/paper_log/gex-levels-v1-note-20261208-ref-mismatch.md`).
Measured on 23 sessions, an in-session capture from 15:40 New York was within
0.25% of the close every time (0 of 10); one taken 15:00 to 15:20 was outside it
8 times in 34.

**What it runs.** `OptionsPuller.pull_all(tickers=["SPY"],
capture_source="options_closing", source_gate=source_refusal)`: one Schwab
`/chains` call. It is a subset
writer, like GEM and the oracle forward pass: no Yahoo name, no tail cursor, no
catalog publication, no hand-off, and `GRID_OPTIONS_DEDICATED_TIMER` does not
affect it.

**One longer expiry (2026-12-29).** The response already reaches 41 days out, and
the capture keeps its nearest 12 expiries, which for SPY end 23 to 35 days out.
The nearest expiry at least 35 days out is now kept from the same response
(`ingestion/options_long_expiry.py`), so 30-day volatility and 21-session windows
can be measured. It makes no further Schwab request. It is a batch of its own,
writer `options_closing_long_expiry`, written after the closing batch commits,
with a lower ordinal and the closing batch's own clocks. So the
`options_snapshots` view, the daily signals and every "latest batch" reader (the
GEX-levels paper log included) get what they got before. A response with no
expiry that far out stores nothing, and a failure leaves the closing batch and
the exit status as they are. One closing batch gets at most one: a
repeat writes nothing. It takes no time from the capture: its ordinal is one
statement held to 1 second, left out with under 10 seconds to the last send, and
its write ends within 20 seconds and 4 minutes into the run, a minute before
`TimeoutStartSec`. The writer-policy batch count leaves it out. The JSON line reports it under `long_expiry`. It
adds about 320 to 660 rows a session (0.12 to 0.24 MB with indexes). Read it by
its batch id, or by `clock_metadata ->> 'companion_of'`. To stop it, revert the
change; the batches it wrote stay and are never the latest.

**Schedule.** Mon–Fri at 15:54 and 12:54 `America/New_York`: six minutes before
the 16:00 close and before the 13:00 half-day close. The runner reads the NYSE
calendar and runs only from 8 to 2 minutes before that day's own close, so on a
full day the 12:54 firing logs a refusal, on a half day the 15:54 one does, and
on a holiday both do. `Persistent=false`.

**Refusals.** Each exits 0 with an `OPTIONS_CLOSING {"status": "REFUSED", ...}`
line and touches no provider, database or lock: not in schwab mode
(`GRID_OPTIONS_PRIMARY_PROVIDER=schwab`, `GRID_OPTIONS_SCHWAB_READERS=admin-only`
and the selector); not a session day; outside the closing window.

**Where schwab mode comes from.** Not from `.env`. grid-svr sets the options
provider per unit, by a drop-in: `grid-scheduler` and `grid-hermes` each carry
`zz-options-provider-schwab.conf` with those two settings. This unit loads only
`.env`, so it needs the same drop-in
(`deploy/systemd/grid-options-closing.service.d/zz-options-provider-schwab.conf`).
Without it every firing is refused as "not in schwab mode" and nothing is ever
captured. The reverse holds as well: this drop-in keeps the unit in schwab mode
until it is removed, whatever the other two units carry (see Roll back). The
install steps first written here left it out; the owner's first
dry check on grid-svr found it on 2026-12-11, before anything was installed.

**Request time is not source time.** Two more checks stand between a request and
a published batch:

- The window is checked again once the lock, the engine and the writer policy are
  in hand, immediately before the puller is called. A start that outlasts the
  window requests nothing (`REFUSED`, "at the request boundary").
- The response is checked by `source_refusal` before anything is registered: it
  must have been received inside the window, come from Schwab, not be flagged
  delayed, and carry an underlying last trade that is dated, inside the regular
  session, at most 30 seconds older than the moment of receipt and not more than
  5 seconds ahead of it. A missing or unreadable field is refused.

A refused response is exit 0: SPY is SKIPPED with a `closing_source_*` or
`closing_response_outside_window` reason, the JSON line lists it under
`source_refused`, and no batch, row or signal is written. The bound is from the
110 Schwab SPY batches registered 2026-11-23 to 12-08: the underlying's last
trade was between 3.3 s after and 2.5 s before the capture's start, and none was
flagged delayed. Without this rule the puller admits any trade of the same
session and only records the delayed flag.

**What it honours.** Its own writer label, so its own 45-minute Schwab gap, and
the shared call ledger: after any client's 429 in the last 2 minutes (10 until
2026-12-12) the core is not requested. The cash-close cut-off and the regular-session dating of the
spot apply as for every schwab-mode writer. A held or failed run leaves the
day's earlier capture as the last one, which is the state before this unit
existed. Exit 1 only when the run is FAILED.

**A hold that ends inside the window is waited out (2026-12-11).** The first
real run was skipped: gex-watch's quote leg was refused at 20:45:15Z, the hold
stood through 20:55:15Z, the runner asked once at 20:54:02Z and gave up with
four minutes of window left. On the eight sessions 2026-12-02 to 12-11 a 429
fell in the ten minutes before 15:54 New York on six, five of them between
20:45:02Z and 20:46:30Z. The runner now reads when the hold ends and, if that
leaves the request at least 30 seconds before the window shuts (so by 15:57:30),
sleeps until 2 seconds after it, holding its own lock, and then goes on through
every check it made before: the writer policy, the request boundary, and the
puller's own read of the ledger immediately before the request. Nothing is
requested while a hold stands. A hold that ends later is a SKIPPED run as
before. The 30 seconds bound the start itself:
a run that waited and reaches the request boundary later than 15:57:30 (the
sleep overran, or the engine or the policy read was slow) requests nothing and
is REFUSED with the reason `at the request boundary: after a waited hold, later
than the last start a wait may produce`. A run that never waited may start up
to the window's end, as before. Under the 10-minute hold of that day the wait
reached five of those six sessions. A run that met a hold adds `hold_wait` to its JSON line: `outcome`
(`ended`, `outlasts_window`, `window_shut` or `still_held`), `waits`,
`waited_seconds`, `reads` and `hold_through`; a run that met none reports
exactly as before. The
installed units do not change: the latest waited start plus the slowest
measured capture ends well inside `TimeoutStartSec`.

**The hold is 2 minutes (2026-12-12, the owner's ruling).** The shared call
ledger for 2026-12-01 to 12-11 holds 224 refusals, every one a `GET /chains`.
They do not follow this app's call volume (a median of 25 calls in the minute
before one, against a provider throttle of 120). They follow the clock: 219
fell in the first 15 seconds of a minute or the first 40 seconds of a minute
divisible by five, and the next `/chains` call by any client was accepted
within 25 seconds every time. At 600 seconds the hold stood for 122 to 211 of
each session's 390 minutes, and 108 of the 224 refusals fell inside an earlier
one's hold, because gex-watch and the gamma recorder, which drew 209 of them,
do not ask it. The review preferred to keep 10 minutes; the owner decided for
2 ("Yes, cut to 2"). `RATE_LIMIT_HOLD_SECONDS` in `ingestion/options_schwab.py`
is 120, for every schwab-mode options writer. Under it none of the six sessions
above holds the 15:54 run; a hold from a refusal after 15:52 ends by 15:56:02
and is waited out, and a 429 logged during the wait is waited out too while the
start still fits. Not changed: the 45-minute per-writer gap, the 2-second
spacing, no retry after a refusal, and when a request is sent.

**Requests stay off the busy clock marks (2026-12-12).** The shared call ledger
for 2026-12-01 to 12-11 holds 224 refusals, every one a `GET /chains`; 219 fell
in the first 15 seconds of a minute or the first 40 seconds of a minute
divisible by five (1.31% of the `/chains` calls sent there were refused, 0.013%
elsewhere). So the Schwab options client holds each request back until that
part of the clock has passed (`chains_busy_wait` in
`ingestion/options_schwab.py`): the 15:54:02 run sends at 15:54:15. This is for
every schwab-mode options writer, and it changes when a request is sent, never
whether one may be. The hold length, the 45-minute per-writer gap, the 2-second
spacing and no retry after a refusal are as they were.

A request held back is cleared again at the moment it is sent. After any wait
the client reads the clock, then the ledger at that reading, then the clock once
more as the last thing before the request:

- the latest moment a request may leave goes with it: the cash close for every
  writer, before the window's end (15:58:00) for this runner, and by 15:57:30
  for a run that waited for a hold;
- a busy part that ends after that moment is not waited for;
- a sleep that overran it, a ledger read that carried the clock past it, or a
  429 logged by any client meanwhile, sends nothing;
- nor does a last reading that is still in a busy part (at most two waits are
  made).

Each of those is a SKIPPED item with its reason
(`schwab_busy_clock_ends_after_latest_send`, `schwab_latest_send_passed`,
`schwab_recent_rate_limit`, `schwab_clock_still_busy`), listed in the report's
`request_withheld`. No request was made and none is counted, and no later
Schwab name is asked in that run. A run whose time budget ends during a wait
defers, as it does between tickers, with nothing sent. A run that reaches the boundary at exactly 15:58:00 is one of them: its
request used to be sent, and its response, arriving after the window, was
already refused. What this cannot do: gex-watch and the gamma recorder drew 209
of the 224 refusals, they do not use this client, and each of theirs still
holds every writer here.

**Writer policy.** The runner calls `automatic_options_capture_guard(engine)`
with no writer, like any secondary writer. Unset or `legacy`: the run goes ahead.
`daily_scheduler` or any other value: refused.

**Shared allowance.** The Schwab app's per-minute allowance is shared with the
live quote recorder (gex-watch). This unit adds one call a session, at 15:54 New
York, or after a waited hold no later than 15:57:30.

### Who reads what this writes (reviewed 2026-12-09)

Codex's review of 2026-12-09 asked who reads the row this capture overwrites, and
in particular whether anything takes its 15:54 spot for the close. A run writes
one `options_capture_batches` row (`spot_provider` schwab, `capture_source`
`options_closing`), its contracts, and SPY's `options_daily_signals` row for the
day, spot included. It writes nothing to `resolved_series`.

- **The reader this is for.** The pinned GEX-levels v1 paper-log release on
  grid-svr (`/data/grid/paper_log/code/07e1fc16...`) reads
  `options_daily_signals.spot_price` for the exact day, unfiltered, at the next
  pre-open. The engine in this repository no longer does: since 2026-09-24
  `physics/dealer_gamma.py` takes SPY's spot from the verified prior close. Both
  read the day's newest chain.
- **Readers that price a close.** Eight functions used the row's spot as a close,
  a settlement or an outcome price: `trading/options_tracker.py`
  `_get_price_at_date` and `_settlement_spot`; `intelligence/trust_scorer.py`
  `_get_price_near_date`; `intelligence/thesis_tracker.py` `_get_spy_price_near`;
  `intelligence/earnings_intel.py` `_get_price_near`;
  `intelligence/pattern_engine.py` `_get_price_after`;
  `intelligence/event_sequence.py` `_get_price_series`;
  `intelligence/forensics.py` `_get_price_moves`. Since GRID#1601 only
  `_get_price_at_date` (a labelled fallback), the held `_get_spy_price_near` and
  `_get_price_moves` (labelled, and only when no close is on record) read it; the
  other five use completed closes alone. The three read through
  `VISIBLE_DAILY_SIGNALS` with no Schwab flag, and a day with a Schwab batch is
  hidden there, so they cannot see what this capture writes.
  `tests/test_options_closing_capture.py` holds the three links: the closing
  batch is a Schwab batch, a Schwab batch hides the day, and none of the eight
  reads the table unfiltered.
- **Readers that can see a Schwab day** (the admin flag, or the Oracle under
  `GRID_ORACLE_SCHWAB=private-use`): the Oracle's `_read_options_signal`, which
  uses the spot only with the same row's max pain, requires the session's own
  day and a write time before its read, and takes its entry price from the
  capture batches; the admin views in `api/routers/options.py`,
  `derivatives.py` and `watchlist_core.py`; the admin scan
  (`/derivatives/scan`), where the spot is an entry reference; and
  `analysis/vol_surface.py` when built with `include_schwab`, where it is paired
  with the same day's newest chain. After 15:54 these see this capture in place
  of the afternoon one. None uses it as a close.
- **Other writers of the same column, unchanged:**
  `alerts/hundredx_digest.py` `_update_spot_in_db` (a yfinance price, for a
  ticker it is about to mail, when the stored spot has drifted) and
  `scripts/pull_surfacer_options.py`. Either can overwrite a day's spot after
  this capture. Neither names SPY.

**It is never the day's first Schwab batch.** The 11 sessions above were days
already hidden by the afternoon's Schwab captures. On a day with none (they
missed, or another provider served SPY) this capture would be the batch that
hides the day: a row ordinary readers could see would vanish, and their
queries would answer from an older date. So the writer asks, inside the write
transaction, under the ticker and day's advisory lock and before the first
insert, whether a Schwab batch is already registered for that ticker and day
(`store/options_provenance.py` `schwab_batch_on_day`, the readers' own
predicate). If none is, nothing is written: `SKIPPED`,
`closing_would_be_the_days_first_schwab_batch`, listed under `publish_refused`.
The one Schwab call has been spent by then. This also refuses on a day with no
capture at all, where nothing would have been hidden; that is the strict
reading, chosen so the rule has one condition. On such a day v1 gets no
closing reference, as it would have without this unit.

**Found on the way, not caused by this and not fixed here.** Those eight readers
ask for `signal_date <= day`, or a range, with no check that the row is the
day's own. For a ticker whose days are hidden (about 41 a session since
2026-11-23, SPY among them) the query returns the newest visible day's spot
instead, which for SPY is 2026-11-19, and uses it as the price "at" the later
date before any fallback to a real close is tried. Recorded in
`.coordination.md` (2026-12-09) for its own change.

### The owner's ruling on the paper log (2026-12-09)

"Start near-close", and sessions under the new input "Count toward the 60".
When a pre-open is shown to have read a row this capture wrote, its reference is
a 15:54 spot where it was an afternoon one. That follows from the input observed,
not from the timer: a capture that ran does not show what a later pre-open read.
v1 continues as one trial of 60
valid sessions. Nothing earlier is recalculated; the registration and the pinned
code do not change.

A session's input is reported as near-close or other only on decision-time
proof: a receipt written when the pre-open read, naming the reference row and
the batch that wrote it, or the row as it stood then, kept with a batch lineage
that can be checked. A batch whose time and spot match the row is a candidate,
not a link: a later write can leave the same spot. Without that proof the input
is reported as unknown, never inferred from the date, the schedule, the latest
batch or such a match. Unknown is a reporting label only; it changes neither
eligibility nor the registered aggregate. Counts and results are shown in total
and for near-close, other and unknown apart. Neither kind of proof exists today
and this PR builds neither, so every session is reported as unknown until one
does, the sessions after install included. The full statement, with the live sessions
and two worked examples, is in
`docs/paper_log/gex-levels-v1-note-20261208-ref-mismatch.md` ("When the closing
capture is activated"). The ruling installs nothing.

### Still owed before any install

- The drop-in and the corrected steps below, checked by Codex and merged. The
  steps install the drop-in from the release on grid-svr, so the release has to
  carry it first.

### Install (owner decision)

Check the refusal first, with the two settings the drop-in will supply. Outside
the closing windows (12:52 to 12:58 and 15:52 to 15:58 New York) this touches
nothing:

```bash
cd /data/grid_v4/grid_release
sudo -u grid sh -c 'set -a; . /home/grid/grid_v4/grid_repo/.env; set +a; \
  GRID_OPTIONS_PRIMARY_PROVIDER=schwab GRID_OPTIONS_SCHWAB_READERS=admin-only \
  /data/grid_v4/grid_venv-314/bin/python scripts/run_options_closing.py'
# OPTIONS_CLOSING {"reason": "outside the closing window (...)", "status": "REFUSED"}
```

This shell check is a control, not evidence about the installed unit: it shows
the runner accepts the two settings, not that systemd gives them to the unit.
A reason that begins "not in schwab mode" here means something other than those
two settings is missing: stop and find out what. Without the two settings on the
line the same command says "not in schwab mode: GRID_OPTIONS_PRIMARY_PROVIDER is
not schwab"; that is the state of a unit installed without its drop-in.

Then install the units and the drop-in:

```bash
sudo install -m 0644 deploy/systemd/grid-options-closing.service.template \
    /etc/systemd/system/grid-options-closing.service
sudo install -m 0644 deploy/systemd/grid-options-closing.timer.template \
    /etc/systemd/system/grid-options-closing.timer
sudo install -d -m 0755 /etc/systemd/system/grid-options-closing.service.d
sudo install -m 0644 deploy/systemd/grid-options-closing.service.d/zz-options-provider-schwab.conf \
    /etc/systemd/system/grid-options-closing.service.d/zz-options-provider-schwab.conf
sudo systemctl daemon-reload
systemd-analyze verify /etc/systemd/system/grid-options-closing.service /etc/systemd/system/grid-options-closing.timer
systemctl show grid-options-closing.service -p DropInPaths   # names zz-options-provider-schwab.conf
```

Prove the installed unit is in schwab mode before the timer is enabled (Codex's
wording, adopted 2026-12-11; it replaces an unbounded tail of the journal, which
could have accepted an older refusal, and a hand start with no bound on when):

> Leave the timer disabled. For this check, use a trading day before noon New
> York time, and confirm the timer is inactive and the unit's DropInPaths
> includes the expected file. Record a journal cursor immediately before
> starting the unit. Start the unit once; read only OPTIONS_CLOSING messages for
> this unit after that cursor. Require exactly one fresh record, with status
> REFUSED and a reason beginning 'outside the closing window'. An empty, stale,
> duplicate, or different record stops here; leave the timer disabled. Do not
> run this test on a non-session day or in the eligible capture window.

A hand start is a real run: inside a closing window it makes the Schwab request
and can publish a batch. Before noon New York no window of any session is open
(the earliest opens at 12:52). On a non-session day the runner answers "not a
session day", which is a different record, so the check stops there too.

Paste as one block. It starts the unit only if every line before the start
holds, and it says STOP unless exactly one fresh record is the expected one.
(The verdict is on its own line after the parentheses on purpose: joined to them
with `&&`, the shell would ignore `set -e` inside and start the unit regardless.)

```bash
(
  set -eu
  [ "$(TZ=America/New_York date +%H)" -lt 12 ]                      # before noon New York
  [ "$(systemctl is-active grid-options-closing.timer || true)" = inactive ]
  [ "$(systemctl is-enabled grid-options-closing.timer || true)" = disabled ]
  systemctl show grid-options-closing.service -p DropInPaths \
    | grep -q '/etc/systemd/system/grid-options-closing.service.d/zz-options-provider-schwab.conf'
  cursor=$(sudo journalctl -n 1 --show-cursor --no-pager | sed -n 's/^-- cursor: //p')
  [ -n "$cursor" ]                                                  # no cursor, no start
  sudo systemctl start grid-options-closing.service
  sudo journalctl --sync
  fresh=$(sudo journalctl -u grid-options-closing.service --after-cursor="$cursor" -o cat --no-pager \
    | grep '^OPTIONS_CLOSING ' || true)
  printf '%s\n' "$fresh"
  [ "$(printf '%s\n' "$fresh" | grep -c '^OPTIONS_CLOSING ')" = 1 ]  # exactly one fresh record
  printf '%s\n' "$fresh" | grep -q '"reason": "outside the closing window'
  printf '%s\n' "$fresh" | grep -q '"status": "REFUSED"'
)
[ $? -eq 0 ] && echo "PROVED: the installed unit is in schwab mode" || echo "STOP: leave the timer disabled"
```

"not in schwab mode" in the fresh record means the drop-in is not in effect.
Whatever the STOP was, the timer stays disabled until it is understood.

Only after `PROVED`, enable:

```bash
sudo systemctl enable --now grid-options-closing.timer
systemctl list-timers grid-options-closing.timer        # NEXT: a weekday 12:54 or 15:54 New York
```

No scheduler restart is needed: no other process reads anything this unit sets.

First-run check, after a 15:54 New York firing:

```bash
journalctl -u grid-options-closing.service -n 20 --no-pager | grep OPTIONS_CLOSING
psql -d griddb -At -c "select capture_source, to_char(capture_started_at at time zone 'America/New_York','HH24:MI:SS'), row_count \
  from options_capture_batches where ticker='SPY' and snap_date=current_date order by capture_started_at desc limit 1"
# options_closing | 15:54:0x | about 4,000
```

The next morning's GEX-levels pre-open record should carry `"excluded": false`
unless SPY moved more than 0.25% in the session's last six minutes.

### Roll back

```bash
sudo systemctl disable --now grid-options-closing.timer
```

Nothing else changes: the batches it wrote stay, and the next session's last
capture is again whichever writer ran last.

**Switching schwab mode off on the server does not reach this unit by itself.**
Clearing the drop-ins on `grid-scheduler` and `grid-hermes` leaves this unit in
schwab mode, still making its Schwab request at 15:54. Removing this third
drop-in, or disabling this timer, is a required step of the mode-off runbook,
to be done with the other two and checked. With its drop-in gone the unit
refuses at every firing:

```bash
sudo rm /etc/systemd/system/grid-options-closing.service.d/zz-options-provider-schwab.conf
sudo systemctl daemon-reload
```

Check it took: `systemctl show grid-options-closing.service -p DropInPaths` no
longer names the file, or `systemctl is-enabled grid-options-closing.timer`
says `disabled`.

## `grid-gex-levels-read-receipt.{service,timer}` (templates, not installed)

One read-only run each weekday morning that writes a decision-time read receipt
for the GEX-levels v1 paper log's pre-open (`scripts/run_gex_levels_read_receipt.py`).
The receipt says whether the pre-open measured a reference at all, which version
of SPY's `options_daily_signals` row stood while it ran, and which capture batch
wrote that version. With it a report can call a session's input near-close (the
batch's writer is `options_closing`) or other; without it the session stays
unknown. The standard is in
`docs/paper_log/gex-levels-v1-note-20261208-ref-mismatch.md` ("What counts as a
link").

**What it does not touch.** The trial's pinned code, its cron line, its log and
its registration are not changed, and the runner never takes the trial's lock.
From the pre-open's new log line it keeps `session_date`, `run_at`,
`chain.snap_date`, `code_sha`, the two exclusion fields and one yes/no (did the
engine produce a measured reference); no level, price or outcome. From the
database it reads version ids, a write time and batch metadata in a read-only
transaction: no price and no chain value is stored. It requests nothing from any provider, so it needs
no schwab-mode setting and no drop-in.

**How the read is bracketed.** The trial's cron line starts the pre-open at
08:45 New York. The timer fires at 08:43. The runner reads the row's version,
waits for the pre-open's one new log line, and reads the version again. The
record's own start time must fall between the two reads. The row's version is
its `xmin` (the id of the transaction that wrote it): the same `xmin` before and
after means no other version was committed in between. The puller registers a
batch and writes the row in one transaction, so the batch with the same `xmin`
is the batch that wrote it. That is evidence for this write path as it is now,
not a general lineage key.

**Whether the pre-open read anything.** A stable row proves nothing if the
pre-open stopped before its engine ran. The pinned pre-open records its chain
and then returns at the stale-chain gate without calling the engine, and the
engine can fail before it has a spot. So the runner takes one yes/no from the
record: yes only when the pinned release (`07e1fc16`) wrote it, its exit is not
one that comes before the reference (`market_closed`, `late_preopen`,
`no_chain`, `stale_chain`, `engine_unavailable`), and its engine result is
available with a finite reference above zero. `ref_mismatch` and
`data_unavailable` come after the reference and do not undo the read. Anything
missing or unrecognised is a no (`NO_MEASURED_REFERENCE`).

**Outcomes.** One line is appended to
`/data/grid/paper_log/gex_levels_v1_read_receipts/read_receipts.jsonl` for every
bracket that opened: `LINKED` (the only status that gives a label), or the
reason it could not link (`CHANGED`, `NO_BATCH`, `AMBIGUOUS_BATCH`,
`INCONSISTENT`, `NO_ROW`, `ROW_HAS_NO_SPOT`, `NO_REFERENCE_ROW`,
`NO_MEASURED_REFERENCE`, `NO_PREOPEN_RECORD`, `NOT_BRACKETED`). The file is an append-only hash chain, in
its own directory beside the trial's, outside the vault mirror. A session whose
pre-open ran without this runner has no receipt and stays unknown: nothing is
filled in afterwards, and no earlier session is relabelled.

**The label a report may use.** `session_labels(receipts, paper_log)` and
nothing else. A session is near-close or other only when it has exactly one
receipt, the receipt is `LINKED`, the paper log verifies, and the receipt's
pre-open line (offset and SHA-256) is the line the trial itself uses for that
session in the log as it is at reporting: the last `preopen` line for the date,
the pinned release's own rule. "Verifies" is the pinned release's own check
(`storage.verify_chain`), made on the same single read of the log: the first
record carries the registration's SHA-256 and every record carries the SHA-256
of the line before it. A change anywhere in the log, also one that leaves the
session's own line and its place untouched, takes every label away. A later
pre-open line for the same date, a log that is missing, broken or ends in an
unfinished line, no receipt or two receipts all give unknown. `--verify` prints
`paper_log_verified` and, when it is false, `paper_log_problem` (which record,
never its content).

**Not wired into any report.** Nothing reads the receipts yet. A report that
wants the split calls `session_labels()` and reports every session it does not
name as unknown.

### Install (owner decision)

Check what the runner sees first. This opens no bracket and writes nothing:

```bash
cd /data/grid_v4/grid_release
sudo -u grid sh -c 'set -a; . /home/grid/grid_v4/grid_repo/.env; set +a; \
  /data/grid_v4/grid_venv-314/bin/python scripts/run_gex_levels_read_receipt.py --check'
# GEX_LEVELS_READ_RECEIPT {"latest_row": {"batches_sharing_its_transaction": 1, ...}, "paper_log_present": true, "paper_log_problem": null, "paper_log_verified": true, "rows": N, "status": "CHECKED", ...}
```

`paper_log_present` and `paper_log_verified` must be true and `rows` above zero.
If `paper_log_verified` is false, stop: no session could be given a label, and
`paper_log_problem` says which record of the trial's log does not verify. That
is a finding about the trial's log for its owner, not something to repair from
here. `batches_sharing_its_transaction`
is 1 on a normal day; 0 means the latest row was last written by something that
registered no batch, which is worth understanding before going on.

Then install the units:

```bash
sudo install -m 0644 deploy/systemd/grid-gex-levels-read-receipt.service.template \
    /etc/systemd/system/grid-gex-levels-read-receipt.service
sudo install -m 0644 deploy/systemd/grid-gex-levels-read-receipt.timer.template \
    /etc/systemd/system/grid-gex-levels-read-receipt.timer
sudo systemctl daemon-reload
systemd-analyze verify /etc/systemd/system/grid-gex-levels-read-receipt.service /etc/systemd/system/grid-gex-levels-read-receipt.timer
```

Prove the installed unit runs and refuses before the timer is enabled. A hand
start inside the opening window (a weekday 08:30:00 to 08:44:30 New York) would
open a real bracket and write a receipt, and a second receipt for a session
makes that session unknown. So the block below starts the unit only well away
from the window, and it says STOP unless exactly one fresh record is the
expected refusal. Paste as one block. (The verdict is on its own line after the
parentheses on purpose: joined to them with `&&`, the shell would ignore
`set -e` inside and start the unit regardless.)

```bash
(
  set -eu
  hhmm=$(TZ=America/New_York date +%H%M)
  [ "$hhmm" -lt 0815 ] || [ "$hhmm" -gt 0900 ]                      # well away from the opening window
  [ "$(systemctl is-active grid-gex-levels-read-receipt.timer || true)" = inactive ]
  [ "$(systemctl is-enabled grid-gex-levels-read-receipt.timer || true)" = disabled ]
  cursor=$(sudo journalctl -n 1 --show-cursor --no-pager | sed -n 's/^-- cursor: //p')
  [ -n "$cursor" ]                                                  # no cursor, no start
  sudo systemctl start grid-gex-levels-read-receipt.service
  sudo journalctl --sync
  fresh=$(sudo journalctl -u grid-gex-levels-read-receipt.service --after-cursor="$cursor" -o cat --no-pager \
    | grep '^GEX_LEVELS_READ_RECEIPT ' || true)
  printf '%s\n' "$fresh"
  [ "$(printf '%s\n' "$fresh" | grep -c '^GEX_LEVELS_READ_RECEIPT ')" = 1 ]  # exactly one fresh record
  printf '%s\n' "$fresh" | grep -q '"status": "REFUSED"'
  printf '%s\n' "$fresh" | grep -Eq '"reason": "(outside the opening window|not a weekday in New York)'
)
[ $? -eq 0 ] && echo "PROVED: the installed unit runs and refuses outside its window" || echo "STOP: leave the timer disabled"
```

Only after `PROVED`, enable:

```bash
sudo systemctl enable --now grid-gex-levels-read-receipt.timer
systemctl list-timers grid-gex-levels-read-receipt.timer    # NEXT: a weekday 08:43 New York
```

No other service is restarted, and nothing the trial runs is changed.

First-run check, after an 08:45 New York pre-open:

```bash
sudo journalctl -u grid-gex-levels-read-receipt.service --since today -o cat --no-pager | grep '^GEX_LEVELS_READ_RECEIPT '
# GEX_LEVELS_READ_RECEIPT {"input": "near_close" | "other" | "unknown", "reason": "...", "session_date": "...", "status": "..."}
sudo -u grid /data/grid_v4/grid_venv-314/bin/python /data/grid_v4/grid_release/scripts/run_gex_levels_read_receipt.py --verify
# GEX_LEVELS_READ_RECEIPT {"lines": N, "sessions": {...}, "status": "VERIFIED", ...}
```

`near_close` is expected only on a morning after the closing capture wrote the
previous session's row last. `other` after a session whose last capture was an
earlier one is as true an answer. `unknown` with its reason is the answer
whenever the read could not be proved.

Roll back: `sudo systemctl disable --now grid-gex-levels-read-receipt.timer`.
The trial is unaffected either way. Never delete or edit `read_receipts.jsonl`:
it is the only evidence of what each pre-open read, and a later session cannot
be given a receipt after the fact. From the day the timer is off, sessions are
unknown again.

## `GRID_ORACLE_SCHWAB=private-use` (grid-hermes; off until set)

Owner decision 2026-11-23: the Oracle forecast engine counts as private use and
may read Schwab captures (its entry quote and its options-signal row). The
predictions it builds from them are tagged `flow_context.private_use = "schwab"`
and reach admin requests only. Every reader that serves people, and every shared
aggregate, reads `store.options_provenance.VISIBLE_ORACLE_PREDICTIONS`.

That hiding lives in reader code, so a process still running an older release
would read tagged rows as ordinary ones. Turn the switch on only in this order:

1. Merge and deploy (grid-api, grid-hermes and grid-coordinator restart on the
   release). The Oracle still reads non-Schwab rows only.
2. Move every other long-running process that reads `oracle_predictions` onto
   the same release: grid-intelligence and grid-scheduler through the
   deploy.yml dispatch flags (each needs the owner's word), plus the long-running
   grid_release units (for example grid-surfacer-backfill, grid-goal-worker,
   astrogrid-api). Timers start fresh each run, so they need nothing. Check each
   unit's process start time against the release switch time.
3. Set `GRID_ORACLE_SCHWAB=private-use` in grid-hermes's environment and
   restart grid-hermes.
4. After the next hourly forward pass (:48), confirm SPY/QQQ rows carry the tag,
   and that a contributor token's `/api/v1/oracle/predictions` and
   `/api/v1/oracle/latest` do not return them while an admin token's do.

Roll back: unset the variable and restart grid-hermes. Rows already tagged stay
hidden from non-admin readers. Once any tagged row exists, never roll a reader
back to a release older than #1396 (and the model-state fix after it): the
older readers would serve tagged rows as ordinary ones. Disabling the producer
is not enough on its own.

Model state counts too. `oracle_models` holds running counters, cumulative
P&L, weights and timestamps that the scorer and weight evolution update from
every scored row, private ones included. Only an admin request reads them
(`/oracle/scorecard` admin branch, scoreboard weights); everyone else gets
public-cohort counts (`tests/test_oracle_model_state_private.py`).

## `GRID_OWNER_SCHWAB` (grid-hermes; on unless `off`)

Owner decision 2026-12-17: what reaches only the owner may read Schwab captures.
The first consumer is the forced-flow briefing (`intelligence/forced_flow_monitor.py`,
Hermes 06:00-06:40 UTC) and its waterfall e-mail: the e-mail goes to the owner's
alert mailbox, and `forced_flow_briefings` has no other reader
(`tests/test_options_provenance.py` fails when one appears, or when another
module uses the flag). Each briefing records `chain.schwab_private`.

Hermes saves each task's return value in `analytical_snapshots`, which
`/hermes-status` and the snapshots routes serve. For a private-use briefing
that value is the row id, the calendar count and whether an e-mail went out;
the regime, score, conditions and reason stay in `forced_flow_briefings`, and
the monitor's log line says only that the briefing was stored. The e-mail's
subject (count, regime label, chain day) is still written to the host journal
by the shared sender's "Newsletter sent" line, and by its warning when a send
is refused or its outcome is unknown. Those lines are WARNING and INFO: they
reach the journal on the server and nothing the API serves.

There is no deploy order: the release that reads Schwab rows is the only code
that sees the result. To turn it off, set `GRID_OWNER_SCHWAB=off` in
grid-hermes's environment and restart grid-hermes; the briefing then falls back
to the latest non-Schwab capture, and holds its e-mail when that capture misses
a completed session.

### The owner's other surfaces (traced 2026-12-17; none switched)

The test for a consumer is the one the forced-flow briefing passed: nothing it
writes is served to a contributor, published, or put into a language model's
context. Each surface below was traced from its read to every place its output
goes. A Hermes task's return value counts as output too: Hermes stores it in
`analytical_snapshots`, which routes serve (above). None passes, so the switch
still has one consumer.
`tests/test_options_provenance.py` holds the list (`LEFT_FILTERED`) and fails
when one of these modules gains a way to admit Schwab rows.

| Consumer | Options read | Where its output goes | Result |
| --- | --- | --- | --- |
| 100x options digest (`alerts/hundredx_digest.py`) | `OptionsScanner.scan_all` | E-mail to `ALERT_EMAIL_TO`. Before that every card is sent to an LLM review prompt; the run updates `options_daily_signals.spot_price`, writes `raw_series` and appends `options_digest_calls`. Switched off since 2026-11-09 (`OPTIONS_DIGEST_ENABLED=false`, pinned by a test). | Filtered. LLM context, writes to shared tables, and not running. |
| Dealer-flow briefing (`ollama/dealer_flow_briefing.py`) | `DealerGammaEngine` for SPY/QQQ/IWM, `LATEST_DAILY_SIGNALS` | LLM prompt; `dealer_flow_briefings`, served by `GET /api/v1/derivatives/flow-narrative` to any signed-in user. | Filtered. Served and LLM context. |
| Market briefing (`ollama/market_briefing.py`, Hermes) | SPY put/call from `VISIBLE_DAILY_SIGNALS` | LLM prompt; `market_briefings` and `outputs/market_briefings/`, served by `/api/v1/ollama`. | Filtered. Served and LLM context. |
| Daily dealer-GEX row (`physics/dealer_gex_daily.py`) | `DealerGammaEngine` registered-batch replay | `dealer_gex_daily`, read by the god view (`/api/v1/godview`) and the market-state record. | Filtered. Stored and served. |
| GEX-levels paper log (`paper_log/gex_levels/`) | `VISIBLE_SNAPSHOTS`, its own engine adapter | JSONL on grid-svr only. But the log is pre-registered and frozen, its code is installed by hash, and its registration names the chain it reads. | Filtered. Another chain is an amendment for the owner to rule on, not a read switch; a merge would not change the installed code either. |
| Batch replay (`paper_log/gex_batch_replay.py`) | `VISIBLE_BATCH_SNAPSHOTS`, `VISIBLE_CAPTURE_BATCHES` | A JSON receipt on stdout, used as review evidence; it carries no private-use label. | Filtered. It refuses a Schwab batch on purpose (pinned). |
| Desk brief (`analysis/desk_brief.py`) | None: it reads gex-watch over HTTP, not the options tables. | Not traced further. | Nothing to switch. |
| Daily layout (`analysis/daily_layout.py`) | Already the owner's read, by the decision of 2026-11-23: `DealerGammaEngine(include_schwab=True)` beside the public read, labelled `schwab-private`. | Owner's private vault through the fleet reporter (and so `agent_reports`, whose route is admin-only). Read by language models by design: the owner's cloud morning routine. | Unchanged. Not moved under this switch, whose test excludes LLM context; it rests on its own decision. |
| Oracle forward-health e-mail (Hermes), `scripts/oracle_forward_health_check.py` | None: counts of `oracle_predictions`, already the owner's view (2026-11-23). | Owner's mailbox (a generic e-mail that carries no number); the operator's terminal. | Unchanged. |
| Oracle report e-mail (`oracle/report.py`), Hermes daily digest (`scripts/daily_digest.py`) | None: the report is built from the cycle result in memory; the digest reads no options table. | Owner's mailbox. | Nothing to switch. |

Every other reader of the options tables outside `api/` (the scanner, the
recommender and tracker, the valuation, flow, thesis and intelligence modules,
`orchestration/llm_task_workers.py`) writes a table a route serves, returns to a
route, or builds an LLM prompt. They keep the filtered read.

The sites that admit Schwab rows with a literal `True` (the daily layout and the
forward-health counts, above) are counted by
`test_a_literal_true_admits_schwab_rows_only_at_the_listed_sites`; a new one
fails it.

What it would take to bring the 100x digest under the switch, if the owner wants
it back on Schwab chains: drop or keep-local the LLM review for Schwab-built
cards, stop the run writing `options_daily_signals` and `raw_series`, mark
`options_digest_calls` rows private-use and pin that table's readers, and
re-enable the digest. That is a product decision, not made here.

### When the forward pass has no usable forecast

With the switch off and Schwab as the options provider, the Oracle cannot read
its own forward capture: it freezes an older public quote, the entry-price
policy refuses it, and every model abstains (2026-11-23 to 11-25: 1,830
`no_data` rows, each pass reported `completed`). That is now loud:

- the pass reports `all_abstained` (some ticker abstained) or `no_result` (no
  ticker even had a candidate) instead of `completed`, and logs an ERROR.
  `completed` and `partial` now mean that at least one captured ticker holds a
  forecast;
- one `[GRID CRITICAL] Oracle forward pass needs attention (<session date>)`
  e-mail per session: at once when every candidate abstained, after two or more attempts
  that stored nothing over at least an hour, and from the daily sweep for a
  session in which no pass ran or which ended with a cohort ticker lacking a
  forecast (a ticker on which no model produces a candidate writes no row).
  "Already sent" is one marker row per session in `oracle_iterations`
  (`oracle/forward_alert.py`), shared by Hermes and the sweep, so a Hermes
  restart or the sweep judging Friday again over a weekend sends nothing new.
  The e-mail is generic on purpose: the session date and where an
  authenticated admin can read the rest. Counts, tickers, reasons and the
  status stay on the host (the log, the sweep's alert file, the check script).
  An ended session with a single attempt and nothing stored is reported by the
  sweep too; the two-attempt, one-hour grace applies only while it is open;
- `GET /api/v1/oracle/forward-health` and the status line on the Oracle page
  say whether the session has a forecast for every cohort ticker. An admin
  request also gets the attempt count, whether the alert was sent, and, when a
  private-use capture was the newest one at the decision, a note saying so and
  what to check. Everyone else gets an answer built from public rows and the
  clock alone. No read looks past the instant it is asked about;
- `scripts/oracle_forward_health_check.py --ended` exits 1 for a session that
  ended with none (`--notes` adds the possible cause, for an operator at the
  terminal). The daily freshness sweep runs it with `--alert --write-alert`.
  The sweep's installed copy is root-owned, so after a release that changes
  it, reinstall it:

```bash
sudo install -m 0755 -o root -g root \
  /data/grid_v4/grid_release/server_setup/grid-data-freshness-check.sh \
  /usr/local/bin/grid-data-freshness-check.sh
```

A pass that leaves the session waiting is followed sooner than an hour later
(`oracle.forward_health.retry_plan`): about every 10 minutes, with a fresh
capture each time, until the wait ends, 13 attempts have been made in the
session, or 30 minutes before the close. "Waiting" is judged per ticker, on
what it ended the newest finished pass with: it waits after `no_quote` (it
abstained for want of a qualified quote, `flow_context.abstention_kind` =
`no_qualified_quote`) and after `no_capture`. It does not wait after `no_vote`
(the quote qualified and no model produced a candidate), so a ticker that
abstained for its quote at 14:31 and got a qualified quote and no vote at 14:41
is done, although its earlier abstention rows are still there. A session whose
newest capture is a private-use one does not wait either (if the Oracle cannot
read that one it cannot read the next; the pass stays hourly and the alert is
sent at once). Each pass writes its own account as one row in
`oracle_iterations`
(`oracle_forward_v2:SPY_QQQ:1d:outcome:<status>|attempt=<attempt clock>|SPY=...|QQQ=...`);
only the newest attempt's account is read, matched by that clock.

The pass that succeeds makes the forecast, with its own decision time and its
own frozen quote. An earlier abstention keeps its row and its clock. The
20-minute and same-session quote rules are unchanged. While a retry is minutes
away the alert waits for the second attempt.

An abstention is the honest record of a pass with no qualified quote. Nothing
here repairs or regenerates one; the fix for the cause is the switch above.
