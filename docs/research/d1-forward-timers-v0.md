# Forward D1: the timers for the collector, the price capture and the universe run (v0)

GRID #1129, plan §6 items 4, 5 and 6. This note proposed the units; installing a unit was the owner's approval of
its item. The repository installs, enables and runs nothing. The producers are qualified in `docs/research/d1-qualified-versions.json`:
`d1-edgar-collector-v1` and `d1-price-capture-v1` (verdict 7722365001, re-confirmed unchanged since), and
`d1-universe-run-v2`. What each producer does is `docs/research/d1-forward-producers-v0.md` §2 (collector), §3
(capture) and §4 (universe run); this note is only how they are run.

*Status, 2026-12-16:* **all three items are installed** from this note's units. The collector timers have run since
2026-12-15, and the capture timer since 2026-12-16 (after the warm-up). The universe-run timers (item 6, §10; #1722,
reviewed ACCEPT_WITH_NOTES) were installed and enabled on 2026-12-16 at 17:50 New York time; their first scheduled
runs are that session's 19:52 snapshot and 20:01 decide.

## 1. The units

All are `Type=oneshot` templates in `deploy/systemd/`, run as `User=grid` from the release tree
`/data/grid_v4/grid_release` on `/data/grid_v4/grid_venv-314/bin/python`. They name that interpreter themselves, as
the newer templates do, so **no `py314.conf` drop-in is needed** (`deploy/python314/cutover.sh` only rewrites units
that still name `/usr/bin/python3`).

| Unit (`.service` + `.timer`) | Command | When (New York time) | `Persistent` | `AccuracySec` | `TimeoutStartSec` |
|---|---|---|---|---|---|
| `grid-d1-edgar-poll` | `edgar_collector_v2 poll` | every 15 min, 06:00–19:30, Mon–Fri | false | 1s | 30min |
| `grid-d1-edgar-closing-poll` | `edgar_collector_v2 poll` | 19:45, Mon–Fri | true | 1s | 30min |
| `grid-d1-edgar-reconcile` | `edgar_collector_v2 reconcile --date <day>`, for yesterday (ET), then each day still owed | 06:15, Tue–Sat | true | 1min | 90min |
| `grid-d1-price-capture` | `price_capture daily --scheduled` | 18:10 and 19:20, on sessions | false | 1s | 110min |
| `grid-d1-universe-snapshot` | `universe_run snapshot --session <today, ET>` | 19:52, on sessions, after the closing poll has ended | false | 1s | 30min |
| `grid-d1-universe-decide` | `universe_run decide --session <today, ET> --qualified <the record's versions>` | 20:01, on sessions, after the snapshot (and any capture still running) | false | 1s | 90min |

The warm-up is **not a timer**: it is a one-shot command for the operator (§6). The universe run's timing, order and
inputs are §10.

**Time zone.** Every `OnCalendar` names `America/New_York` explicitly. The server runs on UTC, so the schedules
follow DST without edits. (`tests/test_d1_forward_timers.py` checks every elapse over a year with
`systemd-analyze calendar` where it is available.)

### Why these choices

- **The closing poll is its own unit.** A timer that fires while its own oneshot is still running is dropped by
  systemd. If the 19:30 poll were slow, a single poll unit would silently lose the 19:45 trigger, and with it the
  session's scheduled collector run (ruling (c)). The closing-poll unit instead waits up to 10 minutes for the
  shared collector lock (`flock -w 600`), so it starts after the 19:30 poll ends and no later than 19:55, before D at
  20:00. What makes a poll the closing poll is ruling (c): its own start instant, at or after 19:45 and before D.
- **No overlap.** The three collector units share one lock, `/tmp/grid-d1-edgar-collector.lock`. A regular poll
  that finds it held is skipped (`flock -n -E 75`, `SuccessExitStatus=75`: not a failure). The next poll reads
  back past the high-water mark less two hours, so a skipped poll leaves no gap. Reconcile waits up to 30 minutes.
  The producers also hold their own run lock (`<run dir>/<producer>/.lock`; a second run raises `Busy`). The `flock`
  gives a clean skip or wait in place of a `Busy` failure.
- **`Persistent=`, deliberately:**
  - *Regular polls: false.* A missed poll needs no catch-up, since the next poll reads back past the mark. Catch-ups at boot would only contend for the lock.
  - *Closing poll: true.* A trigger missed while the host was down fires at boot. A catch-up that starts before 20:00 is a real closing poll. One that starts later is an ordinary poll that cannot make the session `OK`. **A late catch-up is never counted as the 19:45 closing poll**: ruling (c) reads the start instant, and the record shows it.
  - *Reconcile: true.* It is idempotent and never a scheduled run, so a catch-up cannot change a session's status. Every run also catches up the days still owed, up to 14 days back; an older day is reconciled by hand (§7).
  - *Capture: false.* A boot catch-up would pass `--scheduled` at a time nobody scheduled. If it started after 20:00, it would become a session's maturing capture (rule 7). A missed capture is on record as missing, and the next scheduled run asks again for every bar not yet stored (R1 of #1699).
- **Sessions only, for the capture.** The capture does **not** skip a non-session by itself. On a holiday it would capture the previous session, and a run after 20:00 of that session would mature its horizons. So the unit's `ExecCondition` asks the capture's own calendar (`analysis.d1_selection.RegularCalendar`, one of the record's deciding files) whether today in New York is a regular session:
  - not a session: a clean skip (exit 1);
  - any error in the check: exit 255, which fails the unit rather than skipping silently. This is tested.
  - **The record first** (N4 of the #1709 review). The calendar code is itself a recorded file, so the condition
    first runs `qualified_versions` (every recorded file has its hash, and the record names `d1-price-capture-v1`).
    A refusal exits 255. Changed record code therefore **fails** the run (`systemctl --failed`); it never skips it.
    systemd treats an `ExecCondition` exit of 1–254 as "skip" and 255 as a failure.

  The collector polls every weekday, holidays included, because EDGAR is open on some market holidays.
- **Reconcile runs Tuesday to Saturday.** EDGAR publishes a daily form index for business days only. A federal holiday's reconcile ends `FAILED` (the SEC answers HTTP 403, not 404, for an index it never published), which is expected. When the market is open that day, the morning check knows it (§11).
- **A late index is caught up.** The SEC published no index for 2026-12-29 by 06:15 the next morning, nor by noon, and the unit only asked for yesterday, so nothing came back to that day. Now `ingestion/d1_forward/reconcile_owed.py` lists each weekday since the first recorded reconcile that has no `OK` one (federal holidays and announced closures excepted). `PARTIAL` keeps what it stored, but the day stays owed. The unit runs yesterday first, then the owed days of the last 14, oldest first, with a 5-minute lock wait each, so the waits together fit the unit's 90 minutes. An older day stays owed, and the morning check names it, until a hand run of it ends `OK` (§7). The unit exits with yesterday's status, or 3 when a catch-up failed. A filing stored late reads as late, as after a hand run.
- **Timeouts** are sized to the run, never to the next trigger:
  - A killed poll is worse than a slow one: a poll stopped after reading the feed is a gap, and fails the session.
  - A capture takes about 40–60 minutes (#1699 note 1). If the 18:10 run is still going at 19:20, systemd drops that trigger, and the next scheduled run retries.

## 2. The environment file and the run directory

The services' `EnvironmentFile` (the repository `.env` that every release-tree unit reads) carries the Tiingo key
(`TIINGO_API_KEY`), the SEC identity (`SEC_USER_AGENT`) and the database settings. It has **no**
`GRID_D1_WRITER_PASSWORD` and **no** `GRID_D1_RUN_DIR`, and the producers refuse to start without both. They go in a
second file, read after the first:

**`/etc/grid/d1-forward.env`**, owned by `root:root`, mode `0600`. systemd reads it as root before it drops to
`grid`, so a casual hand run as `grid` (one that does not go through these units or root's `systemd-run`) has no
writer password and cannot write. **That is an accident guard, not a security boundary** (N5 of the #1709
review):
- systemd puts the value into each D1 run's environment, and any process running as `grid` can read
  `/proc/<pid>/environ` of a running D1 unit (more than 56 runs a day);
- `grid` is the service account of many GRID services, not a confined account.

`LoadCredential=` would be stronger (the password as a credential file that only the unit can read), but the
producers read the password from the environment, so it needs producer code: a v2 matter. The file holds exactly
two lines:

```
GRID_D1_RUN_DIR=/data/grid_v4/d1-forward
GRID_D1_WRITER_PASSWORD=
```

The operator adds the password after `GRID_D1_WRITER_PASSWORD=`, in an editor (`sudoedit`), never on a command
line. It is the password already set for the `grid_d1_writer` role. Nothing in this repository holds it.

**The run directory, `/data/grid_v4/d1-forward`**, is outside the per-commit release tree, so a deploy never touches
it. It is owned by `grid:grid`, mode `0700`, and every unit runs with `UMask=0077`. Each producer writes under its
own subdirectory:
- `edgar_collector/` and `price_capture/`: `runs-<ET date>.jsonl` (the hash-chained run record), the collector's
  high-water mark, and `raw/`;
- `universe_run/`: its run record only. The decision lines are in it; the snapshot is a row in `d1_snapshots`.

The universe run's `snapshot` also reads `security_master` and `security_identifiers`, which `grid_d1_writer` cannot
read. It reads them on the service's own database settings from the repo `.env`, in a `READ ONLY` transaction, and
stores the snapshot as `grid_d1_writer`. Nothing new goes in either file.

Create both (step 2 of §5).

## 3. The gates: no unqualified code runs

Each service runs three checks before anything is read or written, inside the run's own `sh -c`, after
`cd "$(readlink -f /data/grid_v4/grid_release)"`, `&&`-chained with `exec flock … <producer>`. The release path is a
symlink that a deploy repoints to a new per-commit directory. Separate `ExecStartPre` lines would each re-resolve
it, so a deploy landing between the gates and the run could run code the gates never checked (N3 of the #1709
review). In one shell, the gates and the producer read the same resolved tree, and `PYTHONPATH` is that directory.
A refusal fails that run (exit 1) and writes nothing:
1. `git diff --quiet HEAD --`: the tree has no tracked change.
2. `python -m ingestion.d1_forward.qualified_versions check`: every file the record names has its recorded sha256.
   On a mismatch it prints which file, to the journal.
3. `python -m ingestion.d1_forward.qualified_versions versions | grep -qw <version>`: the record qualifies this unit's
   own version (`d1-edgar-collector-v1`, `d1-price-capture-v1` or `d1-universe-run-v2`). Check 2 alone would pass if a later change
   removed this producer's entry along with its code.

So a deploy that changes qualified code without a new record entry stops these units: the timers keep firing, and
every run refuses, visibly (`systemctl --failed`), until the owner approves a new version and new units. A new
version string needs new templates on purpose: the version is named in the gate.

**Operational coupling.** Any merge that touches any file of the record halts *all* D1 producers, not only the one
whose code changed. That includes shared files like `ingestion/market_calendar.py` and
`analysis/smallcap_universe.py`. Each halted closing poll is a session that is not `OK`. The record's hash test
fails such a PR in CI, but GRID has no branch protection, so **treat the record's files as frozen for the forward
window**, and land a needed change only with its new record entry and the owner's approval.

These gates are also the timer-level answer to note C4 of the record: "the collector and the capture write no
`dirty` flag". Gate 1 refuses a dirty tree, and gates 2 and 3 refuse unqualified code. Each run's `run_start.code`
still records the revision and the file hashes (§5, verify).

## 4. Logs and retention

- **The run record is the authority, and it is kept permanently.** It is append-only and hash-chained, with one file per producer per New York day (`python -m ingestion.d1_forward.<producer> verify-records` checks it). Never delete or edit a run-record file: a lost file makes its sessions read `NOT_RUN`.
- **stdout and stderr go to the journal:** `journalctl -u grid-d1-edgar-poll` (and the other units). Each run prints one JSON line: run id, status, and the run's counts. Journal retention is the host's journald setting (`journalctl --disk-usage`). The journal is a convenience copy; the run record is the evidence.
- **`raw/` (#1698 note 5).** The fetched bytes are already gzipped (`gzip`, `mtime=0`) by the producers:
  - the collector, under `edgar_collector/raw/<acceptance ET date>/`;
  - the capture, under `price_capture/raw/<session>/<run_id>.jsonl.gz`.

  They are the evidence behind each row's `body_sha256` and `response_sha256`. **Proposal: keep every `raw/` file through the burn-in and the D1 look's grading, with no automatic deletion.** Rough sizing, to be measured in week 1:
  - collector: a few MB a day, more in the 10-K season (10-K bodies are 1–5 MB before gzip);
  - capture: a few MB a session, growing slowly with the response size (#1699 note 5).

  That is a few GB a year in all. The weekly check in §5 records the size. Archiving after the look is a later owner decision.

## 5. Install runbook (owner-approved steps only, in order)

Run on the server, by the operator, after an explicit approval of item 4, item 5 or item 6. The commands for one
item only are marked. Items 4, 5 and 6 are installed (2026-12-15, 2026-12-16 and 2026-12-16). Item 6 reused steps 1
to 3 of items 4 and 5: it checked them (step 1 and the two `d1run` lines of step 3), reused the run directory and the
env file, and created nothing new. The steps stay here for a reinstall.

1. **The checkout.** The release tree is at the commit that merged this proposal or later, and it is clean:
   ```bash
   git -C /data/grid_v4/grid_release status --porcelain --untracked-files=no   # must print nothing
   git -C /data/grid_v4/grid_release rev-parse HEAD
   ```
   If git refuses the tree as "dubious ownership" when run as `grid`, gate 1 would fail every run. Fix ownership or `safe.directory` first.
2. **The run directory and the env file.**
   ```bash
   sudo install -d -o grid -g grid -m 0700 /data/grid_v4/d1-forward
   sudo install -d -o root -g root -m 0755 /etc/grid
   sudo install -o root -g root -m 0600 /dev/null /etc/grid/d1-forward.env
   sudoedit /etc/grid/d1-forward.env   # add the two lines of §2; type the password after GRID_D1_WRITER_PASSWORD=
   sudo stat -c '%U:%G %a' /etc/grid/d1-forward.env /data/grid_v4/d1-forward   # root:root 600, grid:grid 700
   ```
3. **A helper for hand runs, with the units' own environment** (a shell function, for this session only):
   ```bash
   d1run() { sudo systemd-run --quiet --uid=grid --gid=grid --pipe --wait --collect \
     -p WorkingDirectory=/data/grid_v4/grid_release \
     -p EnvironmentFile=/home/grid/grid_v4/grid_repo/.env -p EnvironmentFile=/etc/grid/d1-forward.env \
     -p Environment=PYTHONPATH=/data/grid_v4/grid_release -p Environment=PYTHONUNBUFFERED=1 -p UMask=0077 \
     /data/grid_v4/grid_venv-314/bin/python -m "$@"; }
   d1run ingestion.d1_forward.qualified_versions check      # every entry stands, no mismatch
   d1run ingestion.d1_forward.qualified_versions versions   # names d1-edgar-collector-v2 and d1-price-capture-v1 (item 6: and d1-universe-run-v2)
   ```
4. **Copy the templates of the approved item only** (N2 of the #1709 review: installing a unit is the approval).
   Item 4, the collector:
   ```bash
   cd /data/grid_v4/grid_release/deploy/systemd
   for u in grid-d1-edgar-poll grid-d1-edgar-closing-poll grid-d1-edgar-reconcile; do
     sudo install -m 0644 "$u.service.template" "/etc/systemd/system/$u.service"
     sudo install -m 0644 "$u.timer.template"   "/etc/systemd/system/$u.timer"
   done
   sudo systemctl daemon-reload
   sudo systemd-analyze verify /etc/systemd/system/grid-d1-edgar-*.service /etc/systemd/system/grid-d1-edgar-*.timer
   ```
   Item 5, the capture:
   ```bash
   cd /data/grid_v4/grid_release/deploy/systemd
   sudo install -m 0644 grid-d1-price-capture.service.template /etc/systemd/system/grid-d1-price-capture.service
   sudo install -m 0644 grid-d1-price-capture.timer.template   /etc/systemd/system/grid-d1-price-capture.timer
   sudo systemctl daemon-reload
   sudo systemd-analyze verify /etc/systemd/system/grid-d1-price-capture.service /etc/systemd/system/grid-d1-price-capture.timer
   ```
   Item 6, the universe run:
   ```bash
   cd /data/grid_v4/grid_release/deploy/systemd
   for u in grid-d1-universe-snapshot grid-d1-universe-decide; do
     sudo install -m 0644 "$u.service.template" "/etc/systemd/system/$u.service"
     sudo install -m 0644 "$u.timer.template"   "/etc/systemd/system/$u.timer"
   done
   sudo systemctl daemon-reload
   sudo systemd-analyze verify /etc/systemd/system/grid-d1-universe-*.service /etc/systemd/system/grid-d1-universe-*.timer
   ```
   No `py314.conf` drop-in is needed (§1).
5. **Item 5 only: the warm-up first** (§6). Then enable the capture timer, so the warm-up's start is the origin
   before any daily range is chosen.
6. **Enable the timers** (only the timers: the services are started by them):
   ```bash
   sudo systemctl enable --now grid-d1-edgar-poll.timer grid-d1-edgar-closing-poll.timer grid-d1-edgar-reconcile.timer   # item 4
   sudo systemctl enable --now grid-d1-price-capture.timer                                                              # item 5
   sudo systemctl enable --now grid-d1-universe-snapshot.timer grid-d1-universe-decide.timer                            # item 6
   ```
   Item 6: enable both timers together, and before 19:52 New York time on a session, so that session gets both its
   snapshot and its decision. A decide without its session's snapshot gates every event as missing input (§10).

**Verify.**
- `systemctl list-timers 'grid-d1-*'` shows the next elapse of each, in UTC (06:00 ET is 11:00 UTC in winter, 10:00 UTC in summer). `timedatectl` shows `System clock synchronized: yes`, since `AccuracySec=1s` is only as good as the clock.
- **Wait for each unit's first scheduled run; never start a service by hand to test it.** `grid-d1-price-capture.service` refuses a manual start (`RefuseManualStart=yes`): a hand start passes `--scheduled`, and after 20:00 of a session it would become that session's maturing capture (N1). The two universe-run services refuse it too: a hand snapshot before the closing poll ends would fix the session's one snapshot early, and a hand decide would become the session's decision log (§10). After the first scheduled run, `systemctl status <unit>.service` and `journalctl -u <unit> -n 20` show the gates passing and one JSON result line.
- The first run's `run_start` records the code that ran. Its `revision` must equal the release tree's HEAD, and its `files_sha256` must equal the record entry's `named_files`. As `grid` (reads only):
  ```bash
  sudo -u grid /data/grid_v4/grid_venv-314/bin/python - <<'EOF'
  import json, pathlib, subprocess
  rec = json.loads(pathlib.Path("/data/grid_v4/grid_release/docs/research/d1-qualified-versions.json").read_text())
  head = subprocess.run(["git", "-C", "/data/grid_v4/grid_release", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
  for producer, version in (("edgar_collector", "d1-edgar-collector-v2"), ("price_capture", "d1-price-capture-v1"),
                            ("universe_run", "d1-universe-run-v2")):
      files = sorted(pathlib.Path("/data/grid_v4/d1-forward", producer).glob("runs-*.jsonl"))
      starts = [json.loads(l) for f in files for l in f.read_text().splitlines() if '"kind":"run_start"' in l]
      if not starts:
          print(producer, "no run yet"); continue
      code = starts[-1]["code"]
      entry = next(e for e in rec["entries"] if e["version"] == version)
      print(producer, starts[-1]["producer_version"] == version, code["revision"] == head,
            code["files_sha256"] == entry["named_files"])
  EOF
  ```
  It prints three `True` per producer that has run. (The collector and the capture record no `dirty` field; gate 1 refused a dirty tree before the run started. The universe run records `dirty`, and it must be `false`.)
- Collector, the first session after enabling: `d1run ingestion.d1_forward.edgar_collector status --session <S>` reads `OK` after the 19:45 poll.
- Run records: `d1run ingestion.d1_forward.edgar_collector verify-records`, `d1run ingestion.d1_forward.price_capture verify-records` and `d1run ingestion.d1_forward.universe_run verify-records` print `{"broken": {}}`.
- Item 6, the first session after enabling: `journalctl -u grid-d1-universe-snapshot -u grid-d1-universe-decide --since today` shows the snapshot starting after the closing poll's `Finished` line and ending before 20:00 (its `run_end` has `before_deadline: true`), then decide starting at 20:01 or later with one JSON line, `"status": "OK"`. Its `run_end` in `universe_run/runs-<date>.jsonl` has `decision_log: true` and the counts by family, class and kind.
- **Item 6: the decision log is trusted** (N1 of the #1722 review). The script above prints `dirty` for no producer, so
  check S's decision log with the record's own audit (reads only):
  ```bash
  d1run ingestion.d1_forward.qualified_versions audit-run --session <S>   # {"trusted": true, "why": []}, exit 0
  d1run ingestion.d1_forward.qualified_versions tally --session <S>       # the session's counts (optional)
  ```
  `audit-run` finds S's decision log (its first decide that ended `OK`) and checks its `run_start`: a version the
  record names, the record's qualified set as `--qualified`, the recorded file hashes, and `dirty: false`. Anything
  else prints `"trusted": false` with the reasons, and exits 1. A session with no decision log prints
  `"why": ["no decision log"]`.
- Weekly: `sudo du -sh /data/grid_v4/d1-forward/*/raw` (the §4 size check).

**Stop** (any time; nothing is deleted, the run records stay). `disable --now` stops the *schedule*; a run already
going is left to finish:
```bash
sudo systemctl disable --now grid-d1-edgar-poll.timer
sudo systemctl disable --now grid-d1-edgar-closing-poll.timer
sudo systemctl disable --now grid-d1-edgar-reconcile.timer
sudo systemctl disable --now grid-d1-price-capture.timer
sudo systemctl disable --now grid-d1-universe-snapshot.timer
sudo systemctl disable --now grid-d1-universe-decide.timer
```
To stop a run that is going now, also stop its service, e.g. `sudo systemctl stop grid-d1-edgar-poll.service`. A
poll killed after it read the feed reads `STOPPED` and **is a gap**: the session it covers is not `OK` (ruling (c)).
A killed capture leaves its unstored bars to the next scheduled run. A killed snapshot stores nothing, or its one
version. A killed decide has no `run_end`, so it is not the decision log: run it again by hand (§7).

**Rollback** (stop, then remove the units; the run directory, the env file and every stored row stay, because the
stores are insert-only):
```bash
for u in grid-d1-edgar-poll grid-d1-edgar-closing-poll grid-d1-edgar-reconcile grid-d1-price-capture \
         grid-d1-universe-snapshot grid-d1-universe-decide; do
  sudo systemctl disable --now "$u.timer"
  sudo systemctl stop "$u.service"
  sudo rm -f "/etc/systemd/system/$u.timer" "/etc/systemd/system/$u.service"
done
sudo systemctl daemon-reload
```
A session whose collector runs stopped reads `NOT_RUN` or `FAILED`, and its late 8-Ks count as late. That is the
conservative reading, and it is on record. Item 6 alone rolls back with the last two names only; a session after
it has no snapshot and no decision log, which the run record shows.

### 5.1 Switching the collector units to `d1-edgar-collector-v2`

v2 (`docs/research/d1-forward-producers-v0.md` §2.1) is v1 plus one path for an index-headers page whose acceptance
is empty. It shares v1's run record, lock and high-water mark, so the switch needs no state change: the first v2 poll
reads back from v1's mark, and ruling (c) reads v1's and v2's polls as one stream. Only after v2's record entry is on
`main` and deployed (each unit's gate refuses an unrecorded version, so a unit switched early only fails visibly):
1. Check the release tree: `d1run ingestion.d1_forward.qualified_versions versions` names `d1-edgar-collector-v2`.
2. Copy the three switched services only (`grid-d1-edgar-{poll,closing-poll,reconcile}.service.template`, as in
   step 4); the timers do not change. Then `sudo systemctl daemon-reload`. Do it outside 19:30–20:05 New York time,
   so no closing poll straddles the switch.
3. The next poll's `run_start` shows `producer_version: d1-edgar-collector-v2` and its `files_sha256` equal to the
   v2 entry's `named_files` (the check above, with the v2 pair). `edgar_collector status --session <S>` reads `OK`
   after the 19:45 poll.

To go back, copy the v1 templates from the commit before the switch and reload: v1 continues v2's mark the same way.
v1's entry stays in the record, so its rows and receipts stay accepted.

## 6. The one-time warm-up (item 5, an operator command, not a timer)

Rule 9 needs 60 stored bars before A, and the volatility window needs more. The warm-up loads each candidate's
history once, from at least 90 sessions back. Its start becomes the fixed origin of every later daily range
(`price_capture.warmup_origin`: the earliest warm-up start in the run records). So run it **once, against the same
run directory, before the capture timer is enabled**.

**The start date** is the session 100 sessions before today (90 plus a margin), and never before 2026-01-01. The
capture refuses an earlier start before any request. To compute it (reads only):
```bash
sudo -u grid sh -c 'cd /data/grid_v4/grid_release && /data/grid_v4/grid_venv-314/bin/python - <<"EOF"
from datetime import date, timedelta
from analysis.d1_selection import RegularCalendar
cal, d, n = RegularCalendar(), date.today(), 0
while n < 100:
    d -= timedelta(days=1)
    n += cal.is_open(d)
print(max(d, date(2026, 1, 1)))
EOF'
```
**The command** (the gates, then the run, in its own named unit so it is logged; never `--scheduled`). It is one
`&&` chain, so a failed gate stops it before `systemd-run` (N6):
```bash
git -C /data/grid_v4/grid_release diff --quiet HEAD -- \
  && d1run ingestion.d1_forward.qualified_versions check \
  && d1run ingestion.d1_forward.qualified_versions versions | grep -qw d1-price-capture-v1 \
  && sudo systemd-run --unit=grid-d1-price-warmup --uid=grid --gid=grid --collect \
  -p WorkingDirectory=/data/grid_v4/grid_release \
  -p EnvironmentFile=/home/grid/grid_v4/grid_repo/.env -p EnvironmentFile=/etc/grid/d1-forward.env \
  -p Environment=PYTHONPATH=/data/grid_v4/grid_release -p Environment=PYTHONUNBUFFERED=1 -p UMask=0077 \
  /usr/bin/flock -n /tmp/grid-d1-price-capture.lock \
  /data/grid_v4/grid_venv-314/bin/python -m ingestion.d1_forward.price_capture warmup --start <DATE>
journalctl -fu grid-d1-price-warmup
```
It shares the capture's lock, so it cannot run beside a scheduled capture. It costs about one request per candidate
(about 5,800). A warm-up matures nothing (rule 7).

## 7. Hand runs (no write, unless stated)

With `d1run` from §5 step 3:
- `d1run ingestion.d1_forward.edgar_collector status --session <S>`: S's scheduled collector run (ruling (c)).
- `d1run ingestion.d1_forward.price_capture matured --exit-session <X>`: the capture that matures X (rule 7).
- `d1run ingestion.d1_forward.<producer> verify-records`: the run-record chains.
- **A missed reconcile (writes):** `d1run ingestion.d1_forward.edgar_collector_v2 reconcile --date <YYYY-MM-DD>`, the version the units run. It is never a scheduled run.
- **Never** `systemctl start grid-d1-price-capture.service` (it is refused: `RefuseManualStart=yes`), and **never** `price_capture daily --scheduled` by hand. A hand capture, if ever needed, is `daily` without `--scheduled` (it stores bars and matures nothing).
- `d1run ingestion.d1_forward.universe_run verify-records`: the universe run's chain.
- **A missed or failed decide (writes a run record):** after D, `d1run ingestion.d1_forward.universe_run decide --session <S> --qualified "$(d1run ingestion.d1_forward.qualified_versions versions)"`, with **no `--rerun`**. It replays at C = D, so it is valid whenever it runs; if no earlier decide ended `OK`, its first `OK` run is S's decision log. It refuses (exit 1) if S already has its log.
- **A missed snapshot (writes):** run it under the collector lock, as the timer does, so no collector run is storing 8-Ks while it reads (N4 of the #1722 review). `d1run` puts the interpreter first, so the command is written out with `flock` inside the run, as `grid` (as the warm-up's is, §6). Root cannot take that lock: the lock files in `/tmp` belong to `grid`, and `fs.protected_regular` refuses root's `flock` on them.
  ```bash
  sudo systemd-run --quiet --uid=grid --gid=grid --pipe --wait --collect \
    -p WorkingDirectory=/data/grid_v4/grid_release \
    -p EnvironmentFile=/home/grid/grid_v4/grid_repo/.env -p EnvironmentFile=/etc/grid/d1-forward.env \
    -p Environment=PYTHONPATH=/data/grid_v4/grid_release -p Environment=PYTHONUNBUFFERED=1 -p UMask=0077 \
    /usr/bin/flock -w 600 /tmp/grid-d1-edgar-collector.lock /usr/bin/flock -w 600 /tmp/grid-d1-universe-run.lock \
    /data/grid_v4/grid_venv-314/bin/python -m ingestion.d1_forward.universe_run snapshot --session <S>
  ```
  A wait that runs out (exit 1) runs nothing. Before D, and after the closing poll has ended, it is S's snapshot like the timer's. After D it is stored late: S's events read late input (`EXCLUDED_LATE_INPUT`) either way, but it is on record. Take it before the hand decide.
- **No hand collector run between 19:45 New York time and D** (N4 of the #1722 review). No timer stores an 8-K between the snapshot and D, but a hand poll or reconcile could: its filer would then be missing from S's snapshot, and the event would read (a) instead of late.
- **`--rerun` is never routine.** A rerun records another run with `rerun_of`; it is not the log the selection reads. Use it only on the owner's word, for a reason recorded in #1129.
- **Never** `systemctl start grid-d1-universe-snapshot.service` or `grid-d1-universe-decide.service` (both are refused).

## 8. The open notes that belong to the timer approval

From the #1698 and #1699 reviews and the qualification verdict 7722365001:

| Note | Here |
|---|---|
| #1698 note 5: a tight `AccuracySec`, so the closing poll starts after 19:45 and ends before D | **Addressed.** `AccuracySec=1s` and no `RandomizedDelaySec` on the poll and capture timers. The closing poll is its own unit and waits at most 10 min for the lock. The clock must be NTP-synchronized (verify). |
| #1698 note 5: `raw/` retention | **Addressed as a proposal (§4).** Everything is kept, already gzipped, through the look, with a weekly size check. Archiving later is an owner decision. |
| #1698 note 4: any fetch failure of a collected form, a 10-K included, makes the closing poll `PARTIAL` and the session `FAILED` | **Listed; it needs code, not a unit.** It is conservative: it may delay sealing, and never admits a late 8-K. A permanently unreadable filing clears once it leaves the feed. To watch in the burn-in: `edgar_collector status` per session, and the failing accession in the closing poll's `failure` lines. Narrowing it to filings that can have day 0 = S would be a collector v2 and a new qualification. |
| 7722365001: report the collector's `missed_by_polls` (filings disseminated more than two hours late) in the burn-in | **Listed for the burn-in report.** Each reconcile's `run_end.missed_by_polls`, summed over the burn-in. |
| 7722365001: report the capture's `later_version` counts (rule 8: a preliminary 18:10 bar that Tiingo corrects stays) | **Listed for the burn-in report.** `run_end.later_versions` (each one also a `later_version` line) and `restated_same`, per scheduled run. |
| 7722365001: `--scheduled` is self-declared | **Mitigated, not closed.** Only the capture unit passes it, and it refuses a manual `systemctl start` (`RefuseManualStart=yes`). The root-only env file keeps a casual hand run as `grid` from writing: an accident guard, not a boundary (§2: `/proc/<pid>/environ`). Root could still pass `--scheduled`; the runbook never does (§7). `LoadCredential=` is a possible v2. |
| #1699 note 1 and 7722365001: the Tiingo rate and the stagger against `Tiingo_Prices` | **Owner decision: move `Tiingo_Prices`** (the #1709 review, 2026-12-15; the change is #1711). Each capture runs at up to 5 requests a second for about 40–60 min. `Tiingo_Prices` uses the same key at up to 4 requests a second at 23:30 UTC: 18:30 EST, inside the 18:10 run, and 19:30 EDT, beside the 19:20 run. #1711 moves it to 20:05 New York, after D, and holds the SmartScheduler `tiingo` backstop 18:00–20:15 New York, so the backstop cannot do that pull inside the window instead. `tiingo_news` (every 6 h, about 1 request a second) is a small residual. The slot moves only when the operator activates grid-scheduler after #1711 merges; until then the overlap stands, so the burn-in counts 429-type `failure` lines per `run_end`. |
| #1699 note 5: response size grows toward the full range for a candidate with a hole Tiingo never fills | **Sized with `raw/` (§4).** The request count is unchanged; the weekly `du` shows it. A warm-up start no earlier than needed (100 sessions, §6) keeps it small. |
| 7722365001: a test of the warm-up origin; the E2 `--also` builder | **Listed, not timer work.** Both are code: a capture test, and the E2 builder for ids that left the company list. Neither blocks the timers. Until the builder exists, scheduled runs pass no `--also`. |
| The backup window (03:30–10:30 UTC, `tests/test_systemd_template_invariants.py`) | **Listed for the approval.** In summer (EDT), the 06:00 and 06:15 ET polls and the 06:15 ET reconcile are 10:00–10:15 UTC, inside the nightly `pg_dump` window. They are short insert-only jobs, like the `grid-market-diary` exception. **Accepted by the owner.** `tests/test_systemd_template_invariants.py` now checks New York calendars at both UTC offsets and lists these two calendar lines as reviewed exceptions, by their exact text. |
| #1722 review follow-up: a missed universe run leaves no failed unit | **Listed, not built.** With `Persistent=false`, a 19:52 or 20:01 trigger missed because the host was down leaves no failed unit and no journal line. A morning check that yesterday's session has a trusted decision log (`qualified_versions audit-run --session <yesterday>`, exit 0) would surface it, and the §7 hand decide repairs it. Until it exists, the burn-in report checks `audit-run` for every session. |
| `deploy-sync: managed` | **Deliberately absent.** A deploy that changes these templates must not reinstall a running D1 unit without the owner. The drift check reports a difference; the operator reinstalls by hand. |

## 9. Not here

- This note installs, enables and starts nothing; items 4, 5 and 6 were installed by the operator on their approvals.
- No env file or run directory is created; item 6 reuses both.
- No run against griddb, and no 2019–2025 D1 price or outcome read.
- No contract, pin, key or record change.
- The venue-history load (`d1-venue-history-v2`, producers §7) is its own approval and qualification; §10 says only what
  it means for the universe run's decisions.

## 10. The universe run (item 6): timing, order and inputs

What the run does is producers §4. It has two steps per session S, and D is 20:00 New York time on S
(`universe_run.deadline`, `analysis.d1_selection.DEADLINE_ET`).

**D stays 20:00 on early closes** (N2 of the #1722 review). `DEADLINE_ET` is fixed; only the 8-K acceptance range uses
the session's actual close (`acceptance_bounds`). On an early close (13:00 New York) the range ends at 13:00, so an 8-K
accepted after 13:00 has its day 0 on the next session. The 19:45 closing poll, the 19:52 snapshot and the 20:01 decide
all stand. The first early close in the window is **2026-12-24** (D at 01:00 UTC on 12-25; 12-25 is a holiday and
skipped, and the next session is 12-28). The next is 2027-11-26.

### The snapshot at 19:52, after the closing poll has ended

`snapshot` fixes S's one `security_master` snapshot from the CIKs on the 8-Ks stored for S. It must therefore start
after the 19:45 closing poll has **ended**, not merely started, and it must be stored before D: a snapshot stored after
D is `NOT_VISIBLE` at C = D.

- **19:52.** Seven minutes after the closing poll starts. Measured on the server: the closing poll took 7 s on
  2026-12-15 (00:45:00 to 00:45:07 UTC), and the regular polls of 2026-12-16 took 9 to 33 s. That leaves about 8
  minutes for the read and the store before D.
- **The order is guaranteed by `After=grid-d1-edgar-closing-poll.service`, not by the clock.** A oneshot stays
  "activating" until its process exits, including while it waits for the collector lock. When the snapshot's timer
  fires while the closing poll's start job is still running, systemd holds the snapshot's start job until that job
  has finished, whatever its result. This was checked on a systemd user instance: a oneshot that slept 6 s and exited
  2, and a second unit with `After=` on it enqueued 1 s later, which started 25 ms after the first ended. `After=`
  orders only. There is no `Requires=`, so a failed closing poll does not cancel the snapshot.
- **The collector lock too** (`flock -w 600`). `After=` covers the closing-poll unit; the lock also covers a hand
  reconcile or any other collector run that writes while the snapshot reads. A wait that runs out fails the unit
  (exit 1), visibly.

| At 19:52 | What happens to S |
|---|---|
| The closing poll ended `OK` | The snapshot starts at 19:52 and ends well before D (`run_end.before_deadline: true`). |
| The closing poll is still running, or still waiting for the collector lock | The snapshot waits and starts when the poll ends. If that is before D, nothing changes. If the poll runs past D (it may start as late as 19:55 and run 30 min), the snapshot is stored after D. It reads `NOT_VISIBLE` at C = D, and **every event of S is excluded as late input** (`EXCLUDED_LATE_INPUT`). decide waits for it too (below). |
| The closing poll failed (`PARTIAL` or `FAILED`) | The snapshot still runs, on the 8-Ks stored. S's scheduled collector run is not `OK` (ruling (c)), so rule 3 never seals a window-open receipt at S. An 8-K the failed poll did not store is stored later, has no identity rows in the snapshot, and is late. |
| The closing poll did not run (its timer stopped) | Nothing to wait for. The snapshot reads the 8-Ks stored by the regular polls; S is not `OK`. |
| S's snapshot is already stored (a hand run) | The run writes nothing new (`source: stored`): a session's snapshot is taken once. |

If the snapshot failed or was skipped, decide still runs at 20:01, and every event of S is gated as missing input.
A hand snapshot before D repairs that (§7); after D it is late.

### decide at 20:01

- **Why 20:01.** decide refuses to start before D **by the database clock** (`ST.db_now`), because a receipt still to
  come could carry a `visible_by` at or before D. The timer reads the host clock with `AccuracySec=1s`. One minute
  absorbs any skew between the two clocks, which are both NTP-synchronized (verify). If the database clock were more
  than a minute behind, decide would refuse (exit 1), the unit would read failed, and a hand decide would follow
  (§7).
- **A late decide is still valid.** decide replays every input at C = D, whenever it runs. A later start changes only
  one thing: 8-Ks stored after D and before the run are counted as late events in the run, instead of by the look
  from the stores (ruling (a)). Nothing is gained by waiting, so the timer runs as soon after D as is safe, and the
  rest of the evening is left for a hand run if this one fails.
- **After the closing poll, the snapshot and the capture.** `After=` holds decide while any of them is still running.
  The capture matters because its 19:20 run can last until 21:10. A bar it stores after D reads late at C = D, but a
  decide that ran before it was stored would read it missing. Waiting makes the kind right, and changes no class.
  `After=` on a unit that is not installed is ignored.
- **One lock for both steps** (`/tmp/grid-d1-universe-run.lock`). The run's own lock (`<run dir>/universe_run/.lock`)
  would fail a second run with `Busy`; the flock makes it wait instead.
- **`--qualified`** is the record's producer versions, printed by `qualified_versions versions` in the same shell,
  after gate 2 has checked the same tree. A version a reviewer adds to the record later is read from the next session
  on, with no unit change.
- **Never `--rerun`** (note 4 of #1700). S's decision log is its first decide that ends `OK`. The timer runs once per
  session. If S already has its log (a hand decide before 20:01, say), decide refuses with exit 1 and the unit reads
  failed: visible, and nothing written.

### Units

- **Sessions only, and the record first.** Both services carry the capture's `ExecCondition` with their own version:
  the record check first (changed record code, or a record without `d1-universe-run-v2`, exits 255 and **fails** the
  run), then `RegularCalendar` for today in New York (not a session: a clean skip, exit 1). `universe_run` would refuse
  a non-session by itself, but as a failure; the condition makes a holiday a skip.
- **The gates, the lock, `UMask=0077` and the journal** are as for every D1 unit (§3, §4). The session is today in New
  York: `TZ=America/New_York date -I`, in the same shell.
- **`Persistent=false`, for both.** A catch-up at boot after midnight would name the next day. For the snapshot that
  is the next session, taken before its closing poll: its one snapshot fixed early. For decide it would refuse (before
  the next D). A catch-up between 20:01 and midnight would be harmless, but `Persistent=` cannot be limited to that, so
  a missed run is a hand run (§7).
- **`RefuseManualStart=yes`, for both.** A hand `systemctl start` of the snapshot before the closing poll ends would
  fix S's one snapshot early, and a hand decide would become S's decision log. Hand runs go through `d1run`, with an
  explicit `--session` (§7).
- **Timeouts.** Snapshot 30 min: up to 10 min for each lock, and a short run. Decide 90 min: up to 30 min for the
  universe lock, and the replay. Time spent waiting under `After=` is not counted.
- **The backup window.** 19:52 and 20:01 New York are 23:52 and 00:01 UTC in summer, 00:52 and 01:01 UTC in winter:
  outside the 03:30–10:30 UTC `pg_dump` window. `tests/test_systemd_template_invariants.py` checks both at both
  offsets. No exemption is added.

### What the run reads, and what a gap does to S

| Input | Stored by | If it is missing or late |
|---|---|---|
| S's day-0 8-Ks | the collector | A collector run that failed: S is not `OK` (ruling (c)). An 8-K stored after D and before decide is a late event in the run. One stored after decide is counted late by the look, from the stores. |
| `security_master\|S` | this unit's snapshot | Missing: every event of S is missing input. Late: every event is late input. A filer whose CIK is not in `security_master` at 19:52: (a) `NO_SECURITY_MASTER` (note 5). |
| The company list | the capture | The latest list on or before S that existed at D, up to 10 sessions back. A capture that did not run on S leaves the previous session's list in force. No list in 10 sessions: every event is missing input. |
| Window and day-0 bars | the capture | A capture that did not run on S: S's bars are missing (late, if stored after D before decide), and each decision line's `price_states` counts them. Events with a missing bar are excluded by that kind; none is read. |
| The filers' venue filings | the collector, and the venue-history load | See below. |

### The venue history, and whether the timer should wait for it

- **Today.** The store holds venue filings only from the collector's start, 2026-12-15. `d1-venue-history-v2` is
  qualified and in the record (#1706), so decide's `--qualified` already names it, but the load has not run: running
  it is its own owner approval (producers §7).
- **What decisions made before the load say.** A filer whose listing evidence is older than 2026-12-15 has no stored
  registration. Unless an 8-K or 10-K cover since then shows the listing, the venue rule's state is unknown, and the
  event is input-excluded (a) for the venue. Those sessions' counts overstate (a).
- **It cannot be repaired later.** Filings loaded after D carry a `visible_by` after D, so they are `NOT_VISIBLE` at
  C = D for every session whose D is before the load. A rerun replays at the same C = D and gives the same answer.
  The first session that reads the loaded history is the first whose D is after the load's receipts.
- **Recommendation: do not make the timer wait for the load.** The units do not depend on the load, and the load does
  not change the units: the record already names the load's version, so decide reads its rows from the first session
  after the load, with no unit change. Running now gives the burn-in its
  shakedown of the timing, the order, the snapshot and decide's counts, and the late counts. Waiting would repair
  nothing, since a session before the load reads the same whenever it is decided.
- **The burn-in, in rule 2's terms** (contract §10.9 rule 2; N3 of the #1722 review):
  - **B₀ does not move.** Rule 2 fixes it: the first session on which all three qualified producers run (collector,
    capture, universe run), recorded by a sealed receipt. The owner ruled that the agent records that start
    automatically and then tells him. The venue load does not change B₀, and no recommendation here does.
  - **The venue load works through the final span.** A final span is 61 consecutive burn-in sessions ending at the
    session tested, and the window opens only if its input exclusions are at most 10 %. Sessions whose D is before the
    load overstate (a), so a span that holds them cannot meet the limit and the burn-in continues. The load is the
    recorded fix: a new final span is counted from it, and the first session whose D is after the load's receipts may
    begin a span but not continue one.
  - **Reporting.** The pre-load sessions stay in the burn-in and its counts. They may be reported separately, as the
    stretch before the fix. Each decide's `run_end` counts by family, class and kind show which sessions those are.

## 11. The morning check (not a producer; the follow-up of the #1722 review)

`ingestion/d1_forward/morning_check.py`, run by `grid-d1-morning-check` at **07:00 New York time, Monday to Friday**.
It checks the previous weekday S (Friday, on a Monday). If S is not a regular session it says so and exits 0. Otherwise:

| # | Check | Red when |
|---|---|---|
| 1 | `edgar_collector status --session S` (ruling (c)) | not `OK` (`FAILED` or `NOT_RUN`, with the reason) |
| 2 | a scheduled `daily` capture of S | none ended `OK` or `PARTIAL`. The counts are logged (`session_bar_missing`, `failed`, `stored_new`, ...) |
| 3 | the universe run: S's `snapshot` and `decide` | no `OK` snapshot with `before_deadline: true`, or no `OK` decide with `decision_log: true` |
| 4 | `qualified_versions audit-run --session S` | not trusted (`dirty` not `false`, other code, or no decision log). `tally`'s counts are logged |
| 5 | `verify-records`, every producer | any broken chain |
| 6 | `systemctl list-units 'grid-d1-*' --state=failed` | any failed unit, the check's own excepted |
| 7 | the reconcile of S's calendar day, and of every day before it | none of S ended `OK` or `PARTIAL`, or an earlier day has no `OK` one (§1). The text names each such day and whether the unit tries it again or it needs a hand run. S's `missed_by_polls` is logged, and `failed` for a `PARTIAL` |
| 8 | the size of each producer's `raw/` (as `du` counts it) | never: logged for the §4 size check |

**EDGAR closed on a trading day.** Federal offices can be closed by executive order while the market trades, as on
2026-12-24. The SEC then publishes no daily form index, so the reconcile ends `FAILED` and its unit reads failed.
Checks 6 and 7 do not go red for that when all of this holds:
- the SEC announced the closure: the day is in the list both read (`reconcile_owed.EDGAR_CLOSED`), with the announcement's URL;
- the reconcile's only failure is that day's own index URL, refused with HTTP 403 or 404;
- no reconcile of that day started after it, and each one of another day that did (the catch-up) ended `OK`;
- the session's collector status is `OK`;
- nothing recorded is dated on that day: no feed entry or high-water mark a poll recorded, and no fetched filing's
  acceptance;
- for check 6, the unit's last invocation exited 2 and printed that same run's id first in its journal, with only `OK` runs after
  it. A catch-up that failed, even without printing, makes the unit exit 3.

The line says `nothing to reconcile: EDGAR closed, as the SEC announced`. Anything less stays red, a closure nobody
entered included. Add a trading day to the list in a reviewed change, after reading the SEC's announcement. EDGAR is
also closed on Columbus Day and Veterans Day, when the market trades: the next are 2027-10-11 and 2027-11-11, to enter
once the SEC's 2027 calendar lists them. The reconcile unit still reads failed until its next good run.

**It is not a producer, and it reads only.** Every check reads the producers' run records under the run directory,
through the functions their own CLIs call. It reads no database, takes no producer lock and writes no producer record,
so it needs no writer password: the unit does not read `/etc/grid/d1-forward.env`, only the run directory's path
(`GRID_D1_RUN_DIR`). It has no qualification gates, because it decides nothing. A check that raises is read once more,
then fails closed: red, with the error. The check itself crashing, outside those per-check guards (a bad argument, an import,
an unset run directory, the log write), is red too: item `check`, texted the same way, exit 1 (2 for bad arguments).
Check 6 excepts the check's own unit, so a crash that did not text would never be reported.

**Its one write** is one JSON line per run to `/data/grid_v4/d1-forward/checks/morning-check.jsonl`: the session, the
status (`green`, `red` or `not_a_session`), every item with its data, the `raw/` sizes and whether the alert was sent.
`checks/` holds no `runs-*.jsonl`, so no producer, `verify-records` or audit reads it.

**Alerting.** On red it texts the summary through the host's existing phone helper, `/home/grid/bin/push-anik`
(`--priority high`; the topic stays in that helper's own file, never in the repository), and exits 1, so the unit reads
failed until the next green morning. Green days are quiet (`--notify-green` sends them too). An alert that cannot be
sent is logged in the line and printed to the journal; the exit is still 1.

**Order and catch-up.** `After=` the reconcile and the decide: if either is still running at 07:00, or at boot, the
check waits for it to end. `Persistent=true`: a check missed while the host was down runs at boot. It reads only, so a
late run changes nothing but when the red arrives. 07:00 New York time is 11:00 or 12:00 UTC, outside the backup window.

**Cost.** Measured read-only on the server on 2026-12-16 (S = 2026-12-15): about 45 s and a 1.4 GB memory peak, nearly
all of it `verify-records` over the capture warm-up's 551 MB record (the producers' own `verify_chain` reads a file
whole). The `run_end` reads are streamed (about 1 s for the capture). `TimeoutStartSec=30min`. That same read found
S = 2026-12-15 red as expected for the first day: the collector's first poll (15:30 New York time, its first run ever)
read the feed with a gap, and no capture or universe run existed yet.

**Install** (after the owner's approval; it reuses the run directory and creates nothing else):
```bash
cd /data/grid_v4/grid_release/deploy/systemd
sudo install -m 0644 grid-d1-morning-check.service.template /etc/systemd/system/grid-d1-morning-check.service
sudo install -m 0644 grid-d1-morning-check.timer.template   /etc/systemd/system/grid-d1-morning-check.timer
sudo systemctl daemon-reload
sudo systemd-analyze verify /etc/systemd/system/grid-d1-morning-check.service /etc/systemd/system/grid-d1-morning-check.timer
sudo systemctl enable --now grid-d1-morning-check.timer
```

**Verify.**
- `systemctl list-timers grid-d1-morning-check.timer` shows the next 07:00 New York elapse.
- A hand run reads only and sends nothing: `d1run ingestion.d1_forward.morning_check --no-alert` (or `--session <S>`
  for another day). It prints the summary and appends one line, as the timer does. This one may start by hand.
- After the first scheduled run: `journalctl -u grid-d1-morning-check -n 20` shows the summary, and
  `sudo -u grid tail -n 1 /data/grid_v4/d1-forward/checks/morning-check.jsonl` shows the day's line.
- To test the alert path once: `d1run ingestion.d1_forward.morning_check --notify-green` (texts the summary, red or
  green).

**Stop** (the log stays): `sudo systemctl disable --now grid-d1-morning-check.timer`.

**Rollback** (stop, then remove the units; `checks/` stays, and nothing a producer reads changes):
```bash
sudo systemctl disable --now grid-d1-morning-check.timer
sudo systemctl stop grid-d1-morning-check.service
sudo rm -f /etc/systemd/system/grid-d1-morning-check.timer /etc/systemd/system/grid-d1-morning-check.service
sudo systemctl daemon-reload
```

## 12. The research-card record and its hub anchor (not a producer; #1131 item 4, note 3 on #1747)

`grid-d1-research-cards`, at **20:15 New York time, Monday to Friday**, `After=grid-d1-universe-decide.service`. It
runs `scripts/d1_card_record_run.sh`, which has three steps:

0. **The headers** (#1130). `python -m analysis.d1_edgar_headers --from <14 days ago> --to <tomorrow>` reads clock 1
   (the period of report) and the 8-K/A link from the headers the collector already keeps, and records each verified
   header once in `<run dir>/edgar_headers/`, so the cards of step 1 carry them. It reads only bytes that hash to the
   row's `body_sha256`. With `--sec` it also fetches from SEC the pages whose kept bytes are missing or wrong. The
   fetcher's rate is per process, so the script passes `--sec` only when no collector poll is due (20:05 to 03:59 New
   York, the 20:15 timer included), and then only under the collector's own lock (`flock -w 1800
   /tmp/grid-d1-edgar-collector.lock`, the lock every collector unit takes). At any other time (a hand start after a
   hand decide, a catch-up run at boot) it reads only the kept bytes and takes no lock; the next 20:15 run fetches
   what is missing. A failure here does not stop step 1: the cards then show clock 1 as unknown.
   **SEC's limit is shared, and nothing caps the total**, so the step keeps well inside it:
   - It fetches at **one request a second** (`--sec-interval`, default 1.0; never faster than the collector's 0.2 s).
   - Once it holds the collector's lock, it reads **no SEC page while a venue history load runs**: any
     `grid-d1-venue-load*` unit active or activating, or the `venue_history` run lock (`<run dir>/venue_history/.lock`)
     held, or either of those cannot be checked. It then reads only the kept bytes, prints
     `{"kind": "edgar_headers_sec", "status": "SKIPPED_VENUE_LOAD_ACTIVE"}`, and exits 0.
   - The command makes the same call from the record: while the `venue_history` record's last run has no `run_end`
     and started less than 72 hours ago (older counts as crashed), or the record cannot be read, it fetches nothing
     and its line carries `"sec": {"status": "SKIPPED_VENUE_LOAD_ACTIVE", "why": ...}`.
   - The arithmetic (SEC's limit is 10 requests a second): the collector (poll, closing poll, reconcile) and the venue
     load each fetch at 5 a second; this step at 1. It never runs beside the collector (their shared lock), and it
     does not start its fetches beside a venue load. The most it can add to D1's SEC rate is a venue load that starts
     while it is already fetching: 5 + 1 = 6 a second. The 10 a second of a venue load during a daytime poll is not
     this step's, and SEC callers outside D1 are not counted here.
1. **The record.** `python -m analysis.d1_research_cards --from <14 days ago> --to <tomorrow> --record` (New York
   dates; `D1_CARD_WINDOW_DAYS` sets the width). It replays the 8-Ks accepted in the window at the database clock,
   with the record's qualified versions, and appends to `<run dir>/research_cards/` only the card versions that
   changed (`analysis/d1_card_record.py`). A wide window costs nothing in the record: an unchanged card writes no line.
   It picks up a session decided late, and any later version or link of an event. Only the command's run line goes to
   the journal; the cards are in the record.
2. **The anchor.** `python -m analysis.d1_card_record --witness` posts each run end that ended `OK` and has no
   delivery note, oldest first, through the `agent-report` wrapper (found on systemd's default `PATH`). A post holds
   the run id, the `run_end` sha256 and the number of cards written: no ticker, card or value. The wrapper exits 0
   even when it only spooled a post, so a post counts only when the wrapper prints its `sent` line for that post's
   slug (`card-record-<run id>`). The host then notes the delivery in `<run dir>/research_cards_witness/`, and never
   posts that run end again. This step runs even when step 1 failed, so a run end still waiting (a hand `--record`
   run's, say) is posted.

**Why 20:15, and why it is in time.** A card of session S must be on record before 09:30 New York time of the next
session, when the outcome window of S's events opens (every registered horizon enters at that open). S's decision
log is written by the 20:01 decide; `After=` holds this unit while decide is still running, so it reads the log as
decide left it. That leaves over 13 hours to the open. An 8-K accepted after S's deadline has its day 0 on the next
session; it is recorded now as an abstention with no day 0, and as decided at the next session's 20:15, still before
its own window opens. The record's own summary says whether each card's first dated version was on record before its
window (`first_dated_version_vs_outcome_window`); a late record is never hidden, only counted `NOT_BEFORE`.

**It writes no row and needs no writer password.** It reads the stores on the service's own database settings, every
transaction `READ ONLY`, so the unit reads only the repository `.env` and sets `GRID_D1_RUN_DIR` itself (as the
morning check does). It does not read `/etc/grid/d1-forward.env`. The header step writes no row either, and takes its
SEC identity from `SEC_USER_AGENT` in that `.env` (or the repository default).

**The gates.** Gates 1 and 2 of §3 (no tracked change; every recorded file has its sha256), in the run's own shell.
There is no gate 3: the card record is not a qualified producer and has no version in the record. A deploy that
changes a recorded file stops it with the producers.

**Its own lock** (`/tmp/grid-d1-research-cards.lock`, `flock -w 1800`): a hand run and the timer never overlap, and it
never holds up a producer. The card record's own run lock (`Busy`) stays behind it.

**Failures are visible.** Exit 1 for a gate or a lock wait that ran out, 2 when the record failed (whatever else
did), 5 when the anchor failed and the record did not, 6 when only the headers failed (an SEC 403, or the collector's
lock not free within 30 minutes). A failed unit turns the next morning check red (check 6, any failed
`grid-d1-*` unit), and check 5 verifies both run records' chains with the producers'. A failed post stays pending and
is posted by the next run: the hub outage costs a day's delay of the anchor, never the record.

**`Persistent=true`.** A run missed while the host was down runs at boot. Unlike the producers, a late run changes
nothing it should not: the cutoff is the database clock, and the record refuses a cutoff earlier than its last.

**Install** (after the owner's approval; it reuses the run directory and creates nothing else):
```bash
cd /data/grid_v4/grid_release/deploy/systemd
sudo install -m 0644 grid-d1-research-cards.service.template /etc/systemd/system/grid-d1-research-cards.service
sudo install -m 0644 grid-d1-research-cards.timer.template   /etc/systemd/system/grid-d1-research-cards.timer
sudo systemctl daemon-reload
sudo systemd-analyze verify /etc/systemd/system/grid-d1-research-cards.service /etc/systemd/system/grid-d1-research-cards.timer
sudo systemctl enable --now grid-d1-research-cards.timer
```

**Verify.**
- `systemctl list-timers grid-d1-research-cards.timer` shows the next 20:15 New York elapse.
- **The first run, by hand** (it records, and posts every run end still pending, the first live run's included):
  `sudo systemctl start grid-d1-research-cards.service`, then `journalctl -u grid-d1-research-cards -n 5`. The run
  line's `recorded` names the run id and its counts; the anchor line's `witness.delivered` lists the run ids posted and
  `witness.failed` none.
- **The service user can post.** If `witness.failed` is not empty, the wrapper did not print its `sent` line as
  `grid`: check that the wrapper's hub token is readable by `grid`. The record itself is unaffected, and the next run
  posts the run ends again.
- `d1run analysis.d1_card_record` prints the record's counts and `witness.pending` (0 after a good run).
- **The anchors hold.** Clone the private vault where `grid` can read it, then
  `d1run analysis.d1_card_record --check-vault <clone>`. `anchors.intact` is `true` when every run end is anchored
  with its own hash. `MISMATCH` is a run end rewritten after it was anchored; `UNKNOWN_RUN` is an anchored run that
  the record no longer has. Both are red: stop, and keep the files as they are.
- **The anchors' times.** The same line gives `anchors.unproven_cards`: cards the record says were written before
  their outcome window opened, but whose run's hash did not reach the hub (its post's `created_at`) before then. Their
  runs are listed in `anchors.anchored_late` (anchored, but too late) or `anchors.not_anchored`. This does not make
  the command fail: a hub outage or a late hand start makes it too. A report that says cards were "recorded before
  outcomes" counts only the proven ones and shows the rest beside them. `created_at` is the hub's clock; the vault
  commit that holds the post (`git log --format=%cI -- <post>` in the clone) is a second, independent time when the
  two disagree. It is the owner's call who runs this check and how often. A non-zero count on a run posted on time is
  a reason to look at that run before using its cards.
- **The headers.** `journalctl -u grid-d1-research-cards -n 5` shows the header run's line first: `run.counts` by how
  each header's bytes were found (`DISK_MATCHES_BODY_SHA256`, `SEC_REFETCH_MATCHES_BODY_SHA256`, or why not) and
  `written`. `d1run analysis.d1_edgar_headers --from <day> --to <day after>` (no `--sec`) reads the same.

**After a hand decide** (§7), start the unit by hand at once (`sudo systemctl start grid-d1-research-cards.service`),
so the session's cards are on record before the next open, not at the next 20:15. A hand start is allowed: it writes
only what changed.

**Stop** (the record and the notes stay): `sudo systemctl disable --now grid-d1-research-cards.timer`.

**Rollback** (stop, then remove the units; `research_cards/` and `research_cards_witness/` stay, and nothing a producer
reads changes):
```bash
sudo systemctl disable --now grid-d1-research-cards.timer
sudo systemctl stop grid-d1-research-cards.service
sudo rm -f /etc/systemd/system/grid-d1-research-cards.timer /etc/systemd/system/grid-d1-research-cards.service
sudo systemctl daemon-reload
```
