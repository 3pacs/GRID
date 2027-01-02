# Daily layout (daily-layout/1)

One private markdown file, written before the open on every weekday, that tells the owner's morning routine what GRID
holds for the trading day. Code: `analysis/daily_layout.py` (the sections and the rendering), `scripts/daily_layout.py`
(the command), `deploy/systemd/grid-daily-layout.{service,timer}.template` (weekdays 05:30 America/Los_Angeles, not
installed). Tests: `tests/test_daily_layout.py`, `tests/test_daily_layout_guard.py`.

## Why it exists

The owner's cloud routine ("Morning Brief", 06:00 PT) can read only the git checkouts of `3pacs/GRID` and
`3pacs/obsidian-vault`: not grid-svr, not the API. On 2026-12-01 its GRID section read "no fresh predictions, no regime
read, no key levels" because nothing GRID computed was published where it could read. The vault is the delivery
channel: the command hands the file to the fleet reporter, `agent-report grid-svr grid-daily-layout <file>`, which
lands it in `00-Agent-Reports/<day>/` (the routine reads any file there whose name contains grid, oracle, gex, predict
or scoreboard; `grid-daily-layout` matches with no routine change).

It extends what exists and adds no new source of truth: the desk brief's clock, `Section` and market-state adapter
(`analysis/desk_brief*.py`, `docs/reference/DESK_BRIEF.md`), the Oracle forward-pass health
(`oracle/forward_health.py`), the scoreboard and calibration (`oracle/scoreboard.py`, `oracle/calibration.py`), the
Schwab read rules (`store/options_provenance.py`), the dealer-gamma engine behind
`/api/v1/derivatives/gex/{ticker}` (`physics/dealer_gamma.py`), the report reader's open asks
(`intelligence/report_reader.py`) and the freshness tables.

## Sections

| # | Section | Source (read when) | Fails closed as |
|---|---|---|---|
| 1 | Oracle forecasts and abstentions | `oracle_predictions` created in the 36 h before the as-of, expiry on or after the session; `oracle.forward_health` for the last session's pass | `empty`: "NO ORACLE FORECAST applies", the newest forecast and row of any age; every-row-abstained reads "ALL ABSTAINED". One line per ticker, expiry and forecast day; see "Net calls". The single-company cohort (`oracle_breadth_v1`, `oracle/breadth.py`) gets one line of its own and counts in none of these figures |
| 2 | Track record | `build_oracle_scoreboard` (public cohort), the last 30 d of scored rows, `always_up_baseline` on the same rows, the schwab-private cohort's newest scoring date (one labelled line), `realized_alpha_daily`; the single-company cohort is in none of these | `empty` with no scored rows; `stale` when nothing was scored for 7 d; alpha with n 0 says no alpha is stated |
| 3 | Yesterday's calls against the close | `oracle_predictions` made on the previous session's New York day or scored since its close, without the single-company cohort | `empty`: "No forecast was made on <day>" |
| 4 | Market state | the desk brief's `market_state` adapter, `market_state_daily` by `computed_at <= as-of`, revisions respected | the adapter's own `empty`/`unknown` and problems |
| 5 | Regime label | `regime_history`, the version written at or before the as-of | `stale` when older than the previous session; `empty` |
| 6 | GEX / gamma levels | the latest completed capture the GEX route serves (SPY, QQQ), and the stored `dealer_gex_daily` row by `available_at <= as-of` | `stale` below the previous session; "no live GEX levels (reason)"; a capture completed after the as-of is left out |
| 7 | System health | `pull_log` (failed or 48 h silent pullers), `data_freshness_audit`, `decision_journal` and `paper_trades` (counts and clocks only), systemd (core units, failed units), the release checkout HEAD (commit time, not deploy time), `.server-logs/errors.jsonl` 24 h | each probe names itself when it could not be read |
| 8 | Awaiting the owner | `report_reader.open_asks`, filtered to asks that name trading, the Oracle, GEX, the regime, Schwab, pullers, paper trading or a release | `empty` says it is a read of the report table, not that nothing needs a decision |

Every section prints its source and its newest clock with age. The top of the file ("Read this first") gives the
headline and a "Data gaps (fail closed)" list: every section that is not `ok`, with the newest data's timestamp.

## Net calls (section 1)

The Oracle stores one row per model, side and day, so one idea can be stored many times and on both sides. The section
prints one line per ticker, expiry and forecast day (the New York day the row was made). `net_calls` counts:

- each model once, on its newest row of that day (a model with both sides at one instant has no vote, and neither has one
  whose newest row is an abstention for that ticker and expiry; the line says how many abstained after a call);
- calls equal in side, entry, target and confidence once, whichever model names they carry;
- CALL and BULLISH as up, PUT and BEARISH as down (`evaluation.realized_outcomes.graded_side`); anything else has no vote.

A net side needs more than two thirds of the votes; anything closer reads "no net call". Beside it are the number up and
down and the range of each side's stated confidences and targets. Confidences are not averaged: each is a model's claim about its
own target, not a probability that the price rises. Models share inputs, so the votes are not independent evidence. It
is display only: no stored row changes, and section 3 still lists each call. If the window hits the row limit, the lines of the
oldest day read are marked incomplete.

## Always-up baseline (section 2)

`oracle.scoreboard.always_up_baseline` grades an up call on each row the hit rate beside it counts: a hit when the price rose
by at least half the row's expected move (1% when none is stated), a partial when it rose by less, a miss when it was flat or
fell. That is the live grading rule, so on a row that said up it is the stored verdict. A row whose direction has no graded
side, or with no recorded return, is left out of both sides and counted. The all-time line reads the scoreboard's rows, rescores
included; the 30-day line reads stored verdicts, as the figure above it does. It is a base rate for how the market moved over
those rows, not a test of skill.

## Rules

- **Fail closed.** No section fills a gap: no previous-day substitute, no default level, no neutral regime. A source that
  cannot be read shows nothing and says it could not be read.
- **Point in time.** Each read is capped on its own store's clock at the as-of (`created_at`, `computed_at`,
  `available_at`, `started_at`, `scored_at`). The scoreboard aggregate, the GEX engine, systemd, the release checkout and the
  error log are live reads: a layout given a past `--as-of` by hand says so, and only with `--dry-run`.
- **Schwab-private** (owner decision 2026-11-23). The vault is the owner's private repository, so the owner's view is
  used: Oracle predictions tagged `flow_context.private_use = "schwab"`, and a GEX chain that only the owner's read can see
  (the public read returns another capture or none), are shown and labelled `schwab-private`. The track record is the
  public cohort's, as the scoreboard states it for every viewer; the private cohort's newest scoring date is one labelled line
  beside it and moves no public figure, status or data gap. The layout has only this owner view: it goes to a 0600 file, the
  private vault and `agent_reports`, whose readers are admin only. `tests/test_daily_layout_guard.py` fails if any
  served module (API, MCP, contributor surfaces) imports the layout.
- **Read only.** The command refuses unless `SHOW default_transaction_read_only` is `on` on its connection (it opens the
  connection with that option), every statement is a SELECT, and nothing writes `decision_journal`.
- **Not advice, no PHI.** The file copies stored records and states no trade. It reads no OCMRI source.

## Run

```bash
cd <release checkout>      # umask 022: the pinned calendars refuse group-writable files
/data/grid_v4/grid_venv-314/bin/python -B -m scripts.daily_layout run --dry-run             # print, write nothing
/data/grid_v4/grid_venv-314/bin/python -B -m scripts.daily_layout run --report              # file + agent-report
/data/grid_v4/grid_venv-314/bin/python -B -m scripts.daily_layout run --dry-run --as-of 2026-12-02T13:30:00+00:00
```

`--out` (`DAILY_LAYOUT_DIR`, default `/data/grid_v4/daily-layout`) holds `<session>-grid-daily-layout.{md,json}`, 0700/0600.
A second run for the same session writes nothing without `--force`. `agent-report` is fail-soft: it exits 0 even when it
spools because the hub is down. The command prints the receipt; check it, and `agent-report --flush` resends.

## The older briefing jobs (decision, 2026-12-02)

- `scripts/grid_cron.sh briefing daily` (crontab `0 6 * * 1-5`, host time is UTC, so 22:00 PT the evening before) is not
  dead: it generated and persisted a 95,686-character briefing on 2026-12-02 (claim guard withheld its narrative) and
  writes `outputs/market_briefings/`, a symlink outside git. It reaches no reader the owner uses. Keep it as the narrative
  store; do not repair its delivery: this layout replaces it for the morning brief.
- `output/briefings/` and `/data/grid_v4/briefings/` (mp3 and json from `intelligence/audio_briefing.py`) have had one manual file since
  2026-04-17 (2026-10-05). The crontab has only the header comment of the audio job. Retire that path once the Kokoro render
  on gridz4 is confirmed as the audio source; it is the owner's call.

## Not yet

- The timer is not installed. The layout's lines are for reading and speaking; no field is machine-contracted yet beyond the
  JSON twin (`<session>-grid-daily-layout.json`).
- Realized alpha prints only what `realized_alpha_daily` stores: on 2026-12-02 its paper-trade windows had no trades.
- The release checkout line is the newest commit's time, not a deploy receipt (GRID has no deploy-time record to read).
