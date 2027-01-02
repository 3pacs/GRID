# Market-state record (market-state/8)

One machine-readable row per session in `market_state_daily`: every state variable reported against its own trailing
baseline, so each reads as "this far above or below its normal". Code: `intelligence/regime/market_state.py`
(record), `intelligence/regime/baseline.py` (rule trailing-robust/1), `scripts/run_market_state.py` (writer),
`config/econ_release_dates.json` (scheduled events, built by `scripts/build_econ_release_dates.py`).

## Baseline rule (trailing-robust/1)

| Part | Rule |
|---|---|
| Window | the variable's own previous observations, strictly before the one read |
| Window length | daily fast 252 obs (min 120), daily slow 1,260 (min 500), weekly 260 (min 104), monthly 60 (min 36) |
| Robust z | (value − median) / (1.4826 × MAD), capped ±5; IQR/1.349 when MAD is 0; none when both are 0 |
| Percentile | mid-rank in the window, 0..1 |
| Label | normal \|z\|<1 · above/below 1–2 · high/low ≥2 (from the percentile when there is no z) |
| Too little history | `unavailable` with the reason, never a guess |

## Freshness (max-age/1)

market-state/2 adds one rule to market-state/1. An input whose newest observation is older than its maximum age reads
`stale`, not `ok` (#1303). The reading (value, z, label) is kept so a reader can see what was stale, and `freshness`
gives the age, unit, limit and basis. `stale` outranks both `ok` and `no_baseline`, and `coverage.stale` counts it.
`gamma_state` is `stale` when its row is not from the record's own session. Code: `MAX_AGE` in
`intelligence/regime/market_state.py`.

| Inputs | Max age | Why |
|---|---|---|
| VIX, VIX/VIX3M, HY, IG, curve, fed funds, real fed funds, DIX, short volume, variance risk premium, stock-bond correlation | 2 sessions | posted the next business day: 1 session old, 2 when a federal holiday falls on a trading day |
| SPY trend, the three news readings | 1 session | read for the session itself; one missed session allowed |
| dealer gamma, spot vs flip, `gamma_state` | 0 sessions | positioning changes every session with open interest and expiries |
| weekly and monthly inputs | period + declared lag − 1 days | claims 12, net liquidity 9, labor 72, CPI and industrial production 80, sentiment 90 |

Sessions are NYSE sessions after the observation, up to and including `as_of`. They are counted on the hash-pinned
XNYS manifests in `docs/reference/calendar-manifests` (the prescreen parts, then `factory_session_calendar.PINS`:
2018-04-02 to 2027-12-31), never on the rule-based scheduler helpers in `ingestion/market_calendar.py`. Until
2026-11-24 those helpers closed Juneteenth in 2018–2021, before it existed, and kept 2018-12-05 and 2025-01-09 open.
They now agree with the manifests (`tests/test_market_calendar_history.py`), but the record still counts on the
pinned files. Each record names the calendar it used in `freshness_calendar`.
- A record for a day after 2027-12-31 is refused until the manifests are extended.
- An observation from before 2018-04-02 gets a lower-bound age (`age_is_lower_bound`).
- The 0-session limit is a same-date rule: dealer gamma is fresh only when its row's date is the record's own date.

The weekly and monthly limits come from
`LAGS`: the next observation is public one period plus its declared lag after the current one, so anything older means
it is overdue or was never published. Documented shutdown releases therefore read `stale`, which is what they are.

The limits were measured on every stored record from 2019-01-02 to 2026-11-19, and no normal reading exceeds them.
Counting on the pinned calendar instead of the scheduler helpers changes the status of none of those stored readings.
Dry runs of the new rule against griddb (2026-11-21, read-only) flag only real gaps:
- 2022-03-28: the news readings, 23 sessions old.
- 2025-12-19: CPI, 109 days old (shutdown).
- 2026-04-08: SPY, 5 sessions old.
- 2026-08-05: claims, 18 days old.
- 2026-10-19: dealer gamma, 4 sessions old.
- 2026-11-20: dealer gamma (the Cboe 403 day) and FINRA short volume, 3 sessions old.

Rows written before market-state/2 carry `rule = market-state/1` and no `freshness`; in them, `ok` never meant fresh.

## Provisional record at the close (#1312, display only)

The decision record for session D is written the evening after D (`grid-market-state.timer`, 23:15Z on D+1), under
#1191's previous-session rule. Anything that decides keeps reading that record. The post-close desk brief (22:20
America/New_York on D) runs before it exists, so a second record, computed at D's close, fills that gap. It is for
display only (owner's decision, bring-up plan rev 100).

- **Table**: `market_state_provisional` (as_of_date PK, rule, record JSONB, computed_at TIMESTAMPTZ, `provisional
  BOOLEAN NOT NULL DEFAULT TRUE CHECK (provisional)`). It comes from the alembic migration
  `migrations/versions/market_state_prov_20261122.py`, with the GRANT footer, and `schema.sql` declares the same
  statement. Production never creates it at runtime: the module's ensure runs on SQLite (tests) only, and on
  Postgres the store refuses to write while the table is missing. `store_market_state` refuses a provisional
  record, so one never lands in `market_state_daily`.
- **Availability cutoff**: the session's close, exactly. The record is `compute_market_state(..., known_by=close)`:
  the same record rule, with every read cut at that instant instead of the end of the UTC day. A rerun hours
  later reads the same inputs, so nothing that reached GRID after the close can appear in it (Codex HOLD on
  #1360). The decision record passes no cutoff and is unchanged. Each read is cut on the clock its store keeps:

  | Read | Cut |
  |---|---|
  | `raw_series` (`read_window_known_at(as_of_ts=)`) | `pull_timestamp` at or before the cutoff, and nothing else. There is no modeled path: a modeled known-at date never admits a row GRID first pulled later. A release override still delays a row until its UTC day has ended. |
  | `fred_vintages` (`load(fetched_by=)`) | `fetched_at` at or before the cutoff. Each version's live interval is rebuilt from the versions known then: it ends the day before the next one, or is open. The stored `realtime_end` is never read, because a later refresh extends it in place. |
  | `dealer_gex_daily` | `created_at` at or before the cutoff; a row without one is not known |
  | desk `desk_state` (market-state/6) | the row's `computed_at` at or before the cutoff; the desk writer's own clock, not proof of visibility (see "Sectors group") |
  | S&P 500 member file (market-state/8) | not cut. The file keeps no history, so breadth under a cutoff uses the members the file lists now; the member closes are `raw_series` rows and are cut as above |
  | resolved `spy_full` | not read. `resolved_series` has no write clock (the resolver stamps `release_date` with the raw pull date), so SPY comes from `YF:SPY:close` by `pull_timestamp`. That is the record's own fallback basis, and `spy_basis` names it. |

  A read with no clock that can prove GRID held a row by the cutoff is not used. A later quarantine
  (`pull_status`) still removes a row; it adds nothing that arrived after the close.
- **Record**: each stored record adds the following:
  - `"provisional": true` and `"decision_use": "display_only"`.
  - A `label`: computed from the inputs GRID held at the close, with nothing that arrived later; the decision
    record is written the next evening.
  - `availability_cutoff`, the writer's clock `computed_at`, and `minutes_after_close`.
  - `source_lineage.availability_cutoff`, which names each read's cut.

  A late run is labelled, not refused. With the cutoff in place it cannot change the inputs, and a fixed limit
  would mark every early-close day late (21:15Z is 195 minutes after an 18:00Z close).
- **Writer**: `scripts/run_market_state.py --provisional`. It targets today's UTC session, and only at or after
  that session's `closes` in the pinned XNYS parts (`factory_session_calendar.PINS`). That close is 21:00Z, 20:00Z
  in summer, or 18:00Z on an early close.
  - Before the close, or on a day outside the pinned parts, it refuses with exit 2.
  - On a day that is not a session (a weekday market holiday such as Thanksgiving, or a weekend) it computes and writes
    nothing, prints `outcome: not_a_session` and exits 0, so the weekday timer does not end failed on a holiday.
  - It never takes `--from/--to`, `--as-of` or `--require-target-dealer`.
  - It never refreshes the FRED vintages, whatever flags are passed. `--no-refresh` is accepted and changes
    nothing, and no flag turns a refresh on (`--refresh` is an argparse usage error).
  - It is insert-only; `--replace` rewrites.
  - Its provenance says `mode: provisional`, `decision_use: display_only`, the cutoff, the minutes after the
    close, `vintage_refresh: never` and the calendar version.
  - Timer: `deploy/systemd/grid-market-state-provisional.*.template`, weekdays 21:15Z, `Persistent=false`, with its
    own lock. Installed on grid-svr 2026-11-22 (first run 2026-11-23), with the Python 3.14 drop-in
    `deploy/python314/dropins/grid-market-state-provisional.service.d-py314.conf`.
- **Reader**: only the post-close desk brief, and only while the session's decision record is not there yet
  (`docs/reference/DESK_BRIEF.md`). Every line starts with `PROVISIONAL (display only)` and states the cutoff and
  how long after the close the record was computed. A record whose cutoff is not the session's close is not shown.
- **Guard**: `tests/test_market_state_provisional_guard.py`.
  - Only the writer, this module, `analysis/desk_brief_sources.py` and the migration may name the table (docs aside).
  - Inside those files, only reviewed definitions may name it.
  - No reader of `market_state_daily` names it.
  - The provisional path has no refresh and always passes the cutoff.
  - Only the migration creates the table outside SQLite.
  - The decision writer still refuses today and targets the prior session.
  - `tests/test_market_state_provisional_cutoff.py` holds the delayed-input test.

## As-of join and #1191's timing clause

- **Join rule.** A consumer uses a row only once it was written. It joins on `computed_at` at or before the decision
  time, never on the session the row describes. The statement lives once, in
  `intelligence/regime/market_state_reader.py`. Two readers of `market_state_daily` outside the writer and the spells
  fold bind it: the desk brief (`analysis/desk_brief_sources.market_state`) and the regime classifier
  (`read_decision_record`, #1305; see "Classifier inputs" below).
  `tests/test_market_state_asof_join.py` holds #1191's 2026-11-16 acceptance tests:
  - a same-day decision before the close refuses that session's later row;
  - the next session's decision accepts a row written between the close and its open;
  - a late row stays unusable until it is written, and the brief names the missing record;
  - a revised row is never shown before its revision, and a replay before the revision shows the original.
- **Granularity.** Both records are daily. A decision during a session sees no row for that session, and this table
  gives it no intraday context.
- **Timing clause (owner's ruling, 2026-11-24).** #1191 asks for each session's record to be written after that
  session's close and before the next open. The provisional record meets that clause: the timer writes it at
  21:15Z, with every read cut at the close. The decision record keeps its next-evening schedule (23:15Z on D+1) and
  is not judged against the clause. The ruling changes what counts as evidence, not what decides. The provisional
  record stays display only, and every other part of #1191's done-when still applies to it.

## Classifier inputs (#1305)

The served regime classification (`/regime` and the `regime_analogs` precompute) takes its credit, volatility, trend
and curve inputs from this record: `intelligence/regime/classifier.py`, `classify_regime(sv, market_state=...)`.
It is the first consumer that decides something from `market_state_daily`.

- **Row.** The newest session on or before the state vector's date whose version had been written by the decision
  time (now), read through `read_decision_record`. A row more than 2 NYSE sessions behind that date is not used: its
  `ok` statuses were judged against its own session. Two is what the write schedule gives every day (session D's
  record is written on the evening of the next weekday), counted on the pinned XNYS calendar, so it holds across
  weekends and holidays. One missed nightly run leaves the inputs missing until the writer catches up.
- **Inputs.** `vix`, `vix_term`, `hy_spread`, `ig_spread`, `yield_curve`, `spy_vs_50d`, `spy_vs_200d`. An input is
  used only when its status is `ok` and its value is a finite number. `stale`, `no_baseline`, `unavailable` and
  absent inputs are missing. A missing input is never replaced by the state vector's version of it.
- **Rules.** The z cut-offs sit on this record's own label bands (robust z of 1 and 2); the percentile cuts and
  the score cuts that pick a label are carried over from the old rules. Inversion is the sign of the
  10y−2y spread; steep is a positive spread at least 1 z above its trailing normal. Trend is SPY against both
  averages on the day, and needs both distances. VIX above VIX3M counts toward stress.
- **Payload.** `regime.input_basis` is `market_state_record+state_vector` when at least one record input was used,
  and `state_vector (market-state inputs missing)` when none was. In both cases `regime.market_state` names the row's
  date, `computed_at`, rule and, for each input, its source, status, observation date and whether it was used.
- **Not changed.** Monetary policy, the unemployment and production parts of the cycle, RSI and data credibility
  still read the state vector. `/regime/history` classifies stored state vectors alone
  (`input_basis: state_vector`), about every fifth day.
- **Tests.** `tests/test_regime_classifier_market_state.py`, with a fixture from the stored 2026-11-19 inputs.

## Composite and transitions (#1306)

- **Composite.** `regime.composite_label` is the four regime axes: risk appetite, monetary policy, economic cycle
  and stress. Data credibility measures the pipeline, not the market, so it is reported beside the composite in
  `regime.data_credibility` and is no longer part of the label. `regime.axes` still lists all five for display.
- **Transition state.** `classify_regime(sv, market_state, read_rsi=False)`: the served rules without `spy_rsi`.
  Every historical session and the current one are labelled this way, so the counts are on one basis. The served
  composite still reads `spy_rsi`; `transitions.state_matches_composite` says when the two differ. On the 420
  sessions since 2019 that have their own stored vector, reading `spy_rsi` changes the label on 55 (read-only
  measurement, 2026-12-13).
- **Daily history.** One label per NYSE session from 2019-01-02 (`daily_state_history`): the session's own record,
  read through `read_decision_history` as it stood at the reader's clock, and the newest stored state vector on or
  before the session, at most 7 calendar days old. From a carried vector the label takes only the policy and cycle
  inputs. A session with no usable record or no vector within 7 days is left out and counted in
  `transitions.history.dropped`. Measured 2026-12-13: 1,899 labelled sessions, 95 left out for want of a vector,
  38 distinct states.
- **Step.** One NYSE session (`TRANSITION_STEP_SESSIONS`), counted on session ordinals of the pinned XNYS calendar
  by `intelligence/hmm_regime_transitions.count_step_transitions`. A weekend or holiday is one step. A missing
  session is never bridged: the pair on each side of it is not counted (`history.pairs_skipped`).
- **Counts.** `transitions.next` lists each following state with its count and probability; `from_count` is the
  number behind them. Below 30 (`MIN_FROM_COUNT`) the status is `insufficient_history`, the probabilities are
  withheld and only `next_counts` is shown. `regime.transition_probabilities` is filled only when the status is
  `ok`. On 2026-12-13, 20 states had 30 or more counts, covering 1,669 of the 1,899 sessions.
- **What the history is.** Every record before 2026-11-13 was written in 2026 as a backfill, and
  `regime_state_vectors` keeps one row per date with no archive. The block therefore answers "what do we know now"
  (`read_mode: now`): it describes what followed a state in today's reconstruction of those sessions. It is not a
  record of what was known then and is not a grading read. `history.sessions_written_after_the_fact` counts the
  backfilled sessions.
- **Not shown.** Nothing here measures whether the labels or the probabilities forecast anything. The 30-count
  floor and the 7-day carry were fixed from the stores' coverage before any count was read.
- **Tests.** `tests/test_regime_transitions_daily.py`.

## Revisions (#1191, `market_state_revs_20261125`)

`market_state_daily` keeps every version it replaces, with the same design as `regime_history`'s archive (#1302).

- **Trigger.** `market_state_daily_keep_revisions` (alembic migration `market_state_revs_20261125`; `schema.sql`
  declares the same objects) owns `computed_at`.
  - An INSERT gets the mutation clock: `clock_timestamp() AT TIME ZONE 'UTC'`. It is naive UTC like every earlier
    clock, and a writer's own value or a session in another time zone cannot shift it.
  - An UPDATE that changes neither `rule` nor `record` keeps the old clock and writes nothing, so a hand backdate of
    `computed_at` alone is ignored.
  - A changing UPDATE or a DELETE copies the old version into `market_state_daily_revisions`: its rule, record and
    `computed_at`, `superseded_at` (the new version's `computed_at`, strictly later), the transaction id, the
    operation, the reason and the run.
  - **One session's versions never overlap** (Codex review 6052801895). Every INSERT, changing UPDATE and DELETE
    first takes that session's advisory lock, held to its commit, and reads the clock only after it. The clock
    must be later than the epoch, the version it replaces and every `superseded_at` already archived for the
    session, or the change is refused. A clock that stepped back is not bumped forward. So a session deleted and
    written again starts after the deletion, also when the write races the delete.
  - TRUNCATE and as_of_date changes are refused, and the revisions and the epoch are append-only. Only the trigger
    writes revisions: a direct INSERT is refused (`pg_trigger_depth()`).
- **Clocks before the archive.** The old upsert moved `computed_at` on every replace, so a version written before
  `market_state_daily_revision_epoch` keeps its writer-stamped clock. The upgrade refuses a row already stamped at
  or after the epoch (griddb had none on 2026-11-25: 1,983 rows, newest 11-24 23:18Z), and the trigger never stamps
  a clock at or before it. So `computed_at_by_trigger` (`computed_at >= epoch`) is true exactly for the trigger's
  clocks.
- **Mutation time, not commit visibility.** `computed_at` is when the database wrote a version. Readers see it only
  from its commit, later by the rest of its transaction (milliseconds for `store_market_state`). A replay at T shows
  what had been written by T; a reader at T saw what had committed by T. For one session the two differ only while
  a change's transaction is open, because the next change to it waits for that commit before it reads its clock.
  `superseded_by_xid` records the transaction. The brief says so in `facts["computed_at_basis"]`.
- **Writer.** `--replace` needs `--reason`. The run is `run_market_state.run:<run_id>`, and the new record's
  `writer_provenance.replacement_reason` repeats the reason. `store_market_state(replace=MarketStateReplacement(...))`
  names both to the trigger (`grid.market_state_reason`, `grid.market_state_run`), and refuses, rolling back, unless
  exactly one revision lands in its own transaction. So a database without the trigger cannot lose a version
  silently. A change made without a reason, such as a hand edit, is archived as unattributed, not refused. An
  identical replacement writes nothing. The provisional table keeps no revisions: `--provisional` refuses
  `--reason`.
- **Reader.** One statement, so one snapshot: the newest session whose version stood at the brief's clock, from the
  current table (written at or before the clock) and the archive (written at or before it, superseded after it).
  The time predicates come before the LIMIT, and ties break on the clock, then the current row, then the newest
  archive row. The desk brief replayed at a clock between a row's original write and its revision shows the
  original, from the archive: the line says when it was replaced, and the facts carry `superseded_at`. A live brief
  never reads an archived version, because a version superseded before now did not stand at now. Without the
  archive table (before the migration), or if reading it fails, the same query runs on the current table alone, and
  a replay falls back to an older session, never to the revision.
- **Tests.** `tests/test_market_state_revisions.py` runs on real Postgres; CI runs it in its own step, which fails on
  any skip. `tests/test_market_state_asof_join.py` covers the reader on SQLite with hand-written archive rows.
- **Downgrade** refuses while any revision exists.

## Spells and transitions (market-state-spells/1, #1309)

Each label says how far a variable is from its normal today; a spell says how long it has been there, and a transition
says when it changed. Both are derived from the labels already stored in `market_state_daily`, so a spell always agrees
with them. Code: `intelligence/regime/spells.py`; tests `tests/test_market_state_spells.py`.

| Part | Rule |
|---|---|
| Sessions | the pinned XNYS sessions (`xnys_sessions`). A stored row on a day that is not a session is ignored (2025-01-09 was backfilled); a session with no row is `missing_row` |
| Eligible reading | label spells: `ok` only. Value spells: `ok` or `no_baseline` (the value is fresh, it only lacks a baseline). `stale`, `unavailable` and missing rows are never eligible |
| Spell | consecutive eligible sessions with one label. An ineligible session neither starts nor ends one: inside a spell it is counted in `ineligible_sessions`, after its last eligible session in `trailing_ineligible_sessions` |
| Transition | the first eligible session whose label differs from the previous eligible one: variable, from, to, date, observation date, value, z, status, `gap_sessions` (ineligible sessions it crossed) and the spell it ended |
| Length | `spell_sessions` and distinct `observations` (a monthly reading repeats across about 21 sessions). A spell that starts at a variable's first eligible reading is `left_censored`: its length is a lower bound |
| Named spells | `vix_above_vix3m` (VIX / VIX3M > 1), `spot_below_gamma_flip` (spot_vs_gamma_flip < 0), `hy_spread_above_normal` (HY label above or high); each is `on` or `off` |
| Row origin | `daily_write` for a row the decision writer stored in daily mode with an explicit `writer_provenance.dry_run: false`. That is the writer's mode, not proof the timer ran it (`execution_origin` stays `unverified`; the default command run by hand writes the same). Every other row is `reconstruction`: the 2026-11-13 backfill (no provenance), ranges, explicit sessions, replacements, and provenance without `dry_run`. Each transition names its row's origin; each spell counts its sessions by origin |
| Block source | `writer`: the block the decision writer stored with the record. `recomputed`: any later derivation from the current store (the CLI). The two are never mixed |

- **Writer.** Each new decision record carries a `spells` block (`source: writer`): every variable's spell, the named
  spells, the transitions read at that session, the first session folded, missing sessions and ignored rows. The
  writer reads the stored rows once per run, then follows the records it stores, so a range sees its earlier targets.
  A failed read is reported in the block (`status: unavailable`), and the record is still written. The block is
  about 16 KB.
- **Dry runs follow the live admission.** A dry run reads which targets already have rows and records, in
  `writer_provenance.dry_run_admission`, what the same command without `--dry-run` would do: `would_write`,
  `would_replace`, `would_hold` or `existing_row_preserved`, in the live path's order (an existing row is skipped
  before the dealer gate). Only `would_write` and `would_replace` records advance later targets' spells, so a dry
  run's blocks are the live run's (tests compare them over stored, preserved and new targets). A range cannot carry
  `--require-target-dealer`, so a held target never sits between two targets of one run.
- **Stored vs recomputed, and what is point-in-time.** A stored block is computed from the rows as stored when the
  writer ran, so it holds nothing written after it. It does not certify those rows: for sessions through 2026-11-12
  they are the 2026-11-13 backfill, which its `basis` counts as `reconstruction`. A recomputed block selects the
  current rows by session date, not by when each was written, so a row backfilled or replaced after a session's own
  record is folded in. It is a reconstruction from today's store, not what was known that evening. Its `lineage` gives
  the own record's `computed_at` and origin, and counts the earlier rows written after it. Zero does not make it
  point-in-time: the 2024-05-01 row and everything before it were all written on 2026-11-13.
- **The log.** Each writer run appends to it by storing that session's transitions in the session's record.
  `scripts/market_state_spells.py` is read-only (a READ ONLY transaction on Postgres):
  - `--transitions [--from --to --name]` recomputes the whole log from the current store, one JSON object per line
    with `source: recomputed`;
  - `--transitions --stored` prints only what the writer stored (`source: stored`);
  - `--as-of D` prints the stored block at D (or why there is none) beside a recomputed block with its `lineage`;
  - `--check` compares every stored block with a recomputation and exits 1 on a difference. Each difference counts
    the earlier rows written after the block (a later `--replace` or backfill).
- **Not here.** A provisional record (#1312) carries no spells: at the close, the previous session's decision record
  is not written yet, and a display-only row never advances a spell. There is no hysteresis either: a spell changes
  exactly when the stored label does. Labels near a boundary flip often (DIX's 5-session change, 853 times since
  2019; VIX, 328). Confirmation rules belong to #1307.
- **Read of griddb** (2026-11-24 03:00Z, read-only, branch code staged and removed):
  - 1,982 rows from 2019-01-02 to 2026-11-20: 1,976 `reconstruction`, 6 `daily_write`. Every daily-mode row has an
    explicit `dry_run: false` and `execution_origin: unverified`.
  - Three sessions have no row: 2019-06-19, 2020-06-19 and 2021-06-18. The scheduler helpers closed them.
  - One row is ignored: 2025-01-09.
  - 5,114 transitions recomputed: 4,968 of labels and 146 of named spells; 20 read in `daily_write` rows; 12 cross
    an ineligible gap.
  - Every eligible reading of the last 60 sessions (1,384) has its stored label as its spell state.
  - No row carries a stored block yet (`--check` rc 0, 0 of 1,982): the first is the writer run after deploy.
  - On 2026-11-20 (recomputed):
    - VIX had been `high` for 4 sessions, and HY and IG `high` for 16.
    - `hy_spread_above_normal` had been on for 39 sessions (since 2026-09-29), `spot_below_gamma_flip` for 23 and
      `vix_above_vix3m` for 3.
    - DIX and `news_first_print` moved from `normal` to `below`.

## Variables (v1)

| Group | Variable | Input | Window |
|---|---|---|---|
| volatility | vix, vix_term (VIX/VIX3M) | CBOE:VIX, CBOE:VIX3M | daily fast |
| credit | hy_spread, ig_spread | BAMLH0A0HYM2, BAMLC0A0CM | daily fast |
| rates | yield_curve, fed_funds, real_fed_funds | T10Y2Y, DFF, DFF − T5YIE | daily slow |
| liquidity | net_liquidity, net_liquidity_4w | WALCL − WTREGEN − RRPONTSYD×1000 | weekly |
| labor | initial_claims; unemployment, payrolls_3m | ICSA; UNRATE, PAYEMS | weekly; monthly |
| inflation / growth | cpi_yoy, industrial_production_yoy, consumer_sentiment | CPIAUCSL, INDPRO, UMCSENT | monthly |
| trend | spy_vs_50d, spy_vs_200d | SPY close (spy_full, else YF:SPY:close) | daily fast |
| flow | short_volume_ratio | finra:short_volume_agg:market_ratio (GRID history from 2025-11) | daily fast |
| flow | dix, dix_change_5d | finra:dix_sp500: S&P 500 dollar-weighted dark-pool short share (`ingestion/altdata/finra_dix.py`, from 2018-08) | daily fast |
| positioning | dealer_gamma, spot_vs_gamma_flip | dealer_gex_daily (SPY; `physics/dealer_gex_daily.py`; registered captures from 2026-09-26) | daily fast |
| gamma_state | regime, gamma_flip, spot_vs_flip | latest dealer_gex_daily row | — |
| news | news_uncertainty, equity_news_uncertainty | USEPUINDXD, WLEMUINDXD: 7-day mean of days t-9..t-3, as FRED showed them on t | daily fast |
| news | news_first_print | USEPUINDXD: newest weekday first print, compared only with past first prints | daily fast |
| events | today, next, within_14d | FRED release dates (CPI, PPI, NFP, GDP, PCE, retail sales) + Fed calendar (FOMC) | — |
| flow_events (market-state/5) | today, next, within_14d, fomc_blackout, release_coverage | rule-derived on the pinned XNYS sessions (`intelligence/regime/flow_calendar.py`, flow-calendar/1); see "Flow dates" | — |
| treasury_events (market-state/7) | today, next, ended | Treasury's published schedule, entered by hand in `config/treasury_refunding_schedule.json` (`intelligence/regime/treasury_calendar.py`, treasury-calendar/1); see "Treasury dates" | — |
| sectors (market-state/6) | market curve; per sector trend, bend, phase, trend against the market, leading; leaders, laggards, sectors rising | the desk's `desk-sector-state/1` row, read as an input with its `computed_at` as knowledge time (`intelligence/regime/desk_sectors.py`, desk-sectors/1); see "Sectors group" | — |
| news_shock | elevated_uncertainty / not_elevated | news_first_print z ≥ 2; calendar co-occurrence separate, attribution unverified | — |
| rates | ust_2y_change_5d (market-state/3) | DGS2, change over 5 sessions | daily fast |
| policy | fed_path_next_meeting, fed_path_change_5d (market-state/3) | Kalshi KXFED strike ladder for the next FOMC meeting (`intelligence/regime/policy_path.py`); change within one meeting's contract | daily fast |
| policy | fed_priced_move_next_meeting (market-state/3) | fed_path_next_meeting − DFEDTARU, refused until FRED prints the target after a decision | daily fast |
| policy_response | stress_front_end_eased / _partly_eased / _not_eased / no_stress / unknown | VIX z beside mean easing z of ust_2y_change_5d and fed_path_change_5d, one window of closes; descriptive | — |
| volatility | variance_risk_premium (market-state/4) | CBOE:VIX² − 252 × mean squared SPY log return over the trailing 21 returns (22 closes) × 100², squared vol points; trailing, not a forecast | daily fast |
| cross_asset | stock_bond_corr (market-state/4) | 60-session correlation of SPY and TLT daily returns, each return taken between consecutive dates on which both closes are stored; TLT = `YF:TLT:adj_close`, TIINGO only (yfinance's TLT rows hold another instrument's prices). The legs are on different price bases (SPY on the record's `spy_basis`, TLT on Tiingo's adjusted close), so dividends can enter one leg and not the other; on daily returns the gap is small but not zero | daily fast |
| breadth | breadth (market-state/8) | share of S&P 500 members above their 50-session average (`features/true_breadth.py`), from the members' TIINGO `YF:<T>:adj_close` rows on the pinned XNYS sessions; see "Breadth" | daily fast |

Pending (listed in every record as `pending`): release surprise (no consensus source yet), earnings surprise.

A variable with some history but less than its baseline needs is `no_baseline`: value and observation date, no z or
label. Dealer gamma reads that way until ~120 sessions of registered captures exist (around spring 2027).

## Flow dates (flow-calendar/1, market-state/5, #1310)

`flow_events` holds the dates that move positioning and flows. It is a separate key, so `events` keeps its meaning:
`scheduled_day`, `next` and `within_14d` there still speak of macro releases only. Code:
`intelligence/regime/flow_calendar.py` (pure), fed by `market_state.session_table()`.

Every kind is derived from a rule and counted on the record's pinned XNYS sessions (`freshness_calendar`), never
read from a published schedule. A date the session table cannot derive is left out and its kind is listed in
`no_next`; it is never guessed.

| Kind | Rule |
|---|---|
| `opex_monthly` | third Friday of the month; the session before when that Friday is closed (Good Friday, Juneteenth) |
| `quad_witching` | the March, June, September and December `opex_monthly` days; the S&P quarterly rebalance takes effect after that close |
| `vix_expiry` | Cboe's rule: the Wednesday 30 days before the third Friday of the following month; the session before that Wednesday when it or that Friday is closed |
| `month_end`, `quarter_end` | the last session of the month; of March, June, September and December |
| `market_holiday` | a weekday with no session |
| `half_day` | a session shorter than 6.5 hours |

| Field | Meaning |
|---|---|
| `today` | the kinds that fall on `as_of` |
| `next` | per kind, its first later date and `days_away`, looked for to the end of the session table |
| `no_next` | kinds with no later date inside the session table |
| `within_14d` | every flow date in the next 14 days |
| `fomc_blackout` | `in_blackout` (with `meeting`, `start`, `end`), `not_in_blackout` (with the next window's start) or `unknown` |
| `release_coverage` | per release list in `config/econ_release_dates.json`, the last date it holds; `ended` names the lists with no date after `as_of`; status `ok`, `partial` or `stale` |

- **Blackout basis.** The window runs from the second Saturday before a meeting to the day after the meeting ends
  (the FOMC's external-communications policy, in this form since January 2017): a Thursday after a Wednesday
  statement, a Friday after a Thursday one. GRID stores each meeting's statement day only, so the meeting is assumed
  to start the day before it; every reading says so in `basis`. Meetings before 2017 get no window. The policy's
  one-day-early start when the second Friday before a meeting is a federal holiday is not modelled; no stored
  meeting from 2017 on meets it.
- **Backfilled rows.** The session table is the calendar as known now. A forward record lists what was known that
  day. A backfilled record can list a closure not yet announced on its date (2018-12-05, 2025-01-09).
- **Why `release_coverage` exists.** `events.status` reads the latest date across all lists, so one long list hides
  the others ending. On the file as it stood until 2026-12-18, the FOMC list ran to 2027-11-17 while the six FRED
  lists ended in December 2026: from January 2027 `events.status` would have stayed `ok` with no CPI, PPI, payrolls,
  GDP, PCE or retail-sales date ahead. `release_coverage` showed it sooner: it read `partial` from 2026-12-04, the
  last payrolls date. The next item describes the file since then.
- **The 2026-12-18 rebuild.** FRED still listed no 2027 date for any of the six lists, so the builder now also reads
  two agency schedules: BEA's release-dates file for GDP and PCE, and the Census Bureau's advance retail table for
  retail sales. It adds an agency date only when it is later than FRED's last date for that list, and only after
  every agency date inside FRED's range is found in FRED. Those three lists now run to December 2027, and
  `sources.<event>.agency_schedule` in the file records what was checked and added. CPI, PPI and payrolls still end
  in December 2026: the BLS schedule pages refuse automated requests, so `release_coverage` reads `partial` with
  those three in `ended` until FRED loads the BLS 2027 schedule or the dates are entered another way.
- **Not included.** The Treasury refunding dates (their own block, next section), the auction schedule and official
  release times of day: each needs a published source, not a rule.
- Rows written before market-state/5 have no `flow_events`.

## Breadth (market-state/8, #1311)

`breadth` is the share of S&P 500 members whose close is above their own 50-session average, between 0 and 1. The
arithmetic is `features/true_breadth.py` (`pct_above_50ma`); the record supplies the prices and the sessions.

- **Prices.** Every ticker that was a member on any day of the last 480 calendar days (252 sessions of baseline plus
  the 50-session average) is read once: `YF:<T>:adj_close`, TIINGO only, through `read_window_known_at` with the
  same next-business-day modeled lag as the record's other daily closes. A class share is stored with a dash
  (`BRK.B` is `YF:BRK-B:adj_close`).
- **Share basis (basis-break/1).** A stored member close is on the basis of the day it was first pulled
  (`docs/reference/PRICE_PANEL_BASIS.md`, "First-pull semantics"). A later split is not in the earlier rows, and
  rows backfilled in one pull share that pull's basis, so one ticker's closes can change basis inside a
  50-session window.
  - **Removed:** the first session after a recorded split (`YF:<T>:split_factor`, any source, pulled by the
    record's cutoff). That leaves the ticker without a 50-session average, and so not observed, until 50 sessions
    on one basis follow. The receipt lists each one (`sessions_removed`).
  - **Kept and reported:** a close below 0.7 or above 1.4 times the ticker's previous stored close, with no
    recorded split at that close or the one before or after it. It may be an unrecorded split or a real one-day
    move, and a real fall is information, so the ticker stays in the series. The receipt lists each one with its
    ratio (`unverified_jumps`) and gives the reported session's breadth with those tickers left unobserved as
    well (`reported_session_with_jumps_also_removed`), so a reader sees how much rides on them.
    The value is standardized against its own earlier sessions, and a jump more than 50 sessions old no longer
    touches the reported session but was read on the sessions behind it. So the receipt also compares the two
    estimates on every session of the window that has a value (`window_with_jumps_also_removed`): how many
    sessions differ, the first and last of them, the largest difference and its session, and how many sessions
    the second estimate has no value for. That is every session read, the reported one included, so more
    sessions than the 252 the value is standardized against. A session differs when the two values differ: the
    same share from different member counts is not counted. It compares the two breadth series only; the
    standardized value is not recomputed on the second one.
  - **Limits, also in the receipt:** if a kept jump is an unrecorded split, that one ticker is misread for up to
    49 sessions (about 0.2 points of breadth); a split too small to be a jump and not recorded in time is not
    seen at all; a recorded split inside rows that already share one basis (one backfill pull) is removed all the
    same, because the rule cannot tell the two cases apart; dividends are not re-based, so the closes behave as
    unadjusted closes around an ex-dividend date.
  - **One more limit, not in the receipt:** if the stored closes change basis one session *before* the recorded
    split's date, that earlier session is kept, and the ticker is compared with an average on the old basis for
    that one session (about 0.2 points of breadth). It is not listed as a jump either, because a jump beside a
    recorded split is taken to be that split. A change on the split's date or one session after it is not
    misread. A forward split stored early reads low; a reverse split would read high. Measured read-only on
    production rows on 2026-12-30: 14 recorded splits among the members in the 480 days to 2026-12-29, each
    checked for a close more than 10 % away from the previous stored close within 8 calendar days either side
    of the recorded date. In 4 the stored closes change by the split's ratio, on the split's own date. In 7
    more, with ratios from 1-for-5 to 25-for-1, no close in that window moves by anything near the ratio. The
    last 3 have ratios within 7 % of 1, too small for that check to see either way. None of the 11 it can see
    was a session early.
- **Sessions.** The closes are put on the pinned XNYS sessions before anything rolls. A stored row dated a closed
  day is dropped and counted (`off_session_rows_dropped`, which keeps the count and the newest five dates): a vendor can serve a carried bar on a holiday, and one
  extra row would shift every later 50-row window by a day. A session a ticker has no close for stays empty, so
  that ticker has no 50-session average until 50 full sessions follow and counts as not observed.
- **Members.** Each day counts the members of that day, from the member file: the daily-refreshed runtime copy
  when one is configured and sound, else the committed `config/sp500_membership.json` (see "Member file" below).
  The file is read once per record: the bytes hashed in the receipt are the members used, even if the file is
  replaced mid-read. A day past the file's last known day (the later of `covers_to` and `checked_through`) has no
  members and no value. A daily timer moves that day once it is installed, on each day a fresh current list
  agrees with the file; until then it moves only when someone runs the builder.
- **Unknown, never guessed.** Below 95 % of members observed, the day has no value (478 of 503 passes, 477 does
  not). The variable then shows the last day that had one, and reads `stale` once that is more than 2 sessions old.
  In `source_lineage.member_panel`, `latest_session` gives the record's own session (member count, observed
  count and reason) and `reported_session` gives the same for the session the variable reports.
- **Timing.** The record for a session reads to the end of that UTC day. The members' closes for the session are
  pulled after that, so the newest breadth in a decision record is normally the session before (1 session old).
- **Receipt.** `source_lineage.member_panel` (`market-state-member-panel/1`) is one receipt for the whole panel:
  tickers read, rows read on sessions, a sha256 over every one of those rows (series, date, value, source, pull
  time, known-at time and basis; by ticker, then date; a close later removed as a basis break is still counted
  and hashed), how many rows were pulled against modeled, the calendar, and the member
  file's sha256, `covers_to` and `checked_through`. `membership.origin` says which file was read (`runtime`,
  `committed`, or `explicit` for a path a caller passed), `membership.file` names it, `membership.runtime` gives
  the setting, what became of the runtime file (`used`, `not_configured`, `absent`, `unreadable`, `refused`,
  `not_an_extension`, `older`), the reason and its sha256 when it was read, and `membership.committed_sha256`
  is the committed file of the release that ran. With origin `explicit` neither `membership.runtime` nor
  `membership.committed_sha256` is there: no choice was made. `membership.checked` is the file's own note of how
  `checked_through` was confirmed: a hand run names the change history only; the daily refresh also carries
  `current_list` (page, revision, revision time, sha256, member count) and the history's sha256 and last row.
  It is a fingerprint of what was selected, not custody.
- **Unconfirmed estimate, in the receipt only.** When sessions run past the file's last known day,
  `source_lineage.member_panel.unconfirmed_estimate` gives the newest such session's breadth with the last known
  members carried forward, and says what it assumes (no index change since that day). It is null otherwise. The
  `breadth` variable never takes it: those sessions stay without a value, and the variable goes `stale`.
- **The member file is a current view.** It keeps only its newest state: it does not say what it listed on an
  earlier day, and a change its source lists late rewrites days already read. The receipt says so (`view:
  current`). A live read may use it. A read that grades a past decision cannot prove these were the members GRID
  knew then, and must say so or withhold breadth.
- **Cost, measured read-only on production on 2026-12-29:** 542 tickers and 175,500 rows used. Dates stored before
  May 2026 hold about 63 identical copies each from repeated backfill pulls; later dates hold one row. About 35 to 50
  seconds with the pages in memory and about 5 minutes cold. The read runs for every record computed: the nightly
  one, the provisional one at the close, and each day of a `--from`/`--to` range.
- **History.** The lookback fixes how much history a record sees: the first session that can have a value is the
  50th session of the 480-day window, so each record holds about 280 values, which is above the 252-session
  baseline. On production the record dated 2026-12-28 had 281, from 2025-11-12; 15 sessions were removed as
  recorded splits and 10 jumps were kept and listed, all more than 50 sessions old, so the reported value was the
  same with and without them. Rows written before market-state/8 have no `breadth`, and none is rewritten to
  add it.

### Member file

Two files hold the member list (`sp500-membership/1`: a start set plus dated changes).

| File | Where | Changed by |
|---|---|---|
| committed | `config/sp500_membership.json`, in every release tree | a merge |
| runtime | the path in `GRID_SP500_MEMBERSHIP_PATH` (`config.py`, `.env.example`; set in the server's env file only), outside the release tree | the daily refresh |

- **Why a second file.** A deploy replaces the release tree with the committed files. A refresh written inside a
  release would be lost at the next deploy, and a service running another release would never see it. The runtime
  file outlives deploys; the committed file stays the reviewed base it grows from.
- **Which one breadth reads** (`ingestion/sp500_membership.py`, `select`). The runtime file, when all of this
  holds: the setting names a file that is there and readable; it passes its checks (version, dates, tickers, each
  change applies to the members before it, 490 to 520 members throughout, nothing dated after today in New York);
  it extends the committed file (the same start set, and the committed changes, unaltered, as the first of its
  own); and its last known day is not before the committed file's. Otherwise the committed file, and the receipt
  says why. A problem with the runtime file never fails the record. The checks cover the file's shape and
  arithmetic, not its truth: a wrong name the source listed passes.
- **A newer committed file wins.** When a merge appends to the committed file or rewrites its history, the runtime
  file no longer extends it (or is older), so the committed file is read until the next refresh, which then starts
  again from the committed file. The checked day a reader sees can therefore step back at such a deploy, to the
  committed file's.
- **The refresh** (`python scripts/build_sp500_membership.py --runtime`). It starts from the file a reader would
  use now, downloads the change history, and works out any change after `covers_to`. It then downloads the current
  list (the "List of S&P 500 companies" page, one revision through the MediaWiki API) and compares it, symbol for
  symbol, with the history's last member set. Only when the two are equal does it append, move `checked_through`
  to today (New York), check the result, and replace the runtime file in one step. It never writes the committed
  file, never rebuilds history, and always downloads, so `checked_through` is never set from a local file and
  never moves back. One JSON line says what happened, with both reads (`history`: sha256, last row; `current_list`:
  revision, revision time, sha256).
- **Why two sources.** The history is a hand-kept list of changes. A copy that is reachable and unchanged says
  only that its keeper has listed nothing new; taken alone it would move `checked_through` every day while the
  index changed, and stale breadth would read as fresh. The current list is the check on that. When they differ
  the run is `unconfirmed`: nothing is appended, no day moves, and no change is dated from the current list (a
  snapshot says who is in, not since when). The names on each side are in the JSON line. The usual cause is one
  source ahead of the other by a day or two; the next run that finds them equal confirms. Both are kept by hand
  and can be late together, so agreement is corroboration, not S&P's word: `view: current` still applies.
- **A hand run is not corroborated.** The default mode, which writes the committed file for a reviewed merge,
  still confirms from the history alone; its `checked` note has no `current_list`, which is how a reader tells the
  two apart.

  | Exit | Meaning | Runtime file |
  |---|---|---|
  | 0 | current: `written`, or `already_current` (confirmed today already) | new, or as it was |
  | 2 | `not_configured` (blank, relative, missing directory, or a path in a release tree, the releases directory or a checkout), a refused flag, `committed_unreadable`, or `write_failed` | as it was |
  | 3 | `source_unreachable`: the history or the current list (`which` says) | as it was |
  | 4 | `source_refused`: the history fails the builder's checks or disagrees with the stored members; the current list cannot be read whole (no table, a row without one symbol, a repeat, a count outside 490 to 520); the result fails the reader's checks; or the result's `checked_through` would be before the stored file's (a stored day after today: a wrong clock, or a file something else wrote) | as it was |
  | 5 | `unconfirmed`: the current list is not the history's last member set | as it was |

- **Schedule.** `deploy/systemd/grid-sp500-membership.{service,timer}.template`: every day at 21:05Z and 22:35Z,
  after every XNYS close, before the 21:15Z provisional record and the 23:15Z decision record, and on the session's
  own New York day. The second run is the retry; after a good first run it writes nothing. Templates only: the
  operator installs them (`docs/SERVER-SERVICES.md`). A systemd unit rather than a scheduler job, because the
  scheduler is one long-running process on its own release that changes only at an activation, while a unit runs
  from the live release each time, ends with its own exit status, and can be stopped alone.
- **After a failed or unconfirmed run** nothing changes: readers keep the file they had, with its older checked
  day. A session past that day has no members, so breadth reports the last session that has a value and reads
  `stale` once that is more than 2 sessions old; the receipt's `unconfirmed_estimate` shows what the carried
  members would give. The unit ends non-zero, so the failure shows in `systemctl --failed` and the journal.
- **Who reads which file.**

  | Reader | File | Why |
  |---|---|---|
  | `breadth` in the record; `features.true_breadth.sp500_members_on()` | runtime, else committed | it reads a day past the checked day as unknown, so it is the reader that goes stale |
  | DIX writer (`ingestion/altdata/finra_dix.py`) | committed | it uses the last known members on later days, so a stale file costs it nothing until the index changes; its rows are written once and never rewritten, and they record only `membership_covers_to`, not which file. Moving it needs that receipt first |
  | Tiingo routine list and backfill (`ingestion/tiingo_pull.py`, `scripts/tiingo_vs1_v3_backfill.py`) | committed | the list decides which symbols are requested from the provider every night; widening it from a downloaded file without a review is a capture change, the owner's to approve |
  | edge-stream universes (`alpha_research/edge_stream/`, sealed trees included) | neither at run time | the lists are frozen in code; the test that re-derives them reads the committed file |

- **What that leaves.** A member the runtime file adds is counted by breadth from its join date, but gets a
  nightly close only if another list already requests it, or once the committed file has it. Until then it counts
  as not observed. Breadth needs 95 % of members observed, so about 25 such names fit before it reads unknown.
  The committed file still needs its occasional hand refresh for that reason, and for the DIX writer.

## Treasury dates (treasury-calendar/1, market-state/7, #1310)

`treasury_events` holds the scheduled days of two quarterly Treasury releases: `treasury_borrowing_estimates` and,
two days later, `treasury_quarterly_refunding`. They follow no rule, so they are entered by hand from Treasury's
published schedule in `config/treasury_refunding_schedule.json`; each row names its page. Code:
`intelligence/regime/treasury_calendar.py`.

| Field | Meaning |
|---|---|
| `status` | `ok`: both kinds have a later date; `partial`: one has; `stale`: none has; `unknown`: no date had been entered before `as_of`; `unavailable`: the file did not load |
| `today` | the kinds due on `as_of` |
| `next` | per kind, its first later date, `days_away`, the day it was entered and its page |
| `ended` | kinds with no later date |

- **Day only.** Treasury states no time of day for a coming release, so `release_time` is null. The usual time of an
  earlier quarter is not filled in. A reader that needs an instant must treat the release as not yet out all day.
- **Known from the day after entry.** `entered_on` is a day, so a date counts only in a record dated later. A
  backfilled record for an earlier day reads `unknown`.
- **Quarterly upkeep.** Treasury names the next quarter's days when it publishes the current ones. The first two rows
  are 2027-02-01 and 2027-02-03; add the May rows on or after 2027-02-03. Until then the status reads `partial` or
  `stale`, and the desk brief lists the missing kinds as a data problem.
- Rows written before market-state/7 have no `treasury_events`.

## Sectors group (desk-sectors/1, market-state/6, #1417)

`sectors` folds the desk's sector layer into the record. The desk-state job (3pacs/gex `desk-state/desk_state.py`,
#1209) writes one insert-only row per session close, schema `desk-sector-state/1`, into the `desk_state` table of its
own SQLite file, the morning after the close. Owner's decision on #1417 (2026-12-22): the record reads that row as an
input, with the row's `computed_at` as its knowledge time. GRID gets no point-in-time source for the sector
constituents. Code: `intelligence/regime/desk_sectors.py`.

| Part | Rule |
|---|---|
| File | `GRID_DESK_STATE_DB` (`config.py`, `.env.example`), set in the server's env file only. Opened read-only through a `mode=ro` URI. Blank, a missing file, a missing table or a failed read: the group is `unavailable` with the reason, and the record is still written |
| Knowledge time | the row's `computed_at`. Decision record: strictly before the end of `as_of`'s UTC day. Provisional record: at or before `known_by` (the close). The same convention as the KXFED rows |
| Which row | the row for `as_of` or for the XNYS session before it, the newest known by the cutoff (`max_age_sessions` 1, `age_sessions` 0 or 1). The writer stamps a close's row the next morning, so a record for D normally carries D−1's row, as VIX is D−1's close |
| Late or old | a row computed after the cutoff is not read. When no row for D or D−1 is known, the group is `unavailable`; the reason names the newest known row (`newest_known_row`), which is never shown as current |
| Checks | schema `desk-sector-state/1`; the stored SHA-256 matches the body; the body's schema, kind and `data_through` are the row's; `computed_at` carries an offset and is at or after that session's close in the pinned calendar; every kept leaf has its type (finite number, count, text, true/false or null); leaders and laggards name the row's sectors. A failed check is listed in `problems` and the row is not used |
| Kept | `market` (members, trend_pct, bend_pct, phase: the equal-weight curve the sectors are measured against), `sectors` (group, members, trend_pct, bend_pct, phase, relative_trend_pct, leading), `leaders`, `laggards`, `sectors_rising`, `for_session`, `inputs` (membership and label hashes, sector assignment, unlabelled members, curve definition), plus the row's `data_through`, `kind`, `computed_at` and `record_sha256`. Copied as written; an unknown value stays null |
| Dropped (`excluded`) | `fed_balance_sheet` (WALCL: the liquidity group is the authority), `vix` (CBOE:VIX: the volatility group is the authority), `events` (the same release file as `events`), `overnight_rule` (a trading rule's gate, #1215, not state), `read` (plain text that repeats the dropped parts), `market_level_record`. Every group lists them with the reason |

- **Not a variable.** The group is a block beside `gamma_state` and `policy_response`. It has no baseline, z or label,
  and `coverage` does not count it.
- **Availability is the writer's word.** `computed_at` is the desk writer's clock at insert and sits outside the hashed
  body. The table's insert-only triggers stop a later rewrite, nothing more. `source_lineage.unqualified_read_paths`
  lists it.
- **Coverage difference.** The desk table runs from 2010; the record from 2019. Under the `computed_at` rule the
  desk's backfilled rows carry the clock of the backfill run (2026-11-15, per #1209), so they are known to no record
  for a session before then: the desk's 2010–2018 history, and 2019 to the backfill, stay in the standalone table
  only. Not checked against the production file; the parity run shows it. Records written before market-state/6 have no
  `sectors` key, and none is rewritten to add it. The group fills forward from the first market-state/6 write with
  the file configured.
- **Readers.** None yet. The selector's close window and the desk brief keep reading the standalone row. They move
  only after a side-by-side shows the same values on the same sessions (#1417 decision 4).
- **Parity check.** `scripts/market_state_sectors_parity.py [--desk-db PATH] [--from D] [--to D]` reads the stored
  records (READ ONLY on Postgres) and, for each whose group is `ok`, reads the standalone row it names again, checks
  and folds it the same way, and compares every kept field and the row's clock and hash. One JSON object; exit 0
  when every compared session agrees, 1 on any difference, 2 when there is no desk file. Sessions with no group or an
  unavailable one are counted by reason.
- **Tests.** `tests/test_market_state_sectors.py`.

## News and vintages

The daily newspaper-based uncertainty indexes (Baker, Bloom, Davis) are revised for weeks: USEPUINDXD for
2022-06-02 first printed 60.23 and settled at 144.13. `fred_vintages` (`store/fred_vintages.py`, filled by
`ingestion/fred_vintages.py` from ALFRED) keeps every published version with the dates it was live, and answers
"what did FRED show for day X at the end of day D" for D within 45 days of X. Each past day's news reading is rebuilt
from the versions live on that day, so a first print is compared with past first prints, never with revised history.
First fill: `python -m ingestion.fred_vintages backfill` (vintages start 2014-03-27); the nightly writer refreshes it.

Checked on real data (read-only, 2026-11-13): 2020-03-16 and 2025-04-04/08 (tariffs) had elevated uncertainty
(z 5.0, 3.95, 5.0); 2022-06-13, the session after a hot CPI print, was not elevated (z −0.28).
These proxy readings do not themselves attribute the moves to news or establish that a session had no news.

## Availability

Every input goes through `store.observations.read_window_known_at` with a declared, deliberately late publication lag
(`market_state.LAGS`; documented shutdown releases override it). Backfilled history is revised vintage, not first
release. Monthly values may therefore arrive late, but a conservative lag does not remove later revisions.
Historical nightly equivalence is unproven without retained vintages and publication/capture evidence. Rows are insert-only; `--replace` is the only way to rewrite a date.

### News attribution boundary
The newspaper uncertainty proxy does not establish a market-moving shock, its cause, or a quiet/flow-only session. `calendar_context` reports only listed-release co-occurrence (or unknown when no calendar is loaded). `news_attribution` stays `unverified`; `supports_flow_only_classification` is false. Nonfinite or nonnumeric proxy scores are unavailable. The enclosing `news_shock` key is retained, but the new descriptive kinds intentionally replace the overclaiming scheduled/unscheduled/none categories. No production consumer currently reads those categories.

## DIX and dealer gamma

DIX_d = Σ ShortVolume×close / Σ TotalVolume×close over day d's S&P 500 members (`config/sp500_membership.json`, built
from fja05680/sp500 by `scripts/build_sp500_membership.py`, which appends new changes, keeps the stored history and records as `checked_through` the last day it downloaded the source and found nothing newer; DIX reads this committed file, not the daily-refreshed runtime copy, see "Member file"), FINRA's CNMS file and same-day Tiingo closes. Share
weights track SqueezeMetrics' published DIX at only 0.90 correlation; dollar weights at 0.997 over 2,083 days. Checked
2026-11-05..11 against SqueezeMetrics to the third decimal. Backfill: `python -m ingestion.altdata.finra_dix --backfill
2018-08-01 <yesterday>`; nightly: the smart-scheduler entry `finra_dix`.

`dealer_gex_daily` (the godview table that had no writer) gets one SPY row per session from the latest registered
options capture completed by the end of that UTC day (`scripts/run_dealer_gex_daily.py`). Units: $M per 1 % SPY move.
Sessions without a registered capture, a spot receipt or a GEX zero crossing are skipped, not guessed.

## Raw-input lineage fingerprint (partial)

New records retain `source_lineage.raw_series` for each `_Reads.series` input. Each receipt hashes the exact
finite date-collapsed rows consumed, including value, source, pull clock, known-at date and known-at basis.
It also retains the source filter, declared publication policy, counts and latest selected observation.
The hash uses UTF-8 canonical JSON (sorted keys, compact separators, strict finite numbers), in observation-date
order. It fingerprints selection, not immutable custody: underlying source rows still need retained storage.
No raw payload, URL, credential or extra provider request is included. Values/selection/scoring are unchanged.

The three stored inputs outside `_Reads.series` have receipts too (#1191), each a fingerprint of the
rows read and the clock their table keeps:

| Key in `source_lineage` | Rows | Clock |
|---|---|---|
| `fred_vintages.<series>` | every news-index version loaded | `fetched_at`. `selected_rows_sha256` covers `realtime_end`, which decides the version read on a day; `stable_rows_sha256` leaves it out, because a refresh extends it in place |
| `dealer_gex_daily` | every SPY row loaded | `created_at`, the row's write clock, not the option capture's own |
| `spy_closes` | the closes of the chosen `basis`; `candidates` gives each one's status and count. `spy_full` reads `unreadable_or_empty` when its reader returns nothing, because that reader does not say which | `YF:SPY:close`: the raw receipt above. `spy_full`: none is stored, so every clock counts as unknown |

`latest_row` gives the newest row in full and `newest_clock` the latest clock. `written_after_as_of` counts rows
stored after the end of the record's UTC day: the decision record runs the next evening, so its reads can include
them, and they are not evidence of what GRID held that day. Under a cutoff no such row is read. A table that could
not be read says `unreadable`, never zero rows. A clock that is absent or
malformed counts in `unknown_clocks`: the row keeps its value, and a cutoff read leaves it out. A receipt that fails to build says `receipt_failed` and changes no
value. Records written before this have none of the three keys, and none is rewritten to add them.

`modeled_lag` remains distinct from `pulled`, missing clocks remain missing, and a mixed-source refusal is
distinct from an empty successful read. Nothing is promoted to PIT-qualified. ALFRED selection/capture,
dealer capture, the selected SPY window and calendar publication/capture are explicitly unqualified paths.
This first slice does not wire catch-up, prove scheduled operation, revise historical rows or change timers.

## Policy path and policy response (market-state/3)

market-state/3 adds the policy-path variables and the `policy_response` block. Rows written earlier keep their
`rule`; a reader spanning the switch sees both, and a record is never rewritten to change its rule without `--replace`.

**The Kalshi ladder.** `ingestion/altdata/kalshi_markets.py` stores one row per open KXFED event (one per meeting) per
daily pull. The row's `value` is the price of whichever strike traded most that day, so it changes question when that
strike changes (KXFED-26DEC moved from "above 4.00%" to "above 4.25%" around 2026-11-12). It is never read. Every
strike's bid and ask are in `raw_payload.all_strikes`, and `policy_path.price_ladder` prices those:

- **Contract check, per strike.** The title must ask about the "upper bound of the federal funds rate" being "above
  X%". X must match the ticker and sit on the 0.25 grid. A meeting date named in the title must be the event's own
  (`strike_date`, New York date).
  - The ticker must belong to the row's event, and so must the strike's own `event_ticker` when stored.
  - A stored payout must be `strike_type: greater`, with `floor_strike` = X and no cap.
- **Quotes are bands, and missing stays missing.** Kalshi shows no bid as 0 and no ask as 1. The old writer also
  stored a missing or malformed quote as 0.0. So a side counts only strictly inside (0, 1), and only with a positive
  size where the size was stored.
  - Bands: [bid, ask] for a two-sided quote, [0, ask] with no bid, [bid, 1] with no ask.
  - Refused: no quote on either side, a crossed quote, or a band wider than 0.10.
  - Last trades are never used.
- **Shape.**
  - Strikes must be contiguous in 0.25 steps.
  - A book where a higher strike's bid is above a lower strike's ask fits no non-increasing ladder, and is refused.
  - Each strike's point is its band's mid, lowered by a running minimum where mids cross and held inside the bounds
    every fitting ladder must respect. The points moved are counted.
  - E = lowest strike + 0.25 × Σ P(above k).
  - `expected_bounds` gives the lowest and highest E the quotes allow.
- **Coverage.** Either tail that the quotes allow above 0.05 makes the snapshot unusable.
- **Odds.** Hike, hold and cut are given, with their bounds, only when both thresholds are quoted strikes: the
  current upper bound and one step below it. Otherwise `odds_withheld` says why. Odds are never extrapolated past
  the ladder.

**Clocks (`kalshi-acquired/1`).** There is no modeled path; a row counts for a cutoff only by when it was available.

| Rows | Clock | Available at |
|---|---|---|
| Written by the current writer | `clock.requested_at` (before the event's markets request) and `clock.acquired_at` (right after its response, also stored as `pull_timestamp`). The quotes were read between the two. The row is dated by the response's UTC day and commits in its own transaction straight after, under Postgres lock and statement timeouts. The writer rolls the row back, and skips the event for that pull (`late_rolled_back`), unless the transaction is ready to commit within 30 s of the response. | acquired + 1 min |
| Written earlier | Only `pull_timestamp`: the raw_series default, i.e. the start of one transaction that spanned the whole pull. The quotes came later. | `pull_timestamp` + 15 min |
| Clock present but untrusted | Another rule, an unreadable or missing instant, `requested_at` after `acquired_at`, or a `pull_timestamp` that is not `acquired_at`. | unusable (`clock_unreadable`), kept at `pull_timestamp` + 15 min |

The 15-minute bound is measured. pull_log 2026-05-27..11-23 has 289 Kalshi runs; the longest took 70 s, and inserting
runs take about 10 s. `source_lineage.kxfed` counts rows by clock basis.

**Availability is a proxy.** No row records when its commit became visible. The bounds above come from how the
writer behaves; they are not a persistence receipt, and the commit itself is not timestamped. So
`source_lineage.kxfed` says `pit_qualified: false` and gives the proxy in `availability`. KXFED row availability is
listed among `source_lineage.unqualified_read_paths`, and every next-meeting snapshot says `availability: proxy`. A
historical comparison built on these rows is not exact point-in-time evidence, whether for a decision or for
description.

**Schedule as stored up to that day.** The next meeting is the earliest meeting after the day's newest quotes. It is
chosen among the events with a stored row dated that day or earlier. A row is dated by its response's UTC day; an
older row is dated by the UTC day its pull began. A day's reading therefore depends only on rows dated up to it, cut
at the record's availability cutoff. A row dated later never changes it, even one whose request began the day before.
Codex's cross-midnight case is a test: a nearer event's request starts 23:59:00Z, a farther event is read 23:59:20Z,
and the nearer response lands 00:00:05Z. Overlapping pulls and legacy rows have their own controls. If the next
meeting's row is missing or unusable that day, including an untrusted clock, the day has no reading. A later meeting
is never substituted.

**The session's own snapshot.** The three policy variables have a maximum age of 0 sessions. The record reads only the
as_of session's snapshot. If that snapshot is missing or unusable, the variables read stale and
`next_meeting.reason` says why. An older ladder is never shown in its place.

The 5-session change is taken inside one contract. The priced move is set against DFEDTARU only when FRED's
observation postdates the last decision taking effect: right after a meeting the ladder already prices the next one
while FRED still prints the old target.

**policy_response (policy-response/1)** is Neon's PRFD ("is the Fed put alive?") with only the legs Codex's triage
admitted first (GRID-COMPOSITE-TRIAGE-20261122): VIX, plus the front end (2-year change, path change). There are no
EMPS or news-tone legs. It is **descriptive**: front-end repricing beside equity stress does not identify a policy
response or its cause.

- **One window of closes.** `windows` gives each leg's endpoints as XNYS closes, and the block is `unknown` unless
  they agree:
  - VIX: its close.
  - 2-year: DGS2's end close, and its start exactly five XNYS sessions earlier. `ust_2y_change_5d` now spans exactly
    five sessions; a bond-market holiday carries the previous close, and nothing older is carried.
  - Kalshi: a snapshot is placed at the close before it only when every instant its quotes can have been read lies
    after that close and before the next open.
- **The decision record lines up as published.** For session d: VIX for d−1 arrives about 12Z on d; DGS2 for d−1
  about 22:02Z on d; the d snapshot is read before d opens. So every leg ends at the d−1 close. The provisional record
  at d's close does not have the d−1 DGS2 print yet, so it reads `unknown`.
- stress = VIX robust z.
- easing = −(z of ust_2y_change_5d + z of fed_path_change_5d) / 2.
- score = stress − easing.
- Labels:
  - `no_stress` when stress < 1.5;
  - otherwise `stress_front_end_eased` when easing ≥ 1.0;
  - `stress_front_end_not_eased` when easing ≤ 0;
  - `stress_front_end_partly_eased` in between.
- Equal weights and round thresholds, declared and never fitted.
- `controls` carries VIX-only and front-end-only readings.
- The block is `unknown` when any of these fails:
  - all three legs read `ok` with a finite z (not stale, no-baseline, zero-spread or missing);
  - the session's own next-meeting snapshot is usable;
  - the windows agree.
- `decision_use: none`: nothing reads it to decide, and it has no registered test (#1311). The desk brief prints it,
  labelled descriptive research only.

Read against griddb on 2026-11-23. Dry run, read-only session, nothing written.

| Record | Window (closes) | VIX | 2y 5-session | Path 5-session | Reading |
|---|---|---|---|---|---|
| 2026-11-13 | 11-05 → 11-12 | 18.70, z +0.7 | +40 bp | +11.1 bp | `no_stress` |
| 2026-11-19 | 11-11 → 11-18 | 24.56, z +3.2 | +7 bp | −0.6 bp | `stress_front_end_not_eased` |
| 2026-11-20 | 11-12 → 11-19 | 28.44, z +4.8 | −10 bp | −0.9 bp | `stress_front_end_partly_eased` |
| 2026-10-29 | — | 16.91 | −14 bp | stale | `unknown`: the session's own snapshot has no same-contract change |

- 11-11 is Veterans Day: NYSE open, no DGS2 print. The 11-19 window carries the 11-10 close.
- Coverage: 149 of the 160 sessions from 2026-04-07 to 2026-11-20 have a next-meeting reading, the same as before
  the stricter quote and contract checks. 107 of those snapshots were read pre-open. The rest were pulled after the
  open, mostly in October, when the pull drifted to 11–15Z. On those days the block reads `unknown`.
- Every stored KXFED row so far is a transaction-start row.

The 2026-11-23 05:30Z snapshot prices the 2026-12-09 meeting with the upper bound at 4.00%:

| | Hike | Hold | Cut |
|---|---|---|---|
| Point | 93.5% | 6% | 0.5% |
| Bounds within the quotes | 93–94% | — | 0–1% |

E = 4.241 (4.228–4.255). The record shows these odds only once DFEDTARU is pulled.

## Composite register (Neon and Codex proposals, 2026-11-22)

Where each proposed composite stands. A composite enters the record only through #1311: one at a time, inputs read
point in time with a maximum age, and `unknown` when a leg is missing. Live use needs a registered test.

| Composite | Source | Status |
|---|---|---|
| PRFD (Fed put) | Neon global levers | **Tracked**: `policy_response` + four variables, market-state/3 |
| SRLI (custody / auction stress) | Neon; Codex second ticket | Data path started: WMTSECL1 in the FRED pull (raw only). Composite not built; needs release-dated custody plus auction tenors |
| EMPS (energy → inflation pass-through) | Neon; Codex first ticket | Queued: oil / lagged-breakeven / real-yield baseline, then release-aligned EIA Gulf Coast ULSD. SCFI parked (rights) |
| ICBD (insider vs. CFO behaviour) | Neon; Codex paper-only | Queued: needs a Form 4 + 8-K event pipeline with filing clocks |
| DBFL, FWAS (natural gas only), GCIR, WPCI, CSVL | Neon | Queued in Codex's order. Inputs exist in part (WLCFLPCL, DTB3 since #1347) |
| SSSF (settlement squeeze) | Neon | Rejected as written: FTD balances carry no age or cohort |
| RSPI, HCDW, RDFM, CDDS, FDTP, PBWG, ODFC, ACPB | Antigravity composites branch | Held library code, #1341 (Codex HOLD: as_of does not filter inputs) |

Neon's uncommitted `global_levers.py` (branch `claude/global-machinery-levers-20261122`, never pushed) has three
problems:

- It reads the KXFED `value` column. Its "3% December cut odds" was the price of "above 4.25%", i.e. a second hike.
- It reads `obs_date <= as_of` with the latest pull, which is not known-at.
- It replaces `tests/test_global_levers.py`, which covers the existing `intelligence/global_levers.py`.

None of it is used here except the PRFD idea.
