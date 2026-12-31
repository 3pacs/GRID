# Desk brief (desk-brief/1)

Two private briefs per XNYS session, built from records the desk already keeps (3pacs/GRID#1164, milestone #15).
Code: `analysis/desk_brief.py` (clock, labels, rendering, the wording guard), `analysis/desk_brief_sources.py`
(read-only adapters), `config/desk_brief_sources.json` (the sources and each registration's look count),
`scripts/desk_brief.py` (CLI), `scripts/desk_brief_run.sh` with `deploy/systemd-user/grid-desk-brief-*` (timers,
not installed).

## What it is not

It computes no metric, ranks nothing and promotes nothing. It places, stages and simulates no order. A forward
trial's line is a count toward its one look ("unproven, n of N", from `analysis/desk_evidence.py`); the brief never
shows an interim hit rate, mean or P&L, whatever the trial's registration would allow. Outcomes in R appear only
from the paper record (D4, 3pacs/GRID#14), whose summary has already applied each registration's disclosure rule:
its `stats` block is null unless the registration allows interim display or the look is SPENT. The brief copies
`stats` only when present, never derives a mean or sign from counts, and does not show gross-only (pre-cost) stats.
Until the summary file exists, the post-close brief says it does not grade any call in R.

## Clock

| Brief | as-of (registered) | Timer |
|---|---|---|
| pre_open | 30 min before the session's open (09:00 ET on a regular day) | weekdays 09:01 America/New_York |
| post_close | 22:20 America/New_York on the session's day | weekdays 22:21 America/New_York |

22:20 ET is after the shadow graders (21:10-21:40 UTC), the evening text (22:05/23:35 UTC) and the 01:50 UTC
overnight plays and forecast grades. It is 03:20 UTC in winter and 02:20 UTC in summer, outside the Hermes window
(02:00-02:15 UTC).

Rules, each tested (`tests/test_desk_brief.py`):

- Every source states its own clock. A source whose clock is later than the as-of is `after_clock` and its figures
  are left out. A source with no readable clock is `unknown`. A naive timestamp is refused, never assumed UTC.
  Exception: `market_state_daily.computed_at`, a naive TIMESTAMP, is read as UTC only when the session's
  TimeZone is UTC.
- Ledger rows are counted only when their clock is at or before the as-of. A row with an unreadable clock is not
  counted, and the trial says so.
- Live endpoints (the Records page, the GEX site state) can only be read when the brief runs. A read up to 10
  minutes after the as-of is used, and the section states how late it was. A later read is `after_clock`, so a
  brief made by hand long after its clock loses them. That is why the timers use `Persistent=false`.
- A brief is written once: `<out>/<session>-<kind>.{json,md}`, folder 0700, files 0600. A rerun writes nothing.
  A run before the as-of refuses (exit 2). On a holiday morning the next session's clock is still ahead.
- A brief given `--as-of` by hand says "clock given by hand" at its top.

## Sources

| Section | Source | Read |
|---|---|---|
| Market state | `griddb.market_state_daily` (market-state/1, #1191); post-close also `griddb.market_state_provisional` (#1312, display only) | latest row computed before the as-of, read-only transaction. The writer computes a session's record the next evening, so post-close normally shows the previous session and pre-open the one before. Only an older record is a data problem. Post-close adds the session's provisional record (below). |
| Sectors | desk-state `desk-sector-state/1` (#1209): sqlite `desk_state` in `/data/agent-home/anikdang/desk-state-data/state.db`, opened `mode=ro` | the newest row computed before the as-of (`computed_at` must carry its offset; a hash or schema mismatch is not used): the row's own read sentence, each sector's group, phase, trend and trend against the market, the overnight rule's gate and the releases ahead, as written. The writer computes a close's row the next morning (about 06:45 UTC), so both briefs normally show the previous session; only an older row is a data problem. A row dated on a day the pinned XNYS calendar has no session for is not used and is a data problem (the writer takes its last session from its price files, and wrote one for 2026-12-25); days outside the pinned calendar are not judged. Folding it into the market-state record is #1417. The Fed/VIX observation dates and upcoming release dates must be real calendar dates in exact `YYYY-MM-DD` form. An observation after the row's `data_through` rejects that row; the reader reports the rejection and tries the next eligible row. Scheduled release dates may be after `data_through`; the row's claimed `computed_at` must still be at or before the brief cutoff. This checks the writer's stated clock, not independent announcement, ingestion, or availability of a release date. |
| Event calendar | pinned XNYS and factory-events parts (`analysis/factory_session_calendar.py`, forward parts #1293) | `FactoryEvents.known(day, as_of)` for 5 sessions. A day no part answers is printed as unknown, never quiet. Beside it: the market-state record's FRED release list (GDP, PCE, ...), which has no known-at; and, from a market-state/5 record, its rule-derived `flow_events` block (#1310). The block is computed at the record's session, which is earlier than the brief's. The flow-dates line names that session and lists dates from the brief's session to the record's session plus 14 days. The FOMC blackout state is re-derived for the brief's session from the meeting the record names (same rule; unknown once that meeting's window has passed). Any release list with no later date is listed as of the record, and is also a data problem. An older record reads "no flow_events block". From a market-state/7 record, the Treasury line gives the next borrowing-estimate and quarterly refunding days (day only; Treasury states no time). A kind with no date on or after the brief's session is a data problem; an older record has no Treasury line. |
| Session in prices | desk-state `desk-evening/1` files | the evening text for the session (post-close) or the one before (pre-open) |
| GEX lane records | gex-watch `/api/records` (gex-records/1) | every gex-signals trial, the factory slots' feature history, the shadow trader, GEX levels v1: counts and look status as published |
| Shadow ledgers | `fly-shadow` (X2 and amendments 1-3), `bounce-shadow`, `forecast-record`, `overnight-shadow` sqlite, opened `mode=ro` | the session's row (status, reason) and the rows that count toward the registered look |
| Selector, plays, trader | `selector-shadow`, `desk-state plays.db`, `gex-trader` | choices only (names, on/off, intents): no expected values, dollars or P&L |
| Source receipt | `/data/grid_ledgers/desk-receipts` (#1272) | the session's receipt: factory ledger and Sleuth leads row counts (leads are not findings), thesis log status |
| GEX site state | gex-watch `/api/state` | current GEX served or withheld, and why; a withheld reason other than the scheduled stop is a data problem |
| Desk health | desk-state `desk-health/1` files | the latest health line and its problems |
| Factory live slots | gex-signals `panel.json` `factory` block (panel-factory/1, read as live) and `signals.db` (`mode=ro`): `factory_fires`, `factory_feature_values` | slots registered of the family's k ("no slot registered (0 of 10)" while none is), feature history toward its 60 sessions, the session's feature values recorded and eligible; per slot: fired or the abstain reason at the clock, resolved fires of min_n. Only a slot in state `pass` whose `citable` is true is labelled citable. Collecting and look-owed slots read "unproven, n of N" (look_due: "the owner runs the one look"). A slot past its look and not citable reads its state in words ("passed, re-check owed", "passed, then lapsed", "failed its look"), never a plain pass. Any `panel-factory/N` version is read, keyed on `status`: `calendar_exhausted` reads "calendar ended <last_day>: nothing recorded since, nothing citable" and makes no slot citable; `no_tables`/`error` are data problems. Feature history is the block's own `z_history_have_min`, never a count of eligible values. |
| Paper record | D4 #14: `/data/agent-home/anikdang/desk-paper-data/summary.json` (desk-paper-summary/1, written by the paper-record job in 3pacs/gex) | the summary only, never its ledger: per module the look status and counts, and `stats` where the registration allows; LOOK DUE reads "the owner runs the registered look once (not a pass)", NO LOOK reads "description, not evidence"; `errors` and a summary older than 36 h are data problems. Post-close it ends with the desk loop's monthly measure (below). Not supplied until the file exists. Format agreed with its owner on 2026-11-21 (side-session note `paper-record-read-format-20261121.md`). |

### The desk loop's monthly measure (post-close only)

Milestone 15 names how the desk loop is measured, reported monthly: modules confirmed out of sample, their forward
record in R after costs against the null, and modules retired, with every result logged as strengthened, weakened or
unresolved for the thesis it tests. The post-close brief counts it from the paper record's summary, the file it
already reads, and adds it to the end of that section (`desk_measure` in `analysis/desk_brief_sources.py`).

| Line | Counted from the summary as |
|---|---|
| forward looks passed | a trade module whose registered look is SPENT with result PASS, whose source has not marked the pass as no longer citable, and whose record agrees with its source. This is the milestone's "confirmed out of sample" |
| modules retired | a look SPENT with result FAIL, or a PASS its source says is no longer citable (it keeps its stored PASS) |
| looks closed unresolved | a look SPENT with any other result, and any spent look whose record differs from its source: never passed or retired |
| results logged in the month | PASS reads strengthened, FAIL weakened, anything else unresolved; a lapsed pass and a look that differs from its source read unresolved |

- The first line gives each count for the session's month and, in brackets, to date. A look belongs to the UTC month
  of its own clock. The month is the session's, so the last brief of a month still reports that month.
- Counts and names only: no R appears in the measure's lines or facts for any module.
  A module still collecting adds nothing to the measure, whatever its registration lets the summary display.
- The module lines above the measure are written exactly as before; the measure only adds lines after them.
- `tests/test_desk_brief.py` holds a synthetic parity fixture that is byte-identical to one in the paper record's
  own tests (same hash, same expected counts), so the brief and the paper record's monthly readout cannot drift apart
  unnoticed.
- A queue-wide look (a module row with no trades) is named apart with how many candidates cleared and is never
  counted as a module. One whose record differs from its source keeps its place in that list, reads unresolved
  and says "source disputed; counts withheld" in place of the counts.
- While no look is spent the line reads 0 throughout and says "no look has been spent".
- It follows the section: a summary written after the brief's clock drops the measure with the rest.
- Not in it: runs that never reached the paper record (a factory run with no live slot), and session coverage.
- The lines avoid the words the optional wording may not use, so they do not cause the wording to be dropped.

The installed briefs run from a pinned checkout. They show the measure from the first brief written by a pinned
checkout that includes this change.

### Provisional market state (post-close only, display only, #1312)

The post-close brief runs before the session's decision record exists, which is written the next evening. So it
also reads the record `scripts/run_market_state.py --provisional` computed at the session's close
(`market_state_provisional`, `docs/reference/MARKET_STATE_RECORD.md`). It shows that record only when all of these hold:

- the brief is post-close;
- no decision record for the session was computed before the brief's clock;
- the provisional record was computed after the session's close and before the brief's clock;
- the record declares `provisional: true`, `decision_use: display_only` and the session's own date;
- its `availability_cutoff` is the session's close, so every input it read was held by then.

A row that breaks one of these is a data problem, not a line. No row (the timer is not installed) or no table (the
migration is not applied yet) is quiet.

How it is shown:
- Every line it adds starts with `PROVISIONAL (display only)` and comes after the decision record's lines.
  The first line names the cutoff (the close) and when the row was written, in minutes after the close.
- Its facts sit under their own `provisional` key. `record_date`, `notable` and `events` stay the decision
  record's, and the calendar section copies only the decision record's release list.
- The section's source names `market_state_provisional` when the record contributes.
- Pre-open briefs never read it.

Nothing that decides reads the provisional record (`tests/test_market_state_provisional_guard.py`).

Identifiers in ledger SQL come from the reviewed config, are checked against `[a-z_][a-z0-9_]*` and against the
table's own columns. Every value is a bound parameter. The config holds each registration's look count (`need`);
`null` where none is registered (selector/1, the plays table), shown as "registered count not supplied".

## Wording (optional)

`--narrate` (`DESK_BRIEF_NARRATE=1`) asks the local GPU model (llama.cpp `Qwen3.8-27B-Q4_K_M` on `gridz4:8080`,
as `selector-shadow` does) for 3-5 sentences about the deterministic text. The call does not go through
`llm.router`, whose chains can reach paid providers when `GRID_ALLOW_PAID_LLM` is set. Any host outside
`LOCAL_LLM_HOSTS` is refused before a request is made. The wording is dropped when any number in it is not in
the deterministic text (`ollama.number_grounding.check_numbers_grounded`, sign included) or when it uses a word that
states a finding (edge, proven, significant, recommend, ...). The brief is complete without it.

## Run by hand

```bash
cd <checkout>   # made under umask 022: the pinned calendars refuse group-writable files
/data/grid_v4/grid_venv-314/bin/python -B -m scripts.desk_brief run --kind post_close --session 2026-11-20 \
    --as-of "$(date -u +%Y-%m-%dT%H:%M:%S+00:00)" --dry-run
```

## Not yet

- The paper record job itself (D4, another session; not deployed): until it writes its summary the section reads not supplied.
- The thesis log (#1165) does not exist; the receipt records it as unknown and the brief repeats that.
- Codex's evidence-card adapters (#1204-#1224) render factory development results; the brief does not yet show
  development cards, only forward counts.
