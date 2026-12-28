# GEX-levels v1: why sessions were excluded from 2026-11-12, and what was decided

Operational note, 2026-12-08. Not an amendment: the pre-registration
(`gex-levels-v1-preregistration.md` at `4e6bc21b`), the pinned code (`07e1fc16`), the thresholds
and every record already written are unchanged.

## What was read

Pre-open records only, and of each only `session_date`, `excluded`, `exclusion_reason`,
`chain.snap_date`, `p0.price` and `ref_mismatch_pct`. No post-close record was opened for this
note. `options_capture_batches` for SPY (start time, writer, provider, spot). Read on grid-svr,
2026-12-08 and 12-09 UTC, read-only.

## Counts on 2026-12-08

- 53 pre-open records: 52 sessions and one `market_closed` day.
- 42 valid sessions of the 60 the evaluation needs.
- 10 excluded sessions (19.2% of 52): 9 `ref_mismatch`, 1 `stale_chain`.
- At the 30th session (2026-11-05) the count was 0 excluded. The first exclusion is 2026-11-12;
  the rate first went above 10% on 2026-11-20.

## Cause

The pre-open run takes the newest SPY chain created before it, and the engine takes its spot
from `options_daily_signals.spot_price` for that chain's day, which every capture of the day
overwrites. So the spot is the last capture's. The cross-check compares it with the previous
regular-session close.

| Chain days | Provider | Last SPY capture of the day (New York) | Its spot | Excluded sessions |
|---|---|---|---|---|
| to 2026-11-06 | Yahoo | after the close | the regular close (mismatch 0.000%) | none |
| 2026-11-09, 11-10 | not recorded on every batch | 18:51, 18:17 | not checked | none |
| 2026-11-11 to 11-19 | Cboe | 17:06 to 18:56 | an after-hours price | 11-12, 11-16, 11-18, 11-19, 11-20 |
| 2026-11-20 | none (Cboe answered 403 all session) | no chain | | 11-23 (`stale_chain`) |
| from 2026-11-23 | Schwab | 14:23 to 15:33 (12:43 on the 11-27 half day) | a mid-afternoon price | 11-24, 11-25, 11-30, 12-07 |

| Session | Reason | Chain day | Mismatch | Last SPY batch of the chain day |
|---|---|---|---|---|
| 2026-11-12 | `ref_mismatch` | 11-11 | 0.4% | 18:56, smart_scheduler, cboe |
| 2026-11-16 | `ref_mismatch` | 11-13 | 0.7% | 18:45, smart_scheduler, cboe |
| 2026-11-18 | `ref_mismatch` | 11-17 | 0.8% | 18:32, smart_scheduler, cboe |
| 2026-11-19 | `ref_mismatch` | 11-18 | 0.4% | 18:43, smart_scheduler, cboe |
| 2026-11-20 | `ref_mismatch` | 11-19 | 0.3% | 17:06, daily_scheduler, cboe |
| 2026-11-23 | `stale_chain` | 11-19 | | (no capture on 11-20) |
| 2026-11-24 | `ref_mismatch` | 11-23 | 0.3% | 15:28, oracle_forward, schwab |
| 2026-11-25 | `ref_mismatch` | 11-24 | 0.3% | 15:12, smart_scheduler, schwab |
| 2026-11-30 | `ref_mismatch` | 11-27 | 0.3% | 12:43, oracle_forward, schwab |
| 2026-12-07 | `ref_mismatch` | 12-04 | 0.3% | 15:25, oracle_forward, schwab |

The mismatch column is the record's `ref_mismatch_pct` rounded to one decimal of a percent.

The trial's code did what it was registered to do each time. A shared input changed under it
twice: the provider of the SPY chain, and with it what the day's last capture is.

How late is late enough, from 23 sessions (chain days 2026-11-02 to 12-07, in-session captures
only, each against the previous close the next pre-open record carries):

| Capture time (New York) | Captures | More than 0.25% from that day's close |
|---|---|---|
| 15:50 to 16:00 | 3 | 0 |
| 15:40 to 15:50 | 7 | 0 |
| 15:20 to 15:40 | 11 | 2 |
| 15:00 to 15:20 | 34 | 8 |
| 14:00 to 15:00 | 34 | 9 |
| 12:00 to 14:00 | 73 | 36 |
| before 12:00 | 108 | 63 |

## The stop rule

"If more than 10% of sessions are excluded (not counting `market_closed`) by the 30th session, v1
stops and the problem is fixed in a v2 with a new start date."

At the 30th session 0 were excluded, so the rule as written was not met. The rate passed 10%
eleven sessions later, at the 41st (5 of 41).

## Decision

Anik, 2026-12-08: "Yes, keep v1". v1 keeps running to 60 valid sessions. The 42 valid sessions
stay. The 10 excluded sessions stay excluded with their recorded reasons.

## What changes, and what does not

- Source only, in this pull request: `scripts/run_options_closing.py` and the
  `grid-options-closing` unit templates, one Schwab capture of SPY six minutes before the cash
  close (`deploy/systemd/README.md`). After-close capture is not restored: under Schwab a price
  after the close cannot be dated to the regular session, and under Cboe the evening capture was
  the cause of five of these exclusions.
- Nothing is installed by the merge. Installing the timer is the owner's step.
- Until it is installed, a session is still excluded whenever SPY's close is more than 0.25%
  from the previous day's last capture. Those exclusions are the registered rule working.
- Once it is installed, a session is excluded for this reason only when SPY moves more than
  0.25% in the last six minutes, or when the closing capture is held or fails and an earlier one
  is the last.
- Not decided here: whether a later version should take its spot from a source that does not
  move with the capture schedule.

## When the closing capture is activated (the owner's ruling, 2026-12-09)

Ruled by the trial's owner on 2026-12-09, typed in the session that prepared
GRID#1589. Asked whether v1 starts the near-close capture or keeps the
afternoon input: "Start near-close". Asked whether sessions under the new input
count toward v1's 60 valid sessions or start their own count: "Count toward the
60".

The ruling decides how the log is read once the capture runs. It installs
nothing. Until the `grid-options-closing` units are installed, every session
stays on the input it has now.

- **What changes.** The capture writes the session's `options_daily_signals`
  row with SPY's spot at about 15:54 New York. When the next pre-open is shown
  to have read that row, its reference is that spot, where before it was the
  spot of whichever capture ran last that afternoon (14:23 to 15:33 New York
  since 2026-11-23). This follows from the input a pre-open is observed to have
  read, not from the timer: an installed schedule, or a capture that ran, does
  not show what a later pre-open read.
- **What does not.** The registration, the pinned code (`07e1fc16`), the
  0.25% rule, the 60-session evaluation and every record already written. No
  earlier exclusion is recalculated or reclassified.
- **One trial.** v1 continues across the change as one trial. A valid session
  counts toward the 60 whichever input it had. The evaluation is the registered
  one, at 60 valid sessions.
- **How the input is reported** (Codex's wording, adopted 2026-12-09; it
  replaces an earlier paragraph here that promised a label for every session):

  > Each session counts toward the registered 60 under the existing rules.
  > Report the input as near-close or other only when a captured batch or a
  > contemporaneous read receipt identifies the actual reference row used at
  > the decision time. If the row cannot be linked uniquely, label it unknown;
  > do not infer the label from date, schedule, latest batch, or missing
  > evidence. Show the registered aggregate and separate near-close, other, and
  > unknown counts and results when reportable, with dates and counts. Unknown
  > is a reporting label, not a new exclusion. No historical recomputation and
  > no change to registered code.

- **Why a label cannot be promised.** The daily row stores no batch id, and it
  is one mutable row: it shows its last write, not the write a pre-open read. A
  batch has its own id and times, and that alone does not say which batch wrote
  the row the pre-open read. "The latest batch that day" is a guess: a writer
  that is not a capture can change the row, and a late batch does not always
  write it.
- **What counts as a link** (Codex's wording, adopted 2026-12-10; it replaces a
  rule written here on 2026-12-09 that took a write-time and spot match for a
  link):

  > A timestamp and spot match can identify a candidate capture, but does not
  > establish the exact input read at decision time. Without a contemporaneous
  > receipt identifying the reference row and its attributable batch, or a
  > preserved decision-time row with verifiable batch lineage, report the
  > source as unknown. December 8 is a unique candidate, not an exact link;
  > November 19 is ambiguous. Both are unknown absent decision-time proof.
  > Unknown is a reporting label only; it changes neither eligibility nor the
  > registered aggregate.

  So a label needs one of two things. A *receipt*: written at the decision
  time, naming the reference row that was read and the batch that wrote it. Or
  a *preserved row*: the row as it stood at the decision time, kept with a
  batch lineage that can be checked. Neither exists today. The pinned code
  is not changed, and its pre-open record names the chain's day, not the row's
  write or a batch. Nothing keeps the row. Until one exists, every session is reported as unknown, the sessions after this
  capture is installed included. Building either is a separate change with its
  own review. This PR builds neither.
- **Why the match is not enough.** The row found at reporting is the row as it
  is then. A write-time and spot match finds the capture that plausibly wrote
  it last. It does not show that the pre-open read that write:
  1. A later capture can overwrite the row with the same spot after the
     decision. Its time can still fall before a nominal pre-open time when the
     run actually started earlier.
  2. A writer that is not a capture can leave the same spot and the same time.

  Even with the actual run time known, the row's provenance at that moment is
  not kept anywhere.
- **The live sessions, by this standard** (metadata read on 2026-12-09,
  read-only: batch counts, writers and times, no price printed and no outcome
  read. Nothing was read again for this revision):
  - *A unique candidate, not an exact link.* SPY, session 2026-12-08: 9
    batches. One completed 1 ms after the row's `created_at` and carries the
    row's spot; it is the day's last batch, writer `smart_scheduler`, provider
    `schwab`. Reported as unknown. The same for each of the 12 sessions from
    2026-11-23 to 2026-12-09: one such candidate, 1 to 2 ms after the row's
    write, and unknown.
  - *Ambiguous.* SPY, session 2026-11-19: 22 batches. The write time names one
    batch (writer `gem`, about 10:00 New York) and the value names a different
    one. The same for 2026-11-16 to 11-18. Unknown.
- **Two worked examples, made up** (no database was read for them; they are
  not a claim that either sequence has happened. Session `D`, its pre-open on
  the next session day, times `t1 < t2 < t3 < t4`, spots written as letters):
  - *A positive receipt.*
    - `t1`: the closing capture's transaction begins. Its batch `B7`
      (`capture_source` `options_closing`) completes 1 ms later. The row is
      written: `created_at` `t1`, spot `p`.
    - `t2`: the pre-open reads the row, and a receipt is written at that
      moment: ticker SPY, session `D`, the row's `created_at` `t1`, spot `p`,
      batch `B7`, read at `t2`.
    - At reporting: the receipt names the row and `B7`, and `B7`'s own record
      agrees with it (completed 1 ms after `t1`, spot `p`, `options_closing`).
      Reported as near-close. Had the receipt named a `smart_scheduler` batch,
      it would be reported as other. What the row holds at reporting does not
      enter into it.
  - *A same-spot overwrite.*
    - `t1`: batch `A3` (`capture_source` `smart_scheduler`) writes the row:
      `created_at` `t1`, spot `p`.
    - `t2`: the pre-open actually runs and reads the row `A3` wrote. No
      receipt is written.
    - `t3`: capture `B9` writes the same row. The spot is still `p`; other
      stored values changed, so `created_at` becomes `t3`. `B9` completes 1 ms
      later.
    - `t4`: the nominal pre-open time.
    - At reporting: exactly one batch, `B9`, completed within a second of the
      row's `created_at` and carries spot `p`, and that `created_at` is before
      `t4`. The 2026-12-09 rule would have called this a link to `B9`. The
      pre-open read `A3`'s write. By the standard above there is no receipt
      and no preserved row, so the session is reported as unknown, which is
      the only true answer available.
- **Where the label is made.** At reporting, from a receipt or a preserved row,
  by the standard above. The pinned code does not know the label and is not
  changed to learn it.
- **What is recorded here.** The first session date written by `options_closing`,
  on the day it happens.
- **Against advice, on the record.** Codex advised a separately labelled
  prospective near-close cohort with no pooling (lane `codex-alien`,
  GEX-176-9FBB8A9E-GRID-1589-68E5741B-SCOPED-CLEAR-20261209). The owner ruled
  that the sessions count toward the one 60. How the input is reported is
  Codex's wording above, which the owner's ruling leaves room for.
  No historical recomputation, as Codex also said.

## The decision-time read receipt (built 2026-12-11; not installed)

The owner asked for the receipt on 2026-12-11 ("build the decision-time
receipt"), after the closing capture was installed and its timer enabled that
morning (06:08Z, by the owner). This section says what was built. It changes
nothing above: the standard is still Codex's two paragraphs, and every session
is still reported as unknown until a receipt for that session exists.

- **What it is.** `scripts/run_gex_levels_read_receipt.py`, with
  `grid-gex-levels-read-receipt` unit templates (`deploy/systemd/README.md`).
  One read-only run each weekday at 08:43 New York, two minutes before the
  trial's cron line starts the pre-open.
- **What it does not touch.** The pinned code (`07e1fc16`), the cron line, the
  log, the vault mirror and the registration. It never takes the trial's lock.
  From the pre-open's new log line it keeps `session_date`, `run_at`,
  `chain.snap_date`, `code_sha`, the two exclusion fields and one yes/no (below);
  from the database, version ids, a write time and batch metadata. No price,
  level or outcome is stored.
- **How it identifies the reference row.** The pinned engine reads one row:
  `options_daily_signals` for SPY and the chain's day (`_get_spot`). The runner
  reads that row's version before the pre-open starts and again after its
  record is written. The version is the row's `xmin`, the id of the transaction
  that wrote it. Any write of the row, even one that changes no value, gives it
  a new `xmin`. So the same `xmin` in both reads means no other version was
  committed in between. The pre-open's own `run_at` must fall between the two
  reads. That says what the row was while the pre-open ran. Whether the
  pre-open read it is the next point.
- **How it knows the pre-open read a reference at all** (Codex's hold of
  2026-12-11 on the first draft, which linked on the row and batch alone). The
  pinned pre-open records its chain before its stale-chain gate and returns
  there without calling the engine; the engine can also fail before it has a
  spot. The log already holds one such record (a `stale_chain` exclusion with a
  chain and no engine result). So the runner takes one yes/no from the record:
  yes only when the pinned release wrote it, its exit is not one that comes
  before the reference (`market_closed`, `late_preopen`, `no_chain`,
  `stale_chain`, `engine_unavailable`), and its engine result is available with
  a finite reference above zero. `ref_mismatch` and `data_unavailable` come
  after the reference and do not undo the read. Anything missing or
  unrecognised is a no, and the receipt's status is `NO_MEASURED_REFERENCE`.
  The reference itself is never copied.
- **How it names the attributable batch.** The puller registers a capture batch
  and writes the daily row in one transaction, so that batch's `xmin` is the
  row's. Batches cannot be updated or deleted. The receipt names the batch of
  SPY and that day whose `xmin` equals the row's. This is evidence for the
  puller's write path as it is now, not a general lineage key. On 2026-12-11 this held for
  each of the seven SPY rows from 2026-12-02 to 12-10: exactly one batch shared
  the row's transaction, and the row's own `wing_iv_metadata` named the same
  batch (metadata read read-only; no price read). That is a check of the
  mechanism, not a receipt for those sessions: no bracket was open when their
  pre-opens ran, so they stay unknown.
- **The label.** Only a receipt with status `LINKED` gives one: near-close when
  the linked batch's writer is `options_closing`, other for any other writer.
  Every other status is unknown with its reason: the row was written between
  the two reads (`CHANGED`), the version was written by something that
  registered no batch (`NO_BATCH`), and so on (the runner's docstring lists
  them). A session with no receipt, or with two, is unknown.
- **The label holds only for the line the trial uses.** The pinned release
  pairs a session with the last pre-open line for its date. If a second
  pre-open line for a session is appended later, the trial uses that one, and
  the earlier receipt no longer describes the trial's record. So a report must
  check, each time, that the receipt's line (its offset and SHA-256) is still
  the last pre-open line for that date in the log. If it is not, or the log
  cannot be read, the session is unknown. `session_labels()` does this and is
  the only label a report may use.
- **The label holds only while the whole log verifies.** A line can sit where
  it sat and hash as it hashed while an older line of the log has been changed.
  So the same single read of the log that finds each session's line is first
  verified the way the pinned release verifies its own log
  (`storage.verify_chain`): the first record carries the registration's
  SHA-256, and every record carries the SHA-256 of the line before it. If any
  record fails, or the log ends in an unfinished line, every session is
  unknown until the log verifies again. The check has not been run on the live
  log; `--check` and `--verify` print its yes/no at install.
- **The two worked examples above, by this runner.** *A positive receipt*: the
  version is the same in both reads and `B7` shares its transaction: `LINKED`,
  near-close. *A same-spot overwrite*: `A3` wrote the version the pre-open
  read, `B9` writes the row afterwards with the same spot. If `B9`'s write lands
  inside the bracket the two reads differ: `CHANGED`, unknown. If it lands after
  the bracket closed, the receipt already names `A3`: other, which is what the
  pre-open read. What the row holds at reporting does not enter into it.
  `tests/test_gex_levels_read_receipt.py` runs both.
- **Nothing is filled in afterwards.** A session whose pre-open ran without the
  runner has no receipt and stays unknown. The 55 pre-opens recorded to 2026-12-10, and
  every session until the units are installed, are unknown.
- **Not done here.** Nothing is installed by the merge; installing the timer is
  the owner's step. No report reads the receipts yet: wiring the near-close,
  other and unknown counts into the daily facts file is a separate change.
- **Still recorded here when it happens.** The first session date written by
  `options_closing`, and the first session with a `LINKED` receipt.

## The closing capture's first scheduled run (2026-12-11)

The capture's timer fired at 20:54:00Z and the run was SKIPPED
(`schwab_recent_rate_limit`, no rows, exit 0): another Schwab client had been
refused at 20:45:15Z, and the shared ledger then held every writer for ten
minutes after a 429 (two minutes since 2026-12-12). So this run published no closing capture, and no session has been
written by `options_closing` yet. What the 2026-12-14 pre-open reads remains
unknown until observed and linked by a decision-time receipt.

The runner was changed the same day to wait for a hold that ends inside its
window (`scripts/run_options_closing.py`, "Waiting out the ledger's 429 hold").
That changes when its one request is sent. It does not change what any reader
does, and it touches nothing in the registration, the pinned code or the log.
The first session date written by `options_closing` is recorded in the
next section.

## First closing capture and first linked receipt (recorded 2026-12-22)

Read on grid-svr on 2026-12-22, read-only: the SPY rows of
`options_capture_batches` from 2026-12-14 on, and the read-receipt file
(`GRID_GEX_LEVELS_READ_RECEIPTS`, seven receipts, 2026-12-14 to 2026-12-22).
The service journal no longer reaches back before 2026-12-18, so the batch
table is the record for the earlier days.

- **First session written by `options_closing`: 2026-12-14.** Its batch
  completed at 20:54:18Z. It has written one batch on every session since
  (2026-12-15, 16, 17, 18 and 21, each completed at 20:54:18Z); 2026-12-22's
  run is still to come when this is written.
- **First session with a `LINKED` receipt: 2026-12-14.** That pre-open read the
  2026-12-11 chain, from a `smart_scheduler` batch (19:57:20Z), because the
  2026-12-11 closing run was skipped (section above). All seven receipts so far
  are `LINKED`.
- **First pre-open that read an `options_closing` batch: 2026-12-17** (the
  2026-12-16 chain). On the two days before, a later writer published after the
  closing capture and its row is the one the next pre-open read: on 2026-12-14
  an `oracle_forward` batch at 20:54:31Z (13 seconds later; the 2026-12-15
  pre-open was then excluded, `ref_mismatch`), and on 2026-12-15 a
  `smart_scheduler` batch at 20:58:18Z (the 2026-12-16 pre-open was not
  excluded). From 2026-12-16 on, `options_closing` is the last SPY batch of the
  day.
- **Exclusions with a linked closing row.** The 2026-12-18 pre-open read the
  2026-12-17 `options_closing` batch and was still excluded, `ref_mismatch`. So
  a linked closing capture does not by itself end the mismatches this note is
  about; the receipt shows which row was read, not that the reference matched.

Nothing here changes the registration, the pinned code (`07e1fc16`) or the log.

