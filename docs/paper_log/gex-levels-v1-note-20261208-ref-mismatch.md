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

- **What changes.** From the first session whose `options_daily_signals` row is
  written by the `options_closing` capture, the reference this log reads at the
  next pre-open is SPY's spot at about 15:54 New York. Before that it was the
  spot of whichever capture ran last that afternoon (14:23 to 15:33 New York
  since 2026-11-23).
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

- **Why a label cannot be promised.** The daily row stores no batch id. A batch
  has its own id and times, and that alone does not say which batch wrote the
  row the pre-open read. "The latest batch that day" is a guess: a writer that
  is not a capture can change the row, and a late batch does not always write
  it.
- **What counts as a link today.** No read receipt is written at the pre-open:
  the pinned code writes none and is not changed. So the only link is a
  captured batch, and it holds only when two independent facts name the same
  one batch of that ticker and session:
  1. *Write time.* The row's `created_at` is the start of the transaction that
     last changed it. A capture samples its batch's `capture_completed_at` as
     the first statement of that same transaction. So the batch completed at or
     after `created_at` and less than one second after it.
  2. *Value.* The row's `spot_price` equals that batch's `spot_price`.

  Exactly one batch meeting both, and a `created_at` before the next pre-open:
  linked, and the label is "near-close" when that batch's `capture_source` is
  `options_closing`, "other" when it is anything else. No batch, more than one,
  or the two facts naming different batches: "unknown".
- **Two controls, metadata only** (read-only on the live database, 2026-12-09;
  batch counts, writers and times, no price printed and no outcome read):
  - *Exact link.* SPY, session 2026-12-08: 9 batches. One completed 1 ms after
    the row's `created_at` and carries the row's spot; it is the day's last
    batch, writer `smart_scheduler`, provider `schwab`. Linked: "other". The
    same holds for all 12 sessions from 2026-11-23 to 2026-12-09, each with one
    such batch, 1 to 2 ms after the row's write.
  - *No unique link.* SPY, session 2026-11-19: 22 batches. The write time names
    one batch (writer `gem`, about 10:00 New York) and the value names a
    different one. The same for 2026-11-16 to 11-18. The row's `created_at`
    did not follow its last change then. "Unknown", although the date alone
    would say "other".
- **Where the label is made.** At reporting, from the batches, by the rule
  above. The pinned code does not know the label and is not changed to learn it.
- **What is recorded here.** The first session date written by `options_closing`,
  on the day it happens.
- **Against advice, on the record.** Codex advised a separately labelled
  prospective near-close cohort with no pooling (lane `codex-alien`,
  GEX-176-9FBB8A9E-GRID-1589-68E5741B-SCOPED-CLEAR-20261209). The owner ruled
  that the sessions count toward the one 60. How the input is reported is
  Codex's wording above, which the owner's ruling leaves room for.
  No historical recomputation, as Codex also said.
