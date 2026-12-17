# E2 v3 proposal: the forward D1 rule and decision log (v0)

Refs #1131 (item 5) and #1129. Owner approval to draft it: 2026-12-17 ("Yes, all four", relayed by the milestone
controller). Status: **PROPOSAL**. `approved_by` is `PENDING` in `evals/e2v3/rules.json` and in the
`evals/RELEASED.json` entry until the owner signs off after the independent review, as with E2 v2 (#1730). The owner
adopted the five open rulings on 2026-12-17 (see "Owner rulings" and the decision log below). Adopting them is not
the sign-off.

## What the contract asks

D0 contract §10.9 rule 8: the decisions at D go to an `e2-stream-v1` decision log, and "a versioned E2 rule computes
§5.3's statistic: top quintile minus declare-all, net of 10 bp per side, a block bootstrap by event week (rule 6)
and issuer (CIK), B 10 000, seed 20261107. The rule is reviewed code, fixed before W₀." §5.3 sets the one-sided
level (0.9875), the floors (200 top-quintile events, 60 event weeks), the 25 bp sensitivity and the economic
threshold. Rule 8 also sets the return basis, which "the E2 rule's reviewed code computes".

## What this version is

`evals/e2v3`, a sibling package released as e2-v3 (`evals/README.md`, "Keep an old version live next to a new
one"). `evals/e2` (e2-v1, the live scoreboard) and `evals/e2v2` are unchanged byte for byte; tests check both.

| Part | File | Contract |
|---|---|---|
| Decision record, parser, reader | `d1_stream.py` | rule 8 "E2"; rule 9's denominator |
| Return basis | `d1_outcome.py` | rule 8 "Return basis" |
| Cell statistic, bootstrap, checks | `d1_rule.py` | §5.3; rules 6, 7, 8 |
| Parameters, stream registration | `rules.json` | §5.3; rule 8 |

**Not activated, and not built here.** Each is a later step with its own approval:
- the writer that turns the universe run's decision lines into this log (a producer change, qualified under §10.7);
- an adapter and a ledger that read the live log (a later E2 version, then an owner activation);
- each cell's look trigger, registered by the owner before W₀ (rule 7);
- the frozen admission spec's forward entries (rule 10).

## Choices the reviewer and owner should check

1. **The bootstrap is a two-way cluster ("pigeonhole") bootstrap.** Weeks and issuers are crossed, not nested,
   so neither one-way scheme respects both. Each replicate resamples the cell's event weeks and its issuers
   independently, with replacement. An event's weight is (times its week was drawn) × (times its issuer was drawn).
   This is the standard bootstrap for two crossed cluster dimensions (Owen 2007; Menzel 2021).
   - Alternatives: clusters as the connected components of the week–issuer graph. That is valid but would collapse
     to a few huge components as issuers recur. Or one-way by week only, which ignores the issuer named in rule 8.
   - The draw order is fixed in `rules.json`: e2-v1's splitmix64 from seed 20261107, weeks first, then issuers;
     replicate b starts at draw b·(W+I).
2. **A replicate with no top-quintile weight sorts lowest.** Such a replicate has no statistic. Dropping it would
   bias the bound upward, so it is counted and placed below every finite value; it can only lower the bound. With
   60 or more event weeks it is rare; its count is reported.
3. **Costs fall on the stock leg only, both sides** (20 bp round trip at 10 bp, 50 bp at 25 bp). The sector ETF is
   §5.1's benchmark, not a traded hedge. Every event pays the same cost, so the cost cancels in the statistic. It
   counts in the top quintile's own mean, which the economic threshold reads.
4. **Issuer = the record's `issuer_cik`, which must be one of its `linked_ciks`.** With co-registrants, the writer
   should set it to the CIK that `security_master` holds for the linked security. That CIK is one per security, so
   one company stays one cluster whatever filers co-sign. This is a rule for the writer; the reader checks only that
   it is linked.
5. **Every class is logged** (read, outside, not eligible, input-excluded by kind), each with one record per
   horizon. A cell's input-exclusion share comes from the same log as its read events: read plus input-excluded is
   rule 9's denominator.
6. **Clocks.** `decided_at` must be D. A record logged before D, or at or after 09:30 New York time on the entry
   date, is refused and counted. The order cutoff before the opening auction is the order-latency rule's (§5.1), not
   E2's. The first record carrying an id stands, as in `e2-stream-v1`.
7. **Sessions come from the caller.** The record holds the entry and exit dates from the calendar at D, as the
   plan. The caller passes the sessions actually held (the calendar at the look). Day +h is the h-th of them after
   day 0 (owner ruling 1, below), so an unscheduled closure moves the exit and keeps the event.
8. **The stream's `prereg_sha256` is revision 10's signed body** (`abf712c4…`, from
   `docs/research/d0-contract-revision-10.applied.json`). §10.9 is the forward registration. The per-cell look
   triggers come later and are not part of the stream's pre-registration.
9. **No verdict.** The rule reports counts, means, the bound and six checks. `verdict` is always `null`: the look,
   its trigger and the §5.4 verdict belong to the contract.

## Tests (`tests/test_e2v3_d1_rule.py`, synthetic only)

- The parameters equal the signed contract text, and the prereg hash equals revision 10's.
- The return basis:
  - close over open;
  - a split or dividend inside the span, and on the entry or exit session;
  - equality with rule 5's daily-return chain;
  - missing bars, and stored bars that cannot be priced (`unreadable_bar`).
- The held sessions (owner rulings 1 and 2):
  - a closure inside the span, or on the planned entry, moves the exit, and a bar in a slot not held is never read;
  - a read event and an input-excluded event move into the same later look;
  - an outcome computed to the planned exit is refused, as is a look date that is not a held session;
  - a calendar that starts after day 0, or skips it, is refused;
  - every outcome cause carries its exit session.
- The record:
  - 29 malformed variants refused;
  - first id wins, malformed records quarantined;
  - D, and the 09:30 cutoff in winter and summer.
- The statistic:
  - hand-computed means and costs;
  - exclusion limits by denominator;
  - floors and event weeks.
- The bootstrap:
  - equal to a plain-loop reference across chunk sizes;
  - deterministic, and dependent on the seed;
  - an undefined replicate sorts lowest;
  - a clear effect passes, and a positive statistic with a bound at or below zero fails.
- The owner rulings: each cause of `UNAVAILABLE` counts toward the outcome limit (ruling 3), the absent controls are
  named in every result (ruling 4), and a missing SPY or sector-ETF bar is `missing_bar` (ruling 5).
- A proposal, not activated:
  - released entry PENDING;
  - e2-v1 and e2-v2 unchanged;
  - the timer still runs e2-v1;
  - no ledger writer, no file opened, no `run`, no import of `analysis`, `ingestion` or `store` code.
- **Mutation testing:** 65 hand-planted bugs, all caught.

No price, outcome, decision log or holdout was read.

## Review notes on #1766 (ACCEPT_WITH_NOTES, comment 7803305245)

The reviewer agreed all nine choices. Four of its six notes are made in this PR; two need the owner's ruling
before W₀.

**Made here**
- **Note 2, the issuer key.** Within a cell, one security (permanent id) must always carry the same `issuer_cik`,
  or `cell()` refuses the cell. A writer cannot split one company's cluster unseen.
- **Note 3, which excluded events enter a look.** `look_events(decisions, family, horizon, matured_through)` picks
  the cell's events of every class whose exit session is on or before `matured_through`: the last exit session whose
  first scheduled capture after 20:00 New York time has run by the look (rule 7's maturity clock). `cell()` takes
  `matured_through` and refuses any event past it. So an input-excluded event enters rule 9's denominator on the same
  day as a read event with the same exit.
- **Note 5, a bad stored bar.** A stored bar that cannot be priced (no entry open, a non-positive price or split
  factor, a negative dividend, a value that is not a finite decimal) makes the horizon `UNAVAILABLE` with cause
  `unreadable_bar`, counted apart like every cause. It no longer raises and stops the cell's one look. The first
  stored version is the one used and is never replaced (rule 8), so it cannot be priced later either.
- **Note 6, §5.1's controls.**
  - (a) The declare-all baseline is the statistic's own.
  - The reversal mirror (the direction variant's control) is reported on every cell as `reversal_mirror`, with
    `judged: false`.
  - (b) The ±60-session placebo needs the same issuers' returns on shifted dates, and (c) the shuffled-relationship
    control needs the card links. Neither is in this rule. **Proposed:** a second rule, `d1.controls.v1`, in the E2
    version that wires the adapter, before W₀. The owner should confirm where they are computed.

**Notes 1 and 4** went to the owner; both are settled by the rulings below.

## Owner rulings (2026-12-17)

The owner adopted all five open rulings ("yes all 5", typed in the milestone controller session and relayed by it).
`rules.json` records each one where the rule reads it; `approved_by` stays `PENDING`.

1. **Unscheduled market closures (note 1).** Day +h is the h-th session actually held: sessions that happened are
   counted, calendar slots never are.
   - `d1_outcome.held_span` takes the first h held sessions after day 0 from the sessions the caller passes (the
     calendar at the look). Each `Outcome` carries the `exit_session` it was computed to.
   - `d1_rule.look_events` and `cell` take the same held sessions and date every event's exit from them.
     `matured_through` must be a held session. `cell` refuses an outcome computed to any other exit.
   - The logged `entry_date` and `exit_date` stay as the plan at D. `counts.exit_moved_from_plan` reports how many
     of a look's events moved.
2. **Input-excluded events (note 3).** They count in the same look their outcome would have been read in, dated
   from day 0. Every class goes through the one held-exit clock above, so an input-excluded event moves with a read
   event of the same day 0.
3. **Acquired or delisted companies (note 4).** Unchanged from §10.9 rule 8: an `UNAVAILABLE` outcome exclusion,
   reported apart by cause. As outcome exclusions they count toward §5.3's 10 % outcome limit with every other
   cause. `rules.json` lists the causes counted (`outcome_exclusions.causes_counted_toward_limit`), and `cell`
   refuses an unknown cause.
4. **Placebo and shuffled controls (note 6).** They come later as a separate rule, `d1.controls.v1`, which must be
   registered before W₀. e2-v3 states that they are absent and that this is a known gap: `rules.json`'s `known_gaps`,
   repeated in every cell result.
5. **Missing SPY or sector-ETF bars (the re-check's first note).** Kept as written: such a bar makes the horizon
   `UNAVAILABLE` (`missing_bar`). Bars are retried until the look, and the morning check flags the gaps. Both happen
   outside this rule.

**Still for the later version that reads the live log** (the re-check's second note, and the third review's
second note):
- Its adapter computes `matured_through` by rule 7's capture clock, the same rule as the look trigger.
- It passes the held sessions from the exchange calendar at the look, never the dates of stored bars. Otherwise a
  missing bar would turn into a moved exit, and undo ruling 5.

## Third review (ACCEPT_WITH_NOTES at d7c51ca2, comment 7814776393)

- **Note 1, made:** each `UNAVAILABLE` cause (`missing_bar`, `unreadable_bar` and each stopped-trading cause)
  carries its `exit_session`, and the tests now pin this.
- **Note 2, made:** day 0 is always a regular session (§5.1), so `held_span` and `held_exit` require it among the held
  sessions. A calendar that starts after day 0, or skips it, is refused instead of shifting every exit unseen.
- **Note 3:** the code counts stopped trading toward the 10 % outcome limit (ruling 3, as the controller confirmed
  from §10.9 rule 8). The owner's sign-off should say so explicitly.

## Decision log

| Date | Decision | By | Where |
|---|---|---|---|
| 2026-12-17 | Draft E2 for the D1 rule as a proposal; `approved_by` `PENDING`, nothing activated | Anik (owner), "Yes, all four", relayed by the milestone controller | this document; GRID #1766 |
| 2026-12-17 | Independent review: ACCEPT_WITH_NOTES (six notes; four made, two to the owner) | standing reviewer | #1766 comment 7803305245 |
| 2026-12-17 | Re-check: ACCEPT_WITH_NOTES (two notes for later) | standing reviewer | #1766 comment 7803851850 |
| 2026-12-17 | **The five open rulings adopted** (closures; input-excluded looks; acquired or delisted; controls as `d1.controls.v1`; benchmark bars as written). Not the sign-off: `approved_by` stays `PENDING` | Anik (owner), "yes all 5", typed in the milestone controller session | "Owner rulings" above; `evals/e2v3/rules.json` `owner_rulings` |
| 2026-12-17 | **Signed off** at the reviewed head e453b645 (the standing reviewer's ACCEPT, comment 7815422333), with ruling 3 read as: "a company that stops trading (acquired, delisted, unknown) is an UNAVAILABLE outcome exclusion, counted toward the cell's 10 % outcome limit and reported apart by cause". Not activated | Anik (owner), "Yes, sign e453b645", typed in the milestone controller session | `approved_by` in `evals/e2v3/rules.json` and the `evals/RELEASED.json` entry |
