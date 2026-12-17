# E2 v3 proposal: the forward D1 rule and decision log (v0)

Refs #1131 (item 5) and #1129. Owner approval to draft it: 2026-12-17 ("Yes, all four", relayed by the milestone
controller). Status: **PROPOSAL**. `approved_by` is `PENDING` in `evals/e2v3/rules.json` and in the
`evals/RELEASED.json` entry until the owner signs off after the independent review, as with E2 v2 (#1730).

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
7. **Sessions come from the caller.** The record holds the entry and exit dates from the calendar at D. The
   outcome is computed over the session list the caller passes, which must start at the entry date, end at the exit
   date and hold one session per horizon day. An unscheduled closure that moves the exit therefore fails loudly
   instead of shifting silently. Whether such an event should then be re-dated or counted `UNAVAILABLE` is the
   owner's call.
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
- A proposal, not activated:
  - released entry PENDING;
  - e2-v1 and e2-v2 unchanged;
  - the timer still runs e2-v1;
  - no ledger writer, no file opened, no `run`, no import of `analysis`, `ingestion` or `store` code.
- **Mutation testing:** 40 hand-planted bugs, all caught.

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

**For the owner, before W₀**
1. **Note 1, unscheduled closures.** A closure such as 2025-01-09 lands inside the +20 span of every event around
   it, and today `outcome()` raises for each one. Options:
   - (a) **Day +h is the h-th session actually held**, read from the calendar at the look, with the logged
     `exit_date` as the plan. The reviewer suggests this; **recommended**. It moves the exit by the closure and keeps
     the event.
   - (b) Make such events `UNAVAILABLE`. A single closure could then push a cell past the 10 % outcome limit by
     itself.

   Under (a), maturity (`matured_through`) would read the actual exit session, not the planned one. That is a change
   to `d1_outcome.py` and `d1_rule.py` once ruled.
2. **Note 4, acquisitions and delistings against the 10 % outcome limit.** Rule 8 says a company that stops trading
   is `UNAVAILABLE`, "reported apart from other outcome exclusions, by cause". This version reports each cause
   separately, but counts all of them toward §5.3's one 10 % outcome limit. D1-F2 (Items 1.01 and 2.01, which include
   M&A) could reach that limit on completed acquisitions alone. Which reading should hold:
   - (a) every `UNAVAILABLE` counts toward the limit (this version);
   - (b) stopped trading is reported apart and does not count toward it.
