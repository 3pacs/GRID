# E2 v3 (proposal): the forward D1 rule and decision log

D0 research contract §10.9 rule 8: "The decisions at D are written to an `e2-stream-v1` decision log. A versioned
E2 rule computes §5.3's statistic: top quintile minus declare-all, net of 10 bp per side, a block bootstrap by event
week (rule 6) and issuer (CIK), B 10 000, seed 20261107. The rule is reviewed code, fixed before W₀." This package is
that version, as a **proposal**. Proposal: `docs/research/e2-d1-rule-proposal-v0.md`.

## Status

- `rules.json` says `status: PROPOSAL` and `approved_by: PENDING`. The owner signs it off after the independent
  review, as with E2 v2. The sign-off updates `approved_by` here and in `evals/RELEASED.json`, which is a new
  manifest before merge.
- The owner adopted five rulings on 2026-12-17 (`rules.json` `owner_rulings`; the proposal doc's decision log).
  That is not the sign-off.
- **Nothing is activated.** No ledger writer, no `run` command, no file opened or written, no timer, no adapter
  wired. `evals/e2` stays e2-v1 (the live `grid-e2-scoreboard` job) and `evals/e2v2` stays e2-v2, byte for byte.
- It reads no price, no outcome and no log. The functions take records and bars as arguments; tests use synthetic
  data only.

## What it holds

| File | What |
|---|---|
| `d1_stream.py` | The `e2-stream-v1` record of a decision at D (one per event and horizon), its parser and a reader over a verified, run-bounded view. |
| `d1_outcome.py` | Rule 8's return basis: total return from the entry open to the exit close on raw bars, splits and cash dividends by ex-date. |
| `d1_rule.py` | `d1.top_minus_declare_all.v1`: one cell's counts, means, two-way cluster bootstrap bound and checks. |
| `rules.json` | The rule's parameters and the `d1_forward_v1` stream registration. |

## The decision record

One `prediction` record per event and horizon (`+5`, `+20`), id `d1_forward_v1:<accession>:+<h>`, under the header
`{"kind": "header", "format": "e2-stream-v1", "stream": "d1_forward_v1", "prereg_sha256": <revision 10 body>}`.

- **Every class is logged**, not only read events, so a cell's input exclusions come from the same log as its read
  events (rule 9's denominator, read plus input-excluded). Class and kind names are `analysis/d1_forward_universe.py`'s
  (copied; a test keeps them equal).
- **A read event's call** carries `side` (sign of the day-0 move), `strength`, `quintile` (from the window-open
  receipt's breakpoints, named by `breakpoints_sha256`), `issuer_cik`, `linked_ciks`, `sector_etf` and
  `median_dollar_volume`.
- **Clocks.** `decided_at` must be D (20:00 New York time on day 0). A record logged before D, or at or after 09:30
  New York time on the entry date, is refused and counted. The first record carrying an id is the decision, even if
  malformed (then quarantined); a later record re-using the id is ignored.

## The return

**Sessions.** Day +h is the h-th session actually held after day 0 (owner ruling 1): sessions that happened are
counted, calendar slots never are. The caller passes the sessions held: the exchange calendar at the look, never
the dates of stored bars, from day 0 or earlier. A calendar without day 0 is refused. The logged
`entry_date` and `exit_date` are the plan at D. An unscheduled closure moves the exit and keeps the event. Each
outcome carries the `exit_session` it was computed to.

Holding one share bought at the entry open: for each later session through the exit, multiply the shares by that
day's split factor, then reinvest that day's cash dividend at its close. Return = shares × exit close / entry open − 1.
A split or dividend on the entry session is already in the open and is not counted. This equals rule 5's daily-return
chain (a test checks it). Decimal arithmetic, 34 digits. A missing bar makes the horizon `UNAVAILABLE`
(`missing_bar`). A stored bar that cannot be priced (no entry open, a non-positive price or split factor, a negative
dividend) is `UNAVAILABLE` as `unreadable_bar`: the first stored version is never replaced, and one bad bar must not
stop the cell's one look. A company that stopped trading is `UNAVAILABLE` with the cause a stored filing states
(acquired, delisted, unknown). Each cause is counted apart, and every one counts toward the outcome limit (owner
ruling 3). A missing SPY or sector-ETF bar is `missing_bar` as written; retries until the look and the morning check
are outside this rule (owner ruling 5).

## The statistic

- **Which events.** `look_events(..., matured_through, held)` takes the cell's events whose held day +h is on or
  before the last exit session matured at the look (its first scheduled capture after 20:00 New York time has
  run). The same clock applies to every class, dated from each event's day 0, so an input-excluded event enters
  rule 9's denominator in the look its outcome would have been read in (owner ruling 2). `cell()` refuses an event
  past that date, and an outcome computed to another exit. `counts.exit_moved_from_plan` says how many moved.
- **One issuer per security.** Within a cell, one permanent id must always carry the same `issuer_cik`, or the cell
  is refused, so a writer cannot split one company's cluster unseen.
- Net excess return = `side × (stock − sector ETF) − 2 × 10 bp`. SPY-relative alongside; 25 bp per side as the
  sensitivity. The cost cancels in the statistic (every event pays it) but not in the top quintile's own mean,
  which the economic threshold reads.
- Statistic = mean over resolved top-quintile events − mean over all resolved read events.
- **Bootstrap: two-way cluster ("pigeonhole").** Each replicate draws the cell's event weeks and, independently, its
  issuers, each with replacement; an event's weight is (times its week was drawn) × (times its issuer was drawn).
  e2-v1's splitmix64 from seed 20261107; replicate b uses draws b·(W+I) onward, weeks first. The one-sided 0.9875
  bound is order statistic ⌊0.0125·(B−1)⌋. A replicate with no top-quintile weight has no statistic and sorts lowest.
- **Checks**, reported, not judged: 200 top-quintile events and 60 event weeks; input and outcome exclusions each
  at most 10 %; statistic > 0 with bound > 0; top-quintile mean ≥ 0.5 % (+5) or 1 % (+20). Capacity is 1 % of the
  top quintile's median dollar volume. `verdict` is always `null`: the look and the §5.4 verdict are the contract's.
- **Controls.** The declare-all baseline is the statistic's own. The reversal mirror (`-side`) is reported, never
  judged. The ±60-session placebo and the shuffled-relationship control (§5.1) are absent from e2-v3, a known gap
  (owner ruling 4). They come as a separate rule, `d1.controls.v1`, registered before W₀. Every result names them
  under `known_gaps`.

## Commands

```bash
python -m evals.e2v3 verify
python -m evals.e2v3 manifest --write --version e2-vN   # maintainers: a new version
```
