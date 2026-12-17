# Waterfall score forward check v1: what is tested, written before any outcome

Written 2026-12-17 UTC, before any forward price was joined to a score. The owner asked on 2026-12-17
whether a "4/5" waterfall alert was legitimate. The alert's score has never been compared with what SPY did
next. This note fixes the comparison. The result goes in `waterfall-score-forward-check-v1-results.md`.

Code: `scripts/waterfall_score_study.py` (read-only), tests `tests/test_waterfall_score_study.py`.
Nothing here changes `intelligence/forced_flow_monitor.py`, its thresholds or the alert.

## Status: a description, not a registered look

This is exploratory. It is not registered in the edge stream and its result is not a confirmation. Reasons:

- The edge stream registers trade rules of a reviewed family, judged on expectancy net of costs, and confirms
  forward only (`docs/reference/EDGE_STREAM.md`). The score is an alert, not a rule with an entry and an exit.
- The monitor's own inputs exist for about 180 sessions (below). No bar in this repository can be met on that.
- The longer history that can stand in for part of the score has already been read for neighbouring questions
  (below), so a result on it cannot count as a first look.

What is kept from the look rules: definitions, buckets, statistics and the meaning of "no information" are
fixed here and committed before the outcome step runs; the session counts are committed before it as well;
nothing is tuned afterwards. Thresholds are the monitor's own and are not varied.

## What was already tested (findings catalogue, read 2026-12-17, 199 records)

No record tests a short-gamma, flip-distance or put-wall reading against SPY over 1 to 5 sessions. Four
neighbouring records are closed. Their numbers stay in the catalogue (`GET /api/v1/research/findings`):

| finding id | what it tested |
|---|---|
| `gex-edge3-t2-pre-fomc` | a calendar rule around FOMC statement days, on SPY daily closes |
| `lever-map-ten-levers` | rule-bound flows, among them options expiry and a Fed decision ahead, against the next session's index, with dealer gamma among the conditions |
| `positioning-series-at-turns` | positioning series, among them an index-level dealer-gamma series, ahead of market turns |
| the looks on rebuilt 0DTE books | intraday rules and level holds on same-day-expiry books: a different horizon and a different book |

Data those looks used up: SPY daily closes from 2013 to 2026-11-10 as a holdout for calendar rules, and the
index-level dealer-gamma series through 2022 against the index. Neither is re-spent as a confirmation here.
Arm B below stays inside 2011-05..2022-12, the years already read with the same series. SqueezeMetrics dealer
gamma against index returns from 2023-01-03 to 2026-03-25 is left unread, so a later registered test has it.

## What history can rebuild the conditions (counted before any outcome)

| source | what it holds | reach | can rebuild |
|---|---|---|---|
| GRID options chains, SPY, non-Schwab captures | every expiry, open interest and implied volatility | snapshots 2026-03-25..2026-12-16, about 187 weekday dates; registered capture batches only from 2026-09-26 | all four conditions, as the monitor computes them |
| stored briefings (`forced_flow_briefings`) | the score as issued | 147 rows from 2026-04-20; 67 with an unknown regime | the as-issued score on about 80 rows; not used for outcomes |
| SqueezeMetrics daily dealer gamma (file held on the research server, downloaded 2026-11-15) | one index-level number a day | 2011-05-02..2026-11-13, 3,909 sessions | the short-gamma condition as a sign only; no flip, no put wall |
| the desk's rebuilt 0DTE books | same-day expiry open interest near the money | about four years to 2026-11 | none of the four: the monitor's flip, regime and put wall come from every expiry |

The exact usable session counts come from the script's `inventory` step, which reads no forward price, and
are committed before the `outcomes` step runs.

## Arm A: the monitor's four conditions, replayed (SPY chains in GRID)

- **Session and instant.** Every XNYS session D (pinned manifests) from 2026-03-26. The decision instant is
  06:00 UTC on D, when Hermes runs the briefing.
- **Chain.** The latest non-Schwab SPY chain GRID held at the instant. From the capture registry it is the
  batch `DealerGammaEngine.latest_completed_capture_batch` selects at that cutoff, loaded by the engine's own
  registered replay. Before the registry (and where the registry has no earlier batch) it is the rows of the
  latest snapshot day whose rows were all created by the instant; these rows carry no capture provenance and
  the session is labelled `legacy_reconstruction`. The later of the two days is used, the registry winning a
  tie. A chain whose day is neither the session before D nor D itself (a capture finished before the instant)
  is stale: the session gets no reading and is counted, not scored. Schwab captures are never read.
- **Spot.** As the engine takes it: the latest completed unadjusted SPY close dated before the chain's
  capture day and at most four days old. On the registry path it is the engine's verified close receipt. On
  the legacy path it is the completed close GRID had pulled by the capture; where the first stored pull is
  later than the capture, the earliest completed vintage is used and the session is labelled
  `spot_backfilled`.
- **Profile and conditions.** `DealerGammaEngine.compute_gex_profile` (regime, flip, put wall), then
  `forced_flow_monitor.scan_thresholds` with `calendar_window(ref_date=D)`. Score = how many of the first
  four conditions are tripped (0 to 4). The compound setup is the fifth check, shown beside and not counted.
  A profile the engine refuses is no reading.
- **One sensitivity, fixed now.** The same replay with the spot set to the close of the session before D
  (the monitor uses a close one session older when the chain was captured during that session).

## Arm B: two of the four conditions on a long history (a stand-in, not the monitor)

- SqueezeMetrics dealer gamma below zero stands in for "dealers short gamma". The value for a session is
  published after its close and is used for the next session. The file is today's copy: revisions are not
  visible, so this is a reconstruction, not a point-in-time record.
- The catalyst condition and the compound setup come from the monitor's own `calendar_window` and
  `scan_thresholds`. Sessions are the file's dates, which must equal the pinned manifest on every day both
  cover (2018-04-02 on) or the arm refuses.
- Window: decision sessions 2011-05-03..2022-12-30.
- Before outcomes, on the days both exist (2026-03-26..2026-11-13), the share of sessions on which the sign
  of SqueezeMetrics gamma agrees with the monitor's regime is reported. If they disagree often, Arm B is
  evidence about the index-level reading and not about the monitor's condition, and the result says so.

## Outcomes (both arms)

Entry reference: the last close before the briefing, the close of the session before D.
For h = 1, 3, 5 sessions (D, D..D+2, D..D+4):

- **forward return**: close of the h-th session over the entry close, minus 1;
- **worst intraday drawdown**: the lowest low of the h sessions over the entry close, minus 1, never above 0;
- **size of move**: the absolute forward return (reported beside; the playbook's claim is that moves get
  larger, not that they go down).

Arm A prices are SPY from Tiingo's daily rows read through `store/observations.py`: the adjusted close for
moves across days (so the quarterly dividend, which goes ex on quarterly expiration day, is not read as a
fall) and the same day's low over its raw close for the intraday part. Arm B uses the S&P 500 close in the
SqueezeMetrics file across days and SPY's low over close for the intraday part. A session missing any price
it needs is dropped and counted.

## Comparisons

1. **Alert on against off** (primary): score 2 or more against score 0 or 1. Arm A only.
2. **Compound setup on against off** (primary): both arms.
3. Each bucket (score 2, 3, 4) against score 0 to 1, and the slope per point of score. Arm A.
4. Each single condition on against off. Arm A: all four. Arm B: short gamma, catalyst within 5 sessions.
5. Arm B, the compound claim as an interaction: short gamma with a catalyst within 3 sessions, short gamma
   without, catalyst without short gamma, neither.

Baseline: the mean of the same outcome over every scored session of the arm (the unconditional figure),
reported in every table.

## Statistics

- The effect is a difference in means, in percentage points, with a 95 % interval from a circular
  moving-block bootstrap over the arm's sessions in date order: block 10 sessions, 10,000 resamples, seed
  20261217. Blocks keep the overlap of 3- and 5-session outcomes and the persistence of the score.
- Every cell reports its session count and its number of episodes (runs of consecutive sessions in the
  bucket). A cell with fewer than 20 sessions or fewer than 5 episodes gets its mean and counts, no interval.
- Stability, reported for the two primary comparisons: first half against second half by date; Arm B also by
  calendar year and with 2020 left out (one year can carry a volatility result on this window).
- The primary family is 12 intervals per arm (2 comparisons x 3 horizons x return and drawdown). At 95 %
  about 0.6 of them exclude zero by chance. The result says how many did.

## What counts as no information

The score says nothing detectable when the 95 % intervals of the primary comparisons contain zero. The result
then reports the half-width of each interval: that is the size of effect this sample could not have seen, and
it is not evidence that the effect is zero.

A primary interval that excludes zero counts as a reading only if it has the same sign in both halves and,
in Arm B, survives leaving 2020 out. Otherwise it is reported as an interval that excluded zero and nothing
more.

## Power, fixed now

For the alert-on and compound contrasts at 5 sessions the result reports (a) the smallest difference this
sample could detect (2.8 standard errors: 80 % power at two-sided 5 %), and (b) how many sessions a test
would need to detect a difference of 0.5 percentage points in mean 5-session return and in mean 5-session
worst drawdown, scaling the bootstrap standard error by the square root of the session count.

## What this does not establish

- Arm A's sessions are one stretch of one year. Whatever it shows is that stretch.
- A result in Arm B is about an index-level gamma reading by another vendor and a calendar, on years already
  read for neighbouring questions.
- The FOMC table lists the schedule as it happened, not as known on the day.
- Nothing here is a trade rule, a cost estimate or a recommendation.

## What the run reads

GRID options tables through the Schwab filter (`store/options_provenance.py`), SPY daily rows through
`store/observations.py`, the pinned XNYS manifests and FOMC table, and the held SqueezeMetrics file.
Transactions are read-only. It reads no forward record, no trial ledger and no gex store.
