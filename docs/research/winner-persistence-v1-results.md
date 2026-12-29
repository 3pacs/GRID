# `winner_persistence_v1`: results

Run read-only on the live record on 2026-12-29, with the code and rules of commit `be236f3`, which was
pushed before any number was read. Rules: `winner-persistence-v1-protocol.md`. Aggregates only.
This is an exploratory description. It promotes nothing and changes no score.

## Part A: past winners were not shown to keep winning

600,635 graded signals, 117,513 of them in the check window (entries 2026-11-06 to 2026-12-21).
80 units had enough history to be judged.

| Group | Units | Seen in the check window | Days | Net mean a day | t | Reading |
|---|---:|---:|---:|---:|---:|---|
| Passed the pick rule | 3 | 0 | 0 | n/a | n/a | too few days |
| Best tenth | 8 | 4 | 31 | +0.113% | 0.14 | fail |
| All eligible | 80 | 62 | 31 | -0.036% | -0.28 | fail |

- The three picked units are single insiders. None filed a signal in the check window, so nothing can be said about them.
- Rank correlation between a unit's past t and its later mean: 0.037 over 34 units.
- 31 days is short. This rules out neither a small edge nor a rare one. It does show that the past
  ranking gave no usable guide to what came next.

## Part B: Oracle confidence did not rank the winners

| Record | Calls | Days | Mean daily rank correlation | t |
|---|---:|---:|---:|---:|
| Official verdicts | 5,740 | 21 | -0.017 | -0.57 |
| #976 rescores (hindsight) | 15,745 | 101 | +0.029 | 1.33 |

- Neither reaches the 1.645 bar.
- Official calls stated at 0.55 to 0.85 had the direction right 65.8% of the time. All tickers over the
  same days moved that way 65.7% of the time, so the rate is the market's, not the call's.
- No call above 0.85 survived the study's filters in either record.

## Part C: the calibration table

307 cells over 78 models and 8,248 calls, refreshed 2026-12-29 02:30 UTC. 236 of the 307 cells hold fewer than 30 calls.

The table is rebuilt nightly by `grid-confidence-calibration.timer` (02:30 UTC). It groups calls by their
stored confidence, which the table has already adjusted, while the engine looks a cell up by the raw
value. The raw value is stored nowhere. So the table feeds on its own output. That is from reading the
code; its effect was not measured.

## Added after the results were seen

These checks were asked for after Parts A to C were read. They are not part of the frozen rules.

**Skill against the other tickers only.** Part B's base rate included the call's own ticker. Without it,
in groups of 10 or more tickers, errors clustered by created day:

| Band | Calls | Days | Direction right | Other tickers | Skill (points) | SE |
|---|---:|---:|---:|---:|---:|---:|
| Below 0.50 | 2,695 | 21 | 50.02% | 49.88% | +0.14 | 0.33 |
| 0.50 to 0.55 | 137 | 14 | 60.58% | 60.16% | +0.42 | 3.23 |
| 0.55 to 0.85 | 2,553 | 17 | 65.80% | 65.75% | +0.06 | 0.47 |
| All | 5,385 | 21 | 57.77% | 57.67% | +0.10 | 0.17 |

The conclusion does not change: no band shows skill at picking direction.

**The calls above 0.85 were graded too early.** Issue #1421 reports a 16.8% hit rate on 678 calls above
0.85. All 678 carry a grading time before 16:00 New York on their expiry day (148 on the day, 530 the day
before), and none has a rescore. In the 0.55 to 0.85 band, the 603 early-graded calls hit 25.2% and the
2,596 fairly graded ones 58.9%, on different days. So 16.8% is not a fair measure of the top band. It
does not show the top band is good either: there is no fairly graded call in it.

**Coverage.** Predictions created from 2026-12-03 are private-use rows, which the public cohort leaves
out. Part B and the calibration table therefore stop at predictions created in November.

## Corrected run

A source review of PR 1937 found two rules that depended on row order. The corrected code (commit
`77e9a56`, rules in the protocol's last section) was run on the same record on 2026-12-29.

- **Part A: nothing moved.** None of the 97,094 pick pairs and 7,433 check pairs held two versions or
  conflicting returns. The three picked units now show no mean and no t, not zero.
- **Part B: same reading.** Three official tickers had no price change and left the base rate. In the
  rescores, 36 had no change and 2 contradicted each other. Both rank correlations are unchanged.
- **Skill against the other tickers**, from the corrected code: below 0.50 +0.13 points (SE 0.33), 0.50 to
  0.55 +0.42 (3.24), 0.55 to 0.85 +0.06 (0.47).
