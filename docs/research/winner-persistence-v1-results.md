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

## Still open

- Part B compares each call with all tickers of the same day and expiry, its own included. In groups with
  few tickers that pulls the skill figure toward zero. A leave-one-out check is being run and will be
  labelled as added after the results were seen. The rank correlation does not have this problem.
- Why no call above 0.85 passed the filters is being checked.
