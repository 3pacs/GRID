# Move-size forecast: what the exams gave, and what they can show

> Exam B/C artifacts are retained for retrospective research only. The runner does not establish a complete exchange-session axis, as-of-data vintages, an exclusive exam-ID reservation before scoring, or a complete stock input manifest. These artifacts are not admitted point-in-time or verifiably single-look acceptance evidence. No forecast integration, live call, publication or capital allocation follows from them. The same exam IDs/dates remain consumed; do not rerun, retune, or relabel their outcomes. Any next prospective experiment needs a new registered ID, unseen future sessions, and verified chronology, exclusive STARTED receipt, full immutable input/code/environment hashes and denominator accounting before scoring.

The label above is the reviewer's, for the runner that produced B and C (commit e3dd958d and earlier). It covers exam A too, which that runner
also produced.

## What was measured, as research
Rules: `move-size-v1-protocol.md`, `move-size-v2-protocol.md`. "Error cut" is QLIKE loss below GRID's trailing 20-session estimate, and in
brackets below the same estimate put on the same scale. Files: `move-size/exam-a.json`, `exam-b.json`, `exam-c.json`, unchanged since they were written.

| Exam | Days | Error cut | 80 % ranges held | Its own bar |
|---|---|---|---|---|
| A: SPY, v1 | 2023-01-03 to 2026-04-01 | 36 % (31 %) | 84.2 % | failed, ranges too wide |
| B: 522 S&P 500 stocks (median), v2 | 2023-01-03 to 2026-11-12 | 42 % (33 %) | 80.1 % | met |
| C: SPY, v2 | 2026-04-02 to 2026-12-22 | 37 % (32 %) | 73.3 % (95 % interval 63 to 82) | met |

- C met its range bar only because 183 sessions leave a wide interval. Its ranges ran narrow, most of all when VIX was not low.
- C did not meet the v1 protocol's keep-it-simple rule. Against VIX squared over 252 it is clearly better at 1 session (Holm p 0.0001), not at
  5 (0.053) or 21 (0.97). VIX on a trailing scale did about as well as the candidate on SPY in A and C. By that rule the simplest forecast that passes
  is the one to offer for SPY, and no simpler forecast has had its ranges scored.
- B compared stocks with GRID's estimate only. How a VIX rule does on the same stocks is not in the file.
- The review of the runner was a hold, written before B and C ran, and was not read before they ran.

## What the next exam has to do
`scripts/move_size_study.py` now refuses an exam that does not. Commit the registration before its first day.
1. A registration with a new name, a first day after the day it is made, and the hashes of the frozen configuration, model, scorer, calendar and packages.
2. A receipt made with exclusive create before any price is read, naming every input file by hash. A crash or a second start gets no second look.
3. One row per New York session. A missing price stays blank; repeated, unordered or conflicting days are refused.
4. Counts of the forecasts asked for, scored and left out, at each horizon.

The remaining limit is the prices: they are what GRID holds on the day of the exam, so a later correction of an old price is in them. The result says so.
