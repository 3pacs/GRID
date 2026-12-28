# Move-size forecast: what the exams gave, and what they can show

> Exam B/C artifacts are retained for retrospective research only. The runner does not establish a complete exchange-session axis, as-of-data vintages, an exclusive exam-ID reservation before scoring, or a complete stock input manifest. These artifacts are not admitted point-in-time or verifiably single-look acceptance evidence. No forecast integration, live call, publication or capital allocation follows from them. The same exam IDs/dates remain consumed; do not rerun, retune, or relabel their outcomes. Any next prospective experiment needs a new registered ID, unseen future sessions, and verified chronology, exclusive STARTED receipt, full immutable input/code/environment hashes and denominator accounting before scoring.

The label above is the reviewer's, for the runner that produced B and C (commit e3dd958d and earlier). It covers exam A too, which that runner
also produced.

## What was measured, as research
Rules: `move-size-v1-protocol.md`, `move-size-v2-protocol.md`. "Error cut" is QLIKE loss below GRID's trailing 20-session estimate, and in
brackets below the same estimate put on the same scale. Files: `move-size/exam-a.json`, `exam-b.json`, `exam-c.json`, unchanged since they were written.

| Exam | Days | Error cut | 80 % ranges held (SPY and QQQ pooled in A and C) | Its own bar |
|---|---|---|---|---|
| A: SPY error, pooled ranges, v1 | 2023-01-03 to 2026-04-01 | 36 % (31 %) | 84.2 % | failed, ranges too wide |
| B: 522 S&P 500 stocks (median), v2 | 2023-01-03 to 2026-11-12 | 42 % (33 %) | 80.1 % | met |
| C: SPY error, pooled ranges, v2 | 2026-04-02 to 2026-12-22 | 37 % (32 %) | 73.3 % (95 % interval 63 to 82) | met |

- In A and C the error cut is SPY's own. The share of ranges that held pools SPY and QQQ, as the protocols specify; SPY's own share is in neither file.
- C met its range bar only because 183 sessions leave a wide interval. The pooled ranges ran narrow, most of all when VIX was not low.
- C did not meet the v1 protocol's keep-it-simple rule. Against VIX squared over 252 it is clearly better at 1 session (Holm p 0.0001), not at
  5 (0.053) or 21 (0.97). VIX on a trailing scale did about as well as the candidate on SPY in A and C. By that rule the simplest forecast that passes
  is the one to offer for SPY, and no simpler forecast has had its ranges scored.
- B compared stocks with GRID's estimate only. How a VIX rule does on the same stocks is not in the file.
- The review of the runner was a hold, written before B and C ran, and was not read before they ran.

## What the next exam has to do
`scripts/move_size_study.py` checks points 1 to 5 as far as each says. Commit the registration before its first day.
1. A registration with a new name, a first day after the date it states, and the hashes of the frozen configuration, model, scorer, calendar and packages. The date is typed by the author: the runner refuses a date in the future and checks nothing else about it, so a reviewer compares it with the commit that added the file.
2. A first day after every day an earlier exam in the same checkout reached: a result's last scored day, or the day of a receipt with no scored day. Exams A, B and C reach 2026-12-22. Another clone has no such record beyond the committed result files, and two names started at the same moment both pass. The rule refuses more than double scoring: of two exams registered for the same future days only the first can run, and a crashed exam spends every day up to its receipt for every other exam.
3. A receipt made with exclusive create before any price is read, naming every input file by hash. A crash or a second start of the same name gets no second look. The files are hashed and then opened again by path, so a file changed in between is scored under the old hash.
4. One row per New York session; a missing price stays blank. In the index file, repeated or unordered days are refused. A stock file is sorted, identical repeated rows are dropped, and two different rows for one day are refused.
5. Counts of the forecasts asked for, scored and left out at each horizon, among the names kept. A stock exam's counts leave out index members with no price file (not listed) and names with fewer than 250 scored sessions (listed, without counts).

Still needed before a result can count as a prospective one-look exam: a registration with an independent timestamp and a fixed last day, counts over the full registered membership, and scoring of the exact bytes that were hashed.

The remaining limit is the prices: they are what GRID holds on the day of the exam, so a later correction of an old price is in them. The result says so.
