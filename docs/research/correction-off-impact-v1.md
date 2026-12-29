# Switching the nightly confidence correction off: `correction_off_impact_v1`

Rules written on 2026-12-29, before any number was read. Code: `scripts/correction_off_impact.py`.
Read-only; it changes no score, table or setting.

## Question

`intelligence.confidence_calibration` rebuilds a table every night from stored confidences and the Oracle
looks new forecasts up in it. The stored confidences are already adjusted by that table, so it learns
from its own output. Would switching the lookup off, so that a forecast states its raw value, be better
or safer than leaving it on?

## Rebuilding the raw value

Raw values were not stored. They are rebuilt from the stored strength, coherence and model weight, with
the formula in force on the day (strength / 5 before GRID PR 1350 of 2026-11-22, the bounded formula
after it). The journal multiplier is not stored and is taken as 1. Rows with a convergence boost, rows
from the forecaster and AstroGrid rows can't be rebuilt; they keep their recorded confidence everywhere.
The rebuild is checked on forecasts the correction did not touch, where the rebuilt and the recorded
value should agree.

## Three versions of each past forecast

- **Recorded:** the confidence as stored.
- **On:** rebuilt day by day. The table learns only from verdicts graded before that day and from this
  walk's own output, as the live job does. The live guard is applied after it.
- **Off:** the raw value with the same guard.

## Bars, all four needed to support switching off

1. **Rebuild:** in each formula period, at least 80% of uncorrected forecasts are within 0.02 of the
   recorded value.
2. **Guard:** on public forecasts made since PR 1350, with today's table, the two checks that read confidence
   (overconfidence above 0.7, missing convergence above 0.8) fire at least as often with it off.
3. **Accuracy:** on fairly graded public forecasts, the Brier score with it off is worse than both the
   recorded and the on version by less than 0.01 at the one-sided 95% limit, errors clustered by day.
4. **Scorecards:** the share of measured sources given zero weight rises by at most 5 points in the
   flat and in the regime scorecard.

A bar that can't be measured is not passed. Private-use forecasts (Schwab-built, December 2026) are
never read. This is a comparison on past data: passing does not prove either version skilled.

## Result (run 2026-12-29 11:17 UTC, code 59a3e6e2 plus one schema fix)

**Not supported: one of four bars passed.** The live table has no `signal_contributions` column, so the
query now uses the same NULL stand-in as the live flat scorecard. No rule changed.

| Bar | Result | Numbers |
|---|---|---|
| Rebuild | fail | 15.5% of 15,570 uncorrected forecasts within 0.02 (bar 80%); none after PR 1350 |
| Guard | not measurable | no public forecast with a confidence since PR 1350 |
| Accuracy | fail | off minus recorded +0.0336, limit 0.0585; off minus on +0.0029, limit 0.0059; 5,474 forecasts, 25 days |
| Scorecards | pass | zero-weight share 43.3% to 44.2% (flat), 44.7% both ways (regime) |

The rebuild failed its own check, so the accuracy numbers say little about the correction itself. They are
not evidence that leaving it on is right. The guard question needs forecasts whose raw value was saved
(GRID PR 1939). Why the rebuild missed was not established.
