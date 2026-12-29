# 2026-12-29 · Claude · regrade the signal results scored on an old options price

- Branch `claude/regrade-stale-signal-grades-20261229`, stacked on #1985.
- Why: before #1985, `trust_scorer` could price a signal from an options row weeks old. A read-only check on 2026-12-29
  found 60,720 of the 93,944 grades made since 2026-11-21 affected, and 91,227 older ones.
- Decision: Anik chose "Regrade all of them, keep the old grades" on 2026-12-29.
- Changed: new `scripts/regrade_stale_price_signals.py` and its test. A row changes only when the old price reproduces
  its stored return and both days have a public close within 5 days. Dry run by default; the old grades are saved to a
  file first; one transaction; `--undo` puts them back.
- Not used: `rescore_source_type` (would expire every row over 90 days old) and
  `GRID_TRUST_USE_CORRECTED_OUTCOMES` (a separate switch that is Anik's to flip).
- Left: run it once after #1985 is live where hermes scores, record the exact time here, check the next trust cycle.
