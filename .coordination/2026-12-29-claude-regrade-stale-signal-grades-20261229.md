# 2026-12-29 · Claude · regrade the signal results scored on an old options price

- Branch `claude/regrade-stale-signal-grades-20261229`, stacked on #1985.
- Why: before #1985, `trust_scorer` could price a signal from an options row weeks old. A read-only check on 2026-12-29
  found 60,720 of the 93,944 grades made since 2026-11-21 affected, and 91,227 older ones.
- Decision: Anik chose "Regrade all of them, keep the old grades" on 2026-12-29.
- Changed: new `scripts/regrade_stale_price_signals.py` and its test. A row changes only when the old price reproduces
  its stored return and both days have their own completed public close. Dry run by default; the old grades are saved to a
  file first; one transaction; `--undo` puts them back.
- Not used: `rescore_source_type` (would expire every row over 90 days old) and
  `GRID_TRUST_USE_CORRECTED_OUTCOMES` (a separate switch that is Anik's to flip).
- Trial run on production data at 57df20e0 (read-only, 2026-12-29 23:53Z): 139,211 rows would change, 0 affected after
  the given fix time. Every one of 60,657 independently recomputed rows since 2026-11-21 agrees. A first version refused
  any series held from two sources and would have skipped 85,736 rows.
- Kept as stored: 10,412 rows with no known direction, 1,110 with no public close, 912 the old price does not reproduce,
  300 for a split, a jump or another price basis.
- After Codex's review of 9d03e624: the plan is read from one snapshot and approved by its hash, not its count; a row
  whose signal changed is refused; evidence and receipt are private, flushed to disk and hashed; undo checks them and the
  database; NaN prices reproduce nothing; a day the two sources dispute keeps the stored grade. Unknown directions stay
  a separate count.
- 2026-12-30, asked for by Codex's review of #1601: prices are now the completed close of the session the day names
  (Tiingo, received after the session, every capture agreeing), #1601's rule for new grades. A row without one keeps its
  stored grade. The counts above are from the earlier rule. Trial run with this rule at d26b23e1
  (read-only, 2026-12-30 00:44Z): 137,917 rows would change, none with another outcome than before. 1,285 of the 1,294
  rows lost only wait for the 29 December Tiingo closes, so run it after that night's Tiingo pull (about 01:20Z).
- Left: run it once after #1985 is live in the release grid-hermes runs, right after a "Trust Scoring Cycle Complete"
  line. `--fix-live-at` is when grid-hermes started on that release. Dry run first, then `--apply --expect <its plan_digest>`.
  Evidence file under `/data/grid_v4/backups/`. Record the exact time here and tell the winners study.
