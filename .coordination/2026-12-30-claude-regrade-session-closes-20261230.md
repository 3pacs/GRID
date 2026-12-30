# 2026-12-30 · Claude · regrade the older signal results to the session's own closes

- Branch `claude/regrade-session-closes-20261230`, stacked on #1601. Merge after #1601.
- Why: a read-only count at 7f935c24 (2026-12-30 03:16Z) found that 80,809 of 923,150 stored CORRECT/WRONG grades differ
  from the rule #1601 gives new grades: 70,850 WRONG that would be CORRECT, 9,959 the other way. 78,047 were scored before
  2026-11-23. In 38,038 the stored return itself contradicts the grade.
- Changed: new `scripts/regrade_to_session_closes.py` with its test. `regrade_stale_price_signals.run()` takes a
  `planner`, so the saved evidence, receipt, one-transaction write and undo are the first script's, unchanged; its exit-5
  message no longer names one flag.
- Only a row whose grade flips is written. `--returns-too` adds rows with the same grade and another return: a separate
  choice. Rows the rule cannot grade keep their grade and are counted by reason. Nothing returns to PENDING.
- Not changed: 253,455 grades of signals with no readable direction stay as stored, and trust scores still count them.
- Verified: tests on PostgreSQL 16, among them one that grades the same signals with the scorer and with this script and
  wants equal results. Of 13 deliberate faults in the script, 12 fail a test; the other changes nothing, because a close
  that is not completed never has a value.
- After Codex's review of 48d8b68d: `plan_digest` covers the method, both instants, `--returns-too` and the database; the
  rule must be live by `--as-of`; a write needs the receipts of the earlier regrades (#1991), each committed and for this
  database. The counts keep corrected, agreeing and uncheckable rows apart.
- Left: a read-only trial run on production data. A write needs Anik's own yes, after #1601 is live in the release
  grid-hermes runs; `--rule-live-at` is that start. Dry run, then `--apply` with its `--as-of`,
  `plan_digest` and `--earlier-receipt` for each regrade made by then.
