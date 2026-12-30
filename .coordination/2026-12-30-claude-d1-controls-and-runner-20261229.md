# 2026-12-30 — claude — claude/d1-controls-and-runner-20261229

- **Agent:** Claude Code (cloud), D1 thread. **Issue:** #1131, item 5 (event plus declared mechanism against declare-all).
- **Base:** main d6ea0b82c.
- **Changed:** `evals/e2v4` (e2-v4, a PROPOSAL, `approved_by: PENDING`): `d1.controls.v1`, the ±60-session placebo and the
  shuffled-relationship control of D0 §5.1, reported and never judged, and the reader of the `d1_forward_v1` log.
  `ingestion/d1_forward/decision_log.py` (the log's writer) and `analysis/d1_forward_look.py` (the runner). One appended
  entry in `evals/RELEASED.json`. Two path filters in `d1-receipts-pg14.yml`, so the runner's PostgreSQL tests also run there.
- **Off:** no window-open receipt is committed, so the writer and the runner refuse before they open a connection or a
  file. A look also needs rule 7's trigger and the look gate's owner registration. No timer, no deploy step.
- **Not touched:** `evals/e2`, `evals/e2v2`, `evals/e2v3`, the look gate, and every file named by the qualified-versions record.
- **Verified:** synthetic data only, on the hosted-CI shape of tests and a throwaway local PostgreSQL 16. No market price,
  outcome, holdout or live log was read, and grid-svr was not used.
- **Left:** independent review and the owner's sign-off of e2-v4 before W0; the burn-in's final-span test and the tool that
  seals a window-open receipt (rules 2 and 5); the forward entries in the admission spec (rule 10); qualification of
  `d1-decision-log-v1` (§10.7), then its timer; and one conflict to settle: rule 7 takes the look at the first session the
  trigger is met, while the look gate wants the date registered on an earlier day.
