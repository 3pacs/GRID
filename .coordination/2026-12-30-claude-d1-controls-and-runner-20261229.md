# 2026-12-30 — claude — claude/d1-controls-and-runner-20261229

- **Agent:** Claude Code (cloud), D1 thread. **Issue:** #1131, item 5 (event plus declared mechanism against declare-all).
- **Base:** main d6ea0b82c.
- **Changed:** `evals/e2v4` (e2-v4, a PROPOSAL, `approved_by: PENDING`): `d1.controls.v1`, the ±60-session placebo and the
  shuffled-relationship control of D0 §5.1, reported and never judged, and the reader of the `d1_forward_v1` log.
  `ingestion/d1_forward/decision_log.py` (the log's writer) and `analysis/d1_forward_look.py` (the runner). One appended
  entry in `evals/RELEASED.json`. Two path filters in `d1-receipts-pg14.yml`, so the runner's PostgreSQL tests also run there.
- **After Codex's review of d9e0eed9:** a window-open receipt counts only as the bytes of a commit on `origin/main` that
  names the signed e2-v4 and a qualified writer; the log is extended under one lock, and a decision counts only with an
  append receipt from before its entry open; a stored 8-K whose first version is unproven counts late; `snapshot` freezes
  a cell at the first capture that met its trigger, and `look` reads only that.
- **Off:** no window-open receipt is committed, so the writer and the runner refuse before they open a connection or a
  file. A look also needs a snapshot and the look gate's owner registration. No timer, no deploy step.
- **Not touched:** `evals/e2`, `evals/e2v2`, `evals/e2v3`, the look gate, and every file named by the qualified-versions record.
- **Verified:** synthetic data only, on the hosted-CI shape of tests and a throwaway local PostgreSQL 16. No market price,
  outcome, holdout or live log was read, and grid-svr was not used.
- **Left:** independent review and the owner's sign-off of e2-v4 before W0; the burn-in's final-span test and the tool that
  seals a window-open receipt (rules 2 and 5); the forward entries in the admission spec (rule 10); qualification of
  `d1-decision-log-v1` (§10.7), then its timer; and the owner's decision before W0 on reading a frozen snapshot on a later
  registered day (rule 7 says the first session the trigger is met) and on clustering by a security's first logged CIK.
