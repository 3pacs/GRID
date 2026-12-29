# 2026-12-29: measure switching the nightly confidence correction off

- Agent: Claude (cloud), branch `claude/correction-off-impact-20261229`, base `41e2bbde`.
- Changed: read-only `scripts/correction_off_impact.py`, its rules in `docs/research/correction-off-impact-v1.md`, tests.
  Rules were committed before any number was read. No score, table, setting or live path changes.
- Verified: focused tests, the read guards, a run on synthetic rows in local PostgreSQL.
- Left: run it read-only on the live record and record the result.
