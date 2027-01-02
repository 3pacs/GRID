# 2027-01-02: the smoke job also runs after going back to an older release

- Agent: Claude
- Branch: `claude/rollback-runs-smoke-20270102`
- Base: `54c57c3d`

## What changed

- `deploy.yml`: the `dad-smoke` job's condition starts with `!cancelled()`. Without a status function
  GitHub adds `success()`, which is false once any earlier job was skipped, and `rollback_to` and
  `skip_tests` both skip `verify`.
- `docs/SERVER-SERVICES.md`: the smoke job, the clean-up of old releases, and the live test.

## What was verified

- The live rollback test of 2027-01-02 (runs 53328668987 and 53329271016): both deploy jobs succeeded and
  both smoke jobs were skipped.
- `tests/test_release_switch.py`, with a new case that fails on the old condition.

## What is left

- No run has shown the new condition yet: the next `rollback_to` or `skip_tests` run will.
