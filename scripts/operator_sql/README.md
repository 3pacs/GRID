# Operator SQL: superuser steps, never run automatically

Files here are SQL that only the PostgreSQL superuser may run, by hand, once the owner has decided to.
They are **not migrations**. Deploys run `alembic upgrade head` as the application role `grid`. CI does not run these files
against griddb. They are not in `migrations/RAW_SQL_LEDGER.md` because nothing in them has been applied: being in this
folder says the step is outstanding and needs the owner's decision.

Each file must:

- say at the top who runs it, how, and on whose approval;
- run in one transaction and roll back on any failed check;
- be idempotent;
- be covered by a test that runs the exact file on a disposable PostgreSQL;
- give a read-only query that shows whether its effect is on griddb.

## Files

| file | status | run by | readback |
|---|---|---|---|
| `eligibility_change_log_owner_20261222.sql` | **not applied** (outstanding, unreleased) | the postgres superuser, after the owner approves (vault D-0260): `sudo -u postgres psql griddb -v ON_ERROR_STOP=1 -f scripts/operator_sql/eligibility_change_log_owner_20261222.sql`, then `\password grid_eligibility_operator` | `SELECT c.relname, pg_get_userbyid(c.relowner) FROM pg_class c WHERE c.relname = 'feature_eligibility_changes'` returns `grid_eligibility_owner` once applied; then `scripts/apply_eligibility_change.py`'s dry run reports no ownership refusal |

`eligibility_change_log_owner_20261222.sql` moves `feature_eligibility_changes` (the log of `model_eligible` changes),
its sequence and its trigger function away from `grid`. Its tests are `tests/test_eligibility_log_owner_sql_pg.py`, run
in CI's eligibility PostgreSQL step. An eligibility apply stays refused until this has run.
