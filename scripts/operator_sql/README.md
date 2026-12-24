# Operator SQL: superuser steps, never run automatically

Files here are SQL that only the PostgreSQL superuser may run, by hand, once the owner has decided to.
They are **not migrations**. Deploys run `alembic upgrade head` as the application role `grid`. CI does not run these files
against griddb. They are not in `migrations/RAW_SQL_LEDGER.md`, which covers `migrations/*.sql` and
`scripts/migrations/*.sql`: the status column below is the record of whether each file has been applied. A new file
starts as **not applied**; whoever reads its effect back from griddb changes that, with the time it ran.

Each file must:

- say at the top who runs it, how, and on whose approval;
- run in one transaction and roll back on any failed check;
- be idempotent;
- be covered by a test that runs the exact file on a disposable PostgreSQL;
- give a read-only query that shows whether its effect is on griddb.

## Files

| file | status | run by | readback |
|---|---|---|---|
| `eligibility_change_log_owner_20261222.sql` | **applied** 2026-12-24 04:25 UTC by the owner; read back the same day (#1835). It does not need to run again | the postgres superuser, on the owner's approval (vault D-0260): `sudo -u postgres psql griddb -v ON_ERROR_STOP=1 -f scripts/operator_sql/eligibility_change_log_owner_20261222.sql`, then `\password grid_eligibility_operator` | `SELECT c.relname, pg_get_userbyid(c.relowner) FROM pg_class c WHERE c.relname = 'feature_eligibility_changes'` returns `grid_eligibility_owner`; then `scripts/apply_eligibility_change.py`'s dry run reports no ownership refusal |

`eligibility_change_log_owner_20261222.sql` moves `feature_eligibility_changes` (the log of `model_eligible` changes),
its sequence and its trigger function away from `grid`. Its tests are `tests/test_eligibility_log_owner_sql_pg.py`, run
in CI's eligibility PostgreSQL step. On a database where it has not run, an eligibility apply is refused. The first apply
after it was change set `22c4621b-6b97-4a5e-b6ec-c38bf0933bbf` (2026-12-24 06:43:10 UTC).
