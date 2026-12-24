---
name: verify
description: "Check a GRID code change before committing it: run the tests that cover the changed modules, the repo's fast guards, and the affected PWA view, then try to break the change. Use before every commit that changes behavior, not for docs or tests alone."
---

# verify

Prove the change works, then try to break it. Pick only the parts that the diff touches. CI runs the full
suite on the pull request, so don't run all of `tests/` here.

Everything runs on this machine. Never use grid-svr, the production database, a deploy or service command,
or a paid provider to check a change.

## 1. Backend (any `.py` change)

Use the project's `.venv` (setup: `AGENTS.md`, "Development and verification"), in a checkout with no production
`.env`. First list the tests that name the changed modules:

```bash
base=$(git merge-base HEAD origin/main)
for f in $( { git diff --name-only "$base" -- '*.py'; git ls-files -o --exclude-standard -- '*.py'; } | grep -v '^tests/'); do
  git grep -lw "$(basename "$f" .py)" -- 'tests/test_*.py'
done | sort -u
```

Then run the listed files that exercise the change, plus any test file the diff adds or edits. Keep these lines in
one shell call, because the next call starts without the variables. They give CI's test values, a port that nothing
listens on, and no test database, so nothing here can reach a real one:

```bash
for v in $(env | sed -nE 's/^(PG[A-Z]+|DATABASE_URL|[A-Z_]*DB_URL|GRID_TEST_(SHARD|MANIFEST_DIR))=.*/\1/p'); do unset "$v"; done
port=$(python -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
export TESTING=true GRID_ALLOW_PAID_LLM=false GRID_JWT_SECRET=test-secret-ci TZ=UTC
export DB_HOST=127.0.0.1 DB_PORT=$port DB_NAME=griddb_test DB_USER=grid DB_PASSWORD=testpass
if python -c 'import socket; socket.create_connection(("localhost", 5432), 1)' 2> /dev/null; then
  echo "STOP: something answers on localhost:5432, the tests' default database. Run them in the container below."; false
else
  python -m pytest <files> -q -n 4 --dist loadgroup --timeout=180
fi
```

- `--dist loadgroup` keeps the database tests on one worker (`tests/conftest.py`). `--timeout` needs
  `pytest-timeout`; leave it off without it.
- A new module needs a test file. A bug fix needs a test that fails on the old code: check that it does.

The PostgreSQL tests skip in that run, and a skip proves nothing. If the change is SQL, a migration or a PIT read,
run them in a throwaway container, built the way `.github/workflows/postgres-tests.yml` builds it, in the same
shell call as the variables above. `python -m tests.postgres_ci list` shows which files its runner takes. The rest
go in the last command. Drop whichever of the two you don't need:

```bash
(
  set -euo pipefail
  cid=$(docker run -d --rm -e POSTGRES_USER=grid -e POSTGRES_PASSWORD=testpass -e POSTGRES_DB=pgci_migrated_template \
    -e POSTGRES_INITDB_ARGS="--encoding=UTF8 --locale=C" -e TZ=UTC -p 127.0.0.1::5432 postgres:15)
  trap 'docker stop "$cid" > /dev/null' EXIT
  timeout 90 sh -c "until docker exec $cid pg_isready -q -h 127.0.0.1 -U grid -d postgres; do sleep 1; done"
  sql() { docker exec -i "$cid" psql -X -q -v ON_ERROR_STOP=1 -U grid -d pgci_migrated_template "$@"; }
  export DB_PORT=$(docker port "$cid" 5432/tcp | head -n 1 | sed 's/.*://') DB_NAME=pgci_migrated_template
  sql < schema.sql
  python -m alembic stamp 7e4dfecce247
  sql -c "CREATE ROLE grid_d1_writer NOLOGIN"
  python -m alembic upgrade head
  python -m tests.postgres_ci run --admin-url "postgresql://grid:testpass@127.0.0.1:$DB_PORT/postgres" \
    --migrated-template pgci_migrated_template --only <listed files>
  sql -d postgres -c "CREATE DATABASE grid_verify_test TEMPLATE pgci_migrated_template"
  export DB_NAME=grid_verify_test GRID_TEST_DB_URL=postgresql://grid:testpass@127.0.0.1:$DB_PORT/grid_verify_test
  python -m pytest <other files> -q -rs
)
```

A test that still skips there was not checked. Without Docker, say that they were skipped and that CI has to
cover them.

## 2. Guards (about a minute together)

```bash
ruff check . --select F821,F822,F823,F402,F501,F502,F632 --exclude notebooks -q
python -m scripts.audit_literal_secrets
python scripts/lint_migrations.py
python -m pytest -q -n 4 --dist loadgroup tests/test_no_sql_fstrings.py tests/test_coordination_entries.py \
  tests/test_future_dated_reads_guard.py tests/test_raw_series_read_guard.py tests/test_oracle_predictions_read_guard.py
```

Put the variables from step 1 in front of the last command too, in the same shell call.

Never raise a baseline or a ceiling, or edit a guard, to get past one.

## 3. Frontend (any `pwa/` change)

```bash
cd pwa && npm ci && npx tsc --noEmit && npm test && npm run build
```

Then look at the affected view. From the repository root, start the fixture API with
`python tests/browser/fixture_api/server.py --port 8000 --scenario healthy`, and in `pwa/` run
`GRID_API_PROXY_TARGET=http://127.0.0.1:8000 GRID_WS_PROXY_TARGET=ws://127.0.0.1:8000 npm run dev`.
Open the view in a browser at desktop and phone width. Stop both when done. With no browser here, say that
the view was not looked at.

## 4. Try to break it

Try the ones that fit the change:

- the input missing, empty, stale, or a NaN: the output must say so, never show a made-up number
- a fact received after the decision's cutoff: a grading read must not see it
- the same run twice: no duplicate rows, no changed journal entry
- the source or model offline: the caller gets `None` or a labelled gap, not an exception

## 5. Report

Give the commands you ran, their pass, fail and skip counts, and what you tried in step 4. Name anything you
could not run. If something fails, fix the cause and run it again before committing.
