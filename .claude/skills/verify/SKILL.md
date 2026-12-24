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

Use the project's `.venv` (setup: `AGENTS.md`, "Development and verification"). These are CI's own test values:

```bash
export TESTING=true DB_PASSWORD=testpass GRID_JWT_SECRET=test-secret-ci
export DB_URL=postgresql://grid:testpass@localhost:5432/griddb_test
base=$(git merge-base HEAD origin/main)
for f in $( { git diff --name-only "$base" -- '*.py'; git ls-files -o --exclude-standard -- '*.py'; } | grep -v '^tests/'); do
  git grep -lw "$(basename "$f" .py)" -- 'tests/test_*.py'
done | sort -u
```

- Run the listed files that exercise the change, plus any test file the diff adds or edits:
  `python -m pytest <files> -q -n 4 --timeout=180` (`--timeout` needs `pytest-timeout`; leave it off without it).
- A new module needs a test file. A bug fix needs a test that fails on the old code: check that it does.
- Tests that need PostgreSQL skip when none is running. If the change is SQL, a migration or a PIT read, start a
  throwaway one and rerun them, or say plainly that they were skipped and CI has to cover them:
  `docker run -d --rm --name grid-verify-pg -e POSTGRES_USER=grid -e POSTGRES_PASSWORD=testpass -e POSTGRES_DB=griddb_test -p 5432:5432 postgres:15`

## 2. Guards (about a minute together)

```bash
ruff check . --select F821,F822,F823,F402,F501,F502,F632 --exclude notebooks -q
python -m scripts.audit_literal_secrets
python scripts/lint_migrations.py
python -m pytest -q -n 4 tests/test_no_sql_fstrings.py tests/test_coordination_entries.py \
  tests/test_future_dated_reads_guard.py tests/test_raw_series_read_guard.py tests/test_oracle_predictions_read_guard.py
```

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
