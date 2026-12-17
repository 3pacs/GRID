# GRID — agent instructions

This is the shared entry point for Codex, Claude, Gemini and Antigravity.
Read `CLAUDE.md` for the maintained core rules and reference index. The old
running log is preserved byte-for-byte at
`docs/agent-history/AGENTS-legacy-20261125.md`; it is historical evidence, not a
current service inventory. Read matching history when recovering a scoped task.

## Recover the current task

- Inspect Git status, branch, base commit, applicable nested instructions,
  `.coordination.md`, and recent relevant reports before editing.
- Check overlapping PRs and the canonical vault's active claims before taking
  shared ownership. Use the current lane/claim workflow. Do not preempt another
  writer or treat a claim as deployment authorization.
- Before building, consult `docs/MODULE_INVENTORY.md` and search existing modules.
  Extend the existing capability. Follow the reference index in `CLAUDE.md` for
  availability, prediction, research, source receipts and subsystem contracts.
- Delegate only when the current user request or applicable instructions call
  for agent delegation. When dispatch is authorized, use the existing prompt
  template in `docs/AGENT_PROMPT_TEMPLATE.md`.

## Preserve the system's guarantees

- Preserve point-in-time correctness and no-lookahead semantics. Keep source
  capture, availability and publication clocks distinct; repeated reads do not
  make an old observation fresh. Missing, stale and modeled values stay labeled.
- Use parameterized SQL, the existing DB helpers and explicit transaction
  boundaries. Preserve decision-journal immutability and source provenance.
- Use GPU inference through the existing router. Do not recreate retired CPU
  inference services. Paid providers stay off unless `GRID_ALLOW_PAID_LLM` is set
  and the task explicitly authorizes them.
- Keep secrets in approved local stores, never instructions, reports or commits.
  Preserve existing private-use/public-cohort filters and access boundaries.
- Source work and synthetic tests do not authorize ingestion, provider capture,
  backfills, scheduler changes, evaluation admission, trading or deployment.

## New knowledge: act on now, grade on then

Two questions, never mixed. Every read that feeds a decision or a grade
declares which one it answers (its mode) and its cutoff instant.

- **What do we know now?** For acting. The trader and any live decision use
  the latest version of every fact, including corrections, late filings and
  quotes that arrive after their scheduled minute. A late fact is eligible for
  consideration after verified receipt, subject to freshness, quality,
  readiness and authorization gates. A late quote can still be too stale to
  use.
- **What did we know when we decided?** For grading. Backtests, postmortems,
  replays and evidence credit only what had been received by the decision's
  own instant.

The cutoff is an instant, not a date. Decision at 10:00, correction received
at 10:07: a replay of 10:00 uses the original; a decision at 10:08 that passes
its gates may use the correction; the 10:07 receipt does not by itself
authorize a trade. A same-day replay never reads a later same-day correction
from a store that keeps only the newest value.

What keeps both true:

- Event time, receipt time and decision time stay distinct. Receipt is the
  first durable availability of a version to this system: not the source's
  own time, and not a later reread.
- Each corrected version is added with its own receipt. It never overwrites
  the earlier version, and a reread does not reset a receipt.
- Every decision records its instant and exact references to the input
  versions it used, so a decision made on late knowledge stays gradeable.
- A late fact is an event at its real receipt time. It is never backdated, and
  it does not mark the original moment as failed forever.
- A store that keeps only the newest value is a current view: it answers the
  acting question only. If a store cannot reconstruct what it held at the
  cutoff, a grading read fails closed and withholds the value.

Not changed: point-in-time checks on historical evidence are not relaxed and
no safety gate is loosened. Everything under "Preserve the system's
guarantees" applies unchanged.

For reviewers: this is the line review already draws between historical
evidence and live use. `store.observations.read_window_known_at`, with
`as_of_ts` for an instant, is one receipt-aware reader; another store
qualifies when it proves an equivalent receipt contract.

## Reading and running the data (owner, 2026-12-16)

The owner, 2026-12-16: "i want all the different agents to be able to run all the gex/grid data and have access
to all of it. its just data on there, no live trading anyways". The same day: "just say its partial and keep
going. lets see what we can do with what we have instead of waiting for perfect conditions".

- Any fleet agent may read GRID's stores on the server and run tests, replays and analysis on them without
  asking for each run. Work in a folder you made, under processes you started.
- Read the database read-only: `PGOPTIONS="-c default_transaction_read_only=on -c statement_timeout=60000"
  psql -X -d griddb`. The server login can write, so read-only is the reader's job. Other databases on the
  same server are not GRID's: never connect to them.
- Where things are: the Reference Index in `CLAUDE.md` for each subsystem and its ledger, `docs/MODULE_INVENTORY.md`
  for code. The map of server paths, the GEX stores and the forward records is private; it is in the gex
  repository's `README.md`, "Data and analysis map".
- Before testing a trading rule, look it up: `docs/reference/RESEARCH_FINDINGS.md`
  (`GET /api/v1/research/findings`). A second test of a closed question spends data.
- Show data that is incomplete with a label that says so (partial, estimate, delayed) rather than withhold
  it. A label never upgrades: `docs/reference/AVAILABILITY_CONTRACT.md` still decides what a missing, modelled
  or stale number may be called.
- The statement names reading and running. It does not name merges, releases, restarts, migrations,
  activations, ingestion, backfills, scheduler changes, production writes, paid providers or trading.
  "Preserve the system's guarantees" and "Deployment and handoff" stand as written for all of those.
- A registered trial is read only as its registration allows before its look, and a holdout store only by
  its registered use. Access to the data does not change what counts as a look.
- This repository is public. Results written here carry no private values, paths, account details or names.

## Development and verification

- Use the project's `.venv` and current dependency contracts. Python 3.14 setup
  uses `requirements.txt` plus `deploy/python314/requirements-runtime.txt` under
  `deploy/python314/constraints-3.14.txt`. Other supported interpreters follow
  current CI. Do not install dependencies into the system Python.
- Use the Node version pinned by `.github/workflows/test.yml`; respect
  `pwa/.npmrc` engine checks. Frontend dependencies use `npm ci` in `pwa/`.
- Run focused pytest targets for backend work; use a disposable local test DB
  through `GRID_TEST_DB_URL` when needed. Never run destructive tests against
  production. Synthetic tests do not prove PostgreSQL/runtime behavior.
- Frontend changes need the existing `npm test` and `npm run build` checks.
  Run required real-browser/WebGL gates when the affected behavior needs them.
- Before declaring live health, use current service checks and the existing
  error-log audit; a build or passing source test is not a live result.

## Deployment and handoff

- Merges to main need Codex's accept at the exact head, green CI, the merge
  coordinator's ACK and Anik's own typed word. Releases, shared-service
  restarts, migrations and activations are Anik's alone.
- Verify the running service's actual checkout, revision and working directory.
  Use `docs/SERVER-SERVICES.md` and the current deployment workflow. Historical
  `grid_repo`, `astrogrid_dedup` or other tree names are not proof of live source.
- Re-check source hashes and ownership immediately before integration. Preserve
  unrelated edits, stage explicit paths, and do not restart shared services or
  deploy outside task authorization and applicable gates.
- Record material decisions, exact bases, verification and remaining work in
  `.coordination.md` and the appropriate dated report. File through the available
  fleet reporter and inspect its delivery receipt. Put open work in the canonical
  task list. Keep this entry file concise; do not append session transcripts here.
- `.coordination.md` entries append at the bottom, so PRs that each add one
  conflict there when they merge in a batch. Rebase onto current main and keep
  every entry when resolving; never drop another PR's entry.
