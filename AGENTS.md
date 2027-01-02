# GRID — agent instructions

This is the shared entry point for Codex, Claude, Gemini and Antigravity.
Read `CLAUDE.md` for the maintained core rules and reference index. The old
running log is preserved byte-for-byte at
`docs/agent-history/AGENTS-legacy-20261125.md`; it is historical evidence, not a
current service inventory. Read matching history when recovering a scoped task.

## Recover the current task

- Inspect Git status, branch, base commit, applicable nested instructions,
  the coordination entries (`.coordination/`, and `.coordination.md` for
  history up to 2026-12-17), and recent relevant reports before editing.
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

## Research on the data

Use approved datasets and sandboxed fixtures for read-only research and offline replays. Keep test artifacts in
your own scratch workspace and follow the availability contract (`docs/reference/AVAILABILITY_CONTRACT.md`):
label missing, delayed and modeled values; never present them as verified. Follow each registration's access
and look rules. This guidance does not grant access or authorize production changes, data exports, provider
calls or trade execution. Authorized operators use their private runbook for connection and evidence-handling
details.

- To find code and each subsystem's contract: the Reference Index in `CLAUDE.md` and `docs/MODULE_INVENTORY.md`.
- Before testing a trading rule, look it up: `docs/reference/RESEARCH_FINDINGS.md`.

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

- A merge needs an independent accept at the exact head (Codex's, or another
  reviewer's when Codex wrote the change), green CI and the merge coordinator's
  ACK. A new push voids the accept and the ACK, and an open HOLD blocks the
  merge.
- A code-only change that meets this with Codex's accept does not wait for the
  owner's word; with another reviewer's accept it still does. Code only means:
  the merge and its deploy cause nothing beyond building and switching to the
  new release and restarting the services every push restarts.
- Restarts of any other service, activations, migrations, deletions and data
  changes need the owner's yes each time. If the merge itself would cause one
  (a migration the deploy applies, a unit it starts, a job that writes or
  deletes on its first run), get that yes before the merge, or put the effect
  behind a switch only the owner turns. Trades and releases stay the owner's
  alone. The clean-up of unused releases that every deploy runs is a deletion:
  it needs the owner's yes for that merge, or a standing one.
- One automatic activation is approved (the owner, 2026-12-17): weekly, Sunday
  02:00 UTC, `grid-scheduler` onto the live release, in
  `.github/workflows/scheduler-weekly-activation.yml`. That workflow is
  proof-only: it reports and restarts nothing until a reviewed change supplies
  an idle proof and sets its mode to restart. Until then every activation still
  needs the manual dispatch with the acknowledgement.
- One queue merges GRID (Anik, 2026-12-29): the GRID project on claude.ai runs
  it, and no other session merges a pull request here, the daily milestone
  driver included (2027-01-02). It merges one at a time, each after the
  previous deploy is healthy, because `deploy.yml` keeps only one run waiting and cancels an older one. Right before each merge it checks that no
  `deploy.yml` run, from a push or a manual dispatch, is queued, pending or in
  progress. After a merge from outside the queue it first waits until every such
  run has finished healthy. To ask for a slot, comment on your pull request with
  "Merge queue: ready", the exact accepted head, a link to the accept, and
  anything the merge does beyond a normal deploy (a migration, a restart, an
  activation, a data change). Then leave the merge to the queue. Being in the
  queue replaces none of the approvals above.
- Verify the running service's actual checkout, revision and working directory.
  Use `docs/SERVER-SERVICES.md` and the current deployment workflow. Historical
  `grid_repo`, `astrogrid_dedup` or other tree names are not proof of live source.
- Re-check source hashes and ownership immediately before integration. Preserve
  unrelated edits, stage explicit paths, and do not restart shared services or
  deploy outside task authorization and applicable gates.
- Record material decisions, exact bases, verification and remaining work in
  the pull request's own coordination file (next item) and the appropriate dated
  report. File through the available fleet reporter and inspect its delivery
  receipt. Put open work in the canonical task list. Keep this entry file
  concise; do not append session transcripts here.
- Coordination entries are one file per pull request, so two pull requests
  never edit the same file: `.coordination/<YYYY-MM-DD>-<branch-slug>.md`. The
  date is the UTC date the entry is first written; it does not change later.
  The slug is the branch name in lower case, with each run of characters other
  than `a-z` and `0-9` replaced by one hyphen. The content keeps the shape
  entries always had: date, agent, branch, base, what changed, what was
  verified, what is left. Later work in the same pull request edits that file.
  Never edit another pull request's file. Read the directory in file-name
  order, or search it with `git grep`.
- `.coordination.md` is frozen history (2026-12-17). Add no entry to it, and do
  not rewrite or reorder its lines. A pull request that already appends there
  moves that entry to its own file the next time its branch changes.
  `tests/test_coordination_entries.py` fails on an entry dated after the freeze
  in the old file and on a misnamed file in the directory.
