# GRID — Claude Code Guidelines

@AGENTS.md

The line above loads the shared agent instructions (`AGENTS.md`) into every Claude
session; they apply together with this file. Historical session entries are preserved
in `docs/agent-history/AGENTS-legacy-20261125.md`; current task coordination is one
file per pull request under `.coordination/` (rule in `AGENTS.md`, "Deployment and
handoff"). `.coordination.md` is frozen history.

This file is the **always-on core**: identity, standing rules, non-negotiable guardrails,
and a load-on-demand index. Heavy reference material lives in `docs/reference/` and is
loaded only when a task needs it (see the Reference Index at the bottom). Keep this file
lean — when you add durable detail, put it in a reference file and link it here.

## Core Principle — better data, better tools than we had yesterday

GRID's standing direction: **prefer finding better data and rebuilding better tools over
preserving legacy exactness.** When an external source (a library, API, or dataset) offers
richer or cleaner data than a hand-rolled implementation, rebuild the tool around the
better data rather than cramming the new source into the old shape. Do not be precious
about reproducing every legacy measurement — a proxy that is as good or better with better
data wins. (Guardrails below are the exception: PIT correctness, SQL safety, and journal
immutability are non-negotiable regardless.)

## Standing rule — session-end reporting (mandatory)

Every agent session on every host calls `agent-report <agent> <slug> <body.md>` (or
`~/scripts/agent_hub/report_to_hub.sh` on Mac mini) before terminating. Body must
summarize: what changed, what was verified, what is blocked, what is left. Reports land in
`00-Agent-Reports/YYYY-MM-DD/` in `~/dev/obsidian-vault` (GitHub `3pacs/obsidian-vault`).
Wrapper paths: `/usr/local/bin/agent-report` on grid-svr/gridz4/redbox/panda/koala;
`~/bin/agent-report` on ocr-node. Token in `/etc/agent-hub/token` (0600) or
`~/.config/agent-hub/token`. Full ruleset: `~/dev/obsidian-vault/AGENTS.md`.

## Project Overview

GRID is a systematic, multi-agent trading intelligence platform. It ingests
macroeconomic/market data from 48 data pullers (all registered in
[[Hermes Scheduler|Hermes scheduler]]), resolves multi-source conflicts using
[[PIT Store|point-in-time]] (PIT) correct methodology, performs unsupervised
[[Regime Discovery|regime discovery]], and runs
[[Walk-Forward Backtesting|walk-forward backtesting]] with an immutable
[[Decision Journal|decision journal]].

**See `docs/planning/ROADMAP.md` for the full 4-week tactical plan and 4-quarter strategic plan.**

## Quick Orientation

A **SessionStart hook** auto-injects live server state + codebase index into every
conversation. If you need to re-orient mid-session, read `.claude/CODEBASE_INDEX.md` — it
has the module function index, DB schema, server ops, and integration map. Run
`/grid-orient` to rebuild the index after major changes.

### Before You Build ANYTHING New

> **Assume any capability that sounds obvious already exists somewhere in the 700+ module
> codebase.** CLAUDE.md is an intentionally-curated subset, not a complete inventory. The
> authoritative full inventory is `docs/MODULE_INVENTORY.md` (700+ modules across 30
> directories with docstrings, APIs, DB I/O, and import graphs).

Pre-build checklist:

1. **Read `docs/MODULE_INVENTORY.md`** — authoritative inventory with APIs and import graphs.
2. **Run `/grid-check-exists <keyword>`** — searches intelligence/ + analysis/ + physics/ +
   features/ + discovery/ + trading/ + oracle/ for similar modules.
3. **Grep for the concept** across those directories if the keyword search doesn't hit.
4. **Read the top 50 lines** of any match to confirm relevance before deciding to extend or rebuild.
5. **If it exists, the task is almost always "extend and wire," not "build new."** See
   `docs/reference/CODEBASE_MAP.md` for known "I almost rebuilt it but it exists" cases.

## Agent dispatch policy

Every backend agent prompt must include the preamble from `docs/AGENT_PROMPT_TEMPLATE.md`.
This enforces grep-before-create discipline and prevents the duplication documented in
`docs/MODULE_OVERLAP_AUDIT.md`.

## Tech Stack

- **Backend:** Python 3.11+, [[FastAPI]], [[SQLAlchemy]] 2.0, [[PostgreSQL]] (production griddb is PostgreSQL 14 without [[TimescaleDB]]; CI tests 14 and 15; the Docker dev database is 15 + TimescaleDB)
- **Frontend:** React 18, Vite, [[Zustand]], served as PWA from [[FastAPI]]
- **LLM:** Local Qwen 3.8 27B on GPU (topology from the 2026-11-05 fleet audit; routing
  changed 2026-11-06). **gridz4** llama-server `Qwen3.8-27B-Q4_K_M` on `gridz4:8080`
  (`llamacpp_z4`) is the primary for LOCAL, REASON and ORACLE. **grid-svr's RTX 3090**
  (`llamacpp_oracle`, Qwen3.8-27B, alias `oracle`, 1 slot, n_ctx 8192) serves on
  **127.0.0.1:18081** via `grid-hermes-3090-oracle.service`. It is the only GPU that is
  independent of gridz4: ORACLE's fallback and REASON's second choice. It shares its
  slot with Hermes and is reachable only from grid-svr. `llamacpp` (100.75.185.36:8086)
  is a socket proxy to gridz4, not a separate GPU. The old :8081 shim is gone; nothing
  listens there. grid-svr Ollama on :11434 is the last local fallback.
  koala, z400, ocr-node, panda and the redbox :8080 default are retired from every
  chain and disabled by default (`_RETIRED_PROVIDERS` in `llm/router.py`).
  **Fail-fast:** local-node calls use a 2 s connect timeout
  (`LLM_CONNECT_TIMEOUT_SECONDS`). A provider that refused its last call is skipped
  for `LLM_PROVIDER_COOLDOWN_SECONDS` (120 s).
  **No CPU-only inference**: the operator retired the `grid-llamacpp` unit on :8080
  (Qwen3.6 GGUF, `NGL=0`, 17.9 GB RAM, answered every embedding call 501) on 2026-09-10.
  Don't recreate it; `server_setup/grid-llamacpp.service` is deleted on purpose.
  **Embeddings** go through `llm.router.embed()` → `EMBED_PROVIDER_CHAIN`
  (gridz4 → i7gen10 RTX 2060 at 100.98.109.92:11434 → grid-svr Ollama, all
  `nomic-embed-text`) and return `None` when no node answers. Paid providers, including
  `gemini` (ahead of `openrouter` in every chat chain), stay gated off behind
  `GRID_ALLOW_PAID_LLM`. See `llm/router.py` for the 3-tier taxonomy (LOCAL/REASON/ORACLE).
  **Quality over speed:** Oracle keeps thinking ON; don't trim reasoning
  (`enable_thinking=false`) to save tokens or latency.
- **Config:** pydantic-settings, environment variables via `.env`

## Server Deployment

- Which checkout each service runs, and how releases reach it: see `docs/SERVER-SERVICES.md`
  and the deploy workflow. Verify a service's running directory and revision; don't infer it.
- **Systemd services** (core, active on 2026-11-06): grid-api, grid-crucix, grid-hermes,
  grid-scheduler, grid-coordinator, grid-worker, cloudflared. Don't restart them by hand:
  push deploys restart grid-api and grid-hermes, and scheduler/intelligence activations go
  through the deploy workflow on Anik's word (see `AGENTS.md`). `grid-llamacpp` (and
  `grid-llamacpp-batch`, `grid-llamacpp-oracle`) still have unit files in
  `/etc/systemd/system` but are disabled and inactive; don't start or restart them.
- **Weekly scheduler activation** (approved by the owner on 2026-12-17; proof-only for now):
  `.github/workflows/scheduler-weekly-activation.yml` runs every Sunday at 02:00 UTC and
  reports whether `grid-scheduler` is behind the live release and what a restart run would
  do. It restarts nothing. Every activation still needs the manual dispatch with the
  acknowledgement. See "Deploy Path (grid-scheduler)" in `docs/SERVER-SERVICES.md`.
- **Public URL**: `https://grid.stepdad.finance` (Cloudflare Tunnel)
- **Role-based auth**: admin (master password) and contributor (user accounts)
- Full reference: `docs/SERVER-SERVICES.md`

## Essential Commands

```bash
# Database
cd grid && docker compose up -d                    # Start PostgreSQL + TimescaleDB

# Backend
cd grid && pip install -r requirements.txt
cd grid && python -m uvicorn api.main:app --reload --port 8000

# Frontend
cd grid/pwa && npm install && npm run dev          # Dev server on :5173
cd grid/pwa && npm run build                       # Production build

# Tests
cd grid && python -m pytest tests/ -v              # Full suite (current count: see the CI Backend Tests summary)
cd grid && python -m pytest tests/test_pit.py -v   # PIT store tests
cd grid && python -m pytest tests/test_api.py -v   # API tests
```

## Architecture Rules (non-negotiable)

<important if="modifying any data query, [[Feature Engineering|feature engineering]], or inference code">
**PIT ([[PIT Store|Point-in-Time]]) Correctness is non-negotiable.** Every data query MUST
use `store/pit.py` to prevent [[PIT Store|lookahead bias]]. Never access future data
relative to the decision timestamp. The `assert_no_lookahead()` guard must pass for all
inference paths.
</important>

<important if="writing SQL or database queries">
**Never use string `.format()` or f-strings for SQL.** Always use parameterized queries via [[SQLAlchemy]].
</important>

<important if="adding or modifying data sources">
**Multi-source [[Conflict Resolution|conflict resolution]]** goes through
`normalization/resolver.py`. Every new data source needs: an ingestion module,
[[Entity Map|entity mapping]] in `entity_map.py`, and PIT-compatible timestamps. Use the scheduler
pattern from `ingestion/scheduler.py`.
</important>

<important if="modifying journal or decision logging code">
**[[Decision Journal|Immutable Journal]]** — entries in `journal/log.py` must never be
updated or deleted. Every recommendation gets logged with full provenance. Validate
confidence/probability are 0-1 and not NaN/infinity.
</important>

## Key Patterns

- **[[Model Governance]]:** CANDIDATE → SHADOW → STAGING → PRODUCTION (see `governance/registry.py`)
- **Graceful Degradation:** [[Hyperspace]]/[[Ollama]] calls return `None` if offline; system operates without them
- **Config:** All settings via `config.py` (pydantic-settings). Copy `.env.example` to `.env`
- **Logging:** `loguru` imported as `log` from config — use throughout
- **Log levels:** Reserve `log.error` for unhandled application bugs. Transient network
  errors, handled-with-blacklist timeouts, and operational git/infra failures use
  `log.warning` so `errors.jsonl` stays signal-rich.

## Error-Log Hygiene

`.server-logs/errors.jsonl` is the canonical operational health signal. To audit it:

```bash
python3 scripts/audit_error_log.py --hours 24            # default: top patterns last 24h
python3 scripts/audit_error_log.py --hours 168 --top 25  # weekly top 25
python3 scripts/audit_error_log.py --new-only            # only patterns absent in baseline week
```

The script normalizes volatile noise (timestamps, [[FRED]] series IDs, hex addresses,
request IDs) so similar-but-not-identical errors bucket together. Run it before declaring
"all green" — it catches regressions the test suite can't.

## Gotchas

- `DISTINCT ON` in `store/pit.py` is [[PostgreSQL]]-specific — SQLite/MySQL will not work
- `assert_no_lookahead()` raises ValueError but does NOT roll back the transaction ([[ATTENTION]].md #8)
- `_resolve_source_id()` auto-creates [[Source Catalog Table|source_catalog]] entries — unknown sources can appear silently (#25)
- `pd.to_numeric(errors="coerce")` in ingestion silently converts bad data to NaN (#13)
- NaN handling varies across modules (ffill limits, dropna timing) — follow the existing module's pattern (#14)
- `ingestion/scheduler.py` is the authoritative scheduler (the old `scheduler_v2.py` no longer exists; don't recreate it) (#39)

## Code Style

- Type hints on all new functions
- Follow existing patterns in each module — don't introduce new frameworks
- Keep API routes thin; business logic belongs in domain modules
- Every new module needs a test file in `grid/tests/`

## Workflow Best Practices

- Start complex tasks in **plan mode** before execution
- Use subagents only when the current user request or applicable instructions call for delegation
- Perform `/compact` at ~50% context usage on long sessions
- Break work into phases — verify each phase works before moving to the next
- After fixing a bug, confirm the fix with a test — don't just eyeball it
- Reference `grid/ATTENTION.md` for the full 64-item audit when fixing issues

## Reference Index (load on demand)

Read the matching file only when the task calls for it — keep this core file lean.

| When you're... | Read |
|---|---|
| Orienting in the tree / checking if something already exists | `docs/reference/CODEBASE_MAP.md` (+ `docs/MODULE_INVENTORY.md`) |
| Touching conviction multipliers, `signal_provenance`, or calibration | `docs/reference/CONVICTION_STACK.md` |
| Generating predictions or signal/thesis logic | `docs/reference/PREDICTION_SOP.md` |
| Changing or judging the Oracle's daily forecasts on 38 single companies (`oracle_breadth_v1`; own-company evidence, graded but feeding no learning) | the docstring of `oracle/breadth.py` |
| Working on options, the oracle engine, or trial-gem-hunter | `docs/reference/SUBSYSTEMS.md` |
| Measuring SPY implied against realized volatility (the D2 panel, its definitions and gaps) | `docs/reference/SPY_VOL_PANEL.md` (+ `analysis/spy_vol_panel.py`, `scripts/spy_vol_panel.py`) |
| Rebuilding SEC ingestion (edgartools) | `docs/planning/SEC_TOOLS_REBUILD.md` |
| Checking what a release was built from, or comparing two before a rollback (commit, build digest, packages, named reviewer) | `docs/reference/RELEASE_RECORD.md` (+ `scripts/release_record.py`) |
| Standing up a web session / hooks | `docs/SERVER-SERVICES.md`, `.claude/CODEBASE_INDEX.md` |
| Returning a number that might be missing, modelled or stale (any API/analytics output) | `docs/reference/AVAILABILITY_CONTRACT.md` (+ `store/availability.py`, `store/observations.py`) |
| Reading or repairing `{ticker}_full` price panels, or anything split/dividend-adjusted | `docs/reference/PRICE_PANEL_BASIS.md` (+ `normalization/entity_map.py` PRICE BASIS POLICY, `scripts/repair_full_panel_vintages.py`) |
| Scoring, confirming or relabelling hypotheses (`discovered_hypotheses`, `hypothesis_registry`) | `docs/reference/HYPOTHESIS_SCORING_V2.md` (+ `intelligence/hypothesis_trials.py`) |
| Ranking an index's stocks on a signal (cross-section factory: discovery runs, sector-aware cards, the queue of published effects) | `docs/reference/CROSS_SECTION_FACTORY.md` (+ `analysis/cross_section_factory.py`, `analysis/cross_section_queue.py`, `docs/research/cross-section-queue.json`) |
| Building or reading the small-cap universe (companies on Tiingo permanent ids, ended names, price and liquidity floors by date) | `docs/reference/SMALLCAP_UNIVERSE.md` (+ `analysis/smallcap_universe.py`) |
| Asking who was in the S&P 500 on a date, with permanent id, price file, sector and earnings nights | `docs/reference/COMPANY_LIST.md` (+ `analysis/company_list.py`) |
| Registering or running edge-search looks (trading-rule hypotheses judged once on fresh data, Hermes edge stream) | `docs/reference/EDGE_STREAM.md` (+ `alpha_research/edge_stream/`) |
| Testing a module-factory candidate on older data before a live slot (the one registered pre-screen look) | `docs/reference/FACTORY_PRESCREEN.md` (+ `analysis/factory_prescreen.py`, the `factory_prescreen_outcome` record in `analysis/ledger_steered_exploration.py`) |
| Conditioning on market state, regime, events or news; standardizing a variable against its own baseline | `docs/reference/MARKET_STATE_RECORD.md` (+ `intelligence/regime/market_state.py`, `baseline.py`) |
| Checking whether a trading rule was already tested (desk / GEX results, verdicts, data spent) | `docs/reference/RESEARCH_FINDINGS.md` (+ `analysis/research_findings.py`, `GET /api/v1/research/findings`) |
| Reading what the agents reported (every `agent_reports` row read once; open items, needs-Anik, coverage, morning digest) | `docs/reference/REPORT_READER.md` (+ `intelligence/report_reader.py`, `GET /api/v1/agent-reports/reads`) |
| Proving what the Research Desk's sources said when read after a session close (leads, declared tests, factory ledger) | `docs/reference/DESK_SOURCE_RECEIPTS.md` (+ `intelligence/desk_source_receipts.py`) |
| Writing or reading the daily desk brief (pre-open and post-close: market state, calendar, trials' counts toward their looks, data problems) | `docs/reference/DESK_BRIEF.md` (+ `analysis/desk_brief.py`, `analysis/desk_brief_sources.py`, `config/desk_brief_sources.json`) |
| Publishing GRID's trading-day state to the vault for the owner's morning brief (Oracle forecasts and abstentions, levels, health; schwab-private labelling) | `docs/reference/DAILY_LAYOUT.md` (+ `analysis/daily_layout.py`, `scripts/daily_layout.py`) |
| Building the 24/7 setup-hunting agents (the `setup-candidate/1` format, the paced subscription-CLI runner for Haiku/Gemini/Luna, kill switch, run ledger) | `docs/reference/SETUP_AGENTS.md` (+ `intelligence/setup_agents/`) |
