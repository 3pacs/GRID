# D0 research contract — event scanner (D1) and SPY volatility lab (D2), v0 (revision 10 owner-signed 2026-12-13; revision 9 owner-signed 2026-12-12)

<!-- D0-CONTRACT-BODY-BEGIN -->

| Field | Value |
|---|---|
| Issue | #1129 (roadmap #1128; extends #960, does not replace it) |
| Version | `d0-contract-v0`, **revision 10** (revision 10: D1 on the forward window: the burn-in and W₀, receipts, sector, breakpoints, power gate and outcome prices, §10.9; revision 9: a qualified G15 exception is the route for D1 price-only closes, a listing-venue rule, and how D1 universe refusals and identity look-ahead are counted, §10.8; revision 8: the independent reviewer is an independent Claude reviewer session, §10.7; revision 7: D2-H1 struck, §10.6; revision 2 answered the reviewer's first pass; revision 3 added the G11 SKEW receipts and the G6 status, §10.1; revision 4 adds the D2 daily-conditioner rule, §10.2; revision 5 answers the reviewer's re-checks of 88768412 and 217d9c91, §10.3; revision 6 makes historical D1 results diagnostic-only, §10.4) — **revision 10 signed by the research owner 2026-12-13** (§10.9); revision 9 was signed 2026-12-12 (§10.8), revision 8 on 2026-12-08 (§10.7), revision 7 on 2026-11-26 (§10.6) and revision 6 on 2026-11-14 (§10.5), all superseded. The reviewer has not signed the admission manifest, and nothing is admitted |
| Drafted | 2026-11-12, Claude, from origin/main `b27a2065` |
| Research owner (signs) | **Claude** (named by the operator 2026-11-12). **Revision 6 was signed 2026-11-14** (superseded) on the operator's "Yes, sign and pin", after the reviewer accepted revision 6 at `5e7c34aa`. **Revision 7 signed 2026-11-26** on the operator's "Sign and pin revision 7", after the reviewer's scoped ACCEPT of the draft at `b35d7928`. **Revision 8 signed 2026-12-08** on the operator's "Yes, both", after the independent reviewer's ACCEPT of the draft at `eb8babcb`. **Revision 9 signed 2026-12-12** on the operator's SSH signature of the revision 9 statement (signature file sha256 `71427b8d2df0a658ca96b9cde0a6ecc7e6cf57623a2ad22b5011dab2041be6f7`), after the independent reviewer's ACCEPT of the draft at `a2f5392fca2c2efb923b5581452ece95e2782f39`. **Revision 10 signed 2026-12-13** on the operator's SSH signature of the revision 10 statement (signature file sha256 `be3d43ab44b57884dfecae63c7e7617e0bdb53fa3081390f0de5bed833e7a9ce`), after the independent reviewer's ACCEPT of the draft at `33316ea689259763a91e4450b72fe73ec4e5632f`. The body hash is pinned as `D0_CONTRACT_BODY_SHA256` in `analysis/d0_manifest.py`, checked by a test |
| Independent reviewer (signs the admission manifest) | **An independent Claude reviewer session** (named by the operator 2026-12-08, revision 8; §10.7 sets who qualifies and the key rules). Reviewer for revisions 1 to 7 and the G14 source reviews to 2026-11-25, kept as history: **Codex** (named by the operator 2026-11-12). First pass received 2026-11-13: **REQUEST_CHANGES** on head `bf03b8e0`; revision 2 answers it (§10); revision 3 adds measurements only (§10.1); revision 4 adds one D2 rule (§10.2). Re-checks of `88768412` (2026-11-13) and `217d9c91` (2026-11-14): **REQUEST_CHANGES**; revision 5 answers both (§10.3). Re-check of `222e9083` (2026-11-14): **REQUEST_CHANGES** on historical availability only; revision 6 answers it (§10.4). Re-check of `5e7c34aa` (2026-11-14): **ACCEPT**, draft source-review PASS. That is not a signature, admission, holdout access, merge or release |
| Signing order | reviewer's first pass on this draft → owner revises and signs (body hash pinned) → reviewer runs §8 and signs the admission manifest per hypothesis |
| Body hash | computed at signing over the text between the `D0-CONTRACT-BODY` markers (LF-normalised sha256), then pinned the house way: a `D0_CONTRACT_BODY_SHA256` constant checked by a test, as `analysis/gex_intraday_prereg.py:36` does |
| Machine-readable manifest | `docs/research/d0-coverage-manifest-v0.json` |

**Status of every number in this file: frozen for `d0-contract-v0`.** The research owner signed revision 10 of this body on 2026-12-13; it supersedes revision 9, signed 2026-12-12
(revisions 6, 7 and 8, signed 2026-11-14, 2026-11-26 and 2026-12-08, are superseded too) and revision 10's hash is pinned, so any edit to the body fails the pin test. A change is a new
contract version with a new pin, recorded before any outcome is read; after an outcome is read it also
needs fresh evidence, never a free retry. Signing freezes the rules. It admits nothing: admission still
needs the reviewer's signature, the G14 verifier and §8 for each hypothesis.

**Not authorised by this document:** provider collection, spend, schema changes, scheduler/timer changes,
historical repair, merge, deploy, empirical scoring, promotion, brokerage orders. Each keeps its own gate.

---

## 1. Existing-work map (extend, do not rebuild)

Protocol machinery D0 reuses. Every row is on main unless marked.

| Need | Existing owner on main | What it already enforces | Live? |
|---|---|---|---|
| Discovery/holdout split, purge-by-construction, block-permutation null, BH-FDR over all declared trials | `analysis/offline_research_proof.py` (S08/S09) | write-once `discovery-frozen.json` / `holdout-result.json`; holdout refuses a changed manifest | no wiring |
| Embargoed CV, PBO/DSR | `alpha_research/validation/overfitting.py`, S11 overfit gate | purge + embargo | no |
| Alpha spending across sequential families, single-use windows | `analysis/ledger_steered_exploration.py` (S11) | α_k = q/(k(k+1)), q ≤ 0.10; Holm within run; `touched_windows()` | ledger path unset in config (`HYPOTHESIS_TRIAL_LEDGER_PATH=""`) |
| Candidate recorded before data is read; abandonment = failure; screen refuses touched windows | `evals/e3` E3A (e3-v1) | `screen` checks S11 `touched_windows` overlap | files only; E3B (e3-v2) code present but RELEASED.json says draft |
| One forward look per scientific pair | `analysis/research_forward_log.py` (S10) | single pre-registered look; prereg sha pinned | timer template not installed |
| Forward scoreboard, PIT price resolution, cost model, `registered_at` rule | `evals/e2` | outcomes before `registered_at` go to `pre_registration` | timer template only |
| Look-ahead canary, vintage immutability | `evals/e1` | PR-time gates | CI |
| SPY GEX forward log | `paper_log/gex_levels/` (#647), prereg `docs/paper_log/gex-levels-v1-preregistration.md` | one evaluation at 60 valid sessions; Bonferroni 0.0167 | install script prints a crontab only |
| SPY GEX intraday families | `analysis/gex_intraday_prereg.py`, `docs/paper_log/gex-intraday-v1-preregistration.md` | 5 sub-families, fixed k, stage-0 power gate | **every hypothesis BLOCKED_INPUT / BLOCKED_PRICE_CONTRACT** (no pre-open capture, no certified auction prices) |
| Intraday context / vol-repricing controls | #813 / #916, `scripts/intraday_lab/` | exact contract identity, first-receipt clocks, bid/ask with size | synthetic, UNVALIDATED |
| Spent ensemble record | #1065 (open) | six looks v1–v6 FAIL; 492 cumulative trials | paper only |
| Price-basis repair | #1084 / #1067 / #1072 / #1098 / #1100 / #1096 / #1099; #1086 open | retractions by run_tag; PIT reads before the retraction reproduce old values | applied 2026-11-09/10 |

**Window registry decision.** D0 does not invent a window format. Inspected periods are written as S11
allocations / E3 `stage_entered(screen, window=…)` records keyed by `identity_sha256`. Two gaps need an
owner-approved S11/E3 version bump before D2 can use them natively: (a) no slot for option-contract identity
or intraday horizon (horizons are integer sessions), (b) no record kind for "data inspected but not tested".
Until then the manifest's `inspected_windows` list (§4) is the authoritative record, and E3 `screen` cannot
be relied on to refuse D2 overlaps.

D1 modules to extend (none replaced):

| Module | Writes | Live caller | First-availability clock | Blocking defect for causal use |
|---|---|---|---|---|
| `intelligence/business_news_parser.py` | `business_events` | scheduler, every 6 h | **missing** (only article `published_at`) | cross-outlet stories not deduped |
| `intelligence/deal_detector.py` | `deal_pipeline` | scheduler, every 6 h | **missing**; `detected_at` = article time or NOW() | `updated_at` overwritten per stage (no stage history) |
| `intelligence/event_sequence.py` | — (read-only) | API, forensics, pattern_engine | **missing** | G6. #1145 (merged 2026-11-12) reads `signal_sources` by column name and times filings by `filing_date`. Codex's reader guards (8befc05e, integrated as `25467893`, **merged and deployed in #1167 (`99dbd52a`, 2026-11-13)**) go further: signal events carry a timing hold, and calendar/filing rollups are withheld until release/version receipts exist |
| `intelligence/causal_links.py` (+ `causation*`) | `causal_links` | systemd template | **present** (`known_at` + basis), but `known_at` = end of `earnings_date` for calendar rows | G7: accepts `earnings_calendar` compat stubs as releases. 8befc05e holds that timing in the three direct `causal_links` readers (deployed in #1167, `99dbd52a`). `causation_graph` calendar reads and persisted `causal_chains` are **not** covered and remain unqualified |
| `intelligence/actor_network.py` + `actors/` | `actors`, `wealth_flows`, `actor_connections` | Hermes, 6 h | missing | CIK→ticker from the current `company_tickers.json` only |
| `intelligence/sleuth_intersections.py` | `investigation_leads` | Hermes, daily | proxied by `signal_sources.created_at` | — (keeps #1071 construction rules) |
| `intelligence/forced_flow_monitor.py` | `forced_flow_briefings` | Hermes 06:00–06:40 **UTC** (docstring says ET) | n/a | ignores holidays; FOMC dates hard-coded for 2026 |
| `people_events` (migration `people_events_20260927`) | `people_events` | **no scheduled materializer** | **present** (`known_at`, `known_at_basis`, `dedup_key`, supersede/retract) | stale since 2026-07-01 |
| `intelligence/security_master.py` | `security_master` (22,401 rows), `security_identifiers` (`valid_from`/`valid_to`) | — | — | no D1 module uses it; seed never flips `is_active` |
| #1050 / #1051 / #1090 (open drafts) | SEC periods, AV transcripts, company documents | — | present in design | unmerged; #1051 stops new earnings stubs but does not repair existing ones |
| Foundation source kit `25f7a982` (Codex, unmerged) | — | — | — | **SOURCE-READY evidence only**: scoped independent source approval for its offline tests; includes the `commit_visibility_unproven` refusal (§2). Not research admission, not release approval |
| #1141 (merged) native-volume calendar | — | — | — | pins one calendar for the GEX native-volume reader. It does **not** certify product-expiration, FOMC or roll schedules, and grants no new source or capture authority. Holiday and calendar-estimate defects elsewhere (`forced_flow_monitor`, G12) are not fixed by it |

---

## 2. Clocks

### 2.1 Input clocks: every admitted input carries all six

An input enters a decision only if all six are known; otherwise it is `EXCLUDED_UNKNOWN_AVAILABILITY`.

1. **Observation / event time.** What the value describes.
2. **First public availability.** When anyone outside could first have known it. When only a proxy is
   available, the proxy is named. Example: the EDGAR acceptance datetime is first **SEC-public**
   availability. It is not necessarily the first public announcement, since a company release or a news
   wire can come earlier. Rules built on it use a conservative SEC-delayed entry and never claim to capture
   the earlier move.
3. **Retrieval / ingestion time.** When GRID's process received it (`pull_timestamp`, `registered_at`,
   `vintage`).
4. **Durable system visibility.** When the exact version became visible to readers **after commit**. This is
   not the ingestion timestamp:
   - `people_events.ingested_at` is the transaction start;
   - revision `recorded_at` is written before commit;
   - `known_at` can tighten later.

   Until a durable exact-version visibility receipt exists, covering corrections and retractions, clock 4 is
   `UNPROVEN`. Historical feature admission is refused, as source kit `25f7a982`'s
   `commit_visibility_unproven` refusal does. A receipt prototype is not a qualified producer (gap G13).
5. **Calculation time.** When the derived value was computed.
6. **Decision cutoff.** The instant the research rule acts. It must be ≥ clocks 2, 3 and 4 for every input,
   plus the registered order latency. Only prices **observed at or before** the cutoff may set direction,
   eligibility or ranking. A track may fix an earlier price-observation cutoff than its decision time; D1
   does (§5.1: prices observed by the day-0 close O, decision at the later deadline D).

### 2.2 Outcome clocks are separate

- **An outcome is not an input.** It is the entry and exit prices and the horizon return.
- **Each outcome has its own clock and provider contract.** An outcome stays `PENDING` until its horizon has
  matured and its price is available under that contract.
- **A late, missing or revised outcome stays `PENDING` / `UNAVAILABLE`.** It is never backdated into the
  decision, and it never changes a decision already made.
- **Forbidden:** requiring that an outcome be "present as of the decision time", or reading one before its
  horizon matures.

### 2.3 Corrected history

- **Retrieval time stands in for availability only in the forward period.** It may stand in for first
  availability or visibility there, never for history reconstructed today.
- **Revisable knowledge is read as of the decision cutoff.** This covers estimates, filings, relationships,
  availability, sector and universe membership.
- **The single exception is the pipeline-repair rule in §7.7.**

---

## 3. Coverage matrix (summary; full detail in the JSON manifest)

### 3.1 D2 — SPY inputs

| Input | Custody | Coverage | Clocks | Status for D2 |
|---|---|---|---|---|
| `options_capture_batches` / `options_snapshots_all`, SPY, Cboe delayed (~15 min) | GRID griddb, append-only | **2026-10-01 .. 2026-11-11, 30 sessions, 359 batches** (measured 2026-11-12) | batch `registered_at`, `capture_started/completed_at`; per-contract quote time absent; spot clock only from 2026-11-10 | forward-only; too short for any historical claim; OCC symbol not stored, no bid/ask size |
| `options_daily_signals` / `spy_iv_*` features | GRID | same as above | obs = release = snap date | diagnostic; "25-delta" is a ±10 % moneyness proxy |
| CBOE VIX / VIX9D / VIX3M | GRID `raw_series` | VIX 1990-01-02 .. 2026-11-10; VIX9D from 2011-01-04; VIX3M from 2009-09-18 | daily close; pull_timestamp | **CANDIDATE_UNREVIEWED**. Proposed for regime conditioning as the prior session's close, read under the §6.1 daily-conditioner rule. "Published after the close" is an assertion, not a checked historical first-availability receipt. Measured 2026-11-13 (`d0-receipts/vix_*`, `vintage_20260409`): `vix_spot` carries real Cboe prints on non-session days (from 2022-05-30, every NYSE holiday except New Year's Day, Good Friday and Christmas; also the 2004-06-11 and 2025-01-09 closures); CBOE, FRED and yfinance agree on them. The 2026-04-09 yfinance vintage holds 1,640 rows more than 5 % off the other sources, superseded on 2026-04-10. The whole vintage (9,134 rows) was retracted on 2026-11-13 as bookkeeping (run_tag `vix-spot-yf-20260409`, `d0-receipts/vix_0409_retraction*`); no date was served from it before or after. Only one of them (obs 2026-04-09) is a first release. VIX9D/VIX3M were not measured |
| CBOE SKEW (`skew_index`) | GRID `resolved_series` | **1990-01-02 .. 2026-11-11**, 9,268 dates (measured 2026-11-13, query receipt `d0-receipts/g11_skew_coverage`). Since 2026-03-26 the only `vix_spot` dates without SKEW are 4 US market holidays; 50 such dates over the full history, not itemised | daily close; first resolved vintage 1 day after obs for 150 of 160 dates since 2026-03-26, 2–6 days for 10. Rows for 2026-03-26 .. 11-11 were committed by the 2026-11-13 backfill (clock 4 **UNPROVEN**) | **CANDIDATE_UNREVIEWED**, on the same terms as VIX: "after the close" is an assertion, not a first-availability receipt (G11 coverage closed) |
| Schwab chains / quotes / 1-min bars | process-local only, `persist_allowed=False`; no redistribution | live only | provider quoteTime + receipt time | live inputs for forward shadows; no history; no aggressor side |
| Polygon `/v3/snapshot/options` | — | 403, puller SKIPPED | — | unavailable |
| SPY 1-min bars, Polygon | offline research copy (GEX repo scratch) | rolling ~2 yr (2024-11 ..) | bar end | inspected (§4); not GRID custody |
| SPY 1-min bars, XNAS.ITCH | offline research copy | 2022-11 .. 2026-11 | bar end | inspected (§4) |
| OPRA cbbo-1m, near-spot 0DTE strikes | offline research copy | 2022-11-14 .. 2026-11-09 fetched; vendor history from 2013 | quote in force at minute end | inspected 2022-11-14 .. 2026-11-09. Pre-2022-11 not fetched by this lane. In revision 7 it is not a candidate replication window for the 0DTE short iron fly family (spent by the SPXW look, §4); any future replication is a separate, separately authorised, non-independent registration (§6.5). Other families are not presumed untouched (§4) |
| OPRA open interest (statistics, stat_type 9) | offline research copy | 2022-11-14 .. 2026-03-25 rebuilt books | published ~06:30 ET from the prior close (PIT-safe) | inspected |
| SPY trades with aggressor side (XNAS.ITCH) | offline research copy | 2022-11 .. 2026-11 | trade time | dev 2024-11 .. 2026-11 inspected for edge8; 2022-11 .. 2024-11 unread for edge8 only |
| Tiingo SPY adjusted daily | GRID key; offline copy for edge3 | 1993 .. | daily | inspected for calendar rules 1993 .. 2026-11-10 |

The longest SPY options history lives outside GRID custody. Moving the qualified subset into GRID (#1132,
#1108 snapshots) is the first D2 gap; D2 results computed on research copies are admissible only with the
copy's file hash recorded in the admission manifest.

### 3.2 D1 — business-event inputs (measured on griddb 2026-11-12, read-only)

| Input | Rows / coverage | First availability | Identity | Status for D1 |
|---|---|---|---|---|
| `people_events` channel `form4` | 4,461,947 live rows; known_at 2006-01-04 .. **2026-07-01**; 16,599 CIKs | `known_at_basis = filing` (filing date; no EDGAR acceptance time) | CIK + ticker + `security_id` | best substrate; stale 4.5 months |
| `signal_sources` `insider` / `quiverquant:insider` | 20,806 (2018-08 .. 2026-11-10) / 60,408 (2002-03 .. 2026-11-10) | `created_at` (ingest) | ticker | already scored NO_EDGE in edge-report-forward-20261106 |
| `insider_trades` | 20,013 rows, 2,253 tickers; `filing_date` filled on **2,897** | partial | ticker | not admissible without filing date |
| `earnings_events` (SEC) | 8-K 4,623 (1,354 tickers), 10-Q 1,556, 10-K 81 … filing dates **2026-02-19 .. 2026-11-10** only | `filing_date` (date-only; no acceptance time) | CIK, accession | forward-only; no history |
| `earnings_calendar` (yfinance + compat stubs) | 10,508 rows, 1,203 tickers, 2002-07 .. 2027-04; **2,131 rows whose `earnings_date` equals a SEC `period_end`** | none for estimates (overwritten, `pull_timestamp` reset) | ticker | stub rows refused; estimates not PIT |
| `business_events` | 1,944 rows, 2026-03-12 .. 2026-11-12 | missing | regex ticker | evidence-only (secondary source on cards) |
| `deal_pipeline` | 1,659 rows, 2026-03-12 .. 2026-11-11 | missing | name strings | evidence-only |
| `supply_chain_edges` | 857 rows, as_of 2015-12-31 .. 2026-07-14 | 10-K filing date of the **latest** 10-K only | name slugs | not admissible historically (no change history) |
| `causal_links` | 2,358 rows, 2026-09-01 .. 2026-11-11 | present | ticker | forward-only |
| Index additions/deletions | **no source** | — | — | family unavailable |
| Liquid-equity universe | **no point-in-time universe** (hard-coded ~100 names; Tiingo tier snapshot 2026-03-31) | — | — | blocks every historical D1 look |

---

## 4. Inspected / spent periods (binding)

A family may not be tested again on a window listed here; a revisit is a new registration on new data.

| Ledger | Family | Window inspected | Verdict | Record |
|---|---|---|---|---|
| GEX panel_trials row 10 | volume-climax fade | Polygon SPY 1-min 2025-05 .. 2025-12 (and 2026 in-sample) | FAIL | #1133 |
| GEX range-offsides (41d2181) | range fakeout fade | 2026-03-25 .. 2026-11-04 | FAIL | #1133 |
| GEX edge 1 DAYSIDE | late-day prior-close side | 2025-04-02 .. 2026-03-24 | FAIL | #1133 |
| GEX rules-2 level fade | shadow level fade | first 30 entries from 2026-11-04 | FAIL | #1133 |
| GEX edge2 (c5051ea) | option flow, skew shock, vol-gamma magnet, overnight shares | dev 2024-11 .. 2026-11; holdout 2022-11-14 .. 2024-11-08 | FAIL ×4 | #1133 |
| GEX edge3 (2ee3eff) | turn of month, pre-FOMC, VIX spike, pre-holiday (daily) | dev 1993 .. 2012; holdout 2013-01-02 .. 2026-11-10 | FAIL ×3, UNDERPOWERED ×1 | #1133 |
| GEX edge4 (7c6cc9a) | pin-range/2, gamma-break/1, em-exhaustion/1 replay | 2022-11-14 .. 2026-03-25 | FAIL ×3 | #1133 |
| GEX edge5 (9f664a8) | day-type levers (gamma sign, iv drift) | dev 2024-11-11 .. 2026-11-09; holdout 2022-11-14 .. 2024-11-08 | FAIL, UNDERPOWERED ×2 | #1133 |
| GEX edge6 (cb7b213) | 0DTE short iron fly | 2022-11-14 .. 2026-11-09 | **PASS 12:00/14:00/15:00**, FAIL 09:35 | #1133 |
| GEX edge7 (6b90351) | pin setups | 2022-11-14 .. 2026-11-09 | FAIL ×3, UNDERPOWERED ×1 | #1133 |
| GEX edge8 (dev only, 73ffc1d) | trade-flow turn markers | dev 2024-11 .. 2026-11 | not yet registered | #1133 |
| #1065 v1–v6 | ETF rotation / trend / vol-managed / mean reversion / inverse-vol / regime top-3 | weekly 2017-01 .. 2026-10 (v6 also Kenneth French 1926 .. 2026) | FAIL ×6; 492 trials | #1065 |
| #647 gex-levels-v1 | SPY GEX levels | forward from its registration | interim only | #647 |
| GEX edge6 follow-up: SPX (fb0c73b, 3fbba8d, 059876a) | the 15:00 short iron fly on SPXW; 14:00 and 14:30 entries reported only | sample A 2016-11-15 .. 2022-11-11 and sample B 2022-11-14 .. 2026-11-09 | FAIL on both samples | revision 7, G5 reconciliation |
| GEX edge9 | analog library of SPY intraday moments (price paths, no option premium) | burn-in 2018-05-01 .. 2018-12-31; holdout trades 2019-01-02 .. 2022-11-11; development 2022-11-14 .. 2024-11-08 | look result exists | revision 7, G5 reconciliation |
| GEX eod-flows and playbook evidence cuts | SPY and QQQ late-day follow; decision-minute to close SPY moves (exploratory) | 2018-05-01 .. 2026-11-10 | exploratory, no verdict | revision 7, G5 reconciliation |
| GEX edge10, edge11, edge12 | equity cross-section families (daily; no SPY option data) | edge10 holdout 2018-06-01 .. 2022-12-30; edge11 2018-08 .. 2026-11; edge12 dev 2010-01-04 .. 2022-12-29, holdout 2022-12-30 .. 2026-11-12 | see their records | revision 7, G5 reconciliation |
| GEX gamma-vol, part 1 | dealer gamma against next-session volatility (exploratory regression and ladder look); outside the target window, no SPY option premium before 2022-11-14 | option data: the trailing free year only (first fetched session 2025-11-19, through 2026-11-09); regression sessions 2022-11-14 .. 2026-11-09 | exploratory, no verdict | revision 7, G5 reconciliation |
| GEX gamma-vol, part 2 | a long daily index-gamma series against volatility over the next 1, 5 and 21 sessions (judged). It overlaps the target window by date only: a daily-series family, not option premium | fit through 2019-12-31; check 2020-01-02 .. 2026-11-17 | see its record | revision 7, G5 reconciliation |

Consequence for D2: **no untouched historical intraday SPY 0DTE window exists from 2022-11-14 onward.**
Revision 7: that window is spent for the 0DTE short iron fly family (2016-11-15 .. 2022-11-11 was judged on SPXW, rows above). No other family is presumed untouched: each needs a family-specific reconciliation against this ledger before any fetch, without opening a protected reservation (edge3's daily-SPY holdout, the insider reservations). Options history exists before 2022-11-14 (OPRA from 2013), where SPY had Monday/Wednesday/Friday
expiries rather than daily ones.

Equity and event looks already run or reserved:

| Ledger | Family | Window | State |
|---|---|---|---|
| VS1 insider density v1–v3 | Form 4 buyer density vs sector-ETF-relative return | discovery windows in each prereg | Stage-0 power FAIL |
| VS1 v4, v5, v7 | same | — | superseded unopened |
| VS1 v6 | same, ticker-reuse bound | — | STOPPED, power 0.480 |
| **VS1 v8** | same | discovery 2008-01-01 .. 2020-01-01, **holdout 2020-01-01 .. 2026-07-01 reserved** | registered; no outcome in repo |
| VS1 sectors v2–v4, v6 | 10 other sectors | discovery 2012–2019, holdout 2020+ | registered, unopened (v6 bound to v8 windows) |
| trade-edge-v2 | insider buys ≥ $500k, 30-session excess vs SPY | forward from 2026-10-07 | no result in repo |
| hypothesis-forward-v1 (S10) | frozen scan candidates | forward from 2026-09-26 | no result in repo |
| edge-report-forward-20261106 | every `signal_sources` source | to 2026-11-06 | all NO_EDGE (insider 47.9 %) |
| astrogrid-celestial-equity-v1 | index levels | 2017 .. 2026-10 | no comparison passed |

Consequence for D1: **Form 4 insider tests belong to the VS1 lane.** D1 opens no new insider look on
2008 .. 2026-07; insider evidence may appear on cards as labelled context only.

---

## 5. Track D1 — event-and-relationship scanner, v1

### 5.1 Frozen scope

- **Universe:** US-listed common stocks (a historical D1 look reads only companies that the G15 venue rule shows registered on a US national securities exchange through the event's price request; every other event is refused and counted, §10.8) whose trailing 60-session median dollar volume is ≥ $20 M, measured
  over the 60 sessions **ending the session before acceptance**. Computed from Tiingo EOD including delisted
  names (existing key, no new vendor). No future-informed liquidity or universe selection. Identity through `security_master` / `security_identifiers` valid at the event date;
  ticker reuse resolved by CIK. Until this universe exists (gap G3) no historical D1 look can run.
- **Families (k = 2 evaluated, 1 evidence-only).** Chosen for source quality, not for expected return:

| ID | Family | Event source and first-availability clock | Evaluated? |
|---|---|---|---|
| D1-F1 | Earnings release | SEC 8-K **Item 2.02** (Results of Operations), first availability = EDGAR acceptance datetime from the filing header; replaces `earnings_calendar` dates entirely | yes |
| D1-F2 | Material agreements and completed deals | SEC 8-K **Items 1.01 / 2.01 / 1.02**, same clock; `deal_pipeline` / `business_events` headlines attached as secondary evidence with their clock gap shown | yes |
| D1-F3 | Insider open-market purchases | `people_events` form4, `known_at` = filing | **evidence-only**; evaluation stays with VS1 v8 / trade-edge-v2 |

  Not in v1: customer-supplier links (no change history), index additions/deletions (no source),
  OPEX/FOMC forced flows (calendar defects; SPY flows are D2's), headline-only deal news.
- **Clocks (one price-observation cutoff O and one decision deadline D per event; daily data only in v1).**
  - **Acceptance A:** the EDGAR acceptance datetime. This is the SEC-public proxy (§2.1).
  - **Session closes are the actual ones.** Every close below is the session's actual regular close from
    `ingestion/market_calendar.py` plus the #1100 corrections: 16:00 ET, or 13:00 ET on an NYSE early close.
    16:00 is never assumed.
  - **Day 0:** the first regular session whose actual close is **strictly after A + 5 minutes**. So an
    acceptance more than 5 minutes before that day's close (before 15:55 ET, or 12:55 ET on an early close)
    falls on that day; a later or after-close acceptance falls on the next session.
  - **Reference price P₋₁:** the last regular-session close **before** A.
  - **Price-observation cutoff O:** the actual close of day 0. Direction, eligibility and ranking use only
    prices **observed** at or before O: P₋₁ and the day-0 close C₀.
  - **Operational decision deadline D:** 20:00 ET on the calendar day of day 0, which is later than O.
    The decision is made at D, never at O. 20:00 is a fixed margin chosen before any data is read, not a
    measured publication time. Every input, C₀ included, must be available by D under §2.1 (clocks 2, 3
    and 4 at or before D):
    - **Forward period:** C₀'s retrieval time and durable-visibility receipt must both be at or before D.
    - **Historical windows: availability by D is unknown.** GRID did not retrieve these closes at the
      time, and nothing held shows that a given close, in the version read today, existed by 20:00 ET
      ("the same evening" is not a 20:00 bound). A historical run may read C₀ only under the label
      `PROXY_EOD_BY_DEADLINE`, which names the gap and does not fill it:
      - its clocks 2, 3 and 4 stay **unknown**, never treated as timely;
      - its late-input exclusion cannot be applied, because no historical observation shows which closes
        missed D, so no historical event is `EXCLUDED_LATE_INPUT` and the miss rate is reported as unknown;
      - every result built on it is **DIAGNOSTIC_ONLY / NOT_ADMITTED**. It cannot satisfy any D1 GO,
        RETIRE or HOLD verdict (§5.4), any admission (§8) or any claim beyond a description.
      - §7.7's repaired-price exception covers the price **basis** only; it does not establish publication
        time.

      The only route to a judged historical D1 result is gap G15: a price-only availability exception tied
      to a named source, version and basis and to retained evidence. It must state which clocks it does not
      establish and which claims stay forbidden, and be qualified before any judged look. Until G15 is
      closed, the D1 holdout (§5.2) stays unopened. Once G15 is qualified, the price inputs it covers (P₋₁, C₀ and the volatility-window closes) are read under it and not under `PROXY_EOD_BY_DEADLINE`. For §5.4 and §8, its checks stand in place of their clock-2 and clock-4 receipts (§10.8). Their clocks 2, 3 and 4 stay unknown and are reported so, and the exception's forbidden claims bind every result built on them.
    - **Late or missing C₀:** an event whose C₀ is not available by D is `EXCLUDED_LATE_INPUT` and counted
      (§7 rule 4). It is skipped, never deferred to a later session, and C₀ is never backdated to D.
  - **Order latency (registered):** the entry is a market-on-open order for day +1, submitted no earlier
    than D + 15 minutes and before the listing exchange's opening-auction order cutoff. An event whose
    order cannot meet that cutoff is `EXCLUDED_LATE_INPUT`.
  - **Entry:** the open auction of day +1, the first regular session after day 0.

  The entry open is an outcome-clock observation (§2.2). It never decides its own fill. The day-0 move
  (C₀ / P₋₁ − 1) is recorded on the card as "already moved" and is never claimed.
- **Horizons (2):** [entry, +5 sessions] and [entry, +20 sessions], open-to-close.
- **Outcome:** return minus the sector ETF return over the same span (sector from `analysis/sector_map`
  as of the event date), with SPY-relative reported alongside. On the D1 forward window the sector and its ETF are set by §10.9 rule 4 instead.
- **Variants:** direction = sign of C₀ / P₋₁ − 1 (continuation). Its mirror (reversal) is the control, not
  a second chance. A zero or missing C₀ or P₋₁ makes the event `EXCLUDED_INPUT`. On the D1 forward window a day-0 move of exactly zero is set by §10.9 rule 6.
- **Controls:** (a) declare-all baseline — every eligible event, unranked; (b) placebo — the same issuers on
  dates shifted by ±60 sessions; (c) shuffled-relationship control for any card using a link.
- **Ranking rule (frozen before D3):**
  - Order: data quality tier, then event strength, then liquidity. No composite probability.
  - **Event strength (F1 and F2):** |C₀ / P₋₁ − 1| divided by the issuer's 60-session close-to-close
    volatility ending at P₋₁. Item type does not set F2's strength: three item types cannot form five
    reproducible quintiles. F2's item set is recorded on every card and reported per quintile.
  - **One event per accession.** An 8-K that carries Item 2.02 is an F1 event only, whatever else it
    reports. Otherwise an 8-K carrying any of Items 1.01, 2.01 or 1.02 is one F2 event, with its item set
    recorded.
  - **Ranking bucket:** a quintile is not formed across events whose cutoffs fall later. Each event is placed
    in a quintile by four fixed strength breakpoints b₁ < b₂ < b₃ < b₄, computed per family on the
    development window only and frozen before the holdout opens. So an event's bucket is known at its own
    deadline D. On the D1 forward window there is one tier and the breakpoints come from the burn-in (§10.9 rule 5).
  - **Ties:** an event's quintile is 1 + the number of breakpoints at or below its strength, so a strength
    equal to a breakpoint goes to the higher quintile. Within a bucket, any ordering ties are broken by
    liquidity (higher first), then by accession number ascending.
  - **"Priced-in"** is shown as unknown when there is no PIT consensus or option-implied move,
  which is the default in v1 (`earnings_calendar` estimates are not PIT).
- **Ranking implementation, frozen in source and tests before admission** (requirements, not yet built):
  - **Quantile estimator:** one named estimator computes b₁ .. b₄ from the development strengths. It is
    fixed in source, with tests, before the development data is read.
  - **Zero or missing volatility:** an issuer whose 60-session volatility is zero or missing at P₋₁ has no
    strength; the event is `EXCLUDED_INPUT` and counted, never given a substitute volatility.
  - **Duplicate breakpoints:** if development strengths tie so that strict b₁ < b₂ < b₃ < b₄ do not exist,
    the family is HOLD (cause recorded). Cutoffs are never invented, and never chosen after the holdout
    is seen.
  - **Liquidity (tie-break):** the universe measure, trailing 60-session median dollar volume ending the
    session before A (§5.1 universe).

### 5.2 Windows (fixed before the EDGAR fetch)

- Development: acceptance dates 2012-01-01 .. 2018-12-31.
- Holdout: 2019-01-01 .. 2025-12-31, one look per family × horizon. It stays unopened until G15 is closed (§5.1).
- Forward: from the signing date, through the existing E2/S10 forward chain. For D1 the forward window opens at W₀, after a burn-in, not at the signing date (§10.9 rule 2).

No D1 family above has been tested on these windows by any ledger in §4 (VS1 covers insider density only).

### 5.3 Success thresholds (fixed before any outcome)

- **Statistical:** for each family × horizon (4 cells), the top ranking quintile's mean net excess return
  minus the declare-all mean is > 0 with a block-bootstrap lower bound (clusters = event week and issuer;
  B 10 000, seed 20261107) above 0 at one-sided 1 − 0.05/4 = 0.9875. Costs 10 bp per side; 25 bp
  sensitivity reported.
- **Sample floor:** ≥ 200 events in the top quintile and ≥ 60 distinct event weeks per cell in the holdout,
  else UNDERPOWERED. On the D1 forward window the same floor applies to the window's events, with event weeks as §10.9 rule 6 defines them.
- **Power rationale.** These numbers are placeholders, not the gate.
  - Assuming per-event excess-return SDs of about 4 % at +5 sessions and 8 % at +20, n = 200 gives a naive
    SE of about 0.28 % / 0.57 %. The minimum detectable difference at 0.9875 and 80 % power would then be
    about 0.85 % / 1.7 %.
  - **Clustering:** the test clusters by issuer and event week, so the naive per-event SE overstates power.
    Before the holdout opens, the development data alone is used to estimate the effective sample size (the
    design effect from those clusters) and the variance of the **paired** statistic (top quintile minus
    declare-all).
  - **The power gate is frozen from those estimates before any untouched outcome is read.** If power is
    below 0.5 at the literature-plausible effect, the cell is STOP_UNDERPOWERED before the holdout, as in
    the VS1 Stage-0 gate. On the D1 forward window the gate is §10.9 rule 7.
- **Economic:** top-quintile mean net excess ≥ 0.5 % at +5 or ≥ 1 % at +20; capacity reported at 1 % of
  median dollar volume.
- **Operational, inputs:** each event needs all of the following, observed by O and available by D:
  - an acceptance datetime;
  - a CIK that resolves to one security valid at A;
  - P₋₁ and C₀;
  - a trailing liquidity and volatility window;
  - a sector as of A.

  Otherwise the event is `EXCLUDED_*` and counted.
- **Operational, outcomes:**
  - The entry open and the +5 / +20 exit prices are outcome-clock observations (§2.2), read under the price
    contract once the horizon has matured.
  - Until then the event is `PENDING`. A late or missing outcome stays `PENDING` / `UNAVAILABLE` and never
    changes the decision.
  - Exclusions over 10 % of eligible events in a cell → HOLD with the cause. Inputs and outcomes are counted
    separately. On the D1 forward window every input exclusion of a cell counts toward the 10 % together (§10.9 rule 3), and outcome prices are read under §10.9 rule 8.

### 5.4 GO / HOLD / RETIRE

Each horizon cell gets one verdict:
- **UNDERPOWERED:** below its sample floor, or STOP_UNDERPOWERED.
- **PASS:** it meets its floor and its statistical threshold (§5.3).
- **FAIL:** it meets its floor but not its statistical threshold.

Only results whose every input has clocks 2, 3 and 4 shown at or before D enter this table. A result
built on `PROXY_EOD_BY_DEADLINE` (§5.1) is DIAGNOSTIC_ONLY and gets no verdict here. A historical D1 result enters this table when its price inputs are read under a qualified G15 exception (§10.8) and its every other input has clocks 2, 3 and 4 shown at or before D.

A family's verdict is the first of these rules that applies, in this order:
1. **HOLD:** the EDGAR/universe gaps (G2, G3) are unresolved, or exclusions exceed 10 % in either cell. For D1, which refused events count as exclusions, and how an identity link that depends on later facts is counted, is set in §10.8 rules 4 and 5, and on the forward window in §10.9 rule 9.
2. **HOLD:** either cell is UNDERPOWERED. This takes precedence over any point estimate: PASS +
   UNDERPOWERED is HOLD, and so is FAIL + UNDERPOWERED.
3. **RETIRE:** both cells FAIL.
4. **GO:** both cells PASS, or one PASSes and the FAIL cell's point estimate is > 0. Either way the §5.3
   economic threshold must also be met; otherwise the verdict is HOLD (below the economic threshold).
5. **HOLD (horizons disagree):** one PASSes and the FAIL cell's point estimate is ≤ 0.

A HOLD from rule 2, 4 or 5 is never converted to GO by more calendar time on the same windows. A changed
family is a new registration on the forward period only.

### 5.5 Budget

EDGAR 8-K header backfill 2012–2025 is free but rate-limited (10 requests/s): roughly 1 M filings,
two to three days at half the limit. It is a new collection job and needs operator approval. Storage in griddb
under an append-only table with accession as key. Compute small.

### 5.6 Examples required before admission

- **Traceable:** one 8-K Item 2.02 from `earnings_events` (accession, filing date) → acceptance datetime →
  entry open → card with "already moved", sector-relative outcome slot left PENDING. Binds to the #958 chain
  shape (input → materialization row → reasoning output or unavailable reason → retained bytes); M0 does not
  prove accuracy.
- **Refusal:** one `earnings_calendar` compat-stub row (`earnings_date` equals a SEC `period_end`,
  `reported = TRUE`), refused as `EXCLUDED_UNKNOWN_AVAILABILITY`.
  - "2,131 rows" is the author's measurement from 2026-11-12. Date equality alone does not prove every
    matching row is a stub, so no row is deleted, rewritten or quarantined on that count.
- **Leakage fixture (synthetic, no outcomes):** five filings, all with outcomes left `PENDING`:
  - pre-open, accepted 07:00 ET;
  - intraday, accepted 11:30 ET;
  - after-close, accepted 16:30 ET.

  - early close: accepted 12:58 ET on an NYSE early-close day, so day 0 is the next session;
  - delayed C₀ (forward case): C₀ becomes visible at D + 1 minute, so the event is `EXCLUDED_LATE_INPUT`,
    not decided at a later time.

  The test mutates every price observed **after** each event's O and asserts that direction, eligibility,
  strength and quintile are unchanged. It also mutates C₀ and asserts that they do change.

---

## 6. Track D2 — SPY volatility lab, v1

### 6.1 Frozen scope

- **Instrument:** SPY and its listed options only. No SPX, no other underlying.
- **Calendar:** NYSE regular sessions from `ingestion/market_calendar.py` plus the local corrections already
  in #1100; half days excluded from intraday families; sessions with thin open interest excluded by the edge4
  rule (fixed before data, recorded per session).
- **Daily conditioners (VIX, VIX9D, VIX3M, SKEW).** For decision session *t*, a conditioner is the official
  close dated on the last session of this calendar strictly before *t*, read `as_of` the decision time
  (§7 rule 6). The conditioner's own row dates never define sessions:
  - prints dated on non-session days are ignored, never used as "the prior session" and never averaged in.
    Cboe publishes VIX on most NYSE holidays since 2022-05-30 (§3.1); SKEW is not published on them;
  - if the value for that session is missing, the cell is excluded for session *t* and counted (§7 rule 4).
    It is never filled from an earlier session or from another conditioner;
  - a read that would serve the bad 2026-04-09 yfinance `vix_spot` vintage (`as_of` on 2026-04-09) is
    excluded and counted. A retraction cannot replace this rule: `store/pit.py` hides a retracted row only
    for `as_of` on or after the retraction date, so replays at `as_of` 2026-04-09 would still serve it.
    The vintage was retracted on 2026-11-13 (`d0-receipts/vix_0409_retraction*`); this rule stays;
  - sessions are checked against `ingestion/market_calendar.py` plus the #1100 corrections, never against
    the dates of another series. Calendar comparisons exclude retracted rows (`spy_full` holds retracted
    rows on the closed days 2025-01-09 and 2025-07-04).
- **Separate questions, scored separately:** (a) forecast quality of a volatility measure (diagnostic);
  (b) after-cost tradability of a fixed structure (economic). A pass on (a) never implies (b).

### 6.2 Hypotheses: D2-H1 is struck (revision 7); D2-H2 and D2-H3 are adopted unchanged

| ID | Hypothesis and exact estimand | Data | Window | Look |
|---|---|---|---|---|
| D2-H1a / D2-H1b (**STRUCK in revision 7: never fetched, never looked at, kept as history**) | edge6 replication at **14:00** (H1a) and **15:00** (H1b) ET, two separate cells. Short ATM iron butterfly exactly as edge6 (registered cb7b213), with K = the strike nearest spot that has both a call and a put quote. **Entry:** sell the K call and K put at their bids and buy the K+5 call and K−5 put at their asks, at the quote mark T (§6.3); spot = the close of the 1-minute bar ending at T. **Exit: a synthetic intrinsic-payoff proxy, not settlement.** Each leg is valued at its intrinsic value at S, the close of SPY's 15:59 1-minute bar (the edge6 formula, `vrp_edge6.py` at 35fa182); no early exit. SPY options are American-style and physically settled, so this proxy makes no claim about exercise, assignment, after-hours moves or the official expiry value. **Fees, bound to edge6:** $0.0003 per share per leg, which is $0.03 per contract at the 100-share multiplier, charged on the four entry legs only and never at the proxy exit (edge6 protocol cb7b213: "Fees 0.0003 per share per leg"; code `FEE = 0.0003`, net = credit − payoff − 4 × FEE). Net in dollars per share; risk per trade = 5 − credit, per share. | OPRA cbbo-1m plus SPY 1-minute bars, not yet fetched | Monday/Wednesday/Friday SPY expiry days 2018-01-02 .. 2022-11-11. The exact start, contract list and strike/target scope are fixed in a fetch manifest **before** the fetch | one look per cell after the fetch manifest is hashed |
| D2-H2 | fly-shadow/1 forward: the 15:00 fly **exited at 15:55** (shorts bought back at the ask, wings sold at the bid) | live Schwab chain, ledger `fly_days` | forward from 2026-11-12 | one look at 100 traded sessions. Registered fe8318a; adopted **unchanged**, including its own test and level |
| D2-H3 | bounce-shadow/1 forward: long SPY 15:29 → 15:59 after a negative-gamma late-day bounce | live dte0 regime plus bars | forward from 2026-11-12 | one look at 50 qualifying sessions. Registered f8b3874; adopted unchanged. **Not independent of history:** chosen after edge7 P3 (short the same bounce, −0.391, n 83) was read |

**The estimands differ:**
- **D2-H1** (struck in revision 7; history) was to be graded on the synthetic payoff proxy, historically.
- **D2-H2** exits at 15:55 and runs forward.

A D2-H2 pass does not replicate the proxy result that the struck D2-H1 would have measured, and no replication exists in revision 7. D0 makes no cross-hypothesis comparison: GO is not reachable (§6.5).

**Pre-2022 window (G5), outcome in revision 7.** The ledger reconciliation (`d2-h1-ledger-reconciliation-v0`, scoped-accepted by the reviewer at `bf47da50`) found that the 15:00 short iron fly was already judged on SPXW over 2016-11-15 .. 2022-11-11, with the 14:00 and 14:30 entries reported. The reviewer's position (review 6068505242) and the owner's are the same: that is the same selection family, a different underlying is a different estimand and not an independent selection, and reported-only inspection is still inspection. Both cells are therefore struck, and neither goes on a fetch manifest. The pre-fetch conditions below are history, not rules:
<!-- D2-H1-HISTORY-BEGIN -->
- **Reconcile the full inspection ledger.** This covers GEX edge1–edge8, #647, VS1, #1065 and the daily-SPY
  calendar looks in §4. The aim is to confirm that no SPY option-premium family, entry time or contract scope
  has been tested on 2018 .. 2022-11.
- **Protected reservations.** The daily-SPY reservations (edge3 holdout 2013 .. 2026-11-10, calendar rules
  only) and the insider reservations stay protected. They are not opened by this fetch.
- **If reconciliation finds an overlap,** that cell is struck before the fetch and recorded here as a new
  revision.

**Excluded entry times:** 09:35 (edge6 FAIL) and 12:00 (edge6 PASS, but not chosen) are not tested, and are
counted in the selection disclosure in §6.4.
<!-- D2-H1-HISTORY-END -->

Diagnostic only (no pass/fail, cannot promote): realised-vs-implied variance by time of day on GRID's own
`options_capture_batches` once it reaches 120 sessions.

Not in v1: anything requiring trade-side live data (Schwab has none), any SPX family, any new 0DTE
intraday rule on 2022-11 .. 2026-11.

### 6.3 Execution and costs (fixed)

- **Quote marks.** Every signal, fill and exit mark uses the quote **in force at or before** the mark: the
  latest update at or before it, never one after.
- **Maximum quote age:** 60 s per leg.
- **Maximum spread:** $0.20 per leg, or 50 % of that leg's mid, whichever is larger.
- **Simultaneous availability:** all four legs must meet the age and spread rules at the same mark.
  Otherwise the session is `EXCLUDED_INPUT` for that cell.
- **Size:** one contract per leg, full fill at the quoted price. Displayed size and partial fills are not
  modelled.
<!-- D2-H1-HISTORY-BEGIN -->
- **D2-H1 (struck in revision 7; history, no live rule):** was to fill at mark T, exactly as edge6, labelled MODELED_BBO_SAME_MARK, with a T + 1 minute sensitivity.
<!-- D2-H1-HISTORY-END -->
- **D2-H2:** keeps fe8318a's registered fills.
- **Fees:** (D2-H1, struck in revision 7: edge6 fee, history.) D2-H2 keeps fe8318a's registered fees and units. No mid fills in any judged result.
- **Labels.** Every option result is labelled **MODELED_BBO**, not observed execution; D2-H2's
  Schwab-quote-graded fills are modelled too. A quote snapshot within two minutes with positive bids is
  **not** proof that the trade could be executed.
- **What missing execution proof blocks.** Without it, no economic or execution claim can be made, in
  particular the §6.4 economic threshold for anything beyond MODELED_BBO. Descriptive and statistical
  diagnostics can still be reported.
- Shares: $0.04 per share round trip (D2-H3), plus a 6 bp round-trip sensitivity (`evals/e2` `e2-costs-v1`).
- **Gap:** no options cost class exists in `evals/e2/cost_model.json`. D2 must add `us_equity_option_0dte`
  to the cost model (versioned) before D3 can score through E2.
- **D2-H1 (struck in revision 7; history)** was to be judged on the synthetic payoff proxy (§6.2). No D2-H1 result exists.
- **For the live-exit hypothesis (D2-H2),** the proxy-graded result is reported but never judged.
- **Pin risk** is reported for every fly cell, as the share of entries whose proxy mark S is within $0.25 of a short
  strike.

### 6.4 Success thresholds (fixed before any outcome)

**Statistical:** *(Revision 7: the D2-H1 bullets below, the D2-H1 sample floor and the D2-H1 power sentences are void with the struck cells and stay as history. No D2-H1 test is run.)*
<!-- D2-H1-HISTORY-BEGIN -->
- **D2-H1a and D2-H1b** are each tested separately: mean net per trade > 0, with a seeded
  percentile-bootstrap lower bound (B = 10 000, seed 20261107) above 0 at one-sided **1 − 0.05/2 = 0.975**
  (Bonferroni over the two H1 cells).
- **D2-H1 PASS** requires **both** cells to pass (an intersection–union rule), and each cell's mean must be
  positive in a majority of the calendar years covered.
- **If one cell passes,** that cell's own claim stands, but D2-H1 is not a PASS.
<!-- D2-H1-HISTORY-END -->
- **D2-H2 and D2-H3** keep their registered tests and levels (0.95) unchanged. D0 does not regrade them.

**Program-level selection, disclosed and not corrected by these per-look levels:**
- edge6 was chosen as the one PASS among the SPY option and intraday looks of 2026-11-06 .. 11-12 (#1133: 10
  looks, about 40 rules and cells, all others FAIL or UNDERPOWERED).
- edge6's own four entry times included 09:35 FAIL and 12:00 PASS.
- **Revision 7 additions to the disclosure:** the 15:00 short iron fly was also judged on SPXW (2016-11-15 .. 2026-11-09, FAIL in both samples, 14:00 and 14:30 reported), and SPY intraday price paths over 2018 .. 2022-11 were read by edge9, the eod-flows read and the playbook cuts (no option premium). These are part of the program count for the fly structure and for D2-H3, and are not corrected by per-look levels.
- D2-H1 (struck in revision 7) was a replication on a candidate-untouched window; the window is not untouched for the fly family, which is why it is struck.

**Sample floor:** D2-H2 n = 100; D2-H3 n = 50. (D2-H1's floor of 300 per cell is void with the struck cells.) Fewer eligible
sessions than the floor = UNDERPOWERED = HOLD, never PASS.

**Power rationale (D2-H2; the struck D2-H1's sentences at the end are history, revision 7):** edge6 at 15:00 gives mean +0.195, bootstrap LB(0.9875) +0.131 at n = 986,
so SD ≈ 0.90 per trade. At n = 100 (D2-H2), the one-sided 95 % bound clears 0 when the sample mean
exceeds ≈ 0.148: power ≈ 0.70 if the true mean is 0.195, ≈ 0.50 if a 15:55 exit cuts it to 0.15. The
distribution is left-skewed (many small wins, rare losses near −4), so the bootstrap at n = 100 is likely
optimistic; D3 reports a block-bootstrap and a worst-decile sensitivity.
<!-- D2-H1-HISTORY-BEGIN -->
At n = 300 per H1 cell (level 0.975, bound clears 0 above ≈ 0.102), power ≈ 0.96
for a true mean of 0.195 and ≈ 0.82 for 0.15. Because both cells must pass, joint power is about their product
if they are independent. The 14:00 and 15:00 cells share sessions, so joint power is higher than that product. These use the 2022–2026 SD; M/W/F-only history may differ.
<!-- D2-H1-HISTORY-END -->

**Economic:** mean net ≥ 2 % of capital at risk (5 − credit) per trade; max drawdown reported in units of
mean monthly net; positive in a majority of calendar years covered.

**Operational (per session, before inclusion):**
- all four legs meet the §6.3 quote rules at every judged mark: quoted at or before the mark, aged ≤ 60 s,
  within the spread cap, bid > 0 and ask ≥ bid;
- the spot clock is present.

Otherwise the session is `EXCLUDED_INPUT` and counted. D2-H2 keeps fe8318a's own inclusion rule. If excluded sessions exceed 10 % of eligible sessions at any fixed review
(the #647 stop rule), the hypothesis halts as HOLD with the cause recorded.

### 6.5 GO / HOLD / RETIRE

- **GO** (revision 7): **not reachable for the fly structure under this contract version.** D2-H1 is struck, so there is no replication. A D2-H2 PASS alone is HOLD (`FORWARD_PASS_UNREPLICATED`), and calendar time never converts it. A GO needs a new replication that is proposed separately, authorised separately by the operator, labelled non-independent, and registered in a new contract version before anything is fetched. (Frozen before D2-H2's look: D2-H2 has 0 judged rows as of 2026-11-12.)
  - This cross-program rule is D0's. It reads D2-H2's verdict as registered and does not change it.
  - **D4 does not run another fly pilot.** D2-H2 is already the prospective paper test, so its immutable
    evidence maps directly onto D4's acceptance rule.
  - A D4 step is added only for a genuinely new validation question, such as executable fills. It is then
    registered separately, without touching fe8318a.
- **HOLD** (revision 7): D2-H2 is UNDERPOWERED, or operational exclusions exceed 10 %, or D2-H2 has PASSed (a forward pass alone is HOLD, `FORWARD_PASS_UNREPLICATED`, because D2-H1 is struck). Calendar time alone never converts HOLD to GO.
- **Precedence (revision 7):** RETIRE first, then HOLD; GO is not reachable. A D2-H2 FAIL is RETIRE, because a FAIL is evidence against the structure and an UNDERPOWERED result is not evidence for it. Without a FAIL, an UNDERPOWERED D2-H2, an excluded-sessions halt or a D2-H2 PASS gives HOLD.
- **RETIRE:** D2-H2 FAIL (revision 7: D2-H1 is struck and cannot FAIL). An UNDERPOWERED cell gives HOLD, not FAIL. A retired structure returns only
  as a new registration on new data.
- D2-H3 decides only its own GO/RETIRE; it cannot rescue or sink the fly.

### 6.6 Budget

Compute: single host, < 2 h per look. Storage: research copies stay outside griddb until #1108 defines
snapshots. Spend (revision 7): none authorised and none needed, because D2-H1 is struck. If a non-independent replication is ever proposed, its OPRA fetch is a usage-based purchase and needs the operator's explicit approval
with a quoted cap before it starts; no subscription.

### 6.7 Examples required before admission

- **Traceable:** one fly-shadow/1 graded session. It shows:
  - chain capture id;
  - quotes at 15:00 and 15:55, with each leg's quote time and age;
  - fills labelled MODELED_BBO;
  - net;
  - ledger row hash.
- **Refusal:** one session excluded for missing quotes or a stale spot clock, with the exclusion reason as
  stored. (The pre-registration rows from 2026-11-04 .. 11-11 are graded but outside the judged sample;
  they may serve as the mechanics example, labelled pre-registration.)

---

## 7. Rules common to both tracks

1. **Count everything.** Every hypothesis, variant, horizon and instrument in §5–§6 is declared here; the
   S11 ledger carries them as one allocation per family. Tests outside this list are exploratory and cannot
   be promoted.
2. **Record before reading.** Each candidate gets an E3A candidate record before its data is read;
   abandonment counts as a failure.
3. **One look per cell.** Interim reads are labelled interim and cannot change a threshold.
4. **Missing is not zero.** Unavailable inputs produce `EXCLUDED_*` or `UNAVAILABLE`, counted and published
   with the result.
5. **Publish negatives.** Every verdict, including FAIL and UNDERPOWERED, is recorded on the issue and in
   the ledger.
6. **No reconstruction from corrected data.** Historical inputs are read `as_of` the decision time.
7. **Repaired prices: the one narrow exception to rule 6.** The #1084 repair fixed GRID's own pipeline
   error (mixed raw and adjusted vintages), not information the market lacked. So historical research may
   read the repaired price series at the current `as_of`, under these conditions:
   - **Fixed repair manifest.** The read is bound to the repair run_tags (`full-basis-20261109`,
     `full-basis-20261110-nine`, `full-basis-20261110-xlre`, `tiingo-foreign-20261109`) and the
     retraction-table state as of the contract's signing. A later repair is a new revision.
   - **Basis.** Tiingo adjusted closes, used **only as returns** (ratios within one series), never as price
     levels or level thresholds, because they are back-adjusted with later corporate actions.
   - **Corporate actions.** Splits and dividends inside a return span are handled by the adjusted series
     itself. A span containing a delisting, symbol change or merger is resolved through `security_master`
     validity at the event date, or excluded.
   - **What it does not admit:**
     - revised knowledge: estimates, filings, relationships, availability;
     - current sector membership (sector is read as of the event);
     - any liquidity or universe selection computed with data after the decision cutoff.

     Those are always read as of the decision cutoff (§2.3).

## 8. Admission manifest and independent review

Admission happens per hypothesis, never project-wide.

**Until the reviewer has signed the admission manifest and G14 is closed, no input may carry `ADMITTED`.**
The owner's signature alone admits nothing. The strongest allowed label is `CANDIDATE_UNREVIEWED`. An input label is never a hypothesis admission.

An input may be marked `ADMITTED` only when all of these hold:
- the contract is signed and the body hash is pinned;
- the reviewer has signed the manifest;
- the input has a measured missingness entry;
- it has a first-availability receipt, not an assertion such as "after close";
- it has a durable-visibility status other than `UNPROVEN`, where clock 4 applies;
- it has a file or query receipt.

For a D1 price input read under a qualified G15 exception (§10.8), the exception's checks stand in place of the first-availability receipt and the durable-visibility status. Every other condition above still holds.

`analysis/d0_manifest.py` is a **provisional label checker, not an admission authority** (Codex's
cf879835, integrated in revision 5). Until an authenticated admission verifier exists (G14), it refuses
**every** `ADMITTED` label, input or hypothesis, even one whose listed prerequisites look complete. Its
prerequisite checks are diagnostics only. Its test runs in CI. So signing this contract cannot admit
anything until G14 is closed.

A hypothesis is admitted when every input it uses is `ADMITTED` and coverage meets its sample floor.

**Reproducibility record,** per input:
- exact query text and its sha256;
- source cutoff or snapshot identity;
- source version;
- receipt hash;
- exclusion list.

A later live re-query that differs is a **new coverage observation**, recorded with its own receipt. It is
not a failure, and it does not overwrite the earlier one.

The independent reviewer (§10.7: a fresh-context Claude session that did not author the work it reviews) then:

- [ ] re-runs each coverage query from its recorded text against the recorded snapshot, or records a new
      observation as above;
- [ ] runs the §5.6 leakage fixture and the clock-4 visibility refusal;
- [ ] injects late, revised, missing and duplicate observations into a fixture and confirms each is
      excluded or deduplicated as stated;
- [ ] reproduces the traceable example and the refusal example for each track;
- [ ] checks §4 against the GEX records and #1065 for any window this contract would reuse;
- [ ] signs the manifest (`reviewer`, `signed_at`, `manifest_sha256`).

Gaps block only the hypotheses named in the gap list below.

## 9. Prioritised gap list

| # | Gap | Blocks | Proposed owner | Needs |
|---|---|---|---|---|
| G1 | ~~Research owner and independent reviewer not named~~ resolved 2026-11-12: owner Claude, reviewer Codex | signing | — | Codex pickup + first pass |
| G2 | No EDGAR acceptance-datetime history; `earnings_events` starts 2026-02-19 | D1-F1, D1-F2 history | existing SEC lane (#1050 author) | approval of a free backfill job |
| G3 | No point-in-time liquid-equity universe | all D1 history | — | Tiingo EOD incl. delisted + `security_master` validity |
| G4 (not blocking in revision 7: D2-H2 and D2-H3 are adopted unchanged with their own costs; stays open for any later E2 scoring of options) | No options cost class in `evals/e2/cost_model.json` | D2 scoring through E2 | E2 owner | versioned cost-model bump |
| G5 (CLOSED, revision 7) | Pre-2022-11 OPRA quotes not fetched | none: D2-H1 is struck | n/a | No fetch manifest and no spend. History: the ledger reconciliation (§6.2) found the same-family overlap |
| G6 | `event_sequence.py` dropped all `signal_sources` events (`r[8]`) and stamped filings at `period_end` | any D1 card that uses event_sequence | Claude (owner integration) | #1145 merged and deployed 2026-11-12. Codex's stricter guards (8befc05e) are integrated with #1145 as `25467893` (rebased onto `6e0b78b7`) in #1167, **merged and deployed 2026-11-13 as `99dbd52a`** (CI green on all 11 checks). Event-sequence timing is now held at the reader; lead times stay on HOLD for D1 until release/version receipts exist |
| G7 | `earnings_calendar` compat stubs (`earnings_date = period_end`; 2,131 by date equality, the author's count) read as releases | D1 (excluded by rule meanwhile); earnings causal-link timing on HOLD | readers: done in #1167 (`99dbd52a`, deployed 2026-11-13); producer: #1051 author | The reader-side hold covers the three direct `causal_links` readers, not `causation_graph` or persisted `causal_chains`. Stored rows are never mass-rewritten on the date-equality count. Any repair is separately authorised |
| G8 | S11/E3 windows cannot express contract identity, intraday horizon or "inspected, not tested" | native D2 window checks | S11/E3 owner | version bump |
| G9 | GRID holds 30 sessions of SPY chains; long history is offline research copies; OCC symbol and bid/ask size not stored | D2 GRID custody (#1132, #1108) | options ingestion owner | schema change, separately authorised |
| G10 | `people_events` materializer unscheduled (stale since 2026-07-01) | D1-F3 evidence currency | people_events owner | schedule approval |
| G11 | ~~CBOE SKEW stale since 2026-03-25~~ coverage closed 2026-11-13 | — (SKEW is now `CANDIDATE_UNREVIEWED`, like VIX) | — | #1146 (`entity_map`), #1148 (resolver series filter) and #1149 (obs-date floor) merged and deployed. A scoped backfill wrote 7,696 rows; `skew_index` resolves through 2026-11-11 with 0 conflicting values and 0 vintages before their obs date (receipts in `docs/research/d0-receipts/`). First availability and clock 4 stay open, as for every Cboe input |
| G12 | `forced_flow_monitor` ignores holidays; FOMC dates hard-coded for 2026 | forced-flow family (not in v1) | intelligence owner | Fix before any v2. Not fixed by #1141 |
| G13 | No durable exact-version post-commit visibility receipt (clock 4), including corrections and retractions | historical admission of `people_events` and any table whose ingestion time is not commit visibility | people_events owner | Source-only design that links durable receipts to the canonical `people_events` pipeline, plus a disposable-PostgreSQL concurrency test plan. No second materializer, no historical repair, no runtime activation |
| G14 | No authenticated admission verifier. The provisional checker refuses every `ADMITTED` (§8) | every admission, so every look | Claude (research owner), reviewed by the independent reviewer (§10.7; Codex to 2026-11-25) | Exact booleans and validated signature, hash and date formats; explicit required-input ids per hypothesis, each `ADMITTED`, with the sample floor measured and unknown dependencies refused; a durable-visibility state of applicable / qualified / not_applicable with reason and receipt, never null as an exemption; the pinned contract body digest verified at signing, and a manifest digest scope with no self-referential signature field. Source and synthetic tests only |
| G15 | No qualified historical price-availability exception for D1: historical C₀ availability by D is unknown (§5.1) | every judged historical D1 result; the D1 holdout stays unopened | Claude (research owner), reviewed and qualified by the independent reviewer (§10.7) | A price-only exception tied to a named source, version and basis and to retained evidence. It states the clocks it does not establish and the claims it forbids, and is qualified before any judged look. No clock backfill and no outcome read. Until then historical D1 runs are DIAGNOSTIC_ONLY |
| G16 | No forward D1 inputs with durable visibility: no forward stores, no receipt tables, no producers | every forward D1 admission (D1-F1-FWD, D1-F2-FWD) | Claude (research owner), producers qualified by the independent reviewer (§10.7) | The stores and receipts of `docs/research/d1-forward-visibility-receipts-v0.md` applied by an approved migration, then the EDGAR collector, the price capture and the universe-and-identity run, each with receipts by D and each qualified; then the burn-in (§10.9 rule 2) |
| G17 | No sector as of A for the D1 universe (`analysis/sector_map` is current and curated, not dated) | every forward D1 outcome | Claude (research owner) | The 8-K header's SIC code and the fixed SIC-to-ETF table of §10.9 rule 4, stored and proven by D; closed when the collector that stores it is qualified |

## 10. Revision 2: response to the reviewer's first pass (2026-11-13)

| Reviewer item | Where answered |
|---|---|
| 1. D1 decision and ranking leakage | §5.1. One decision cutoff (day-0 close; split in revision 5 into the observation cutoff O and the deadline D, §10.3), reference prices observed by then, frozen development-only quintile breakpoints, entry at the next open as an outcome observation. §5.6 adds the pre-open / intraday / after-close leakage fixture |
| 2. Input clocks versus outcome clocks | §2.2 and §5.3. Outcomes stay `PENDING` until mature; late exits never change the decision |
| 3. Multiplicity and D2-H1 aggregation | §6.2 and §6.4. Two H1 cells at 0.975, both required; H2 and H3 unchanged; program-level selection disclosed |
| 4. Manifest looked admitted while unsigned | §3.1 and §8. `CANDIDATE_UNREVIEWED`; since revision 5, `analysis/d0_manifest.py` refuses every `ADMITTED` until the G14 verifier exists |
| 5. Durable knowledge visibility | §2.1 clock 4 and G13. `UNPROVEN` until receipts exist; reference to `25f7a982` `commit_visibility_unproven` |
| 6. D2 exit contract and executable-versus-simulated labels | §6.2 and §6.3. Exact entry and exit per cell; quote-at-or-before, age, spread, four-leg and size rules; MODELED_BBO labels; missing execution proof blocks economic claims only |
| EDGAR acceptance is SEC-public, not first announcement | §2.1 and §5.1 |
| Narrow pipeline-repair exception | §7.7 |
| Clustered power | §5.3 |
| Reproducibility beyond count matching | §8 |
| Pre-2022 OPRA is a candidate window | §3.1, §6.2 and G5 |
| No second fly pilot in D4 | §6.5 |
| Unmerged foundation fixes; #1141 does not certify calendars | §1, G6, G7, G11 and G12 |

### 10.1 Revision 3: measurements only (2026-11-13)

No threshold, window, hypothesis or rule changed. No outcome was read.

| Change | Where |
|---|---|
| SKEW coverage re-measured with two read-only query receipts (SQL text plus result file, sha256 in the manifest): `d0-receipts/g11_skew_coverage` and `d0-receipts/g11_skew_detail` | §3.1, G11, manifest `grid.raw_series.CBOE:SKEW` |
| SKEW moves from `EXCLUDED_STALE` to `CANDIDATE_UNREVIEWED`; clock 4 recorded as `UNPROVEN`, because the 2026-03-26 .. 11-11 rows were committed by the 2026-11-13 backfill | §3.1, manifest |
| Side finding, not checked further: resolved `vix_spot` carries rows on 4 US market holidays since 2026-03-26 (2026-05-25, 06-19, 07-03, 09-07). VIX missingness stays unmeasured | §3.1 |
| G6 status corrected: revision 2 said "PR pending" when no PR existed. The integration is #1167, merged and deployed 2026-11-13 as `99dbd52a` | §1, G6 |

### 10.2 Revision 4: one D2 rule (2026-11-13)

No threshold, window or hypothesis changed. No outcome was read. The rule only fixes which value a daily
conditioner takes; it is set before any D2 data is scored.

| Change | Where |
|---|---|
| Daily-conditioner rule: the prior-session close on the §6.1 session calendar; non-session prints ignored; missing → excluded, never filled; reads at `as_of` 2026-04-09 excluded (a retraction would not hide them, since it applies only from its own date) | §6.1 |
| VIX holiday prints and the 2026-04-09 vintage measured with five read-only query receipts (`d0-receipts/vix_holiday_rows`, `vix_vs_spy_calendar`, `vintage_20260409`, `served_20260409`, `retractions_check`) | §3.1, manifest `grid.raw_series.CBOE:VIX` |
| The revision 3 side finding is answered: the holiday rows are real Cboe prints, not a GRID defect | §3.1 |
| Note added after revision 4, no rule changed: the 2026-04-09 yfinance `vix_spot` vintage was retracted on 2026-11-13 10:31Z (9,134 rows, run_tag `vix-spot-yf-20260409`, operator-approved). Script, runner, dry-run and apply outputs, and a separate read-only check are in `d0-receipts/vix_0409_retraction*`. The §6.1 exclusion of reads at `as_of` 2026-04-09 stays | §3.1, §6.1, manifest `grid.raw_series.CBOE:VIX` |

### 10.3 Revision 5: response to the re-checks of 88768412 and 217d9c91 (2026-11-14)

No threshold, window, horizon, level or sample floor changed. No outcome was read. Every change below
fixes a definition, a label or a precedence before any look.

| Reviewer item | Change | Where |
|---|---|---|
| 1. Admission checker fails open (three synthetic witnesses) | Codex's cf879835 integrated as-is (authorship kept): the checker is a provisional label checker and refuses every `ADMITTED`. All three witnesses are now refused. The real verifier is gap G14 | §8, §9 G14, `analysis/d0_manifest.py`, manifest `admission_rule` |
| 2. D1 conflated the observation cutoff with usable-data time | The price-observation cutoff O (the actual day-0 close) is separate from the operational deadline D (20:00 ET). C₀ must be available by D; historical availability is the named proxy `PROXY_EOD_BY_DEADLINE`; a late C₀ is `EXCLUDED_LATE_INPUT`, skipped and never backdated or deferred. Registered order latency: D + 15 minutes, before the opening-auction order cutoff. Actual closes, early closes included; the leakage fixture adds early-close and delayed-C₀ cases | §5.1, §5.3, §5.6 |
| 3. D2-H1 called the 15:59 intrinsic mark "cash settlement"; fee units ambiguous | Relabelled as a synthetic intrinsic-payoff proxy, with no exercise, assignment or after-hours claim. Fee bound to edge6: $0.0003 per share per leg ($0.03 per contract at the 100-share multiplier), four entry legs only. H2 and H3 unchanged | §6.2, §6.3, manifest D2-H1a/b |
| Mixed-horizon precedence | D1: an UNDERPOWERED cell gives HOLD over any point estimate; FAIL + UNDERPOWERED is HOLD; PASS + FAIL with a point estimate ≤ 0 is HOLD (horizons disagree); GO also needs the §5.3 economic threshold. D2: RETIRE, then HOLD, then GO | §5.4, §6.5 |
| F2 strength and ties | F2 uses the same scaled day-0 move as F1 (item type alone cannot form quintiles); one event per accession, Item 2.02 → F1; fixed per-family breakpoints, a value equal to a breakpoint goes up, then liquidity and accession number break ties | §5.1 |

### 10.4 Revision 6: historical D1 availability (2026-11-14)

This answers the re-check of `222e9083`. No threshold, window, horizon, level or sample floor changed, and
no outcome was read.

| Reviewer item | Change | Where |
|---|---|---|
| Historical `PROXY_EOD_BY_DEADLINE` asserted availability by 20:00 without receipts, against §2 and §8 | The proxy now names a gap and does not fill it. Historical clocks 2–4 stay unknown; no historical late-input exclusion is claimed; every result on the proxy is DIAGNOSTIC_ONLY / NOT_ADMITTED and gets no §5.4 verdict and no admission. A judged historical result needs a qualified price-only exception (new gap G15); until then the D1 holdout stays unopened | §5.1, §5.4, §9 G15 |
| Implementation items before admission | Recorded as requirements, not built: one named quantile estimator fixed in source and tests before the development data is read; zero or missing volatility → `EXCLUDED_INPUT`; tied breakpoints → HOLD, never invented cutoffs; liquidity = the universe's 60-session median dollar volume | §5.1 |

### 10.5 Owner signature (2026-11-14)

The research owner signed revision 6 after the reviewer's ACCEPT of `5e7c34aa`, on the operator's
"Yes, sign and pin". At signing, only status wording changed: the title, the version and owner rows, the
status paragraph, the two "Frozen scope (proposed)" headings and the opening of §8 now say the body is
owner-signed and admits nothing. No threshold, window, horizon, level, floor or rule changed, and no
outcome was read. The pinned hash covers the text between the body markers. It is recorded in
`analysis/d0_manifest.py` (`D0_CONTRACT_BODY_SHA256`) and in the manifest's `contract_body_sha256`, never
inside the body itself.

### 10.6 Revision 7: D2-H1 struck (2026-11-26)

| Change | Where |
|---|---|
| D2-H1a and D2-H1b are struck: the SPXW 15:00 fly (14:00 and 14:30 reported) was judged on the same sessions, same family; reviewer and owner agree | §6.2 |
| The fly structure cannot reach GO in this version; D2-H2 PASS alone is HOLD (`FORWARD_PASS_UNREPLICATED`); D2-H2 FAIL is RETIRE | §6.5 |
| No OPRA spend; G5 closed; G4 not blocking | §6.6, §9 |
| Section 4 ledger adds the omitted lane records | §4 |
| Selection disclosure adds the SPXW look and the SPY price-path reads | §6.4 |

No outcome of any D2 look had been read when this was recorded. D2-H2 and D2-H3 are unchanged.

**Owner signature (2026-11-26).** The research owner signed revision 7 on the operator's "Sign and pin revision 7", after the reviewer's scoped ACCEPT of the draft at `b35d7928`. At signing only status wording changed beyond the draft's anchors. The body hash is pinned in `analysis/d0_manifest.py` (`D0_CONTRACT_BODY_SHA256`) and in the manifest's `contract_body_sha256`, never inside the body itself. The frozen admission spec in `analysis/d0_admission.py` no longer contains D2-H1a or D2-H1b, so an ADMITTED row for either is refused as unsupported.

### 10.7 Revision 8: the independent reviewer is an independent Claude reviewer session (2026-12-08)

The operator decided on 2026-12-08 ("Move signer to Claude") that the independent reviewer, who reviews owner work, qualifies G15 and signs the admission manifest, is an independent Claude reviewer session, no longer Codex. Codex reviewed revisions 1 to 7 and the G14 source changes up to 2026-11-25. Those reviews and acceptances stand as history, and this revision reopens nothing they accepted.

| Change | Where |
|---|---|
| The reviewer row names an independent Claude reviewer session; Codex's record is kept as history | header |
| G14 and G15 are reviewed, and G15 is qualified, by the independent reviewer of this section | §9 |
| §8 points to this section for who may review | §8 |

**Rules for the independent reviewer (binding from this revision):**

1. **Who.** For each review, qualification or signature, the reviewer is a Claude Code session that was started with fresh context. It never acted as research owner for the work under review, and never authored, edited or committed any of it. Author sessions record their session ids on the pull request or issue where the work lives. The reviewer records its own session id and the exact head it reviewed, and states that its id is not among the authors'. The brief that starts a reviewer names the artifacts and exact heads, not conclusions, and the reviewer posts its own verdict. For a manifest signature, the reviewer's session id goes in the manifest `reviewer.session_id`, which is inside the manifest digest, so both signatures commit to it. The verifier does not itself require `session_id`: this rule is procedural, and a test checks the committed manifest. Before the operator signs an admission, the operator confirms that `reviewer.session_id` names a session whose ACCEPT is posted where the work lives, at that exact head and manifest digest, and that the session is not among the authors.
2. **Separation of duties.** No session that acted as research owner for the work under review, or authored, edited or committed it, reviews it, signs as reviewer or uses the reviewer key. A reviewer never edits the work it reviews. An author session fixes each finding, and a reviewer re-reviews at the new exact head.
3. **Verdicts are kept.** Every verdict is posted where the work lives before any later review of the same work. A negative verdict (HOLD or REQUEST_CHANGES) at a head is cleared only in one of two ways: by a fix at a new head that a reviewer then accepts, or by a later reviewer who answers each earlier finding in writing. No verdict is withdrawn, deleted or ignored.
4. **Keys.** Each principal adds its own key, as G14 already requires.
   - **Reviewer key.** A dedicated key for the `reviewer` principal is created once by a reviewer session, with the operator's one-time approval: the operator chose "Reviewer session signs" on 2026-12-08. No reviewer key exists before that approval. It is kept outside the repository, at a location only reviewer sessions use, and it signs only reviewer statements. Its public key is added under `reviewer` in a reviewed commit.
   - **Rotation.** If the reviewer key is lost or exposed, the operator removes its line from `allowed_signers` in a reviewed commit. A replacement key needs a fresh one-time approval from the operator. Removing the line makes every reviewer signature made with that key fail verification, so each hypothesis admitted with it is refused until a reviewer re-checks it at its exact head and signs it again with the replacement key. The operator's signature stays valid only if the manifest is unchanged; if the re-check changes the manifest, the operator signs again too. Each signature file carries the public key that made it, so the record of which key signed what is kept.
   - **Operator key.** The operator generates, holds and adds the `operator` key. It is passphrase-protected or hardware-backed, and no agent can use it.
   - **No shared key.** No key is listed under both principals, unchanged from G14.
5. **Known limit.**
   - Agents run as the operator's OS user, so keeping the reviewer key away from other sessions is procedural, not enforced. A reviewer signature proves the reviewer key signed; it does not prove the signing session was independent.
   - Independence comes from separate context and authorship, not from a different vendor or model.
   - The operator's signature, from a key no agent can use, is the only cryptographically separate party, and every admission requires it.
6. **Unchanged.** Every rule, threshold, window, floor and horizon in sections 1 to 8 is unchanged, except that §8 now points here for who may review. So are the frozen admission spec in `analysis/d0_admission.py` and the typed G15 closure shape. No outcome has been read, and nothing is admitted.

### 10.8 Revision 9: the G15 route for D1 price-only closes, the listing-venue rule, and D1 universe refusals (2026-12-11)

The operator ruled four times on #1129, three times on 2026-12-11 and once on 2026-12-12:
- on the two G15 items left open after revision 2 of the G15 draft: "go with both recommendations";
- on the two open G3 questions, which are G3 refusals under §5.4 rule 1 and the identity look-ahead: "Yes, all three". The third item of that ruling belongs to G13 and is not part of this revision;
- on a fourth source for the listing-venue rule: "Yes, add 10-K covers";
- on 2026-12-12, on events whose ticker is on a contested `security_master` row: "Yes, exclude them".

This revision writes all of them into the contract. The operator's go to apply it is the operator's SSH signature of the revision 9 statement, which names this draft by its sha256.

| Change | Where |
|---|---|
| A qualified G15 exception's checks stand in place of the clock-2 and clock-4 receipts for the D1 price inputs it covers | §5.1, §5.4, §8 |
| A historical D1 look reads only companies the G15 venue rule shows listed on an exchange; every other event is refused and counted | §5.1 |
| A refused D1 event is missing data, which counts as an exclusion, or provably not a member, which is outside the universe | §5.4 rule 1 |
| A D1 event whose identity link depends on facts after the acceptance is excluded and counted as missing data | §5.4 rule 1, §7.7 |

**Rules (binding from this revision):**

1. **The G15 route.** Three checks stand in place of two receipts that §5.4 and §8 require: the first-availability receipt (clock 2) and the durable-visibility status (clock 4). This applies only to the D1 price inputs P₋₁, C₀ and the volatility-window closes, read for a historical event under a qualified G15 exception. The checks:
   - **Pinned generation snapshot.** Every value is read from the one sealed generation the exception names. That generation's manifest must hash to the pinned sha256 and carry the pinned generation id.
   - **Per-request window fence.** An event's rows are its own window and the sessions after P₋₁ through day 0, nothing later. An event whose rows fail the fence is refused.
   - **Agreement checks.** These are the exception's retained measurements, the re-read every judged look requires, and the lapse rule that ends the exception for new looks.

   Clocks 2, 3 and 4 of those prices stay **unknown**. They are reported as unknown and never treated as timely, and no historical event is `EXCLUDED_LATE_INPUT`. The exception's forbidden claims bind every result. The route covers price values only, and the historical windows only. The forward period keeps §5.1's retrieval and durable-visibility receipts. Every other input keeps its own clocks and gaps: acceptance, volume, universe and identity.
2. **Listing venue.** The exception covers closes of companies listed on a US national securities exchange. It does not cover over-the-counter closes.
   - An event is read under the exception only if the G15 venue rule shows the company's common stock registered on an exchange throughout the event's price request.
   - The rule reads only SEC EDGAR filings accepted before the event's acceptance: Form 8-A12B and its amendments (registration), Form 25 and 25-NSE and their amendments (removal), the 12(b) table on the 8-K cover page from 2019-05-02, and the 12(b) table on the 10-K (or 10-KT) cover page from 2010. These registration and removal filings, and Forms 10-12B, 8-K12B and 15-12B and their amendments, split each company's filings into stretches: before the first, between two, and after the last. Of the covers, only two are read in each stretch: the first 8-K cover and the first 10-K or 10-KT cover; later covers in the stretch are not read. Filings apply in acceptance order, so an older cover never overrides a later filing. A cover sets the exchanges of the common class as of its acceptance. A registration of the common class adds its exchange, also when the status was unknown. A removal takes its exchange away; a removal from an exchange the known status does not hold, or while the status is unknown, makes the status unknown. A filing about another class changes nothing. A cover whose table names an exchange for the common class makes the status listed on it. A 10-K cover is also read as listed on an exchange (the one-exchange rule) when its rows give no listing (a class title cannot be read, or no row reads as common) and its table names a common class and exactly one venue, that exchange, and does not speak of a delisting; a SPAC's class "included as part of the units" does not count as common here. This comes before the readings below. A cover whose table says "None" (or "N/A", "Not applicable"), shows the common class only over the counter, is empty, or has no row read as common makes the status not listed. A cover that shows the common class on an exchange and also speaks of a delisting, or also shows it over the counter, makes the status unknown. An unreadable 10-K cover, or one with no 12(b) table, makes the status unknown; it never makes it listed, except that the one-exchange rule above can read a cover as listed although one of its class titles cannot be read. An 8-K cover that cannot be read, or has no 12(b) table, leaves the status as it was. An 8-A12B or Form 25 that cannot be read, was filed on paper or is not on EDGAR makes the status unknown. A 10-K/A or 10-KT/A is never read, because nothing shows that it restates the 12(b) classes as of its own acceptance. A cover may not re-list an exchange that a removal dropped unless a new 8-A12B (or 8-A12B/A) on it came in between; otherwise the status becomes unknown. Forms 10-12B, 8-K12B and 15-12B (registration or deregistration whose exchange is not read) make the status unknown.
   - A company with no such evidence at a date is unknown and is refused. It is never assumed to be listed.
   - A filing accepted after the event never changes the event's status.
   - Refused events are counted by reason with every look. Rule 4 says which of them count toward the exclusion limit in §5.4 rule 1.
3. **Where the rules apply.** Rules 1 and 2 cover price inputs read under G15. Rules 4 and 5 cover the D1 universe as a whole.
4. **D1 universe refusals and §5.4 rule 1.** A D1 event that the universe does not read is one of two kinds:
   - **(a) Missing data.** It is unknown whether the company was a member, because data is missing. Examples:
     - no price file at the acceptance (`NO_PRICE_FILE_AT_A`);
     - no `security_master` row or ticker;
     - a price file that is unowned, conflicting or ambiguous;
     - too little history, or a missing or bad bar;
     - a member that the venue rule (rule 2) cannot show listed through its price request.

     These **count** as exclusions under §5.4 rule 1.
   - **(b) Provably not a member.** Filings accepted before the acceptance prove that no filer of the event had exchange-listed common equity at the event. For each filer, there must be an 8-K cover accepted before the acceptance whose 12(b) table explicitly says "None" (or "N/A", "Not applicable") or shows the common class only on an over-the-counter venue. No listing or registration-change filing of any kind may follow it before the acceptance, however that filing was read, and no 10-K or 10-KT cover either, unless that cover also says "None" or shows the common only over the counter. A 10-K cover never proves a company unlisted by itself. The cover must not be stale: from the filings before it, the venue rule must not show the filer listed, and no 12(b) registration (Form 8-A12B, 10-12B or 8-K12B) may still be open at the cover, that is, not yet closed by a removal at least 10 days old or a 15-12B at least 90 days old. A removal less than 10 days old also does not end a listing known from an earlier cover. These events are outside the universe and are **not** exclusions.
     - A state emptied by a Form 25 or 25-NSE removal is not proof. The venue rule's state may never have held a listing made before EDGAR. In an exchange transfer, the old exchange's Form 25 often comes before the new exchange's 8-A12B.
     - A cover with no row read as common is not proof either: a title of listed common equity can be read as another class. Nor is an empty table.
   - No evidence either way is (a). An event is never assumed to be (b).
   - An event whose measured median dollar volume is below the floor is outside the universe, as before. It is not an exclusion, unless it fails the identity check of rule 5.
   - Each event gets one class, decided in this order: (b); identity look-ahead (rule 5), which is (a); below the floor; read; any other (a). So an event proven (b) is not checked for identity. An event that fails the identity check is (a) even if G3 measured it below the floor, because that measurement rests on the same link. A below-floor event gets no venue check.
   - Both counts are reported per family and window. The holdout is reported as counts only.
   - The 10 % test of §5.4 rule 1 applies to (a), as a share of the eligible events: those read plus (a). A family's input exclusions are the same in both of its horizon cells.
5. **Identity look-ahead (§7.7).** G3 links a filer CIK to a price file partly through facts dated after the acceptance. Tiingo names a file by its company's ticker on its last traded day, and G3 settles a file's owner on that day. The operator did not accept this as is.
   - One sealed, pinned run counts the events whose link depends on such facts. The run is `analysis/d1_universe_refusals.py`, reviewed before it runs. An event is counted when:
     - the file's ticker is one the filer did not hold on the session before the acceptance;
     - the filer is not the file's one owner on that session;
     - another company in the pinned company list (included or not) carries the same ticker;
     - the filer then held another ticker whose file that session does not explain;
     - or the link rests on a `security_master` ticker row flagged as contested (two companies claimed the ticker over overlapping windows, and the export chose the primary holder with facts that can postdate the acceptance). The operator ruled on 2026-12-12: "Yes, exclude them". G3 settles each candidate file's owner on the file's last traded day, which is never before the session, so the check looks past the session. It fails when the file's ticker, or any other ticker that any filer of the event ever held and that carries a file in the company list, has a contested row open on or after the session before the acceptance. Filers whose link did not resolve count too, because a co-registrant's own result decides whether the event links at all.
   - Those events are **excluded** and counted as (a) under rule 4. There is no separate threshold.
   - The first four checks look only at the filers whose link resolved. A co-registrant that did not resolve can owe that result to later facts too, and this goes uncounted.
   - The checks take `security_master` as exported. Its ticker windows are not split by silences: a window can run on past the last filing that showed the ticker, a fact known only later. Links that rest on such a window still go uncounted. The reused-ticker, other-file and contested-row checks can also flag a link that is right. The count can be off in both directions. A point-in-time identity rebuild is the remedy, as below.
   - If this takes a cell over 10 %, the family is HOLD under §5.4 rule 1. A point-in-time identity rebuild is then the proposed follow-up, and this revision does not build it.
   - The count under this revision is the second run, at the merge commit of #1676 (receipt `docs/research/d0-receipts/g3_refusals_run2.result.json`, measurer sha256 `7ec9f3b66ff641b608ba5e84261011139a4685e39b73da09e3ccfde97d6599c7`). Its exclusion rates are 70.0 % and 46.2 % for D1-F1 (development, holdout) and 85.6 % and 73.6 % for D1-F2, so every family is HOLD. A first run, at 2b2b4d50 (#1674), counted under the first four checks only, before the contested-row ruling. It stays on record unchanged. The contested-row check can only add (a) exclusions, so it could not lift that HOLD.
   - The run reads only these inputs:
     - the sealed G3 run's event rows (never its dollar volumes);
     - the `security_master` export;
     - the pinned company list's ids, tickers and flags (an end date or last traded day in it may only exclude an event, never admit one);
     - the EDGAR listing evidence;
     - the pinned session calendar.

     It reads no price file, price, return or outcome, in the holdout or elsewhere.
6. **What this revision does not do.**
   - It qualifies nothing. G15 closes only when the independent reviewer qualifies it (§10.7).
   - It admits nothing. §8 and the G14 verifier still apply in full, and the reviewer and the operator still sign each admission.
   - It reads no outcome and backfills no clock.
   - Apart from the sentences this revision adds to §5.1, §5.4 and §8, every rule, threshold, window, floor and horizon in sections 1 to 9 is unchanged. So are the frozen admission spec in `analysis/d0_admission.py` and the typed G15 closure shape.

### 10.9 Revision 10: D1 on the forward window (2026-12-12)

The operator ruled on #1129 on 2026-12-12:
- historical D1 is parked as HOLD under §5.4 rule 1, and D1 continues on the forward window only: "Park it, go forward";
- on items 2, 7 and 8 of the forward-D1 readiness plan (`docs/research/d1-forward-readiness-plan-v0.md`): "Yes, all three". Item 2: forward-D1 durable-visibility receipts may go ahead of G15, reusing G13's mechanism. Item 7: the sector source (rule 4). Item 8: option B, breakpoints from burn-in strengths and a power gate from §5.3's placeholder variances.

This revision writes the forward rules into the contract. It applies to the signed revision 9 body. The operator's go to apply it is the operator's SSH signature of the revision 10 statement, which names this draft by its sha256 and the revision 9 body pin.

| Change | Where |
|---|---|
| Forward D1 is a new registration, D1-F1-FWD and D1-F2-FWD; historical D1 stays parked | §5.4, this section |
| The forward window opens at W₀, after a burn-in of at least 61 sessions, not at the signing date | §5.2 |
| Forward inputs are proven by D by durable-visibility receipts; every input exclusion of a cell counts toward 10 % | §5.3, §5.4 rule 1 |
| Sector and sector ETF from the 8-K's SIC code | §5.1, §9 (G17) |
| One tier; breakpoints from burn-in strengths; zero day-0 move; event weeks | §5.1, §5.3 |
| The power gate from §5.3's placeholder variances, as a count trigger for the one look | §5.3 |
| Outcome prices: source, basis, when they are read | §5.3 |
| How revision 9's rules apply forward; the frozen spec's forward entries | §5.4 rule 1, §8 |
| Gaps G16 (forward stores, receipts, producers) and G17 (sector) | §9 |

**Rules (binding from this revision):**

1. **A new registration.** §5.4 says a changed family is a new registration on the forward period only. Forward D1 registers two hypotheses, **D1-F1-FWD** and **D1-F2-FWD**. They keep §5's families, event sources, clocks, universe, horizons, controls, ranking rule, thresholds, level and floors, except where this section says otherwise. The historical hypotheses D1-F1 and D1-F2 stay parked at HOLD. Their holdout stays unopened, and no 2019–2025 D1 price or outcome is read. A forward event is never read under G15 (revision 9's rule 1 is historical only).
2. **Burn-in, then the window.**
   - The **burn-in** starts at B₀, the first session on which the three forward producers run under the forward clock rule: the EDGAR collector, the price capture and the universe-and-identity run. Each must be at a producer version the independent reviewer has qualified (§10.7). A sealed receipt records B₀. The burn-in runs at least 61 sessions. It reads no outcome and publishes no outcome: only counts (events, and every exclusion by status, per family) and, in each window-open receipt, breakpoints. None of its events is ever in a look.
   - **Per family.** Each family's window opens on its own conditions, with its own window-open receipt and its own W₀. Where this section says W₀, it means the family's.
   - A family's **final span** is a run of 61 consecutive burn-in sessions with no producer version change among them, ending at the session being tested. A version change takes effect on the first session its version runs; that session may begin a span but not continue one. The exclusion test below and the breakpoints (rule 5) both use exactly this span, so a broken stretch before a fix is in neither.
   - The window opens for a family only if its input exclusions over its final span are at most 10 % of its eligible events in that span. Otherwise the burn-in continues, the cause is fixed and recorded, and a new final span is counted from the fix.
   - An event is in a final span, as in a window, by its day 0.
   - The family's **window-open receipt** is sealed after D of the first session at which a final span meets this limit and rule 5's conditions, so that session's events are decided before it is sealed. It carries the family's W₀, its final span, its breakpoints (rule 5), its burn-in counts and the sector table's counts (rule 4). It is published before W₀.
   - **W₀** is the first session after the family's window-open receipt is published. The family's forward window runs from W₀ with no end date. Its looks are set by rule 7.
   - **Window membership.** An event is in the family's window if its day 0 is W₀ or later, whenever it was accepted. An event whose day 0 is before W₀ is never in a look.
   - This replaces §5.2's "from the signing date" for D1. Burn-in events are outside every look by this rule, not only because no frozen spec entry covers them.
3. **Inputs, receipts and exclusions.**
   - Every forward input is stored in the insert-only forward stores of `docs/research/d1-forward-visibility-receipts-v0.md`. It is available by D only if the strict replay of its durable-visibility receipts at C = D shows exactly one version. Clocks 2 and 3 must also be at or before D. The receipt producer must be one the independent reviewer has qualified.
   - Replay statuses map to exclusions as follows: `NOT_VISIBLE` → `EXCLUDED_LATE_INPUT`; `UNPROVEN`, `AMBIGUOUS` or `INCONSISTENT` → `EXCLUDED_UNKNOWN_AVAILABILITY`; two or more versions → `EXCLUDED_REVISED_INPUT`. Each is counted.
   - A bar or filing stored and receipted before D is available by D, whenever it was retrieved. That includes warm-up bars and older listing filings loaded before the window opens.
   - An 8-K stored after D, by any later collector run, is still an event of its family: it is input-excluded as late, and counted. So a collector outage shows as late exclusions, not as missing events.
   - **Counting cutoff.** A window-open test counts the 8-Ks stored by the time its receipt is sealed, and a look counts those stored by the look. An 8-K stored later is reported, and changes neither. A window-open receipt is never sealed at a session whose scheduled collector run failed or did not run.
   - **One limit.** §5.3's 10 % applies to all input exclusions of a cell together, of every kind: late, unknown availability, revised, missing input, rule 9's (a). So on-time collection must be well above 90 % of eligible events.
4. **Sector (closes the sector gap, G17).** §5.1 names `analysis/sector_map` as of the event date. That map is current, not dated, and covers 3,533 curated names, not the D1 universe. The operator ruled on 2026-12-12 for Tiingo's company-list sector, snapshotted daily ("Yes, all three", item 7). On GRID's Tiingo plan that list serves no sector outside the Dow 30 (measured 2026-11-19, `docs/reference/SMALLCAP_UNIVERSE.md`). The operator then re-ruled the same day, on the question "Use the 8-K's SEC industry code for sector instead?": "Yes, use SIC codes" (#1129 comment 7657071610). That ruling supersedes the Tiingo one, and this rule carries it out.
   - **Source.** The sector of a forward event is read from the SIC code in the event's own 8-K header (EDGAR's "STANDARD INDUSTRIAL CLASSIFICATION" for the filer whose security the identity run links, rule 9). When several filers link, their SIC codes must map to one ETF; codes that map to different ETFs make the event `EXCLUDED_INPUT`, counted as an unmapped SIC. EDGAR stamps it at filing, so it is the sector as of A. It is stored with the filing in `d1_edgar_filings.filer_sic` (each filer CIK mapped to its four-digit SIC code, or null), part of the row's version, and proven by D like every input. A header with no SIC code for that filer, or a SIC code the table below does not map, makes the event `EXCLUDED_INPUT`, counted under rule 3's one 10 % limit. The forward EDGAR collector already reads each 8-K's header, so this needs no paid upgrade and no new timer.
   - **Table.** Each SIC code maps to one Select Sector SPDR ETF. The first matching row wins, read top to bottom:

     | SIC codes | ETF |
     |---|---|
     | 2830–2836, 3840–3851, 5122, 6324, 8000–8099, 8731 | XLV |
     | 2840–2844, 5331, 5400–5499, 5912 | XLP |
     | 3570–3579, 3661–3679, 3820–3839, 7370–7379 | XLK |
     | 1520–1522, 1531, 3021, 3630–3639, 3651, 3710–3716 | XLY |
     | 2700–2799, 4800–4899, 7311, 7800–7899 | XLC |
     | 1200–1399, 2900–2999, 4610–4619, 4922–4923, 5171–5172 | XLE |
     | 3812, 4950–4959 | XLI |
     | 4900–4999 | XLU |
     | 6500–6553, 6798 | XLRE |
     | 6000–6799 | XLF |
     | 0100–0999, 2000–2199, 5100–5199 | XLP |
     | 1000–1099, 1400–1499, 2400–2499, 2600–2699, 2800–2899, 3000–3099, 3200–3399 | XLB |
     | 3600–3699, 3800–3899 | XLK |
     | 2200–2399, 2500–2599, 3100–3199, 3900–3999, 5200–5999, 7000–7299, 7500–7599, 7900–7999, 8200–8299 | XLY |
     | 1500–1799, 3400–3569, 3580–3599, 3700–3799, 4000–4799, 5000–5099, 7300–7369, 7380–7499, 7600–7699, 8100–8199, 8300–8999 | XLI |

     Every other code is unmapped: 0000–0099, 1100–1199, 1800–1999, 6800–6999, 7700–7799 and 9000–9999. The table is fixed by this revision, before any forward event is read, and changes only by a later signed revision. The burn-in reports the count of events per ETF and of unmapped codes.
   - **Known mismatches, accepted.** SIC is not GICS, and a company's SIC can lag its business. In a sample of 308 S&P 500 companies whose SIC codes were read from EDGAR on 2026-12-12, about four in five map to the fund that holds them, and about one in five does not. Examples of large companies that map elsewhere: Alphabet and Meta (7370, XLK; held in XLC); Visa, Mastercard, Accenture and PayPal (7389, XLI; held in XLF or XLK); Thermo Fisher (3829, XLK; XLV); Booking (4700, XLI; XLY); Disney (7990, XLY; XLC); Emerson, Hubbell, GE and Otis (3600 and 3670, XLK; XLI); CVS (5912, XLP; XLV); 3M (3841, XLV; XLI); Ecolab (2840, XLP; XLB); S&P Global and Moody's (7320, XLI; XLF); mortgage REITs (6798, XLRE; held in XLF). Their codes also hold many companies the mapping does fit, so they are left as they are. Six clean code groups were carved out above: 6324 (health insurers) to XLV; 1520–1522 and 1531 (homebuilders) and 3021 (footwear) to XLY; 7311 (advertising agencies) to XLC; 5171–5172 (petroleum wholesale) to XLE. The top quintile and the declare-all baseline use the same mapping, so a mismatch is assumed to add mostly noise rather than bias. That assumption fails if mismatches are related to strength or direction; the burn-in and every look report the count per ETF, so a shift is visible.
   - **Outcome.** The event's excess return is its return minus the return of that ETF over the same span, and SPY-relative is reported alongside, as §5.1 says.
5. **Tier and breakpoints (operator ruling, item 8, option B).**
   - **Tier.** There is one data-quality tier on the forward window: every read event has every input proven by D (rule 3), and every other event is classed by rule 9's order. So the ranking order is strength, then liquidity, then accession.
   - **Breakpoints.** Each family's breakpoints b₁ < b₂ < b₃ < b₄ are computed by the frozen estimator in `analysis/d1_ranking.py` from the strengths of that family's read events in its final span (rule 2). No historical price and no outcome is read. They are sealed in the window-open receipt and bind every forward event of the family.
   - If fewer than 100 of the family's events in its final span are read, or strict breakpoints do not exist, the window does not open for that family and its burn-in continues. This overrides §5.1, which makes the family HOLD when strict breakpoints do not exist: on the forward window the burn-in continues instead.
   - **Input prices.** Inputs read the same raw bars as outcomes (rule 8), never adjusted prices. Session u's daily return is (close_u + div_u) / (close_{u−1} / split_u) − 1, where div_u is its cash dividend per share and split_u its split factor, new shares per old share (0 and 1 when there is none), so a split or a dividend counts on its ex-date. Each input close is adjusted back from day 0: day 0's adjusted close is its raw close C₀, and each earlier session's adjusted close is the next session's adjusted close divided by one plus that next session's daily return. The day-0 move C₀ / P₋₁ − 1, the 60-session volatility, the strengths given to `analysis/d1_ranking.py` and rule 6's zero-move test all use these adjusted closes, for the burn-in's breakpoints and every window event alike. Liquidity is each session's raw close times its raw volume. §5.1's zero or missing price test reads the raw C₀ and P₋₁.
   - The burn-in is at least a quarter long and may hold one earnings season. Its strengths may not match the window's, so the top quintile's share of window events is reported with every look.
6. **Zero day-0 move and event weeks.**
   - A day-0 move of exactly zero (C₀ = P₋₁ on rule 5's adjusted closes, the move rounded to 10 decimal places) gives no direction and no strength above zero. Such an event is **not eligible**. It is counted and reported, and it is not an exclusion under §5.4 rule 1, because nothing is missing. §5.1's rule for a zero or missing price (C₀ or P₋₁ itself) still makes the event `EXCLUDED_INPUT`; §5.1 says nothing of a zero move. Not counting a zero move as an exclusion is a relaxation: a stale C₀ copied from P₋₁ would drop out rather than count toward the 10 % limit. So the burn-in and every look report the count of zero moves, per family.
   - An **event week** is the Monday-to-Sunday calendar week, US Eastern, that contains the event's day 0. It is used for §5.3's floor and for the bootstrap's event-week clusters. A cell's **event weeks** are the distinct event weeks of its matured top-quintile events; events outside the top quintile do not count toward the 60.
7. **Power gate and the one look (operator ruling, item 8, option B).**
   - No development data is read. The gate uses §5.3's placeholder per-event excess-return SDs: σ = 4 % at +5 and 8 % at +20. The assumed paired effect (top quintile minus declare-all) is §5.3's economic threshold, 0.5 % at +5 and 1 % at +20. The threshold applies to the top quintile's own mean, so with a positive declare-all a smaller paired effect can still give GO; the gate is a planning count, not a bound. The design effect is an assumed 2.5.
   - For a cell with n_T matured top-quintile events among n_A matured read events, the paired statistic's standard error is σ · √(2.5 · (1/n_T − 1/n_A)). Power is at least 0.5 when the effect is at least z · SE, with z = 2.2414 (one-sided 0.9875). When n_T = n_A / 5, that needs n_T ≥ 644 at either horizon.
   - **Matured.** An event's +h exit session is day +h, so the +5 horizon runs from the entry open on day +1 to the close of day +5. A horizon is matured once the first scheduled price capture after 20:00 ET on its exit session has run (rule 8). The trigger counts only matured horizons whose outcome bars are all stored; a horizon still missing a bar is not counted. A look is taken after the scheduled capture of its session has run. A scheduled capture that fails or does not run matures nothing; the next one that runs does. A capture that stores only some bars has run; a bar it did not store is missing (rule 8).
   - **What a look reads.** A cell's look reads exactly the window events whose horizon is matured at the look. Its statistic, its declare-all baseline, its floors and its input and outcome exclusions are all counted over those events. An event not yet matured at the look is not in the cell, and is never read later.
   - **The one look.** A cell is read once, at the first session on which its matured counts meet all three: at least 200 top-quintile events, at least 60 distinct event weeks of those top-quintile events (rule 6), and power at least 0.5 as above. The trigger uses counts only, never an outcome. The owner registers this trigger for each cell before W₀.
   - A family's verdict under §5.4 is taken when its second cell is read or stops. If either cell stops underpowered, the family is HOLD under §5.4 rule 2 from that session.
   - If a cell's trigger is not met within 156 weeks after W₀, the cell is STOP_UNDERPOWERED and its family is HOLD under §5.4 rule 2.
   - At the full-universe event rates of the readiness plan (4,653 D1-F1 and 1,716 D1-F2 events a year, with a top-quintile share of 0.2), the power count is met after about 36 weeks for D1-F1 and about 98 weeks for D1-F2. So D1-F1 waits on its 60 event weeks (about 64 weeks) and D1-F2 on its power count, each plus its horizon. That rate is conservative if exclusions stay at most 10 %. At a top-quintile share of 0.1, the readiness plan's pessimistic case, the count is n_T ≥ 724 and D1-F2 needs about 219 weeks, past the 156-week limit: D1-F2 would then stop underpowered. The estimate is not a rule.
8. **Outcome prices.**
   - **Bars used.** A horizon's outcome uses every session from the entry session (day +1) through its exit session, for the event's Tiingo permanent id, its sector ETF (rule 4) and SPY: open, close, dividend and split factor. All come from Tiingo daily bars, stored raw in `d1_price_bars`. Adjusted prices are never read, because Tiingo restates them after every later dividend or split.
   - **Return basis.** Each return is the total return from the entry open to the exit close, for the stock, its sector ETF and SPY alike. A split or a cash dividend counts only if its ex-date is after the entry session and on or before the exit session: one whose ex-date is the entry session is already in the entry open. A counted split scales the prices before its ex-date. A counted cash dividend is reinvested at the close of its ex-date. The E2 rule's reviewed code computes it.
   - **Which version.** Each bar used is the first version stored for its key in `d1_price_bars`, whichever run stored it. It counts as stored once that version has its retrieval and durable-visibility receipts, and a later version never replaces it, even when the first has none yet. The daily capture may already have stored it before D. The first scheduled price capture after 20:00 ET on the horizon's last session stores every bar of the span not yet stored, for instance for a stock that left the daily capture's list. A bar once stored is never re-read to replace it, and a later version is reported, not used.
   - **Retries end at the look.** If a run fails to store a bar, each later scheduled run tries again, until the session of the cell's look. A horizon with any bar of its span still not stored then is `UNAVAILABLE`.
   - They are outcome-clock observations (§2.2). They never decide an event's selection, direction or bucket. An outcome not yet matured is `PENDING` and outside the look (rule 7). Among the events a look reads, a horizon with a bar still not stored is `UNAVAILABLE` and counts as an outcome exclusion. A company that stops trading before its exit session is `UNAVAILABLE`. These are reported apart from other outcome exclusions, by cause (acquired, delisted or unknown) as a filing stored by the look states it.
   - **E2.** The decisions at D are written to an `e2-stream-v1` decision log (`evals/e2/adapters/e2_stream.py`). A versioned E2 rule computes §5.3's statistic: top quintile minus declare-all, net of 10 bp per side, a block bootstrap by event week (rule 6) and issuer (CIK), B 10 000, seed 20261107. The rule is reviewed code, fixed before W₀.
   - Other price feeds are not inputs to forward D1. That includes GRID's `Tiingo_Prices` job and its ticker lists: the oracle and freshness universes, gem alerts, static, sector-map, hypothesis, insider-buyer and supply-chain lists.
9. **Revision 9's rules on the forward window.**
   - **Rule 2 (listing venue)** applies to every forward event. It reads only the forms it names, accepted before A and stored in `d1_edgar_filings` with receipts by D. Forward, "the event's price request" is the input bars read by D: from the first bar of the 60-session volatility window through day 0.
   - **Rule 4 (refusals)** applies with three changes on the forward window. (a) counts toward rule 3's limit; (b) is outside the universe.
     - **Order.** Each event gets one class, in this order: (b); below the floor, measured only on bars available by D (rule 3); not eligible (rule 6's zero move, measured on closes available by D); read; any other event is input-excluded: (a), late, unknown availability, revised, missing input, or a missing or unmapped SIC, each counted by kind. An event whose floor cannot be measured on bars available by D is input-excluded, not below the floor. The floor is the median of the 60 sessions' raw close times raw volume ending the session before A (§5.1; a bar with zero volume counts 0), and it needs all 60 bars available by D. A company with fewer than 60 sessions with a stored bar by then (a bar with zero volume counts as one), or a window bar that is missing, late, of unknown availability, revised, or has volume and no positive close, makes the event input-excluded, counted by that bar's kind (missing input for a short history). Such an event is never below the floor.
     - **Denominator.** A cell's eligible events are its read events plus its input-excluded events. Rule 2's window-open test and the cell's input and outcome 10 % tests (§5.3, counted separately) use that denominator. The declare-all baseline is the cell's read events.
     - **Per cell.** Each cell counts over its own look's events (rule 7). Rule 4's sentence that a family's input exclusions are the same in both of its horizon cells does not apply forward.
   - **Rule 5 (identity look-ahead)** does not arise forward. The identity run reads only the `security_master` snapshot stored and receipted by D, so every fact it uses was known by D. An event is (a) unless the identity run links at least one of its filers to a security in that snapshot. With several filers, the filers that link must all name one security, and a filer that does not link does not block the event, as in history (`analysis/d1_universe.py`, co-registrants). A filer whose link is ambiguous (more than one security, or more than one share class) makes the event (a), as in history. Filers that link to different securities make the event (a).
   - **Rule 1 (the G15 route)** does not apply forward.
10. **Frozen admission spec, forward entries.** A reviewed code change to `analysis/d0_admission.py`, with a new `FROZEN_SPEC_SHA256`, adds D1-F1-FWD and D1-F2-FWD before W₀. Each copies D1-F1's or D1-F2's level, floor, cells and cell floors, and sets:
   - `window`: `{"forward_from": W₀}`, from the window-open receipt;
   - `scope`: `forward_from`;
   - `judged_historical_d1`: false;
   - `required_inputs`: `sec.edgar.8k_forward`, `tiingo.eod_forward_capture` and `universe.d1_forward_snapshot`, each registered in the manifest with receipts;
   - `blocking_gaps`: G16 and G17.

   D1-F1 and D1-F2 are left as they are.
11. **Earlier D1 collector plans.** `docs/research/d1-collector-shadow-observation-proposal-v0.md` and `docs/research/d1-one-filing-run-plan-v0.md` were plans to observe one filing through the `earnings_events` collector and the document archive. Forward D1 does not read either, so the new EDGAR collector supersedes them for D1. They stay on record unchanged, and neither is a precondition of any rule here.
12. **What this revision does not do.**
   - It qualifies nothing. Each forward producer and reader is qualified by the independent reviewer (§10.7).
   - It admits nothing. §8 and the G14 verifier apply in full to D1-F1-FWD and D1-F2-FWD, and the reviewer and the operator sign each admission.
   - It applies no DDL, starts no timer, collector or burn-in, and reads no price or outcome. Each is its own approval: the operator's items 3, 4, 5, 6 and 9 of the readiness plan.
   - Apart from the sentences this revision adds to §5, the two rows it adds to §9 and this section, every rule, threshold, window, floor and horizon in sections 1 to 9 is unchanged. So are revision 9's rules for history, the frozen admission spec (until rule 10's change) and the typed G15 closure shape.

<!-- D0-CONTRACT-BODY-END -->
