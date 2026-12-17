# M2 first evaluation studies: three S1 candidates, v0 (PROPOSED, none registered; M2-DUR-1 on HOLD)

Issues: [#960](https://github.com/3pacs/GRID/issues/960) (M2), [#1129](https://github.com/3pacs/GRID/issues/1129) (D0).
Protocol: [`m2-outcome-lineage-protocol-v0.md`](m2-outcome-lineage-protocol-v0.md), adopted v0 rev 7 (cited as M2 §n).
Machine-readable companion: [`m2-first-s1-candidates-v0.json`](m2-first-s1-candidates-v0.json). It carries the same
records field by field; where the two differ, the JSON is the record and this text is wrong.

**Status: PROPOSED, revision 3.** M2-PUB-1 and M2-LIQ-1 are PROPOSED. **M2-DUR-1 is PROPOSED on HOLD**: it is not
registrable until its TLT source is settled (§4.2, review note A). Drafted 2026-12-17 by the research owner (Claude).
Revision 3 answers the second review, REQUEST_CHANGES at `4f3c57b3`
([verdict](https://github.com/3pacs/GRID/pull/1773#issuecomment-7821377193)); §8 is its change map. Revision 2 answers the
independent reviewer's REQUEST_CHANGES at `5ad7ab07`
([verdict](https://github.com/3pacs/GRID/pull/1773#issuecomment-7820699795)) and writes in the reviewer's D1
custody ruling ([ruling](https://github.com/3pacs/GRID/pull/1773#issuecomment-7820736898)); §7 is the change
map. Nothing here
is registered. Registering a
candidate and spending its one look is the owner's decision. Until then no study code exists, no window is open,
and nothing below reads, writes or schedules anything.

| ID | Study | Shape | Earliest look |
|---|---|---|---|
| **M2-PUB-1** | Publication claim outcomes, by claim type × instrument × horizon | the M2 §2 / §5 outcome lineage, run forward | fixed, R = 2027-07-15 12:00Z |
| **M2-DUR-1** | Rate-shock duration playbook with a stock–bond-correlation selector | lever + playbook + selector; §3.1 co-firing | count trigger, cap R = 2029-01-08 12:00Z |
| **M2-LIQ-1** | Net-liquidity lever and its funding → credit → equity chain | lever + named actors; §3.2 chain | count trigger, cap R = 2030-01-14 12:00Z |

Recommendation: register **M2-PUB-1** first (§5).

## 0. How these were drafted (no outcome read)

- **Read:** the M2 protocol and companion; D0 revision 10 as signed (§2 clocks, §4 spent periods, §5.3–§5.4 form);
  `docs/reference/RESEARCH_FINDINGS.md`, `EDGE_STREAM.md`, `HYPOTHESIS_SCORING_V2.md`, `MARKET_STATE_RECORD.md`;
  `evals/e2` (rules, cost model), `evals/e3` (ledger); `evals/e2v3/d1_outcome.py`;
  `scripts/grade_publication_review.py`; `store/observations.py`; and `intelligence/regime/market_state.py`.
- **Queried:** read-only sessions on griddb, 2026-12-17, collecting metadata only:
  - From the findings catalogue: family, area, kind, status, window and rule text. No effect, interval, t or verdict
    column was selected.
  - From the publication tables: run counts, publication days and column names, plus distinct claim counts by
    claim type × channel × instrument. No verdict, evidence or root cause was selected.
  - For the FRED, ETF and market-state inputs: row counts, last observation date and pull times.
  - The market-state record's variable names.
  - Revision 2: for `YF:TLT:adj_close` and `YF:TLT:close` in 2026, only labels (`obs_date`), source, pull timestamp
    and the payload's `pull_run_id`. These measure how often one pull carries two labels, and when a completed
    close is first pulled. No value was selected.
- **Not read:** any return, price value, verdict, effect or outcome of any registered look, any D1 holdout outcome
  (2019–2025), and any D1 forward store row.

The measured counts used below: over 43 publication days (2026-11-04 to 2026-12-16), about 7.2 distinct thesis
direction claims a day (SPY), about 9 figure claims a day across 12 instruments, and about 0.6 LLM-extracted
direction or level claims a day. That gives 132 review runs, about 3 a day, because the grader re-grades each day
for 10 days.

## 1. What none of them may touch

| Rule | Source |
|---|---|
| Forward data only, opened after registration. Every historical window is either spent in the catalogue or D0 §4, or is a protected reservation. A forward window is new data. | M2 §3 S0/S2; D0 §4; RESEARCH_FINDINGS |
| No new provider, timer, Hermes job or spend. Each study is one read-only script run once at its look, on the research host, under M2 §4. | M2 §4 |
| No D1 or D2 estimand. M2-DUR-1, M2-LIQ-1 and M2-PUB-1's C1b read SPY and sector-fund bars only, never a D1 event security, and only under the five D1 custody conditions of §3. No D1 producer changes for M2. Their estimands are neither a stock net of its sector fund (D1) nor SPY options (D2). | D0 §5, §6, §10.9 |
| Nothing promotes. A PASS or GO is a candidate report for the owner. | M2 S8 |
| Files listed in `d1-qualified-versions.json`, the pinned M2 protocol, and its pin test are untouched. | task rule |

## 2. Registration path

Neither enforced S1 path fits these shapes:

- the edge stream registers only families coded in `alpha_research/edge_stream/families.py`, on Polygon bars;
- hypothesis scoring v2 registers only `discovered_hypotheses` rows.

The E3A ledger (`evals/e3/ledger.py`) has no production instance. So S1 binds by `POLICY` here (M2 §3, S1 row). The
proposed registration act for any one candidate is:

1. **The owner's go**, in their own words, on #960, naming the candidate ID.
2. **The record is fixed.** The research owner commits a copy of that candidate's JSON record with `status: REGISTERED`
   and its concrete dates (§2.1), and pins its sha256 with a test the house way (as D0 does). Any later edit is a
   new registration on new data, never a re-pin.
3. **The study code is pinned.** It is a separate PR, tested on fixtures only (the S3 canaries below), reviewed by
   the independent reviewer session. Its tree sha256 goes into the registration before W₀. A code change after W₀
   abandons the study, and abandonment counts as a failure (M2 S1).
4. **Optional E3A record.** If the owner wants the E3A ledger used, its genesis and a `proposed` record are the
   owner's decision. They are not required here.

### 2.1 Dates

The dates below assume registration (steps 1–3) lands on main by **2026-12-31**. If it lands later, every date shifts
by the same rule:

- **W₀** is the first NYSE session at least two sessions after the registration commit;
- the window keeps its length, and caps keep their span from W₀;
- R keeps its offset from the window end.

The registration commit states the concrete values.

## 3. Shared definitions

- **Calendar.** NYSE sessions are counted on the pinned XNYS manifests: `factory_session_calendar.PINS`, as the
  market-state record does. Its forward part, `factory-xnys-2026-11-11-2027-12-31.json`, ends on 2027-12-31.
  - **Sessions after 2027.** M2-DUR-1 and M2-LIQ-1 count sessions past that date. Their registration adds one
    manifest before W₀: `m2-xnys-2028-01-01-2030-12-31.json` (1 096 days, the reader's limit).
  - **How it is built.** `scripts/build_factory_calendar_manifest.py`, with the exporter the existing parts name:
    exchange_calendars 4.11.2, pandas 2.3.3, numpy 2.5.4, tzdata 2026.6. The calendar bounds are 2026-01-01 to
    2030-12-31.
  - **How it is checked.** First rebuild 2026-11-11:2027-12-31 and compare its sessions with the reviewed part, as
    the script's docstring requires. Then the new file's sha256 goes into the registered record.
  - **Unscheduled closures.** A session the manifest lists but the exchange later closes, such as a national day of
    mourning, has no bar. It is `UNAVAILABLE_PRICE`, counted, and the manifest is never edited.
  - **The market-state record has the same limit.** It refuses any day after 2027-12-31 until its own pins are
    extended. That is the market-state owner's change, not this study's. Until then, every later decision reads
    `REGIME_UNKNOWN` and is counted, and rule 1 of each list holds on it. The registration says whether that
    extension is in place.
- **ISO week.** The ISO week of a New York date.
- **Costs** use the E2 cost model `e2-costs-v1`, class `us_equity_etf_large`: 0.5 + 0.5 + 2.0 bp a side, which is
  **6 bp a round trip** per ETF leg. A sensitivity at 2× is reported. A result without costs is labelled gross and
  cannot pass (M2 S4).
- **Fund total returns** come from the raw bars in `d1_price_bars` (close, open, cash dividend, split factor). These
  exist for SPY and the 11 Select Sector SPDRs, and are computed with the arithmetic of
  `evals/e2v3/d1_outcome.total_return`:
  - a split or cash dividend counts only if its ex-date is after the entry session and on or before the exit
    session;
  - a counted dividend is reinvested at its ex-date close.

  Close-to-close holds (M2-PUB-1) apply the same rule from the entry close. A missing bar makes that position
  `UNAVAILABLE_PRICE`: it is counted, never filled.

  **Which version.** Each bar used is the **first version stored** for its key, as D0 §10.9 rule 8 has it for D1's
  outcomes. It is read through `ingestion/d1_forward/reader.read_bars` at R, with D1's qualified producer versions.
  - The bar used is **`rows[0]`** of a key whose status at R is `VISIBLE`: the visible version with the lowest
    `row_id`. It is never `Read.one`, which is `None` when the key has a second visible version (its exclusion is
    then `EXCLUDED_REVISED_INPUT`). So a revised key still yields its first stored bar; it does not become
    `UNAVAILABLE_PRICE`.
  - A key whose status at R is not `VISIBLE` (missing, `UNPROVEN` or `INCONSISTENT`) is `UNAVAILABLE_PRICE`.
  - A later version of a key is reported (`REVISED_BAR_REPORTED`) and never used.
  - Every S3 fixture below includes a revised-bar case: a second version of a stored bar must not change the
    result.

  **D1 custody.** The reviewer's ruling
  ([7820736898](https://github.com/3pacs/GRID/pull/1773#issuecomment-7820736898)) lets M2 read these bars under
  five conditions. They bind M2-DUR-1, M2-LIQ-1 and M2-PUB-1's C1b, and the study script asserts each one:
  1. **The 12 funds only, by ticker:** SPY, XLB, XLC, XLE, XLF, XLI, XLK, XLP, XLRE, XLU, XLV, XLY (the D1
     capture's `FUNDS`). M2 never reads a permanent id, a snapshot, a filing or a D1 log. A fixture shows that a
     request for anything else raises before any query is sent.
  2. **Through `ingestion/d1_forward/reader.py`**, imported unedited. The engine handed to `read_bars` opens
     `READ ONLY` transactions under a research role that is neither `grid_d1_writer` nor a superuser (a superuser
     bypasses every grant), and a fixture shows a write
     through it fails. The bar used is the first stored version (D0 §10.9 rule 8), and a missing bar is
     `UNAVAILABLE_PRICE`.
  3. **From W₀ onward only**, and never before 2026-01-01. The request's first date is max(W₀, 2026-01-01); a
     filter drops any earlier session, and a fixture shows a request that starts earlier raises. For M2-PUB-1,
     W₀ is the cohort's first day, 2027-01-04. No study reads a bar from before its window, so M2-DUR-1's beta
     uses window bars only (§4.2).
  4. **No D1 producer change for M2.** No TLT, no added fund, no `--also` and no warm-up. TLT stays a store
     series read through `store/observations.py`.
  5. **Gaps in the D1 capture are `UNAVAILABLE_PRICE`**, counted toward each record's 10 % HOLD (M2-PUB-1 rule 1,
     M2-DUR-1 rule 1, M2-LIQ-1 rule 1). M2 never asks D1 to re-run or backfill a bar.

  The ruling also settles review note 5's custody question. A separate M2-owned price capture is not wanted, and
  none is planned.
- **Market-state regime** is read through `intelligence/regime/market_state_reader.read_decision_record` at the
  study's decision instant. That is the newest record written by that instant (joined on `computed_at`, #1191). An
  input is usable only with status `ok` and a finite value. Anything else is `REGIME_UNKNOWN`, counted and excluded
  from the regime splits only.
- **Uncertainty** comes from a block bootstrap, B = 10 000, with percentile intervals. The blocks and seed are stated
  per study. A one-sided p is the share of bootstrap means on the wrong side of 0. The verdict reads BH-FDR q over
  the declared family (`offline_research_proof.bh_adjusted`). Effect ± interval is reported first, then the verdict
  (M2 S5).
- **Power figures use placeholders, flagged.** They are assumed variances, not estimates: no data was read to set
  them, as in D0 §5.3. The floors are fixed whatever the true variance turns out to be. Each MDE assumes 80 % power
  at the worst-case BH level of its family.
- **Cell verdicts.** `UNDERPOWERED` means below the floor; it is never `FAIL`. `PASS` means the floor is met, the
  BH q ≤ 0.05 and the declared sign holds. `FAIL` means the floor is met and the cell did not pass. The family
  verdict is the first matching rule of its GO / HOLD / RETIRE list, in D0 §5.4 form.
- **One look** (S7). The study reads outcomes once, at R. An interim read is labelled interim, logged, and changes
  nothing. Every verdict, including `UNDERPOWERED` and `HOLD`, is published.

## 4. The candidates

### 4.1 M2-PUB-1: publication claim outcomes

**Question.** How often do the sentences GRID publishes hold, by claim type × instrument × horizon? For the daily
thesis direction, does it beat a no-skill control, and would following it have paid after costs? Per M2 §2.4.5,
the answer describes published sentences, not GRID's reasoning (L1 and L5 open).

**Why forward only.** Every historical run is `VISIBILITY_UNKNOWN` until L8 closes (M2 §2.2), and verdicts already
stored may have been read in operations or S0. The study's own read at R is its visibility witness, which M2 §2.2
allows for forward studies.

| Field | Record |
|---|---|
| Cohort | publications in `thesis_snapshots`, `market_briefings` and `market_diary` whose New York `published_at` date lies in **2027-01-04 .. 2027-06-30** (123 sessions, about 178 publication days) |
| Frozen setup (M2 §2.4.2, L2) | grader `grid/grade_publication_review-v3-range-pairing`, `extract-v3`, tier REASON, as recorded in `publication_review_runs.grader`. If main runs other values at registration, the registration records those. Cells C1 and C2 are **deterministic extractions**: the thesis row comes from the stored `overall_direction`, and figures come from the regex table. They do not depend on an LLM. Cell C3 also pins the day's `extraction_models`, and a run with another set is `OUT_OF_SETUP` for C3 only, and counted |
| Read instant R | **2027-07-15T12:00:00Z**. This is at least 14 days after the last cohort day: the longest horizon is D+9, and publication day D is graded on D+1 .. D+10 at 11:35Z (the grader's look-back is yesterday − 9 .. yesterday). The last cohort day, 2027-06-30, is last graded on 2027-07-10 |
| Read and witness (S2, M2 §2.2) | One `REPEATABLE READ READ ONLY` transaction on the primary (not a replica), with its snapshot acquired at or after R, in two steps. **(1) Identities.** Every `publication_review_runs` row for the cohort days (`id`, `review_sha256`, `graded_at`, `publication_day`, `supersedes_run_id`); these are the positive witnesses. Then the claim identities of the selected runs (`publication_id`, `claim_sha256`, channel, claim type, instrument, `stated_at`, `horizon_end`). These are written and hashed as the frozen run and claim set. **(2) Outcomes.** Verdict, evidence and root cause for exactly that frozen set, from the same snapshot |
| Run per day (M2 §2.4.3) | The head of the day's supersession chain among the runs returned. Two heads make the day `DAY_FORKED`, which is counted. Nothing seen after R is added (no substitution) |
| Day eligibility (M2 §2.4.4) | The producer `receipt.json` exists, and a grader receipt (`WRITTEN` or `UNCHANGED`) carries an `ingest_confirmation` whose `run_id` and `review_sha256` equal the selected head run's. Receipt files are read at R with their sha256 recorded. Anything else is `DAY_INELIGIBLE`, counted. Late captures are reported apart, never pooled |
| Outcome definition | M2 §2.2 states derived at R. The matured denominator is `CONFIRMED`, `REFUTED`, `PARTIAL` and `UNAVAILABLE`. `PENDING`, `NOT_ASSESSED`, `UNMEASURABLE`, `UNKNOWN`, `NOT_VISIBLE` and `VISIBILITY_UNKNOWN` each get their own count beside every rate |
| Cells | **C1** direction × SPY × thesis horizon (the first session on or after the stated New York date + 3 days; `thesis_snapshots`). It is confirmatory, and is read two ways: **C1a** accuracy lift and **C1b** follow-the-thesis net. **C2** `data_quality` figure × instrument × "at statement" (horizon_end = stated_at + 1 min). These are quality cells: one per instrument (^VIX, ^GSPC, ^VIX9D, ^VIX3M, ^IXIC, T10Y2Y, DGS2, and OTHER, which pools every other figure instrument) and **C2-ALL**, every figure claim pooled; m = 9. **C3** LLM-extracted direction and level claims × instrument × horizon (`close` / `next_close` / `week`). These are descriptive: counts and rates, no verdict. Event and causal claims, and withheld narratives, are reported as `UNMEASURABLE` counts per channel |
| Rule and variants (C1a) | Row score s: confirmed 1, partially_confirmed 0.5, refuted 0, `UNAVAILABLE` 0. **Control K1** (always bullish) is scored the same way, on the move the grader recorded for that row: the `grader` evidence item.
  - **An `UNAVAILABLE` row** has no recorded move. It scores 0 in **both** arms, so d = 0, and it stays in the denominator as a non-success (M2 §2.2).
  - **`CONTROL_UNPARSEABLE`** applies only to a `PRESENT` row (confirmed, refuted or partial) whose recorded move cannot be parsed. Such a row is dropped from both arms and counted, and it counts toward rule 1's exclusion limit. **Control K2** (persistence: the sign of SPY over the 3 sessions ending at the baseline session, ±0.5 % band) is reported and not judged. The day value d = mean of (s − s_K1) over the day's denominator rows. Sensitivity: partial scored 0 |
| Rule (C1b) | Each matured `bullish` or `bearish` thesis row is a position, side ±1, in SPY. **Entry:** the first SPY session close strictly after `stated_at`. **Exit:** the row's horizon-session close. An exit at or before the entry session is `NOT_TRADABLE`, counted. Neutral rows hold no position (`NEUTRAL_NO_TRADE`, counted). Net = side × total return − 6 bp, the total return from `d1_price_bars` under the §3 D1 custody conditions. The day value is the mean over the day's positions |
| Controls | K1 and K2 above. The economic control is the same SPY holds taken long on every row, net, and is reported |
| Leakage (S3) | (a) **Look-ahead canary** on fixtures: K2 fed a close dated after `stated_at` must raise (`assert_no_lookahead`), and a C1b entry at a close at or before `stated_at` must raise. (b) **Late / revised / missing / duplicate fixture.** A run committed after R never enters the frozen set. A head run graded before a row's horizon makes that row `NOT_ASSESSED`. A duplicate `claim_sha256` in one publication counts once (`DUPLICATE_CLAIM`). A missing endpoint graded after the horizon is `UNAVAILABLE`, in the denominator. A second stored version of an SPY bar leaves C1b unchanged. A gap in the D1 capture is `UNAVAILABLE_PRICE` and counts toward rule 1. The §3 custody fixtures (a non-fund request, a write, and a request starting before W₀ each raise) run on C1b's read. (c) **Disclosed limits.** Close evidence is dated by observation date (L7). The grader's baseline is the last close **before** publication, so C1a credits any intraday move before `stated_at`. C1b exists to remove that, and the gap between the two is reported as "pre-publication drift" |
| Costs (S4) | C1b: 6 bp a position, with sensitivity 12 bp. C1a and C2 are accuracy measures with no trade, labelled so; neither can make GO alone |
| Uncertainty (S5) | Blocks are the ISO week of the publication date; seeds 20270104 (C1a), 20270105 (C1b). **BH family F_PUB = {C1a, C1b}**, q 0.05, one-sided > 0. **C2** is outside the discovery family, and a percentile bootstrap is not used for its rare-event share. Each of the 9 C2 cells takes a **Wilson score bound** at one-sided 1 − 0.025/9 on its refuted share. The bound uses an effective n = n / DÊ, where DÊ = 1 + (m̄ − 1) × ICĈ, from the one-way ANOVA estimator over publication-day clusters, computed at the look and floored at 1 |
| Regimes (S6) | From the decision record at each row's `stated_at`: VIX label {low, below} / normal / {above, high}, and the sign of `spy_vs_200d`. Each is reported per regime with n; there is no verdict per regime |
| Fixed look (S7) | One look at R, on the frozen set |
| Minimum sample and power | **C1a and C1b**: ≥ 100 eligible publication days with at least one matured denominator row (C1b: at least one tradable position), across ≥ 20 ISO weeks. The placeholders assume a day-level SD of d of 0.5, a 3-day overlap design effect of 1.5, and BH worst case α = 0.025. That gives a C1a MDE of about 0.17 score points (about 17 points of hit rate). For C1b, a 3-session SPY return SD of 1.6 % gives an MDE of about 0.55 % a position. **C2**: ≥ 500 matured figure claims and ≥ 60 publication days per cell. Under the declared Wilson method, a true refuted share of 1 % with DÊ = 2 gives an upper bound of about 4.7 % at n = 500, so a PASS is reachable. (At n = 250 it is about 7.55 %, so a PASS is not; the normal approximation's 3.4 % is not the declared method.) At the measured rates (about 3.2 ^VIX figure claims a day and about 9 in all), only **C2-ALL** (about 1 600) and **^VIX** (about 570) are expected to reach their floors. The other instrument cells are expected to be `UNDERPOWERED` and are reported with their counts. **C3**: floor 100 per cell, reported as `UNDERPOWERED` below it; at about 0.6 a day no C3 cell is expected to reach it |
| Effect and economic threshold | C1a: mean d > 0. C1b: mean net per day > 0, **and ≥ +15 bp** for GO. C2: refuted share ≤ 5 % (PASS when the Wilson upper bound is ≤ 5 %; FAIL when the Wilson lower bound, at the same level, is > 5 %; otherwise `HOLD_QUALITY`) |
| GO / HOLD / RETIRE (first match) | 1 **HOLD**: exclusions above 10 %. That is, `DAY_INELIGIBLE` + `DAY_FORKED` above 10 % of cohort days; `NOT_ASSESSED`, `UNAVAILABLE` or `CONTROL_UNPARSEABLE`, each above 10 % of C1's matured rows; `UNAVAILABLE_PRICE` above 10 % of C1b positions; or `UNKNOWN` above 1 % of C1 rows (a grader-owner defect). 2 **HOLD**: C1a or C1b `UNDERPOWERED`. 3 **RETIRE**: C1a and C1b both FAIL. This is a report recommending that the thesis direction never be cited as a forecast; it stays published as narrative. 4 **GO**: C1a and C1b both PASS and C1b ≥ +15 bp. This is a candidate report: the owner may register thesis direction as an E2 stream (L6, a new E2 version). 5 **HOLD** (catch-all): every other case, including the two disagreeing and C1b below +15 bp. C2 verdicts are reported alongside and never enter this list |
| Expected rows, runtime, output (§4) | About 700 run rows; frozen claim rows about 6 500 (declared cap 15 000); about 130 SPY bars; about 180 market-state records; about 360 receipt files. Runtime ≤ 10 min; output ≤ 30 MB with sha256 receipts. Over 2× any figure: `HOLD_BUDGET` |
| Co-firing (§3.1) | Not applicable: the claims are not trading signals. Near-duplicate thesis snapshots within one day are handled by the day unit |
| Chains (§3.2) | Not applicable |
| Known before any outcome (from code) | The figure grader's unscorable causes (`"<label>: GRID holds no … capture"`, `"… unreadable"`) start with none of M2 §2.2's recognised prefixes, so they derive `UNKNOWN_CAUSE`. C2 shows them on their own line. The C2 cell is `HOLD_QUALITY` if they exceed 10 % of it. This is gap L4, for the grader owner, and needs no change to this study |

### 4.2 M2-DUR-1: rate-shock duration playbook with a selector

> **HOLD: not registrable until its TLT source is settled** (second review, note A). The record below is kept as
> drafted, and its lever row is not valid as written.
> - **Two writers.** `yfinance_pull.py` (source `yfinance`) and `tiingo_pull.py` (source `TIINGO`) both write
>   `YF:TLT:adj_close`, so `read_window_known_at` without a `source` raises `MixedSourceError`. The market-state
>   record reads it from TIINGO only, because yfinance's `YF:TLT` rows hold wrong-instrument values.
> - **TIINGO** writes each label once and never rewrites it, and stores no dividend series and no payload. The
>   ex-dividend rule below (a rewrite of t−1 on the ex-date) cannot happen on its rows, and `BASIS_RESTATED_LATE`
>   can never fire.
> - **yfinance** stamps every 2027 capture `capture_state = UNKNOWN`, because the completed-close boundary is
>   defined for 2026 only. `read_completed_closes` skips such rows, so x_t would be `EXCLUDED_INPUT` on every 2027
>   session. The 2026 availability figures in the lever row do not carry over to 2027.
>
> A revision must name the source and define the 2027 completed-close boundary explicitly, for example from the
> pinned XNYS session close. It must also state a dividend rule the chosen writer supports, and re-measure
> availability from metadata on that source. The reviewer's two routes:
> - (a) TIINGO's insert-once `adj_close`, with a declared basis rule (a session whose t−1 vintage predates TLT's
>   ex-date is `BASIS_MISMATCH`, which needs ex-dates from a declared source), or price return on ex-dates
>   accepted as a declared, bounded bias of about one ex-date a month;
> - (b) TLT's raw `close` plus a dividend series, built as D1 builds fund total returns, with no D1 store
>   (custody condition 4).
>
> The TIINGO writer stores no dividend series, so route (b) needs a TLT dividend source declared first. M2-PUB-1
> and M2-LIQ-1 do not depend on any of this.

**Mechanism.**

- **Lever.** The long-Treasury price moves on a session; the actors are Treasury supply and the Fed path.
- **Equity duration.** Utilities and real estate are long-duration equities, priced off the discount rate.
- **The question.** After a large bond move, does the duration repricing keep going over the next week, net of costs?
- **The selector.** Is the effect larger when stocks and bonds move together, the discount-rate regime? There, rate
  moves are the market's common factor. When bonds hedge (the growth regime), a bond rally carries growth news,
  which an SPY-hedged position mostly removes.

**Unspent.** The closed `bonds` family traded SPY itself intraday on the bond move. `credit-lead`, `stress-kind` and
the lever map are SPY next-session or intraday tests on history. This is a sector-relative, 5-session forward test
on new data.

| Field | Record |
|---|---|
| Decision unit | NYSE session t from W₀ = **2027-01-04**. The decision instant is 15 min before the open of t+1 |
| Lever x_t | TLT total return on t = `adj_close`(t) / `adj_close`(t−1) − 1 from `YF:TLT:adj_close` (**source not yet named; see the HOLD box above**). **Each label takes its latest `SUCCESS` vintage pulled at or before the decision instant**, the `LATEST_AS_OF` rule of `read_window_known_at`. Label t's vintage must also be a completed close, pulled after t's close (`read_completed_closes` boundary). Without one, x_t is `EXCLUDED_INPUT`.
  - **Why not one pull.** Requiring both labels from one pull (the first draft) fails. The writer (`yfinance_pull`) rewrites an earlier label only when its value or payload changed, so a pull after t's close normally carries t alone. Measured from metadata only (labels, sources and pull timestamps, no values) on 239 sessions of 2026: a single pull held t and t−1 in the window after t's close and before the next decision instant on only **38** sessions.
  - **Availability under the latest-vintage rule.** t's completed close was pulled by the next decision instant on 155 of 239 sessions in 2026. The misses are the early-2026 months, before the daily capture: 0 of 39 in January and February. Since then it has held on 71 of 75 sessions from September to mid-December, and on 53 of 53 from October.
  - **Ex-dividend rule.** Tiingo restates every earlier `adj_close` when a dividend goes ex. Because the writer rewrites a label whose value changed, the pull that first holds t's completed close also rewrites t−1 when t is TLT's ex-date. The two latest vintages then share one basis.
    - The study checks this at the look, from pull timestamps only. A session whose t−1 vintage was pulled before t's vintage, where a later pull (after the decision instant) rewrote t−1, is counted as `BASIS_RESTATED_LATE`. Its fire is kept as decided, and a sensitivity drops those fires.
    - A second sensitivity drops every fire decided on the first NYSE session of a calendar month, TLT's usual ex-date. That pattern is assumed, not read. **z_t** is the trailing-robust/1 daily-fast robust z of x_t, against the same-rule returns of the 252 sessions strictly before t (minimum 120), as known at the decision instant (`intelligence/regime/baseline.py`) |
| Fire | \|z_t\| ≥ 1.0 |
| Playbook (rule, variants, instruments) | **P1** DUR = ½ XLU + ½ XLRE, less SPY, side = sign(x_t). **P2** XLF less SPY, side = −sign(x_t). **P3** XLK less SPY, side = sign(x_t). Each is held from the open of t+1 to the close of t+5, equal notional, total returns from `d1_price_bars` under the §3 D1 custody conditions. A beta-hedged P1 is a reported sensitivity, never a verdict. Its source: the daily total returns of XLU, XLRE and SPY from `d1_price_bars` (first stored versions, stored by the decision instant). Custody condition 3 admits window bars only, and no other source is declared, so the estimate uses the sessions from W₀ strictly before t, at most the latest 252, with at least 120. Fires in the first 120 sessions of the window (to about the end of June 2027) have no beta-hedged value and are counted as `BETA_UNAVAILABLE` |
| Selector | Regime from the decision record at the decision instant: **POS** if `stock_bond_corr` > 0 (60-session SPY–TLT return correlation), **NEG** if ≤ 0, otherwise `REGIME_UNKNOWN` |
| Controls | The same holds unconditionally on every session (not only fires), which is reported. A shuffled-side control (fire sessions with sides drawn by seed 20270107) is reported |
| Outcome | Net signed relative total return per fire, in bp |
| Split (S2) | The forward window is the holdout. There is no fitting: no parameter is estimated from outcomes. The 252-session lever baseline is input history only |
| Leakage (S3) | (a) **Canary on fixtures.** A TLT label dated t+1 offered at the decision instant must raise; a pull stamped after the decision instant must be invisible; and a market-state row with `computed_at` after the decision instant must be refused by `read_decision_record`. (b) **Late / revised / missing / duplicate fixture.** A late TLT pull gives `EXCLUDED_INPUT`. A revised `adj_close` vintage after the decision instant is ignored. A missing fund bar, including a gap in the D1 capture, is `UNAVAILABLE_PRICE`, and a second stored version of a fund bar leaves the result unchanged. The §3 custody fixtures run on DUR's read: a non-fund request (TLT included), a write, and a request starting before W₀ each raise; a beta window never reaches before W₀. Two pulls with the same labels use the latest at or before the instant. An ex-date pull that rewrites t−1 alongside t yields the same-basis ratio, and a late restatement after the instant is counted as `BASIS_RESTATED_LATE`. (c) Clocks: TLT label t (1), its pull (3, standing in for availability forward, D0 §2.3), the decision instant (6) |
| Costs (S4) | Two legs, at 6 bp each, for **12 bp a fire**; the ½/½ basket counts as one leg. Sensitivity 24 bp |
| Co-firing (§3.1) | P1, P2 and P3 fire on the same sessions by construction. `factory_stats.cofiring` (Jaccard, declared threshold 0.5) puts them in one cluster, which is **one trial** and one forward slot. The representative is chosen with no outcome: the most fires in the window, ties by ledger order, so **P1**. P2 and P3 earn credit only for incremental evidence (§3.1.5): the intercept of their net on P1's net across fires. That is the secondary family F_DUR_INC = {P2-inc, P3-inc}, BH q 0.05, reported, and it cannot make GO |
| Confirmatory family (S5) | **F_DUR = {T1, T2}**, BH q 0.05, one-sided. **T1**: P1 mean net per fire > 0. **T2**: the selector, P1 mean net in POS minus P1 mean net in NEG > 0. Blocks are the ISO week of entry; seeds 20270108 (T1), 20270109 (T2), 20270110 (incremental) |
| Regimes (S6) | The selector's POS and NEG, and the VIX label at the decision instant, {low, below} / normal / {above, high}, are reported per regime |
| Fixed look (S7) | Count trigger: the first Monday 12:00Z at least 10 calendar days after the exit session of the fire that meets every floor. Counting fires and regimes reads levers only, never outcomes. **Cap:** fires with t ≤ 2028-12-21 (exits by 2028-12-29); R = **2029-01-08T12:00Z** |
| Minimum sample and power | T1: ≥ 120 fires across ≥ 40 ISO weeks. T2: ≥ 40 fires in POS and ≥ 40 in NEG. Placeholders: a DUR − SPY 5-session SD of 2.0 % and an overlap design effect of 1.5 give an **MDE of about 0.63 %** a fire for T1, and about 1.5 % for T2. Expect about 75 fires a year, so the floors are likely met in 18–24 months |
| Effect and economic threshold | T1 mean net > 0 and **≥ +20 bp a fire**. For GO-SELECTED, the POS-regime mean net must also be ≥ +20 bp |
| GO / HOLD / RETIRE (first match) | 1 **HOLD**: `EXCLUDED_INPUT` + `UNAVAILABLE_PRICE` above 10 % of fire sessions, or `REGIME_UNKNOWN` above 10 % of fires (T2). 2 **HOLD**: T1 or T2 `UNDERPOWERED`. 3 **RETIRE**: T1 and T2 both FAIL. 4 **GO-SELECTED**: T1 and T2 PASS, and the POS mean net is ≥ +20 bp. The playbook entry is "P1 in POS only", a candidate report. 5 **GO-PLAY**: T1 PASS, ≥ +20 bp, and T2 FAIL. The entry is P1 unconditional, with the selector not shown. 6 **HOLD-REGIME**: T1 FAIL and T2 PASS. A regime-only play is a new registration on new data, never a re-cut of this window. 7 **HOLD** (catch-all): every other case, including results below an economic threshold |
| Expected rows, runtime, output (§4) | TLT adj_close rows for the window plus a 252-session baseline: about 6 000 vintage rows. Fund bars: 5 funds × about 510 sessions, so about 2 600. About 510 market-state records. Runtime ≤ 10 min; output ≤ 20 MB. Over 2×: `HOLD_BUDGET` |
| Chains (§3.2) | Not applicable |

### 4.3 M2-LIQ-1: the net-liquidity lever and its chain

**Mechanism, as a chain** (§3.2). The actors are the Treasury, through the TGA, the Fed, through its balance sheet,
and money funds, through the RRP. Their combined change in net liquidity, NL = WALCL − WTREGEN − RRP, changes bank
reserves. The proposed chain is:

1. **Funding (L1).** Fewer reserves raise repo rates relative to IORB.
2. **Credit (L2).** Tighter funding widens credit spreads.
3. **Terminal.** Risk assets fall.

The study measures each link's effect size and counts the chains, under §3.2's maturity and coverage rules. It also
tests the trade.

**Unspent.** No catalogue family names net liquidity. The desk's lever map weighed "eleven rule-bound flows"
historically, and its rule text does not say whether net liquidity was one. Forward weeks are new data either way.

| Field | Record |
|---|---|
| Decision unit | H.4.1 week w with its Wednesday level date d_w, from the first d_w on or after **2027-01-06** |
| Lever z_w | ΔNL₄w = NL(d_w) − NL(d_w − 28 days), with each part read through `read_window_known_at` at the decision instant, as `market_state.net_liquidity` defines it. z_w is the trailing-robust/1 weekly robust z against the previous 260 values (minimum 104). The market-state record's `net_liquidity_4w` is compared as a check only |
| Decision instant and entry | Entry session s_w is the first NYSE session whose open is at least 15 min after the latest `pull_timestamp` of the three inputs for d_w, and after the H.4.1 release (Thursday 16:30 ET). Usually this is Friday. If the inputs are not in by the next Wednesday, the week is `EXCLUDED_INPUT` |
| Links (observable, clock, lag window, coverage) | **Link days.** The NYSE sessions s_w .. s_w+4 that are not Federal Reserve holidays, by the Federal Reserve's own observance: the eleven holidays of `pandas.tseries.holiday.USFederalHolidayCalendar`, except that a holiday on a Saturday is **not** moved to the Friday (Reserve Banks are open that Friday), and a holiday on a Sunday is observed on the Monday. So 2027-12-31, a Friday and an NYSE session, is a link day, although pandas' default calendar would drop it. This drops Columbus Day and Veterans Day, when the stock market is open and FRED's funding and credit series do not print. They are numbered j = 0, 1, …, J (J ≤ 4). The 5 link days before s_w form the pre-window, counted by the same rule.
  - **L1 funding, per link day.** L1_j = mean(SOFR − IORB) over link days 0..j, minus the pre-window mean, in bp; FRED daily. Δf = L1_J.
  - **L2 credit, per link day.** L2_k = `BAMLH0A0HYM2` on link day k minus on the last pre-window link day, in bp; FRED daily. Δc = L2_J. **Terminal T**: SPY total return from the open of s_w to the close of s_w+4, less SOFR × 5/360, from `d1_price_bars` under the §3 D1 custody conditions. Coverage counts only if each series has a `SUCCESS` observation for every link day of the window and pre-window, pulled by R, shown by a receipt |
| Predicted signs | A drain (z < 0) raises Δf, widens Δc and lowers T; an add does the reverse |
| Chain events | **A-weeks** have \|z_w\| ≥ 1. **CONFIRMED** needs three things. j* is the first link day with L1_j ≥ 1 bp in the predicted direction. k* is the first link day with L2_k ≥ 5 bp in the predicted direction. Both must exist with k* ≥ j*, and T must have the predicted sign at s_w+4. **BROKEN_LINK** applies only on a matured window with receipted coverage. Otherwise the chain is **LINK_PENDING** or **LINK_UNOBSERVABLE**, counted and never negative. **Counter-cases** (§3.2.4): non-A weeks with \|T\| ≥ 1 % (terminal without the chain); A-weeks with a confirmed chain and T of the wrong sign. A terminal alone never confirms the chain |
| Effects | β₁, β₂ and β₃ are the OLS slopes of Δf, Δc and T on z_w (per 1 z), reported with intervals. **Economic E**: on A-weeks, SPY side = sign(z_w), net = side × (T) − 6 bp |
| Controls | All weeks, unconditional, for T and E (always long), reported. The A-week rule on a lever shifted one week (a placebo) is reported |
| Split (S2) | The forward window is the holdout. There is no fitting. The 260-week baseline is input history only (reading it is allowed: inputs, not outcomes) |
| Leakage (S3) | (a) **Canary.** An H.4.1 value pulled after the decision instant must be invisible to `read_window_known_at`, and an entry at an open before the pull must raise. (b) **Fixture.** A late H.4.1 gives `EXCLUDED_INPUT`. A revised WALCL vintage after the instant is ignored. A missing SOFR link day gives `LINK_UNOBSERVABLE`, and a Columbus Day session in the window is not a link day. A second stored version of an SPY bar leaves T unchanged, and a gap in the D1 capture is `UNAVAILABLE_PRICE`. The §3 custody fixtures (a non-fund request, a write, and a request starting before W₀ each raise) run on LIQ's read. A duplicate pull takes the latest at or before the instant. (c) Clocks: d_w (1); the H.4.1 release (2); the pull (3); the decision instant (6). Outcome series (SOFR, IORB, HY OAS) are outcome clocks, read at R (D0 §2.2) |
| Costs (S4) | 6 bp per A-week position; sensitivity 12 bp. β₁, β₂ and β₃ are effect sizes labelled gross, and cannot pass alone |
| Uncertainty (S5) | Blocks are 4 consecutive weeks, because ΔNL₄w overlaps 4 weeks; seed 20270111. **BH family F_LIQ = {β₁, β₂, β₃, E}**, q 0.05, one-sided in the predicted signs |
| Regimes (S6) | VIX label at the decision instant, and the sign of `yield_curve` (inverted or not), are reported per regime |
| Fixed look (S7) | Count trigger: the first Monday 12:00Z at least 10 calendar days after the exit session of the week that meets every floor. Counts read levers and calendars only. **Cap:** weeks with d_w ≤ 2029-12-26 (156 weeks); R = **2030-01-14T12:00Z** |
| Minimum sample and power | β cells: ≥ 104 matured weeks across ≥ 26 four-week blocks. E: ≥ 30 A-weeks across ≥ 15 blocks. Placeholders: a weekly SPY excess SD of 2.3 %, a design effect of 1.3, and BH worst case α = 0.0125. These give an **MDE for β₃ of about 0.8 % a week per 1 z**, which is large; β₁ at a weekly Δf SD of 1.5 bp gives about 0.5 bp per z; E at 30 events about 1.4 %. **The terminal and E cells are likely to end UNDERPOWERED or FAIL**, and this is said now. The funding link is the part most likely to be measured |
| Effect and economic threshold | E mean net ≥ **+25 bp per A-week** for GO |
| GO / HOLD / RETIRE (first match) | 1 **HOLD**: `EXCLUDED_INPUT`, `UNAVAILABLE_PRICE` (D1 capture gaps included), or baseline unavailable, above 10 % of weeks. 2 **HOLD**: β₃ or E `UNDERPOWERED`. 3 **RETIRE**: β₃ and E both FAIL. Net liquidity is retired as a trading lever; it stays a descriptive state variable. 4 **GO**: β₃ and E PASS, E ≥ +25 bp, and the chain is CONFIRMED in ≥ 50 % of A-weeks whose links are all observable. Without the chain it is **HOLD (mechanism not shown)**, §3.2.5. 5 **HOLD**: the cells disagree. 6 **HOLD** (catch-all): every other case, including β₃ and E both PASS with E below +25 bp (below the economic threshold) |
| Expected rows, runtime, output (§4) | WALCL and WTREGEN: about 420 weekly rows each, with baseline. RRP, SOFR, IORB and HY OAS: about 4 × 1 300 daily rows. SPY bars: about 800. About 160 market-state records. In all about 10 000 rows; runtime ≤ 5 min; output ≤ 10 MB. Over 2×: `HOLD_BUDGET` |
| Co-firing (§3.1) | Not applicable: one lever. The four family members are links of one chain, not co-firing signals |

## 5. Recommendation: register M2-PUB-1 first

1. **It reads within the year.** Its look is fixed at 2027-07-15, about seven months after registration, against 18
   to 36 months for the other two. The other two are honestly low-powered on any forward window GRID can wait for.
2. **It builds what every later study reuses.** That covers:
   - the M2 §2.2 states;
   - the visibility witness from the study's own read;
   - the frozen run and claim set;
   - day eligibility.

   None of that machinery exists as code yet. Building it once, on GRID's own output, de-risks M2-DUR-1 and M2-LIQ-1
   and the gaps L4 and L8.
3. **It has no trading stake, and costs nothing new.** It is one read-only script, on tables and receipts that already
   exist. Its C1 and C2 cells avoid the LLM-extraction gap (L2) entirely.
4. **It answers a standing question.** The thesis direction and the briefing figures are published every day. Whether
   they hold, and whether the thesis beats "always bullish", is the first thing the owner can act on.

If a second registration is wanted, **M2-DUR-1** is next once its TLT source is settled (§4.2 HOLD box); until
then it cannot be registered. It is the owner's preferred shape (lever, playbook, selector), has the larger
expected sample, and exercises §3.1. **M2-LIQ-1** is best kept as a slow mechanism study.
Its chain counts and funding link will say something; its trade likely will not.

## 6. What this document does not do

It registers nothing, opens no window, writes no code, and reads no outcome. It adds no DDL, timer, job, provider or
spend. It changes no file pinned by D0, D1 or M2, and amends nothing D0 fixes.

## 7. Revision 2 change map (answers REQUEST_CHANGES at `5ad7ab07`)

| Note | Change |
|---|---|
| 1. M2-LIQ-1's list had no rule for β₃ and E PASS with E below +25 bp | LIQ's list now ends with rule 6, a catch-all HOLD that names that case. DUR's rule 7 and PUB's rule 5 are also worded as explicit catch-alls |
| 2. DUR's one-pull TLT lever would rarely exist | Each label now takes its latest vintage known at the decision instant, with t required as a completed close. The ex-dividend rule rests on the writer rewriting changed labels, is checked at the look (`BASIS_RESTATED_LATE`), and has two sensitivities. From metadata only: one-pull pairs on 38 of 239 sessions of 2026. Under the new rule t was available on 155 of 239, and on 53 of 53 since October |
| 3. C1a dropped `UNAVAILABLE` rows | An `UNAVAILABLE` row scores 0 in both arms (d = 0) and stays in the denominator. `CONTROL_UNPARSEABLE` is limited to `PRESENT` rows. Both it and `UNAVAILABLE` count toward rule 1's 10 % |
| 4. The calendar pin ends 2027-12-31 | §3 names `m2-xnys-2028-01-01-2030-12-31.json`, its builder, exporter and check, added before W₀. It also states the market-state record's own 2027 limit and what happens until it is extended |
| 5. Bar version; beta history | §3 sets the first stored version, through `reader.read_bars`, as D0 §10.9 rule 8 does, and every S3 fixture has a revised-bar case. DUR's beta comes from `d1_price_bars` first-stored versions from W₀ onward (custody condition 3), with at least 120 sessions; before that a fire is `BETA_UNAVAILABLE` |
| Custody ruling ([7820736898](https://github.com/3pacs/GRID/pull/1773#issuecomment-7820736898)) | §3 states the five conditions and binds DUR, LIQ and PUB's C1b to them: the 12 funds by ticker; `reader.py` unedited in a `READ ONLY` transaction, never as `grid_d1_writer`; window bars only, never before 2026-01-01; no D1 producer change; capture gaps as `UNAVAILABLE_PRICE` toward each 10 % HOLD. Each S3 row runs the custody fixtures. |
| 6. LIQ's crossing session | L1_j and L2_k are defined per link day: NYSE sessions that are not Federal Reserve holidays. j* and k* are the first crossings, and CONFIRMED needs k* ≥ j* |
| 7. C2's bound; re-grade days | C2 uses a Wilson score bound on an effective n, with a design effect estimated at the look, at level 1 − 0.025/9. Floors are now 500 claims and 60 days, with a pooled C2-ALL cell. At n 500 and DE 2 the bound is about 4.7 %; at 250 it is about 7.55 % (revision 3 corrects 7.4 %). The R row now says day D is graded on D+1 .. D+10 |

## 8. Revision 3 change map (answers REQUEST_CHANGES at `4f3c57b3`)

| Note | Change |
|---|---|
| A. DUR's TLT input (blocking) | M2-DUR-1 is marked **PROPOSED on HOLD**, not registrable. §4.2 opens with a box naming the two writers, why neither works as written in 2027, and what a revision must do. The lever row no longer claims to be the market-state series. M2-PUB-1 and M2-LIQ-1 do not read TLT and are unaffected |
| B. Which row is "first stored" | §3: the bar used is `rows[0]` (lowest `row_id`) of a `VISIBLE` key, never `Read.one`, so a revised key keeps its first bar |
| C. Saturday holidays | LIQ's link days use the Federal Reserve's own observance: a Saturday holiday is not moved to the Friday. 2027-12-31 is a link day |
| D. Reading role | Custody condition 2: the role is neither `grid_d1_writer` nor a superuser |
| C2 figure | The Wilson bound at n 250, DE 2 is about 7.55 %, not 7.4 % |
