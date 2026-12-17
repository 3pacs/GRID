# M2 first evaluation studies: three S1 candidates, v0 (PROPOSED, none registered)

Issues: [#960](https://github.com/3pacs/GRID/issues/960) (M2), [#1129](https://github.com/3pacs/GRID/issues/1129) (D0).
Protocol: [`m2-outcome-lineage-protocol-v0.md`](m2-outcome-lineage-protocol-v0.md), adopted v0 rev 7 (cited as M2 §n).
Machine-readable companion: [`m2-first-s1-candidates-v0.json`](m2-first-s1-candidates-v0.json). It carries the same
records field by field; where the two differ, the JSON is the record and this text is wrong.

**Status: PROPOSED.** Drafted 2026-12-17 by the research owner (Claude). Nothing here is registered. Registering a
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
| No D1 or D2 estimand. M2-DUR-1 and M2-LIQ-1 read SPY and sector-fund bars only, never a D1 event security. Their estimands are neither a stock net of its sector fund (D1) nor SPY options (D2). | D0 §5, §6, §10.9 |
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

- **Calendar.** NYSE sessions are counted on the pinned XNYS manifests (`factory_session_calendar.PINS`), as the
  market-state record does.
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
| Read instant R | **2027-07-15T12:00:00Z**. This is at least 14 days after the last cohort day: the longest horizon is D+9, and the grader re-grades D..D+10 at 11:35Z |
| Read and witness (S2, M2 §2.2) | One `REPEATABLE READ READ ONLY` transaction on the primary (not a replica), with its snapshot acquired at or after R, in two steps. **(1) Identities.** Every `publication_review_runs` row for the cohort days (`id`, `review_sha256`, `graded_at`, `publication_day`, `supersedes_run_id`); these are the positive witnesses. Then the claim identities of the selected runs (`publication_id`, `claim_sha256`, channel, claim type, instrument, `stated_at`, `horizon_end`). These are written and hashed as the frozen run and claim set. **(2) Outcomes.** Verdict, evidence and root cause for exactly that frozen set, from the same snapshot |
| Run per day (M2 §2.4.3) | The head of the day's supersession chain among the runs returned. Two heads make the day `DAY_FORKED`, which is counted. Nothing seen after R is added (no substitution) |
| Day eligibility (M2 §2.4.4) | The producer `receipt.json` exists, and a grader receipt (`WRITTEN` or `UNCHANGED`) carries an `ingest_confirmation` whose `run_id` and `review_sha256` equal the selected head run's. Receipt files are read at R with their sha256 recorded. Anything else is `DAY_INELIGIBLE`, counted. Late captures are reported apart, never pooled |
| Outcome definition | M2 §2.2 states derived at R. The matured denominator is `CONFIRMED`, `REFUTED`, `PARTIAL` and `UNAVAILABLE`. `PENDING`, `NOT_ASSESSED`, `UNMEASURABLE`, `UNKNOWN`, `NOT_VISIBLE` and `VISIBILITY_UNKNOWN` each get their own count beside every rate |
| Cells | **C1** direction × SPY × thesis horizon (the first session on or after the stated New York date + 3 days; `thesis_snapshots`). It is confirmatory, and is read two ways: **C1a** accuracy lift and **C1b** follow-the-thesis net. **C2** `data_quality` figure × instrument × "at statement" (horizon_end = stated_at + 1 min). This is a quality cell, one per instrument: ^VIX, ^GSPC, ^VIX9D, ^VIX3M, ^IXIC, T10Y2Y, DGS2, and OTHER (every other figure instrument pooled); m = 8. **C3** LLM-extracted direction and level claims × instrument × horizon (`close` / `next_close` / `week`). These are descriptive: counts and rates, no verdict. Event and causal claims, and withheld narratives, are reported as `UNMEASURABLE` counts per channel |
| Rule and variants (C1a) | Row score s: confirmed 1, partially_confirmed 0.5, refuted 0, `UNAVAILABLE` 0. **Control K1** (always bullish) is scored the same way, on the move the grader recorded for that row: the `grader` evidence item. A row whose move cannot be parsed is `CONTROL_UNPARSEABLE`: it is counted and dropped from both arms. **Control K2** (persistence: the sign of SPY over the 3 sessions ending at the baseline session, ±0.5 % band) is reported and not judged. The day value d = mean of (s − s_K1) over the day's denominator rows. Sensitivity: partial scored 0 |
| Rule (C1b) | Each matured `bullish` or `bearish` thesis row is a position, side ±1, in SPY. **Entry:** the first SPY session close strictly after `stated_at`. **Exit:** the row's horizon-session close. An exit at or before the entry session is `NOT_TRADABLE`, counted. Neutral rows hold no position (`NEUTRAL_NO_TRADE`, counted). Net = side × total return − 6 bp. The day value is the mean over the day's positions |
| Controls | K1 and K2 above. The economic control is the same SPY holds taken long on every row, net, and is reported |
| Leakage (S3) | (a) **Look-ahead canary** on fixtures: K2 fed a close dated after `stated_at` must raise (`assert_no_lookahead`), and a C1b entry at a close at or before `stated_at` must raise. (b) **Late / revised / missing / duplicate fixture.** A run committed after R never enters the frozen set. A head run graded before a row's horizon makes that row `NOT_ASSESSED`. A duplicate `claim_sha256` in one publication counts once (`DUPLICATE_CLAIM`). A missing endpoint graded after the horizon is `UNAVAILABLE`, in the denominator. (c) **Disclosed limits.** Close evidence is dated by observation date (L7). The grader's baseline is the last close **before** publication, so C1a credits any intraday move before `stated_at`. C1b exists to remove that, and the gap between the two is reported as "pre-publication drift" |
| Costs (S4) | C1b: 6 bp a position, with sensitivity 12 bp. C1a and C2 are accuracy measures with no trade, labelled so; neither can make GO alone |
| Uncertainty (S5) | Blocks are the ISO week of the publication date; seeds 20270104 (C1a), 20270105 (C1b), 20270106 (C2). **BH family F_PUB = {C1a, C1b}**, q 0.05, one-sided > 0. C2 is outside the discovery family: each instrument cell uses its own one-sided bound at 1 − 0.025/8 on the refuted share, blocks = publication day |
| Regimes (S6) | From the decision record at each row's `stated_at`: VIX label {low, below} / normal / {above, high}, and the sign of `spy_vs_200d`. Each is reported per regime with n; there is no verdict per regime |
| Fixed look (S7) | One look at R, on the frozen set |
| Minimum sample and power | **C1a and C1b**: ≥ 100 eligible publication days with at least one matured denominator row (C1b: at least one tradable position), across ≥ 20 ISO weeks. The placeholders assume a day-level SD of d of 0.5, a 3-day overlap design effect of 1.5, and BH worst case α = 0.025. That gives a C1a MDE of about 0.17 score points (about 17 points of hit rate). For C1b, a 3-session SPY return SD of 1.6 % gives an MDE of about 0.55 % a position. **C2**: ≥ 250 matured figure claims and ≥ 40 publication days per instrument. At a true refuted share of 1 % and a design effect of 2, the upper bound is about 4.4 %, so a PASS is reachable. **C3**: floor 100 per cell, reported as `UNDERPOWERED` below it; at about 0.6 a day no C3 cell is expected to reach it |
| Effect and economic threshold | C1a: mean d > 0. C1b: mean net per day > 0, **and ≥ +15 bp** for GO. C2: refuted share ≤ 5 % (PASS when the upper bound is ≤ 5 %; FAIL when the lower bound is > 5 %; otherwise `HOLD_QUALITY`) |
| GO / HOLD / RETIRE (first match) | 1 **HOLD**: exclusions above 10 %. That is, `DAY_INELIGIBLE` + `DAY_FORKED` above 10 % of cohort days; `NOT_ASSESSED` above 10 % of C1's matured rows; `UNAVAILABLE_PRICE` above 10 % of C1b positions; or `UNKNOWN` above 1 % of C1 rows (a grader-owner defect). 2 **HOLD**: C1a or C1b `UNDERPOWERED`. 3 **RETIRE**: C1a and C1b both FAIL. This is a report recommending that the thesis direction never be cited as a forecast; it stays published as narrative. 4 **GO**: C1a and C1b both PASS and C1b ≥ +15 bp. This is a candidate report: the owner may register thesis direction as an E2 stream (L6, a new E2 version). 5 **HOLD**: the two disagree, or C1b is below +15 bp. C2 verdicts are reported alongside and never enter this list |
| Expected rows, runtime, output (§4) | About 700 run rows; frozen claim rows about 6 500 (declared cap 15 000); about 130 SPY bars; about 180 market-state records; about 360 receipt files. Runtime ≤ 10 min; output ≤ 30 MB with sha256 receipts. Over 2× any figure: `HOLD_BUDGET` |
| Co-firing (§3.1) | Not applicable: the claims are not trading signals. Near-duplicate thesis snapshots within one day are handled by the day unit |
| Chains (§3.2) | Not applicable |
| Known before any outcome (from code) | The figure grader's unscorable causes (`"<label>: GRID holds no … capture"`, `"… unreadable"`) start with none of M2 §2.2's recognised prefixes, so they derive `UNKNOWN_CAUSE`. C2 shows them on their own line. The C2 cell is `HOLD_QUALITY` if they exceed 10 % of it. This is gap L4, for the grader owner, and needs no change to this study |

### 4.2 M2-DUR-1: rate-shock duration playbook with a selector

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
| Lever x_t | TLT total return on t = `adj_close`(t) / `adj_close`(t−1) − 1, both labels from **one** GRID pull of `YF:TLT:adj_close`: the latest `SUCCESS` pull at or before the decision instant, pulled after t's close, that carries both labels. A same-vintage ratio keeps dividends right. No such pull makes it `EXCLUDED_INPUT`. **z_t** is the trailing-robust/1 daily-fast robust z of x_t, against the same-rule returns of the 252 sessions strictly before t (minimum 120), as known at the decision instant (`intelligence/regime/baseline.py`) |
| Fire | \|z_t\| ≥ 1.0 |
| Playbook (rule, variants, instruments) | **P1** DUR = ½ XLU + ½ XLRE, less SPY, side = sign(x_t). **P2** XLF less SPY, side = −sign(x_t). **P3** XLK less SPY, side = sign(x_t). Each is held from the open of t+1 to the close of t+5, equal notional, total returns from `d1_price_bars`. A beta-hedged P1 (trailing 252-session beta known at the decision instant) is a reported sensitivity |
| Selector | Regime from the decision record at the decision instant: **POS** if `stock_bond_corr` > 0 (60-session SPY–TLT return correlation), **NEG** if ≤ 0, otherwise `REGIME_UNKNOWN` |
| Controls | The same holds unconditionally on every session (not only fires), which is reported. A shuffled-side control (fire sessions with sides drawn by seed 20270107) is reported |
| Outcome | Net signed relative total return per fire, in bp |
| Split (S2) | The forward window is the holdout. There is no fitting: no parameter is estimated from outcomes. The 252-session lever baseline is input history only |
| Leakage (S3) | (a) **Canary on fixtures.** A TLT label dated t+1 offered at the decision instant must raise; a pull stamped after the decision instant must be invisible; and a market-state row with `computed_at` after the decision instant must be refused by `read_decision_record`. (b) **Late / revised / missing / duplicate fixture.** A late TLT pull gives `EXCLUDED_INPUT`. A revised `adj_close` vintage after the decision instant is ignored. A missing fund bar is `UNAVAILABLE_PRICE`. Two pulls with the same labels use the latest at or before the instant. (c) Clocks: TLT label t (1), its pull (3, standing in for availability forward, D0 §2.3), the decision instant (6) |
| Costs (S4) | Two legs, at 6 bp each, for **12 bp a fire**; the ½/½ basket counts as one leg. Sensitivity 24 bp |
| Co-firing (§3.1) | P1, P2 and P3 fire on the same sessions by construction. `factory_stats.cofiring` (Jaccard, declared threshold 0.5) puts them in one cluster, which is **one trial** and one forward slot. The representative is chosen with no outcome: the most fires in the window, ties by ledger order, so **P1**. P2 and P3 earn credit only for incremental evidence (§3.1.5): the intercept of their net on P1's net across fires. That is the secondary family F_DUR_INC = {P2-inc, P3-inc}, BH q 0.05, reported, and it cannot make GO |
| Confirmatory family (S5) | **F_DUR = {T1, T2}**, BH q 0.05, one-sided. **T1**: P1 mean net per fire > 0. **T2**: the selector, P1 mean net in POS minus P1 mean net in NEG > 0. Blocks are the ISO week of entry; seeds 20270108 (T1), 20270109 (T2), 20270110 (incremental) |
| Regimes (S6) | The selector's POS and NEG, and the VIX label at the decision instant, {low, below} / normal / {above, high}, are reported per regime |
| Fixed look (S7) | Count trigger: the first Monday 12:00Z at least 10 calendar days after the exit session of the fire that meets every floor. Counting fires and regimes reads levers only, never outcomes. **Cap:** fires with t ≤ 2028-12-21 (exits by 2028-12-29); R = **2029-01-08T12:00Z** |
| Minimum sample and power | T1: ≥ 120 fires across ≥ 40 ISO weeks. T2: ≥ 40 fires in POS and ≥ 40 in NEG. Placeholders: a DUR − SPY 5-session SD of 2.0 % and an overlap design effect of 1.5 give an **MDE of about 0.63 %** a fire for T1, and about 1.5 % for T2. Expect about 75 fires a year, so the floors are likely met in 18–24 months |
| Effect and economic threshold | T1 mean net > 0 and **≥ +20 bp a fire**. For GO-SELECTED, the POS-regime mean net must also be ≥ +20 bp |
| GO / HOLD / RETIRE (first match) | 1 **HOLD**: `EXCLUDED_INPUT` + `UNAVAILABLE_PRICE` above 10 % of fire sessions, or `REGIME_UNKNOWN` above 10 % of fires (T2). 2 **HOLD**: T1 or T2 `UNDERPOWERED`. 3 **RETIRE**: T1 and T2 both FAIL. 4 **GO-SELECTED**: T1 and T2 PASS, and the POS mean net is ≥ +20 bp. The playbook entry is "P1 in POS only", a candidate report. 5 **GO-PLAY**: T1 PASS, ≥ +20 bp, and T2 FAIL. The entry is P1 unconditional, with the selector not shown. 6 **HOLD-REGIME**: T1 FAIL and T2 PASS. A regime-only play is a new registration on new data, never a re-cut of this window. 7 **HOLD**: below the economic threshold |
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
| Links (observable, clock, lag window, coverage) | **L1 funding**: Δf = mean(SOFR − IORB) over s_w .. s_w+4, minus the mean over the 5 sessions before s_w, in bp; FRED daily; window sessions 0–4. **L2 credit**: Δc = `BAMLH0A0HYM2` at s_w+4 minus at s_w−1, in bp; FRED daily; window sessions 0–4. **Terminal T**: SPY total return from the open of s_w to the close of s_w+4, less SOFR × 5/360, from `d1_price_bars`. Coverage counts only if each series has a `SUCCESS` observation for every session of the window, pulled by R, shown by a receipt |
| Predicted signs | A drain (z < 0) raises Δf, widens Δc and lowers T; an add does the reverse |
| Chain events | **A-weeks** have \|z_w\| ≥ 1. **CONFIRMED** means L1 moves ≥ 1 bp in the predicted direction at session j, then L2 moves ≥ 5 bp at session k ≥ j, then T has the predicted sign at s_w+4. **BROKEN_LINK** applies only on a matured window with receipted coverage. Otherwise the chain is **LINK_PENDING** or **LINK_UNOBSERVABLE**, counted and never negative. **Counter-cases** (§3.2.4): non-A weeks with \|T\| ≥ 1 % (terminal without the chain); A-weeks with a confirmed chain and T of the wrong sign. A terminal alone never confirms the chain |
| Effects | β₁, β₂ and β₃ are the OLS slopes of Δf, Δc and T on z_w (per 1 z), reported with intervals. **Economic E**: on A-weeks, SPY side = sign(z_w), net = side × (T) − 6 bp |
| Controls | All weeks, unconditional, for T and E (always long), reported. The A-week rule on a lever shifted one week (a placebo) is reported |
| Split (S2) | The forward window is the holdout. There is no fitting. The 260-week baseline is input history only (reading it is allowed: inputs, not outcomes) |
| Leakage (S3) | (a) **Canary.** An H.4.1 value pulled after the decision instant must be invisible to `read_window_known_at`, and an entry at an open before the pull must raise. (b) **Fixture.** A late H.4.1 gives `EXCLUDED_INPUT`. A revised WALCL vintage after the instant is ignored. A missing SOFR session gives `LINK_UNOBSERVABLE`. A duplicate pull takes the latest at or before the instant. (c) Clocks: d_w (1); the H.4.1 release (2); the pull (3); the decision instant (6). Outcome series (SOFR, IORB, HY OAS) are outcome clocks, read at R (D0 §2.2) |
| Costs (S4) | 6 bp per A-week position; sensitivity 12 bp. β₁, β₂ and β₃ are effect sizes labelled gross, and cannot pass alone |
| Uncertainty (S5) | Blocks are 4 consecutive weeks, because ΔNL₄w overlaps 4 weeks; seed 20270111. **BH family F_LIQ = {β₁, β₂, β₃, E}**, q 0.05, one-sided in the predicted signs |
| Regimes (S6) | VIX label at the decision instant, and the sign of `yield_curve` (inverted or not), are reported per regime |
| Fixed look (S7) | Count trigger: the first Monday 12:00Z at least 10 calendar days after the exit session of the week that meets every floor. Counts read levers and calendars only. **Cap:** weeks with d_w ≤ 2029-12-26 (156 weeks); R = **2030-01-14T12:00Z** |
| Minimum sample and power | β cells: ≥ 104 matured weeks across ≥ 26 four-week blocks. E: ≥ 30 A-weeks across ≥ 15 blocks. Placeholders: a weekly SPY excess SD of 2.3 %, a design effect of 1.3, and BH worst case α = 0.0125. These give an **MDE for β₃ of about 0.8 % a week per 1 z**, which is large; β₁ at a weekly Δf SD of 1.5 bp gives about 0.5 bp per z; E at 30 events about 1.4 %. **The terminal and E cells are likely to end UNDERPOWERED or FAIL**, and this is said now. The funding link is the part most likely to be measured |
| Effect and economic threshold | E mean net ≥ **+25 bp per A-week** for GO |
| GO / HOLD / RETIRE (first match) | 1 **HOLD**: `EXCLUDED_INPUT`, unavailable bars, or baseline unavailable, above 10 % of weeks. 2 **HOLD**: β₃ or E `UNDERPOWERED`. 3 **RETIRE**: β₃ and E both FAIL. Net liquidity is retired as a trading lever; it stays a descriptive state variable. 4 **GO**: β₃ and E PASS, E ≥ +25 bp, and the chain is CONFIRMED in ≥ 50 % of A-weeks whose links are all observable. Without the chain it is **HOLD (mechanism not shown)**, §3.2.5. 5 **HOLD**: the cells disagree |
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

If a second registration is wanted, **M2-DUR-1** is next. It is the owner's preferred shape (lever, playbook,
selector), has the larger expected sample, and exercises §3.1. **M2-LIQ-1** is best kept as a slow mechanism study.
Its chain counts and funding link will say something; its trade likely will not.

## 6. What this document does not do

It registers nothing, opens no window, writes no code, and reads no outcome. It adds no DDL, timer, job, provider or
spend. It changes no file pinned by D0, D1 or M2, and amends nothing D0 fixes.
