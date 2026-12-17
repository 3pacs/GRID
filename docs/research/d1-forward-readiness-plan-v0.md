# D1 on the forward window: readiness plan v0 (historical D1 parked)

| | |
|---|---|
| Issue | #1129 (D0 research contract), track D1 |
| Status | **Plan only.** Nothing is built, collected, registered or admitted by this file. |
| Ruling | Operator, 2026-12-12: "Park it, go forward" (#1129 comment 7655274407) |
| Receipts | `docs/research/d0-receipts/d1_forward_counts.result.json` (2026 event counts, read-only) and `d1_forward_floor.result.json` (time-to-floor estimate) |

## 1. Where D1 stands

**Historical D1 is parked as HOLD.** The verdict follows §5.4 rule 1, because exclusions exceed 10 % of eligible events in every cell. The rates come from the second G3 refusal run (#1677, `g3_refusals_run2.result.json`):

| Family | development | holdout |
|---|---:|---:|
| D1-F1 | 70.0 % | 46.2 % |
| D1-F2 | 85.6 % | 73.6 % |

The park changes nothing else:
- no paid price source is bought, and the 10 % threshold stays as it is;
- the holdout stays unopened, and no 2019–2025 D1 price or outcome is read;
- the point-in-time identity rebuild stays unbuilt;
- calendar time does not convert this HOLD.

The manifest records the park on both D1 rows, in `status` and in a `historical_verdict` field that names the receipt and its sha256.

**D1 continues on the §5.2 forward window only**, through the E2/S10 forward chain. No forward event has been collected under the forward clock rule yet, so nothing on the forward window has been read or judged.

## 2. The forward clock rule, and why it decides the design

For every forward event, §5.1 and §2.1 require each input to be observed by O (the day-0 close) and available by D (20:00 ET on day 0's date). "Available by D" means clocks 2, 3 and 4 at or before D. For C₀, the forward period asks for both its retrieval time and its durable-visibility receipt at or before D.

- An input that misses D is `EXCLUDED_LATE_INPUT`. It is counted, never deferred and never backdated.
- §5.3 then turns exclusions into a verdict: over 10 % of eligible events in a cell is HOLD with the cause.

So a collector that is late for a third of events does not just slow D1 down. It holds the family at HOLD however long the window runs. The design question is not "can GRID get these inputs?" but "can GRID store each one, with receipts, before 20:00 ET on day 0, for at least 90 % of events?".

Day 0 decides how much time there is:
- an acceptance more than 5 minutes before the close (pre-open or intraday) has day 0 on the same day, so D is that evening;
- only an acceptance after that has day 0 on the next session, so D is the next evening.

## 3. Inputs: what provides each one today, and what blocks it

Measured on 2026-12-12 (read-only, counts only, filing dates from 2026-01-01; `d1_forward_counts.result.json`). The existing SEC collector stored 1,735 D1-F1 accessions from 1,121 filers and 610 D1-F2 accessions from 438 filers, filed 2026-02-24 to 2026-12-11.
- **None of the 2,345 was stored on its filing date.**
- 1,517 were stored the next day, and 828 were stored 2 to 82 days later.
- By UTC hour, 1,856 were stored at 06:00, 459 at 21:00 or 23:00, and 30 at other hours.

| Input (§5.1, §5.3) | Provided today by | Blocked by | Needed |
|---|---|---|---|
| **8-K acceptance A, Items, filer CIKs** | `earnings_events` collector: mostly its 06:00 UTC daily run, 14-day lookback, only its own issuer set. It stores the filing date and Items, not the acceptance instant. The G2 backfill (`sec.edgar.8k_acceptance`) ends 2025-12-31 and was retrieved in December 2026, so it is history, not forward. | **No timely collector.** A 06:00 UTC run is after D for every pre-open or intraday filing, and no row was stored on its filing date. No durable-visibility receipt (section 3.1). | An EDGAR collector covering every 8-K filer. It polls through the trading day and stores each acceptance with its instant, Items and filer CIKs, plus receipts, before D. Free, under SEC fair access. |
| **CIK → one security valid at A** | `security_master` (live table) and the G3 builder `analysis/d1_universe.py`, run once on a 2026-12-11 export. No forward run. | No forward run. No receipt (section 3.1). | A run at each D that snapshots the `security_master` rows it reads, with receipts by D. Read at D, the link uses facts known by the decision cutoff (§2.3). |
| **Venue** (revision 9: listed on a US national exchange) | The G15 venue rule's EDGAR evidence (#1672), fetched once for history. | Revision 9 (signed and applied 2026-12-12): its rule 3 limits the venue rule (rule 2) to prices read under G15, so it does not yet reach the forward window. No forward fetch. | Revision 10 states how rules 2, 4 and 5 apply forward. The forms the venue rule reads (8-A12B, Form 25, 8-K and 10-K covers) are stored by D; the collector above can carry them. |
| **P₋₁ and C₀** | The `Tiingo_Prices` job, weekdays 23:30 UTC (19:30 EDT, 18:30 EST), into `raw_series` with `pull_timestamp` (2026-12-15: moved to 20:05 New York, after D, to leave the forward capture's window; `ingestion/scheduler.py` `TIINGO_PRICES_SLOT`). It pulls GRID's own ticker lists (the oracle close universe, the freshness universe of up to 2,000 names, gem alerts), not the D1 universe. `tiingo_pull` treats a session's bar as published from 18:00 ET, so the usable window is about 18:00–20:00 ET; in summer the job starts 30 minutes before D. The historical store (`tiingo.eod_incl_delisted`) is one vintage, 2026-11-19. | Wrong universe and a thin margin. No receipt (section 3.1). | A capture of every universe candidate's day-0 close between 18:00 ET and D, keyed by Tiingo permanent id, with a retrieval receipt and a durable-visibility receipt by D. A late close is `EXCLUDED_LATE_INPUT`. |
| **60-session liquidity and volatility windows** | The same price sources as above. | As above. | The same capture. Every bar in an event's window should be retrieved in the forward period, so the burn-in (section 5) runs at least 61 sessions before the window opens. |
| **Sector as of A** (for the sector-ETF excess return) | §5.1 names `analysis/sector_map`: 20 sectors and 3,533 curated actors, current and not dated, and not the D1 universe. | **No source** gives the universe's sectors as of A. This is a new gap, not yet numbered. | Revision 10 (draft, #1689) numbers it G17 and, under the operator's re-ruling "Yes, use SIC codes", takes the sector from the 8-K header's SIC code, stored with the filing and proven by D, through a fixed SIC-to-ETF table (§10.9 rule 4). |
| **Ranking breakpoints b₁..b₄, the tier and the §5.3 power gate** | `analysis/d1_ranking.py` fixes the estimator and the rules, in source and tests. It leaves the data-quality tier to the caller, because the contract does not define tiers. No breakpoint has been computed. | §5.1 computes the breakpoints on the development window (2012–2018), and §5.3's power gate needs development outcomes. Neither has been read. Development D1 also refuses 70.0 % (F1) and 85.6 % (F2) of eligible events, so development breakpoints would come from a selected subsample, and they would bind every forward ranking. | Revision 10 defines the tiers and says where the breakpoints and the power gate come from (section 6, item 8). |
| **Selection under the clocks** | `analysis/d1_selection.py`: pure. It applies day 0, P₋₁, O and D; marks late, unknown and revised inputs; one event per accession. | Not wired to live inputs. | Wiring only; the rules exist. |
| **Outcomes:** entry open on day +1; +5 and +20 session closes; sector ETF and SPY over the same span | Outcome clocks (§2.2): read only after the horizon matures. | No forward outcome price contract is named (G15 was to name the return basis for history). | Revision 10 (draft, #1689) names the outcome contract: raw Tiingo bars by permanent id read as total returns (adjusted prices never read), retrieval after maturity, receipts (§10.9 rule 8). |
| **Decision log and scoring** | E2 (`evals/e2`) scores forward logs. The generic `e2-stream-v1` adapter (`evals/e2/adapters/e2_stream.py`) is the admission target for new forward streams. | No registered D1 stream. No E2 rule for "top quintile minus declare-all, block bootstrap by event week and issuer". | A registered D1 stream on the generic adapter and a versioned E2 rule. Costs stay the contract's 10 bp per side: §5.3 governs, not E2's `us_equity_large_cap` class. |
| **Admission and the one look** | G14's verifier and the look gate are built. | The frozen admission spec's D1-F1 and D1-F2 entries are historical throughout: `scope: holdout`, `judged_historical_d1: true`, the dev and holdout windows, `blocking_gaps` G15, G2 and G3, and the three historical inputs as `required_inputs`. Those inputs can never be admitted forward, and G15 would block every forward admission. The gate opens only the window the spec names. | A reviewed change to the frozen spec (new `FROZEN_SPEC_SHA256`): a forward entry with `scope: forward_from` and the forward start date, `judged_historical_d1: false`, the forward input ids as `required_inputs`, and the forward gaps (not G15) as `blocking_gaps`. Then the reviewer signs the admission manifest and one look per cell is registered. |

### 3.1 Durable visibility (clock 4) for forward inputs

The forward rule needs a durable-visibility receipt by D for every input GRID stores. No D1 input has one, and G13 does not provide one:
- G13's design (`d0-g13-visibility-receipts-v0.md`) covers `people_events` only: one receipt table, `people_event_visibility_receipts`, attached to the `people_events` writer. Its item 1, the receipt migration, would not give a D1 input a receipt.
- The G13 design and the manifest both sequence G13 after G15. Historical D1 is parked, so G15 is not closing soon. Forward D1 cannot wait for it.

So forward D1 needs its own receipts:
- a design for the D1 stores (8-K rows, price captures, the `security_master` snapshot, venue forms, sector snapshots), which can reuse G13's mechanism: a DB-stamped receipt written after commit, the strict replay rule, a writer-step link;
- the DDL for those receipt tables;
- the independent reviewer's qualification of each receipt producer;
- an operator ruling that this work may go ahead of G15.

### 3.2 The other gaps, for the forward window

| Gap | Forward D1 |
|---|---|
| G2 | Closed for history. Forward needs the new collector above. |
| G3 | Closed for history. Forward needs the run at each D above. |
| G4 | Not blocking: D1 trades equities, and §5.3 fixes its costs. |
| G5 | Closed; not D1. |
| G6, G7 | Not used: D1-F1 and D1-F2 read EDGAR Items, not `earnings_calendar` or `event_sequence`. |
| G8 | Not blocking: D1 horizons are daily. The S11 allocation (§7 rule 1) is checked at registration. |
| G9 | D2 only. |
| G10 | D1-F3 evidence only; not D1-F1 or D1-F2. |
| G12 | Closed; not D1. |
| **G13** | **Does not cover D1**, and is sequenced after G15 (section 3.1). Forward D1 needs its own receipts. |
| **G14** | **Needs a forward entry in the frozen spec** (above). |
| G15 | Not needed for forward prices, because C₀ is observed live. It is still a blocking gap of D1 in the frozen spec until the forward entry replaces it. It stays open for history, which is parked. |

## 4. How long to the §5.3 floor

The floor, per family × horizon cell, is at least 200 events in the top quintile and at least 60 distinct event weeks. A family's two cells hold the same events, so one estimate covers both. The +20 cell then needs 20 more sessions for its last outcomes to mature.

§5.3 does not define an "event week". The estimate reads it as a Monday-start calendar week, by filing date, with at least one top-quintile event. Revision 10 must fix the definition (for example by day 0 or by acceptance date).

`d1_forward_floor.py` makes the estimate from counts only. It uses the 34 complete weeks from 2026-04-13 to 2026-11-30 of the collector's 2026 counts, which keeps their seasonality. It scales them in two ways:
- **collector:** as stored;
- **full:** scaled up to the full-universe read rate, which is the holdout `READ` counts published in #1677 divided by seven years. D1-F1: 4,653 events a year; D1-F2: 1,716 events a year.

q is the top-quintile share of read events: 0.2 if the breakpoints split forward events as they split the events they were computed on, 0.1 as a pessimistic case.

| Family | scale | q | weeks to 200 top-quintile (mean / worst start) | weeks to 60 event weeks |
|---|---|---:|---:|---:|
| D1-F1 | full | 0.2 | 11 / 17 | **64** |
| D1-F1 | full | 0.1 | 22 / 30 | **70** |
| D1-F1 | collector | 0.2 | 20 / 26 | 68 |
| D1-F1 | collector | 0.1 | 40 / 46 | 78 |
| D1-F2 | full | 0.2 | 30 / 32 | **62** |
| D1-F2 | full | 0.1 | 61 / 64 | **66** |
| D1-F2 | collector | 0.2 | 58 / 61 | 65 |
| D1-F2 | collector | 0.1 | 115 / 119 | 77 |

What this says:
- **At full scale the event-weeks floor binds, not the event count.** No week in the 34 had zero events in either family. Still, 60 distinct weeks need more than 60 calendar weeks. The margin is thin for D1-F2 with q = 0.1 (64 against 66 weeks).
- **With every filer covered, both families reach the floor about 62 to 70 weeks after the window opens.** The +20 cell's outcomes mature about 4 weeks later, so the look comes about 15 to 17 months after opening.
- **Covering only the current collector's issuers costs F2 the most.** With a pessimistic quintile share, its event count binds instead: over two years to reach 200 top-quintile events. That is a second reason to cover every filer.
- **Before the window opens**, the build and a burn-in of at least 61 sessions (about 13 weeks) come first (section 5).

The limits of this estimate:
- 34 weeks is under one year, and the January earnings season is not in it.
- The collector's counts are before any liquidity, identity or venue filter, so its own read count would be lower.
- The full-scale rate comes from history under its refusals. Forward reads may be higher, because identity look-ahead does not arise, or lower.
- None of it holds if forward exclusions exceed 10 %: the family is then HOLD however long the window runs.

## 5. Order of work after the approvals

Each step is its own reviewed PR. Nothing in this list is started by this plan.

1. **D1 receipt design** (section 3.1), reviewed. Then its DDL.
2. **Forward stores and their DDL:** 8-K rows with acceptance instants, price captures, `security_master` snapshots, venue forms and sector snapshots.
3. **Forward EDGAR 8-K collector** (every filer, same day, acceptance instant, Items, CIKs, venue forms), writing receipts.
4. **Forward price capture** between 18:00 ET and D for every universe candidate, writing receipts.
5. **Forward universe and identity run at D**: the G3 builder's rules, a `security_master` snapshot, the venue rule, and sector as of A.
6. **Reviewer qualification** of each receipt producer.
7. **Wiring:** `d1_selection` and `d1_ranking` on the live inputs, writing an `e2-stream-v1` decision log at D. No order is placed.
8. **Burn-in** of at least 61 sessions under the forward clock rule. It publishes counts only: events, late inputs and every other exclusion, per family. Under option B of section 6, item 8, it also records strengths for the breakpoints. It reads no outcome, and none of its events is in the window. If exclusions are over 10 %, fix the cause before the window opens.
9. **Revision 10, signed.** It sets:
   - the forward window's start date, after the burn-in;
   - the §5.3 floor on the forward window, and what an event week is;
   - the tiers, the breakpoints and the power gate;
   - the sector source;
   - how revision 9's rules 2, 4 and 5 apply forward;
   - the outcome contract and the E2 rule;
   - the frozen spec's forward entry.
10. **Admission:** the reviewer signs the admission manifest (§8). The owner registers one look per cell, dated after the floor is projected to be met.

## 6. Approvals Anik must give, in order

1. Sign contract revision 9 (statement `draft_sha256 ef5e2b81…`, handoff comment 7651609970). Its venue and refusal rules are the base that revision 10 carries forward.
2. Rule that forward-D1 durable-visibility receipts may go ahead of G15: a D1 receipt design reusing G13's mechanism, not G13 item 1, which covers `people_events` only.
3. Approve the DDL for the forward D1 stores and their receipt tables. Each migration is applied by its own merge.
4. Approve a new timer for a free EDGAR 8-K collector covering every filer, polling through the trading day so each acceptance is stored with receipts before 20:00 ET.
5. Approve a new timer for a daily price capture between 18:00 and 20:00 ET for every universe candidate (Tiingo, existing key and plan), with receipts.
6. Approve a new timer for a daily universe-and-identity run at D that snapshots the `security_master` rows it reads.
7. Rule on the sector source for revision 10: snapshot the sector field of Tiingo's company list daily (recommended), or extend `sector_map` to the D1 universe.
8. Rule on the breakpoints and power gate for revision 10. Option B (recommended): breakpoints from burn-in strengths (no history read, no outcomes), and a power gate from §5.3's placeholder variances with a conservative design effect. Option A: development-window prices and outcomes, 2012–2018, holdout untouched, whose breakpoints would bind forward ranking from a subsample that refused 70–86 % of events.
9. Approve a burn-in of at least 61 sessions under the forward clock rule, publishing counts only, before the window opens.
10. Sign contract revision 10, which holds every forward change listed in section 5, step 9.

Not Anik's: the independent reviewer qualifies each receipt producer and signs the admission manifest, and the owner registers the looks.

## 7. What this plan does not do

It builds no collector, timer, schema or identity rebuild. It reads no D1 holdout price or outcome, and no outcome at all. It registers no look and admits nothing. The only data read for it is the count of 2026 8-K rows GRID already holds, in one read-only session.
