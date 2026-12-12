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

Measured on 2026-12-12 (read-only, counts only; `d1_forward_counts.result.json`). The existing SEC collector stored 1,735 D1-F1 accessions from 1,121 filers and 610 D1-F2 accessions from 438 filers, filed 2026-02-24 to 2026-12-11.
- **None of the 2,345 was stored on its filing date.**
- 1,517 were stored the next day, mostly by the 06:00 UTC run.
- 828 were stored 2 to 82 days later.

| Input (§5.1, §5.3) | Provided today by | Blocked by | Needed |
|---|---|---|---|
| **8-K acceptance A, Items, filer CIKs** | `earnings_events` collector: one run a day at 06:00 UTC, 14-day lookback, only its own issuer set. It stores the filing date and Items, not the acceptance instant. The G2 backfill (`sec.edgar.8k_acceptance`) ends 2025-12-31 and was retrieved in December 2026, so it is history, not forward. | **No timely collector.** A 06:00 UTC run is after D for every pre-open or intraday filing. **G13** (clock 4). | An EDGAR collector covering every 8-K filer. It polls through the trading day and stores each acceptance with its instant, Items and filer CIKs, plus a receipt, before D. Free, under SEC fair access. |
| **CIK → one security valid at A** | `security_master` (live table) and the G3 builder `analysis/d1_universe.py`, run once on a 2026-12-11 export. No forward run. | No forward run. **G13**. | A run at each D that snapshots the `security_master` rows it reads, with a receipt by D. Read at D, the link uses facts known by the decision cutoff (§2.3). How revision 9 rule 5's checks read forward (for example, a contested row open at D) is for revision 10 to state. |
| **Venue** (revision 9: listed on a US national exchange) | The G15 venue rule's EDGAR evidence (#1672), fetched once for history. | Revision 9 is unsigned. No forward fetch. | The forms the venue rule reads (8-A12B, Form 25, 8-K and 10-K covers), stored by D. The collector above can carry them. |
| **P₋₁ and C₀** | The `Tiingo_Prices` job, weekdays 23:30 UTC (19:30 EDT, 18:30 EST), into `raw_series` with `pull_timestamp`. It pulls GRID's own ticker lists (the oracle close universe, the freshness universe of up to 2,000 names, gem alerts), not the D1 universe. In summer it starts 30 minutes before D. The historical store (`tiingo.eod_incl_delisted`) is one vintage, 2026-11-19. | Wrong universe and a thin margin. **G13** (clock 4). | A capture of every universe candidate's day-0 close between the close and D, keyed by Tiingo permanent id, with a retrieval receipt and a durable-visibility receipt by D. A late close is `EXCLUDED_LATE_INPUT`. |
| **60-session liquidity and volatility windows** | The same price sources as above. | As above. | The same capture. Every bar in an event's window should be retrieved in the forward period, so the burn-in (section 5) runs at least 61 sessions before the window opens. |
| **Sector as of A** (for the sector-ETF excess return) | `analysis/sector_map`: 20 sectors and 3,533 curated actors, current and not dated, and not the D1 universe. | **No source** gives the universe's sectors as of A. This is a new gap, not yet numbered. | A named source snapshotted with a receipt by D (for example the sector field of Tiingo's company list) and a ruling. |
| **Ranking breakpoints b₁..b₄ and the §5.3 power gate** | `analysis/d1_ranking.py` fixes the estimator and the rules, in source and tests. No breakpoint has been computed. | §5.1 computes them on the development window (2012–2018), and the power gate needs development outcomes. Neither has been read. | A ruling (section 6, item 7). |
| **Selection under the clocks** | `analysis/d1_selection.py`: pure. It applies day 0, P₋₁, O and D; marks late, unknown and revised inputs; one event per accession. | Not wired to live inputs. | Wiring only; the rules exist. |
| **Outcomes:** entry open on day +1; +5 and +20 session closes; sector ETF and SPY over the same span | Outcome clocks (§2.2): read only after the horizon matures. | No forward outcome price contract is named (G15 was to name the return basis for history). | Revision 10 names the outcome contract: source, basis (adjusted open and close by permanent id), retrieval after maturity, receipts. |
| **Decision log and scoring** | E2 (`evals/e2`) scores forward logs through pinned adapters. The `e2-stream-v1` log format exists. | No D1 adapter. No E2 rule for "top quintile minus declare-all, block bootstrap by event week and issuer". | A D1 adapter and a versioned E2 rule. Costs stay the contract's 10 bp per side: §5.3 governs, not E2's `us_equity_large_cap` class. |
| **Admission and the one look** | G14's verifier and the look gate are built. | The frozen admission spec gives D1-F1 and D1-F2 `scope: holdout` and `judged_historical_d1: true`, and the gate opens only the window the spec names. | A reviewed change to the frozen spec, giving D1 a forward scope (new `FROZEN_SPEC_SHA256`). Then the reviewer signs the admission manifest and one look per cell is registered. |

### The other gaps, for the forward window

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
| **G13** | **Blocking.** Every forward input GRID stores needs a durable-visibility receipt by D. The source design is merged. Item 1, the receipt migration, needs its own approval, because merging it applies griddb DDL. |
| **G14** | **Needs a forward scope** (above). |
| G15 | Not needed forward: C₀ is observed live. It stays open for history, which is parked. |

## 4. How long to the §5.3 floor

The floor, per family × horizon cell, is at least 200 events in the top quintile and at least 60 distinct event weeks. A family's two cells hold the same events, so one estimate covers both. The +20 cell then needs 20 more sessions for its last outcomes to mature.

`d1_forward_floor.py` makes the estimate from counts only. It uses the 34 complete weeks from 2026-04-13 to 2026-11-30 of the collector's 2026 counts, which keeps their seasonality. It scales them in two ways:
- **collector:** as stored;
- **full:** scaled up to the full-universe read rate, which is the holdout `READ` counts published in #1677 divided by seven years. D1-F1: 4,653 events a year; D1-F2: 1,716 events a year.

q is the top-quintile share of read events: 0.2 if the development breakpoints split forward events as they split development, 0.1 as a pessimistic case.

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
- **The event-weeks floor binds, not the event count.** No week in the 34 had zero events in either family. Still, 60 distinct weeks need more than 60 calendar weeks.
- **With every filer covered, both families reach the floor about 62 to 70 weeks after the window opens.** The +20 cell's outcomes mature about 4 weeks later, so the look comes about 15 to 17 months after opening.
- **Covering only the current collector's issuers costs F2 the most.** With a pessimistic quintile share it needs over two years to reach 200 top-quintile events. That is a second reason to cover every filer.
- **Before the window opens**, the build and a burn-in of at least 61 sessions (about 13 weeks) come first (section 5).

The limits of this estimate:
- 34 weeks is under one year, and the January earnings season is not in it.
- The collector's counts are before any liquidity, identity or venue filter, so its own read count would be lower.
- The full-scale rate comes from history under its refusals. Forward reads may be higher, because identity look-ahead does not arise, or lower.
- None of it holds if forward exclusions exceed 10 %: the family is then HOLD however long the window runs.

## 5. Order of work after the approvals

Each step is its own reviewed PR. Nothing in this list is started by this plan.

1. **G13 item 1:** the receipt migration, then the writer-step receipts the G13 design names.
2. **Forward EDGAR 8-K collector** (every filer, same-day, acceptance instant, Items, CIKs, venue forms), writing receipts.
3. **Forward price capture** between the close and D for every universe candidate, writing receipts.
4. **Forward universe and identity run at D**: the G3 builder's rules, a `security_master` snapshot, the venue rule, and sector as of A.
5. **Wiring:** `d1_selection` and `d1_ranking` on the live inputs, writing an `e2-stream-v1` decision log at D. No order is placed.
6. **Burn-in** of at least 61 sessions under the forward clock rule. It publishes counts only: events, late inputs and every other exclusion, per family. It reads no outcome, and none of its events is in the window. If exclusions are over 10 %, fix the cause before the window opens.
7. **Breakpoints and power gate**, per the ruling on item 7 below, frozen before the window opens.
8. **Revision 10, signed:** the forward window's start date (after the burn-in), the §5.3 floor applied to the forward window, the outcome contract, the E2 rule and the frozen spec's forward scope.
9. **Admission:** the reviewer signs the admission manifest (§8). The owner registers one look per cell, dated after the floor is projected to be met.

## 6. Approvals Anik must give, in order

1. Sign contract revision 9 (statement `draft_sha256 ef5e2b81…`, handoff comment 7651609970). Its venue rule and refusal rules govern the forward universe too.
2. Approve G13 item 1, the receipt migration (griddb DDL), so forward inputs can carry durable-visibility receipts.
3. Approve a new timer for a free EDGAR 8-K collector covering every filer, polling through the trading day so each acceptance is stored with receipts before 20:00 ET.
4. Approve a new timer for a daily price capture between the close and 20:00 ET for every universe candidate (Tiingo, existing key and plan), with receipts.
5. Approve a new timer for a daily universe-and-identity run at D that snapshots the `security_master` rows it reads.
6. Rule on the sector source as of A: snapshot the sector field of Tiingo's company list daily (recommended), or extend the sector map.
7. Rule on breakpoints and the power gate: read development-window prices and outcomes, 2012–2018, diagnostic only, holdout untouched (recommended); or use burn-in strengths and §5.3's placeholder variances.
8. Approve a burn-in of at least 61 sessions under the forward clock rule, publishing counts only, before the window opens.
9. Sign contract revision 10: the forward window's start, the floor on the forward window, the outcome contract, the E2 rule and the forward admission scope.

Not Anik's: the independent reviewer signs the admission manifest, and the owner registers the looks.

## 7. What this plan does not do

It builds no collector, timer, schema or identity rebuild. It reads no D1 holdout price or outcome, and no outcome at all. It registers no look and admits nothing. The only data read for it is the count of 2026 8-K rows GRID already holds, in one read-only session.
