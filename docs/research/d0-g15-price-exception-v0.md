# G15: D1 price-only availability exception, v0 (DRAFT, not qualified)

| Field | Value |
|---|---|
| Gap | G15, contract `d0-contract-v0` revision 7, §5.1 and §9 (issue #1129) |
| Status | **DRAFT.** Proposed by the research owner. Not qualified, not CLOSED. Only the reviewer qualifies it (`qualified_by: reviewer`, `FROZEN_SPEC['g15_closure']` in `analysis/d0_admission.py`) |
| Research owner | Claude |
| Reviewer | the contract's named reviewer qualifies it. An independent fresh-Claude review (operator decision 2026-12-08) is a source review only; it does not by itself set `qualified_by: reviewer` while the pinned body names another reviewer |
| Closure evidence (draft) | `docs/research/d0-receipts/g15_closure.draft.json`, schema `d0-gap-closure/1`, `qualified: false` |
| Retained evidence | in `docs/research/d0-receipts/`: `g15_tiingo_same_evening.{sql,result.json}` with `g15_tiingo_same_evening_run.sh` and `g15_tiingo_same_evening_combine.py`; `g15_tiingo_before_close_symbols.{sql,result.json}`; `g15_tiingo_refetch.{py,result.json}`. Hashes in the draft closure, which also pins this document, so any edit here means re-hashing the draft |
| Does not change | the pinned contract body, `FROZEN_SPEC`, `VERIFIER_ACCEPTED`, `allowed_signers`, the manifest status. Nothing here admits an input or a hypothesis |

## 1. The gap

D1 decides at D = 20:00 ET on day 0 from two prices observed by O (the day-0 close): the reference
close P₋₁ and the day-0 close C₀ (§5.1). Ranking uses only the ratio C₀ / P₋₁ and the issuer's
60-session close-to-close volatility ending at P₋₁. For the development (2012–2018) and holdout
(2019–2025) windows, GRID did not retrieve these closes at the time, so nothing held shows that the
version read today existed by D. The contract therefore labels every historical run
`PROXY_EOD_BY_DEADLINE`, DIAGNOSTIC_ONLY, and keeps the D1 holdout unopened until G15 closes.

G15 asks for a **price-only** exception, tied to a named source, version and basis and to retained
evidence, that states which clocks it does not establish and which claims stay forbidden. It must not
backfill a clock and must not read an outcome.

## 2. The exception

### 2.1 Source

**Tiingo end-of-day prices**, the `/tiingo/daily/<ticker>/prices` endpoint, through GRID's existing
key (contract §5.1 universe: "Tiingo EOD including delisted names, existing key, no new vendor").

### 2.2 Version identity

Tiingo serves a current view: it keeps no vintages, and a later read can differ from an earlier one.
The version of a historical price read is therefore **one retrieval snapshot**, identified by

- its retrieval interval (UTC start and finish of the read),
- the sha256 of each ticker's canonical payload (date, `close`, `adjClose`, `divCash`,
  `splitFactor`, in date order) and the sha256 over that per-ticker map,
- the request window and the ticker list.

`g15_tiingo_refetch.py` writes exactly this identity (`tiingo_payload_sha256`,
`tiingo_payload_sha256_by_ticker`). A judged historical D1 look reads its inputs from **one** frozen
snapshot recorded this way before any outcome is read. A later re-read that differs is a new coverage
observation (§8), never an overwrite.

GRID's stored `raw_series` Tiingo rows are **not** the historical version. `ingestion/tiingo_pull.py`
writes a `(series_id, source_id, obs_date)` only when no SUCCESS row exists, yet the window still holds
re-pulled rows for 263,228 of 639,088 keys (§3.1). Either way a stored `adj_close` carries the adjustment
of the pull that wrote it, and dates written by different pulls mix adjustment bases
(`docs/reference/PRICE_PANEL_BASIS.md`, "First-pull semantics"). A ratio across two stored rows from
different pulls is not a within-series ratio.

### 2.3 Price basis

**Tiingo `adjClose` from one snapshot, used only as within-ticker ratios:** C₀ / P₋₁, and the
close-to-close returns in the 60-session volatility window ending at P₋₁. Never a price level, a level
threshold or a dollar amount. This is the basis §7.7 already fixes for repaired prices.

Why adjusted and not the as-traded `close`:

- On a split ex-date the as-traded ratio is the split (−50 % for 2-for-1), not a move. On a dividend
  ex-date it understates the move by the dividend. Both would rank an event by a corporate action.
- Tiingo adjusts multiplicatively: a corporate action with ex-date *e* multiplies every `adjClose`
  dated before *e* by one factor. A ratio of two closes both dated before *e* is therefore unchanged by
  that action. So the C₀ / P₋₁ ratio read today, after every later dividend and split has been applied,
  equals the adjusted ratio on the evening of day 0, which uses only actions with ex-date at or before
  day 0. Ex-dates are announced before they occur, so that adjustment is public by day 0.
- On a session with no action, the adjusted ratio equals the as-traded ratio of the official closes.

The receipts test both claims instead of assuming them (§3.2).

Liquidity (the universe's 60-session median dollar volume) uses volume and a price level. It is not a
price ratio and is **not** covered by this exception.

### 2.4 What the exception establishes

1. **The official close is a public print at O.** C₀ is the primary listing exchange's closing price,
   disseminated on the consolidated tape when it prints at the close. The value therefore existed in
   public at O, four hours before D. This is a statement about the market's print, not about GRID or
   about the vendor's file.
2. **The value read today equals the value available by D, except for measured revisions.** For a
   snapshot read today, C₀ / P₋₁ and the volatility returns equal the numbers an observer at D could have
   computed from the public prints, adjusted for the actions known by day 0, unless the vendor revised a
   close. The rate and size of such revisions are measured (§3) and published with every judged look.

Scope: exchange-listed US common stocks with an official closing auction, the D1 universe (§5.1). FX
pairs, futures and OTC securities are outside it; the measured revisions all fell there (§3).

Once qualified, this exception is the route §5.1 names for the price inputs: a historical D1 run may
use C₀, P₋₁ and the volatility window for direction, eligibility, strength and quintile as **price
values**, read under the exception in place of clocks 2–4, which stay unknown (§2.5). Every other input
of the hypothesis still needs its own clocks, and nothing else changes: §5.1's G2 / G3 gaps, the sample
floors, §8 admission and the outcome contract stand.

### 2.5 Clocks not established

For every historical (2012–2025) price read under this exception:

- **Clock 2 (first public availability) is not established per close.** §2.4 (1) argues the market
  print exists at O in general. It is not a receipt for a given close: a halted name, a missing closing
  auction, a late-reported or corrected trade, or a vendor's own publication time can all differ, and
  none of that is observed for history.
- **Clock 3 (retrieval) is not established.** GRID did not retrieve historical closes at the time; a
  read made today is not a retrieval by D.
- **Clock 4 (durable visibility) is not established.** No exact-version post-commit visibility receipt
  exists for these values (G13 is open), and a current-view vendor cannot provide one.

Clock 5 (calculation) is the run's own time and is recorded; clock 6 (the cutoff D) is unchanged.

### 2.6 Forbidden claims

Every result produced under this exception must not claim, and the review must refuse:

1. any **timeliness or latency** claim: that GRID, Tiingo or any vendor had a given historical close by
   D or by any time;
2. any historical **EXCLUDED_LATE_INPUT** rate or miss rate; it stays "unknown", as §5.1 requires;
3. that GRID **could have acted** on a historical event, or that an executable order existed at D + 15
   minutes;
4. anything **beyond price**: volume, liquidity, universe membership, sector, identity, acceptance time
   and every other input keep their own clocks and gaps;
5. any use of `adjClose` as a **price level** or level threshold;
6. that the 2026 revision measurement **proves** the absence of revisions in 2012–2025 (it is evidence of
   the vendor's behaviour, not a historical audit);
7. any **forward-period** substitution: in the forward period C₀'s retrieval time and durable-visibility
   receipt must still be at or before D (§5.1). This exception covers history only.

### 2.7 How a revision found later is handled

- The judged look uses its one frozen snapshot. A later read that differs is recorded as a new coverage
  observation with its own receipt (§8). It never overwrites the snapshot, never re-scores the look and
  never changes a decision already recorded (§2.2).
- Every look reports, with its result, the number of events whose direction, eligibility or quintile
  would differ under the later read.
- If a later read changes the direction, eligibility or quintile of more than **0.5 %** of the events
  in any judged cell, the exception **lapses for new looks**: it must be re-measured and re-qualified
  as a new version (v1) before another judged historical D1 look. The judged look already made keeps its
  verdict and carries the finding.
- A revision is never back-dated into the evidence of an earlier qualification.

### 2.8 Limits

- **The measurement is 2026 evidence.** It shows how Tiingo's EOD closes behaved between the same
  evening and today for 2026 sessions. It cannot show what Tiingo served for 2012–2025 at the time, and
  a vendor can restate history. Point 2 of §2.4 for history rests on the vendor's behaviour as measured,
  disclosed as an assumption.
- **Coverage is GRID's Tiingo universe**, not the D1 universe: the tickers GRID pulls daily. Delisted
  names, small issuers and the 2012–2025 cross-section are not in the 2026 sample.
- **The re-fetch is a fixed 1/8 sample** of GRID's Tiingo tickers (sha256 prefix), chosen before any
  value was read.
- **Same-evening** means GRID's first pull of the key was after 16:00 ET and at or before 20:00 ET. It
  says nothing about when Tiingo first published the value.
- **Same-evening coverage starts in April 2026.** GRID had no same-evening Tiingo pull in January–March;
  110 sessions are covered, with 329–2,032 tickers a month.
- **No split occurred in the re-fetch sample**, so the split half of the invariance argument is not
  measured.
- Stored as-traded `close` rows are compared with Tiingo's as-traded `close` today: that is a revision
  test of the official close. Stored `adj_close` levels are not compared, because later actions change
  them by design.

## 3. Retained evidence (measured 2026-12-08, read only)

Window: obs_date 2026-01-01 .. 2026-11-25 only. That is before the D1 forward period (signed
2026-11-26) and outside the development and holdout windows. Prices only, no outcomes, no D1 event.

### 3.1 GRID's store: same-evening value against the latest stored value

Receipt `g15_tiingo_same_evening.sql` (sha256 in the closure draft) and its result JSON.

Run 2026-12-08 22:04:49Z → 22:06:35Z in 11 monthly chunks (`g15_tiingo_same_evening_run.sh`), merged by
`g15_tiingo_same_evening_combine.py`; every chunk's raw output is kept in the result JSON. The whole window
in one statement hit the 900 s statement timeout twice (nothing returned); the chunked query text is the
one hashed. `same_evening` = the key's first Tiingo pull was after 16:00 ET and at or before 20:00 ET.

| As-traded `close`, obs_date 2026-01-01 .. 11-25 | keys |
|---|---|
| all Tiingo keys (series × obs_date) | 639,088 |
| first pull after D (not same-evening; excluded) | 559,826 |
| **same-evening** | **78,283** (110 sessions, April–November; none in January–March) |
| first pull before the close (excluded; all FX pairs, §3.3) | 433 |
| obs_date not a session (excluded) | 546 |
| non-SUCCESS rows in the window | 0 |

**Same-evening value against the latest stored value: 78,276 of 78,283 agree exactly (99.991 %).** The 7
revised keys are all outside the D1 universe:

| series | obs_date | at D | latest | change |
|---|---|---|---|---|
| RBGLY (OTC ADR) | 2026-05-01 | 17.18 | 12.87 | −25.1 % |
| RBGLY (OTC ADR) | 2026-04-15 | 17.18 | 13.67 | −20.4 % |
| AUDUSD=X (FX) | 2026-04-07 | 0.69115 | 0.70766 | +2.4 % |
| LKNCY (OTC ADR) | 2026-05-01 | 35.00 | 35.24 | +0.69 % |
| AUDUSD=X (FX) | 2026-05-05 | 0.71546 | 0.72033 | +0.68 % |
| USDCAD=X (FX) | 2026-04-07 | 1.39205 | 1.38429 | −0.56 % |
| LKNCY (OTC ADR) | 2026-04-15 | 33.72 | 33.87 | +0.44 % |

No exchange-listed stock or ETF had a same-evening close revised in the store.

Beyond same-evening keys: 263,228 keys hold more than one Tiingo row (re-pulls), and on 106 of them the
latest as-traded close differs from the first (104 by more than 0.01 %, 10 by more than 1 %).

The store's `adj_close` is not a revision test: 38 same-evening keys differ from their latest stored
value, almost all by a later dividend adjustment (ACI, CL, EPR, FAST, RPM …), which is the adjustment
working, not a correction. Levels of `adj_close` are not used (§2.3).

GRID's own 2026 retrieval timing, for the record and **not** a historical claim: the median first
same-evening pull came 109–214 minutes after the close, by month. Most keys (559,826 of 639,088) were
first pulled after D.

### 3.2 Same-evening closes against a fresh Tiingo read today

Receipt `g15_tiingo_refetch.py` and its result JSON. The DB part runs in a READ ONLY transaction with
a statement timeout; the Tiingo part writes nothing anywhere.

Run 2026-12-08 21:34:45Z → 21:50:11Z. Sample: 578 of the 4,501 tickers with a Tiingo close row in the
window (sha256 prefix `0` or `1`); 573 fetched. Today's payload is identified by
`tiingo_payload_sha256` = `6d31181c…f904889` and per-ticker hashes in the result.

| Test | n | result |
|---|---|---|
| Same-evening close held at D vs Tiingo `close` today | 9,166 | **9,158 exact (99.913 %)**; 8 differ, 7 by more than 0.01 %, none by more than 1 % |
| No-action ratio: held close_s / close_{s−1} vs today's `adjClose` ratio | 7,282 | 7,279 within 1e-9 relative (4,924 exact, the rest float rounding); 3 beyond 1e-9, of which 2 beyond 1e-6, both ADRNY, from its level revision |
| Action sessions (dividend ex-date): today's `adjClose` ratio vs C_s / (C_{s−1} − div) | 55 | all within 0.08 %; the adjusted ratio differs from the as-traded ratio by the dividend, as §2.3 says |

All 8 level differences are on three OTC ADRs (LKNCY, ADRNY, KRYAY; largest 0.69 %). **No
exchange-listed stock or ETF in the sample has a revised close.**

The no-action ratio test is the invariance test of §2.3: today's `adjClose` already carries every dividend
paid between the session and today, and the ratio still equals the as-traded ratio held at D. The
window has **no split** in the sample, so split invariance is argued from the adjustment method, not
measured here.

### 3.3 Exclusions

| Exclusion | count | why |
|---|---|---|
| Keys first pulled after D | 559,826 (store); 72,956 (re-fetch sample) | not a same-evening retrieval; no claim about them |
| Keys first pulled before the close | 433 first-pull keys; 572 keys with any pre-close row | all on 7 FX pairs (AUDUSD, EURUSD, GBPUSD, NZDUSD, USDCAD, USDCHF, USDJPY), receipt `g15_tiingo_before_close_symbols`. No stock or ETF was ever pulled before its close |
| obs_date not a session | 546 | weekend or holiday rows |
| Re-fetch tickers not fetched | 4 HTTP 404, 1 read timeout (not retried) | 5 of 578 |
| Same-evening keys without a row in today's Tiingo read | 42 | Tiingo no longer serves that date for the ticker |
| Sessions with no stored row (re-fetch sample) | 47,907 | tickers not pulled that day or not yet listed |
| FX pairs, futures, OTC ADRs | all their keys | not exchange-listed common stock, outside the D1 universe; the official-close argument (§2.4) does not apply to them |

## 4. What closing G15 needs

1. A source review of this document, the receipts and the draft closure at an exact head.
2. The contract's reviewer sets `qualified: true`, `qualified_by: "reviewer"`, `state: "CLOSED"` and
   `closed_at` in a copy of the draft closure evidence, and the manifest's G15 entry gets the typed
   closure (`gap_closure_errors`). The verifier chronology then applies: G15 `closed_at` ≤ coverage
   `measured_at` ≤ reviewer `signed_at` ≤ admission.
3. Nothing in this PR does step 2. The draft's `qualified` is `false` and its state is `DRAFT`.
