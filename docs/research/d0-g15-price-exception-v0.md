# G15: D1 price-only availability exception, v0 (DRAFT, not qualified)

| Field | Value |
|---|---|
| Gap | G15, contract `d0-contract-v0` revision 7, §5.1 and §9 (issue #1129) |
| Status | **DRAFT.** Proposed by the research owner. Not qualified, not CLOSED. Only the reviewer qualifies it (`qualified_by: reviewer`, `FROZEN_SPEC['g15_closure']` in `analysis/d0_admission.py`) |
| Research owner | Claude |
| Reviewer | the contract's named reviewer qualifies it. An independent fresh-Claude review (operator decision 2026-12-08) is a source review only; it does not by itself set `qualified_by: reviewer` while the pinned body names another reviewer |
| Closure evidence (draft) | `docs/research/d0-receipts/g15_closure.draft.json`, schema `d0-gap-closure/1`, `qualified: false` |
| Retained evidence | in `docs/research/d0-receipts/`: `g15_tiingo_refetch.{py,result.json}`; `g15_tiingo_refetch_stored.{py,result.json}`; `g15_tiingo_repull_changed.{sql,result.jsonl}`; `g15_tiingo_same_evening.{sql,result.json}` with `g15_tiingo_same_evening_run.sh` and `g15_tiingo_same_evening_combine.py`; `g15_tiingo_before_close_symbols.{sql,result.json}`. The snapshot rule's code: `analysis/d1_price_snapshot.py` with `tests/test_d1_price_snapshot.py`. Hashes in the draft closure, which also pins this document, so any edit here means re-hashing the draft |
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
The version of a historical price read is therefore **one input snapshot**: one retrieval of one
request per event, identified by

- its retrieval interval (UTC start and finish of the read);
- for each event, the request: **Tiingo's permanent id** (`permaTicker`, from Tiingo's company list
  `/tiingo/fundamentals/meta`; the daily endpoint accepts it, `docs/reference/SMALLCAP_UNIVERSE.md`),
  the ticker, and the date range;
- the sha256 of each request's canonical payload (date, `close`, `adjClose`, `divCash`,
  `splitFactor`, in date order), and one sha256 over all of them, keyed by (permanent id, ticker,
  start, end), so a reused ticker cannot compare two companies under one key.

**The stored snapshot is exactly the hashed rows.** Only those five fields are kept
(`canonical_payload`). Tiingo's other fields (open, high, low, volume and their adjusted forms) are
discarded before storage, so no stored byte sits outside the version identity.

**Each event's request ends at its own day 0.** It covers the 61 closes of the volatility window ending
at P₋₁, then day 0, and nothing later. Day 0 is the first or second session after P₋₁, the only two
cases §5.1 produces. So **no price after an event's own day 0 is in that event's request**: not its entry
open, not its +5 or +20 session close, nothing the contract treats as that event's outcome (§2.2 of the
contract).

The rule is per request, not per snapshot. A later event of the same issuer, or a placebo shifted later
(control (b)), legitimately holds an earlier event's entry and exit closes inside its own volatility
window, because those dates are in its past. So the snapshot as a whole does contain prices that are
another event's outcomes. **Every outcome is computed only from the separate outcome read, never from the
input snapshot**, and the look must enforce that when it is built (the D1 look gate's own test, not this
module's).

`analysis/d1_price_snapshot.py` builds that request (`input_request`, `endDate` = day 0, refused when day 0
is not the first or second session after P₋₁). It refuses any payload holding a date after day 0, a date
before the window, a duplicate or non-session date, a non-positive `adjClose` or a permanent id other than
the request's (`payload_errors`). It computes C₀ / P₋₁ only from a payload with no errors (`day0_ratio`),
keeps only the canonical rows (`canonical_payload`) and computes the identity (`snapshot_digest`).
`tests/test_d1_price_snapshot.py` pins all of it, including a later event that holds an earlier event's
outcome closes. Identity itself (which company a CIK names at the event date) stays its own gap (G3 and
§5.1).

**What the permanent id does, and what it does not.** It keeps two companies apart in the caller's own
bookkeeping: the request, the stored payload and the digest key all carry it. Tiingo's prices endpoint
does not echo the id it served, so the id check in `payload_errors` compares two values the caller
supplies; it cannot catch the vendor serving the wrong company under a correct request. Whether a request
by permanent id would have avoided SGML's wrong prices (§3.2) is **not measured**.

Outcome prices are read separately, by their own identified read under the outcome contract (§2.2 of
the contract), after the input snapshot is frozen. They never enter, extend or replace the input
snapshot.

**When the snapshot may first be fetched.** The development snapshot (2012–2018) only after G15 is
CLOSED. The holdout snapshot (2019–2025) only after G15 is CLOSED **and** the hypothesis is admitted
(§8), because fetching it touches the holdout window. Nothing in this draft fetches either.

A later re-read that differs is a new coverage observation (§8), never an overwrite.

The 2026 receipts (§3) were taken before this rule and are keyed by ticker. They are evidence about the
vendor, not an input snapshot. In that window no company in them changes ticker, but one vendor episode
served another company's prices under SGML (§3.2).

GRID's stored `raw_series` Tiingo rows are **not** the historical version. `ingestion/tiingo_pull.py`
writes a `(series_id, source_id, obs_date)` only when no SUCCESS row exists, yet the window still holds
re-pulled rows for 263,228 of 639,088 keys (§3.1). Either way a stored `adj_close` carries the adjustment
of the pull that wrote it, and dates written by different pulls mix adjustment bases
(`docs/reference/PRICE_PANEL_BASIS.md`, "First-pull semantics"). A ratio across two stored rows from
different pulls is not a within-series ratio.

### 2.3 Price basis

**Tiingo `adjClose` from one snapshot, used only as within-ticker ratios:** C₀ / P₋₁, and the
close-to-close returns in the 60-session volatility window ending at P₋₁. Never a price level, a level
threshold or a dollar amount.

**Relation to §7.7.** The basis matches §7.7's (adjusted closes, returns only); the source does not. §7.7
lets historical research read GRID's repaired panel, bound to the #1084 run_tags. G15 reads a fresh vendor
snapshot and treats GRID's stored rows as not the historical version. A judged historical D1 look takes
its price **inputs only from the G15 input snapshot**, never from the §7.7 repaired panel, so one look
cannot have two admissible price versions. §7.7 stays available to other research and is unchanged.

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

### 2.4 What the exception argues (argued, not receipted)

Neither point below is a receipt for any historical close. Point 1 is an argument from market
structure; point 2 is an argument supported by the 2026 measurements in §3, which are evidence about the
vendor, not a historical audit.

1. **The official close is a public print at O.** C₀ is the primary listing exchange's closing price,
   disseminated on the consolidated tape when it prints at the close. The value therefore existed in
   public at O, **at least four hours** before D (four on a full day, seven on a 13:00 early close). This
   is a statement about the market's print, not about GRID or about the vendor's file. That Tiingo's
   `close` is that official closing-auction print is **assumed, not measured** here: the receipts compare
   Tiingo with itself over time, not with an exchange record.
2. **The value read today equals the value available by D, except for measured revisions.** For a
   snapshot read today, C₀ / P₋₁ and the volatility returns equal the numbers an observer at D could have
   computed from the public prints, adjusted for the actions known by day 0, unless the vendor revised a
   close. The rate and size of such revisions are measured (§3) and published with every judged look.

Scope: exchange-listed US common stocks with an official closing auction, the D1 universe (§5.1). FX
pairs, futures and OTC securities are outside it. Measured in 2026 (§3): of 79,867 stored exchange-listed
closes re-read today, 3 differ, all one ticker (SGML, a reused ticker served another company's prices in one
vendor episode, since corrected); every other revision found fell on OTC securities or FX pairs.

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
- **One re-read is required, so the rule can fire.** The same requests (same permanent ids and date
  ranges) are read again no earlier than 20 sessions after the input snapshot was frozen, and before
  the next judged historical D1 look of either family. Its comparison is published with the look: the
  number of events whose direction, eligibility or quintile would differ under the re-read. A look
  whose required re-read has not been done is reported as missing it, and the next look may not start.
- If the re-read (or any later read) changes the direction, eligibility or quintile of more than **0.5 %** of the events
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
- **The re-reads use a fixed 1/8 sample** of GRID's Tiingo tickers (sha256 prefix), chosen before any
  value was read. The stored-close re-read (§3.2) adds the two non-FX tickers named by the re-pull list
  that the rule did not draw (SGML, RBGLY), so its exchange-listed count is not a pure random sample.
- **Same-evening** means GRID's first pull of the key was after 16:00 ET and at or before 20:00 ET. It
  says nothing about when Tiingo first published the value.
- **Same-evening coverage starts in April 2026.** GRID had no same-evening Tiingo pull in January–March;
  110 sessions are covered, with 329–2,032 tickers a month.
- **No split occurred in the re-fetch sample**, so the split half of the invariance argument is not
  measured.
- Stored as-traded `close` rows are compared with Tiingo's as-traded `close` today: that is a revision
  test of the **vendor's** close. Whether that close equals the exchange's official closing print is
  assumed (§2.4), not measured. Stored `adj_close` levels are not compared, because later actions change
  them by design.

## 3. Retained evidence (measured 2026-12-08, read only)

Window: obs_date 2026-01-01 .. 2026-11-25 only, outside the development and holdout windows. Prices
only, no outcomes, no D1 event, no acceptance or event table read.

**Forward boundary.** This relies on revision 7's signing (2026-11-26) as "the signing date" in §5.2 of
the contract. If the forward period were read from revision 6's signing (2026-11-14), obs_dates
2026-11-16 .. 11-25 (8 sessions) would fall inside it. Only prices were read there. Every difference found
in any receipt below is dated on or before 2026-09-24, so ending the window at 2026-11-13 would change
only the denominators, not one revision count.

The revision tests are the fresh re-reads (§3.1, §3.2): GRID's stored value against what Tiingo serves
today. GRID's store alone (§3.4) cannot show a vendor correction unless GRID happened to pull the key
again.

### 3.1 Fresh re-read: same-evening closes

Receipt `g15_tiingo_refetch.py` and its result JSON. Run 2026-12-08 21:34:45Z → 21:50:11Z. Sample: 578
of the 4,501 tickers with a Tiingo close row in the window (sha256 prefix `0` or `1`, fixed before any value
was read); 573 fetched. Today's payload: `tiingo_payload_sha256` = `6d31181c…f904889`, with per-ticker
hashes in the result.

| Test | n | result |
|---|---|---|
| Same-evening close held at D vs Tiingo `close` today | 9,166 | **9,158 exact (99.913 %)**; 8 differ, 7 by more than 0.01 %, none by more than 1 % |
| No-action ratio: held close_s / close_{s−1} vs today's `adjClose` ratio | 7,282 | 7,279 within 1e-9 relative (4,924 exact, the rest float rounding); 3 beyond 1e-9, of which 2 beyond 1e-6, both ADRNY, from its level revision |
| Action sessions (dividend ex-date): today's `adjClose` ratio vs C_s / (C_{s−1} − div) | 55 | all within 0.08 %; the adjusted ratio differs from the as-traded ratio by the dividend, as §2.3 says |

All 8 level differences are on three OTC ADRs (LKNCY, ADRNY, KRYAY; largest 0.69 %).

The no-action ratio test is the invariance test of §2.3. Today's `adjClose` already carries every
dividend paid between the session and today, and the ratio still equals the as-traded ratio held at D.
The window has **no split** in the sample, so split invariance is argued from the adjustment method, not
measured here.

### 3.2 Fresh re-read: every stored close in the sample, any pull time

Receipt `g15_tiingo_refetch_stored.py` and its result JSON (review finding 2). Run 2026-12-08 22:32:18Z →
22:44:17Z. 584 tickers: the 578 of the fixed sample, plus the 6 tickers named by the re-pull list in §3.3
that are not in it (SGML and RBGLY, fetched; AUDUSD, EURUSD, GBPUSD and USDCHF, FX pairs, listed but not
fetched). One 404. Each ticker is classified by Tiingo's own exchange
code (`/tiingo/daily/<ticker>`) and keyed by Tiingo's permanent id (company list `sha256` in the result,
20,853 companies). Both the first stored value (GRID's earliest pull) and the latest stored value are
compared with today's `close`.

| Group (Tiingo exchange code) | pull class | keys | first stored = today | latest stored = today |
|---|---|---|---|---|
| exchange-listed (NYSE, NASDAQ, BATS, AMEX, NYSE ARCA) | after D | 70,787 | 70,785 | 70,786 |
| exchange-listed | same-evening | 9,080 | 9,079 | **9,080** |
| OTC (PINK, OTCMKTS) | after D | 2,220 | 2,218 | 2,218 |
| OTC | same-evening | 238 | 228 | 232 |
| no exchange code | after D | 61 | 61 | 61 |

**Exchange-listed: 79,867 keys. 3 have a first stored value that differs from today, and 1 of those still
differs at its latest stored value. All 3 are SGML** (Nasdaq; Tiingo flags it a depositary receipt):

| obs_date | GRID's pull | first stored | latest stored | Tiingo today |
|---|---|---|---|---|
| 2026-04-15 | same-evening (17:11 ET), re-pulled 36 times | 5.99 | 18.22 | 18.22 |
| 2026-05-01 | first pull 20:00:39 ET (after D) | 6.35 | 21.97 | 21.97 |
| 2026-05-06 | one pull, after D, never re-pulled | 6.35 | 6.35 | 22.85 |

SGML's wrong values are about a third of the correct ones and repeat across dates (6.35 twice). Tiingo
lists two permanent ids under the ticker SGML. This looks like the vendor briefly serving another
company's prices for a reused ticker, then correcting it. **In the fixed 1/8 sample alone, no
exchange-listed key differs from today, by first or by latest stored value.**

OTC: 12 keys differ (ADRNY 4, LKNCY 4, RBGLY 3, KRYAY 1), the largest RBGLY at 25 %.

What this shows, and what it does not:

- The vendor **does** revise, and in 2026 its revisions of exchange-listed closes were rare (one
  ticker in 79,867 keys) and were corrections **toward** the right value. For history, a read made today
  gets the corrected value, so it is closer to the official print than what the vendor served that
  evening. This supports §2.4 (2) for the print; it is not a statement about the vendor's file at D.
- The SGML case shows that a same-evening vendor value can be another company's price. The input snapshot
  is keyed by permanent id (§2.2) so that the caller never files two companies under one key; whether
  requesting by permanent id would have avoided this episode is not measured. Identity stays its own gap.
- On 04-15 SGML's wrong value was corrected **before** D (a later pull at or before 20:00 ET already held
  18.22). So the "value held at D" tests in §3.1 and §3.4 do not see it; the first-stored column here does.

### 3.3 The 106 re-pulled keys whose stored close changed

Receipt `g15_tiingo_repull_changed.sql`, run 2026-12-08 22:30:01Z → 22:30:51Z in the same monthly chunks
(runner `g15_tiingo_same_evening_run.sh`); the chunk outputs are kept verbatim in
`g15_tiingo_repull_changed.result.jsonl`. These are all keys, at any pull time, with more than one Tiingo
row whose latest close differs from the first (review finding 2).

| Class (Tiingo exchange code where fetched) | keys | tickers |
|---|---|---|
| FX pairs (`=X`; not served by the daily endpoint) | 100 | AUDUSD, EURUSD, GBPUSD, NZDUSD, USDCAD, USDCHF, USDJPY |
| OTC (OTCMKTS, PINK) | 4 | LKNCY 2, RBGLY 2 |
| **exchange-listed (NASDAQ)** | **2** | **SGML** (§3.2) |

All six non-FX keys fall on 2026-04-15 and 2026-05-01: one vendor episode, three tickers. Every non-FX
change moved the stored value to the value Tiingo serves today.

### 3.4 GRID's store alone: same-evening value against the latest stored value

Receipt `g15_tiingo_same_evening.sql` and its result JSON. Run 2026-12-08 22:04:49Z → 22:06:35Z in 11
monthly chunks (`g15_tiingo_same_evening_run.sh`), merged by `g15_tiingo_same_evening_combine.py`; every
chunk's raw output is kept in the result JSON. The whole window in one statement hit the 900 s statement
timeout twice (nothing returned); the chunked query text is the one hashed. `same_evening` = the key's
first Tiingo pull was after 16:00 ET and at or before 20:00 ET.

| As-traded `close`, obs_date 2026-01-01 .. 11-25 | keys |
|---|---|
| all Tiingo keys (series × obs_date) | 639,088 |
| first pull after D (not same-evening) | 559,826 |
| same-evening | 78,283 (110 sessions, April–November; none in January–March) |
| … of which GRID pulled the key again after D | **2,696** |
| first pull before the close (all FX pairs, §3.5) | 433 |
| obs_date not a session | 546 |
| non-SUCCESS rows in the window | 0 |

**Only the 2,696 re-pulled keys are a revision test: 2,689 agree, 7 revised (99.74 %).** On the other
75,587 same-evening keys GRID holds no row after D, so "the value at D" and "the latest value" are the same
row. Those keys agree by construction, and the 78,283 count is **not** a revision test.

The 7 revised keys:

| series | obs_date | at D | latest | change |
|---|---|---|---|---|
| RBGLY (OTC, PINK) | 2026-05-01 | 17.18 | 12.87 | −25.1 % |
| RBGLY (OTC, PINK) | 2026-04-15 | 17.18 | 13.67 | −20.4 % |
| AUDUSD=X (FX) | 2026-04-07 | 0.69115 | 0.70766 | +2.4 % |
| LKNCY (OTC ADR) | 2026-05-01 | 35.00 | 35.24 | +0.69 % |
| AUDUSD=X (FX) | 2026-05-05 | 0.71546 | 0.72033 | +0.68 % |
| USDCAD=X (FX) | 2026-04-07 | 1.39205 | 1.38429 | −0.56 % |
| LKNCY (OTC ADR) | 2026-04-15 | 33.72 | 33.87 | +0.44 % |

The store's `adj_close` is not a revision test: 38 same-evening keys differ from their latest stored
value, almost all by a later dividend adjustment (ACI, CL, EPR, FAST, RPM …). That is the adjustment
working, not a correction. Levels of `adj_close` are not used (§2.3).

GRID's own 2026 retrieval timing, for the record and **not** a historical claim: the median first
same-evening pull came 109–214 minutes after the close, by month. Most keys (559,826 of 639,088) were
first pulled after D.

### 3.5 Exclusions

| Exclusion | count | why |
|---|---|---|
| Keys first pulled before the close | 433 first-pull keys; 572 keys with any pre-close row | all on 7 FX pairs (AUDUSD, EURUSD, GBPUSD, NZDUSD, USDCAD, USDCHF, USDJPY), receipt `g15_tiingo_before_close_symbols`. No stock or ETF was ever pulled before its close |
| obs_date not a session | 546 | weekend or holiday rows |
| Same-evening re-read (§3.1): tickers not fetched | 4 HTTP 404, 1 read timeout (not retried) | 5 of 578 |
| Same-evening re-read: keys without a row in today's read | 42 | Tiingo no longer serves that date for the ticker |
| Stored-close re-read (§3.2): tickers not fetched | 1 HTTP 404; 8 symbols with `=` (7 FX pairs and one future, DC=F) not served by the daily endpoint | of 584 |
| Stored-close re-read: keys without a row in today's read | 459 | as above |
| FX pairs, futures, OTC securities | all their keys | not exchange-listed common stock, outside the D1 universe; the official-close argument (§2.4) does not apply to them |

## 4. What closing G15 needs

1. A source review of this document, the receipts and the draft closure at an exact head.
2. The contract's reviewer sets `qualified: true`, `qualified_by: "reviewer"`, `state: "CLOSED"` and
   `closed_at` in a copy of the draft closure evidence, and records `reviewed_draft_sha256` (the sha256
   of the exact draft bytes reviewed). Nothing else may change: the frozen G15 check validates shape
   only, so content is bound by a test. The reviewer commits the exact draft bytes they reviewed as
   `docs/research/d0-receipts/g15_closure.reviewed-draft.json`, and the manifest's G15 entry gets the
   typed closure (`gap_closure_errors`). Once that closure exists,
   `tests/test_d0_g15_closure_draft.py` loads its evidence and requires that the reviewed-draft file's
   sha256 equals `reviewed_draft_sha256` and that the closed copy equals those bytes everywhere except
   the reviewer's fields (`closed_copy_errors`). It never compares with the working-tree draft, so editing
   the draft and the closed copy together cannot pass. The verifier chronology then applies: G15 `closed_at` ≤ coverage
   `measured_at` ≤ reviewer `signed_at` ≤ admission.
3. Nothing in this PR does step 2. The draft's `qualified` is `false` and its state is `DRAFT`.
