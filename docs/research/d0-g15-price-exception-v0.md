# G15: D1 price-only availability exception, v0 (DRAFT, not qualified)

| Field | Value |
|---|---|
| Gap | G15, contract `d0-contract-v0` revision 9 (applied 2026-12-12; the gap was opened under revision 8), §5.1 and §9 (issue #1129) |
| Status | **DRAFT, revision 3 (2026-12-11).** Proposed by the research owner. Not qualified, not CLOSED. Only the reviewer qualifies it (`qualified_by: reviewer`, `FROZEN_SPEC['g15_closure']` in `analysis/d0_admission.py`). Revision 2 named the version as the sealed Tiingo store registered with G3 (§2.2) and added two checks of that version (§3.6). Revision 3 writes in the operator's ruling of 2026-12-11 ("go with both recommendations"). It adds the listing-venue rule (§2.9) and its receipt (§3.7). It points to the contract revision 9 draft, which makes a qualified G15 the admission route for price-only closes (§4). Revision 9 was signed and applied on 2026-12-12 |
| Research owner | Claude |
| Reviewer | the independent reviewer of contract §10.7 (revision 8, owner-signed 2026-12-08): a Claude Code session started with fresh context that authored none of this work. It reviews and, if it accepts, qualifies the exception (§4). Revision 1 of this draft was reviewed on #1584 and #1587 by fresh-Claude reviews that recorded no session id and called themselves source reviews; they do not meet §10.7 for qualification |
| Closure evidence (draft) | `docs/research/d0-receipts/g15_closure.draft.json`, schema `d0-gap-closure/1`, `qualified: false` |
| Retained evidence | in `docs/research/d0-receipts/`: `g15_tiingo_refetch.{py,result.json}`; `g15_tiingo_refetch_stored.{py,result.json}`; `g15_tiingo_repull_changed.{sql,result.jsonl}`; `g15_tiingo_same_evening.{sql,result.json}` with `g15_tiingo_same_evening_run.sh` and `g15_tiingo_same_evening_combine.py`; `g15_tiingo_before_close_symbols.{sql,result.json}`; the named version's checks (§3.6): `g15_vintage_ratio_check.{py,result.json}` and `g15_vintage_vs_held.sql` with `g15_vintage_vs_held_run.sh`, `g15_vintage_vs_held_combine.py` and `g15_vintage_vs_held.result.json`; `g15_supn_reread.{py,result.json}`; `g15_context.{py,sql,result.json,result.tsv}`; `g15_companies_csv.{py,result.json}`; the venue rule's receipt (§3.7): `g15_venue_filings.py`, `g15_venue_fetch.py`, `g15_venue_receipt.py`, `g15_venue.result.json` and the hand checks `g15_venue_first_validation.handcheck.json`, `g15_venue_validation.handcheck.json`, `g15_venue_proof.handcheck.json` and `g15_venue_after_removal.handcheck.json`. The input rule's code: `analysis/d1_price_snapshot.py` with `tests/test_d1_price_snapshot.py`; the venue rule's: `analysis/d1_listing_venue.py` with `tests/test_d1_listing_venue.py`. Hashes in the draft closure, which also pins this document, so any edit here means re-hashing the draft |
| Does not change | the pinned contract body (revision 9, drafted as `docs/research/d0-contract-revision-9-draft.json`, was applied on 2026-12-12 after the operator signed its statement and an independent reviewer accepted it, in its own PR; §4 records it), `FROZEN_SPEC`, `VERIFIER_ACCEPTED`, `allowed_signers`, the manifest status. Nothing here admits an input or a hypothesis |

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

**Tiingo end-of-day prices**, the `/tiingo/daily/<id>/prices` endpoint, through GRID's existing key
(contract §5.1 universe: "Computed from Tiingo EOD including delisted names (existing key, no new vendor)"). This is the
same source, and the same retrieved files, that the G3 universe was built from: manifest input
`tiingo.eod_incl_delisted`, registered with G3's closure on 2026-12-11.

### 2.2 Version identity

Tiingo serves a current view: it keeps no vintages, and a later read can differ from an earlier one. So
the version has to be one retrieval that is kept and cannot change. **The version is the sealed panel
generation `g-55610e7331c3126c` of the research owner's Tiingo small-cap store**
(`analysis/smallcap_universe.py`, `docs/reference/SMALLCAP_UNIVERSE.md`):

- **One pull** (as `docs/reference/SMALLCAP_UNIVERSE.md` records the store; no request log is retained, and
  the file times below are consistent with one run but are not a receipt of it). One request per included company, **by Tiingo's permanent id** (`permaTicker`), with
  `startDate` 2009-01-02 and **no `endDate`**: the store predates the builder's end-date rule
  (`docs/reference/SMALLCAP_UNIVERSE.md`, "The store … predates these fixes"). `bind-existing` later wrote
  `fetch-state.json` with start 2009-01-02, the company list's sha256 `a44c63ce…8b8138`, and as "vintage"
  the last bar on disk, 2026-11-19; it checked every file and asked Tiingo nothing. So "vintage 2026-11-19"
  is the store's last bar, not a date sent in the requests. The price files on disk carry modification times
  from 2026-11-20 02:06Z to 06:30Z (read 2026-12-11, not in a retained file). Those times are the file system's report; when each request was made is
  not receipted.
- **One adjustment basis per file.** Each company's file is one response, so every `adjClose` in it
  carries the adjustment as of that pull. A ratio of two rows from one file is a within-series ratio.
  GRID's stored `raw_series` rows do not have this property (below).
- **Sealed.** `build` cut each file to the company's traded life, sealed the generation with a manifest
  of every file's size and sha256 (`panel-manifest.json`, sha256 `6bc80fe5…6625ea`; 9,471 price files),
  named the generation by the hash of that manifest's content and made it read-only. The checks in §3.6
  re-hashed every file against the manifest on 2026-12-11: none differed.
- **Columns.** Every file has Tiingo's 13 columns (`date, close, high, low, open, volume, adjClose,
  adjHigh, adjLow, adjOpen, adjVolume, divCash, splitFactor`). The exception uses `adjClose` as its basis;
  `close`, `divCash` and `splitFactor` identify actions and are kept with it.
- **Scope of the files.** Tiingo's included companies only: common shares of US companies (permanent id
  prefix US), not depositary receipts, funds, preferreds, units, warrants or blank-check shells. An event
  whose company has no file in the generation has no price input under this exception; G3 already refuses
  such events (`NO_PRICE_FILE_AT_A`).

The files are kept outside the repository and outside griddb. The generation id and the manifest's
sha256 identify them, and `analysis/d1_price_snapshot.py` pins both (`GENERATION`,
`PANEL_MANIFEST_SHA256`).

**Each event reads only its own request.** The store holds every company's whole history, outcome days
included, so the fence is in the read, not in the file. An event's input rows are its company's rows
from the 61 closes of the volatility window ending at P₋₁, then every session after P₋₁ through day 0, and
nothing later. Day 0 is the first or second session after P₋₁, the only two cases §5.1 produces; when it is
the second, the session in between (before O) is required too. Its close is not used by the ranking; its row
is kept so its `divCash` and `splitFactor` count toward the ex-dates between P₋₁ and day 0 (§2.7), and so a
look's rows and digest cannot depend on whether a caller kept it. So **no price after an event's own
day 0 is in that event's input rows**: not its entry open, not its +5 or +20 session close, nothing the
contract treats as that event's outcome (§2.2 of the contract).

The rule is per request, not per store. A later event of the same issuer, or a placebo shifted later
(control (b)), legitimately holds an earlier event's entry and exit closes inside its own volatility
window, because those dates are in its past. **Every outcome is computed only from a separately identified
outcome read, never from the input rows**, and the look must enforce that when it is built (the D1 look
gate's own test, not this module's).

`analysis/d1_price_snapshot.py` builds the request (`input_request`: the window, then every session through day 0; refused
when day 0 is not the first or second session after P₋₁) and reads it (`file_input_rows`: from a price file's
text, only lines dated inside the request are parsed; every line before the window or after day 0 is
skipped on its first ten characters, unparsed). It refuses rows holding a date after day 0 or before the
window, a duplicate or non-session date, a missing or non-finite `close`, `adjClose`, `divCash` or
`splitFactor`, a session of the volatility window, after P₋₁ or day 0 with no row (`required_sessions`), or a
permanent id other than the request's (`payload_errors`). `generation_file_errors` checks a file's bytes against the generation's
manifest, and the manifest against the pinned sha256, before any line is read; nothing in this module makes a caller run it first, so the D1 look gate must call
it before `file_input_rows` on every file and test that order. It must also check that the manifest's own
generation id is `GENERATION`: `generation_file_errors` checks only the manifest's hash, and the module does not
tie the two constants together. `snapshot_digest` does not itself run `payload_errors`: the look gate must digest only requests that passed,
and say how refused requests are recorded. It computes C₀ / P₋₁ only
from rows with no errors (`day0_ratio`), keeps only the canonical fields (`canonical_payload`: date,
`close`, `adjClose`, `divCash`, `splitFactor`, dates as `YYYY-MM-DD`) and identifies a look's input rows
by the generation and the sha256 of every request's canonical rows (`snapshot_digest`).
`tests/test_d1_price_snapshot.py` pins all of it, including a file that holds outcome closes, malformed
lines outside the request, and a later event that holds an earlier event's outcome closes. Lines are split on
newline only, and a line with no readable date is refused, not skipped. Identity itself
(which company a CIK names at the event date) stays outside this exception (G3 and §5.1).

**What the permanent id does, and what it does not.** It keeps two companies apart in the caller's own
bookkeeping: the request, the file name and the digest key all carry it. Neither the file nor Tiingo's
prices endpoint is a second witness of which company was served, so the id check in `payload_errors`
cannot catch the vendor serving the wrong company under a correct request. Whether a request by permanent
id would have avoided SGML's wrong prices (§3.2) is **not measured**.

Outcome prices are read separately, by their own identified read under the outcome contract (§2.2 of
the contract). They never enter, extend or replace an event's input rows.

**When the generation's rows may be read as D1 inputs.** Development rows (2012–2018) only after G15 is
CLOSED, and under contract §7's record-before-reading rule. Holdout rows (2019–2025) only inside a look
that the D1 look gate (`analysis/d1_look_gate.py`) has opened, which needs G15 CLOSED and the hypothesis
admitted (§8). The G3 build read holdout close × volume inside its sealed builder for the liquidity
measure only (owner decision 2026-12-11) and wrote no price or return; that read is G3's, and this
exception relies on nothing it computed. Nothing in this draft reads a development or holdout row.

A later re-read that differs is a new coverage observation (§8), never an overwrite (§2.7).

The 2026 receipts in §3.1–§3.4 are keyed by ticker and compare GRID's own stored rows with Tiingo's
current view. They are evidence about the vendor. §3.6 checks the named version itself, on its 2026 rows.

**Revision 1 of this draft** named a fresh retrieval per event, made after closure, as the version. That
version would not exist until after qualification, so the reviewer could not check it, and it would be a
second Tiingo price version beside the one G3 used. Revision 2 names the generation instead: it already
exists, it is sealed and content-addressed, G3's universe was built from it, and §3.6 checks it before
qualification. The per-request fence and the separate outcome read are unchanged.

GRID's stored `raw_series` Tiingo rows are **not** the version. `ingestion/tiingo_pull.py` writes a
`(series_id, source_id, obs_date)` only when no SUCCESS row exists, yet the 2026 window still holds
re-pulled rows for 263,228 of 639,088 keys (§3.4). Either way a stored `adj_close` carries the adjustment
of the pull that wrote it, and dates written by different pulls mix adjustment bases
(`docs/reference/PRICE_PANEL_BASIS.md`, "First-pull semantics"). A ratio across two stored rows from
different pulls is not a within-series ratio.

### 2.3 Price basis

**Tiingo `adjClose` from one company's file in the named generation, used only as within-file ratios:** C₀ / P₋₁, and the
close-to-close returns in the 60-session volatility window ending at P₋₁. Never a price level, a level
threshold or a dollar amount.

**Relation to §7.7.** The basis matches §7.7's (adjusted closes, returns only); the source does not. §7.7
lets historical research read GRID's repaired panel, bound to the #1084 run_tags. G15 reads the sealed
vendor generation (§2.2) and treats GRID's stored rows as not the historical version. A judged historical
D1 look takes its price **inputs only from the named generation**, never from the §7.7 repaired panel, so
one look cannot have two admissible price versions. §7.7 stays available to other research and is unchanged.

Why adjusted and not the as-traded `close`:

- On a split ex-date the as-traded ratio is the split (−50 % for 2-for-1), not a move. On a dividend
  ex-date it understates the move by the dividend. Both would rank an event by a corporate action.
- Tiingo adjusts multiplicatively: a corporate action with ex-date *e* multiplies every `adjClose`
  dated before *e* by one factor. A ratio of two closes both dated before *e* is therefore unchanged by
  that action. So the C₀ / P₋₁ ratio read today, after every later dividend and split has been applied,
  equals the adjusted ratio on the evening of day 0, which uses only actions with ex-date at or before
  day 0. Ex-dates are announced before they occur, so that adjustment is public by day 0.
- On a session with no action, the adjusted ratio equals the as-traded ratio of the official closes.

The receipts test both claims instead of assuming them: §3.1 on GRID's held closes against Tiingo's
current view, and §3.6 on the named generation itself, where every one of 1,138,726 no-action pairs of
2026 rows, 38,420 of them before a later 2026 split, has an adjusted ratio equal to the as-traded ratio
within 1e-12.

**Action days.** When day 0 (or a session of the volatility window) is itself an ex-date, the adjusted
ratio is Tiingo's own adjustment for that action. For splits it is the as-traded ratio times the split
factor (378 of 385 split days in §3.6 within 1e-12; the other 7 within 1.9 %). For cash dividends Tiingo's
factor is close to, but not always, C / (P − dividend): of 6,114 dividend pairs compared in the generation's
2026 rows (an ex-date row with a usable previous row whose close exceeds the dividend), 5,960 agree within 0.1 % and 23 differ by more than 1 %, the largest by 97 %. In 20 of those 23
the dividend is at least 10 % of the previous close (up to 98 %); in the other 3 it is 1.1–6.2 %
(`g15_context.result.json`, §3.6). The exception takes the vendor's adjusted ratio as the
basis on those days too; it does not claim that ratio is a total-return measure. Every judged look
reports how many of its events have an ex-date between P₋₁ and day 0 (§2.7).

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
2. **The value read today equals the value available by D, except for measured revisions.** For the
   named generation (last bar 2026-11-19; the store reference's load check ran on 2026-11-20; when each file
   was retrieved is not receipted), C₀ / P₋₁ and the volatility returns equal the numbers an observer at D could have
   computed from the public prints, adjusted for the actions known by day 0, unless the vendor revised a
   close. The rate and size of such revisions are measured (§3) and published with every judged look.

Scope (the exception's own): exchange-listed US common stocks with an official closing auction. FX pairs,
futures and OTC securities are outside it. The operator ruled on 2026-12-11 not to widen it to OTC closes. A D1
event is read under the exception only when the venue rule (§2.9) shows its company listed on an exchange
throughout the event's price request; every other event is refused and counted. Measured in 2026 (§3): of 79,867 stored exchange-listed
closes re-read today, 3 differ, all one ticker (SGML, a reused ticker served another company's prices in one
vendor episode, since corrected); every other revision found in §3.1–§3.4 fell on OTC securities or FX pairs.
The check of the named generation (§3.6) adds two differences. The first is KPTI (0.0601 against 0.06, read as a
rounding). The store's company list gives KPTI's file 4 bars, 2026-11-05 .. 11-10 (`g15_context.result.json`, bound
by `g15_companies_csv.result.json`). The second is SUPN: 37 keys pulled after D, attributed by inference to a ticker
reuse. The ticker SUPN is one Tiingo lists today on NASDAQ under a different company. For the generation's company,
EDGAR shows a Form 25-NSE removing its common stock from Nasdaq (§3.7).

Once qualified, this exception is the route §5.1 names for the price inputs. A historical D1 run may
use C₀, P₋₁ and the volatility window for direction, eligibility, strength and quintile as **price
values**, read under the exception in place of clocks 2–4, which stay unknown (§2.5).

The operator's first ruling of 2026-12-11 settles how §5.4 and §8 read this. For price-only closes, the
exception's checks stand in place of the clock-2 and clock-4 receipts. Those checks are the pinned generation
snapshot (§2.2), the per-request window fence (§2.2) and the agreement checks (§3, §2.7). The ruling takes effect
as contract revision 9, which is drafted (`docs/research/d0-contract-revision-9-draft.json`) and not yet
applied (§4).

Every other input of the hypothesis still needs its own clocks, and nothing else changes. §5.1's G2 / G3 gaps,
the sample floors, the rest of §8 admission and the outcome contract all stand.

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
   receipt must still be at or before D (§5.1). This exception covers history only;
8. that a close of a company **the venue rule does not show listed** at the event (§2.9) is covered as an
   official exchange close (such an event is refused, not read), or that a company's **last bar** in the
   generation is its own last trade (§2.8, §4).

### 2.7 How a revision found later is handled

- A judged look reads its input rows from the named generation only. A later read that differs is
  recorded as a new coverage observation with its own receipt (§8). It never overwrites the generation,
  never re-scores the look and never changes a decision already recorded (§2.2).
- **One re-read is required, so the rule can fire.** The look's own requests (same permanent ids, same
  date ranges, each ending at its day 0; `InputRequest.params`) are read again from Tiingo after the look
  has opened, because they touch the look's window, and no earlier than 20 sessions after the vintage
  (2026-11-19). Its comparison is published with the look: the number of events whose direction,
  eligibility or quintile would differ under the re-read. The next judged historical D1 look of either
  family may not open until it is published. A look whose required re-read has not been done is reported
  as missing it.
- If the re-read (or any later read) changes the direction, eligibility or quintile of more than
  **0.5 %** of the events in any judged cell, the exception **lapses for new looks**: it must be
  re-measured and re-qualified as a new version (v1) before another judged historical D1 look. The judged
  look already made keeps its verdict and carries the finding.
- **Reported with every look:** the generation id and its manifest sha256, the look's `snapshot_digest`,
  the number of events refused by `payload_errors` (by reason), and the number of events with a dividend
  or split ex-date after P₋₁ and at or before day 0, the number whose day 0 is the company's last bar
  in the generation, and the number refused by the venue rule (§2.9), by status and reason.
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
- **No split occurred in the re-fetch sample** (§3.1). The split half of the invariance argument is
  measured on the named generation's own 2026 rows instead (§3.6): within one file, against its own
  as-traded closes. That shows how the vendor adjusts; it is not a second read.
- **The generation's checks (§3.6) read only its 2026 rows.** They show the generation's adjustment is
  consistent and that its 2026 closes match what GRID held; they say nothing direct about its 2012–2025
  rows, which nothing here reads.
- **The generation's scope is wider than the exception's.** Tiingo's included companies (§2.2) are US common
  shares wherever they trade, including names Tiingo lists today as PINK or OTCD (FNMA, FMCC, CSBB and DYNR in
  §3.6). The exception covers exchange-listed closes only (§2.4).
  - Neither `security_master` nor Tiingo's company list records a venue.
  - The venue rule (§2.9) supplies a point-in-time one from EDGAR filings.
  - Its counts over all D1 events are in §3.7. The count among universe members is reported with each look.
- **A company's last bar in the generation may not be its own.** SUPN's last bar (2026-11-04, §3.6) equals its
  other company's close after a two-session gap; whether ended companies' last bars in 2012–2025 are their
  own last trades is not measured. Known cases where the last bar is not the company's end exist: the store's
  reference (`docs/reference/SMALLCAP_UNIVERSE.md`) records 717 companies Tiingo still marks active whose
  histories stop in 2023–2026 (stale files), so a last bar in those years can be a stale file, not an end. An event whose day 0 is its company's last bar is counted and reported
  with every look (§2.7). This draft does not exclude such events at the input: knowing that day 0 is a
  company's last bar uses the future (the company ends there), and such an event has no day +1 open in its
  file, so its entry is an outcome that stays UNAVAILABLE under contract §2.2 anyway.
- **Dividend ex-dates follow the vendor's factor** (§2.3): on large special distributions the adjusted
  ratio can differ widely from C / (P − dividend).
- Stored as-traded `close` rows are compared with Tiingo's as-traded `close` today: that is a revision
  test of the **vendor's** close. Whether that close equals the exchange's official closing print is
  assumed (§2.4), not measured. Stored `adj_close` levels are not compared, because later actions change
  them by design.

### 2.9 Listing venue (owner ruling 2026-12-11)

The operator ruled on #1129 on 2026-12-11: "go with both recommendations". The second recommendation settles the
OTC question left open in revision 2. The exception is **not** widened to over-the-counter closes. Instead, a
venue rule built from SEC EDGAR listing filings excludes them. An event is read under the exception only when
the rule shows its company's common stock registered on a US national securities exchange **throughout the
event's price request**: from the first of the 61 window sessions through the acceptance. Every other event is
refused and counted. The rule is `analysis/d1_listing_venue.py` (`RULE_VERSION` `d1-g15-venue-rule-v1`), tested by
`tests/test_d1_listing_venue.py`.

The operator added a fourth source later the same day: "Yes, add 10-K covers" (relayed on #1129). Version v0 of the
rule (#1671) read three sources; v1 adds the 10-K cover, as below.

**Evidence.** The rule reads four kinds of filing, under the company's CIK:

- **Form 8-A12B** (and 8-A12B/A): a class registered under Exchange Act §12(b) on a named exchange. Only rows
  whose class is common (or ordinary) stock count. A row for rights, warrants, units, notes, preferred or
  depositary shares says nothing about the common stock. A table registering under §12(g) only says nothing either.
- **Form 25 and 25-NSE** (and amendments): a class removed from a named exchange, filed by the issuer or the
  exchange. Again, only common classes count.
- **From 2019-05-02, the 8-K cover's 12(b) table.** The table lists each class, its symbol and its exchange, or
  says "None". The cover sets the common stock's exchanges exactly, so "None", a table with no common class, or a
  common class shown on an OTC venue (OTC Pink, OTCQX, OTC Bulletin Board) all mean not listed.
- **From 2010, the 10-K cover's 12(b) table** (10-K and 10-KT). It is read as the 8-K cover is and sets the
  exchanges as of its acceptance. A later 8-A12B, Form 25 or 8-K cover overrides it, and an older cover never
  overrides a later filing, because the state is folded in acceptance order. "None" or an OTC-only cover means
  not listed. An unreadable cover, or one with no 12(b) table, makes the state unknown, as the ruling says; it is a
  break, so a listing known from earlier filings does not carry past it. (An 8-K cover that cannot be read still
  leaves the state as it was, as in v0. The hand check found 10-K tables that say "None" in forms the reader does
  not know, which would otherwise keep an earlier listing.) A table that runs past 15,000 characters without an end
  marker is not read. Amendments (10-K/A, 10-KT/A) are never read. Nothing shows that an amendment restates the
  12(b) classes as of its own acceptance, and the operator's condition admits one only if that can be shown. A
  10-K cover moves the state but never proves a company unlisted: kind (b) stays with the 8-K cover. Besides "None"
  and OTC only, two more 10-K readings set the state to not listed: an empty table and a table with no row read as
  common. The ruling names only the first two. All four are refused either way, as kind (a), and none can prove
  kind (b), so this changes only the refusal's label. Three layouts are read for 10-K covers only:
  - headings that say "registered under Section 12(b)";
  - a table whose heading did not survive rendering but whose own labels ("Title of each class ... Name of each
    exchange on which registered") come before the cover's first check box;
  - a table laid out by column or naming its exchange in a sentence ("Each class is registered on the New York
    Stock Exchange"). When such a table names a common class and exactly one venue, and that venue is an exchange,
    the common class is read as on it. A SPAC's "Class A shares included as part of the units" does not count as a
    common class here, as the row reader does not count it. In code the rule is tried whenever the rows give no
    listing: there are none, a class title cannot be read, or no row reads as common. Of its 511 readings, 363
    come from tables whose rows read cleanly with none as common, and 148 from tables with a title it cannot read
    (second review of #1673). Without the rule these would be not listed and breaks. A table with no rows names no
    venue, so the rule never applies to one.

Three registration-change forms that the rule does not parse are breaks: 10-12B, 8-K12B and 15-12B. So are a
listing filing whose table cannot be read and a paper or missing document. After a break, the state is unknown
until new evidence arrives.

**Point in time.** A filing counts from its EDGAR acceptance instant, and only for events accepted after it. A
filing accepted after the event never changes the event's status. This matters in both directions:

- A later Form 25 cannot drop an earlier event. That would select on the company's future.
- A later cover cannot vouch for an earlier event. That would select on survival.

**State.** The state is a set of exchanges, or unknown:

- it starts unknown;
- an 8-A12B adds its exchange;
- a removal drops its exchange (a removal from an exchange the set does not hold makes the state unknown);
- a cover sets the set exactly;
- a break makes it unknown.

The status is LISTED when the set is not empty, NOT_LISTED when it is empty, and UNKNOWN otherwise. An event is
LISTED only if the state was LISTED at the window's start and stayed LISTED after every filing accepted from then
to the acceptance. A filing accepted on the first window day counts as inside the window. An exchange transfer stays
LISTED only when the new exchange's 8-A12B is accepted before the old exchange's Form 25. Often the Form 25 comes
first, since it takes effect ten days after filing. Then the state is empty in between, and events there are
refused.

**Which covers are read.** Between two listing or registration-change filings, a cover can only confirm or reset
the state, so the rule reads one cover of each kind per stretch: the first 8-K filed on or after 2019-05-02 and the
first 10-K or 10-KT filed on or after 2010-01-01. Later covers in a stretch are not read (`cover_candidates`). This assumes that every removal of a company's common stock from an
exchange files a Form 25 or 25-NSE under the company's CIK. A removal filed under another CIK, or not on EDGAR, is
missed until the next stretch.

**Unknown is refused, never assumed listed.** A company that listed before EDGAR (before the mid-1990s) and filed
no 8-A12B on EDGAR has no listing evidence until its first cover: a 10-K from 2010 or an 8-K from 2019-05-02. Its
events before that are UNKNOWN and refused, however large the company. The count is in §3.7.

**Limits of the rule** (each leans toward refusal unless it says otherwise):

1. **Suspension before removal.** An exchange can suspend trading, so the stock trades OTC, before the Form 25-NSE
   is filed. Between suspension and filing, the rule still says LISTED. **This one leans the other way.** Item
   3.01 8-Ks (notice of delisting) could narrow it but are not read; how often it happens is not measured. An 8-K
   cover whose table speaks of a delisting or suspension ("filed a Form 25 to delist", "began trading on the OTC")
   is now a break, not a listing (fifth review of #1671): 105 covers. This applies only to a cover that would read
   as listed. A cover that shows the common only over the counter and speaks of a delisting reads as OTC only (not
   listed). 16 8-K covers do, and they prove kind (b) for 21 holdout events. 10 10-K covers read the same way;
   they prove nothing and void no proof (reviews of #1673). Two rules added with the 10-K source apply to
   8-K covers too: a common class shown on an exchange and on an OTC venue is a break (sixth review of #1671), and
   "Pink Open Market" and "not currently listed" are delisting text. Of v0's 8-K readings only one changed: an 8-K
   cover of 2020 (accession 0001193125-20-293233) read as Nasdaq in v0 is now a break, by "Pink Open Market". A
   Form 25-NSE before it had already dropped Nasdaq, so no event moved.
2. **Class reading is textual.** A common-stock row is recognised by its title. A title wrapped around the
   exchange column is handled only at the end of a table. Because rights trade with the common stock on the same
   exchange, reading a rights row as common would name an exchange the common stock is on.
3. **Co-registrant covers.** A cover filed jointly by a parent and its subsidiaries lists every registrant's
   classes. A subsidiary CIK can be read as listed on its parent's row. Such subsidiaries rarely have a price file
   of their own; the universe refuses them (`NO_PRICE_FILE_AT_A`, `NO_TICKER_AT_A`). 10-K covers of utility and
   bank holding groups are often joint too, so this applies to them as well, mostly through the one-exchange rule:
   the review of #1672 counted 181 joint 10-K covers with 276 listed readings, at least 72 under a CIK other than
   the filer's. **This one leans the other way** for a subsidiary that has a price file of its own.
4. **Exchange names by city.** Older tables name exchanges by city ("New York", "Pacific"). These are read only
   inside a 12(b) table, and only when no full name is found there.
5. **One annual cover per stretch.** A 10-K cover read in 2010 sets the state until the next listing filing, which
   may be years later. This is the same assumption as for 8-K covers: every removal files a Form 25 under the
   company's CIK. Removals before 2005 were filed on paper. A company delisted before 2005 shows that on its first
   10-K cover from 2010, which is read. Because only the first cover of each kind is read in a stretch, a later 8-K
   cover cannot override the stretch's 10-K cover when the 8-K came first (second review of #1672). Where that 10-K
   is a break, the state stays unknown to the stretch's end: 143 stretches, in 20 of which the 8-K had shown the
   company listed. That case leans toward refusal. Not reading later covers also cuts the other way: a later cover
   that would show the company gone from its exchange, where no Form 25 is on EDGAR, is not read, and the state
   stays listed. **That case leans toward a wrong LISTED**, like limit 1 (third review of #1673).
6. **Misreads.** The hand checks (§3.7) found readings that can keep a company listed: Form 25 descriptions listing
   several classes, and a class written after its label. The fifth review of #1671 found another, clustered right
   after Form 25s where random samples barely reach: a cover's footnote about the delisting read as a common row on
   the delisting exchange. All are fixed. A cover may no longer re-list an exchange a removal dropped unless a new
   8-A12B (or 8-A12B/A) on it came in between (the state becomes unknown), and a cover that would read as listed
   but speaks of a delisting is a break. A
   sample of 30 first covers after a removal then found none in that direction. The 10-K audit found unreadable
   "None" tables that would have kept an earlier listing; an unreadable 10-K cover is now a break. The samples bound
   the rate only loosely (0 of 78, 0 of 30, and 1 of 96 10-K covers, a subsidiary under limit 3), so **this limit also leans the other way**, at a
   rate not measured beyond them. Misreads toward refusal remain, and are counted (§3.7).
7. **A registration counts from its acceptance, not from the first exchange trade** (sixth review of #1671). An
   event whose price request starts within days after the 8-A12B that made the state listed can include closes
   from before the first exchange trade. Most such companies are new listings with no closes before listing,
   which the universe refuses for too little history. **This one leans the other way.** The sixth review of #1671
   counted 55, 132 and 283 events whose price request starts within 3, 7 and 14 days of such a registration.

**Reported with every look:** the counts of events refused by venue status and reason.

**How the refusals count.** The operator's G3 ruling of 2026-12-11 ("Yes, all three") settles how venue refusals
count toward §5.4 rule 1. It is drafted as contract revision 9, §10.8 rule 4, and is not yet applied.
- **Provably not a member** (outside the universe, not an exclusion). This needs proof: an 8-K cover whose 12(b)
  table explicitly says "None" (or "N/A", "Not applicable"), or shows the common class only over the counter, with
  no listing or registration-change filing of any kind accepted after it and before the acceptance, however that
  filing was read, and no 10-K cover unless it says the same ("None", or OTC only) (`proof_not_listed`). An 8-A12B read as rights could still be the company's uplisting, and only
  one cover is read per stretch, so a later filing of any kind voids the proof.

  The cover must also not be stale. From the filings accepted before it, the venue state must not be LISTED, and no
  12(b) registration may be open at the cover (`open_registrations`):
  - an 8-A12B, a Form 10 (10-12B) or an 8-K12B opens one (a spin-off registers its common on a Form 10; fourth
    review of #1671);
  - one read as REG closes on a removal from its exchange; one whose exchange is not read closes on any removal;
  - a removal counts only from 10 days after it was filed, when a Form 25 takes effect, so a cover filed in between
    proves nothing, whether the listing was known from a registration or from an earlier cover;
  - a 15-12B closes every open registration, whatever class it names, but only from 90 days after it was filed.
    That a company deregistering a class under 12(b) has ended its exchange registration is an assumption; the
    15-12B's class is not read.

  A cover filed between a company's registration and its first day of trading often still says "None", and without
  this rule it would prove years of "not listed" (third and fourth reviews of #1671). The rule refuses some genuine
  OTC companies too: those delisted before every removal filed a Form 25 under the company's CIK. They become kind
  (a), the side the ruling asks for.

  This is stricter than NOT_LISTED, which leans toward "not listed" because for reading a close that is the safe
  side. None of these is proof:
  - a state emptied by a removal (the state may never have held a listing made before EDGAR, or a transfer's Form
    25 may have come first);
  - a cover with no row read as common;
  - an empty table.

  Foreign issuers' exchange registrations (Forms 20-FR12B and 40-FR12B) are not collected. Such an issuer rarely
  files an 8-K cover. Neither is the 8-K12G3, a successor's 12(g) registration (sixth review of #1671): it says
  nothing about an exchange.
- **Missing data** (counts as an exclusion): every other refusal, including a member the rule cannot show listed
  through its price request.

## 3. Retained evidence (measured 2026-12-08 and 2026-12-11, read only)

Window: obs_date 2026-01-01 .. 2026-11-25 only, outside the development and holdout windows. Prices
only, no outcomes, no D1 event, no acceptance or event table read.

**Forward boundary.** §3.1–§3.4 (measured 2026-12-08) read obs_dates to 2026-11-25; §3.6 (measured
2026-12-11) reads to 2026-11-19. Contract §5.2 starts the forward period at "the signing date". Read from
revision 8's signing (2026-12-08) or revision 7's (2026-11-26), no date read here is in it. Read from
revision 6's (2026-11-14), obs_dates 2026-11-16 .. 11-25 are. Only prices were read on those dates, with no
D1 event and no outcome; they are evidence about the vendor, not forward D1 observations. In §3.1–§3.4
every difference found is dated on or before 2026-09-24. In §3.6, differences fall as late as 2026-11-17
(CSBB, PINK/OTCD by Tiingo's venue today, not point-in-time), which is inside the forward period on the revision-6 reading.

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
| FX pairs, futures, OTC securities | all their keys | not exchange-listed common stock, so outside the exception (§2.4). The official-close argument does not apply to them. Under the operator's ruling of 2026-12-11, a D1 event of a company the venue rule (§2.9) does not show listed is refused, not read under the exception |

### 3.6 The named version itself (measured 2026-12-11)

Two checks of generation `g-55610e7331c3126c`, on its 2026 rows only (2026-01-01 .. 2026-11-19). No row dated
before 2026 is parsed: such lines are skipped on their first ten characters. No D1 event, acceptance,
universe row or outcome is read, and nothing is written into the store.

**(a) The generation's own adjustment** (`g15_vintage_ratio_check.py`, run 2026-12-11; its start and end times are not retained).
Every one of the 9,471 price files was re-hashed against `panel-manifest.json` (sha256 `6bc80fe5…6625ea`):
0 mismatches. 5,578 files have 2026 rows (1,150,804 rows, none blank). For each pair of consecutive rows the
adjusted ratio `adjClose_s / adjClose_{s−1}` is compared with what the as-traded closes give:

| Pair (s−1, s) in one file | pairs | adjusted = as-traded |
|---|---|---|
| no action at s | 1,138,726 | **all within 1e-12** |
| … before a later 2026 split in the same file | 38,420 | **all within 1e-12** |
| … before a later 2026 dividend only | 308,694 | all within 1e-12 |
| split at s (× split factor) | 385 | 378 within 1e-12; 6 within 1 %; 1 at 1.8 % |
| cash dividend at s (C / (P − dividend)) | 6,114 | 5,960 within 0.1 %; 131 within 1 %; 23 beyond 1 % (largest 97 %) |

The 38,420 pairs before a later split are the **measured split half of the invariance argument** (§2.3):
391 split ex-dates fell in the generation's 2026 rows (336 of them reverse splits), and the adjusted ratio of
every earlier no-action pair still equals the as-traded ratio. The dividend-day differences are Tiingo's own
factor. `g15_context.result.json` lists the 23 beyond 1 % with the row and the row before it: in 20 the
dividend is at least 10 % of the previous close (the four largest differences: 98 %, 85 %, 49 % and 84 % of
it; for example 13.56 on a previous close of 15.86), in the other 3 it is 1.1–6.2 %. Where the vendor's
adjusted ratio is not C / (P − dividend), the exception uses the vendor's (§2.3, "Action days").

**(b) The generation against the closes GRID held** (`g15_vintage_vs_held.sql`, `g15_vintage_vs_held_run.sh`,
`g15_vintage_vs_held_combine.py`; run 2026-12-11, times not retained). GRID's as-traded close series
`YF:<T>:close` (source TIINGO) for every ticker that a company with 2026 rows in the generation carries, joined
by ticker where exactly one company's traded life covers the date (750 keys ambiguous, 394 with no generation
row: excluded and counted). 2,726 tickers, 455,894 session keys compared; equal means within 1e-9 relative.

| GRID's first pull of the key | keys | GRID's value = generation's close |
|---|---|---|
| same evening (after O, at or before D) | 55,066 | **55,061**; 5 differ (≤ 6.6 %) |
| after D | 400,828 | **400,790**; 38 differ |

The value GRID held **at D** equals the generation's close on 55,061 of 55,066 same-evening keys
(99.991 %). The 5 that differ are on four companies (DYNR, FNMA, FMCC, CSBB; up to 6.6 %) whose listing
venue Tiingo gives today as PINK or OTCD (`g15_context.result.json`; that is today's venue, not a
point-in-time one). Of the 38 after-D differences, 1 is KPTI (0.0601 against 0.06, read as a rounding; Tiingo's venue today is NASDAQ, not a point-in-time venue, and the generation's KPTI file has only 4 bars, 2026-11-05 .. 11-10, `g15_context.result.json`) and **37 are
SUPN**:

- SUPN (Supernus Pharmaceuticals, permanent id US000000002711, last traded day 2026-11-04), 2026-09-10 ..
  10-30: the generation is 16.7–20.9 % above GRID's values (GRID 14.3–17.3 % below the generation), with
  different daily returns. GRID first pulled every one of its 2026-09-10 .. 11-05 SUPN keys at
  2026-11-06 02:45Z (`g15_context.sql`, `g15_context.result.tsv`), after the company's last traded day.
  The store's company list names a second company under the ticker, "Supernus, Inc." (US000000058141),
  flagged a depositary receipt and not included (`g15_context.result.json`); Tiingo's metadata for the
  ticker SUPN today names "Supernus, Inc.", NASDAQ, start 2014-12-29. A fresh read on 2026-12-11
  (`g15_supn_reread.py`, result JSON) shows Tiingo serves two histories for the same dates: by permanent id
  the generation's closes, by ticker GRID's. **Inference, not receipted:** GRID's ticker-keyed pull, made
  after the ticker passed to the second company, got that company's series, and the permanent-id file holds
  US000000002711's own closes. Nothing here checks either series against an exchange record. Both keys serve
  28.21 for 2026-11-04, the generation's last bar for the company, after a two-session gap and a −32.7 %
  step from 10-30; whether that bar is the company's own last trade or the other company's price is **not
  resolved**.

**Ended companies.** 696 companies with a file ended in 2026 by the receipt's cutoff (last traded day 2026-11-12 or
earlier). That cutoff is one session wider than the store's own ended rule (`ENDED_GAP_SESSIONS` = 5, which
needs 2026-11-11 or earlier); the receipt's docstring calls it the store's rule, which it is not exactly. The G3
store receipt (`g3_tiingo_store.result.json`) and the coverage manifest record 670 ended in 2026; how much of
the difference is this one session is not measured. 87 of
them were held by GRID under their ticker, and 52 for at least one of their last 40 traded days (1,639 keys).
Only SUPN (37 keys) and KPTI (1 key, read as a rounding) differ there.

The run read 457,038 keys. A first run 15 minutes earlier read 456,815 keys with the same disagreements (that count is from the
session's console, not a retained file): GRID's
store is live, so that count is an observation of the time it ran (§8 of the contract), and only the second run
is retained. A first form of the query, by obs_date month, hit its 600 s statement timeout on January under a
load average of 27, and no output was kept; the SQL file records both.

Exclusions in (b): 750 keys whose ticker more than one company's traded life covers on that date, and 394
keys with no generation row on that date (no file for that company, or the date outside its traded life), are
not compared. No GRID ticker was without a company in the store, because the series list was built from the
store's own tickers.

**Which file produced which result.** (a) `g15_vintage_ratio_check.py` → `g15_vintage_ratio_check.result.json`;
(b) `g15_vintage_vs_held.sql` run by `g15_vintage_vs_held_run.sh` into `g15_vintage_vs_held_combine.py` →
`g15_vintage_vs_held.result.json`; `g15_supn_reread.py` → `g15_supn_reread.result.json`; `g15_context.py` →
`g15_context.result.json` (its `asked_at` is 2026-12-11 20:43:54Z) and `g15_context.sql` →
`g15_context.result.tsv` (run the same evening; its time is not retained), both after
the review of #1645. The sha256 of every one of these files is in the draft closure's `retained_evidence`;
the result files do not carry their scripts' hashes themselves. Every run was made from a temporary
directory on the store's host, removed afterwards with its intermediate files (the runner's `batch.*`
series lists included); nothing was written into the store.

What (a) and (b) show: the generation's adjusted ratios are its as-traded ratios except on action days, and
its 2026 closes equal GRID's held closes on 455,851 of 455,894 keys. Of the keys GRID held at D (same
evening), 55,061 of 55,066 agree; the other 5 are on names Tiingo lists today as PINK/OTCD (today's venue,
not point-in-time). The after-D differences are KPTI (one key, read as a rounding) and SUPN (37 keys; attributed, by
inference, to a ticker GRID pulled after the company's last traded day, §3.6(b)). They do not show anything about the generation's 2012–2025 rows (§2.8).

### 3.7 Listing venue receipt (measured 2026-12-11, 10-K covers added 2026-12-12)

Receipt: `docs/research/d0-receipts/g15_venue.result.json`, rule `d1-g15-venue-rule-v1`, from three stages, all free
and read-only EDGAR:

- `g15_venue_filings.py` lists every G2 filer's listing, removal and registration-change filings, its 8-Ks from
  2019-05-02 and its 10-Ks and 10-KTs from 2010, from the EDGAR submissions index;
- `g15_venue_fetch.py` reads the documents with GRID's SEC client and User-Agent, at half the SEC's request rate;
- `g15_venue_receipt.py` parses them, checking each document's sha256 against the fetch manifest, and applies the
  rule at every D1 event, with the four sources and again with the three of v0.

No price, volume, universe row or outcome is read. The run's code revision, input hashes and the pinned calendar are
in `inputs`. The parsed evidence of every CIK is kept as `venue_evidence.jsonl.gz` (sha256 `ca7e110d…bb06`, 17,029
CIKs), the input of the G3 refusal measurement (contract revision 9 draft, §10.8 rules 4 and 5).

**Documents read:** 12,740 8-A12B and 2,099 8-A12B/A; 1,624 Form 25 and 10 25/A; 9,407 25-NSE and 164 25-NSE/A;
16,320 8-K covers; 22,253 10-K and 45 10-KT covers (the first of each kind in each stretch, from 2010). Not
readable: 74 8-A12B documents not found on EDGAR, and 4 8-A12B and 311 Form 25 on paper. Each of those is a break.
Every planned 10-K cover was read (two failed once on a server error and were read on the retry). Not read, by
the operator's condition: 19,062 10-K/A and 89 10-KT/A in the same histories. Stage 1 read all 19,437 of G2's
stored EDGAR histories. G2's manifest lists 19,437, all `OK` (checked read-only on 2026-12-11), so no older page of
a filer's history is missing (review of #1671, note 11).

**8-K cover readings** (one changed from v0, limit 1): 9,428 covers name an exchange for the common class, and 105 more would
but speak of a delisting (a break). 2,252 say "None" (or "N/A", "Not applicable") and 326 show the common only over
the counter. Only these two readings, on an 8-K cover, can prove a company unlisted, and only under the further
conditions of §2.9. Two more readings are not listed but prove nothing: 548 empty tables (labels only, or the
heading straight before the next section) and 819 tables with rows but none read as common. 2,842 more have no
readable table and leave the state as it was.

**10-K cover readings** (22,298):
- 12,164 name an exchange for the common class, 511 of them by the one-exchange rule (§2.9);
- 7,050 say "None", 228 show the common only over the counter, 157 are empty and 1,022 have no row read as common;
  each of these sets the state to not listed;
- 20 are breaks for what they say: 18 speak of a delisting, and 2 show a common class on an exchange and an OTC
  venue;
- 1,657 are breaks because they cannot be read: 940 tables unreadable, 18 with a class title unreadable, 698 10-Ks
  with no 12(b) table, and 1 table with no end.

Each evidence line keeps its form and accession, so every reading can be traced to its document.

**Events proven unlisted at the acceptance** (`proof_not_listed` for every filer: a proving 8-K cover, nothing
listed or registered open before it, no listing filing of any kind after it, and no 10-K cover after it that reads
otherwise: `proven_not_listed_at_acceptance`). All are in the holdout, because 8-K covers are read from 2019-05-02
and these are counts only:
- 7,827 single-filer events by a "None" cover;
- 1,279 by an OTC-only cover;
- 514 co-registrant events.

The 10-K source moved 282 single-filer events (251 and 31) and 15 co-registrant events back to kind (a): a later
10-K cover read some other way. Before that, the stale-cover rule had moved 2,158 single-filer events back to kind
(a) in the reviews of #1671. Of the 2,578 proving covers in the evidence, 281 prove nothing at their own acceptance
(266 with three sources). Each follows a listed state, or a registration still open at the cover, or a removal not
yet in effect.

These are the candidates for kind (b). The G3 measurement decides each against the universe.

**Events** (single-filer D1 events; the 417,870 D1 events also include 9,219 co-registrant events, reported
separately). Four sources, with the three of v0 (#1671) in brackets. These and the counts below are #1672's
evidence (`33f0ee85…706066`), which the sealed G3 runs read; the counts after the units fix are in its entry below.

| Window | Family | LISTED | UNKNOWN (refused) | NOT_LISTED (refused) |
|---|---|---:|---:|---:|
| development 2012–2018 | D1-F1 | 94,416 (39,390) | 10,333 (84,309) | 19,796 (846) |
| development 2012–2018 | D1-F2 | 43,151 (21,724) | 11,625 (61,148) | 29,601 (1,505) |
| holdout 2019–2025 | D1-F1 | 105,245 (93,278) | 5,418 (20,958) | 11,351 (7,778) |
| holdout 2019–2025 | D1-F2 | 51,781 (47,566) | 7,296 (17,657) | 18,638 (12,492) |

These are counts of event membership only. No holdout price, return or outcome was read to make them.

**What the fourth source moved** (`single_filer_three_to_four_sources`, three sources → four):

| Window | UNKNOWN → LISTED | UNKNOWN → NOT_LISTED | LISTED → NOT_LISTED | LISTED → UNKNOWN | NOT_LISTED → LISTED | NOT_LISTED → UNKNOWN |
|---|---:|---:|---:|---:|---:|---:|
| development | 82,820 | 44,175 | 3,652 | 2,855 | 140 | 641 |
| holdout | 17,266 | 10,482 | 1,478 | 1,336 | 1,730 | 511 |

- **Into LISTED.** Most are companies listed before EDGAR, which no v0 source showed listed until their first 2019
  cover. The 1,870 events from NOT_LISTED are companies that a later 10-K shows listed: an uplisting whose 8-A12B
  came before an 8-K cover still saying "None", an exchange transfer (VEREIT and HomeTrust moved to the NYSE), or an
  8-K table read conservatively (a SPAC's units) followed by a 10-K with a plain common row. A check of the covers
  behind them, before the parser was frozen, found SPAC tables read by the one-exchange rule against the row
  reader's reading; that was fixed (§2.9). The review of #1672 found the same with a decimal par value ("par value
  $0.0001 per share, included as part of the units"); its fix moved 63 holdout events back to NOT_LISTED.
- **Out of LISTED.** 6,507 development and 2,814 holdout events leave LISTED. A 10-K cover saying "None" after an
  old 8-A12B (a delisting whose Form 25 is not on EDGAR, such as a removal before 2005 filed on paper) makes them
  NOT_LISTED. An unreadable 10-K cover makes them UNKNOWN.
- **The break rule's cost.** 2,841 development and 1,242 holdout events would be LISTED if an unreadable 10-K cover
  left the state as it was (`refused_only_because_a_silent_10k_cover_breaks`). They are refused under the operator's
  words.
- **What is left refused.** In the development window, 5,304 UNKNOWN events have no listing evidence before the
  window, against 116,500 with three sources. 16,142 more were unknown at the window start, after a break or an
  unreadable 10-K. Of the LISTED events, 131,792 development and 155,844 holdout rest on a cover (8-K or 10-K), and
  5,775 and 1,182 on an 8-A12B.
- Most NOT_LISTED events are companies whose cover shows no exchange-listed common class: OTC, "None", or no 12(b)
  class at all.

**Named companies** (`named_companies`, every non-NONE filing):

| Company | Filings |
|---|---|
| SUPN | 8-A12B Nasdaq 2012-04-20; 10-K cover Nasdaq 2013-03-15; 8-K cover Nasdaq 2019-05-07; 25 from Nasdaq 2026-11-02 |
| KPTI | 8-A12B Nasdaq 2013-11-01; 10-K cover Nasdaq 2014-03-21; 8-K cover Nasdaq 2019-05-09 |
| FNMA, FMCC | NYSE registration 2008; 10-K cover NYSE 2010-02; break 2010-06 (a 25 not read as common); 10-K cover "None" 2011-02; covers with no exchange from 2019 |
| CSBB | 10-K cover "None" 2010-03-26; 8-K cover OTC only 2019-07-23 |
| DYNR | 10-K with no 12(b) table, 2010-03-31 (a break); nothing else |

So the rule keeps SUPN and KPTI inside their listed lives. It refuses FNMA and FMCC from February 2011 and CSBB from
March 2010 as not listed (v0: from 2019), and DYNR as unknown. This is the filing record behind the §2.4 statements about them; Tiingo's venue today is not
used.

**Hand checks.** Parsed documents were drawn in eight seeded samples, each excluding the documents of the samples
before it. The first four are drawn per form and kind: `audit_sample` (12 each), then `second_audit_sample`,
`first_validation_sample` and `validation_sample` (6 each), the last of which also splits 8-K covers by reading. The
fifth, `proof_sample`, draws 20 from each proving cover reading, and the sixth, `after_removal_sample`, 30 first
covers after a removal. These six draw from the three v0 sources only, so they are the same documents as in #1671
(checked: identical in both receipts). The last two are 10-K covers, drawn per form, kind and reading:
`annual_audit_sample` (6 each) and `annual_validation_sample` (8 each).

- **First three samples.** Read against the documents and used to find defects. The third was drawn as the
  validation sample for #1671's first head. Its record is `g15_venue_first_validation.handcheck.json`: 55 of 60
  agree, 4 conservative, 1 wrong. That wrong reading, and the review of #1671, led to more fixes, so it is now an
  audit sample. The samples found:
  - 8-A12B headings this parser did not know ("Securities registered pursuant to", "to be registered under", a
    table with no heading);
  - "None" tables and rights tables with no exchange, which were read as breaks;
  - Form 25 descriptions that list several classes with common stock among them ("Common Stock, $0.0001 par value
    Warrants to purchase common stock"). These were read as not common, so removals were missed;
  - a Form 25 labelled "Exact name of registrant", and one whose exchange stands on its own line above "(Name of
    Exchange ...)";
  - a Form 25 class written after its label ("Description of class of securities: Common Stock"). This was read as
    another class, so a removal was missed;
  - Swiss "registered shares" and Canadian restricted voting shares, which are common equity;
  - "NYSE-MKT" with a hyphen;
  - a preferred-class Form 25 with an unreadable exchange line;
  - 8-K covers laid out by column, a warrant row with no exchange, and "None"/"N/A" covers under label variants.

  Each fix has a test in `tests/test_d1_listing_venue.py`. After the fixes, 25-NSE removals of a common class went
  from 4,196 to 5,077.
- **Validation sample.** Drawn after every fix, and hand-checked without changing the parser:
  `docs/research/d0-receipts/g15_venue_validation.handcheck.json`, with a verdict for every document.
  - **63 of 78 agree.**
  - **15 are conservative:** the reading leans toward refusal. Examples are a column-laid table, an exchange named
    in two parts ("NASDAQ OMX PHLX"), a SPAC's "Class A shares included as part of the units", a REIT's "shares of
    beneficial interest", and an unrecognised cover heading.
  - **None is wrong** in either direction. None keeps a company listed against its documents, and none proves one
    unlisted.
  - All 12 documents in the two proving cover readings (says "None"; common on OTC only) agree. The second review of
    #1671 then split empty tables out of "says none". Two of those 12 are empty tables, and they no longer prove
    anything (`final_parser` in the file). The other 10 are still proving readings.
- **After-removal sample.** 30 of the first 8-K covers each company filed after a removal, any reading, drawn after
  the fifth review's fixes and hand-checked with the parser frozen: `g15_venue_after_removal.handcheck.json`. **28
  agree, 2 conservative** (a SPAC's common read as another class), **none wrong.**
- **Proof sample.** 40 more proving covers, 20 per reading, drawn after the last fix and hand-checked with the parser
  frozen: `g15_venue_proof.handcheck.json`. **40 of 40 read as written:** each table says "None", "N/A" or "Not
  applicable", or shows the common class only on an OTC venue. Reading the table is not the whole proof. One of the
  40 (filed the same day as the company's Nasdaq 8-A12B) was stale, as the third review of #1671 found. Under the
  stale-cover rule 5 of the 40 prove nothing (`final_rule` in the file), and that one is among them. In the
  validation sample, 3 of the 10 remaining proving covers prove nothing under the rule.

- **10-K audit sample.** 81 covers from the first full run, read to find defects:
  `g15_venue_annual_audit.handcheck.json`. 66 agree, 10 conservative, and 5 missed: tables saying "None" in a form
  the reader did not know, which the parser of that run left as unread (so an earlier listing could carry past
  them). The check led to the break rule for unreadable 10-K covers, table end markers and a length cap (one table
  ran into the annual report and read "suspended" as a delisting), and the SPAC fix to the one-exchange rule. The
  final receipt draws its own audit sample from its own readings, so its documents can differ from these 81.
- **10-K validation sample.** 96 covers, up to 8 per form, kind and reading, drawn after the parser was frozen and
  hand-checked: `g15_venue_annual_validation.handcheck.json`. The review of #1672 led to one more fix (the SPAC rule
  with a decimal par value). It moved 20 documents of the seeded draw; those were hand-checked at the new revision,
  and the 76 kept read the same. **77 agree, 18 conservative, 1 wrong.** The wrong one is a utility subsidiary on a
  joint 10-K, read as on the NYSE by its parent's common row (limit 3). The conservative ones are SPAC and ADS classes not read as common, tables rendered out of order or
  under the 12(g) heading (a listed company read as not listed or unknown), two exchanges in a column layout, and
  "None" tables behind unknown labels (read as breaks). 11 of the 96 were also in the first run's audit sample,
  because that sample was drawn from another run. On the other 85: 67 agree, 17 conservative, 1 wrong. No other 10-K
  reading in the sample names an exchange the filer's common is not on. The two reviews of #1672 hand-checked 61
  and 43 more 10-K covers of their own draws and found the same kind only: five co-registrant subsidiaries. The
  second also found two conservative kinds: a table whose labels print under the values, with its heading lost,
  reads as empty (5 of the 157 empty readings; DigitalGlobe, a NYSE company, read as not listed), and a footnote
  about leaving one exchange breaks a cover whose common stays on another (Caterpillar). The "20 documents" moved
  by the late fix are 21 (CIK, accession) pairs: one joint 10-KT came back under another CIK.

  Zero misreads still allows some rate for a given kind of misread. The 95 % upper bound for 0 in 78 is about 4.6 %.
  For the 50 proving readings it is about 7 %, and for 1 wrong in the 96 10-K covers about 5.7 %. These measure the reader, not events, and the reviewer weighs them.

- **Units fix (the second review of #1674, 2026-12-22).** That review hand-read the G3 refusal receipt's sample of
  members refused as not listed (2012–2018) and found nearly all listed. Traced on the evidence above, the readings
  that made them so are of two kinds. (1) The reader did not know other names of common equity: a partnership's
  "Common Units representing limited partner interests", a trust's "Shares (or Units) of Beneficial Interest", an
  LLC's "Shares representing limited liability company interests", a Swiss or Cayman company's bare "Shares",
  "Capital Stock". A 10-K or 8-K cover then read "no class read as common" (not listed), an 8-A12B registered
  nothing, and a Form 25 removed nothing. (2) The rest of an exchange's name ("LLC", ", Inc.") read as a row of its
  own, so a table laid out by column was not seen as one (FHN). Both are readings, not rule text: the contract says a
  title of listed common equity can be misread as another class. The fix (`classify_title`, `_EXCHANGE_TAIL`) reads
  them; an MLP's subordinated units, preferred units, a SPAC's or a fund's bare "Units", depositary shares and
  exchangeable shares stay another class. Receipts: `g15_venue_units_fix.{py,result.json}` (every changed reading
  and every event's status before and after), `g15_venue_units_audit.handcheck.json` (57 changed readings, seed
  20261222: 38 agree, 17 conservative, 2 wrong, both fixed before the next draw: subordinated units, and a fund name
  after "per share"), `g15_venue_units_validation.handcheck.json` (53, seed 20261223, parser frozen: **39 agree, 14
  conservative, 0 wrong**) and `g15_venue_units_reread.handcheck.json` (the 22 documents of the earlier samples
  whose reading moved: 19 agree, 3 conservative). The earlier samples keep their documents as drawn
  (`g15_venue_receipt.py`'s third argument), each with its reading now. 1,653 documents read differently; 6,716
  development single-filer events move from not listed to listed and 289 from unknown, 11 move the other way. In
  the holdout, 168 events become proven unlisted (kind (b): partnerships and trusts whose removal is now read, then
  a cover saying "None" or OTC only) and 5 stop being proven.

  Not fixed, because the rule text reads them as written: a 10-K cover whose 12(b) table says "None" while the
  common sits under 12(g). Many Nasdaq companies kept that cover for years after Nasdaq became an exchange in 2006
  (XRAY, DLTR, JBHT, LQDT). An OTC company's cover reads the same, so the cover cannot tell them apart. Only the
  first 10-K of a stretch is read, so the 2010 cover holds until the next listing filing. On #1672's evidence, these
  covers are the last state-moving filing for 36,280 of the 49,397 development single-filer events read not
  listed. For 1,183 of them the 12(g) section itself names an exchange (ALKS: the table sits under the wrong heading).
  Reading those, or a later 10-K, would change the rule text (revision 9).

  Effect on the sealed G3 run (`g15_venue_units_g3_effect.{py,result.json}`, from run 2's development classes; the
  sealed receipts are not changed): 491 development D1-F1 single-filer members and 323 D1-F2 go from a venue
  exclusion to read, and none the other way. The development refusal rates would be 69.3 % (sealed 70.0 %) and
  85.1 % (85.6 %). No co-registrant event moves when every filer CIK is read, and no development event's kind (b)
  proof can change (8-K covers start in 2019). Every D1 family stays HOLD under §5.4 rule 1.

  Single filers after the fix (`g15_venue.result.json` at this revision; #1672's counts in brackets):

  | Window | Family | LISTED | UNKNOWN (refused) | NOT_LISTED (refused) |
  |---|---|---:|---:|---:|
  | development 2012–2018 | D1-F1 | 98,810 (94,416) | 10,229 (10,333) | 15,506 (19,796) |
  | development 2012–2018 | D1-F2 | 45,751 (43,151) | 11,597 (11,625) | 27,029 (29,601) |
  | holdout 2019–2025 | D1-F1 | 107,610 (105,245) | 5,608 (5,418) | 8,796 (11,351) |
  | holdout 2019–2025 | D1-F2 | 52,815 (51,781) | 7,445 (7,296) | 17,455 (18,638) |

  Holdout events proven not listed (kind (b)): 9,783 (9,620). The named companies read as before.

## 4. What closing G15 needs

1. A source review of this document, the receipts and the draft closure at an exact head, by the
   independent reviewer of contract §10.7 (fresh context, none of this work authored; it records its own
   session id and the exact head, and that its id is not among the authors'). **An Agent-tool subagent does
   not qualify for this:** it runs inside the session that started it and reports that session's id (review
   of #1645). Such a review is a source review. The qualifying review is a separately started Claude Code
   session with its own id.
2. **Qualification is the reviewer's act, not the owner's.** If it accepts, the reviewer sets
   `qualified: true`, `qualified_by: "reviewer"`, `state: "CLOSED"` and `closed_at` in a copy of the
   draft closure evidence, and records `reviewed_draft_sha256` (the sha256 of the exact draft bytes
   reviewed). Nothing else may change: the frozen G15 check validates shape only, so content is bound by a
   test. The reviewer commits the exact draft bytes they reviewed as
   `docs/research/d0-receipts/g15_closure.reviewed-draft.json`, and the manifest's G15 entry gets the
   typed closure (`gap_closure_errors`). The qualifying review, as posted where the work lives, quotes
   `reviewed_draft_sha256`, so the anchor exists outside the files it binds (review of #1587, note 2).
   Once that closure exists,
   `tests/test_d0_g15_closure_draft.py` loads its evidence and requires that the reviewed-draft file's
   sha256 equals `reviewed_draft_sha256` and that the closed copy equals those bytes everywhere except
   the reviewer's fields (`closed_copy_errors`). It never compares with the working-tree draft, so editing
   the draft and the closed copy together cannot pass. The verifier chronology then applies: G15
   `closed_at` ≤ coverage `measured_at` ≤ reviewer `signed_at` ≤ admission. Under §10.7 rule 2 the
   qualifying commit is the reviewer's own work, so a different reviewer reviews it before it merges.
3. **What the reviewer rules on when qualifying**, so the ruling is written down: whether 2026 evidence about
   the vendor (§3), with the forbidden claims (§2.6) and the lapse rule (§2.7), is enough to read 2012–2025 price
   ratios under this exception.
4. **Settled by the operator on 2026-12-11** ("go with both recommendations", #1129):
   - **§5.4 and §8 beside §5.1. Decided by the operator.** Revisions 1 and 2 left this to the reviewer's
     reading. §5.4 says "only results whose every input has clocks 2, 3 and 4 shown at or before D enter this
     table". §8 needs a first-availability receipt and a durable-visibility status other than `UNPROVEN`. §5.1
     says a result on `PROXY_EOD_BY_DEADLINE` "cannot satisfy" any admission (§8).

     The operator decided that, for price-only closes, a qualified G15's checks stand in place of the clock-2
     and clock-4 receipts. Those checks are the pinned generation snapshot, the per-request window fence and the
     agreement checks. Clocks 2–4 stay unknown and are reported as unknown.

     This is a change to the contract's text, so it takes effect as **contract revision 9**
     (`docs/research/d0-contract-revision-9-draft.json`, with `d0-contract-revision-9-draft.md`; its test,
     first `tests/test_d0_contract_revision9_draft.py`, is now `tests/test_d0_contract_revision9.py`). Applying it
     needed two things, in either order:
     - the operator's SSH signature of `docs/research/d0-contract-revision-9.statement`, which names the draft
       by its sha256;
     - an ACCEPT of the draft by an independent reviewer session (§10.7).

     Only then does the research owner apply the draft and re-pin the body hash. Until it is applied, a
     qualified G15 would still face §5.4 and §8 as written.

     **Applied 2026-12-12.** The operator signed the statement, an independent reviewer session accepted the draft
     at `a2f5392f` (ACCEPT_WITH_NOTES), and the research owner applied it. The fills and pins are recorded in
     `docs/research/d0-contract-revision-9.applied.json`, and the signed revision's test is
     `tests/test_d0_contract_revision9.py`. The G15 closure draft now names contract revision 9.

     Even after it is applied, the admission code (`d0_admission.input_errors`, the G14 verifier) needs its own
     reviewed change to recognise a price input read under the exception. Until then no D1 price input is
     `ADMITTED`.
   - **OTC scope. Decided by the operator:** not widened. The venue rule (§2.9) refuses every event whose
     company it does not show listed. Contract revision 9 also writes this into §5.1's universe line.
5. **Open before qualification:**
   - **Last bars of ended companies.** These are report-only in this draft (§2.7, §2.8), because an input
     exclusion would select on the company's future end. **The reviewer** may require an exclusion instead.
   - **Annual-report covers. Decided by the operator** ("Yes, add 10-K covers"): the 10-K cover's 12(b) table is a
     fourth source from 2010 (§2.9), with its receipt and hand checks (§3.7). It is in the revision 9 draft.
   - **The venue rule's limits** (§2.9). The reviewer checks the rule, its hand-checked samples and the validation
     result (§3.7). Five limits lean toward a wrong LISTED: suspension before a Form 25 is filed (limit 1), later covers not read (limit 5), a
     subsidiary read on its parent's row (limit 3), a registration counted before the first trade (limit 7), and misreads
     at a rate the validation sample bounds only loosely (limit 6). **The reviewer** decides whether they are acceptable as
     reported or need a further source or check.
6. **Not G15's to settle.** The other D1 inputs keep their own gates: clock 4 of `sec.edgar.8k_acceptance`,
   `tiingo.eod_incl_delisted` (as a volume and universe input) and `universe.liquid_us_equity_pit`, and
   the G3 rulings of 2026-12-11 on universe refusals under §5.4 rule 1 and on identity look-ahead (contract
   revision 9 draft, §10.8 rules 4 and 5; measured by `analysis/d1_universe_refusals.py` after it is reviewed). G14 admission and the operator's signature stand.
7. Nothing in this PR does step 2. The draft's `qualified` is `false` and its state is `DRAFT`.
