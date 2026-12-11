# G15: D1 price-only availability exception, v0 (DRAFT, not qualified)

| Field | Value |
|---|---|
| Gap | G15, contract `d0-contract-v0` revision 8, §5.1 and §9 (issue #1129) |
| Status | **DRAFT, revision 2 (2026-12-11).** Proposed by the research owner. Not qualified, not CLOSED. Only the reviewer qualifies it (`qualified_by: reviewer`, `FROZEN_SPEC['g15_closure']` in `analysis/d0_admission.py`). Revision 2 names the version as the sealed Tiingo store registered with G3 (§2.2) and adds two checks of that version (§3.6) |
| Research owner | Claude |
| Reviewer | the independent reviewer of contract §10.7 (revision 8, owner-signed 2026-12-08): a Claude Code session started with fresh context that authored none of this work. It reviews and, if it accepts, qualifies the exception (§4). Revision 1 of this draft was reviewed on #1584 and #1587 by fresh-Claude reviews that recorded no session id and called themselves source reviews; they do not meet §10.7 for qualification |
| Closure evidence (draft) | `docs/research/d0-receipts/g15_closure.draft.json`, schema `d0-gap-closure/1`, `qualified: false` |
| Retained evidence | in `docs/research/d0-receipts/`: `g15_tiingo_refetch.{py,result.json}`; `g15_tiingo_refetch_stored.{py,result.json}`; `g15_tiingo_repull_changed.{sql,result.jsonl}`; `g15_tiingo_same_evening.{sql,result.json}` with `g15_tiingo_same_evening_run.sh` and `g15_tiingo_same_evening_combine.py`; `g15_tiingo_before_close_symbols.{sql,result.json}`; the named version's checks (§3.6): `g15_vintage_ratio_check.{py,result.json}` and `g15_vintage_vs_held.sql` with `g15_vintage_vs_held_run.sh`, `g15_vintage_vs_held_combine.py` and `g15_vintage_vs_held.result.json`; `g15_supn_reread.{py,result.json}`; `g15_context.{py,sql,result.json,result.tsv}`. The input rule's code: `analysis/d1_price_snapshot.py` with `tests/test_d1_price_snapshot.py`. Hashes in the draft closure, which also pins this document, so any edit here means re-hashing the draft |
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

Scope (the exception's own): exchange-listed US common stocks with an official closing auction. Whether that
is the whole D1 universe of contract §5.1 ("US-listed") is a reading left open in §4; G3 has no venue rule (§2.8). FX
pairs, futures and OTC securities are outside it. Measured in 2026 (§3): of 79,867 stored exchange-listed
closes re-read today, 3 differ, all one ticker (SGML, a reused ticker served another company's prices in one
vendor episode, since corrected); every other revision found in §3.1–§3.4 fell on OTC securities or FX pairs.
The check of the named generation (§3.6) adds two differences on names Tiingo lists today on an exchange: KPTI (0.0601 against 0.06, read as a rounding; Tiingo's venue today is NASDAQ, not a point-in-time venue, and the generation's KPTI file has only 4 bars, 2026-11-05 .. 11-10, `g15_context.result.json`),
and SUPN (37 keys pulled after D, attributed by inference to a ticker reuse).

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
   receipt must still be at or before D (§5.1). This exception covers history only;
8. that a close of a company trading **over the counter** at the event is covered as an official exchange
   close, or that a company's **last bar** in the generation is its own last trade (§2.8, §4).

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
  or split ex-date after P₋₁ and at or before day 0, and the number whose day 0 is the company's last bar
  in the generation.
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
  shares wherever they trade, names Tiingo lists today as PINK or OTCD included (FNMA, FMCC, CSBB, DYNR in
§3.6). The exception covers
  exchange-listed closes only (§2.4), and G3's universe has no listing-venue rule. GRID holds no
  point-in-time venue: `security_master` has no venue column, and Tiingo's company list has none. How many
  D1 members traded OTC at their event is **not measured** (§4).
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
| FX pairs, futures, OTC securities | all their keys | not exchange-listed common stock, outside the D1 universe; the official-close argument (§2.4) does not apply to them |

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
3. **What the reviewer rules on when qualifying**, so the ruling is written down:
   - whether 2026 evidence about the vendor (§3), with the forbidden claims (§2.6) and the lapse rule
     (§2.7), is enough to read 2012–2025 price ratios under this exception;
   - how contract §5.4's sentence "only results whose every input has clocks 2, 3 and 4 shown at or before
     D enter this table" reads beside §5.1, which names a qualified G15 exception as "the only route to a
     judged historical D1 result". This draft reads §5.1 as the exception to §5.4 for the price inputs only.
     If the reviewer reads §5.4 as barring any judged historical result whose price clocks stay unknown, a
     qualified G15 cannot produce a §5.4 verdict, and only a contract revision (owner-signed, on the
     operator's word) could change that; this draft does not decide it;
   - the same question under contract §8: admission needs a first-availability receipt and, where clock 4
     applies, a durable-visibility status other than `UNPROVEN`, and §5.1 says a result on
     `PROXY_EOD_BY_DEADLINE` "cannot satisfy" any admission (§8). This exception establishes neither clock 2
     nor clock 4 for historical closes, so the reviewer rules whether a qualified G15 result can be admitted
     under §8 or stays a §5.4 verdict only; this draft does not decide it.
4. **Open before qualification (revision 2 does not settle these):**
   - **OTC members (scope).** The exception covers exchange-listed closes (§2.4); the G3 universe can hold
     companies that traded OTC at the event, and no point-in-time venue source exists in GRID (§2.8). Either
     the exception is widened to OTC closes, whose 2026 revisions were larger (§3.1–§3.4, up to 25 %), or
     a venue rule and its source are named before qualification. Whether "US-listed" in contract §5.1
     already excludes OTC names is a reading for the reviewer; adding a venue source or rule is the research
     owner's proposal, and any change to §5.1 itself is a contract revision on the operator's word.
   - **Last bars of ended companies.** Report-only in this draft (§2.7, §2.8: an input exclusion would select
     on the company's future end). The reviewer may require an exclusion instead.
   - **The rulings in step 3** (§5.4 and §8 beside §5.1).
5. **Not G15's to settle.** The other D1 inputs keep their own gates: clock 4 of `sec.edgar.8k_acceptance`,
   `tiingo.eod_incl_delisted` (as a volume and universe input) and `universe.liquid_us_equity_pit`, and
   the open rulings on universe refusals under §5.4 rule 1 and on the identity rules' use of later data
   (manifest hypotheses D1-F1 and D1-F2). G14 admission and the operator's signature stand.
6. Nothing in this PR does step 2. The draft's `qualified` is `false` and its state is `DRAFT`.
