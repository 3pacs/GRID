# Forward D1: the receipt producers, v0 (built and tested; not run)

| | |
|---|---|
| Issue | #1129 (D0 research contract), track D1, forward window |
| Contract | revision 10, §10.9 (signed and applied in #1694, body pin `abf712c4`); rules 3, 4, 8 and 9 |
| Design | `docs/research/d1-forward-visibility-receipts-v0.md` (the stores, receipts and replay rule); the tables are live in griddb through migration `d1_forward_receipts_20261212` (#1690) |
| Plan | `docs/research/d1-forward-readiness-plan-v0.md` §5, steps 3, 4 and 5 |
| Status | **Source and tests only.** No timer is installed and no producer has run against griddb. Each producer's timer (plan §6 items 4–6), its reviewer qualification (§10.7) and the burn-in (item 9) are separate approvals. |

This file is the producers' review notes: what each producer stores, how it fails, and how the four edge cases left open by the revision 10 review (#1693, note 1) are settled without changing the contract text.

## 1. The common write path (`ingestion/d1_forward/store.py`)

- **Role.** Every write runs as `grid_d1_writer`, which holds only `SELECT, INSERT` on the four tables. The host, port and database are the service's `DB_*`. The password is `GRID_D1_WRITER_PASSWORD`, set by the operator; the code never prints it, and the URL's text masks it. Each write transaction first checks `current_user` and refuses any other role, and a writer role that is a superuser, can create roles or bypasses row-level security. No producer has a statement that alters a table, a trigger or a grant.
- **Rows.** `INSERT ... ON CONFLICT DO NOTHING`. The row hash is computed by `analysis.d1_visibility.row_sha256`, never taken from the caller. For a snapshot, the store checks that `body_sha256` hashes the uncompressed body. Every row comes back with its `row_id` and the database-stamped `stored_at`, new or already stored.
- **Clock 3.** `retrieved_at` is read from the database clock just after the last response a row rests on arrived. It is a later, honest bound on the arrival. It can never be after `stored_at` through host clock skew.
- **Receipts.** After a chunk's transaction commits, a new transaction holds one `INSERT ... SELECT` receipt per key the chunk wrote, as its first and only write. Each run starts with a sweep that receipts every key with a row no receipt has seen.
- **Run records.** `GRID_D1_RUN_DIR/<producer>/runs-<New York date>.jsonl` is append-only and hash-chained (`verify_chain`). One lock per producer stops two runs at once. It records:
  - each run's start and end on the database clock, and its producer version;
  - the sha256 of every source file the producer runs, and the checkout revision;
  - every stored row with its `stored_at`;
  - every receipt with its `visible_by` and seen rows;
  - every failure, with its stage and reason.

  So a late input, a failed capture or a postponed look can be audited from the records and the stores together. The records live in files because the four tables are the only D1 tables, and the writer cannot create another. A run-record table would be its own migration and approval.

## 2. Producer 1: the forward EDGAR 8-K collector (`ingestion/d1_forward/edgar_collector.py`)

**Stores** into `d1_edgar_filings`, from every filer:
- every 8-K and 8-K/A;
- every form the listing-venue rule reads: 8-A12B, Form 25 and 25-NSE, 10-12B, 8-K12B, 15-12B, 10-K and 10-KT, and their amendments.

| Column | Source |
|---|---|
| `acceptance_utc` (clock 2) | `<ACCEPTANCE-DATETIME>` of the SGML header, New York wall time |
| `form`, `items` | `<TYPE>`, and `<ITEMS>` for an 8-K or 8-K/A (null for other forms). An Item that is not an EDGAR item number refuses the filing. |
| `filer_ciks` | the `FILER` and `SUBJECT COMPANY` blocks. `FILED BY`, such as an exchange filing a 25-NSE, is not a filer of the issuer's security. |
| `filer_sic` | each filer's own `STANDARD INDUSTRIAL CLASSIFICATION: … [NNNN]` line in EDGAR's text rendering of the header. The code is zero-padded to four digits. It is null when the block has no such line or the code is not one to four digits (design §9). The rendered filers must be the SGML header's filers. |
| `cover_12b` | the venue rule's reading of the primary document: `{"rule", "kind", "exchanges", "reason"}`, exactly as `analysis/d1_listing_venue.py` reads it, with the historical evidence stage's handling of a missing or paper document. 10-12B, 8-K12B and 15-12B are BREAK by form. It is null for 8-K/A, 10-K/A and 10-KT/A, which the rule never reads. |
| `body_sha256`, `source_url` | the index-headers bytes followed by the document's bytes; the index-headers URL |

The fetched bytes are kept gzipped under the run directory, `raw/<date>/`.

**One request per filing** reads `<accession>-index-headers.html`, which holds the SGML header, its text rendering and the document list. A second request reads the primary document when the venue rule reads the form. At the 2026 volumes, about 300 8-Ks and a few dozen venue forms a day, that is under 1,000 requests a day. They go through the repository's SEC identity and fetcher, at half the SEC's rate, with a stop on HTTP 403.

**Finding filings.**
- `poll` reads EDGAR's latest-filings feed, all forms with ownership forms excluded, newest first. It reads back past the previous poll's high-water mark less two hours, for filings disseminated late.
- The feed holds about one business day (measured 2026-12-14: about 2,000 entries back to the previous afternoon). A poll is **gap-free** only if it read an entry at or before the mark, and its run record says so.
- A filing that fails is not stored, and the failure is recorded. The mark is held back to just before it, so the next poll tries it again.
- A poll writes its `run_end` before it saves the mark (review note 1 of #1698). A poll stopped between the two has ended, and the next poll reads back to the older mark. A poll stopped before `run_end` never moved the mark, and its coverage line still counts: it reads as `STOPPED`, and with `continuous: false` it is a gap (ruling (c)).
- A poll ends `PARTIAL` when a filing failed or a receipt transaction failed. A failed receipt leaves its keys `UNPROVEN` until the next run's sweep.
- `reconcile --date` reads that night's SEC daily form index and stores any collected filing the polls missed. Such a filing is stored after its D and is late under rule 3. Each one is recorded as `missed_by_polls`, which measures the feed's completeness through the burn-in.

**Proposed schedule** (for the operator's item 4 approval; nothing is installed here; the units, runbook and open notes are `docs/research/d1-forward-timers-v0.md`):
- `poll` every 15 minutes, 06:00–19:45 ET, on every weekday (EDGAR is open on some market holidays), with the closing poll at 19:45 on sessions (ruling (c));
- a weekday poll at 06:00 ET also covers the evening and the weekend;
- `reconcile` for the previous calendar day at 06:15 ET.

**It reads** no price, no outcome and no 2019–2025 D1 data.

### 2.1 `d1-edgar-collector-v2` (`ingestion/d1_forward/edgar_collector_v2.py`): an empty index-headers acceptance

**Why** (GRID #1129 comment 7853853615). v1 refuses an `-index-headers.html` page whose `<ACCEPTANCE-DATETIME>` tag is present and empty (`HeaderError`, "time data ''"). EDGAR served every page of the morning of 2018-10-01 that way, whatever the filer, and never fills them in. The five such filings §7.2 met are four forms v1 collects. On such a filing v1's failure is permanent:
- `poll` holds the high-water mark before the filing, so every later poll tries it again and ends `PARTIAL`;
- ruling (c) then marks the session's collector run not `OK`;
- once the entry has aged out of the feed, the poll that reads back to the held mark has a gap (`continuous: false`), which fails the next session too;
- `reconcile` fails it again.

It has not happened live (the run records hold one transient 5xx), but nothing in v1 stops it.

**The fill-in is §7.2's: EDGAR's `.hdr.sgml`.** v2 reads the instant from `<accession>.hdr.sgml`, in v1's convention (New York wall time, `YYYYMMDDHHMMSS`). For the five filings it equals the submissions API's `acceptanceDateTime` (`edgar_acceptance_backfill._header_matches`). Everything else in the row is v1's reading of the index-headers page:
- form, filers, Items;
- each filer's SIC from the rendered header;
- the venue reading of the primary document that `primary()` names.

Unlike venue v4, the row is not the `.hdr.sgml`'s own reading. The collector's SIC comes from the rendered header, which only the index-headers page has, and the document from the page's document list, which the `.hdr.sgml` does not have.

**What v2 does, per filing:**
1. v1's `fetch_filing`, unchanged. Wherever it returns a row, v2 returns exactly v1's row, hashes and raw bytes, with the same requests in the same order. Tested on three real filled filings (the 2018-10-01 neighbour filled at 16:54 and two 8-Ks of 2026-12-18, in `tests/fixtures/d1_edgar_collector_v2`), on venue v2's real page, and on thirteen synthetic pages, including every refusal v1 makes.
2. v2 takes the **empty-acceptance path** only when v1 refuses, and the page it fetched (reused, not asked for again) is unreadable for that one reason. That is the test venue v4 qualified with, `empty_acceptance`, pinned to v4's code: one empty value, and a page `parse_index_headers` reads whole with a stand-in value that is never stored. The path:
   - refuses a form v1 does not collect, before any request;
   - reads the `.hdr.sgml`, before the document. It is read only if it describes the same filing: the same accession and one form, the page's; **exactly the same filers** (`FILER` and `SUBJECT-COMPANY` CIKs: not a subset, not a superset; `FILED-BY` is not a filer, as in v1); **document agreement**, meaning its one `PUBLIC-DOCUMENT-COUNT` is the page's (the `.hdr.sgml` names no document, so the count is what the two can be checked on; the document v2 reads is v1's `primary()`); the same `<ITEMS>`; and exactly one `ACCEPTANCE-DATETIME` of fourteen digits. Empty, absent or malformed there is refused: the collector never stores a date-only instant;
   - then reads the primary document exactly as v1 does.
3. Anything else is v1's failure, recorded unchanged.

**What the row and the record say.**
- `source_url` is the index-headers page, as in v1.
- `body_sha256` hashes the pages in the order they were requested: the index-headers bytes, then the `.hdr.sgml` bytes, then the document's.
- `d1_edgar_filings` has no basis column, so the run record's `fetched` line names it: `basis` is `index-headers` (v1's path) or `hdr.sgml/empty-index-acceptance`, with `hdr_sha256`. Both labels are venue v4's strings, pinned.
- `raw/<date>/<accession>.hdr.sgml.gz` keeps the `.hdr.sgml` beside the page.

**One producer with v1.** `PRODUCER` is v1's, `edgar_collector`, so v2 shares v1's:
- run record (one hash chain);
- run lock, so v1 and v2 never run at once;
- high-water mark, `state.json`.

`analysis.d1_forward_rules.polls_from_records`, `session_collector_status` (ruling (c)), `stored_by`, `status` and the morning check read v1's and v2's polls as one stream. Tested: a v1 poll held at an empty filing, then v2 storing it from the held mark, reads gap-free; a gap in either version fails the session.

v2's rows and receipts carry `d1-edgar-collector-v2`. The reader's R1 guard and `stored_by` take the accepted versions from the record (`qualified_versions.producer_versions`), so they accept v2 only once the record names it, and need no change. Until then a v2 row reads `UNPROVEN`. So does a v1 row that only v2's sweep receipted: both are tested.

**A new file, so no qualified hash changes.** `edgar_collector.py`, `edgar_acceptance_backfill.py` and every other file the record pins stay byte for byte. v2's `CODE` is its own file plus v1's `CODE`.

**Copies, pinned.** `poll`, `reconcile`, `collect`, `_start` and `main` are copies of v1's, because v1's functions call their own module's names. `tests/test_d1_forward_edgar_collector_v2.py` pins each copy's difference from v1's code:
- none, except `collect`'s `fetched` line (two new fields) and `main`'s program name;
- every name in a copy that resolves to a v2 object.

**The units.** The three collector unit templates switch from `edgar_collector` to `edgar_collector_v2` in a separate change, which ships with or after v2's record entry. This cannot be the same PR: `tests/test_d1_forward_timers.py` requires each unit's version to be one the record qualifies, and each unit's own gate (`qualified_versions versions | grep -qw <version>`) refuses to run an unrecorded version.

The switch changes, in each of `grid-d1-edgar-{poll,closing-poll,reconcile}.service.template`:
- the module;
- the version in the gate and the description.

It also changes the units' commands in `tests/test_d1_forward_timers.py`, `docs/research/d1-forward-timers-v0.md` and `docs/SERVER-SERVICES.md`. Installing the switched units is the owner's step.

**Known gap, outside this version.** `analysis/d1_edgar_headers.py` (#1130) verifies a row's kept bytes as `sha256(index-headers + document)`, and reads the period with v1's parser. For an empty-acceptance row neither holds, so its header line says the bytes do not match, and gives no period. Clock 1 for such a row would need that module to learn the basis.

**Who may qualify it.** A fresh Claude session that is none of these:
- the author, `local_25591ab6-8b2d-46e3-a801-8b185374bdb5`;
- the code reviewer of its PR;
- the research owner and merger, `local_940401da-340b-45c4-893e-c1980b2ac069`.

**The record entry it needs once qualified:**
- `version`: `d1-edgar-collector-v2`, `producer`: `edgar_collector`;
- `named_files`: every file of `edgar_collector_v2.CODE`. The 6 files shared with v1 carry v1's recorded hashes.
- `unnamed_deciding_files`: v1's three; the reviewer confirms.

The PR that records it adds `edgar_collector_v2` to `tests/test_d1_forward_qualified_versions.py`'s version check.

## 3. Producer 2: the forward price capture (`ingestion/d1_forward/price_capture.py`)

**Stores** raw Tiingo daily bars into `d1_price_bars`, and each session's company list into `d1_snapshots` (`company_list`). It uses the existing key and plan; there is no paid upgrade.

| Column | Source |
|---|---|
| `perma_ticker`, `request_ticker` | the id the request names: a company's Tiingo permanent id (`/tiingo/daily/<id>/prices`), or a fund's ticker |
| `session_date` | the row's date |
| `open`, `close`, `volume`, `div_cash`, `split_factor` | the raw fields, read exactly from the served text as decimals. Adjusted fields are never stored. A blank open is stored as null. A row with a blank close is not stored: the failure is recorded, and the bar reads as missing. |
| `response_sha256` | the sha256 of the whole response the row came from |
| `retrieved_at` (clock 3) | the database clock just after that response arrived |

The responses are kept gzipped under the run directory, `raw/<session>/<run_id>.jsonl.gz`.

**The candidates.**
- Every company that the session's company list includes (`smallcap_universe.Company.included`: common shares of a US company, not a depositary receipt or a blank-check shell) and marks active. This is the same set the G3 builder's price files come from.
- The 11 Select Sector SPDR funds of rule 4's table, and SPY, which rule 8's outcomes need. They are not in the company list, so they are keyed by ticker. Tiingo has never reused any of these tickers.
- Ids passed with `--also` (`{id, from}`): stocks that left the company list before a horizon ended (rule 8). The E2 rule names them.

About 5,800 companies at about 5 requests a second is a run of about 20 minutes, well inside 18:00–20:00. Each response holds about seven rows.

**The company list** (`/tiingo/fundamentals/meta`).
- Each record is `{"t": "tc", "permaTicker", "ticker", "name", "isActive", "isADR"}`, as served: the fields `analysis/smallcap_universe.py` reads. The whole list is checked as `smallcap_universe.load_companies` checks the served file (`price_capture.companies_from_rows`). That module is hash-pinned by the G3 receipts, so it is not edited.
- A session's list is stored by its first run. Later runs that session reuse it and never take it again. So the list has one version per session, and a second run can never make a session's snapshot revised.
- If the list cannot be read, the run uses the latest list stored on or before the session, records the fallback and ends `PARTIAL`.
- The receipts design named the universe-and-identity run as this snapshot's producer. The capture takes it instead, because it needs the list first and the universe run reads the same stored version. That keeps the permanent ids the bars were captured under and the ids the identity run links in one place. The universe run reads the list stored by D.

**Which bars a run asks for.**
- The capture's session is the last regular session whose 18:00 New York time has passed on the database clock. GRID's Tiingo pull treats a session's bar as published from then, so a run never asks for a bar Tiingo may still be writing.
- **Range.** Each candidate's range runs from a fixed origin through the capture's session. The origin is the earliest `warmup --start` in the run records, or the candidate's first stored bar if that is earlier. Before any warm-up, it is the last `LOOKBACK_SESSIONS` (7) sessions.
- **Retries** (R1 of #1699's review). The run asks from the earliest session in the range with no stored bar. So every later run asks again for a missed bar, however old, as rule 8 requires ("each later scheduled run tries again"). It costs no extra request, since every candidate is asked for the session's bar anyway; only the response is longer. A session on which a company had no bar, such as a day before its listing inside the range, is asked for by every run. Tiingo serves nothing for it, and the response stays bounded by the range.
- **Stored once.** It stores only bars whose key has no row yet. Rule 8 says a bar once stored "is never re-read to replace it", so the first stored version is the one every reader uses.
- **Later versions** (R2). A served bar for a stored key is compared by row hash. When it differs, the run writes a `later_version` line (id, session, stored and served `row_sha256`, `response_sha256`) and stores nothing: "a later version is reported, not used". When it is the same, it is counted (`restated_same`). `run_end` counts both.
- A candidate whose whole range is stored is not asked again. An `--also` id that is also a candidate is asked once, from the earlier start.

**Failures.**
- An HTTP error, a response that is not exactly Tiingo's daily file (`smallcap_universe.price_rows`), a bar with a blank close, or a failed receipt transaction is recorded, and the run ends `PARTIAL`.
- A refused key (401 or 403) stops the run. What was read before the refusal is still stored.
- A run that asked and got no answer at all ends `FAILED`.
- `run_end` lists every candidate with no bar for the session (`session_bar_missing`) and records whether the run ended before D (`before_deadline`). A late close is therefore on record, as well as excluded.

**Rule 7's maturing capture** (`analysis.d1_forward_rules.maturing_capture`). A horizon ending on session X is matured by the first scheduled `daily` capture that started after 20:00 on X and ran. "Ran" means it ended `OK` or `PARTIAL`: rule 7 says a capture that stores only some bars has run. "Scheduled" means the timer started it, which it records by passing `--scheduled`. A run started by hand stores bars and matures nothing, and neither does a `FAILED` capture or a `warmup` run. `price_capture matured --exit-session X` reports it.

**Warm-up.** Rule 9's floor needs 60 stored bars before A, and rule 5's volatility window needs more. Rule 3 counts a bar stored and receipted before D, "whenever it was retrieved". So `warmup --start` loads each candidate's history once, before the burn-in.

**Never before 2026.** No request asks for anything dated before `FORWARD_FLOOR`, 2026-01-01. A `warmup` or `--also` start before it is refused before any request is made, so no 2019–2025 price is read.

**Proposed schedule** (for the operator's plan §6 item 5 approval; nothing is installed here; the units, runbook and open notes are `docs/research/d1-forward-timers-v0.md`):
- `daily` at 18:10 New York time on every session;
- `daily` again at 19:20. It stores the closes the first run could not;
- one `warmup` before the burn-in, from at least 90 sessions back.

## 4. Producer 3: the forward universe-and-identity run at D (`ingestion/d1_forward/universe_run.py`)

The run has two steps per session S. Its decision rules are pure, in `analysis/d1_forward_universe.py`. It reads the stores through `ingestion/d1_forward/reader.py`, the strict replay at a cutoff.

**The qualified versions** (all three producers and the reader, since the 7723061145 verdict) are recorded in [`d1-qualified-versions.json`](d1-qualified-versions.json), and `decide --qualified` reads them from it: see [`d1-qualified-versions-v0.md`](d1-qualified-versions-v0.md).

**Version `d1-universe-run-v2`** (after the §10.7 qualification on #1129 found v1 not qualified; no v1 row exists).

*The reader adds two guards of the receipts design §9* to `d1_visibility.visible_at`. They live in `reader.py`, because the qualified collector's and capture's versions name `d1_visibility.py` and `store.py`, and those files stay unchanged.
- **R1, a row's own version.** A key is never `VISIBLE` on a seen row whose `producer_version` is not qualified. It reads `UNPROVEN` (reason `UNQUALIFIED_ROW`), until a qualified producer receipts a qualified version.
  - Why: every producer's start-of-run sweep receipts any unreceipted key of its stores under its own version, whatever version wrote the row. The price capture also sweeps `d1_snapshots`, so it receipts the universe run's snapshots too. A receipt's version therefore does not vouch for the rows it saw.
- **R2, a row whose hash cannot be computed.** A `row_sha256`, or a decompression, that raises marks that row's content not consistent. The key reads `INCONSISTENT` instead of the reader raising, and one bad row never fails the read of the others.

*Changes to the run:*
- **No unreadable stored value fails a session.** A snapshot body that parses as no records of its kind gates the session's events as unknown availability. An 8-K row that does not parse into an event (a filer CIK that is not a number, say) is a `failure` line with stage `unreadable`, and the run goes on. Both can be written with INSERT alone. The R2 guard makes either one an exclusion, never a session with no decision log.
- **R3, the code a run names.** `CODE` names every file whose code decides the output. The new files are `analysis/d1_selection.py` (day 0, P−1, the windows, the calendar), `analysis/smallcap_universe.py` (`Company.included`) and `intelligence/people_events_pipeline/rules.py` (`normalize_ticker`). `run_start`'s `code` now also carries `dirty`: whether git reports any of those files changed from the recorded revision. It is None when git cannot say. A run with `dirty: true` ran code its revision does not name, so it cannot rest on that revision's qualification.

**Schedule** (plan §6 item 6, installed 2026-12-16; the units, their order and timing, the runbook and the dependencies are `docs/research/d1-forward-timers-v0.md` §5 and §10).

**`snapshot`, before D.** At 19:52 New York time, after the closing EDGAR poll.
- **Rows read.** It reads the `security_master` and `security_identifiers` rows the identity run will read:
  - the entities of every CIK on an 8-K or 8-K/A stored since the previous session's close less a day;
  - every entity that ever held a ticker one of those entities held, folded as `normalize_ticker` folds it. These are the claimants G3's `Identity.owner_of` weighs.
- **Records.** The records have the G3 export's shape: `{"t": "sm", entity_id, cik, name, is_active, delisted_at, source}` and `{"t": "si", entity_id, id_scheme, id_value, valid_from, valid_to, is_primary, conflict_flag, source}`, for cik and ticker rows. They are stored as `security_master|S`, with a receipt.
- **Roles.** `grid_d1_writer` cannot read `security_master`. So the service's own connection reads it, in a `READ ONLY` transaction. The writer stores only the snapshot.
- **One version.** A session's snapshot is taken once, so it has one version. All of S's day-0 8-Ks were accepted before S's close less 5 minutes, and the 19:45 closing poll has stored them. An 8-K stored after the snapshot has no identity rows, and that event is (a).

**`decide`, at or after D.** At 20:01.
- **Before D.** It refuses to run before D, because a receipt still to come could carry a `visible_by` at or before D.
- **What it replays.** It replays every input at C = D, with the reviewer-qualified producer versions (`--qualified`, required):
  - each 8-K whose day 0 is S;
  - the `security_master` snapshot;
  - the company list stored by the price capture: the latest on or before S that existed at D. A list stored only after D is skipped for the one before it (review note 2 of #1700). A list in any other state (unproven, revised, inconsistent) gates the session's events by that state;
  - each candidate company's window and day-0 bars;
  - each filer's venue filings.
- **Classes.** It classes each event in rule 9's order and writes one `decision` line per event to the run record. The line carries the class, the selection status, the kind of exclusion, the reason, the linked permanent id and CIKs, the sector ETF and the median dollar volume. The run record also holds counts by family, class and kind.
- **Scope.** The strength, direction and bucket of a read event belong to the selection and the E2 rule. An 8-K stored after the run is counted late by the look, from the stores (ruling (a)).
- **One decision log per session** (note 4). A session's decision log is its first `decide` run that ends `OK` (`decision_log`); its `run_end` says `decision_log: true`. Another run needs `--rerun`. It replays the same inputs at the same C = D, adding only 8-Ks stored after D as late, and it is recorded with `rerun_of`, but it is not the log the selection reads.
- **Price files are built from bars available at D** (note 1). Identity uses only facts known by D, so `PriceFile.first` and `last` come from bars available at D. When the capture's bars are all late or unproven, G3's identity finds no price file and the event reads (a) `NO_PRICE_FILE_AT_A`. When only the window's first bars are, it reads missing `INSUFFICIENT_HISTORY`. Rule 3 would name those by the bars' state. The class is the same: never read, never below the floor, and counted under the one limit. For the burn-in's counts by kind, the decision line of such an event carries `price_states`: for each matching permanent id, its window bars not available at D, counted by state. A capture outage shows there.
- **Identity coverage** (note 5). Identity depends on `security_master` holding the filers' CIKs when the 19:52 snapshot reads it. A new registrant missing from it is (a) `NO_SECURITY_MASTER`, and the burn-in counts show the rate.

**The order** (`analysis/d1_forward_universe.decide`):
1. **The event's own 8-K** (ruling (a)).
2. **(b)**: for every filer, `proof_not_listed` at A, on venue filings available by D.
3. **The identity inputs.**
   - If the `security_master` snapshot or the company list is not one version at D, the event takes that snapshot's exclusion.
   - Otherwise the event is linked with G3's own `_resolve_cik` and co-registrant rule. No link, an ambiguous link, or filers linking different securities is (a).
4. **History and the floor.**
   - A short history (the first available bar is after the window's first session) is missing input.
   - A window bar that is late, unknown, revised or missing excludes the event by its kind. So does a bar with volume and no positive close (missing input).
   - Otherwise a median below $20M is outside and below the floor.
5. **Not eligible.** A zero day-0 move on rule 5's adjusted closes, from P−1 through day 0, makes the event not eligible. If a bar of that move is not available, the event is excluded by the bar's kind. A zero or missing price is missing input.
6. **Read** when every linked filer is listed through the request (`venue_status`) and the sector maps (ruling (d)).
7. **Otherwise input-excluded**: (a) for the venue, then a missing or unmapped SIC.

**Reused, not edited.** `analysis/d1_universe.py` (G3), `analysis/d1_listing_venue.py` and `analysis/smallcap_universe.py` are hash-pinned by the G3 and G15 receipts. The run imports their functions: `Identity` (fed the snapshot's records as the JSON lines it reads), `PriceFile`, `_resolve_cik`, `window_values`, `FLOOR_USD`, `family_of`, `proof_not_listed`, `venue_status` and `cover_candidates`. It edits none of them.

**Venue evidence.** The evidence is the collector's stored readings (`cover_12b`):
- every listing or registration filing;
- the covers `cover_candidates` selects: the first 8-K cover and the first 10-K or 10-KT cover of each stretch.

A reading made under another venue rule version makes the state unknown.

**The venue history is a gap.** The collector stores venue filings from the day its timer starts. A company whose 8-A12B was filed years ago has no stored registration. For it, the rule's state is unknown and the event is (a), unless an 8-K or 10-K cover since then shows the listing. Before the burn-in, the older venue filings of the universe companies need loading once into `d1_edgar_filings`, through the collector's own fetch and reading. Rule 3 allows this: "older listing filings loaded before the window opens". That loader is §7.

## 5. The four open edge cases, settled

The revision 10 review (#1693, comment 7679839988, note 1) left four cases open "to be settled in the producer or E2 review before W₀". Each ruling below is fixed before any forward event exists, reads no outcome, and is the more conservative reading where two were possible. The code form is `analysis/d1_forward_rules.py` (a, b, c) and `analysis/d1_forward_universe.py` (d). Each has its own tests.

**(a) A late 8-K against rule 9's order.** Rule 3 says an 8-K stored after D is "input-excluded as late, and counted". Rule 9's order classes (b) first.

*Ruling:* an event's own 8-K is gated before rule 9's order (`filing_gate`). If the strict replay of the 8-K at the event's D is not exactly one version, the event takes that replay's exclusion:
- `NOT_VISIBLE` → `EXCLUDED_LATE_INPUT`;
- `UNPROVEN`, `AMBIGUOUS` or `INCONSISTENT` → `EXCLUDED_UNKNOWN_AVAILABILITY`;
- two versions → `EXCLUDED_REVISED_INPUT`.

It is never classed (b), below the floor or not eligible.

*Why:* those classes need the identity-and-universe run at D to have read the filing. A filing not proven visible by D was not in that run, and classing it afterwards would use facts stored after D. This counts every late 8-K toward the 10 % limit, including one whose company would have been outside the universe. A collector outage therefore shows in full, as rule 3 intends.

**(b) The sealing session after a failed collector run.** Rule 2 seals a family's window-open receipt after D of the first session whose final span meets the limit. Rule 3 says it is never sealed at a session whose scheduled collector run failed.

*Ruling* (`seal_session`): the receipt is sealed at the first burn-in session S that meets both conditions:
- S's scheduled collector run is `OK` (ruling (c));
- the final span ending at S meets rule 2's 10 % limit and rule 5's conditions, computed on that span.

The span always ends at the sealing session. A span that met the conditions at a failed session is never sealed later on its own strength. The failed session stays inside later spans as an ordinary session, and its late 8-Ks count as late.

**(c) One "scheduled collector run", and "stored by the look".** The collector polls every 15 minutes.

*Ruling, the run* (`session_collector_status`): session S's scheduled collector run is its **closing poll**, the poll that starts at or after 19:45 ET and before D. S's run is `OK` only if both hold:
- that poll ended `OK`, before D, with gap-free coverage;
- every poll that started from 5 minutes before the previous session's actual close up to D was gap-free. From that instant on, an acceptance can have day 0 = S.

Otherwise the run is `FAILED`, or `NOT_RUN` when no poll started in the window. Two kinds of run never affect S's status:
- a poll that stopped before it read the feed claims no coverage and breaks nothing, because the next poll reads back past it. A poll stopped after it read the feed, with no `run_end`, still counts by its coverage line (`polls_from_records`): a gap there fails S;
- reconcile runs are never the scheduled run.

Every acceptance with day 0 = S is before S's close minus 5 minutes, so the closing poll covers all of them.

*Ruling, "stored by" an instant L* (a look, or a window-open seal; `stored_by`): an 8-K is stored by L when a receipt from a qualified collector version, with `visible_by <= L`, saw a row of it. L is the database clock instant the look's or the seal's reader records when it takes its snapshot. A row stored but not yet receipted at L counts as stored later, and is reported. That keeps the count reproducible from the stores alone, whenever it is recomputed.

**(d) A linking filer with no SIC beside one whose SIC maps.** Rule 4 reads the sector "for the filer whose security the identity run links". It says codes that map to different ETFs make the event an unmapped SIC. It does not say what happens when one linking filer has no code.

*Ruling* (`event_sector`):
- every filer that links to the event's security must have a SIC code in the header;
- every one of those codes must map, all to the same ETF.

Outcomes:
- a linking filer with no code makes the event a **missing SIC**, even when another linking filer's code maps;
- an unmapped code, or codes that map to different ETFs, make it an **unmapped SIC**;
- filers that do not link are not read.

Both cases are `EXCLUDED_INPUT`, counted under rule 3's one limit.

*Why:* two filers that link the same security are co-registrants of it, and neither one's code is more the security's than the other's. Taking whichever code maps would let a missing header field pass silently. Counting it shows the gap in the burn-in.

## 6. What the reviewer checks before qualifying a producer version (§10.7)

- It writes only as `grid_d1_writer` (`check_writer`), and only through the insert path above.
- It never alters a table, a trigger or a grant.
- Its run records name the reviewed code: the files' sha256 in each `run_start` line.
- Its stored fields follow the source rules above. The PostgreSQL tests store, receipt and replay through the migration's own schema, as the writer role.

Until a version is qualified, every key it receipts is `UNPROVEN` to the reader. The universe run's `decide` takes the qualified versions as an argument and has no default.

## 7. Producer 4: the venue-history load (`ingestion/d1_forward/venue_history.py`, `d1-venue-history-v2`)

The load must land before B₀, not only before W₀. Otherwise the burn-in's events read `VENUE_UNKNOWN`, which is (a), and the final span cannot meet the 10 % limit. It writes through `venue_reading`, under the same venue `RULE_VERSION`, so its readings are not read as BREAK. It needs its own review and the owner's approval.

**A fourth producer, not qualified.** Its rows read `UNPROVEN` to the reader (the R1 guard: a seen row's own version must be qualified) until a reviewer qualifies `d1-venue-history-v2` under §10.7 and it is added to the qualified-versions record (`docs/research/d1-qualified-versions.json`). Running it is a separate owner approval; nothing here ran against griddb.

**Why a version of its own** (decided by the research owner, option A; note 3 of the #1700 review asked for it):
- The collector v1 has no code to choose old filings: reading each company's submissions history, taking its listing and registration filings, and each stretch's first 8-K and first 10-K or 10-KT. That choice decides venue readings (a missed Form 25 reads as still listed).
- Rows labelled `d1-edgar-collector-v1` but chosen by unreviewed code would defeat R1 and R3. So the load writes under its own version, and the collector v1 and its qualification are untouched.

**Why v2.** `d1-venue-history-v1` was NOT_QUALIFIED (#1129 comment 7726413302, finding Q1). EDGAR serves no `-index-headers.html` for filings accepted before about 2015, so v1 could store none of them. Its stored set was a subset of the selection, which can turn a readable venue into `VENUE_UNKNOWN`, and every run ended `PARTIAL`. v2 stores the whole selection. No pre-2015 filing is dropped.

**What it stores, in `d1_edgar_filings`:**
- **Companies:** the included companies (`Company.included`) of one stored company list, named by `--company-list`.
  - The list is read through the reader, trusting only the price capture's `d1-price-capture-v1` row, and must be `VISIBLE`.
  - The run record's `company_list` line names that row: its session, row id, body sha256, version and run.
- **CIKs:** each company's ticker links to every CIK of every entity that ever held it. The links come from `security_master` and `security_identifiers` (both its `cik` column and its `cik` rows), read through the service's read-only connection and folded as `normalize_ticker` folds.
  - One `company` line per company records its CIKs. A company with no CIK is named in `run_end.unlinked` (code-review note 6).
  - Linking too many CIKs only costs requests; linking too few leaves a venue unknown.
- **Filings,** from each CIK's EDGAR submissions history (every page), accepted before 00:00 New York time of `--until`:
  - every 8-A12B, Form 25 or 25-NSE, 10-12B, 8-K12B and 15-12B, amendments included;
  - `LV.cover_candidates` over the same history: each stretch's first 8-K (from 2019-05-02) and first 10-K or 10-KT (from 2010). The filing date is taken from the acceptance instant, as `venue_evidence` takes it.
  - Filings at one instant order by accession, as `cover_candidates` and the universe run read them (tested with a same-day 8-A12B and Form 25 of one CIK).

  The choice is prefix-stable. So `--until` set to the collector's first session, plus the collector's later rows, gives the covers the whole history gives (tested). `--until` may not be after the database's date.

**The two fetch paths.**
- **Index-headers.** When EDGAR serves `<accession>-index-headers.html`, the filing is fetched, parsed and read by the collector's own `fetch_filing` → `venue_reading`, unchanged. The row is exactly the collector's row.
- **Header.** When that page is HTTP 404, the filing is read from `<accession>.hdr.sgml` and its primary document:
  - the header is parsed by `parse_hdr_sgml` with the collector's own SGML helpers, with the same refusals (accession, one form, Items, one CIK per filer block);
  - `filer_sic` is each filer block's `ASSIGNED-SIC`, read by the collector's `sic_code`, the rule that reads the text rendering's line. A test stores a real 2019 8-K with both pages through both paths and gets identical content fields and `row_sha256`;
  - the primary document is the submissions `primaryDocument`, through `LV.document_url`: the raw XML behind an `xsl…` rendering, and the full submission `<accession>.txt` when none is named;
  - `venue_reading` reads it unchanged, under the same `RULE_VERSION`.
- **The basis of what was fetched.** On the header path `source_url` is the `.hdr.sgml` URL, and `body_sha256` hashes the `.hdr.sgml` bytes followed by the document's bytes. Each `fetched` line names its `basis` (`index-headers` or `hdr.sgml`).

**Date-only filings** (the owner's ruling, option A: no schema change). EDGAR's filings before about 2001–2002 carry a `FILING-DATE` and no `ACCEPTANCE-DATETIME`.
- `acceptance_utc` is 00:00:00 New York time of `FILING-DATE`, the instant EDGAR's own submissions data gives these filings.
- **The marker** is the run record's `date_only` line for the accession, together with `source_url` being the `.hdr.sgml` URL. The instant is a consequence of the marking, not the marker: a timed filing accepted at exactly 00:00:00 is not date-only (tested through index-headers and through a timed `.hdr.sgml`).
- **The guard.** A row is date-only only when its `.hdr.sgml` has no `ACCEPTANCE-DATETIME`. A date-only filing within one year of `--until` is refused and recorded as a failure, so this class is never near any D.
- **Clock 2** for this class is the filing date. It never decides visibility, because receipts do (receipts design §2).

**Order of a run.**
- `run_start` records the code's hashes, `dirty`, and the collector's status for the `--until` session from its run records (`collector_at_until`).
- A `load` refuses unless `dirty` is `false`; `null` (git cannot say, as outside a checkout) is refused too.
- The input checks follow: `--until`, then the company list.
- Only then the start-of-run sweep (receipts for rows a crash left unreceipted), so a refused run writes nothing.

**The `--until` gap** (code-review note 2). The load stores filings accepted before 00:00 New York time of `--until`; the collector covers the rest. The run approval must show the collector gap-free from 00:00 ET of `--until`, through its session statuses from that session on, and record that check. `collector_at_until` is the first of those statuses, recorded for the approval, never a refusal here.

**Idempotent, a one-time load.**
- An accession already stored, by any version, is never fetched or stored again. Each one gets an `already_stored` line. So no key gets a second version and reads as revised.
- A second run stores nothing new and reports everything as already stored.
- A filing or submissions history that fails is recorded, its CIK is listed in `incomplete_ciks`, and the run ends `PARTIAL`. A later run tries again.
- HTTP 403 ends the run `BLOCKED`.

**Polite, free EDGAR access.** It uses the repository's SEC identity and fetcher at half the SEC's rate, with no retry around a 403. That is one submissions request per CIK (plus older pages), and two or three requests per stored filing (one more for a filing with no index-headers page).

**Real pages in the tests.** `tests/fixtures/d1_venue_history/` holds EDGAR's pages as served on 2026-12-15, with a manifest of each URL, status and sha256: a 1997 date-only 8-A12B, a 2003 timed 8-A12B/A and a 2014 10-K header (their index-headers pages 404), and a 2019 8-K with both pages.

**The commands:**
- `--dry-run` reads the list, the links and the submissions and records `would_store` lines. It writes nothing to the database (no sweep, row or receipt) and fetches no filing.
- `--limit N` loads only the first N included companies, for a staged first run.

**The record entry it needs once qualified** (do not add it before the verdict):
- `version`: `d1-venue-history-v2`; `kind`: `producer`; `producer`: `venue_history`;
- `named_files`: every file of `venue_history.CODE`, each with its sha256 at the reviewed commit;
- `unnamed_deciding_files`: none known; the reviewer confirms;
- `reviewed_commit`, `verdict`, `verdict_url`, `reviewer_session`.

### 7.1 `d1-venue-history-v3` (`ingestion/d1_forward/venue_history_v3.py`): 1994–1995 headers

**Why.** The first full load under v2 (`venue_history-load-20261217T053729Z-9c2adcff`) recorded 204 `HeaderError` failures, all "no SGML header". Every one is a 1994 or 1995 8-A12B, 8-A12B/A, 10-12B or 10-12B/A. Those years' `.hdr.sgml` pages wrap the header in `<IMS-HEADER>` instead of `<SEC-HEADER>`. Of the 204 pages, 203 were read on 2026-12-17: each holds exactly one `<IMS-HEADER>` block with the same SGML tags and no `ACCEPTANCE-DATETIME`, and v2's own `parse_hdr_sgml` reads every block. The last page returned SEC 5xx twice. The same run's 79 `BackfillError` failures are SEC 502 and 504 responses after four retries. They need no code change, only a retry.

**A new file, so no qualified hash changes.** `venue_history.py` and every file the qualified-versions record pins stay byte for byte. v3 imports v2 and adds one path. Its `CODE` is `venue_history_v3.py` plus v2's `CODE`. No producer's entry names the new file, so merging it stops nothing. v3's rows read `UNPROVEN` until a reviewer qualifies `d1-venue-history-v3` under §10.7 and it is added to the record.

**What v3 does, per filing:**
1. v2's `fetch_venue_filing`, unchanged. Wherever it returns a row, v3 returns exactly v2's row, raw bytes, basis and `date_only`, with the same requests in the same order. This is tested on every real page of both versions' fixtures and on synthetic index-headers and `<SEC-HEADER>` pages. It was also measured on the 213 real filings of the v2 qualification sample.
2. Only when v2 refuses, and the `.hdr.sgml` page it read has no `<SEC-HEADER>` and exactly one `<IMS-HEADER>` block, v3 takes the IMS path:
   - the block's text is read by v2's `parse_hdr_sgml`, with the same refusals, the same `sic_code` rule and the same date-only instant and marker;
   - the primary document is v2's, through `LV.document_url` (the full submission `.txt` for these filings), read by `venue_reading` under the same `RULE_VERSION`;
   - `source_url` is the `.hdr.sgml` URL, and `body_sha256` hashes the page's own bytes followed by the document's bytes;
   - the `fetched` line's basis is `hdr.sgml/ims`.
3. Anything else is v2's failure, recorded unchanged.

**The rest is v2's.** Most of it is called from v2. `load`, `collect`, `code_identity` and the IMS path's `fetch_from_ims_header` are copies of v2's `load`, `collect`, `code_identity` and `fetch_from_header`, because v2's functions call their own module's names. `tests/test_d1_forward_venue_history_v3.py` pins each copy's difference from v2's code (docstrings aside, `VH.` prefixes read as v2's own names) and every name in it that resolves to something other than v2's object. A change to either side fails that test. What the rest keeps:
- the companies, links and selection;
- the date-only guard, which refuses a date-only filing within a year of `--until`;
- the order of a run: a `load` refuses unless `dirty` is `false`, then the input checks, and only then the sweep;
- idempotence: an accession stored by any version is never fetched again, so no key gets a second version.

v3 writes under `producer: venue_history`, so its run record and run lock are v2's (`<run dir>/venue_history/`). A v3 run therefore never overlaps a v2 run, and the SEC-header step's `venue_open` check sees it.

**`--retry-of RUN_ID`** reads only the CIKs in that run's `run_end.incomplete_ciks`. It refuses unless that run is a `venue_history` load that ended `OK` or `PARTIAL`, with the same `--company-list` and `--until`. A `BLOCKED` or `FAILED` run did not read every CIK. The narrowing only saves requests.

**Who may qualify it.** A fresh Claude session that is none of these:
- the author, `local_25591ab6-8b2d-46e3-a801-8b185374bdb5`;
- the code reviewer of PR #1782, `7802e3ba-f457-41cd-9756-3cba23ed8060` (reached as `local_bc25cec4…`);
- the research owner and merger, `local_940401da-340b-45c4-893e-c1980b2ac069`.

**The record entry it needs once qualified** (do not add it before the verdict):
- `version`: `d1-venue-history-v3`; `kind`: `producer`; `producer`: `venue_history`;
- `named_files`: every file of `venue_history_v3.CODE`, each with its sha256 at the reviewed commit. The 11 files shared with v2 carry v2's recorded hashes.
- `unnamed_deciding_files`: none known; the reviewer confirms;
- `reviewed_commit`, `verdict`, `verdict_url`, `reviewer_session`.

`tests/test_d1_forward_qualified_versions.py` pins the record's versions to the code's. The PR that records v3 adds `venue_history_v3` to that check.

### 7.2 `d1-venue-history-v4` (`ingestion/d1_forward/venue_history_v4.py`): an empty index-headers acceptance

**Why.** The v2 full load (`venue_history-load-20261217T053729Z-9c2adcff`) and its v3 retry (`venue_history-load-20261218T114446Z-640eb223`) stored 59,356 of the 59,361 filings to store. The other 5 failed with `HeaderError` "time data '' does not match format '%Y%m%d%H%M%S'". They are 2018-10-01 filings: two 8-A12B, a 15-12B, an 8-K12B and a 25-NSE. Their `-index-headers.html` holds an `<ACCEPTANCE-DATETIME>` tag with an empty value, and `parse_header_acceptance` refuses it. v2's date-only rule covers only an absent tag. EDGAR serves every 2018-10-01 index-headers page read from that morning (until about 09:30 New York time, any filer) with the empty tag. One read from 16:54 has it filled.

**The fill-in: EDGAR's `.hdr.sgml`.** Each of the 5 has a `<accession>.hdr.sgml` that carries the acceptance instant as New York wall time. This is the page v2's header path reads when index-headers is missing. Each instant equals the submissions `acceptanceDateTime` (UTC) for that accession, read on 2026-12-18. That is the reading `edgar_acceptance_backfill._header_matches` uses: header ET against API UTC. v4 reads the instant from that page through v2's `fetch_from_header`, unchanged, so the row records the page it came from:
- `source_url` is the `.hdr.sgml` URL;
- `body_sha256` hashes that page's bytes and then the document's;
- the bytes are kept raw.

The submissions value is not copied into the row. Using it would put an instant in the row that no stored, hashed page of the filing carries; the `.hdr.sgml` gives the same instant with its own receipt. If the `.hdr.sgml` also has an empty tag, the filing is refused. If it has no tag at all, it is date-only under v2's rule and guard.

**A new file, so no qualified hash changes.** `venue_history_v3.py`, `venue_history.py`, `edgar_acceptance_backfill.py` and every other file the qualified-versions record pins stay byte for byte. v4's `CODE` is `venue_history_v4.py` plus v3's `CODE`. No producer's entry names the new file, so merging it stops nothing. v4's rows read `UNPROVEN` until v4 is qualified.

**What v4 does, per filing:**
1. v3's `fetch_venue_filing`, unchanged. Wherever it returns a row, v4 returns exactly v3's row, raw bytes, basis and `date_only`, with the same requests in the same order. This is tested on every real page of the v2 and v3 fixtures and on synthetic index-headers and `<SEC-HEADER>` pages. It was also measured on 14 real 2018-10-01 filings.
2. v4 takes the **empty-acceptance path** only when v3 refuses with `HeaderError`, and the `-index-headers.html` page it read is unreadable for that one reason. That means one `<ACCEPTANCE-DATETIME>` tag, an empty value, and a page that reads under `parse_index_headers` once a stand-in value is given; the stand-in is never stored. The path:
   - is v2's `fetch_from_header` (the `.hdr.sgml`, then the primary document);
   - refuses, before any request, unless the document it reads (the submissions `primaryDocument`) is the one the index-headers page names, as the collector would read it: the same URL, both paper, or neither;
   - refuses unless its form and filer CIKs equal the index-headers page's exactly (not a subset, not a superset);
   - records the basis `hdr.sgml/empty-index-acceptance`.
3. Anything else is v3's failure, recorded unchanged.

**The rest is v3's.** `load`, `collect`, `code_identity` and `main` are copies of v3's, because v3's functions call their own module's names. `tests/test_d1_forward_venue_history_v4.py` pins each copy's difference from v3's code: none, apart from docstrings and `main`'s program name. It also pins every name in a copy that resolves to a v4 object. The run record and run lock are v2's (`<run dir>/venue_history/`), so v4 never runs beside a v2 or v3 run.

**`--retry-of`** is v3's `retry_ciks`. It does not ask which producer version wrote the run, so the v3 retry run is a valid target. The basis labels `index-headers`, `hdr.sgml`, `hdr.sgml/ims` and `hdr.sgml/empty-index-acceptance` are pinned as literals.

**Who may qualify it.** A fresh Claude session that is none of these:
- the author, `local_25591ab6-8b2d-46e3-a801-8b185374bdb5`;
- the code reviewer of its PR;
- the research owner and merger, `local_940401da-340b-45c4-893e-c1980b2ac069`.

**The record entry it needs once qualified:**
- `version`: `d1-venue-history-v4`;
- `named_files`: every file of `venue_history_v4.CODE`. The 12 files shared with v3 carry v3's recorded hashes.
- `unnamed_deciding_files`: none known; the reviewer confirms.

The PR that records it adds `venue_history_v4` to `tests/test_d1_forward_qualified_versions.py`'s version check.

## 8. Not built here

- **The timers** (plan §6 items 4–6), **reviewer qualification** of each producer version (§10.7), and **the burn-in** (item 9) are each a separate owner approval.
