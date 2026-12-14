# Forward D1: the three receipt producers, v0 (built and tested; not run, not qualified)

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
- `reconcile --date` reads that night's SEC daily form index and stores any collected filing the polls missed. Such a filing is stored after its D and is late under rule 3. Each one is recorded as `missed_by_polls`, which measures the feed's completeness through the burn-in.

**Proposed schedule** (for the operator's item 4 approval; nothing is installed here):
- `poll` every 15 minutes, 06:00–19:45 ET, on every weekday (EDGAR is open on some market holidays), with the closing poll at 19:45 on sessions (ruling (c));
- a weekday poll at 06:00 ET also covers the evening and the weekend;
- `reconcile` for the previous calendar day at 06:15 ET.

**It reads** no price, no outcome and no 2019–2025 D1 data.

## 3. Producer 2: the forward price capture

Added by its own PR (plan step 4).

## 4. Producer 3: the forward universe-and-identity run at D

Added by its own PR (plan step 5).

## 5. The four open edge cases, settled

The revision 10 review (#1693, comment 7679839988, note 1) left four cases open "to be settled in the producer or E2 review before W₀". Each ruling below is fixed before any forward event exists, reads no outcome, and is the more conservative reading where two were possible. The code form is `analysis/d1_forward_rules.py` (a, b, c) and the universe run's PR (d). Each has its own tests.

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
- a poll that stopped before it read the feed claims no coverage and breaks nothing, because the next poll reads back past it;
- reconcile runs are never the scheduled run.

Every acceptance with day 0 = S is before S's close minus 5 minutes, so the closing poll covers all of them.

*Ruling, "stored by" an instant L* (a look, or a window-open seal; `stored_by`): an 8-K is stored by L when a receipt from a qualified collector version, with `visible_by <= L`, saw a row of it. L is the database clock instant the look's or the seal's reader records when it takes its snapshot. A row stored but not yet receipted at L counts as stored later, and is reported. That keeps the count reproducible from the stores alone, whenever it is recomputed.

**(d) A linking filer with no SIC beside one whose SIC maps.** Settled in the universe-and-identity run's PR (§4).

## 6. What the reviewer checks before qualifying a producer version (§10.7)

- It writes only as `grid_d1_writer` (`check_writer`), and only through the insert path above.
- It never alters a table, a trigger or a grant.
- Its run records name the reviewed code: the files' sha256 in each `run_start` line.
- Its stored fields follow the source rules above. The PostgreSQL tests store, receipt and replay through the migration's own schema, as the writer role.

Until a version is qualified, every key it receipts is `UNPROVEN` to the reader.
