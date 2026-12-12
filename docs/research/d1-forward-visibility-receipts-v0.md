# Forward D1: stores and durable-visibility receipts, v0 (DESIGN, source-only)

| | |
|---|---|
| Issue | #1129 (D0 research contract), track D1, forward window |
| Status | **DESIGN, source-only.** No migration, no table, no writer, no timer, no receipt. Nothing is qualified or admitted. |
| Ruling | Operator, 2026-12-12, on item 2 of the forward-D1 readiness plan: "Yes, all three" (#1129 comment 7656063193). A forward-D1 durable-visibility receipt design may go ahead of G15, reusing G13's mechanism. |
| Ships | this document; the DDL sketch `d1-forward-receipts-ddl-v0.sql` (not under `migrations/`, not applied anywhere); `analysis/d1_visibility.py` (the replay rule: pure, imported by nothing); `tests/test_d1_visibility.py` (pure); `tests/test_d1_visibility_receipts_pg.py` (builds the sketch in a throwaway schema of a disposable PostgreSQL) |
| Does not change | the pinned contract body, `FROZEN_SPEC`, any manifest entry, G13's design or status, any table, timer or service |

## 1. Why D1 needs its own receipts

The forward clock rule (contract §5.1, §2.1) needs every D1 input observed by O and available by D. Available by D means clocks 2, 3 and 4 at or before D. For C₀, both its retrieval time and its durable-visibility receipt must be at or before D. An input that misses D is `EXCLUDED_LATE_INPUT`, and exclusions over 10 % of a cell's eligible events make the family HOLD (§5.3).

G13 does not give D1 a receipt:
- its design covers `people_events` only, with one receipt table attached to the `people_events` writer;
- it is sequenced after G15, and G15 waits on historical D1, which is parked.

The operator's ruling lets D1 go first with its own stores and receipts, built on G13's mechanism. This document is that design.

## 2. The stores

Three new tables hold every forward-D1 input GRID stores. Each is **insert-only and immutable**: UPDATE, DELETE and TRUNCATE are refused by triggers set `ENABLE ALWAYS`. A changed value is a new row, never an edit. Each row carries:
- `retrieved_at` (clock 3), the caller's record of when the response arrived;
- `stored_at`, the transaction start, stamped by the database. A caller's value is refused, and so is a `retrieved_at` after `stored_at`;
- `row_sha256`, a hash of the row's canonical content written by its producer, which readers recompute;
- `producer_version` and `run_id`.

| Store | Key (one receipt per key) | Holds | Written by |
|---|---|---|---|
| `d1_edgar_filings` | accession | One row per distinct observation of an EDGAR filing: form, filer CIKs, acceptance instant (clock 2), Items for an 8-K, the 12(b) cover table for an 8-K or 10-K cover, source URL, hash of the bytes fetched. It covers the 8-Ks of D1-F1 and D1-F2 and the forms the venue rule reads (8-A12B, Form 25 and 25-NSE, 10-12B, 8-K12B, 15-12B, 10-K and 10-KT covers, and their amendments). | the forward EDGAR collector (plan item 4) |
| `d1_price_bars` | permanent id and session date | One row per distinct observation of a Tiingo daily bar by permanent id: close, volume, adjusted open and close, dividend, split factor, response hash. A revised bar is a second version of its key. | the price capture (plan item 5) |
| `d1_snapshots` | kind and session date | One snapshot per kind per session, taken before D. `security_master`: the `security_master` and `security_identifiers` rows the universe run reads for that day's filers. `company_list`: Tiingo's company list (permanent id, ticker, flags, sector, industry), the sector source the operator chose (plan item 7). The body is gzip of canonical JSON; `body_sha256` hashes the JSON. | the universe-and-identity run (plan item 6) |

An identical re-observation is the same version: the unique constraint drops it. Two different observations of one key are two versions, and the reader sees both.

**Outcome prices are not inputs.** The day +1 open and the +5 and +20 closes are outcome-clock observations (§2.2), read under the outcome contract after each horizon matures. They need no clock-4 receipt. Revision 10 names the outcome contract.

**The decision log is not a table.** The run at D writes its decisions to an append-only, hash-chained `e2-stream-v1` file. Each decision cites the receipts its inputs rested on.

## 3. The receipt

A receipt is one append-only row of `d1_visibility_receipts` for one key of one store. The writer names only the store, the key, its producer version and its run. The database fills everything that carries evidence:
- `seen_row_ids`: every row of the key that one snapshot saw;
- `snapshot_not_before`: the receipt transaction's start;
- `visible_by`: a clock read after that snapshot;
- `receipt_xid`.

It answers one question with proof: *by `visible_by`, a reader of this key saw exactly these rows.*

This is G13's mechanism (G13 design §3), with one simplification. A `people_events` row can change after it is written, so a G13 receipt must store each row's state. A D1 row can never change, so a receipt binds row versions by id alone, and a reader checks each row's content against its `row_sha256`.

The fill trigger (`d1_receipt_fill`, `BEFORE INSERT ... FOR EACH ROW`), in order:
1. refuses caller values in the evidence fields;
2. refuses a store outside the three, before any catalog lookup, and refuses unless the store's three guards (`_insert_only`, `_no_truncate`, `_stamp`) are present and `ENABLE ALWAYS`;
3. reads every row of the key in one statement, which is one snapshot;
4. refuses a key with no rows, and any seen row still in progress. Within a snapshot, a visible row still in progress can only be this transaction's own, a subtransaction included. The check extends each `xmin` with the current epoch, as G13's step 4 does;
5. stamps `snapshot_not_before = transaction_timestamp()`, then `visible_by = clock_timestamp()`, `receipt_xid` and `seen_row_ids`;
6. refuses if a seen row was stored after `visible_by`, which would mean the server clock stepped back.

A statement trigger, `d1_receipt_first_write`, refuses a receipt unless it is its transaction's first write. So a receipt transaction holds one `INSERT ... SELECT` and nothing else.

Every function is created with `SET search_path FROM CURRENT`, and the path pinned is the stores' schema, then `pg_catalog`, then `pg_temp` last. A caller cannot shadow a store with a temporary table of the same name inside a trigger: by default `pg_temp` is searched first.

**Retiring a producer.** Receipts are never edited. If a producer version proves defective, readers drop it from the reviewer-qualified list, and its keys become `UNPROVEN` until a qualified producer receipts them again, later.

## 4. The replay rule

`analysis/d1_visibility.visible_at` decides, for one key at a cutoff C (for D1, the deadline D):
1. no row stored by C → `NOT_VISIBLE`;
2. of the receipts with `visible_by <= C` from qualified producers, the one that saw the most rows is chosen. None → `UNPROVEN`;
3. strict mode: a row stored by C that the chosen receipt did not see → `AMBIGUOUS`, because it may have committed by C;
4. otherwise `VISIBLE`, with exactly the seen rows.

Malformed evidence fails closed as `INCONSISTENT`:
- rows or receipts for two keys;
- a seen row that is not a row of the key;
- a seen row stored after `visible_by`;
- `snapshot_not_before` after `visible_by`;
- content that no longer hashes to its `row_sha256`;
- receipts whose seen sets are not nested.

It is sound for the reason G13 gives (§4.1). Every seen row committed before a snapshot taken before `visible_by <= C`, so nothing the answer reflects was invisible at C. That holds whatever the write clocks say. Strict mode is also exact, because `stored_at` is the transaction start, stamped by the database.

**How the statuses enter D1** (proposed; revision 10 adopts it). Each status below excludes the event, and every exclusion counts under §5.3 and §5.4 rule 1:

| Replay at D | Event |
|---|---|
| `VISIBLE`, one version | the input is available by D |
| `VISIBLE`, two or more versions | `EXCLUDED_REVISED_INPUT`, as `analysis/d1_selection.py` already does for a filing |
| `NOT_VISIBLE` | `EXCLUDED_LATE_INPUT` |
| `UNPROVEN`, `AMBIGUOUS`, `INCONSISTENT` | `EXCLUDED_UNKNOWN_AVAILABILITY` |

## 5. Producers and a session's timeline

Each producer receipts its own writes, as G13 §5.1 describes for the `people_events` writer:
- **after each chunk's transaction commits**, it opens a new transaction holding one `INSERT ... SELECT` receipt per key the chunk wrote;
- **at run start**, a sweep receipts every key with a row that no receipt has seen.

A late receipt is honest: it only moves `visible_by` later.

On a session day (times ET):

| When | What | Why then |
|---|---|---|
| through the day, at least every 15 minutes, and until D | the EDGAR collector stores and receipts new filings | an 8-K accepted before 15:55 has day 0 today, so D is tonight |
| 18:00 to about 19:30 | the price capture stores and receipts every candidate's bar for the day | `tiingo_pull` treats a bar as published from 18:00 |
| about 19:30 | the snapshot step stores and receipts the `security_master` snapshot for every filer stored so far, and the company list | every acceptance with day 0 today is before 15:55 |
| D (20:00) | cutoff | |
| after D | the universe and decision run replays every input at C = D, and writes the decision log | the calculation (clock 5) may come later; only inputs proven visible by D are used |

A filing stored after the snapshot but before D has no identity snapshot. Its event is excluded and counted.

**Seeding before the window is sound.** A receipt needs only to be before D. Earlier listing filings, which the venue rule reads back to EDGAR's start, and the warm-up bars of each 60-session window can be loaded and receipted once before the window opens. Their receipts then precede every forward D. The burn-in (plan item 9) is still needed to compute the breakpoints and to measure exclusions.

**Size.** Roughly:
- about 72,000 8-K and 8-K/A accessions a year (the G2 backfill held 1,012,647 for 2012–2025), plus the venue forms;
- one bar per candidate company per session, a few thousand rows a day;
- two snapshots a day;
- one small receipt per key written.

## 6. What this change ships, and what it does not

**Ships:**
- this document;
- the DDL sketch;
- the pure replay rule;
- 18 pure tests;
- 8 PostgreSQL tests, run locally against disposable PostgreSQL 14 and 15 containers, all passing.

Without a local test database the PostgreSQL tests skip. The CI step "D1 forward receipts PostgreSQL contract" runs them on PostgreSQL 15 with `REQUIRE_D1_RECEIPTS_PG=1`, which turns a skip into a failure. They prove:
- insert-only, also under `session_replication_role = replica`;
- the database-stamped `stored_at`;
- the receipt's refusals (caller evidence, not the first write, no rows, an unknown store, a guard not `ENABLE ALWAYS`);
- that a temporary table named like a store does not shadow it inside the receipt;
- one snapshot per kind and session;
- the replay over stored rows: `UNPROVEN` before the receipt, `AMBIGUOUS` after a revised bar is stored, and two versions after the next receipt.

**Does not ship, each a separate approval or PR:**
1. the migration (the operator's approval: section 7);
2. a PostgreSQL 14 run in CI (it was run locally here), landing with 1;
3. the three producers and their receipt steps (reviewed PRs);
4. their timers (plan items 4 to 6);
5. the reader that applies the replay rule to the stores at D;
6. the reviewer's qualification of each producer version and of the reader (§10.7). Until then every key is `UNPROVEN`;
7. any seeding run.

## 7. The exact ask for plan item 3 (the DDL)

When the migration PR is ready, the approval it needs is:

> **Approve merging the forward-D1 store migration PR.** Merging it applies its DDL to griddb: deploy.yml runs `alembic upgrade head` on every push deploy, so this one approval covers both the merge and the DDL. The migration is `docs/research/d1-forward-receipts-ddl-v0.sql` as reviewed, as one alembic revision. It:
> 1. creates four new insert-only tables, `d1_edgar_filings`, `d1_price_bars`, `d1_snapshots` and `d1_visibility_receipts`, with their sequences, unique constraints and three indexes. The runtime role `grid` gets `SELECT, INSERT` on the tables and `USAGE, SELECT` on their sequences, and nothing else;
> 2. creates four functions: `d1_reject_mutation`, `d1_stamp_stored_at`, `d1_receipt_first_write` and `d1_receipt_fill`. Each has its search_path pinned to the stores' schema, `pg_catalog` and then `pg_temp`;
> 3. creates 13 triggers, all `ENABLE ALWAYS`: `_insert_only`, `_no_truncate` and `_stamp` on each of the three stores, and `d1_receipt_first_write`, `d1_receipt_fill`, `d1_visibility_receipts_insert_only` and `d1_visibility_receipts_no_truncate` on the receipts;
> 4. touches no existing table, trigger, function or role.
>
> It writes no row, produces no receipt, changes no writer and starts nothing. Its downgrade drops the four tables only while all are empty.

**Before asking for that approval, the PR would:**
- pass an independent fresh-Claude review at its head sha;
- pass the migration-replay CI job;
- run `tests/test_d1_visibility_receipts_pg.py` on the migration itself, on PostgreSQL 14 and 15, in the CI step that fails when the tests skip.

The tables are new, so the deploy role owns them and no ownership check on an existing table is needed. Where the runtime role is also the owner, insert-only rests on the triggers rather than on the grant, as for `gateway_decision_records`.

## 8. Trust boundary and limits

- **Receipts are evidence against the runtime role, not the database owner.** A superuser or the tables' owner can disable triggers or write around them. Step 2 sees only the triggers' state at receipt time, not their history.
- **`retrieved_at` is the producer's claim.** The database bounds it by `stored_at` but cannot check it. Clock 4 rests on database clocks only.
- **A receipt proves visibility, not correctness.** Whether a bar or a filing is right is the producer's and the reviewer's question. Two versions of one key exclude the event; they are never resolved.
- **Nothing here covers history.** Rows retrieved after the fact for historical sessions keep their clock-4 status line (G13 design §8.1). Historical D1 stays parked.
