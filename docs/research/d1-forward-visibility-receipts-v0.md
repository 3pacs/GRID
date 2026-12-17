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
- `row_sha256`, the hash of the row's version, written by its producer and recomputed by readers (for a snapshot, `body_sha256` plays this part). `analysis/d1_visibility.row_sha256` fixes it: only the columns in `CONTENT_COLUMNS` (a filing's form, filer CIKs, acceptance instant, Items, 12(b) table and filer SIC codes; a bar's raw open, close, volume, dividend and split factor), numbers in their shortest exact decimal form and unquoted (never equal to a string), instants in UTC with microseconds, booleans and nulls kept, filer CIKs as ten-digit zero-padded strings and Items as EDGAR item numbers (`2.02`), each deduplicated and sorted, keys sorted, compact ASCII JSON. Observation metadata never makes a new version: retrieval and store clocks, producer, run, source URL, response bytes, request ticker;
- `producer_version` and `run_id`.

| Store | Key (one receipt per key) | Holds | Written by |
|---|---|---|---|
| `d1_edgar_filings` | accession | One row per distinct observation of an EDGAR filing: form, filer CIKs, acceptance instant (clock 2), Items for an 8-K, the 12(b) cover table for an 8-K or 10-K cover, each filer's SIC code from the filing's EDGAR header (`filer_sic`: every filer CIK mapped to its four-digit "STANDARD INDUSTRIAL CLASSIFICATION", or null when the header gives none), source URL, hash of the bytes fetched. It covers the 8-Ks of D1-F1 and D1-F2 and the forms the venue rule reads (8-A12B, Form 25 and 25-NSE, 10-12B, 8-K12B, 15-12B, 10-K and 10-KT covers, and their amendments). | the forward EDGAR collector (plan item 4) |
| `d1_price_bars` | permanent id and session date | One row per distinct version of a Tiingo daily bar by permanent id: the raw open, close, volume, dividend and split factor, and the response hash. Adjusted prices are not stored: Tiingo restates a past bar's adjusted prices after every later dividend or split, which would make false revisions. They are derived at read time from the raw fields. A changed raw value is a second version of its key. | the price capture (plan item 5) |
| `d1_snapshots` | kind and session date | One snapshot per kind per session, taken before D. `security_master`: the `security_master` and `security_identifiers` rows the universe run reads for that day's filers. `company_list`: Tiingo's company list (permanent id, ticker, active and depositary-receipt flags), which links tickers to permanent ids. On GRID's Tiingo plan it carries no sector outside the Dow 30 (`docs/reference/SMALLCAP_UNIVERSE.md`). The operator re-ruled on 2026-12-12 that sector comes from the 8-K header's SIC code (#1129), which `d1_edgar_filings.filer_sic` stores, and revision 10 fixes the SIC-to-ETF table. The body is gzip of `analysis/d1_visibility.snapshot_body`: every record in the same canonical form, each record counted once, records sorted by their text, one JSON array. `body_sha256` hashes that uncompressed text. So read order and a retry that read the same rows never change it, and `n_records` counts the records after deduplication. The columns each record carries and its type tag are fixed by the snapshot producer's PR (plan item 6), and its independent reviewer checks them before the producer is qualified. | `security_master`: the universe-and-identity run (plan item 6). `company_list`: the price capture, which needs the list first; the universe run reads the version stored by D (`docs/research/d1-forward-producers-v0.md` §3) |

**Clock 2 of a date-only filing.** EDGAR's filings before about 2001–2002 carry a filing date and no acceptance instant. The venue-history load (`docs/research/d1-forward-producers-v0.md` §7, `d1-venue-history-v2`) stores them with `acceptance_utc` at 00:00:00 New York time of the filing date, the instant EDGAR's submissions data gives. Its run record's `date_only` line marks each one, and its `source_url` is the `.hdr.sgml` URL. For this class clock 2 is the filing date. It never decides visibility, because receipts (clock 4) do, and the load refuses a date-only filing within a year of its `--until`.

An identical re-observation is the same version. The unique constraint refuses it, so producers insert with `ON CONFLICT DO NOTHING`. Two different versions of one key are two rows, and the reader sees both. A snapshot retaken with other content is a second version too, so a retake before D excludes that day's events as revised: it is a repair, and it is counted.

**Outcome prices are not inputs.** The day +1 open and the +5 and +20 closes are outcome-clock observations (§2.2), read under the outcome contract after each horizon matures. They need no clock-4 receipt. Revision 10 names the outcome contract.

**The decision log is not a table.** The run at D writes its decisions to an append-only, hash-chained `e2-stream-v1` file. Each decision cites the receipts its inputs rested on.

## 3. The receipt

A receipt is one append-only row of `d1_visibility_receipts` for one key of one store. The writer names only the store, the key, its producer version and its run. The database fills everything that carries evidence:
- `seen_row_ids`: every row of the key that one snapshot saw;
- `snapshot_not_before`: the receipt transaction's start. It is a lower bound on the snapshot only when the transaction takes its own. A transaction that imports an older snapshot (`SET TRANSACTION SNAPSHOT`) sees an earlier state. The replay rule never relies on this field, so it stays sound;
- `visible_by`: a clock read after that snapshot;
- `receipt_xid`.

It answers one question with proof: *by `visible_by`, a reader of this key saw exactly these rows.*

This is G13's mechanism (G13 design §3), with one simplification. A `people_events` row can change after it is written, so a G13 receipt must store each row's state. A D1 row can never change, so a receipt binds row versions by id alone, and a reader checks each row's content against its `row_sha256`.

The fill trigger (`d1_receipt_fill`, `BEFORE INSERT ... FOR EACH ROW`), in order:
1. refuses caller values in the evidence fields;
2. refuses a store outside the three, before any catalog lookup, and refuses unless the store's three guards (`_insert_only`, `_no_truncate`, `_stamp`) are present and `ENABLE ALWAYS`, and refuses a store that has a child table (`INHERITS`), whose rows would skip the guards, or row-level security enabled or forced, which could hide a stored row from the read. The reads below also use `ONLY`, as a second line;
3. refuses a price or snapshot key not in its one canonical form, `<id>|YYYY-MM-DD`, and splits it into the store's key columns, so the unique index serves the read. It then reads every row of the key in one statement, which is one snapshot;
4. refuses a key with no rows, and any seen row still in progress. Within a snapshot, a visible row still in progress can only be this transaction's own, a subtransaction or the receipt statement itself included. Each 32-bit `xmin` is widened to 64 bits by its signed 32-bit distance from the current xid. A subtransaction's xid is larger than its parent's, so widening by "same epoch unless larger", as G13 §3.4 step 4 words it, would miss it: the first review of this design reproduced a receipt accepted before its row committed. G13 carries the same wording and needs the same fix;
5. stamps `snapshot_not_before = transaction_timestamp()`, then `visible_by = clock_timestamp()`, `receipt_xid` and `seen_row_ids`;
6. refuses if a seen row was stored after `visible_by`, which would mean the server clock stepped back.

A statement trigger, `d1_receipt_first_write`, refuses a receipt unless it is its transaction's first write. So a receipt transaction holds one `INSERT ... SELECT` and nothing else.

Every function is created with `SET search_path = pg_catalog, pg_temp` in its own `CREATE FUNCTION`, and four plain `REVOKE` statements take `EXECUTE` from `PUBLIC`. No function is called to apply either: the fifth review showed that a pin applied by a `DO` block calling `format()` could be cancelled by a `format(text, name, text)` planted before the file ran. No user schema is on the path. Only `d1_receipt_fill` reads tables. It reads the stores as `ONLY <schema>.<store>`, with the receipts table's own schema (`TG_TABLE_SCHEMA`, so all four tables live in one schema) and bound parameters. It reads three catalogs, by schema: `pg_catalog.pg_trigger`, `pg_catalog.pg_inherits` and `pg_catalog.pg_class`. Every other name the functions use is a built-in.
- **Why no user schema.** A function or operator planted in any schema on the path wins whenever `pg_catalog` has no exact match for its argument types, even with `pg_catalog` first. Reviews two and three each back-dated a receipt this way: first with a same-named `clock_timestamp()` while `pg_catalog` came second, then with an exact-type `>=(numeric, integer)` that turned off step 4's in-progress check.
- **Why `pg_temp` last.** PostgreSQL never searches `pg_temp` for functions or operators, and every relation is named with its schema. It is still searched for type names, and listing it last means a temporary type cannot shadow a built-in one (by default `pg_temp` is searched first).
- The caller's own search_path is never changed.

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

A filing stored after the snapshot but before D has no identity rows stored by D. Its event is `EXCLUDED_LATE_INPUT`, counted.

**Seeding before the window is sound.** A receipt needs only to be before D. Earlier listing filings, which the venue rule reads back to EDGAR's start, and the warm-up bars of each 60-session window can be loaded and receipted once before the window opens. Their receipts then precede every forward D. The burn-in (plan item 9) is still needed to compute the breakpoints and to measure exclusions.

**Size.** Roughly:
- about 72,000 8-K and 8-K/A accessions a year (the G2 backfill held 1,012,647 for 2012–2025), plus the venue forms;
- one bar per candidate company per session, a few thousand rows a day;
- two snapshots a day;
- one small receipt per key written.

## 6. What this change ships, and what it does not

**Ships:**
- this document;
- the DDL, `docs/research/d1-forward-receipts-ddl-v0.sql`;
- the alembic revision `d1_forward_receipts_20261212`, whose `DDL` is that file byte for byte. It is not applied: merging it is the operator's approval in section 7;
- the pure replay rule;
- 37 pure tests;
- 78 PostgreSQL tests. They run the revision's own `upgrade()` through alembic and build its DDL, on disposable PostgreSQL 14 and 15.

Without a local test database the PostgreSQL tests skip. In CI they run with `REQUIRE_D1_RECEIPTS_PG=1`, which turns a skip into a failure: on PostgreSQL 15 in the step "D1 forward receipts PostgreSQL contract", and on PostgreSQL 14, griddb's major version, in the workflow `d1-receipts-pg14.yml`. That workflow also replays a fresh database in griddb's shape: a non-superuser owner, with `PUBLIC` holding `CREATE` on `public`. `alembic upgrade head` refuses there before step A and leaves nothing behind. After step A it applies, the tables are owned by the applying role, and a second upgrade applies nothing. The migration-replay job creates the writer role as a stand-in for step A and reports the tables' owner. They prove:
- insert-only on all four tables, also under `session_replication_role = replica`;
- the database-stamped `stored_at`;
- the receipt's refusals: caller evidence, not the first write, no rows, an unknown store, a non-canonical key, a guard not `ENABLE ALWAYS`;
- that a write in the receipt statement or a subtransaction is refused, and step 4 alone refuses a subtransaction's row when the first-write trigger is off. Both fail under the old widening;
- that a concurrent uncommitted row is not seen, and makes the strict replay `AMBIGUOUS` once it commits;
- a receipt under REPEATABLE READ;
- that a temporary table named like a store, with guard-named `ENABLE ALWAYS` triggers, does not shadow it inside the receipt. The schema-qualified reads are what protect the store here; the pin is not needed for it;
- that functions and exact-type operators planted in the stores' schema, with that schema first on the caller's path, change neither `stored_at`, the first-write check, step 4 nor the receipt's clocks. Unpinning `d1_stamp_stored_at`, `d1_receipt_first_write` or `d1_receipt_fill`, or putting the schema back on the pin, makes this test fail. `d1_reject_mutation` calls no function and reads no table, so its pin is defence in depth: no behaviour test needs it, and only the `proconfig` test checks it;
- step 6: a seen row stored after `visible_by` is refused;
- that a receipt lists exactly the rows of its own key in every store, with neighbouring keys present: two accessions, the same permanent id on another date, another id on the same date, the other snapshot kind, and another date. Each store's read was mutation-checked (key ignored, wrong column, `OR` for `AND`), and each mutation fails this test;
- that a store with a child table, or with row-level security enabled, is refused;
- the D1 writer role: `grid_d1_writer` holds exactly `SELECT, INSERT` on the four tables. Writing as it, a producer stores a bar and receipts it through the triggers, but cannot update, delete, truncate, switch a guard off or create in the schema. The build refuses a writer role that is missing, a superuser, holding CREATEROLE or BYPASSRLS, or a member of any role at all (the applying role, a plain role, a CREATEROLE role, a predefined role), with one test each. Granting the writer `UPDATE`, or removing either half of the writer-role check, fails these tests;
- that all four functions carry the pin and no `PUBLIC` `EXECUTE` (`pg_proc.proconfig` and `has_function_privilege`);
- that nothing planted before the file is applied binds into a table or runs, even with the planted schema ahead of `pg_catalog` on the path. The planted look-alikes are domains named `text` and `timestamptz`, the operators `=(name, name)`, `~(text, text)` and `>=(int4, int4)`, and the functions `cardinality`, `jsonb_typeof` and `transaction_timestamp`, each logging when it runs. After the build and an honest write to every table, every column type is `pg_catalog`'s, no CHECK or DEFAULT depends on a planted object, and the log is empty. Unqualifying a `text` or `timestamptz` column type, or the grant block's comparison, fails this test. The other column types and most CHECK operators have no planted look-alike here, so unqualifying just one of them fails no test (review ten measured this). The precheck refuses any look-alike before the build in any case;
- that all 13 triggers are `ENABLE ALWAYS`;
- the build-time precheck (section 8). Each of these stops the build before it creates anything, one test each:
  - a schema that an untrusted role owns, or that grants `CREATE` to an untrusted role or to `PUBLIC`, and `CREATE` on the database held by an untrusted role. The schema is tested on the build path and off it;
  - a function, operator, type or relation owned by such a role, on the build path and off it (the relation cases are a sequence named like a store's, and a view);
  - a cast whose source type, target type or function alone is owned by such a role (the cast's objects sit off the path);
  - an untrusted role that is a member of the applying role;
  - an extension owned by an untrusted role;
  - a database owned by such a role;
  - an untrusted role holding CREATEROLE or REPLICATION, or a member of `pg_execute_server_program`, `pg_read_server_files`, `pg_write_server_files`, `pg_read_all_data` or `pg_write_all_data`;
  - `TRIGGER` held by an untrusted role or `PUBLIC` on any table a trusted role owns, on the build path and off it;
  - a `SECURITY DEFINER` function owned by a trusted role, on the build path and off it, whose `search_path` is not pinned to exactly `pg_catalog, pg_temp`: unpinned, pinned without `pg_temp`, or with another setting only;
  - a transaction that is not READ COMMITTED.

  The PostgreSQL tests take step A's revoke on their own database first, and put it back at teardown.

  One test builds beside what griddb holds, or may hold while a deploy runs, and the build must apply. The applying role is a member of an untrusted role, as `grid` is of `ocmri_analytics_readonly`. An untrusted login session holds a temporary table, function, type and a cast on that type. Scanning other sessions' temporary schemas, counting a cast on another session's temporary type, or refusing membership in the other direction each fails this test.

  After the grants, the build also refuses a default privilege that handed another role `TRIGGER` on the new tables, one that handed the writer `UPDATE`, and one that handed the writer `UPDATE` on a sequence. A file applied in more than one transaction is refused at the end. One more test builds the file as a non-superuser owner, in a schema owned by `pg_database_owner` (PostgreSQL 15's default for `public`), then writes and receipts as the writer, which still cannot update a stored row.

  An object handed to such a role while the file runs is caught by the check at the end, and the refusal rolls back every table the file made. The precheck is pinned and gone after the build. Removing any of these fails these tests:
  - both calls, or the end call;
  - any one branch: schema owner, schema `CREATE`, database owner, relations, the cast's source type, target type or function leg, membership in a trusted role, extension owner, CREATEROLE, REPLICATION, the predefined roles, `TRIGGER`, `SECURITY DEFINER`, or the trust given to `pg_database_owner`;
  - narrowing the scan, the `TRIGGER` leg or the `SECURITY DEFINER` leg to the build path, or accepting any `search_path` setting, or any setting at all, as the definer's pin;
  - the isolation check or the one-transaction check;
  - any of the three checks after the grants.

  Trusting every role fails them too;
- the revision itself: `DDL` equals the file. After `upgrade()` the four tables are owned by the role that ran it and all 13 triggers are `ENABLE ALWAYS`. `downgrade()` refuses while any table holds a row, and on an empty build it leaves nothing;
- a retaken snapshot as a second version;
- the replay over stored rows: `UNPROVEN` before the receipt, `AMBIGUOUS` after a revised bar is stored, and two versions after the next receipt.

**Does not ship, each a separate approval or PR:**
1. step A (the operator's grant, revoke and `grid_d1_writer` role) and merging the revision, which applies it to griddb. Both are the operator's approval in section 7;
2. `grid_d1_writer`'s password, which the operator sets and which goes into the producers' configuration with their PRs;
3. the three producers and their receipt steps (reviewed PRs);
4. their timers (plan items 4 to 6);
5. the reader that applies the replay rule to the stores at D;
6. the reviewer's qualification of each producer version and of the reader (§10.7). Until then every key is `UNPROVEN`;
7. any seeding run.

## 7. The exact ask for plan item 3 (the DDL)

**Who connects as what, today.** This was checked from each service's configuration on 2026-12-12; only role names were read, no secrets.
- Every GRID service connects to griddb as one role, `grid`: the API, Hermes, the scheduler, the coordinator, the workers and the pullers they run.
- deploy.yml runs alembic with the same settings, so alembic connects as `grid` too.
- `grid` is not a superuser and cannot create roles. It owns the database.
- The milestone session's read-only check found that the schema `public` is owned by `postgres`. Its ACL is `postgres=UC`, `=UC`, and `USAGE` for `grid_sec_occ_writer` and `grid_sec_occ_reader`.
- `grid` holds no `CREATE` of its own on `public`. It creates there only through `PUBLIC`'s grant.
- In `public`, `grid` owns 1,461 objects and `postgres` owns 174. No other role owns anything there.
- `grid`'s search_path is `"$user", public`, and no schema `grid` exists.

So revoking `PUBLIC`'s `CREATE` alone would stop `grid` creating anything. That would break `alembic upgrade head` and every runtime `CREATE … IF NOT EXISTS`. And with one role for everything, an untrusted writer exists only once the D1 producers get a role of their own. The ask therefore has two steps.

The migration PR is ready, with alembic revision `d1_forward_receipts_20261212`. The approval it needs is:

> **Approve two steps for the forward-D1 stores.**
>
> **Step A, run as `postgres` (the superuser) in one transaction, before the migration PR merges:**
> ```sql
> BEGIN;
> GRANT CREATE ON SCHEMA public TO grid;       -- grid keeps CREATE on public, now explicitly
> REVOKE CREATE ON SCHEMA public FROM PUBLIC;  -- no other role can create there (PostgreSQL 15's default)
> CREATE ROLE grid_d1_writer LOGIN;            -- the D1 producers' role: no other attribute, no membership
> COMMIT;
> ```
> The grant comes before the revoke, in the same transaction, so `grid` never loses `CREATE`. The operator then sets `grid_d1_writer`'s password interactively. The password is never in the repository. It goes into the producers' configuration when their PRs land.
>
> **Step B: merge the forward-D1 store migration PR.** Merging it applies its DDL to griddb: deploy.yml runs `alembic upgrade head` as `grid` on every push deploy, so this approval covers both the merge and the DDL. The migration is alembic revision `d1_forward_receipts_20261212`. Its DDL is `docs/research/d1-forward-receipts-ddl-v0.sql` byte for byte, and a test checks that. It:
> 1. creates four new insert-only tables, `d1_edgar_filings`, `d1_price_bars`, `d1_snapshots` and `d1_visibility_receipts`, in one schema. They come with:
>    - their primary keys and sequences;
>    - CHECK constraints: the hash and accession formats, non-empty filer CIKs, `filer_sic` as a JSON object, the snapshot kind, `n_records >= 0`, the receipt's store, and `snapshot_not_before <= visible_by`;
>    - unique constraints and three indexes.
>
>    The tables are owned by `grid`, the role that runs the migration. `grid_d1_writer` is granted `SELECT, INSERT` on the four tables and `USAGE, SELECT` on their sequences, and nothing else. The migration refuses if:
>    - `grid_d1_writer` is missing, is a superuser, can create roles or bypasses row-level security;
>    - `grid_d1_writer` is a member of any role;
>    - after the grants, any other role holds a privilege on the four tables or their sequences;
>    - the writer holds more than these grants;
> 2. creates four functions: `d1_reject_mutation`, `d1_stamp_stored_at`, `d1_receipt_first_write` and `d1_receipt_fill`. Each is created with `SET search_path = pg_catalog, pg_temp`, and `EXECUTE` is revoked from `PUBLIC`. Only `d1_receipt_fill` reads tables: the stores, as `ONLY`, in the receipts table's own schema, and three catalogs, by schema;
> 3. creates 13 triggers, all `ENABLE ALWAYS`: `_insert_only`, `_no_truncate` and `_stamp` on each of the three stores, and `d1_receipt_first_write`, `d1_receipt_fill`, `d1_visibility_receipts_insert_only` and `d1_visibility_receipts_no_truncate` on the receipts;
> 4. touches no existing table, trigger or function, and creates no role (step A creates the role);
> 5. names every column type, and every function, operator and catalog it uses while being applied, in `pg_catalog` explicitly. It is applied on alembic's default search_path, on which `pg_catalog` is searched first;
> 6. first runs the build-time precheck (section 8), a temporary function dropped at the end of the file. It refuses to create anything unless all of these hold:
>    - neither the database nor any schema of it is owned by, or grants `CREATE` to, `PUBLIC` or any role other than the applying role and superusers. Only `pg_catalog` and other sessions' temporary schemas are left out;
>    - every function, operator, type and relation in those schemas is owned by the applying role or a superuser, and so are every cast's function and its two types. A cast on another session's temporary type is left out, because no other session can name that type;
>    - no other role is a member of the applying role or of a superuser, or owns an extension;
>    - no other role holds CREATEROLE or REPLICATION, or is a member of `pg_execute_server_program`, `pg_read_server_files`, `pg_write_server_files`, `pg_read_all_data` or `pg_write_all_data`;
>    - no other role, and not `PUBLIC`, holds `TRIGGER` on any table the applying role or a superuser owns;
>    - every function the applying role or a superuser owns that is `SECURITY DEFINER`, outside `pg_catalog` and `information_schema`, pins `search_path` to exactly `pg_catalog, pg_temp`;
>    - the transaction is READ COMMITTED.
>
>    `pg_database_owner` counts as the applying role when the applying role or a superuser owns the database. It runs again at the end and refuses unless that is the same transaction. alembic applies the whole revision as one transaction, so a refusal at either check leaves nothing behind.
>
> Without step A the precheck refuses, because `PUBLIC` holds `CREATE` on `public`. So if this PR were merged before step A, the deploy's `alembic upgrade head` would fail and leave nothing behind, and every later deploy would fail at that step until step A ran.
>
> It writes no row, produces no receipt, changes no writer and starts nothing. Its downgrade locks the four tables, refuses unless all are empty, then drops them and the four functions. Dropping `grid_d1_writer` and restoring `PUBLIC`'s `CREATE` would be the operator's own steps.

**What step A changes for existing code.** On 2026-12-12, outside `migrations/`, `tests/` and `docs/`, 155 files in this repository contain a `CREATE` statement (table, index, view, function, sequence, type, trigger, schema or extension). By directory:

| Directory | Files |
|---|---|
| `intelligence/` | 48 |
| `scripts/` | 40 |
| `ingestion/` | 12 |
| `api/` | 11 |
| `trading/` | 8 |
| 20 others | 4 or fewer each |

The full list is in the PR thread. Every one of them runs inside a GRID service or script, and every GRID service connects as `grid`. No file in the repository connects as any other role. `grid` keeps `CREATE` on `public` through step A's explicit grant, so each of them works as before.

The roles that lose `CREATE` are the ones that held it only through `PUBLIC`: the `ocmri*` roles and `grid_sec_occ_*`. None of them owns an object in `public` today. The migration PR re-checks the owners just before the ask. One more effect: `CREATE TABLE IF NOT EXISTS` needs `CREATE` on the schema even when the table exists, so a process of those roles that runs it in `public` would fail after step A. No GRID code connects as those roles; whoever runs them is told before the ask.

**Before asking for that approval, the PR would:**
- pass an independent fresh-Claude review at its head sha;
- pass the migration-replay CI job;
- run `tests/test_d1_visibility_receipts_pg.py` on the migration itself, on PostgreSQL 14 and 15, in the CI step that fails when the tests skip;
- report the role that owns the new tables after the migration replay (a deploy-role ownership check);
- report, read-only on griddb, everything the precheck reads:
  - the owner and ACL of the database and of every schema on `grid`'s path;
  - the owners of the objects in them;
  - any function, operator, type or domain there with a `pg_catalog` name.

  This way a refusal is known before the approval and not found during the deploy;
- report every role holding more than `SELECT, INSERT` on the four tables. A `TRIGGER` grant would let a role add a trigger that runs as every writer;
- report the roles holding CREATEROLE, the members of `pg_execute_server_program` and `pg_write_server_files`, and the default privileges. Read-only on 2026-12-12: only `postgres` holds CREATEROLE, neither server role has a member, and the two default-privilege entries are `postgres`'s, for objects `postgres` creates in another schema. None of them applies to what `grid` creates.

**What the pre-ask checks found.** These were read on griddb on 2026-12-12, read-only, in one `READ ONLY` transaction, on PostgreSQL 14.25. Only role names were read.

The precheck's inputs:
- **The database** is owned by `grid`. Only `grid` holds `CREATE` on it. `PUBLIC` holds `CONNECT` and `TEMPORARY`.
- **The path.** `grid`'s search_path is `"$user", public`. No schema `grid` exists, and no role or database setting changes the path.
- **`public`** is owned by `postgres`. Its ACL is `postgres=UC`, `=UC` (that is, `PUBLIC`), and `USAGE` for `grid_sec_occ_writer` and `grid_sec_occ_reader`. `PUBLIC`'s `CREATE` is the precheck's one finding, and step A removes it.
- **Objects in `public`.**
  - `grid` owns 1,461 relations, 31 functions and 650 types.
  - `postgres` owns 174 relations, 190 functions, 50 operators and 78 types.
  - No other role owns anything there.
- **Look-alikes.** Every object in `public` with a `pg_catalog` name belongs to `postgres`: the functions `avg`, `sum` and `gen_random_uuid`, and 50 operators such as `=`, `<` and `||`. They come from extensions (`vector`, `pg_trgm`, `pgcrypto`, `pg_stat_statements`). They are trusted under the model. The DDL names every operator and function in `pg_catalog`, so none of them binds.
- **Casts.** No cast involves a type or function owned by a role other than `grid` or a superuser.

The roles:
- **Attributes.** Only `postgres` is a superuser or holds CREATEROLE, REPLICATION or BYPASSRLS. `ocmri` holds CREATEDB, which creates other databases, not schemas in griddb.
- **Server and data roles.** No role is a member of `pg_execute_server_program`, `pg_read_server_files`, `pg_write_server_files`, `pg_read_all_data` or `pg_write_all_data`.
- **Members of trusted roles.** No role is a member of `grid` or of `postgres`. `grid` is itself a member of `ocmri_analytics_readonly`. That gives `grid` that role's privileges, and gives that role nothing of `grid`'s.
- **`TRIGGER`.** No role other than a table's owner, `grid` or `postgres` holds `TRIGGER` on any table, and `PUBLIC` holds it on none.
- **`SECURITY DEFINER`.** Outside `pg_catalog` and `information_schema`, griddb has no `SECURITY DEFINER` function at all.
- **Objects anywhere in griddb.** No role other than `grid` or `postgres` owns a schema, relation, function, operator or type in any schema of griddb. The schemas are `public`, `astrogrid` (owned by `grid`), `grid_graph` and `ag_catalog` (owned by `postgres`), and the catalogs. Outside `public`, only their owners hold `CREATE`, and `grid` holds `USAGE` on `grid_graph` and `ag_catalog`.
- **Extensions.** `age`, `pg_stat_statements`, `plpgsql` and `vector` are owned by `postgres`, and `pg_trgm` and `pgcrypto` by `grid`. No other role owns one.
- **Isolation.** griddb's `default_transaction_isolation` is `read committed`, and no role or database setting changes it, so the precheck's isolation check passes.
- **Password verifiers.** `password_encryption` is `scram-sha-256`, and `grid`'s verifier is SCRAM. This was read as booleans; no verifier was printed.
- **The eligibility migration's ownership fix.** `eligibility_core_20261122` logs an optional fix for a superuser to run (`OWNERSHIP_FIX_SQL`). It creates the NOLOGIN role `grid_eligibility_owner` and hands it a table and a function. It has not been run on griddb: that role does not exist. Under this model that role would be untrusted. Run before step B, the fix would make the build refuse. Run after it, it would break the standing condition (section 8), unless section 8 first lists the role as trusted. The operator should decide this before running that fix.

Everything else:
- **Default privileges.** There are two entries, both `postgres`'s. They grant `grid` rights on tables and sequences that `postgres` creates in schema `grid_graph`, so neither applies to what `grid` creates.
- **Event triggers.** None.
- **Name clashes.** No `d1_` table or function exists in `public`. `grid_d1_writer` does not exist yet.
- **Step A's other effects.** The `ocmri*` and `grid_sec_occ_*` roles own no object in `public`.
- **alembic.** griddb is at `opt_rec_basis_legacy_20261212`, this revision's parent. So this revision is the only one a deploy would apply. It runs in alembic's one transaction.
- **Grants on the four tables.** The tables do not exist yet. The migration replay reports their grants instead. After `upgrade()`, `grid_d1_writer` holds `SELECT, INSERT` on the tables and `USAGE, SELECT` on the sequences, and no other role holds anything. The build refuses any other outcome.

The replays:
- **PostgreSQL 14, in griddb's shape** (a non-superuser owner, and `PUBLIC` holding `CREATE` on `public`). Run locally and in `d1-receipts-pg14.yml`:
  - before step A, `alembic upgrade head` refuses with `CREATE on schema public held by PUBLIC` and leaves nothing behind;
  - after step A, it applies. The four tables are owned by the applying role, all 13 triggers are `ENABLE ALWAYS`, the temporary precheck is gone, and a second upgrade applies nothing.
- **PostgreSQL 15** (`public` owned by `pg_database_owner`, with no `PUBLIC` `CREATE`): it applies as soon as the writer role exists.
- **The migration-replay job** reports that the tables are owned by `grid`, the role alembic runs as.

**Ownership and what it means.** `grid` owns the tables, and every GRID service runs as `grid`, so every GRID service is trusted. Any of them can disable a trigger, write around it and enable it again. Step 2 of the receipt sees only the triggers' state at receipt time, so receipts do not defend against that.

The producers write as `grid_d1_writer`, which owns nothing. Against it, insert-only rests on the grants and on the triggers, and it cannot alter a trigger or a table. So, while section 8's standing condition holds, a receipt is evidence against the producers' role and every other role except `grid` and superusers. The condition matters here: a role with CREATEROLE could grant itself `grid` and so become the owner. Against `grid` it shows only that code following the reviewed path wrote what the receipt lists (sections 8 and 9).

An owning role used by nothing but the D1 migration would shrink the trusted set further. It would change how GRID's migrations run, so it is not part of this ask.

## 8. Threat model

Reviews three, six and seven each found one object that could be planted before the build: an operator, a function in a CHECK, and a domain named like a type. Review eight found a later route to the same end. This section names who the design trusts, so that reviews judge a whole class at once. **A review finding inside this model blocks the merge. A finding outside it is recorded as a note.**

**Trusted:**
- the deploy role, `grid`. It applies the file and owns the tables, functions and triggers. Every GRID service is trusted with it, because all of them connect as `grid` (section 7). So is anything that runs as `grid`, including a bug in a GRID service or anyone who holds `grid`'s password;
- every database superuser: `postgres`;
- every member of a trusted role, since a member can act as that role;
- the database server, its clock and its catalogs. Clock 4 rests on database clocks only (section 9).

**Not trusted:**
- `grid_d1_writer`, the role the D1 producers write as. Step A creates it, and the migration grants it only `SELECT, INSERT` and the sequences;
- every other role, including `grid_sec_occ_reader`, `grid_sec_occ_writer` and the `ocmri*` roles that share griddb.

**The split is real only with the writer role.** Today GRID has one role. Without `grid_d1_writer`, the untrusted writer would be `grid` itself, the owner, and the split would exist only on paper. That is why the role is part of the section 7 ask. It is also why the migration refuses a writer role that is missing, carries superuser, CREATEROLE or BYPASSRLS, or is a member of any role. Membership of any kind is refused, not only membership of `grid`: review nine reached the owner through a role the writer was a member of, which held CREATEROLE.

**A standing condition of the deployment: no untrusted role can create objects on the owner's path.** A role that can create in, or owns, a schema on the search_path of a session running as the tables' owner is in effect the owner. It can plant an object that the owner's next ordinary query resolves to, and that object then runs as the owner.

Review eight showed this after the build. It planted an exact-type operator `=(varchar, varchar)`. `pg_catalog` has no such operator, so the planted one wins even with `pg_catalog` first. It ran inside an `UPDATE` shaped like alembic's version stamp, switched a store's guard off, rewrote a receipted bar, and switched the guard back on.

So the model requires that `PUBLIC` and every untrusted role:
- hold no `CREATE` on, and own no schema in, any schema of the database, and own no object in it outside their own temporary schema. An object another role owns runs that role's code as whoever uses it: a view that calls its owner's function runs the function as the reader, `grid` included. Review ten noted this, and the first review of the migration reproduced it;
- are not members of a trusted role, and own no extension. An extension's owner can drop it, and with `CASCADE` whatever a trusted role built on it;
- hold no `CREATE` on the database, and do not own it. `CREATE` on the database would let a role create a schema named `grid`, which `"$user"` puts first on `grid`'s path;
- hold no CREATEROLE. Up to PostgreSQL 15, CREATEROLE can grant membership in any role that is not a superuser, `grid` included, so its holder can become the owner. Review nine did exactly this and rewrote a receipted bar;
- are not members of `pg_execute_server_program` or `pg_write_server_files`. Either one acts as the server's operating-system user, which can reach the database as a superuser;
- cannot read the owner's password verifier: no REPLICATION, and no membership in `pg_read_server_files` or `pg_read_all_data`. Review ten read a SCRAM verifier through `pg_read_all_data`; with an md5 verifier that is a login as the owner. `pg_write_all_data` is refused with them, because it writes every table;
- hold no `TRIGGER` on any table a trusted role owns, in any schema. A trigger runs as whoever writes the table, so a trigger on any table `grid` writes runs code as `grid`. Review ten did this through a temporary function and rewrote a receipted bar;
- cannot call a `SECURITY DEFINER` function of a trusted role that does not pin its `search_path` to `pg_catalog, pg_temp`. The pin is needed, not enough: a pinned definer function that creates a temporary table and then writes it can still meet the caller's own temporary table and trigger. A trusted `SECURITY DEFINER` function is outside this design; griddb has none, and adding one needs its own review against this section. An unpinned one runs with its caller's path, so the caller chooses what its names resolve to. A pin that does not name `pg_temp` searches the caller's temporary schema first for tables, so a caller's temporary table with a trigger runs the caller's code as the definer;
- hold no privilege on the four tables or their sequences, apart from the writer's `SELECT, INSERT` and the sequences' `USAGE, SELECT`. A `TRIGGER` grant lets a role attach a trigger, possibly calling a function in its own temporary schema, that runs as every writer, the owner included.

`pg_database_owner` counts as trusted when the database's owner is trusted, since that owner is its only member. A member of a trusted role could act as it, so the build refuses any untrusted member of a trusted role.

These hold at build time and afterwards:
- step A establishes the condition for `public`;
- the precheck enforces it across the database when the file is applied;
- afterwards it is a property of the deployment, which the migration PR reports on. No code here can keep it in place.

**Out of scope: actors who can already rewrite anything.** These actors can disable a trigger, write around it and re-enable it, replace a function, or drop a table:
- anyone who can create or alter objects in the target schema as its owner;
- anyone who owns the tables, which today means `grid` and every GRID service;
- any superuser.

Receipts do not defend against them. Review findings that need such an actor are notes, not blockers. The same goes for:
- event triggers, which only a superuser can create;
- the server binaries, the host, backups and replication.

**In scope: what an untrusted role must not be able to do.**
- **Before or during the build: plant an object that binds into the stores or runs as their owner.** Under the standing condition an untrusted role cannot plant anything at all. Three layers stop it even so, and the third enforces the condition:
  - every name the file uses while it is applied is qualified to `pg_catalog`;
  - every function's `search_path` is pinned to `pg_catalog, pg_temp`;
  - the **build-time precheck** refuses the build outright on any of these:
    - the database, or any schema of it (other than `pg_catalog` and other sessions' temporary schemas), owned by or granting `CREATE` to `PUBLIC` or a role that is neither the applying role nor a superuser;
    - a function, operator, type or relation in any such schema owned by such a role;
    - such a role that is a member of a trusted role, or owns an extension;
    - a cast whose function or either type is owned by such a role. Casts are in no schema, so every cast is checked, except a cast on another session's temporary type;
    - an untrusted role that holds CREATEROLE or REPLICATION, or is a member of `pg_execute_server_program`, `pg_read_server_files`, `pg_write_server_files`, `pg_read_all_data` or `pg_write_all_data`;
    - `TRIGGER` held by an untrusted role or `PUBLIC` on any table a trusted role owns, in any schema;
    - a `SECURITY DEFINER` function a trusted role owns, outside `pg_catalog` and `information_schema`, whose `search_path` is not pinned to exactly `pg_catalog, pg_temp`;
    - a transaction that is not READ COMMITTED. Under REPEATABLE READ the end check would not see what was committed while the file ran;
    - an end check in a different transaction from the start check (psql without one transaction, say). The start records its transaction id, and the end refuses unless it sees the same id.

  After the grants, the file also refuses any privilege on the new tables or sequences held by a role other than the owner and the writer, or more than `SELECT, INSERT` (on a sequence, `USAGE, SELECT`) held by the writer. Default privileges could otherwise hand them out as the tables are created.

  The precheck runs before the first `CREATE` and again after the last, in the same transaction, so a refusal at the end rolls back everything. The first two layers keep a planted name from binding. The precheck removes the whole class before it is reached: any object in the database that a role other than the deploy role or a superuser owns.
- **At run time: change or remove a stored row or receipt, forge a receipt's evidence, or make a receipt see rows that are not its key's committed rows.** `grid_d1_writer` holds no `UPDATE`, `DELETE`, `TRUNCATE` or `TRIGGER` grant and owns nothing, so it cannot switch a guard off. The insert-only triggers, the stamp trigger and the receipt triggers (sections 2 and 3) stop the rest. The stores are read as `ONLY` in the receipts' own schema, and a child table or row-level security on a store is refused. A test writes and receipts as the writer role and checks each refusal.

**What a review is asked to judge.** Within this model, a review asks two questions.

First, can `grid_d1_writer`, or any other untrusted role, holding at most `SELECT, INSERT` on the stores:
- make a receipt show something other than its key's committed rows at its clock;
- make an object bind into the stores or run as their owner?

Second, can the file be applied without the precheck or the writer-role check refusing it, in any of these cases:
- the standing condition is broken;
- an untrusted object is anywhere in the database;
- an untrusted role can make itself the owner;
- the writer role is trusted?

**Consequences for today's deployment.**
- **The precheck trusts the applying role.** That role is `CURRENT_USER`, which is `grid`, so the precheck accepts anything any GRID service owns.
- **Run-time guarantees depend on the role.** Against `grid_d1_writer` and every other role, they hold through the grants and the triggers. Against `grid`, they hold only for code that follows the reviewed path.
- **A role split alone would not close review eight's route.** That route needs only `CREATE` on the owner's path, not the owner's role. The standing condition closes it, whichever role owns the tables.

**What the writer can still do with `INSERT` alone.** None of these changes what a receipt shows about a stored row, and each is in scope for the producers' qualification, not for the triggers:
- store a fabricated first version of a key, under any `producer_version`. All three producers share the role, so the database cannot tell which producer wrote a row. A receipt proves visibility, not correctness (section 9);
- store a second version of a key, which makes the event `EXCLUDED_REVISED_INPUT`;
- hold a transaction open across D, so the strict replay sees `AMBIGUOUS` once it commits;
- take sequence values, so row ids have gaps. Row ids carry no meaning.

Each of these can only remove an event from a look, or put in a wrong value that a correct producer would not. One writer role per producer would let the database tell the producers apart; it is left for the producers' PRs.

**Residual.** Under the standing condition no untrusted role can create on the path, so nothing can be planted while the file runs. Suppose the condition were broken during the run only:
- the end check would refuse whatever was still present, since it reads under READ COMMITTED;
- an object created and dropped again between the two checks binds nothing that survives the drop. A dependent the file made would refer to a dropped object, which fails when used, and nothing the file runs at build time calls it.

## 9. Trust boundary and limits

- **Receipts bind `grid` only to the reviewed code path.** `grid` owns the tables (section 7), and every GRID service runs as `grid`. It, any superuser, and anything that runs as either can disable a trigger, write around it and re-enable it. Step 2 sees only the triggers' state at receipt time, not their history. The producers' role, `grid_d1_writer`, cannot do any of that: it owns nothing and holds only `SELECT, INSERT`. Each producer's qualification (§10.7) checks three things: that it writes as `grid_d1_writer`, that it never alters a trigger or a table, and that every write goes through the stores' insert path.
- **`retrieved_at` is the producer's claim.** The database bounds it by `stored_at` but cannot check it. Clock 4 rests on database clocks only.
- **A receipt proves visibility, not correctness.** Whether a bar or a filing is right is the producer's and the reviewer's question. Two versions of one key exclude the event; they are never resolved.
- **Step 2 checks three guards by name.** It does not notice an extra trigger on a store, or the receipts table's own triggers being switched off. Both are owner actions, inside the ownership limit above.
- **Build time.** The build-time precheck (section 8) refuses the build if an untrusted role owns an object on the path or a cast. Independently, everything the file names while it is applied is named in `pg_catalog` explicitly:
  - every column type (`pg_catalog.text`, `pg_catalog.timestamptz` and so on);
  - every function and operator in a CHECK or DEFAULT (`pg_catalog.cardinality(...)`, `OPERATOR(pg_catalog.~)`);
  - the grant block's catalog, comparison and type.

  A column type, a CHECK or a DEFAULT binds when the file is applied, and afterwards runs as every writer, the owning role included. A look-alike that bound would therefore act as the owner. Reviews six and seven showed this, with a `cardinality(text[])` and with a domain named `timestamptz`: each rewrote an already-receipted bar. With every name qualified, no planted name binds, whatever the path's order. The migration also keeps alembic's default path, on which `pg_catalog` is searched first. The `CREATE TRIGGER` lines name functions this file has just created in the target schema, which is first on the path, so creating them would fail if a same-named one already existed there.
- **Other owner actions.** Step 2 refuses child tables and row-level security. Those, and switching a guard off, are owner actions inside the ownership limit above.
- **A writer can supply its own `row_id`.** Any role with `INSERT`, not only the owner, can do it, because a serial column accepts a caller's value. A role could take the next id ahead of the sequence, and a producer's next insert would then fail on the primary key. That blocks a write. It cannot forge or alter a receipt: a receipt lists the ids it saw, and rows are immutable.
- **The reader** decodes JSONB numbers as `Decimal`, so it recomputes `row_sha256` exactly as the producer did. It treats a `row_sha256` that raises (a `filer_sic` not covering the filer CIKs, say, which the CHECK does not catch) as `INCONSISTENT`. It reads `ONLY d1_visibility_receipts` and refuses a receipts table with a child table or row-level security, as step 2 does for the stores.
- **Writing a SIC code.** The collector writes each filer's header line "STANDARD INDUSTRIAL CLASSIFICATION: … [NNNN]" as the bracketed digits, zero-padded to four. A filer whose header has no such line, or whose code is not one to four digits, is written as null. That rule belongs to the collector's reviewed code, so two producer versions cannot write the same header differently without a review.
- **A frozen row more than 2³¹ transactions old.** Its `xmin` still holds the raw xid after `VACUUM FREEZE`. Widened, it reads as a future xid, and `pg_xact_status` raises an error. Such a key can no longer be receipted. That fails closed, as G13 states for its own case. D1 receipts a key within its session, so it does not arise in use.
- **A producer re-pulls a stored session's bar only to repair it.** A re-pull that returns a different raw value is a second version, and it excludes the events that read it. The price capture stores each session's bar once, and warm-up seeding loads only sessions not yet stored.
- **A retired producer's rows.** Receipting a key again lists every row of the key, a retired producer's included. The reader must therefore check each seen row's `producer_version` against the qualified list too, not only the receipt's.
- **Numbers.** `row_sha256` writes each number exactly as stored, with trailing zeros dropped. It never rounds.
- **A withdrawal is not represented.** Contract §2.1 asks receipts to cover retractions. A forward D1 row is an observation, never retracted, and the stores have no withdrawal row. If a source withdraws a filing or a bar before D, the stores still show it. That limit is stated, not solved. The decision is made at D from what was observed.
- **Nothing here covers history.** Rows retrieved after the fact for historical sessions keep their clock-4 status line (G13 design §8.1). Historical D1 stays parked.
