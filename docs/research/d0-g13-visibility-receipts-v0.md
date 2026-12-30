# G13: durable exact-version post-commit visibility receipts for `people_events`, v0 (DESIGN, source-only)

| Field | Value |
|---|---|
| Gap | G13, contract `d0-contract-v0` revision 8, §2.1 clock 4 and §9 (issue #1129) |
| Status | **DESIGN, source-only.** Not qualified, not CLOSED. No migration, no writer change, no receipt has been produced anywhere |
| Proposed owner | people_events owner (contract §9). Drafted by Claude (research owner) |
| Reviewer | an independent fresh-Claude reviewer session (contract §10.7). Its review of this document is a source review: it qualifies no producer |
| Scaffolding in this change | `intelligence/people_events_pipeline/visibility.py` (pure: state hash and the replay rule, imported by nothing) and `tests/test_people_events_visibility.py` |
| Does not change | the pinned contract body, `FROZEN_SPEC`, `VERIFIER_ACCEPTED`, `allowed_signers`, any input's clock-4 state, any table, timer or service. Nothing here admits an input or a hypothesis |
| Owner ruling (2026-12-11, #1129) | "make clock 4 a status line": option B of §8.1. For inputs retrieved after the fact, clock 4 is a status line on each input (`durable_visibility.status_line`, beginning "clock 4: no receipt shows"), not a gap and not one of G13's open items. `analysis/d0_manifest.py` (`clock4_status_line_errors`) and `tests/test_d0_clock4_status_line.py` hold it |

The contract's G13 row asks for three things: a source-only design that links durable receipts to the
canonical `people_events` pipeline, a disposable-PostgreSQL concurrency test plan, and nothing more (no
second materializer, no historical repair, no runtime activation). §3 to §5 are the design, §7 is the test
plan. §8 answers a related question: what clock 4 can mean for inputs retrieved after the fact. It laid out
the owner's question without deciding it; the owner has since ruled (§8.1): a status line, not a gap.

---

## 1. The gap

Clock 4 (contract §2.1) is **when the exact version became visible to readers after commit.** A decision at
cutoff C may use a value only if that version was visible by C. In PostgreSQL a row version becomes visible
when its writing transaction commits, and no stored clock in `people_events` records that moment:

| Clock that exists | What it is | Why it is not clock 4 |
|---|---|---|
| `people_events.ingested_at` | `DEFAULT now()`: the writing transaction's **start** | earlier than the commit by the rest of the transaction (a writer chunk is up to 20,000 rows) |
| `people_event_revisions.recorded_at` | `clock_timestamp()` in the AFTER UPDATE trigger | read **before** commit |
| `superseded_at`, `retracted_at`, a superseding version's `known_at` | the writer's `observed_at`, "the moment the inputs finished loading" (`writer.apply_write_plan`) | set before the transaction even starts |
| `known_at` | first public availability (clock 2) | not a GRID clock at all; it can also **tighten later** (`tighten_known_at`), so today's value was not the stored value earlier |
| `people_events_runs.finished_at` | `clock_timestamp()` in a transaction after the run's last chunk committed | post-commit, but it is an updatable row (the grant includes UPDATE), it binds no row state, and it covers only the run's own writes, not later updates by other runs |

So a reader today who filters `known_at <= C` (and the superseded/retracted ends) reconstructs **what had
been written**, with clocks that can all sit before the commit. A reader at C saw **what had committed by
C**. The two differ while a write is in flight, and they differ for every tightened `known_at`: the current
row says the act was known at K₀, while until the tightening committed the stored value was a later K₁.

`market_state_daily` met the same problem and named it the same way (`migrations/versions/market_state_revs_20261125.py`:
"A mutation clock is not commit visibility"). This design gives `people_events` a post-commit receipt
instead of another mutation clock.

## 2. Mechanisms considered and not chosen

| Mechanism | Why not (for v0) |
|---|---|
| `track_commit_timestamp = on` + `pg_xact_commit_timestamp(xmin)` | A server setting that needs a restart (a service change, outside this gap's authority). The timestamp hangs off `xmin`, which changes on every UPDATE and is lost when the tuple is frozen or the commit-timestamp log is truncated; it is not in a dump; it binds no row state. Usable later as a cross-check, not as the durable receipt |
| Logical decoding (a replication slot reading commit records) | Exact commit times, but needs `wal_level = logical`, a slot and a consumer service: runtime activation and service changes. A possible v1 that would narrow the ambiguity windows of §4; the receipt table below stays the durable record either way |
| `people_events_runs.finished_at` | Post-commit, but mutable and state-free (§1). Corroboration at most |
| Any pre-commit clock (`ingested_at`, `recorded_at`, `observed_at`) | Not post-commit (§1). They are still useful as **lower** bounds on a commit, which §4 uses |
| A second table maintained by a separate job | Would be a second materializer of `people_events` content. Refused by the gap row |

## 3. The receipt

### 3.1 Definition

A **durable exact-version post-commit visibility receipt** is one append-only row, written by the database
in a transaction separate from the writes it covers, for one act key `(channel, dedup_key)`. It records:

- **`states`**: every `people_events` row of that key (all versions: current, superseded, retracted) as the
  receipt's snapshot saw them, reduced to the columns a reader can see change (`STATE_COLUMNS` in
  `visibility.py`: `id`, `channel`, `dedup_key`, `known_at`, `known_at_basis`, `actor_id`, `actor_id_basis`,
  `entity_cik`, `security_id`, `echo_of`, `source_refs`, `n_sources`, `n_source_rows`, `confidence`,
  `content_hash`, `superseded_at`, `superseded_by`, `retracted_at`, `retraction_reason`);
- **`seen_row_ids`, `seen_revision_ids`**: exactly which writes (row inserts and logged
  `people_event_revisions` updates) that snapshot saw;
- **`visible_by`**: a clock read **after** the snapshot was taken. Every seen write had committed before the
  snapshot, so `visible_by` is an upper bound on each of their commits. It is never a pre-commit clock;
- **`snapshot_not_before`**: the receipt transaction's start (`transaction_timestamp()`), a lower bound on
  the snapshot at every isolation level (diagnostic: it measures receipt latency; the replay does not use it);
- **`key_state_sha256`**: the binding hash (§3.2), computed by readers from the stored `states`, never by SQL;
- **`producer_version`**, **`run_id`**, **`receipt_xid`** (`pg_current_xact_id()`).

It answers one question with proof: *by `visible_by`, a reader of this key saw exactly these row versions.*
A receipt is an upper bound on when a version became visible. It is never a claim that the version was
not visible earlier.

### 3.2 Binding to a row version

- **The row state.** `canonical_state` reduces a row to `STATE_COLUMNS` in canonical form: timestamps as
  UTC ISO-8601 with microseconds, `source_refs` as a sorted, de-duplicated list of `source|record` strings,
  integers as integers. `state_sha256` hashes it (sorted keys, compact separators, UTF-8).
- **The key.** `key_state_sha256` hashes the `id:state_sha256` lines of every row of the key in id order.
  The database stores `states` (append-only, DB-written); readers compute the hash in Python from them, and
  it is the hash a manifest receipt cites. So no SQL text has to equal Python's canonical form byte for byte.
  One receipt covers all versions of an act together, so a supersession (the old row ends, the new row
  starts, both in one writer transaction) is always seen whole or not at all.
- **Descriptive columns** (`event_time`, `direction`, `size_usd`, `transaction_code`, `provenance`, …) are
  immutable under `people_events_guard` (migration `people_events_v2_20261001`), so `id` plus `content_hash`
  bind them. Every column the guard leaves mutable is in `STATE_COLUMNS` (including `confidence`, which no
  current path updates). The receipt trigger refuses to run unless that guard, the revision trigger and the
  version-floor trigger are present and set `ENABLE ALWAYS` (§3.4); the binding rests on them.
- **Writes.** A row's write is its insert, with pre-commit clock `ingested_at` (the transaction start). An
  update's write is its revision, with pre-commit clock `recorded_at`. Rows and revisions are never deleted,
  so the live tables always give a key's complete write list.

### 3.3 Corrections, retractions and every other change

Every change the canonical writer makes is either a row insert or an UPDATE that the AFTER UPDATE trigger
logs as a revision. So every change is a write with an id and a pre-commit clock, and the **next** receipt
of the key records the resulting state:

| Writer op (`plan.py`) | Writes | What the next receipt shows |
|---|---|---|
| `insert` | one row | the new row, current |
| `add_sources`, `tighten_known_at` | one revision | the row with grown refs or an earlier `known_at`. A replay before this receipt still uses the earlier receipt's later `known_at`: a tightening is never read back into the past (§4) |
| `enrich_identity` | one revision | the stronger actor id or CIK |
| `supersede` (a source corrected the act) | one revision on the old row + one new row, one transaction | the old row with `superseded_at`/`superseded_by`, and the new current version, in the same receipt |
| `retract` (absent from a complete scan) | one revision | the row with `retracted_at`: no current version |
| `actor_conflict`, `report_only`, `unchanged` | nothing | no new receipt needed |
| rule change (`rules.KEY_VERSION` bump) | new keys | receipts per new key; the old namespace keeps its own |

**Receipts are themselves corrected by retraction, never by edit.** A receipt is DB-stamped and cannot be
updated. If a producer version proves defective (for example a canonicalisation bug), readers stop
accepting receipts with that `producer_version`: the gated reader accepts only producer versions on a list
the reviewer qualifies (§5.4). Their keys fall back to UNPROVEN until a qualified producer receipts them
again, with a later `visible_by`. Nothing is deleted.

### 3.4 Storage sketch (NOT a migration)

The sketch below is for review only. It is not in `migrations/`, it is not applied anywhere, and applying it
to griddb is DDL on production, which needs its own owner approval (§6).

```sql
-- SKETCH ONLY: not a migration, not applied anywhere.
CREATE TABLE people_event_visibility_receipts (
    receipt_id          BIGSERIAL PRIMARY KEY,
    channel             TEXT NOT NULL,
    dedup_key           TEXT NOT NULL,
    producer_version    TEXT NOT NULL,
    run_id              TEXT,
    -- Filled only by the trigger below; a caller-supplied value is refused.
    receipt_xid         xid8,
    snapshot_not_before TIMESTAMPTZ,
    visible_by          TIMESTAMPTZ,
    states              JSONB,     -- raw STATE_COLUMNS per row; readers canonicalise and hash
    seen_row_ids        BIGINT[],
    seen_revision_ids   BIGINT[],
    CHECK (snapshot_not_before <= visible_by)
);
CREATE INDEX ON people_event_visibility_receipts (channel, dedup_key, visible_by);
```

Two triggers fill and guard each receipt.

A `BEFORE INSERT ... FOR EACH STATEMENT` trigger, `people_event_receipt_first_write`, refuses the statement
unless `pg_current_xact_id_if_assigned() IS NULL`: the receipt statement must be the transaction's first
write, so a receipt transaction holds one multi-row `INSERT ... SELECT` and nothing else. This is the second
of two guards against a receipt seeing its own transaction's writes; step 4 below is the one soundness rests on.

A `BEFORE INSERT ... FOR EACH ROW` trigger, `people_event_receipt_fill`, does all of the following, in order:

1. Refuses the row if the caller supplied any of `receipt_xid`, the two clocks, `states` or the seen-id
   arrays. A writer can name only the key, its run and its producer version.
2. Refuses unless `people_events_guard_trg`, `people_events_revision_trg` and
   `people_events_version_floor_trg` exist with `pg_trigger.tgenabled = 'A'` (`ENABLE ALWAYS`, so
   `session_replication_role = replica` cannot skip them). The receipt triggers themselves are `ENABLE ALWAYS`.
3. Reads, **in one SQL statement** (one snapshot), every row of the key (its `STATE_COLUMNS`, `ingested_at`
   and `xmin`) and every revision of those rows (id, `recorded_at`, `xmin`).
4. Refuses if the key has no rows, or if **any** seen row or revision is still in progress:
   `pg_xact_status(x) = 'in progress'`, where `x` is the seen `xmin` extended to `xid8` with the epoch of
   `pg_current_xact_id()` (one epoch back when the `xmin` is above the current low 32 bits). Within a
   snapshot, a visible write that is still in progress can only be this transaction's own, including one made
   in a subtransaction (`SAVEPOINT`, SQLAlchemy `begin_nested()`, a PL/pgSQL `EXCEPTION` block), whose xid
   differs from the top-level one. Every other visible write has committed. A frozen tuple keeps its raw
   `xmin` and can alias the current xid after 2^32 transactions; that refuses falsely and fails closed. A
   status the server no longer keeps (NULL) belongs to a transaction long finished, which cannot be in progress.
5. Stamps `snapshot_not_before = transaction_timestamp()`, then, after step 3, `visible_by =
   clock_timestamp()` and `receipt_xid = pg_current_xact_id()`.
6. Refuses if any seen write's pre-commit clock is later than `visible_by` (the server clock stepped back).
7. Stores `states` as the raw `STATE_COLUMNS` of each seen row (`jsonb_build_object`). Canonical form and
   hash are the reader's (§3.2).

Guards follow the house pattern: `BEFORE UPDATE OR DELETE` and `BEFORE TRUNCATE` refuse (as on
`people_event_revisions`), and the runtime role gets `SELECT, INSERT` only, so append-only is also a
privilege. The same migration should also:
- switch the three existing people_events triggers to `ENABLE ALWAYS` (`ALTER TABLE people_events ENABLE
  ALWAYS TRIGGER people_events_guard_trg`, and likewise `people_events_revision_trg` and
  `people_events_version_floor_trg`; today they are plain `ENABLE`, which step 2 would refuse), and create
  the receipt triggers `ENABLE ALWAYS`;
- refuse a caller-supplied `people_events.ingested_at` that is not `now()`;
- refuse a direct INSERT into `people_event_revisions`: a `BEFORE INSERT` trigger on it that raises when
  `pg_trigger_depth() < 2` (inside that trigger the depth is 1 for a direct INSERT and 2 when the insert
  comes from `people_events_revision_trg`), as `market_state_daily_revisions` does. Today the runtime role may insert revisions, and a forged one with a
  future `recorded_at` would leave its key permanently unreceiptable: closed, but a denial of service.

As §4 shows, a forged write clock cannot create look-ahead; it can only make strict replay less exact.
**Trust boundary:** soundness assumes the receipt triggers ran as written. A superuser or the table owner can
disable triggers or write rows around them, and step 2 sees only the triggers' state at receipt time, not
their history. The receipts are evidence against the runtime role, not against the database owner.

**Size.** One receipt per changed key per writer chunk. GRID's historical rows (§8) get no receipts; it is
right that they stay UNPROVEN. So receipts accrue only for forward writes: roughly one small JSON row per
changed act.

## 4. The replay rule (`visibility.visible_at`)

For one key at decision cutoff C, given its receipts and its complete write list:

1. If no write to the key had started by C → `NOT_VISIBLE` (the act did not exist in GRID yet).
2. Of the receipts with `visible_by <= C`, take the one whose seen set is largest. If there is none →
   `UNPROVEN`.
3. **Strict mode** (the admission default): if any write the chosen receipt did not see had started by C
   (pre-commit clock `<= C`) → `AMBIGUOUS`. The write may have committed by C.
4. From the chosen receipt's states: more than one current version → `INCONSISTENT`. None → `NOT_VISIBLE`
   (superseded without a successor in view, or retracted). One → apply the existing PIT rule: `known_at <= C`
   → `VISIBLE` with that exact state, otherwise `NOT_VISIBLE`.

Receipts whose `producer_version` is not on the reviewer-qualified list are ignored before any of this
(`accepted_producers`). Any malformed evidence fails closed as `INCONSISTENT`: a cited hash that does not match its states, states that are
not exactly the seen rows, a seen write missing from the write list, an end time after `visible_by`, a write
clock after `visible_by`, receipts for two keys, or two receipts whose seen sets are not nested.

**Lenient mode** skips step 3 and answers from the chosen receipt: possibly stale, never look-ahead.

### 4.1 Why it is sound

- **No look-ahead, both modes.** Every write in the chosen receipt's seen set had committed before its
  snapshot. The snapshot was taken before `visible_by`, which is DB-stamped after the read, and
  `visible_by <= C`. So every write the answer reflects was visible by C. This needs only the DB-stamped
  post-read clock, the single-statement snapshot and the step-4 refusal of in-progress writes (without it a
  receipt could see its own uncommitted write, subtransactions included). It does not depend on any write
  clock being honest.
- **Exactness, strict mode.** A write cannot commit before it starts, so every write committed by C has a
  pre-commit clock `<= C`. Step 3 passes only if all of those are in the chosen receipt's seen set; with the
  previous point, the committed set at C *is* that seen set. Updates to one row are serialised by its row
  lock, so the states are a function of that set. This needs honest pre-commit clocks (DB defaults and
  trigger clocks) and a complete write list (rows and revisions are never deleted).
- **One version per act.** A supersession's two writes commit together and a receipt sees the key in one
  snapshot, so no receipt shows the old row still current beside its successor. Step 4 refuses one that does.
- **Tightened `known_at` stays in its time.** Before the tightening's receipt, the replay uses the earlier
  state's later `known_at`. In strict mode the interval between the tightening's start and its receipt is
  `AMBIGUOUS`.
- **Nested snapshots.** PostgreSQL snapshots see a growing set of committed transactions, so any two
  receipts' seen sets are nested. A REPEATABLE READ receipt can carry a later `visible_by` with an older
  snapshot; step 2 picks by seen set, not by time, and stays sound either way.

**Assumptions**, each tested in §7: the server clock does not step back between a write and its receipt
(step 6 of the trigger catches some violations); the three people_events triggers are present (step 2);
the write list is read from the live tables.

**Ambiguity cost.** When the writer receipts each chunk as soon as it commits (§5.1), an `AMBIGUOUS` window
lasts from the write's transaction start to its receipt: the writer transaction plus the receipt step.
Research results publish `AMBIGUOUS`, `UNPROVEN` and `INCONSISTENT` counts as exclusions (contract §7.4).

## 5. Link to the canonical `people_events` pipeline

### 5.1 The producer is the canonical writer

The canonical pipeline is `intelligence/people_events_pipeline/` (`rules` → `adapters` → `security` →
`merge` → `plan` → `writer`), run by `scripts/people_events_backfill.py` (GD3). The only code that changes
`people_events` rows is `writer.apply_write_plan`. Receipts attach there, and **nowhere else**:

- **Per-chunk receipt step.** In `_apply_locked`, after each chunk's transaction commits (after `counts =
  pending`), open a **new** transaction whose only statement is one `INSERT ... SELECT` of a receipt per key
  the chunk touched (both the old and the new row of a supersession share a key). It runs while this run
  still holds the writer's advisory lock, which excludes other canonical-writer runs only: the superseded
  paths of §5.2 do not take it, and the replay stays sound regardless. A failure here rolls back only the receipts; the committed chunk stays
  committed and its keys stay UNPROVEN until §5.2 receipts them.
- **Run-start sweep.** Before planning, the same writer receipts every key with a write that no receipt has
  seen (crash between commit and receipt, or a write by a non-canonical path). Those receipts carry the
  sweep's later `visible_by`, which is honest: it is only an upper bound.
- **Run honesty.** `people_events_runs.counts` gains `receipted_keys` and `unreceipted_keys`; the run log
  says when receipts are incomplete. The status rules are unchanged: a receipt is not a written row.
- **The guards that already exist stay as they are:** the writer's `before_transaction`/`before_commit`
  hooks and advisory lock, and the backfill script's blackout windows and growth band. The receipt step is
  its own transaction, so it runs outside any chunk's `before_commit` guard but inside the run.

### 5.2 Why this is not a second materializer

The receipt step writes no `people_events` row and computes no plan. It reads only keys the writer itself
has just committed, or keys the sweep finds unreceipted, and the trigger, not the caller, fills every field
that carries evidence. It has no source input. The superseded `intelligence/people_events_materializer.py`
and the `store.people_events.upsert_event` path produce **no** receipts: their rows stay UNPROVEN unless the
canonical writer's sweep receipts them later, honestly late.

### 5.3 Readers

A receipt-gated reader (proposed `store.people_events.read_events_visible(engine, as_of, strict=True)`)
loads the keys' receipts and write lists in one read-only transaction and applies `visible_at`. Existing
readers (`read_events`, `read_event_versions`, `plan.visible_at`, the GD5 density features) are unchanged.
They keep answering "what had been written by C", and research that needs clock 4 must use the gated reader.

### 5.4 What `qualified` would mean in `analysis/d0_admission.py`

`input_errors` accepts a durable-visibility state of `qualified` or `not_applicable`, with a reason and a
receipt. For `grid.people_events.form4`, `qualified` should mean all three of:

- the reviewer qualified one or more named `producer_version`s and the gated reader, at exact commit shas;
- the hypothesis reads `people_events` only through the gated reader in strict mode;
- every row excluded as `UNPROVEN`, `AMBIGUOUS` or `INCONSISTENT` is counted and published.

Qualification is about the producer and the reader rule. It gates each row at each cutoff, so it never
makes a whole input visible from some date. The manifest's current clock-4 entry for
`grid.people_events.form4` is a bare string, which `input_errors` would refuse; it must become a
`{state, reason, receipt}` block before any admission attempt. That is not changed here.

## 6. What this change ships, and what it does not

**Ships:** this document; `visibility.py` (canonical state, hashes and the replay rule: pure, no I/O, imported
by nothing, which a test checks); 20 pure tests pinning the rule on insert, tightening, supersession,
retraction, stale snapshots, retired producers, the import check and eight fail-closed cases.

**Does not ship, each a separate approval:**

1. the receipt-table migration (DDL on griddb: owner approval);
2. the writer's receipt step and sweep (a change to the canonical writer: a reviewed PR after 1);
3. any run of the writer (G10: schedule approval);
4. the gated reader in `store/people_events.py`;
5. the disposable-PostgreSQL suite of §7 (it lands with 1 and 2, because it needs their DDL);
6. reviewer qualification of a producer version;
7. any receipt for existing rows. That would not be a historical repair, since it changes no
   `people_events` row, but it is runtime activation, and for the reason in §8 it would prove nothing about
   history anyway.

**Closure criterion for G13** (confirmed by the owner 2026-12-11 on #1129: "Yes, all three"): items 1–6 done,
§7 green in CI on PostgreSQL 14 and 15, and the reviewer's qualification posted. Until then G13 stays open.
Each item is still its own approval, and G13 is sequenced after G15. Clock 4 for inputs retrieved after
the fact is not part of this criterion: by the owner's ruling (§8.1) it is a status line on each input, not a
gap and not one of G13's open items, and closing G13 would not change it.

## 7. Disposable-PostgreSQL concurrency test plan

**Harness.** As in `tests/test_people_events_v2_migration_pg.py`: `GRID_TEST_DB_URL` pointing to a throwaway
database (CI's `griddb_test` container; locally a database named `grid_*_scratch_*`). Each test builds the
people_events v2 DDL plus the receipt DDL in a random schema and drops it afterwards. It never touches
production. Proposed file: `tests/test_people_events_visibility_receipts_pg.py`, added to the existing
"People events PostgreSQL contract" CI step, which fails when the suite is skipped. It runs on PostgreSQL 14
and 15.

**Orchestration.** Real concurrent transactions on separate connections, synchronised with
`threading.Event` barriers. The writer pauses inside a chunk through its existing `before_commit` hook. Clocks
are never mocked: the only clock seam is a SQL function `people_event_receipt_clock()` that the trigger reads,
which P10 replaces inside the scratch schema.

**Truth recorder (the look-ahead canary).** A reader thread loops: read `clock_timestamp()` → a, read the
key's rows and revisions in one statement, read `clock_timestamp()` → b, record `(a, b, seen writes)`. Its
snapshot fell inside [a, b]. For every recorded observation and every receipt set the test produced:

- *(no look-ahead)* the lenient and strict replay at C = a reflects only writes in that observation's seen set;
- *(sandwich)* whenever strict replay is non-`AMBIGUOUS` at both ends: replay(a) ⊆ observation ⊆ replay(b).
  A write can commit between the reader's snapshot and b and be receipted before b, so equality is not
  required in general;
- *(exactness, writers paused)* in cases that hold every writer paused across [a, b], a non-`AMBIGUOUS`
  strict replay at any C in [a, b] equals the observation.

| # | Case | Pass condition |
|---|---|---|
| P1 | Receipt in the same transaction as its write: a plain insert and UPDATE; the write inside a `SAVEPOINT` (released and not released); SQLAlchemy `begin_nested()`; a PL/pgSQL `BEGIN … EXCEPTION` block; a write inside the receipt statement itself (a data-modifying CTE, a volatile function in its `SELECT`) | step 4 alone refuses every variant. The first-write trigger alone refuses every write made by an earlier statement, but not one made inside the receipt statement (it fires before those run): tested with step 4 disabled in the scratch schema, those variants are expected to pass it, which is why step 4 is the guard soundness rests on |
| P2 | Receipt while a writer transaction holds an uncommitted insert/update for the key (READ COMMITTED, REPEATABLE READ, SERIALIZABLE) | receipt shows the pre-write state; after the writer commits, a new receipt shows the new state; canary holds |
| P3 | Writer `supersede` paused before commit; receipts taken before, during and after | no receipt ever shows two current versions or the new row without the old row's end; replay never returns two |
| P4 | `tighten_known_at` committed after a receipt | replay at any C before the tightening's receipt never uses the earlier `known_at`; strict is `AMBIGUOUS` from the write's start to its receipt |
| P5 | `retract` | `NOT_VISIBLE` from its receipt on; `VISIBLE` (or `AMBIGUOUS`, strict) before |
| P6 | Crash between chunk commit and receipt step (connection killed in the hook) | the chunk's keys are `UNPROVEN` until the next run's sweep; the sweep's `visible_by` is later than the crash |
| P7 | REPEATABLE READ receipt whose snapshot predates a commit, inserted after it | seen sets nested; replay picks the larger set; canary holds |
| P8 | Two writer runs started together | second refused by the advisory lock; receipts of the first complete |
| P9 | Receipt table guards | UPDATE, DELETE, TRUNCATE refused; caller-supplied clocks, states or seen ids refused; a second receipt statement in one transaction refused; the runtime role has no UPDATE/DELETE |
| P10 | Clock seam returns a time before a seen write's `ingested_at` | trigger refuses (step 6) |
| P11 | people_events guard, revision or version-floor trigger disabled, or enabled only `ORIGIN`; a session with `session_replication_role = replica` (as owner) | receipt trigger refuses unless all three are `ENABLE ALWAYS`; under `replica` the `ALWAYS` triggers still fire |
| P12 | Stored `states` jsonb read back into Python `canonical_state` on generated rows (unicode, NULLs, refs with duplicates, microsecond and time-zone edges) | canonical form equals that of the live row read directly; hash stable across two reads |
| P13 | `VACUUM FREEZE` of people_events between writes and receipts | receipts unaffected (frozen `xmin`s are not in progress); the 2^32 alias case is a known false refusal, not tested |
| P14 | Throughput: one 20,000-key chunk receipted | timing recorded; budget set by the owner before activation |
| P15 | Receipt for a key with a `KEY_VERSION` bump in flight | old and new namespaces receipted independently; neither replay mixes them |
| P16 | Direct INSERT into `people_event_revisions` by the runtime role; a revision written by `people_events_revision_trg` | direct INSERT refused (`pg_trigger_depth() < 2`); trigger-written revision accepted |

**Failure rule.** Any canary violation fails the suite, whatever the other cases do.

## 8. What clock 4 can and cannot mean for inputs retrieved after the fact

The three D1 inputs registered so far, `sec.edgar.8k_acceptance`, `tiingo.eod_incl_delisted` and
`universe.liquid_us_equity_pit`, were retrieved in 2026. Each carries clock 4 `applicable`, unqualified,
with a reason saying so. `people_events` is in the same position for its whole history: the table was
created by migration `people_events_20260927`, so every stored row was written after 2026-09-27, including
Form 4 acts with `known_at` back to 2006.

**What clock 4 cannot mean for them.** For a historical decision cutoff D (D1's development and holdout
windows, 2012–2025), GRID's own retrieval (clock 3) and visibility (clock 4) are in 2026, after D. No receipt
can change that: a receipt proves a time, and that time is 2026. Receipts therefore make a row usable only
for decisions **after** it became visible. They cannot unblock "historical admission of `people_events`"
(G13's Blocks column) for any period before the table existed, nor qualify the three D1 inputs for history.
Marking clock 4 `not_applicable` without a contract rule would be an exemption by assertion. Contract §8
asks for receipts, not assertions, and the verifier's rule that null or text is never an exemption has the
same intent, even though it would accept a `not_applicable` block that carries a reason and a receipt file.

**What clock 4 can mean for them.**

1. **Forward use.** Rows GRID retrieves and receipts before a forward decision qualify per row, as in §5.4.
2. **Reproducibility.** A receipt with a 2026 `visible_by` proves which exact version a later research run
   read, so that a re-run can show it read the same thing. It says nothing about the past.
3. **A reconstruction rule (new authority, not a receipt).** For history, the question is not when GRID
   could see the value. It is whether the value GRID holds now is the value that was public by D. That is
   answered on the source side: an immutable source record (an EDGAR accession is not edited after
   acceptance; amendments are new accessions); a revisable vendor series with version evidence (Tiingo: G15's
   price-only exception, which already states the clocks it does not establish); or a derived input whose
   construction must not use later data (the universe: the reviewer's identity ruling). Any such rule
   substitutes for clock 4. It is not clock 4, and only a contract revision can authorise it.

### 8.1 The owner's question, and the ruling

*Should clock 4 for inputs retrieved after the fact become its own gap, or stay a status line?*

**Ruled 2026-12-11 on #1129: option B.** The owner's words: "make clock 4 a status line". The table below is
kept as the record of the options the owner was given.

| Option | What it means | For | Against |
|---|---|---|---|
| **A. Its own gap** (a new §9 row) | A contract revision adds a gap whose deliverable is a reconstruction rule (meaning 3 above): when a source-side version receipt may stand in for clock 4 in history, per input class (immutable source records, revisable vendor data, derived inputs), qualified per input by the reviewer | One named owner and one typed closure; the verifier can list it in `blocking_gaps`; history gets an explicit route instead of an indefinite park | Needs a new contract revision, re-signing and a new pin, and probably a `FROZEN_SPEC` change; overlaps G15 for prices and §7.7 for repaired prices; a substitute clock is exactly what clock 4 exists to forbid, so the rule must be narrow |
| **B. A status line** | Clock 4 stays `applicable`, unqualified, on each input, with its reason (as now). Historical D1 stays PROXY / DIAGNOSTIC_ONLY. The manifest's G13 status records that receipts cannot qualify after-the-fact inputs for history | No contract change and nothing new that could admit; honest about the limit | No path to a judged historical D1 result; EDGAR acceptance and the universe have no owner for their historical clock; the question can stay parked indefinitely |
| **C. Route into existing gaps** | Status line now; each input's historical clock is answered inside the gap that already owns it: Tiingo prices by G15, EDGAR acceptance by G2's closure evidence, the universe by the reviewer's identity ruling under G3 | No new gap; reuses typed closures that already exist | The pinned §9 "Needs" text of G2 and G3 does not mention clock 4, so the routing lives only in manifest status text until a revision; three owners answer one question in three places |

Under every option: receipts (this design) qualify only forward rows, and nothing here changes any input's
clock-4 state.

**What the ruling means in the manifest.**

- Each input retrieved after the fact (`sec.edgar.8k_acceptance`, `tiingo.eod_incl_delisted`,
  `universe.liquid_us_equity_pit`) keeps clock 4 `applicable` and unqualified, with its reason and receipt. It
  also carries `durable_visibility.status_line`, which begins "clock 4: no receipt shows" and says when the
  input was retrieved. The wording is what no receipt shows, never "unmeasured".
- The status line is not a gap. The gap list stays G1–G15. No gap's text names clock 4 after the fact, and no
  hypothesis's `blocking_gaps` gains one. `FROZEN_SPEC` is unchanged: D1-F1 and D1-F2 are still blocked by
  G15, G2 and G3.
- The status line qualifies nothing. `d0_admission.input_errors` still refuses each of these inputs because
  its clock 4 applies and is not qualified, so historical D1 stays PROXY / DIAGNOSTIC_ONLY. The
  against-column of option B applies as written: no path to a judged historical D1 result through clock 4.
- It is not one of G13's open items. G13's open items are the six items of the §6 closure criterion (confirmed
  by the owner 2026-12-11).
- `grid.people_events.form4` gets no status line. Its clock 4 is still the bare text `UNPROVEN (…)` that
  predates the `{state, reason, receipt}` block, and its clock 4 is G13's own subject: forward receipts. Its
  history is in the same position as the three inputs above (§8, first paragraph). Moving it to a typed block
  is a separate manifest change.
- `analysis/d0_manifest.validate` enforces this through `clock4_status_line_errors`. It refuses:
  - a missing status line on a listed input;
  - other wording, or the word "unmeasured";
  - a status line on a qualified clock;
  - any gap whose text is about clock 4 after the fact.
