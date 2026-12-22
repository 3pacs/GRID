# Forward D1: the qualified-versions record (v0)

GRID #1129, contract §10.7 and §10.9 rules 2 and 3.

**The record:** [`d1-qualified-versions.json`](d1-qualified-versions.json).
**The code:** `ingestion/d1_forward/qualified_versions.py`.
**The guard:** `tests/test_d1_forward_qualified_versions.py`.

## What it holds

One entry for each version a reviewer qualified. Every field is taken from the verdicts on #1129, #1130 and #1131:

| Version | Reviewed at | Verdict |
|---|---|---|
| `d1-edgar-collector-v1` | `906ce4d1`, re-confirmed unchanged at `c614ec95` | [7722365001](https://github.com/3pacs/GRID/issues/1129#issuecomment-7722365001), QUALIFIED_WITH_NOTES |
| `d1-edgar-collector-v2` | `bea5b710` | [#1130 7855676323](https://github.com/3pacs/GRID/issues/1130#issuecomment-7855676323), QUALIFIED_WITH_NOTES |
| `d1-price-capture-v1` | `906ce4d1`, re-confirmed unchanged at `c614ec95` | [7722365001](https://github.com/3pacs/GRID/issues/1129#issuecomment-7722365001), QUALIFIED_WITH_NOTES |
| `d1-universe-run-v2` | `c614ec95` | [7723061145](https://github.com/3pacs/GRID/issues/1129#issuecomment-7723061145), QUALIFIED_WITH_NOTES |
| `d1-venue-history-v2` | `9093ed4f` | [7727667047](https://github.com/3pacs/GRID/issues/1129#issuecomment-7727667047), QUALIFIED_WITH_NOTES |
| `d1-venue-history-v3` | `1e3bb0e5` | [7826188307](https://github.com/3pacs/GRID/issues/1129#issuecomment-7826188307), QUALIFIED_WITH_NOTES |
| `d1-venue-history-v4` | `73628dee` | [#1131 7852064045](https://github.com/3pacs/GRID/issues/1131#issuecomment-7852064045), QUALIFIED_WITH_NOTES |
| `reader` (`reader.py` with `d1_visibility.py`) | `c614ec95` | [7723061145](https://github.com/3pacs/GRID/issues/1129#issuecomment-7723061145), QUALIFIED_WITH_NOTES |

Each entry also holds the file hashes:
- `named_files` are the files its `CODE` names, each with its sha256.
- `unnamed_deciding_files` are the other files that decide its output, as both verdicts asked:
  - `analysis/d1_selection.py`, for both collector versions and the capture;
  - `ingestion/market_calendar.py` (holidays, special closures, early closes) and `analysis/d1_ranking.py` (`VOL_CLOSES`), for all three producers.

## The rule

The rule is item 6 of the 7723061145 verdict.
- A version stands at a head only if every file of its entry still has the recorded hash.
- A `decide` run is trusted only if all of these hold:
  - its `run_start.code` shows `dirty: false`;
  - its `files_sha256` equals the universe run's named files;
  - its `qualified` list names only producer versions in the record.

## How it is used

| Command | What it does |
|---|---|
| `python -m ingestion.d1_forward.qualified_versions versions` | Prints `d1-edgar-collector-v1,d1-edgar-collector-v2,d1-price-capture-v1,d1-universe-run-v2,d1-venue-history-v2,d1-venue-history-v3,d1-venue-history-v4` (seven versions since the collector v2 entry; six since the venue v4 entry; five since the v3 entry; four since #1706). If any entry's file differs, it exits 1 and prints nothing. |
| `… check` | Shows each entry, whether it stands, and every mismatch. |
| `… audit-run --session S` | Applies the rule to session S's decision-log `run_start`. |
| `… tally --session S` | Counts S's decision log for the burn-in and window-open counts (see below). |
| `… tables` | The design §9 refusal: exits 1 if a forward-D1 table has row-level security or a child table, or is missing. |

**The reader's `--qualified` comes from this record**, as `decide --qualified "$(python -m ingestion.d1_forward.qualified_versions versions)"`.
- **It fails closed.** A refusal prints nothing, the list is then empty, and `decide` refuses to run without versions.
- **`--qualified` is still required.** `universe_run.py` and `reader.py` are unchanged, because their hashes are part of the versions they name. Wiring the record inside them would have needed a new universe-run version and a new qualification.
- **Before a `decide` run, run `tables`.** Design §9 asks the reader to refuse row-level security and child tables (note D1). The qualified reader only covers child tables, through `FROM ONLY`.

**`tally` counts note U1's `unreadable` lines.** An 8-K row that does not parse gets a `failure` line with stage `unreadable`, and no decision. The tally counts each such accession once: as an event, and as an input exclusion of kind `unreadable`. An accession that also has a decision counts only as its decision. Rule 3 counts every input exclusion, so the burn-in and window-open counts read this tally, not `run_end.counts`.

## Changing qualified code

**The guard fails CI whenever a recorded file changes.** That covers a calendar update for an emergency closure too. Changing a recorded file therefore means:
1. Bump every version whose entry names the file (a new `PRODUCER_VERSION`).
2. Get a fresh §10.7 qualification at the new head.
3. Replace the entry in the same PR that records the new verdict.

**The list always names only versions that stand at this head.** A version that is not qualified never has an entry.

## Notes left open

| Note | Why left |
|---|---|
| U2: `market_calendar.py` and `d1_ranking.py` are not in any `CODE` list and have no `dirty` check | Adding them changes a qualified file and needs new versions. The record names their hashes, and the guard covers a change. |
| U3: a security master that G3's `Identity` refuses is labelled `NO_SECURITY_MASTER_SNAPSHOT`, not unknown availability | Only a label: both count under the one 10 % limit. Changing it changes `universe_run.py`. |
| D1: the reader itself has no row-level-security check | Changing it changes `reader.py`. `tables` runs the check before `decide`. |
| D2: the R1 guard lives in `reader._replay` | Every read at D must go through `reader.py`. Today `decide` is the only consumer. |
| D3, store layer: one shared writer role, so `producer_version` is self-declared | Needs one role per producer: a migration and owner approval. |
| C4: the collector and the capture write no `dirty` flag | Needs changes to their own files or to `store.py`, then a new qualification. `audit-run` covers `decide` runs only. |
| Run-record chain not anchored in the database | Store layer. A lost file reads NOT_RUN, which is conservative. |
| The collector and capture notes of 7722365001: the two-hour overlap and `missed_by_polls`, `later_version` counts, the self-declared `--scheduled`, the Tiingo rate and stagger, a warm-up-origin test, the E2 `--also` builder, timer accuracy and `raw/` retention | Each one changes a qualified file or belongs to the timer and burn-in approvals. |
