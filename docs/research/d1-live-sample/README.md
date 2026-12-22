# D1 live evidence sample, 2026-12-18 (GRID #1130 item 8, #1131 item 8)

This is the evidence-only sample from the live forward-D1 record: one end-to-end, source-bound **card**, one
**abstention** and one **contradicted setup**, with the 8-K/A that contradicts it. It is research-only. It holds
no outcome, ranking or trade recommendation, and nothing in it was written by hand.

`cards-20261218T011647Z-26898222.sample.jsonl` has six lines, copied byte for byte from the production card
record. They are the run's `run_start`, the four card lines and the run's `run_end`. Each line keeps its own
`seq`, `prev_sha256` and `sha256`. `tests/test_d1_live_evidence_sample.py` re-checks them offline with no database
and no price:
- each line hash and each card's version id recomputes;
- each kind follows from the evidence the card carries;
- the card was recorded before its outcome window opened;
- nothing reads an outcome, a ranking or a holdout session (2019–2025).

Sample file sha256: `d54de1f50e3d11dc0042946ba33710dac7fba7d85dc3fbc88e32922f06f7dcf4`.

## Where it comes from: the real consuming path

The lines were written by the scheduled card unit, not by a hand run:

| | |
|---|---|
| caller | `grid-d1-research-cards.service` (template `deploy/systemd/grid-d1-research-cards.service.template`), started by its timer at 20:15 New York on 2026-12-17 (01:15Z 12-18), after the universe run's decide |
| gates | gate 1: the release tree had no tracked change. Gate 2: `python -m ingestion.d1_forward.qualified_versions check` printed `mismatches: []` and `stands: true` for d1-edgar-collector-v1, d1-price-capture-v1, d1-universe-run-v2, d1-venue-history-v2 and the reader |
| step 0 | `analysis.d1_edgar_headers`, run `headers-20261218T011505Z-d92ebc06`: 942 headers; 931 `DISK_MATCHES_BODY_SHA256`, 11 `NO_KEPT_BYTES`. The SEC fetch was skipped (`SKIPPED_VENUE_LOAD_ACTIVE`) because the venue load was running |
| step 1 | `python -m analysis.d1_research_cards --from 2026-12-03 --to 2026-12-18 --record`. It reads 8-Ks through `ingestion.d1_forward.reader` (`analysis.d1_event_envelopes.read_histories`, the #1130 envelope), the decision-log and header links as of the cutoff, and day-0 bars through the reader at D |
| record | `analysis.d1_card_record`, `d1-card-record-v1`: run `cards-20261218T011647Z-26898222`, appended to the hash-chained run record `research_cards/runs-2026-12-17.jsonl` in the forward-D1 run directory |
| step 2 | `python -m analysis.d1_card_record --witness`: the run end was handed to the agent hub (host note `delivered`, 0 failed) |
| code | revision `3844a5362b321205df08a3709b589002526833b2`. File sha256s are in the `run_start` line (`d1_research_cards.py` `ea618a47…`, `d1_event_envelopes.py` `0f9a299f…`, `evidence_envelope.py` `4f5fbc4d…`, `d1_card_record.py` `a2f03ae9…`, `d1_edgar_headers.py` `6f1c4207…`, `reader.py` `192cb9d3…`, `store.py` `c893d663…`). None of these files changed between that revision and main `0a787c07` |
| rules | `d1-research-cards-v5`, schema `d1-research-card/1` |
| accepted producers | d1-edgar-collector-v1, d1-price-capture-v1, d1-universe-run-v2, d1-venue-history-v2 |

The run read at cutoff `2026-12-18T01:16:47.586408Z`. It ended `OK` at `2026-12-18T01:18:21.105345Z` (`run_end`
sha256 `93904e27f0ca8304dd5bd00925a0a11c82e4c7d9f77a7d273fc14ad9d6af2ed3`) and wrote 942 card versions: 12 CARD
and 930 ABSTENTION. The abstention reasons were NOT_A_D1_FAMILY 727, NOT_DECIDED_BY_CUTOFF 102, NOT_READ_AT_D 70,
NOT_AN_8K 47 and NO_SECURITY_AT_D 29. Those sum to 975, more than 930, because one abstention can carry two
reasons (an 8-K/A outside the families is both NOT_AN_8K and NOT_A_D1_FAMILY). The CARDs were 7 D1-F1 and 5 D1-F2,
all with day 0 2026-12-17.

**The whole record file.** `runs-2026-12-17.jsonl` was copied read-only on 2026-12-18 at about 12:30Z: 1,836
lines, sha256 `c023871fd3f39cb5f2d79b760be5213c7a45ce0ada94f9616972e569ebb6890f`. It holds four runs, and later
runs write the next New York date's file, so this one is final. `python -m analysis.d1_card_record --run-dir <copy>`
verifies its chain (`problems: []`).

## The three cases, and why each was carded or withheld

Cards are not ranked in v1 (`NOT_RANKED`: the breakpoints are sealed when the window opens, §10.9 rule 5). So
"ranked" here means only that the event got a CARD: every step of its mechanism chain held at the cutoff.

### The card: `d1-card:0001628280-26-079770` (seq 1717)

- **Filing:** an 8-K with Items 2.02 and 9.01, family **D1-F1** (an earnings release).
  - source `https://www.sec.gov/Archives/edgar/data/920760/000162828026079770/0001628280-26-079770-index-headers.html`
  - content sha256 `137b17cc…1661`
  - first public (EDGAR acceptance) 2026-12-16 21:34:25Z, retrieved 21:45:26Z, stored 21:45:29Z
  - event version `version_ids` as in the line
- **Instrument:** `tiingo-perma:US000000000383`, from the SECURITY link `c79b75de…` (the identity run at D, known
  2026-12-18 01:01:18Z). Clock 1 is the EVENT_TIME link `8368f574…` (the SGML period of report, 2026-12-16).
- **Day 0:** 2026-12-17. The move already made on day 0 is −0.0549, as the decision computed it at D and as
  reproduced by the card's own read. That read rests on the bar hashes `f87d75b7…` (12-16) and `fc8b798a…` (12-17).
  It is the decision-time move. No outcome is read.
- **Mechanism chain:** FILING_VISIBLE, D1_FAMILY, SECURITY_AT_D and DAY0_MOVE_AT_D are all CONFIRMED. There are
  no counterexamples, and no invalidation condition is TRIGGERED. causal_claim is false.
- **Priced in:** UNKNOWN (D0 §5.1 default). The four competing explanations are listed as NOT_CHECKED.
- **Before outcomes:** the outcome window opens at 2026-12-18 14:30Z (09:30 New York of the first session after
  day 0). The run recorded this card at 01:18:21Z, about 13 hours earlier.
- **Version history:** the card was an ABSTENTION (`NOT_DECIDED_BY_CUTOFF`) in the 12-17 runs, before day 0 was
  decided. It became a CARD once 12-17's decision log was written. It supersedes `18f46b4d…`, so the correction is
  a new version and nothing was rewritten.

### The abstention: `d1-card:0000066382-26-000180` (seq 908)

- **Filing:** an 8-K with Items 2.02 and 9.01, family **D1-F1**. First public 2026-12-16 21:06:41Z, stored
  21:15:23Z.
- **Instrument:** `tiingo-perma:US000000001039` (SECURITY link `5cdf6a32…`). Day 0 is 2026-12-17.
- **Why it was withheld:** the decision log at D put the security outside the universe, as BELOW_FLOOR (class
  `OUTSIDE_BELOW_FLOOR`). So the event was not read at D (`NOT_READ_AT_D`), and the card prices nothing:
  `already_moved` is NOT_READ, because only an event read at D is priced.
- **Mechanism chain:** FILING_VISIBLE and D1_FAMILY are CONFIRMED. SECURITY_AT_D is BROKEN, because of
  NOT_READ_AT_D. DAY0_MOVE_AT_D is PENDING.
- **Invalidation:** the line "the event was not read at D" is TRIGGERED. Nothing contradicts the filing itself.
- This is the ordinary withheld case: a family event the registered rule does not read.

### The contradicted setup: `d1-card:0001376139-26-000054` (seq 1469), with the 8-K/A `…-000058` (seq 1470)

- **Setup:** an 8-K with Items 1.01, 2.01, 2.03, 3.02, 3.03, 5.03, 7.01, 8.01 and 9.01, family **D1-F2** (a
  material agreement or completed deal).
  - first public 2026-12-15 21:55:03Z, stored 22:00:20Z
  - day 0 2026-12-16
  - instrument `tiingo-perma:US000000005289` (SECURITY link `03fdd8a5…`, known 2026-12-17 01:01:23Z)
  - FILING_VISIBLE and D1_FAMILY are CONFIRMED.
- **Contradiction:** the same filer filed an 8-K/A for the same period of report (2026-12-15).
  - That 8-K/A is `sec-8k:0001376139-26-000058`, Item 9.01 only, first public 2026-12-17 21:28:29Z.
  - The header run links the two as AMENDED_BY / AMENDS, class INFERRED, basis `SAME_FILER_SAME_PERIOD`; it is the
    only candidate. An 8-K/A does not name the filing it amends. The links are `7820ce76…` and `7fcd5f30…`.
  - The card records it as a counterexample (`AN_8K_A_MAY_AMEND_IT`). Its invalidation line "the filing is an
    amendment, or an 8-K/A amends it" is TRIGGERED, with `amended_by` naming the 8-K/A.
  - The 8-K/A's own line abstains as NOT_AN_8K and NOT_A_D1_FAMILY, and carries the AMENDS link back.
- **Why it was withheld:** for `VENUE_UNKNOWN`, not for the contradiction. The decision at D excluded the event
  as an input (exclusion kind a). The 12-16 decide ran at 2026-12-17 01:01Z, while the venue-history load was
  still running. So SECURITY_AT_D is BROKEN and no move is read. Under rules v5 a settled 8-K/A is not an
  abstention reason: a CARD that one amends stays a CARD and carries the counterexample and the triggered
  invalidation line.
- **What "contradicted" means here:** the card's invalidation condition "the filing is an amendment, or an 8-K/A
  amends it" fired, and the counterexample is on record. It does not mean the 8-K/A refutes the deal. An Item
  9.01-only 8-K/A usually adds financial statements or exhibits. The rules do not read its content: the line fires for
  an 8-K/A settled as amending this filing (one same-filer, same-period candidate), and an unsettled candidate leaves
  it NOT_CHECKED. A second version of the filing itself is a different line (`REVISED_INPUT`).
- **Timing, stated plainly:**
  - The 8-K/A became public after this setup's outcome window opened (2026-12-17 14:30Z), and the link was known
    at 2026-12-18 01:16Z.
  - The setup's earlier version (`71e1219f…`, run `cards-20261217T065123Z-49bbbc4b`, recorded before the window)
    could not hold it. This version supersedes that one.
  - The contradiction is evidence known at this cutoff. It is not something known at D.
- **What the live record does not have yet:** no CARD (an event read at D) has a counterexample. On 2026-12-18
  the only contradicted setups are abstentions like this one. A CARD with a counterexample is to be added to this
  sample once the record has one.

## What is not proven yet

- **Off-host anchor:** the host noted this run's end as handed to the hub (`delivered`, 01:18Z). But the vault
  copy of the post was not yet in `3pacs/obsidian-vault` at commit `1264b225` (12:18Z).
  - `python -m analysis.d1_card_record --run-dir <copy> --check-vault <vault clone>` gives the three 12-17 runs
    ANCHORED and this run `not_anchored`, with `unproven_cards: 60`.
  - The three earlier posts reached the vault about 20 hours after the hub took them (hub `created_at` 06:51Z on
    12-17, vault commit 02:43Z on 12-18).
  - Until this run's post lands with a hub `created_at` before 14:30Z, the card's "recorded before outcomes" rests
    on the host record alone. Re-run the check after the post lands.
- **Live replay:** no live replay was run for this sample. A read-only replay at the same cutoff should print
  the same version ids for these four cards, because no code file changed. It is the owner's step, as the service
  user on the production host, without `--record`:

  ```
  python -m analysis.d1_research_cards --from 2026-12-03 --to 2026-12-18 --at 2026-12-18T01:16:47.586408+00:00
  ```

- **Venue load timing:** this run predates the end of the venue-history load. The v2 run ended PARTIAL at
  2026-12-18 11:11Z, and the v3 retry ended at 12:14Z. Decisions are fixed at D, so these four cards do not
  change. The first card run whose decide follows the full load is the 2026-12-18 session's (01:15Z on 12-19).
