# D1 universe refusals and identity look-ahead: the sealed run (G3 rulings A and B)

| | |
|---|---|
| Issue | #1129 (D0 research contract), gaps G3 and G15 |
| Status | **Measured once, 2026-12-12. Every D1 cell is HOLD under §5.4 rule 1.** |
| Receipt | `docs/research/d0-receipts/g3_refusals.result.json` (schema `d1-universe-refusals/1`) |
| Code | `analysis/d1_universe_refusals.py` at merge commit 2b2b4d50 (module sha256 `2054ea67…76d1`), venue rule `d1-g15-venue-rule-v1` |

## What ran

The operator ruled on 2026-12-11 ("Yes, all three"):
- **Ruling A.** A D1 event the universe does not read is either (a) missing data, which counts as an exclusion under §5.4 rule 1, or (b) provably not a member, which is outside the universe. It is never assumed to be (b).
- **Ruling B.** An event whose identity link depends on facts after the acceptance is excluded and counted as (a). If that takes a cell over 10 %, the cell is HOLD, and a point-in-time identity rebuild is proposed, not built.

The rules are written into the unsigned contract revision 9 draft, §10.8 rules 4 and 5.

`docs/research/d0-receipts/g3_refusals_run.sh` ran the measurement once, from a clean private clone at the merge commit of #1672. It checked the module against its pin and every input against its own sha256 pin. The run started at 09:59:10Z and ended at 10:00:20Z with exit code 0.

Its inputs are named in the receipt:
- the sealed G3 run's event rows (`universe_sha256`). These give status, perma id and resolved CIKs, never the dollar volume.
- the `security_master` export (`identifiers_sha256`);
- the Tiingo company list's ids, tickers, names and flags (`meta_sha256`), which give which companies are included. No end-date field is used;
- the pinned XNYS session calendar (`calendar`);
- the EDGAR venue evidence of #1672 (`venue_evidence_sha256`, `33f0ee85…706066`).

The run read the company list and the calendar under the operator's answer on #1129, as relayed by the milestones session and recorded in comment 7648760230. An end date or last-traded field may only exclude an event, never admit one. The run read no price file, price, volume, return or outcome. The holdout is reported as counts only, and the per-event classes file (`classes_jsonl_sha256`) covers the development window only.

## Result

Each cell is one family in one window. The rate is §5.4 rule 1's: (a) exclusions as a share of the eligible events, which are the events read plus (a).

| Cell | D1 events | (b) not listed, outside | below floor, outside | eligible | read | (a) excluded | **rate** |
|---|---:|---:|---:|---:|---:|---:|---:|
| D1-F1 development | 126,561 | 0 | 57,155 | 69,406 | 22,957 | 46,449 | **66.9 %** |
| D1-F1 holdout | 123,761 | 2,512 | 61,976 | 59,273 | 33,325 | 25,948 | **43.8 %** |
| D1-F2 development | 87,326 | 0 | 25,096 | 62,230 | 9,561 | 52,669 | **84.6 %** |
| D1-F2 holdout | 80,222 | 7,108 | 28,195 | 44,919 | 12,328 | 32,591 | **72.6 %** |

Every cell is over 10 %, so each family is **HOLD** under §5.4 rule 1, in both windows. A family's input exclusions are the same in both of its horizon cells.

Kind (b) is 9,620 holdout events. That equals #1672's count of events proven unlisted at the acceptance: 7,827 by "None" and 1,279 by OTC-only single-filer, plus 514 co-registrant. Development has none, because 8-K covers are read from 2019-05-02 and a 10-K cover never proves (b).

**Why the events are excluded**, as a share of each cell's eligible events (`excluded_by_reason`):

| Cell | identity look-ahead | no price file at A | no security_master row or ticker | price file unowned, conflicting or ambiguous; several share classes | venue unknown or not listed | too little history or missing bar |
|---|---:|---:|---:|---:|---:|---:|
| D1-F1 development | 21.9 % | 21.7 % | 8.7 % | 9.3 % | 3.6 % | 1.7 % |
| D1-F1 holdout | 20.0 % | 9.2 % | 3.7 % | 5.7 % | 3.8 % | 1.4 % |
| D1-F2 development | 16.3 % | 31.6 % | 23.1 % | 9.6 % | 2.1 % | 1.9 % |
| D1-F2 holdout | 21.7 % | 23.5 % | 14.0 % | 8.9 % | 2.4 % | 2.1 % |

- **Identity look-ahead** (ruling B) alone takes every cell over 10 %: 16–22 % of the eligible events. The four checks overlap. The most common are a later ticker and an owner not settled at A; a reused ticker alone accounts for 1,908–4,644 events per cell (`identity_only_reused_ticker`).
- **Without it, every cell would still be HOLD.** Two ways to set the flagged events aside give a range (same cell order as the table):
  - If every flagged event were read instead, the rates would be 45.0 / 23.8 / 68.3 / 50.8 %. That is the most removing the flag can do. Crediting the venue exclusions too gives 41.4 / 20.0 / 66.2 / 48.4 %.
  - If every flagged link were right and G3's own statuses for those events were kept, the rates would be 54.1 / 28.4 / 78.7 / 62.9 %. Under that reading, the events G3 calls MEMBER become read, those below the floor leave, and the rest stay (a).
  - Most of what remains is missing data about the company at the acceptance: no price file, no `security_master` row, or no ticker.
- **The venue rule** accounts for 2–4 % of each cell's eligible events, after #1672's fourth source.
- **The identity count can be off in both directions.** `security_master` is taken as exported, and its own ticker windows were built partly from later facts, so some look-ahead goes uncounted. In the other direction, the reused-ticker and other-file checks can flag a link that is in fact right. The flag still exceeds 10 % in every cell without the events flagged only for a reused ticker: 17.1 / 12.1 / 13.3 / 15.8 %. (The revision 9 draft's rule 5 calls the count a lower bound; that wording is corrected in its own PR.)
- One reason column ("price file unowned, conflicting or ambiguous; several share classes") also counts the few co-registrant events that cannot be split (`AMBIGUOUS_CO_REGISTRANTS`, 1–18 per cell).

## Proposal: a point-in-time identity rebuild (not built)

Ruling B asks for this proposal when a cell goes over 10 %. It is not built here, and building it would need its own ruling, review and pins.

- **What it would replace.** The CIK → ticker → price-file link as of each acceptance. Today the link rests on `security_master`'s ticker windows and on Tiingo naming a file by its company's last ticker.
- **Point-in-time sources it could use** (free, read-only, dated by acceptance). Each is weaker than it may sound:
  - EDGAR 12(b) cover tables carry trading symbols only from 2019, on 8-K and 10-K covers alike, so they do not reach the 2012–2018 development window.
  - Inline-XBRL `dei:TradingSymbol` was phased in from 2019 to 2021. Older XBRL filings carry it only when the filer chose to.
  - Form 8-A12B and Form 25 date a listing or removal, but generally name no ticker.
  - The pinned company list has one ticker per company, with no history, so it can only exclude.

  So the development window has little point-in-time ticker evidence. That is a reason to expect a rebuild to clear less there than in the holdout.
- **What it can and cannot fix.** The same CIK → ticker → file link also lies behind G3's other identity refusals: no `security_master` row, no ticker at A, and a file unowned, conflicting or ambiguous, or several share classes.
  - **If a rebuild fixed all of those**, and every such event were read, the rates would be 27.0 / 14.4 / 35.6 / 28.0 %. All four cells would still be HOLD.
  - **D1-F1 holdout could come under 10 %** if, on top of that, about 2,600 of its 5,426 no-price-file events also turned out to be identity gaps that a rebuild closes. Nothing measured here says whether they are.
  - So the rebuild alone lifts the HOLD in no cell, unless much of the no-price-file share is also an identity gap. The rest needs a price source for those companies, or a ruling.
- **For the operator to decide.** Whether to build the identity rebuild, knowing its likely reach; whether to look for a source for the companies with no price file; or whether D1 stays HOLD as specified.

## Audit samples (development only)

The receipt holds three seeded samples of development events, 15 each (seed 20261211, `audit_development_only`): identity look-ahead, a G3 member the venue rule shows not listed, and a G3 member whose venue is unknown. These are for the reviewer. The HOLD does not depend on them: if every identity look-ahead and venue exclusion were wrong, the rates would still be over 10 % in every cell (41.4 / 20.0 / 66.2 / 48.4 %, above).

The review of #1674 read the venue samples. Most of the sampled members the venue rule shows not listed were in fact listed in those years: XRAY, DLTR, JBHT, ALKS, FHN, RIG. These are wrong refusals; they lean toward exclusion and never admit an event. They are a follow-up for the venue rule's 2012–2018 readings. The identity samples look genuine; SPGI was MHFI in 2015, and KDP was DPS in 2012.
