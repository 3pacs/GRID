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
- the Tiingo company list's ids, tickers and flags (`meta_sha256`);
- the pinned XNYS session calendar (`calendar`);
- the EDGAR venue evidence of #1672 (`venue_evidence_sha256`, `33f0ee85…706066`).

The run read the company list and the calendar under the operator's answer recorded on #1129 (comment 7648760230). An end date or last-traded field may only exclude an event, never admit one. The run read no price file, price, volume, return or outcome. The holdout is reported as counts only, and the per-event classes file (`classes_jsonl_sha256`) covers the development window only.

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
- **Without it, every cell would still be HOLD.** Suppose every flagged link were right and G3's own statuses were kept: the events G3 calls MEMBER become read, those below the floor leave, and the rest stay (a). The rates would then be 54.1 %, 28.4 %, 78.7 % and 62.9 % (same order as the table). Most of what remains is missing data about the company at the acceptance: no price file, no `security_master` row, or no ticker.
- **The venue rule** adds 2–4 % of (a) per cell after #1672's fourth source.
- `security_master` is taken as exported. Its own ticker windows were built partly from later facts, so the identity count is a lower bound (revision 9 draft, §10.8 rule 5).

## Proposal: a point-in-time identity rebuild (not built)

Ruling B asks for this proposal when a cell goes over 10 %. It is not built here, and building it would need its own ruling, review and pins.

- **What it would replace.** The CIK → ticker → price-file link as of each acceptance. Today the link rests on `security_master`'s ticker windows and on Tiingo naming a file by its company's last ticker.
- **Point-in-time sources it could use** (free, read-only, dated by acceptance):
  - EDGAR's 12(b) tables, which carry trading symbols on 8-K covers from 2019 and on many 10-K covers;
  - Form 8-A12B and Form 25 filings;
  - the trading symbol tagged on the cover of inline-XBRL filings (`dei:TradingSymbol`, from 2019);
  - the company list's ticker history, used only to exclude.
- **What it can and cannot fix.** At most it clears the identity look-ahead share. By the bound above, the rates would stay at 28–79 %. The rebuild alone cannot lift the HOLD. The larger part is companies with no price file, `security_master` row or ticker at the acceptance. Under ruling A these are missing data, and closing them needs another price or identity source for those companies, or a ruling.
- **For the operator to decide.** Whether to build the identity rebuild, knowing it cannot clear the HOLD alone; whether to look for a source for the missing companies; or whether D1 stays HOLD as specified.

## Audit samples (development only)

The receipt holds three seeded samples of development events, 15 each (seed 20261211, `audit_development_only`): identity look-ahead, a G3 member the venue rule shows not listed, and a G3 member whose venue is unknown. These are for the reviewer. The HOLD does not depend on them. If every identity look-ahead and venue exclusion were wrong, the rates would still be over 10 % in every cell (bound above).
