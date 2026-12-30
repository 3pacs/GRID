# D1 universe refusals and identity look-ahead: the second run (ruling C, contested ticker rows)

| | |
|---|---|
| Issue | #1129 (D0 research contract), gap G3 |
| Status | **Second run, 2026-12-12. Every D1 cell is still HOLD under §5.4 rule 1.** |
| Receipt | `docs/research/d0-receipts/g3_refusals_run2.result.json` (schema `d1-universe-refusals/2`) |
| Code | `analysis/d1_universe_refusals.py` at merge commit 0cb67728 of #1676 (module sha256 `7ec9f3b6…99c7`), venue rule `d1-g15-venue-rule-v1` |
| First run | 2b2b4d50, receipt `g3_refusals.result.json`, merged in #1674. It stays on record unchanged. |

## Why there is a second run

The first run counted G3 refusals under the operator's rulings A and B of 2026-12-11. Its counts were read and merged (#1674). After that, on 2026-12-12, the operator ruled on events whose link rests on a contested `security_master` ticker row: "Yes, exclude them" (ruling C, relayed by the milestones session, #1129 comment 7650536997). The ruling asked for the rule to be fixed before any count was read. That was no longer possible, so the milestones session decided to run the measurement once more under the new rule. Contract revision 9 rule 5 cites this run.

Ruling C adds one identity check, `CONTESTED_TICKER_ROW` (#1676, after four fresh reviews). An event fails it when the file's ticker, or any other ticker with a file in the company list that the entity of any filer CIK ever held, has a conflict-flagged ticker row open on or after the session before the acceptance. The event is then (a). The check can only add failures: an event can move from read or below the floor into (a), or from another (a) reason into identity look-ahead, never the other way, and (b) is decided first and is untouched. So no cell's rate can fall, and the verdict could not move.

## What ran

`docs/research/d0-receipts/g3_refusals_run.sh` ran once, from a clean private clone at 0cb67728, with the module checked against its pin `7ec9f3b6…99c7`. It started at 11:57:36Z and ended at 11:58:47Z with exit code 0. The script's header comment still names rulings A and B only; it predates ruling C and is otherwise unchanged.

The inputs are the first run's, under the same pins, and the receipt's `inputs` block is identical to the first receipt's:
- the sealed G3 run's event rows (status, perma id, resolved CIKs; never the dollar volume);
- the `security_master` export (`identifiers_sha256 4623bb29…`). Its 33,826 ticker rows split 31,323 primary and unflagged, 1,344 not primary and flagged, and 1,159 primary and flagged. No row is not primary yet unflagged, which is the case a fail-closed guard was suggested for in the fourth review of #1676;
- the Tiingo company list's ids, tickers, names and flags, under the operator's answer in comment 7648760230;
- the pinned XNYS session calendar;
- the EDGAR venue evidence of #1672 (`33f0ee85…`).

The run read no price file, price, volume, return or outcome. The holdout is counts only, and the per-event classes file covers the development window only.

## Result: first run → second run

| Cell | D1 events | read | (a) excluded | below floor, outside | (b) outside | identity look-ahead | of which contested row | **rate** | verdict |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| D1-F1 development | 126,561 | 22,957 → 21,787 | 46,449 → 50,731 | 57,155 → 54,043 | 0 | 15,215 → 19,699 | 6,102 | 66.9 % → **70.0 %** | HOLD |
| D1-F1 holdout | 123,761 | 33,325 → 32,569 | 25,948 → 28,014 | 61,976 → 60,666 | 2,512 | 11,830 → 13,981 | 2,931 | 43.8 % → **46.2 %** | HOLD |
| D1-F2 development | 87,326 | 9,561 → 9,172 | 52,669 → 54,425 | 25,096 → 23,729 | 0 | 10,174 → 12,070 | 2,942 | 84.6 % → **85.6 %** | HOLD |
| D1-F2 holdout | 80,222 | 12,328 → 12,012 | 32,591 → 33,439 | 28,195 → 27,663 | 7,108 | 9,757 → 10,652 | 1,400 | 72.6 % → **73.6 %** | HOLD |

"Of which contested row" counts the events that fail `CONTESTED_TICKER_ROW`, alone or with other checks. Kind (b) and the event counts are the same in both runs.

**Development events, one by one.** The two runs' per-event classes (development only) cover the same 213,887 events. Every event that changed went into (a) by identity look-ahead:
- 4,479 from below the floor (3,112 D1-F1, 1,367 D1-F2);
- 1,559 from read (1,170 D1-F1, 389 D1-F2);
- 342 that were already (a) for another reason: venue unknown 143, venue not listed 78, too little history 75, a missing bar 46.

No event lost a check, and no check other than the contested row was newly failed.

**Without the identity flag** (every flagged event read instead), the rates would be 42.8 / 23.2 / 66.6 / 50.1 %. These are slightly lower than the first run's 45.0 / 23.8 / 68.3 / 50.8 %, because more events are now flagged. Every cell is HOLD either way.

## What does not change

- **The proposal.** The point-in-time identity rebuild proposed in the first receipt (`d0-g3-refusals-receipt.md`) stands as written. It is not built. A rebuild would settle contested stretches on facts known at each acceptance, so the events ruling C excludes are among those it could read again. The first receipt's estimate of its reach is not re-derived here.
- **The silence split.** Ticker windows are still not split by silences, so links that rest on a window running on past the last filing that showed the ticker still go uncounted. Ruling B's four other checks still look only at filers whose link resolved. Both are stated in revision 9 rule 5.
- **Wording left as is in the measurer.** The module docstring's "the last two checks" now reads as if it named the contested-row check too. It means the reused-ticker and other-file checks. Rule 5 states the over-flagging plainly. The run's code was not changed for it.
- **The venue follow-up.** The 2012–2018 venue NOT_LISTED readings flagged in the review of #1674 are unchanged. They are wrong refusals that lean toward exclusion.

## Audit samples (development only)

The receipt holds the same three seeded sample pools as the first run (seed 20261211, 15 each): identity look-ahead, a member the venue rule shows not listed, and a member whose venue is unknown. The pools changed (events moved into identity look-ahead, some of them out of the venue pools), and the samplers share one random stream, so all three samples differ from the first run's. The HOLD does not depend on the samples.
