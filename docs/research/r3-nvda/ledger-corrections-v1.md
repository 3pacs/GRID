# R3 NVDA: corrections to the frozen ledger, v1

Written 2026-12-30 for #1085. Ledger v2 stays frozen. A second AI critic flagged 171 of its 455 records in
`critic-pass2-20261125.md`. Until now those findings were prose that no reader applied.

**No person has reviewed the ledger, the flags or these corrections. Both critics are AI models.**

- File: `ledger-corrections-v1.json`
- Code: `analysis/r3_nvda_corrections.py`
- Read the corrected ledger: `python -m analysis.r3_nvda_corrections --records`, or `load_corrected()`
- Rebuild the file: `python -m analysis.r3_nvda_corrections --build`

| Status | Records | What the reader does |
|---|---|---|
| Applied | 60 | Re-checked, agreed, and one clear replacement. The change is made. |
| Re-checked, not applied | 15 | Agreed, but the finding gives no single replacement. Shown as a note. |
| Counted line | 4 | In the $542.4B total. Checked one by one on 2026-11-25, but the outcome was not recorded per line. Shown as a note. |
| **Not re-checked** | **81** | Raised by the second critic and checked by nobody since. Shown as a note, never applied. |
| Re-check disagrees | 1 | Shown as a note. |
| Unverifiable | 10 | No kept primary source to check against. |

The other 284 records have no flag.

## What changes

- **The counted total does not move.** It stays $542.4B, and the reader refuses any correction that would
  change it. One counted label is still disputed: the critic would call the $36B AI cloud line contingent, not
  firm.
- Six records of holdings, or of money already spent or received, are now facts instead of commitments.
- Percentages and a power figure no longer carry a currency. Accrual results, face values and undrawn credit are
  no longer labelled as cash flow or balance sheet amounts. The schema has no label for them, so they read
  `unknown`.
- Seven records gain a condition the source states, such as a 90-day right to cancel.

An applied record may still have further points in its finding. They stay visible in its `correction` field.

## Limits

- The replacements were written from the findings, not from a new reading of the sources.
- The scenarios and the desk report still read the frozen ledger.
- Do not use this for a decision made before `built_at`. Read the frozen ledger instead.
