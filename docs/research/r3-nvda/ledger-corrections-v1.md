# R3 NVDA: corrections to the frozen ledger, v1

Written 2026-12-30 for #1085. Ledger v2 stays frozen. A second AI critic flagged 171 of its 455 records in
`critic-pass2-20261125.md`. Until now those findings were prose that no reader applied.

**No person has reviewed the ledger, the flags or these corrections. Both critics are AI models.**

- File: `ledger-corrections-v1.json`
- Code: `analysis/r3_nvda_corrections.py`
- Read the corrected ledger: `python -m analysis.r3_nvda_corrections --records --as-of current_review`, or
  `load_corrected(as_of=...)`
- Rebuild the file: `python -m analysis.r3_nvda_corrections --build`

| Status | Records | What the reader does |
|---|---|---|
| Applied | 35 | Re-checked, agreed, and every point of the finding is covered. The changes are made. |
| Partially applied | 25 | The changes are made, but the finding disputes more. `unresolved_fields` names it. |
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
- Company targets, caps and guidance are now events with a condition that says so, not realized amounts.
- NVIDIA's equity purchases in the first half carry the minus sign of the cash flow statement. The three 13F
  values are stated in millions, the ledger's unit; the filed dollars are the same.
- Oracle's net debt target of 3.5 times is withheld as an amount, because the ledger has no unit for a ratio.
- Percentages and a power figure no longer carry a currency. Accrual results, face values and undrawn credit are
  no longer labelled as cash flow or balance sheet amounts. The schema has no label for them, so they read
  `unknown`.
- Some records gain a condition the source states, such as a 90-day right to cancel.

Every record that is read this way, also one without a flag, carries a `correction` field: the version, `built_at`,
input hashes, status, `person_reviewed: false` and `verified_fact: false`.

## Limits

- The replacements were written from the findings, not from a new reading of the sources. This shows agreement with
  the critic's report, not that the filings say so.
- The scenarios and the desk report still read the frozen ledger.
- The corrections did not exist before `built_at`. The reader refuses an earlier `as_of`; read the frozen ledger
  for that.
