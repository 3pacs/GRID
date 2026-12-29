# R3 NVDA: revenue to cash bridge, Q3 FY2027

Written 2026-12-29 for issue #1432. It adds Q3 (2026-07-27 to 2026-10-25) to
`revenue-cash-bridge-v1.md`, which is unchanged. It is historical accounting, not a forecast, a
valuation or a trade signal.

- Numbers: `revenue-cash-bridge-q3-companion-v1.json`
- Code: `analysis/r3_nvda_bridge_q3.py`
- Reproduce: `python -m analysis.r3_nvda_bridge_q3 --check`
- Source: NVIDIA's Q3 10-Q, filed 2026-12-09
  ([filing](https://www.sec.gov/Archives/edgar/data/1045810/000104581026000101/nvda-20261025.htm)),
  pinned in `tests/fixtures/sec_financial_periods/`

## What it shows

**Operating cash flow doubled from $24.1B to $48.3B. Higher earnings contribute $13.1B of the $24.2B
rise, and the taxes-payable timing component $6.9B.**

| USD millions | Q2 | Q3 | Change |
|---|---|---|---|
| Earnings before working capital | 54,785 | 67,847 | +13,062 |
| Receivables growing with revenue | −7,286 | −12,860 | −5,574 |
| Receivables residual | −15,063 | −5,114 | +9,949 |
| Income tax accrued, not yet paid | −5,432 | +1,454 | +6,886 |
| Customer prepayments and deferred revenue | +3,295 | −1,500 | −4,795 |
| Supplier prepayments and other assets | −5,497 | −1,366 | +4,131 |
| Inventory | −5,784 | −8,148 | −2,364 |
| Accounts payable | +1,915 | +4,425 | +2,510 |
| Everything else | +3,144 | +3,516 | +372 |
| **Operating cash flow** | **24,077** | **48,254** | **+24,177** |

- **The tax item is arithmetic, not an observed payment.** It is the change in the current taxes payable
  balance: down $5.4B in Q2, up $1.5B in Q3. The 10-Q does not report the amount of income taxes paid.
- **Customer prepayments were used up faster than new ones arrived.** Deferred revenue fell from $6.4B to
  $4.9B. It supplied $16.0B of Q3 revenue (13.8%).
- **The receivables residual is still negative.** It is what is left after assuming receivables grow in
  line with revenue. The 10-Q names extended payment terms for certain investment-grade customers, from
  90 days up to one year, but gives no amount. The residual does not measure them.
- **Gross margin was 74.8%** and the operating margin 66.9%.

## Free cash flow on each basis (USD millions)

| | Q3 |
|---|---|
| NVIDIA's definition | 43,777 |
| FCFF (before financing) | 43,682 |
| FCFE (after financing) | 42,777 |

FCFE is after a $1.0B debt repayment. The financing lines give the same net amount as the change in debt
to within $5M. Net cash was $21,141M on 2026-10-25, down from $23,220M.

## Limits

- **Q3 cash flow is a subtraction.** The 10-Q reports nine months, so each line is nine months less the
  first half. Rounding can move a line by $1M or $2M. NVIDIA's release shows 48,253 for operating cash flow.
- **One line was regrouped.** The 10-Q now lists losses from derivatives ($829M for nine months). The
  first-half statement had no such line, so it is counted with "other" here.
- **NVIDIA's controls.** The 10-Q reports material weaknesses in internal control. It says they "did not
  result in a misstatement" of earlier statements or of this quarter's, and that its conclusions about
  its controls for Q1 and Q2 "should no longer be relied upon". This settles the point that v1 left unchecked.
- **The pinned file is not the raw download.** The SEC's web server had added 473 bytes of scripts and a
  tracking pixel. They were removed, and the result has exactly the size EDGAR lists. Both hashes are in the
  provenance file.
- **Do not use for earlier dates.** A replay of a decision made before `built_at` must not read this.

## Still open in #1432

No source in the ledger gives NVIDIA dollars, a delivery date and cancellation terms for one order, so
none of the 26 demand records can be tied to revenue. NVIDIA discloses remaining performance obligations
only for contracts longer than one year ($3.9B). That is not its order book.
