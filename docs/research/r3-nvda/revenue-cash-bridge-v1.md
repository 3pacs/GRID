# R3 NVDA: revenue to cash bridge, v1

Written 2026-12-29 for issue #1432. This is a companion to the frozen ledger v2, which is
unchanged. It is historical accounting, not a forecast, a valuation or a trade signal.

- Numbers: `revenue-cash-bridge-companion-v1.json`
- Code: `analysis/r3_nvda_bridge.py`
- Reproduce: `python -m analysis.r3_nvda_bridge --check`

It reads only files already pinned in this repository. Nothing is fetched and no database is read.

## What it shows

**Operating cash flow fell $26.3B from Q1 to Q2 FY2027 while earnings rose. Two items are larger
than the whole fall.**

| Change in operating cash flow, Q1 to Q2 | USD millions |
|---|---|
| Earnings before working capital | +7,985 |
| Receivables residual (constant AR/revenue assumption; includes shipment timing and payment terms) | −20,435 |
| Income tax: accrued in Q1, paid down in Q2 | −13,401 |
| Prepayments to suppliers and other assets | −4,514 |
| Inventory | −1,364 |
| Customer prepayments and deferred revenue | +2,750 |
| Everything else | +2,712 |
| **Total** | **−26,267** |

- **The tax part is timing.** Implied cash taxes were about $1.2B in Q1 and $17.1B in Q2, against tax
  expense of $11.6B and $11.8B. The 10-Q says there were no estimated tax payments in Q1 and two federal payments in Q2.
  The amounts are an estimate, because the 10-Q does not report income taxes paid.
- **The receivables residual is not a measure of slower payment.** It is what is left after assuming
  receivables grow in line with revenue: $15.1B in Q2 and $5.1B in Q3. For Q3 NVIDIA names two causes,
  shipment timing within the quarter and extended payment terms, and does not split them. How long
  either lasts is unknown, so the item cannot be given a multiple.
- **At least 7.8% of H1 revenue ($13.9B of $177.8B) was paid or billed before it was recognized.** The
  rest did not pass through deferred revenue.
- **None of the 26 demand records in the ledger can be tied to NVIDIA revenue.** Each lists what is
  missing. NVIDIA discloses only orders longer than one year ($3.2B), not its main order book.

## Criteria of #1432

| Criterion | State | Where |
|---|---|---|
| 2. Recognition bridge | Rules built and tested; every ledger driver is UNAVAILABLE for lack of delivery data. The company-wide total ties to the deferred revenue roll. | `recognition` |
| 3. Operating bridge | Built for Q1, Q2 and H1 from filed statements. Margin by product is UNAVAILABLE. Q3 is UNAVAILABLE until its 10-Q is pinned. | `periods.*.operating_bridge` |
| 5. Valuation convention | FCFF, with net cash added once. NVIDIA's own free cash flow is neither FCFF nor FCFE and is refused. No value per share is given. | `valuation_convention` |
| 6. Temporary or persistent | Cash movements are dated; a multiple is refused unless a flow is shown to persist. Nothing qualifies today. | `cash_timing`, `shock_path`, `capitalise` |
| 7. Coverage | Known, assumed and unknown are listed. | `coverage` |

## Free cash flow on each basis (USD millions)

| | Q1 | Q2 | H1 |
|---|---|---|---|
| NVIDIA's definition | 48,554 | 21,341 | 69,895 |
| FCFF (before financing) | 48,222 | 21,175 | 69,396 |
| FCFE (after financing) | UNAVAILABLE | UNAVAILABLE | 94,791 |

H1 FCFE includes $24.9B of net new debt, so it is not a run rate. The 10-Q's financing lines add to
their reported total with no debt repayment among them, and debt rose by the same amount to within $2M. Net cash at 2026-07-26 was $23,220M.
Frozen v2 multiplies NVIDIA's own figure, which includes interest income, and then adds the cash that
earns that interest. In H1 the two bases differ by 0.7%, so v2's results barely depend on it.

## Limits

- **Q3 is partial.** Only revenue, cash flow and receivables are used, transcribed from
  `post-report-q3fy27.md`. The Q3 10-Q was filed on 2026-12-09
  ([filing](https://www.sec.gov/Archives/edgar/data/1045810/000104581026000101/nvda-20261025.htm)).
  Its bytes are not pinned here, so no number from it is used.
- **NVIDIA's controls.** Its 2026-12-04 late-filing notice
  ([notice](https://www.sec.gov/Archives/edgar/data/1045810/000104581026000095/q3fy27nt10-q.htm))
  reports material weaknesses in internal control and says some earlier conclusions about its controls
  should no longer be relied on. Published summaries of the 10-Q say it reports no misstatement in
  earlier results. That sentence was not checked in the filing. The Q1 and Q2 figures here come from
  the filings as first made.
- **The receivables split is arithmetic**, not an observation: it holds receivable days constant between
  quarters.
- **Interest is taxed at the effective rate**, which is an assumption.
- **Do not use for earlier dates.** `built_at` is when this companion first existed. A replay of an
  earlier decision must not read it.

## What closes the rest

1. Pin the Q3 10-Q and build Q3, including whether the tax timing reversed again.
2. Find a filing that gives NVIDIA dollars, a delivery date and cancellation terms for one order. None
   of the ledger's sources does. If none exists, waive that part of criterion 2 with that reason.
