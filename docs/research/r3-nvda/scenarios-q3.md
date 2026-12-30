# R3 NVDA: scenarios with margins, commitments and cash timing

Written 2026-12-30 for #1085 (R3). It uses NVIDIA's 10-Q for the quarter ended 2026-10-25.

**These are conditional calculations, not forecasts, and no recommendation or trade signal.** Each value follows
from its assumptions. No person has reviewed them.

- Numbers: `scenarios-q3-companion-v1.json`
- Code: `analysis/r3_nvda_scenarios_q3.py`
- Read: `python -m analysis.r3_nvda_scenarios_q3 --as-of current_review`, or `load(as_of=...)`
- Check: `python -m analysis.r3_nvda_scenarios_q3 --check`

The frozen v2 scenarios multiply revenue by an assumed cash margin. They use no gross margin, no commitments and no
delivery timing. They stay unchanged as the record from before the report. This file adds those three.

## Result: four quarters, Q4 FY2027 to Q3 FY2028 (53 weeks)

| | Bear | Base | Bull |
|---|---|---|---|
| Revenue | $454.5B | $528.1B | $575.0B |
| Gross margin | 69.6% | 71.5% | 73.5% |
| Operating cash flow before timing | $239.0B | $289.6B | $326.9B |
| Capital spending | -$18.5B | -$21.2B | -$22.8B |
| Free cash flow before timing | $220.5B | $268.5B | $304.1B |
| Inventory build | -$83.0B | -$28.7B | -$26.9B |
| Receivables | -$6.6B | -$14.8B | -$21.6B |
| Suppliers' credit and customer prepayments | +$4.8B | +$2.1B | +$2.1B |
| Free cash flow | $135.7B | $227.0B | $257.7B |
| Free cash flow margin | 29.9% | 43.0% | 44.8% |
| Multiple (assumed) | 20 | 28 | 35 |
| Conditional value per share | $176 | $304 | $431 |
| The same with stock compensation counted as a cost | $169 | $294 | $419 |
| The same if the timing drain came back every year | $111 | $259 | $367 |
| Net cash at the end, after $13.3B of equity commitments | $143.6B | $234.9B | $265.6B |

- Free cash flow here is before interest and other financing (an FCFF proxy, not FCFE). That is why net cash is
  added separately.
- The values per share use Q3's diluted weighted average share count, held fixed. They are not price targets.
- Net cash at the end leaves out interest, dividends, buybacks, guarantees and any value of the stakes bought.

## What it shows

- **Supply commitments are the largest cash risk.** $221.3B of supply falls due in these four quarters, on an even
  split of FY2028. Cost of revenue is $150.5B in the base case. To use all of it at a 71.5% margin, NVIDIA would
  need about $776B of revenue.
- **Weak demand hurts twice.** In the bear case NVIDIA takes all the supply, sells less, and inventory grows from
  $39.7B to $122.8B.
- **Disclosed customer contracts cover under 1% of the revenue.** NVIDIA publishes no order book, so no scenario
  rests on signed orders.
- **The multiple matters most.** Moving it from 20 to 35 moves the base value from $217 to $380. Six points of
  gross margin move it by about $29.

## Sensitivities on the base case

Value per share by gross margin and multiple:

| Gross margin | 20x | 28x | 35x |
|---|---|---|---|
| 67.5% | $204 | $285 | $356 |
| 69.5% | $210 | $295 | $368 |
| 71.5% | $217 | $304 | $380 |
| 73.5% | $224 | $314 | $392 |

Free cash flow by share of commitments taken and change in receivable days:

| Taken | 10 days faster | As in Q3 | 10 days slower |
|---|---|---|---|
| 60% | $265.3B | $250.2B | $235.2B |
| 80% | $244.0B | $229.0B | $213.9B |
| 100% | $205.5B | $190.5B | $175.4B |

Timing, against the base case's $227.0B of free cash flow:

| Case | Free cash flow | Value per share |
|---|---|---|
| Assumed revenue growth moved one quarter later | $216.1B | $294 |
| A quarter of each quarter's purchases moved one quarter later | $237.3B | $305 |
| Growth later, and all commitments taken | $179.5B | $292 |

These move assumed growth and assumed purchase dates. They don't model orders, shipments or a shortage: late supply
never limits revenue. The gain in the second row is mostly $10.3B of purchases pushed past the four quarters, not
money saved. Purchases beyond the commitments are zero in all four cases.

## How it works

1. Q4 revenue, gross margin and operating expenses start from NVIDIA's outlook. Q4 has 14 weeks, so growth is
   applied per week.
2. Commitments due times the share taken gives purchases. Purchases above cost of revenue build inventory.
   Purchases are never below cost of revenue; any buying beyond the commitments is shown.
3. Receivables follow days outstanding.
4. The multiple applies only to free cash flow before timing, for a 52-week year. Working-capital timing and net cash are each
   added once. The last row of the first table shows what changes if the drain is permanent instead.

## Limits

- The multiples and the growth after Q4 are carried over from v2 and are assumptions, not measurements. So is every
  other figure under `assumed`, each with its reason.
- The base share taken, 81%, is Q3's purchases divided by half of what was due in the second half of FY2027. Cost of
  revenue includes some costs that are not supply purchases, so this is rough.
- All cost of revenue is met from these commitments. If some costs come on top, inventory grows more than shown.
- The 10-Q gives commitments by year, not by quarter.
- No write-down is modelled. In the bear case the extra inventory would probably cause one, so its margin may be
  too high.
- Equity investments ($13.3B due in the four quarters) and guarantees (up to $118.0B) stand outside free cash flow and value. The
  equity investments are deducted in the net cash row.
- There is no comparison with the share price, because no dated price has passed the R1 checks.
- These scenarios did not exist before `built_at`. The reader refuses an earlier `as_of`; read the frozen v2 set for
  that.
