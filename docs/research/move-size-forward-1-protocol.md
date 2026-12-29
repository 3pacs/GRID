# Move-size forecast, forward test 1: rules set before its first day

Each evening GRID saves its move-size forecast before the next session opens. On a day fixed now, what was saved is scored, once.
Nothing here says which way a price will go, and nothing here trades, publishes or feeds the Oracle. A pass is evidence for the owner's decision.

## Why another test
Exams A, B and C (`move-size-results.md`) scored old days with the prices GRID holds today. They are research. This test is the
one they said was still needed: days nobody has seen, a start time nobody here typed, a last day fixed in advance, every registered name
counted, and scores computed from the bytes that were hashed. It also puts a plain VIX rule, with ranges of its own, beside the model.

## Fixed now, in `move-size/forward-1.json`
- **Days:** 84 forecast sessions, 2027-02-01 to 2027-06-01. The last judged outcome ends on 2027-06-08. The verdict is written on 2027-06-15,
  which leaves a week for late prices. These days are reserved: `scripts/move_size_study.py` refuses an exam that starts on or before the verdict day.
- **Names:** SPY, QQQ and 503 stocks: the S&P 500 members on `config/sp500_membership.json` on 2026-12-28, in Tiingo's spelling. The list does not change if
  the index does. A name that stops trading stays in the count.
- **Model:** `frozen-v2.json` and `analysis/move_size.py`, unchanged since exams B and C. Its coefficients are refitted each session on past prices only, as there.
- **The VIX rule:** VIX squared over 252 for each session ahead. For a stock it is multiplied by that stock's own trailing ratio of outcome to rule. Its
  80 % ranges come from the same range method as the model's. This is rival A for the funds and rival B for the stocks in the earlier protocols.
- **GRID today:** the variance of the last 20 daily returns, plain and on a trailing scale, as in the earlier exams.
- **Prices:** GRID's stored Tiingo open, high, low, close and splits, and Cboe's VIX close. A price counts if it was pulled after its session's close.
  The first value saved for a day stays. If VIX is not there by the last run before the open, the day before's is used once and counted.
- **History:** from 2019-01-02 to ten sessions before the test is opened, read once and kept as one hashed file. Later prices are saved in the log as they come. A day whose close moved by a log of more than 0.6 with no recorded
  split has its open blanked, so the model does not learn from a bad price. That applies to history only. A large move inside the test stays in and is scored.

## What is judged: 1 and 5 sessions ahead
Error is QLIKE on the summed daily variance. The average is over the two horizons. The 21-session forecast is saved and reported, not judged: 84 sessions hold
four separate 21-session periods. The verdict day comes ten sessions after the last forecast, so the last 11 of those outcomes are still running then. That is by design and no lack of data: the result gives
the sessions whose 21-session outcome has ended (73 without a closure) and the share of those that was scored.

**The stocks pass when all of these hold:**
1. The median stock's error is at least 5 % below GRID's estimate, and at least 5 % below the same estimate on a trailing scale. A stock with nothing scored counts as no improvement.
2. It is below the scaled estimate in both halves of the test.
3. With squared returns in place of the daily variance, the median stock's loss is still below both of GRID's estimates.
4. The 80 % ranges hold between 75 % and 85 % of moves, over all stocks and both horizons.
5. At most 2 % of the forecasts have an endless range.

The band in point 4 is wider than exam B's 78 to 82. Stocks move together, so four months hold far fewer separate tests than names times days, and single years in
exam B ran from 77.9 % to 82.2 %. The band was chosen from that spread, before any day of this test. The block interval is reported beside the figure.

**Which forecast is offered for stocks:** the model, if its error is below the VIX rule's at both horizons (session averages, one-sided Newey-West t, 5 % after Holm). Otherwise
the result says the model did not clearly beat the rule, and the simpler one is the default. This one comparison is an average over stocks, so an outcome with a close-to-close
log move over 0.6 and no recorded split is left out of it and counted: one unrecorded split would outweigh every other stock. Such an outcome stays in everything else.

**SPY is judged apart.** A forecast fits if its error is at least 5 % below the scaled estimate and its ranges hold 70 % to 90 %, with at most 2 % endless; 84 sessions cannot say more about one
name. The rule is the default. The model is offered only if it fits and beats the rule at both horizons by the same test. QQQ is reported, not judged.

**No verdict without enough data.** If under 90 % of the registered stock forecasts can be scored at either judged horizon, or more than
10 % of sessions used the day before's VIX, the result is INCOMPLETE and no score is written. If only SPY has under 90 % of its sessions, SPY's part alone is INCOMPLETE. There is no second try on these days.

**It does not open unless GRID can carry it.** `open` refuses if over 5 % of the stocks, or SPY, would have no complete forecast that day, or if VIX was stored after the next open on more than
10 % of the last 60 sessions. `check` answers the same question at any time and writes nothing. From the merge to the verdict day, GRID's daily price pull keeps every registered name, also one that leaves the index.

## What makes it checkable
- **Start time.** `open` needs GitHub's own record of the pull request that merged this file, and runs only from that merge commit. It refuses if the merge came after the open on the first day. Anyone
  can ask GitHub for that record again.
- **Order.** Prices and forecasts go into an append-only file in which every line carries the hash of the line before it. A forecast needs a clock reading before the next
  session's open, taken after the work and just before the write. A session without one is marked missed on the next run and stays empty.
- **Same bytes.** The history file is hashed and parsed from the same read. Everything later is scored from the log itself. Each forecast carries a hash of the prices it was made from,
  and `audit` recomputes any saved forecast from the lines before it.
- **Same code.** The header pins the merge commit, the files that matter and the packages. Another version of a file is refused. A package may be updated only if a fixed made-up example still gives the
  same numbers to nine digits.
- **One of each.** One log, in the registered folder. A lock lets one run write at a time. A second forecast for a session, a second verdict and a second opening are refused. `status` never shows a score before the verdict, and exits 1 when a session was not dealt with in time.

## What it still rests on
- The clock and the log live on GRID's server. Someone with full control of it could rebuild the whole file. Copies of the anchor file kept elsewhere during the test rule that out for the
  days they cover, and `status --anchor` checks one. Whether copies were kept has to be said beside the result.
- Dividends after the history file are not taken out of the overnight move, as in exam C. That adds a small move on a few days a year for each payer, to the model, the rule and GRID's estimate alike.
- Stored Tiingo days are not revised, so a wrong price stays wrong for all of them.
- The model reads 22 sessions without a gap, as in the exams. A price that never arrives costs that name about five weeks of forecasts. One that is only late costs nothing once it is in.
- The registered sessions stay the registered sessions. Missing prices, for one name or for all of them, are missing data and count against the test. A session leaves the count
  only if the exchange did not open, and that has to be proven at the time by its own notice about that very day. `closure` takes the saved page from nyse.com, nasdaqtrader.com or sec.gov and refuses it
  unless it names the date and says the market is closed then. The log keeps the address, the page's hash, the words, who checked it and when. It has to be written before the next scheduled session
  opens. Later than that, or without such a notice, the day stays in the count as missing. A price or VIX stored for the day voids the record. The verdict lists every day taken out.
- One four-month stretch is one kind of market.

## Not started by merging
Merging this adds files. Opening the test and scheduling its two daily runs on the server is a separate step that needs the owner's yes, before 2027-02-01.
