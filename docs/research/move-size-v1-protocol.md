# Move-size forecast v1: rules set before any data was scored (2026-12-23 PT)

Status: written before any forecast, loss or coverage was computed. Seen so far: file headers, first and last rows only.
A forecast of SIZE, never of direction. Nothing here trades, writes to GRID's database or changes a live weight.

## Question
Does a small regression on past daily ranges and VIX forecast the size of the next 1, 5 and 21 sessions' move better
than what GRID uses today (standard deviation of the last 20 close-to-close log returns, `oracle/engine.py`
`_get_realized_daily_vol`), and are its 80% ranges honest?

## Data
- Exam A, index ETFs: SPY and QQQ daily open, high, low, close, adjusted close, 2010-01-04 on (Yahoo history shipped in
  the MIT repository vivek-v-rao/OHLC-Vol at c46f69d) and Cboe VIX daily closes (GRID `data/cboe_vix_history.csv`, to 2026-03-31).
- Exam B, stocks: GRID's Tiingo index store on grid-svr (814 price files, S&P 500 members by date), same VIX series.
- Development days: outcomes ending on or before 2022-12-30. Exam days: forecasts made from 2023-01-03 on.
- The exam days are opened once per exam. The model is frozen before Exam A and does not change between A and B.

## Definitions
- Daily variance v = ln(open / previous close)^2 + Garman-Klass(open, high, low, close), dividends and splits taken
  out through the adjusted close. Floor: 1% of the mean v of the previous 252 sessions.
- Target for horizon h: Y = sum of v over the next h sessions. A forecast F is a variance for the same h sessions.
- Loss (QLIKE) = Y/F - ln(Y/F) - 1. Second proxy, reported as a check: squared close-to-close returns in place of v,
  loss = ln F + Y/F. The two must agree in sign.
- Every forecast is made after the close of session t from data through t. Fitting rows end 21 sessions before t at the latest
  (the gap the vault item asks for). Refit every session: a published study of 1,445 stocks found rarer refits cost accuracy.

## Forecasts compared
- G  = today's GRID: 20-day sample variance x h, exactly as coded.
- GS = G x a trailing scale.   A = VIX^2/252 x h.   B = A x a trailing scale.   R = trailing 21-day mean of v, x h, x a trailing scale.
- J  = GJR-GARCH(1,1), Student-t, `arch` 9.0.0, refit every 21 sessions, x a trailing scale (SPY and QQQ only).
- M  = the candidate: HAR regression (last day, last 5, last 22 sessions), x a trailing scale.
- Trailing scale = mean of Y/F over the last 630 finished forecasts (at least 126), so no model is punished for its units.
- E  = M plus VIX/VIX3M and VIX9D/VIX: only where those series are held (grid-svr); reported, not part of the bar.

## Choosing M (development days only)
Grid of 12: form {log regression; level regression weighted by 1/(22-day mean)^2} x inputs {HAR; HAR+VIX; HAR+VIX+last down move}
x window {630, 1000}. Pick the lowest QLIKE averaged over SPY and QQQ and the three horizons (each cell divided by GS's loss), on the days all 12
have. If a simpler input set is within 0.5% of the best, take the simpler one.

## 80% range
Plus or minus q x sqrt(F) around no change, q = the 80% conformal quantile of |close-to-close move| / sqrt(F) over the last 504
finished forecasts, with the adaptive step of Gibbs and Candes (gamma 0.005; same method as GRID's `oracle/uncertainty.py`).

## Pass bar (told to Anik before the build)
1. Error: M's mean QLIKE is at least 5% below G's, averaged over the three horizons, on SPY (Exam A) and on the median stock (Exam B),
   and M is better than G in both halves of the exam days.
2. Honesty: the 80% ranges hold 78% to 82% of outcomes, pooled over names and horizons, in each exam.
Both exams must pass for the forecast to be offered to GRID.

## Keep it simple rule (from the vault item)
M must also beat the best of GS, A, B, R, J (picked on development days) on SPY: Diebold-Mariano, h-1 Newey-West lags (at least 5), Holm across
the three horizons, p < 0.05. If M passes the bar but not this, the simplest forecast that passes the bar is the one offered.
The Model Confidence Set (`arch`, 10%) is reported beside it.

## Reported whatever happens
Each horizon, name and year; 2026 alone; coverage in calm, middle and fearful VIX thirds; every configuration tried and its loss.
A fail is written down and nothing is shipped. A change after an exam is a v2 with new, later exam days.

## Known limits
Daily ranges stand in for 5-minute data. SPY and QQQ move together, so Exam A is close to one test. 21-session outcomes overlap: about
39 separate ones in Exam A. The SPXVIX tables Anik shared used 2026, so 2026 is not wholly untouched as an idea source.

## Amendment 1 (2026-12-23 PT, before any real price was scored; made after tests on made-up prices)
Garman-Klass reads a little low when prices move in steps (16% low on a made-up path of 78 steps). That would punish G for its units, not
for its skill. So bar 1 is made stricter: M must be at least 5% below BOTH G and GS (G put on the same scale).
