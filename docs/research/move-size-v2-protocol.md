# Move-size forecast v2: rules set 2026-12-23 PT, before any v2 exam day was read

## What happened to v1 (rules in the v1 protocol, one look, Exam A: SPY and QQQ, 2023-01-03 to 2026-04-01, 814 sessions)
- Error against today's GRID estimate: 36% lower on SPY (31% after putting GRID's estimate on the same scale), better in both halves and
  every year. QQQ 25% and 22%.
- The 80% ranges held 84.2% of moves (1 session 82.8%, 5 sessions 84.2%, 21 sessions 85.7%). The bar was 78% to 82%. **v1 failed.**
- Against the plain "VIX divided by 16" rule (the best simple rival on development days) it won clearly at 1 and 5 sessions, and not
  at 21. Scaled VIX and GJR-GARCH stayed in the Model Confidence Set with it on SPY.

## Why the ranges were too wide, and the one change
On development days only (2017-06 to 2022-12), the range setting forgot too slowly: over single years it was off by 4.6 points on average.
Remembering 252 finished forecasts instead of 504, with an adaptive step of 0.01 instead of 0.005, cut that to 1.7 points and held
78.8% to 79.9% at every horizon. That is the only change. The size regression is v1's, not refitted or rechosen: log form, HAR + VIX + last down
move, 1,000 sessions. Fifteen range settings were tried on development days; all are listed in `v2-range-settings.txt`.

## v2 exams, one look each, on days or names no version has scored
- **Exam B, stocks:** S&P 500 members by date from GRID's Tiingo index store, forecasts from 2023-01-03 to the last session held with a VIX
  close. Members with at least 250 exam sessions. Pass: median stock's error at least 5% below both G and GS, better than both in
  both halves, second proxy agrees in sign, and the 80% ranges hold 78% to 82%, pooled over stocks and horizons.
- **Exam C, new days:** SPY and QQQ, forecasts from 2026-04-02 to the last session held. Pass: SPY's error at least 5% below both G and GS,
  and 80% inside the 95% block-bootstrap interval (21-session blocks) of the pooled coverage. About 180 sessions cannot tell 80% from
  84%, so the 78-82 line is reported there and not used as the gate.
- Both must pass for the forecast to be offered to GRID. Nothing is wired in by this study.

## Said plainly
Exam B shares its calendar with v1's Exam A, and I know the index ranges were too wide in those years, so B is a new test for the stocks and not a
fully blind one. Exam C is blind and short. If v2 fails, that is written down and the idea waits for new days; no v3 on these days.
Data differences: GRID's own SPY and QQQ bars are used unadjusted (a dividend adds about 0.3% to four overnight moves a year).
