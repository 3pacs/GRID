# Pre-registration: volatility gap, SPY, forward paper log v1 (vg1-volatility-gap-v1)

Status: registered 2026-12-17 (the git commit that adds this file is the registration record). Not started:
the start session is set after the merge (section 2).
Owner: Anik. Author: Claude (Opus 5.5).
The UTF-8 LF body strictly between the markers is immutable once this file is merged; its SHA-256 is pinned in
`paper_log/vg1_ic1.py` (`VG1_BODY_SHA256`). Any change to the body is a new version (v2) with a new start. Nothing
here trades, writes to the GRID database, or changes a weight, a signal or a briefing.

<!-- PREREG-BODY-START -->

## 1. Source and question

Source idea: an options primer posted on X by @MikeTheTrader on 2026-12-15 (Agent-TODO-GRID item). The claim
tested: when implied volatility sits well above recent realized volatility, the premium that implied volatility
then earns over the volatility that follows is larger. Forward only. No outcome after the start exists, and no
backtest of this rule on GRID's history was run for this registration.

## 2. Start and the one look

- START: the first NYSE regular session strictly after the New York calendar date on which the commit adding this
  file is merged to main. After the merge the owner writes that date into `VG1_START` in `paper_log/vg1_ic1.py`
  (one code line; this body does not change). While `VG1_START` is unset, the evaluator counts nothing and
  evaluates nothing.
- The look: once, when 250 valid sessions on or after START exist. It uses the first 250 valid sessions in date
  order; later sessions are never added. A repeat run returns the same result.
- Until then the evaluator reports counts only: sessions decided, valid, pending, and exclusions by reason code.
  It never reports a mean, a slope, a p-value or any outcome. Any earlier look at outcomes is not part of this test
  and cannot stop, extend or change it.
- Stop rule: if more than 10% of the first 30 decided sessions after START are excluded, v1 stops without a look
  and the cause is fixed in a v2 with a new start.

## 3. Sessions and the availability cutoff

- Sessions are NYSE regular sessions (`ingestion.market_calendar.is_market_open`). t+k is the k-th session after t.
- Cutoff C(t): 09:00 America/New_York on the first session after t.
- Every input for decision t, the value at t and the trailing history behind it, is the value GRID held at C(t),
  by receipt: the `raw_series.pull_timestamp` of the vintage. A vintage received after C(t) does not exist for t.
- Each outcome value dated d is the value GRID held at C(d). A later correction is not used.

## 4. Inputs

- SPY close: `YF:SPY:close`, completed captures only (`store.observations.read_completed_closes`, boundary 17:00
  America/New_York on the session day, `evaluation.prices.us_listed_close_boundary`), yfinance and TIINGO vintages
  pooled. The value is the newest held vintage. If the held vintages of one label differ by more than 0.05%, the
  label is ambiguous.
- VIX: `CBOE:VIX`, source CBOE (Cboe's own close, the series `vix_spot` resolves from). The resolved feature
  `vix_spot` is not read: `resolved_series` has no write clock, so its rows cannot be cut at C(t).
- Regime: GRID stores no Gaussian-mixture regime label point in time. `discovery/clustering.py` refits a mixture on
  the whole history on each run and writes CSV files, and its labels change between runs. The stored daily label
  `regime_history` comes from `scripts/auto_regime.py`'s stress index, not a mixture, so it is not used either.
  Regime_t is the `gamma_state.regime` field of the `market_state_daily` decision record for session t, as it
  stood at C(t) (`intelligence.regime.market_state_reader.read_decision_record`): LONG_GAMMA, SHORT_GAMMA or
  NEUTRAL from `dealer_gex_daily`. It is UNAVAILABLE when no record for session t stood at C(t) or when its
  `gamma_state` status is not ok. Regime never excludes a session.

## 5. Definitions

- RV20_t = sqrt(252) x sample standard deviation (ddof 1) of the 20 daily log returns of SPY's close ending at t
  (closes t-20..t).
- gap_t = VIX_t / 100 - RV20_t.
- RV21fwd_t = sqrt(252) x sample standard deviation (ddof 1) of the 21 daily log returns over t+1..t+21
  (closes t..t+21).
- R21_t = ln(close_{t+21} / close_t).
- VRPfwd_t = VIX_t / 100 - RV21fwd_t.
- Gap tercile at t: the 33.33rd and 66.67th percentiles (numpy linear) of gap over the 252 sessions t-252..t-1, as
  held at C(t); at least 200 of them must be computable. Bottom: gap_t <= the lower bound. Top: gap_t > the upper
  bound. Middle otherwise. Session t itself and every later session are never in its own bounds.

## 6. Relation to market-state/4's variance risk premium

`intelligence/regime/market_state.py` (market-state/4, PR #1707) defines `variance_risk_premium` as VIX^2 minus
SPY's realized variance, in squared volatility points (VIX 20 = 400). Its realized variance is the mean squared
daily log return over 21 returns (not demeaned), times 252, times 100^2. gap_t is not that quantity, and the
market-state function is not reused. The differences: gap is in volatility units, not variance; RV20 uses 20
returns, not 21; RV20 is a sample standard deviation around the window mean (ddof 1), not a root mean square. Gap
is not a monotone transform of the market-state premium. The SPY bases differ
too: market-state reads `spy_full` or `YF:SPY:close` by pull time; VG1 reads completed captures only.

## 7. Exclusions (reason codes, first that applies)

- `missing_close`: no completed SPY close for t held at C(t).
- `ambiguous_close`: the held close vintages for t disagree by more than 0.05%.
- `missing_vix`: no `CBOE:VIX` value for t held at C(t).
- `stale_vix`: the held VIX values for t and the 4 sessions before it are identical (5 identical prints).
- `short_history`: RV20_t cannot be computed (a close in t-20..t-1 is missing or ambiguous at C(t)), or fewer than
  200 of the 252 trailing gaps can be computed.
- `missing_outcome`: a close in t+1..t+21 is missing or ambiguous at its own cutoff.
- Not an exclusion: `horizon_open`, a session whose C(t+21) has not passed. It is pending.

## 8. Reports at the look (effect sizes first)

(a) OLS of VRPfwd_t on a constant and gap_t, slope with Newey-West standard error (Bartlett kernel, 21 lags, no
small-sample factor). Mean VRPfwd by gap tercile, with Newey-West standard errors from a regression on the three
tercile dummies (no constant).
(b) Mean R21 by gap tercile, Newey-West standard errors the same way. (b) is underpowered (about 12 independent
21-session windows in 250 sessions) and is reported, never judged.
Both (a) and (b) are also reported within each regime value. Within-regime results are descriptive.
Rows are in date order; excluded sessions leave gaps that the Newey-West sum treats as adjacent.

## 9. The judged hypothesis

H-a: mean VRPfwd in the top gap tercile minus the bottom tercile is greater than zero.
Test: OLS of VRPfwd_t on a constant, a middle-tercile dummy and a top-tercile dummy (bottom is the base), over the
250 sessions of the look. The top coefficient is the top-minus-bottom difference. Newey-West standard error,
Bartlett kernel, 21 lags. One-sided p from the standard normal. PASS if the coefficient is above zero and p < 0.05.
FAIL otherwise. INCONCLUSIVE if the top or the bottom tercile has fewer than 40 sessions, or the standard error is
not positive and finite.

## 10. Out of scope, and why

QQQ and IWM are not tested. The Nasdaq-100 volatility index (VXN) in GRID has been stale since 2026-04-02. The
Russell 2000 volatility index (RVX) is not held. GRID's per-ticker `iv_atm` and `iv_skew` have a method break
after 2026-11-19: the 25-delta inputs stop, and the m90/m110 v1 inputs start between 2026-11-23 and 2026-11-25
(`spy_iv_atm` read 0.103 on 2026-11-25). A per-ticker version waits for a consistent implied-volatility series.

## 11. What a result means

- PASS: a wide gap between VIX and recent realized volatility has been followed by a larger forward premium in this
  forward window. That earns a second, independent forward test before any position sizing uses it.
- FAIL or INCONCLUSIVE: the gap stays out of trading decisions.
- Either way, (b) says nothing about direction.

<!-- PREREG-BODY-END -->

## Owner interpretation of the stop rule (2026-12-22, outside the pinned body)

Anik approved this reading on 2026-12-22, before START was set. The pinned body above is unchanged. "The first 30
decided sessions after START" means the first 30 scheduled sessions in chronological order after START. Early final
exclusions may cause a stop. All 30 must resolve for the cohort to clear. Later sessions do not substitute. This is
how `paper_log/vg1_ic1.py` counts the cohort.
