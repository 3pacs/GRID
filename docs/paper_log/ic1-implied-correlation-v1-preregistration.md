# Pre-registration: implied-correlation crowding, SPY, forward paper log v1 (ic1-implied-correlation-v1)

Status: registered 2026-12-17 (the git commit that adds this file is the registration record). Not started:
the start session is set after the merge (section 2).
Owner: Anik. Author: Claude (Opus 5.5).
The UTF-8 LF body strictly between the markers is immutable once this file is merged; its SHA-256 is pinned in
`paper_log/vg1_ic1.py` (`IC1_BODY_SHA256`). Any change to the body is a new version (v2) with a new start. Nothing
here trades, writes to the GRID database, or changes a weight, a signal or a briefing.

<!-- PREREG-BODY-START -->

## 1. Source and question

Source idea: a QQQ forecast post on X by tailthatwagsdog, covering 2026-04-06 to 2026-12-07. The claim tested:
when implied correlation and VIX are both low against their own past year, the market is crowded and complacent,
and a sharp drop in the next week is more likely. Forward only. No outcome after the start exists, and no backtest
of this rule on GRID's history was run for this registration.

The post used Cboe's 1-month implied correlation index (COR1M). GRID holds only the 3-month index, COR3M
(`implied_correlation_3m`, history from 2006-01-03). This test uses COR3M. Adding COR1M is a separate change, and
a COR1M version would be a new registration.

## 2. Start and the one look

- START: the first NYSE regular session strictly after the New York calendar date on which the commit adding this
  file is merged to main. After the merge the owner writes that date into `IC1_START` in `paper_log/vg1_ic1.py`
  (one code line; this body does not change). While `IC1_START` is unset, the evaluator counts nothing and
  evaluates nothing.
- The look: once, when 250 valid sessions on or after START exist. It uses the first 250 valid sessions in date
  order; later sessions are never added. A repeat run returns the same result.
- Until then the evaluator reports counts only: sessions decided, valid, pending, and exclusions by reason code.
  It never reports a mean, a rate, a p-value or any outcome. Any earlier look at outcomes is not part of this test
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

- Implied correlation: `CBOE:COR3M` (`implied_correlation_3m`), source CBOE.
- VIX: `CBOE:VIX`, source CBOE (the series `vix_spot` resolves from).
- The resolved features are not read: `resolved_series` has no write clock, so its rows cannot be cut at C(t).
- SPY close, high and low: `YF:SPY:close`, `YF:SPY:high`, `YF:SPY:low`, completed captures only
  (`store.observations.read_completed_closes`, boundary 17:00 America/New_York on the session day,
  `evaluation.prices.us_listed_close_boundary`), yfinance and TIINGO vintages pooled. The value is the newest held
  vintage. If the held vintages of one label differ by more than 0.05%, the label is ambiguous.

## 5. Definitions

- P20 of a series at t: the 20th percentile (numpy linear) of its values over the 252 sessions t-252..t-1, as held
  at C(t); at least 200 of them must be held. Session t itself is never in its own percentile.
- crowded_t: COR3M_t <= its P20 at t AND VIX_t <= its P20 at t.
- MDD5_t = min(low over t+1..t+5) / close_t - 1.
- RNG5_t = ln(max high over t+1..t+5 / min low over t+1..t+5).
- Drawdown day: MDD5_t <= -2%.
- VIX tercile at t: the 33.33rd and 66.67th percentiles of VIX over t-252..t-1, as held at C(t). Bottom: VIX_t <=
  the lower bound. Top: VIX_t > the upper bound. Middle otherwise.

## 6. Exclusions (reason codes, first that applies)

- `missing_close`: no completed SPY close for t held at C(t).
- `ambiguous_close`: the held close vintages for t disagree by more than 0.05%.
- `missing_vix` / `missing_icorr`: no value for t held at C(t).
- `stale_vix` / `stale_icorr`: the held values for t and the 4 sessions before it are identical (5 identical
  prints).
- `short_history`: fewer than 200 of the 252 trailing VIX or COR3M values held at C(t).
- `missing_outcome`: a high or low in t+1..t+5 is missing or ambiguous at its own cutoff.
- Not an exclusion: `horizon_open`, a session whose C(t+5) has not passed. It is pending.

## 7. Reports at the look

- Crowded and not crowded: session counts, mean MDD5, mean RNG5, and P(MDD5 <= -2%), and each crowded-minus-not
  difference.
- 95% confidence intervals: percentile intervals from a joint moving-block bootstrap of the session rows (block 5,
  10,000 draws, numpy `default_rng(20261217)`). Draws without a session in both groups are dropped and counted.
- The same, within each VIX tercile. Within-tercile results are descriptive.

## 8. The judged hypothesis

P(MDD5 <= -2%) is higher on crowded sessions than on the others.
Statistic: d = P(drawdown | crowded) - P(drawdown | not crowded), over the 250 sessions of the look.
Test: the crowded flags stay where they are; the drawdown-day indicator series is resampled by moving blocks (block
5, 10,000 draws, numpy `default_rng(20261217)`, its own generator). p = (1 + the number of draws with d* >= d) /
10,001. PASS if d > 0 and p < 0.05. FAIL otherwise. INCONCLUSIVE if fewer than 20 sessions are crowded, or if no
session is not crowded.

## 9. What a result means

- PASS: low implied correlation with low VIX has been followed by more frequent 2% weekly drawdowns in this forward
  window. That earns a second forward test, on COR1M if GRID holds it by then, before it enters any risk rule.
- FAIL or INCONCLUSIVE: the crowding flag stays out of trading decisions.

<!-- PREREG-BODY-END -->

## Owner interpretation of the stop rule (2026-12-22, outside the pinned body)

Anik approved this reading on 2026-12-22, before START was set. The pinned body above is unchanged. "The first 30
decided sessions after START" means the first 30 scheduled sessions in chronological order after START. Early final
exclusions may cause a stop. All 30 must resolve for the cohort to clear. Later sessions do not substitute. This is
how `paper_log/vg1_ic1.py` counts the cohort.
