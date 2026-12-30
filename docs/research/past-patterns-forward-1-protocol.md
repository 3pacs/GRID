# Past patterns, forward test 1: rules set before its first week

For each stock the past-patterns check finds the 50 past days whose market looked most like today's and reports how the stock did
afterwards. This test asks whether that says more than how the stock ordinarily does. It is scored once, on weeks that had not
happened when these rules were written. Until it passes, the check marks no call down: `confidence_signal` is 0.0 and the estimate is only
kept as `held_signal`. Nothing here trades.

## The check, as tested
"Looked like today" means four market inputs: the yield curve (T10Y2Y), VIX, the BBB credit spread and the dollar index. Eight more were
planned and never built; the owner chose on 2026-12-29 to drop them and test these four against a baseline. All four must have data. The settings are
hashed in `past-patterns-forward-1.json` (`rule_sha256`); a decision with another hash is not counted. A change to the code that alters
the forecast without changing a setting needs a new trial id too.

## The forecasts
They are saved already. The weekly sweep stores each decision's pattern report in `gateway_decision_records`, which is insert-only and stamped
by the database. Two shares are used, both "rose more than 0.5 % by the first close at or after 7 days":
- **similar:** over the 50 most similar past days;
- **ordinary** (the baseline): over every past session of the last five years that the 50 were picked from.

## Fixed now, in `past-patterns-forward-1.json`
- **Weeks:** the first 26 calendar weeks from 2026-12-31 in which the sweep saved at least 50 names. They are chosen from the saved forecasts
  alone, before any outcome is read. A week the sweep misses is not filled in; the test runs a week longer.
- **Names:** every ticker with at least 40 similar and 250 ordinary days, on the week's first day that has 50 of them. Each counts once a week.
- **Outcome:** GRID's stored completed closes, from the last session before the forecast to the first close at or after 7 days.
- **Verdict:** from 14 days after the last forecast, once. `status` shows counts and never a score. If a week has fewer than 50 outcomes there is
  no verdict and no score until the prices are stored.

## Pass bar
Each forecast's error is its squared distance from what happened (1 rose, 0 did not). A week's result is the mean, over its names, of the
ordinary error minus the similar error. All names of a week share the same 50 days, so the week is the unit, not the name.

**It passes when the 26 weekly results average above zero with a one-sided t of at least 1.708** (5 %, 25 degrees of freedom).

## What the bar means
- A share from 50 days is noisier than one from five years. That noise alone costs about 0.005 of squared error, so similar days have to carry real
  information to win. That is intended: the check would be used as it stands.
- The test is about 7 days. The sweep's own calls run 90 days, and five years hold at most 20 separate 90-day windows. A pass
  says nothing about 90-day calls.
- Past days use the latest revision of each input GRID holds, not the first published one (`state_history_basis`).

## After the verdict
- **Pass:** the owner decides whether 7-day calls may be marked down for their history. Nothing switches on by itself.
- **No pass:** the check stays a description, or is removed. The same rule is not tested again on these weeks. Another input is added only if
  it adds information, as a new trial.
