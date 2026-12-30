# Past patterns, forward test 1: rules set before its first week

For each stock the past-patterns check finds the 50 past days whose market looked most like today's and reports how the stock did
afterwards. This test asks whether that says more than how the stock ordinarily does. It is scored once, on weeks that had not
happened when these rules were written. During it the check marks no call down: `confidence_signal` is 0.0 and what it would have said is
only kept as `held_signal`. Nothing here trades.

## The check, as tested
"Looked like today" means four market inputs: the yield curve (T10Y2Y), VIX, the BBB credit spread and the dollar index. Eight more were
planned and never built; the owner chose on 2026-12-29 to drop them and test these four against a baseline. All four must have data.

Every stored report carries `rule_sha256`: the hash of `intelligence/pattern_library.py` and of every function, class and constant in GRID that
it reaches, however deep: the input and price readers with their SQL, the splits rule and the market calendar. The outcomes are read through
the same code. So the row itself shows which code made it, on the service that ran it, and a report with another hash does not count. A change to
that code ends this trial and needs a new id and registration; `tests/test_pattern_forward.py` fails until then. After the last Sunday such a
change only means that the look runs from the last commit with the registered hash.

Two lists of facts are not in the hash: the calendar's one-off closures, since the exchange can close on a day nobody planned, and the ticker
status file (delisted and renamed companies).

## The forecasts
They are saved already. The Sunday sweep (05:00 UTC, 90-day horizon) stores one row in `universe_ranking_history` with the id of every decision
it made. Each decision keeps its report in `gateway_decision_records`, which is insert-only and stamped by the database. Two shares are
used, both "rose more than 0.5 % by the first close at or after 7 days":
- **similar:** over the 50 most similar past days;
- **ordinary** (the baseline): over every past session of the last five years that the 50 were picked from.

## Fixed now, in `past-patterns-forward-1.json`
- **Weeks:** the 26 Sundays from 2027-01-24 to 2027-07-18. A Sunday's sweep is the scheduled job's own ranking row: the first 90-day one marked
  `trigger = weekly_sweep`, which only that job writes, and stored between 05:00 and 09:00 UTC by the database's clock (`stored_at`). A ranking stored
  by hand in the same hours has no such mark and never takes its place. The week's names are exactly the decisions that row lists, each
  saved between 05:00 and the moment the row was stored. A missed Sunday stays missed: it is listed and not replaced.
- **Names:** every ticker of that sweep whose report has at least 40 similar and 250 ordinary days. The others are counted by reason.
- **Outcome:** GRID's stored completed closes, from the last session before the forecast to the first close at or after 7 days, as GRID held
  them at 2027-08-02 12:00 UTC. A later run reads the same prices.
- **A week counts** with at least 50 forecasts and outcomes for at least 90 % of them (and at least 50).
- **Too little data:** with fewer than 24 of the 26 weeks the decision is INSUFFICIENT. That is final too.

If this is not merged and running in `grid-intelligence` before 2027-01-24, the first Sundays are lost like any other. More than two lost means a new
registration with later dates, made before any outcome is read.

## Pass bar
Each forecast's error is its squared distance from what happened (1 rose, 0 did not). A week's result is the mean, over its names, of the
ordinary error minus the similar error. All names of a week share the same 50 days, so the week is the unit, not the name.

**It passes when the weekly results average above zero with a t of at least 1.714 on both counts:** the plain one, and Newey-West's with four weeks of
memory, because the market state changes slowly and neighbouring weeks can be alike. Weeks are compared by calendar distance: the weeks on either
side of a lost one are two apart, and a lost week is left out of the mean and of every product, never filled in. Each term is divided by the
number of weeks that count minus one, at every distance. (1.714 is the one-sided 5 % point at 23 degrees of
freedom, the fewest weeks that count.)

## One look
`python -m analysis.pattern_forward verdict --owner-word LINK`, from 2027-08-02 12:00 UTC, with the owner's go for this look. It first writes the cohort
(every week, run, decision id and hash, and the session each week's outcome starts from) with its digest to `claim.json` in the registered directory, exclusively and flushed to disk. Only then
does it read an outcome. While the claim exists nothing is scored again, also after an interrupted run. `status` shows counts and never a score.

## What the bar means
- A share from 50 days is noisier than one from five years. That noise alone costs about 0.005 of squared error, so similar days have to carry real
  information to win. That is intended: the check would be used as it stands.
- The test is about 7 days. The sweep's own calls run 90 days, and five years hold at most 20 separate 90-day windows. A pass
  says nothing about 90-day calls.
- Past days use the latest revision of each input GRID holds, not the first published one (`state_history_basis`).

## After the verdict
- **Pass:** similar days forecast 7-day rises better than ordinary ones. That is all it shows. It does not allow marking a call down: `held_signal` is another
  number (one direction, only days that moved, only windows that don't overlap) and needs a registered test of its own first.
- **No pass or insufficient:** the check stays a description, or is removed. The same rule is not tested again on these weeks. Another input is
  added only if it adds information, as a new trial.
