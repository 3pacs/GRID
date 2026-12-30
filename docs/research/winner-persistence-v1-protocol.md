# Do past winners keep winning? `winner_persistence_v1`

Status: written 2026-12-29 and committed **before** any number below was computed. It is an
exploratory, read-only description. It promotes nothing, changes no score or weight, and a unit
it favours is only an idea for a forward registration. Code: `scripts/winner_persistence.py`.

**Question.** Anik wants identifiable winners. A winner is identifiable only if the units that
looked best on past data keep earning on data they were not picked from. `prune_rule_v1`
(2026-11-06) named 103 feeds `EDGE`, but its own notes say many are one rising stock counted
once per option strike.

## Part A: signal units

- **Rows:** `signal_source_outcomes` joined to `signal_sources`, recorded before 16:00 New York on the
  entry day, direction BUY or SELL, outcome not INELIGIBLE, finite return. Where a signal has two
  gradings, the newer version (`sig-eval-5-split-basis`, then `sig-eval-4-sessions`) is used.
- **Return:** direction x (stock return - mean return of all distinct tickers graded on the same entry
  day, exit day). This removes the market's drift, so a long call in a rising market earns nothing.
  Entry/exit groups with fewer than 5 tickers are dropped.
- **Unit:** `options_flow` is one unit per underlying stock (all strikes together). Every other source
  is one unit per feed. One observation per unit, stock and entry day; then one value per unit and day.
- **Pick window:** exit on or before 2026-11-05. **Check window:** entry on or after 2026-11-06.
- **Picked units:** at least 20 days in the pick window and one-sided p below 0.05 after
  Benjamini-Hochberg over all eligible units. The p uses a Newey-West t with lag = the unit's typical
  number of entry days inside one holding period.
- **Also reported:** the best tenth of units by t, whether or not any pass.
- **Check:** mean daily return of the picked group (units equally weighted each day), Newey-West t, and
  the rank correlation between pick-window t and check-window mean over units with 8 or more check
  days. Costs: 10 basis points a round trip, reported beside the gross figure.
- **Persistence passes** only if the picked group's net mean has t above 1.645. Otherwise it fails.
  A failure with fewer than 20 check days is "too few days".

## Part B: Oracle confidence

- **Rows:** official verdicts plus the #976 rescores, `dedup_keep`, public cohort, created before the
  expiry close. Rescored rows are marked and shown apart.
- **Skill** = direction right minus the share of all graded tickers that moved that way over the same
  created day and expiry. One value per created day, ticker, expiry, side and band.
- Bands: below 0.50, 0.50 to 0.55, 0.55 to 0.85, above 0.85. Errors are clustered by created day.
- **Confidence identifies winners** only if the per-day rank correlation of confidence with being
  right averages above zero with t above 1.645, over days with 10 or more calls.

## Part C: the calibration table

Rows, age and cell sizes of `confidence_reliability_curves`, the table that turns a raw confidence
into the published one.

## Corrections after the first run (2026-12-29)

The first run's numbers had been read when a source-only review of PR 1937 found two rules the code
applied by row order. The windows, bars, costs and verdicts above are unchanged. The corrected code is
run again, and the results document shows both runs.

- **One return per stock, entry day and exit day.** The newest evaluation version of that pair speaks for
  every call on it. If that version holds returns more than 0.01 points apart, the pair is left out of the
  peer mean and of every unit, and counted.
- **The Oracle base rate reads the recorded price move, not the verdict.** A flat stock gives a long and a
  short a miss each, so a miss does not say which way the price went. Tickers with no recorded move, no
  change, or calls that disagree on the sign are left out and counted; calls on them get no skill figure.
  Skill against the other tickers only (10 or more) is reported beside it, as an addition.
- **No observation is null, not zero.** A group with no check day has no mean and no t.
