# Conviction Stack — 13-layer adjuster chain (reference)

> Load when: touching `intelligence/signal_provenance.py`, `oracle/engine.py`, the
> calibration tables, or any per-prediction multiplier. Last updated 2026-04-14.

Every live prediction runs through
`intelligence.signal_provenance.build_provenance_report`, which stacks 13 independent
multipliers into `compute_aggregate_conviction`. All 13 are defensive — they wrap their
DB calls in try/except and return neutral `1.0` on any failure, so a missing upstream can
never break the live path.

| Layer | Module | Range | Scope |
|---|---|---|---|
| disagreement | oracle/engine | [0.60, 1.00] | per-prediction |
| fragility | oracle/engine (Shapley) | [0.50, 1.50] | per-prediction |
| red_team | intelligence/llm_red_team | [0.50, 1.00] | per-prediction |
| fudge_alerts | intelligence/cross_reference | [0.10, 1.00] | per-sector |
| cooccurrence_lift | intelligence/signal_cooccurrence | [0.75, 1.25] | per-signal-pair |
| confidence_bucket | intelligence/confidence_bucket_tracker | [0.60, 1.08] | per-horizon × 0.05-bucket |
| historical_scenario | intelligence/historical_scenario_library | [0.70, 1.10] | per-macro-snapshot |
| null_hypothesis | intelligence/null_hypothesis_forecaster | [0.50, 1.00] | per-horizon global |
| meta_learning_edge | intelligence/meta_learning_matrix | [0.40, 1.50] | per-signal × condition-cube |
| contra_indicator | intelligence/contra_indicator_ensemble | [0.85, 1.15] | global crowd |
| short_squeeze | intelligence/short_squeeze_composite | [0.90, 1.15] | per-ticker |
| prediction_market_arb | intelligence/prediction_market_arbitrage | [0.95, 1.10] | per-ticker × horizon |
| convergence | intelligence/signal_convergence_scanner | [0.92, 1.25] | per-ticker × direction × 7d |

Run `python3 -m scripts.audit_conviction_stack` for the full offline puzzle map
(taxonomy, entry points, [[Orthogonality Audit|orthogonality]] hypothesis per layer,
redundancy check). Run `python3 -m scripts.call_a_trade` to see a worked TSM example with
every adjuster shown in the `adjusters:` ticket line.

**Data state on grid-svr as of 2026-04-14:** 31,793 oracle_predictions · 1,312 scored ·
61k signal_sources · 2.2M [[Resolved Series Table|resolved_series]] (1947→2026) · 1,188
eligible features. Calibration tables populating: per_signal_brier=1 (aggregate only —
oracle doesn't yet write Shapley contributions), confidence_bucket=3,
signal_cooccurrence=410, regime_brier=0 (blocked on oracle enrichment), meta_learning=0
(same block).

**Status (checked 2026-11-06, superseding the old "known gap"):** since 2026-04-14
(`923c019f`) `OracleEngine._store_predictions` writes
`signals.{regime,fci_regime,vix_level,signal_contributions}` on every row. Production:
100% of rows written 10-21 → 11-02 carry a non-empty `signal_contributions`, as do
2,283,710 of 2,314,508 scored rows. Two real defects remained:

- **Lossy contributions (fixed 2026-11-06).** The dict was `{s.name: s.weight}`, so ten
  `sector_network` items collapsed to the last weight, and values were not normalized.
  New rows now sum duplicate names and normalize to 1.0
  (`oracle.prediction_context.aggregate_signal_weights`), stamped
  `signals.signal_contributions_basis = "signal_weight_share_v2"`. Stored rows are not
  rewritten. Readers (`bootstrap_per_signal_brier`, `regime_conditional_brier`)
  already renormalize, so old rows stay readable.
- **No live consumer (open).** `features.per_signal_brier.record_scored_prediction` is
  called only by `scripts/bootstrap_per_signal_brier.py`. `per_signal_brier_history`
  was last updated 2026-05-16 (183 rows). The calibrators stay frozen until the scorer
  (`score_expired_predictions`) or a scheduled replay feeds them.
- **Co-occurrence lift was frozen (guarded 2026-11-11).** `signal_cooccurrence_history`
  (490 rows) was written once by a bootstrap on 2026-05-17 and nothing refreshes it, yet
  `get_lift_multiplier` kept moving live `should_i_trade` conviction by up to ±25% from
  it. Pairs not updated within `COOCCURRENCE_MAX_STALE_DAYS` (30) now count as
  uncalibrated, so the layer is a neutral 1.0 until a refresh lands. A refresh must
  rebuild the table over a rolling window: `record_joint_prediction` increments counts
  with no per-prediction ledger, so re-running the bootstrap double-counts.

**Trust inputs and pruning (S16, 2026-11-06, both flags default off).** The convergence
layer's per-stream trust comes from `signal_sources.trust_score`, which
`trust_scorer.update_trust_scores` writes. With `GRID_TRUST_USE_CORRECTED_OUTCOMES=true`
it scores from `signal_source_outcomes` at `SESSION_EVALUATION_VERSION` (`sig-eval-5-split-basis` since #1550): CORRECT is a hit, WRONG a
miss, and NO_MOVE / INELIGIBLE count as neither. With `GRID_TRUST_PRUNE_NO_EDGE=true` and an
operator-approved `GRID_TRUST_PRUNE_LIST_PATH`, streams that the pre-registered `prune_rule_v1`
(`docs/research/prune-rule-v1-preregistration.md`) marks NO_EDGE / ANTI_EDGE get weight 0
here and in `detect_convergence`. `scripts/edge_report.py report --candidate-out` writes the
candidate list, and an operator copies it into place.

**Hand-set signal weights (removed 2026-12-29).** Until then
`intelligence/signal_weight_overrides.py` held a table of seven multipliers (equity 1.20,
sentiment 1.15, rates 1.10, commodity 1.10, vol 0.30, fx 0.40, news_intel 0.60), on by
default, applied in two places: to each signal's weight before a model's vote in
`oracle/engine.py`, and to each evidence row in the base term of
`aggregate_conviction_with_coverage`. The numbers came from a 2026-05-13 count of which
signals were on the right side of losing trades only. A loss alone does not mark a signal
wrong (GRID #1898), and trust is now scored from evaluated outcomes (#1912), so the owner
chose to drop the table (vault item D-cf54). The module, both call sites and the
`GRID_SIGNAL_OVERRIDES_ENABLED` switch are gone; nothing replaces them. A signal votes
with the weight it was gathered with, and the conviction base is
`Σ shapley_weight × conviction_weight` as documented above. A per-signal weight belongs in
that signal's scorecard (`conviction_weight`, from scored outcomes), not in a table in
code. `tests/test_no_hand_set_signal_weights.py` pins this.

What the table had been changing, measured read-only on 2026-12-29 by replaying stored
rows with every multiplier at 1.0 (counts only; the 30 most recent days with Oracle rows,
2026-11-06 to 2026-12-29):

- **Model calls.** 3,380 directional rows; 2,321 replay exactly from their stored inputs
  (every one of the 2,229 written since 2026-12-03, plus 92 older). 1,106 of the 2,321
  (47.7%) had a voting signal that carried a multiplier. Direction changes: 0. Calls that
  would have had no direction: 0. Calls the opposing-mass veto would have dropped: 2
  (0.09%). Signal strength changes in 114 (4.9%; 82 lower, 32 higher without the table;
  median change 1%, 90th percentile 20%). The strength-reading guard checks flip in 0.
  None of the 3,717 no-direction rows would gain a direction.
- **Gateway decisions.** All 287 stored decision records replay. Aggregate conviction
  moves in every one (267 higher without the table, 20 lower; median +0.06, range −0.12
  to +0.14). None crosses the 0.70 or 0.30 line: 0 provenance verdicts and 0 unified
  verdicts change. This is thin evidence: all 287 were written on one day (2026-12-27,
  two hourly batches) and hold only 4 distinct sets of scorecards.
- **Stored contribution shares.** Each row freezes `signals.signal_contributions`, the
  share of total signal weight per signal name, and the table was inside those weights.
  The stored shares reproduce exactly from the stored items in all 5,267 rows that carry
  both. 1,766 of them had a weighted signal; the largest share moves by 0.01 or more in
  870 and by 0.05 or more in 636 (median 0.006, 90th percentile 0.10, largest 0.24). The
  per-signal Brier bootstrap reads these shares and produces `conviction_weight`, so a
  scorecard rebuilt from rows written before the removal still carries the table's shape
  until those rows age out. Stored rows are not rewritten.
- **Partial.** Confidence is not replayable end to end: the journal multiplier, the
  convergence boost and the calibration curve of the day are not stored. On the stored
  factors alone, the confidence input before calibration is identical in 1,026 of 1,104
  rows, moves by 0.01 or more in 12, and lands in another calibration bucket in 4.
- **Not measurable.** 1,059 older directional rows do not replay (rows up to 2026-11-10
  kept only their top ten signals; rows of 11-11 to 11-19 reproduce their direction but
  not their stored strength, most likely because they predate the count-robust strength
  formula of 2026-11-21). Calls the engine
  vetoed while the table was on were never stored, so whether any would have been
  published without it cannot be counted. The ensemble's combined call and the
  confidence the gateway read were not replayed.

## Confidence tables: who teaches each, and who may read it

Three things are learned from graded forecasts. They do not share readers.

| Table | Rows | Learns from | Read by |
|---|---|---|---|
| `confidence_reliability_curves` | a model's name | public forecasts, grouped by the stored confidence (`intelligence/confidence_calibration.py`) | `calibrate_confidence`: this sets the stored `confidence` |
| `confidence_reliability_curves` | `raw1:` + a model's name | public forecasts, grouped by the raw confidence; proven cells only (`intelligence/raw_confidence.py`) | `measured_rate`: recorded in `flow_context`, changes no call |
| `confidence_admin_cells`, `confidence_admin_builds` | every cell with its coverage | every forecast, private-use included, grouped by the raw confidence (`intelligence/admin_confidence.py`) | `GET /api/v1/oracle/admin-confidence`, role `admin` only |

**The admin cells (owner decision 2026-12-29).** While the Oracle runs on private-use
data every forecast is tagged private-use, so the two public rows above learn nothing
new. The admin cells are judged by the same rule as the `raw1:` cells
(`raw_confidence.fairly_graded_calls` and `judge_cells`: made before its own close,
graded after it, compared with the other tickers called on the same side, day and
expiry), with the private-use forecasts included. They are a measurement for the owner:

- No forecast path, guard, ticket, ensemble or scorecard reads them, and the build
  writes neither `confidence_reliability_curves` nor a forecast. Giving a measured rate
  any weight in a call needs its own reviewed change.
- They are private, because a rate over private-use forecasts gives outcomes back. The
  tables are named in one module and served by one admin-only route. A contributor gets
  403 and the tables are not read. `tests/test_admin_confidence.py` fails when another
  module names the tables, imports the module, or asks `fairly_graded_calls` for the
  private-use cohort.
- A cell below the minimum coverage (30 calls, 20 days, 6 expiry months) is stored
  without hits, excess or p. A table constraint refuses a number without that coverage
  or outside its range, and the reader checks the same again. The route shows such a
  cell as `available: false` with the reason and its coverage counts. The constraint
  holds a copy of the minimums; a test fails when they differ from the judge's, and
  changing them needs a new migration.
- A forecast made before the raw confidence was stored with it (#1939) carries no raw
  value. It sets the bar the others are compared with and never forms a cell.
- The nightly job (`python -m intelligence.confidence_calibration`) runs the three
  builds in order: operational, `raw1:`, admin. The admin build replaces its cells in
  one transaction; a failure keeps the previous ones and the job exits non-zero. One
  admin build runs at a time (an advisory lock held to its commit), and the route reads
  the build, the count and the cells in one snapshot, so a response never mixes two
  builds.
