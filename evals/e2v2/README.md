# E2 v2: the options cost class (`e2-costs-v2`)

D0 research contract §6.3: "no options cost class exists in `evals/e2/cost_model.json`. D2 must add
`us_equity_option_0dte` to the cost model (versioned) before D3 can score through E2." This package is that
versioned cost model. Proposal: `docs/research/e2-options-cost-class-proposal-v0.md`.

## What it is, and what it is not

- **A sibling of `evals/e2`.** `evals/e2` stays e2-v1, byte for byte. The live `grid-e2-scoreboard` timer runs
  `python -m evals.e2 run` from the release tree with `e2-costs-v1`, and nothing in this package changes what it
  computes or writes. v2 imports the frozen v1 scorer for every bp class and checks the v1 manifest
  (`python -m evals.e2v2 verify`).
- **No ledger and no `run`.** v2 scores nothing on its own. Scoring a stream with it (D2-H2 through D3) needs a
  rule, an adapter and its own ledger, which is a later version. Pointing any job at v2 is an owner activation
  step.

## `cost_model.json`

Every `e2-costs-v1` class is copied unchanged (a test checks the parsed values are equal). One class is added:

| Field | Value | Unit |
|---|---|---|
| `fee_per_share_per_leg_side` | 0.0003 | USD per share, per leg opened or closed |
| `contract_multiplier` | 100 | shares per contract |
| `fee_per_contract_per_leg_side` | 0.03 | USD per contract, per leg-side (= 0.0003 × 100) |
| `contracts_per_leg` | 1 | full fill at the quoted price |
| `half_spread`, `slippage` | 0 | the spread is paid by the fill rule |

- **Fill rule.** A short leg opens at its bid and closes at its ask. A long leg opens at its ask and closes at its
  bid. Nothing fills at the mid.
- **Label.** Every result is `MODELED_BBO`: a modelled fill at the quoted bid and ask, not observed execution.
- **Exits.**
  - `quoted_close` closes every leg at a later quote line (D2-H2's judged 15:55 exit). Fees are charged on 2
    leg-sides per leg: 8 for a fly, so $0.0024 per share, or $0.24 per fly.
  - `intrinsic_proxy` values the structure at its intrinsic payoff at a settle mark. Fees are charged on the entry
    legs only: 4 for a fly, so $0.0012 per share, or $0.12 per fly. For a live-exit hypothesis this result is
    reported, never judged (`judged_exit: false`).
- **Net.** `net_cash_per_share = round(round(credit, 4) - exit_cash - fee_leg_sides × fee, 4)`, with
  `net_cash_per_contract = net_cash_per_share × 100` beside it. The credit can be 0 or less: that is a valid,
  losing row.
- **Risk.** For an iron fly, `risk_per_share = wing − credit` is recorded beside the net and never divided into
  it.
- **Exclusions.** A session that cannot be priced is `EXCLUDED_INPUT` with a reason:
  - `missing_leg:<names>`;
  - `nonpositive_quote`;
  - `missing_exit_leg:<names>`;
  - `no_exit_spot`;
  - `no_settle`.

  An excluded session counts as an exclusion, never as a zero-P&L trade.
- **Missing exit quotes.** The default is `exclude`, D0 §6.3's simultaneous-availability rule. The one registered
  exception is `fly-shadow/1` (fe8318a), which D0 lets D2-H2 keep:
  - a short leg with no quote is bought back at intrinsic + 0.05;
  - a wing with no quote is sold for 0.00.

  Every substituted leg is listed in `substituted_legs`.

  **D2-H2 must name it.** If D2-H2 ever goes through E2, its adapter must call the class with
  `missing_exit_quote="fly-shadow/1"`. D0 §6.4 says D2-H2 keeps fe8318a's own inclusion rule, so the default
  `exclude` would drop sessions that the H2 producer grades, and E2's counts would regrade H2. The version that
  adds that adapter must pin this with a test.

## Quote rules that are NOT in this class

This class prices whatever bid/ask it is given. It checks only these:

- the quote is readable (a finite number pair);
- a short bid and a long ask at entry are each > 0;
- every leg is present, under the missing-exit-quote rule above.

It does **not** apply the inclusion rules below, and it prices a crossed quote (`ask < bid`) rather than refusing
it:

| Rule | Where it lives |
|---|---|
| Quote in force at or before the mark | D0 §6.3 |
| Maximum quote age, 60 s per leg | D0 §6.3 and §6.4 (operational) |
| Maximum spread, $0.20 or 50 % of the leg's mid, whichever is larger | D0 §6.3 |
| `bid > 0` and `ask >= bid` on every leg at every judged mark | D0 §6.4 (operational) |
| All four legs meet the above at the same mark | D0 §6.3 (simultaneous availability) |
| D2-H2's own inclusion rule (entry line 15:00–15:02, exit line up to 3 min back, early-close skip) | fe8318a and its corrections (gex `agentic-20261105/fly-shadow/`), kept by D0 §6.4 |

These are inclusion rules, not cost rules.

- **Any future D0 cell.** Its adapter must apply them before calling this class, and record each failure as
  `EXCLUDED_INPUT` with its reason.
- **D2-H2.** fe8318a's own inclusion rule governs, not the §6.3 list (§6.4).

## Parity

The float order is the fly-shadow/1 grader's (gex `fly_shadow.py`, blob `8cfa03b1`). `tests/test_e2v2_options_cost_class.py`
checks it two ways:

- **fly-shadow/1.** It reproduces the grader's own `grade_day` output on 45 synthetic sessions
  (`tests/fixtures/e2_options/fly_shadow_parity_synthetic.json`, from `scripts/e2v2_fly_shadow_fixtures.py`). This
  covers the credit, X2 (15:55 quoted close) and X3 (proxy).
- **edge6.** It reproduces edge6's `price()` on its 20 synthetic rows (`edge6_parity_synthetic.json`).

No ledger, quote file or outcome is read.

## Commands

```bash
python -m evals.e2v2 verify
python -m evals.e2v2 manifest --write --version e2-vN   # maintainers: a new version
```
