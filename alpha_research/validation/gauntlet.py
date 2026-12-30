"""
False Discovery Gauntlet — 5 statistical tests to prevent self-deception.

From QuantaAlpha v2 research:
  - ROBUST: CV >= 75%, permutation p < 0.05, subsample > 50%, val net Sharpe > 0.3,
    AND max_sharpe_passed is True, AND a full-book net series on an
    explicit session calendar (``calendar_basis`` explicit_calendar,
    ``net_coverage`` complete, no uncharged turnover cost)
  - MARGINAL: CV >= 50%, permutation p < 0.10 (or ROBUST downgraded when the luck test fails
    or cannot be computed, or the net book is partial, uncharged or label-index)
  - UNSTABLE: everything else

The net Sharpe is carried-cost accounting (``net_basis``), not daily
executable P&L; see :func:`alpha_research.validation.metrics.long_short_book`.

Key finding: 0/7 runs achieved ROBUST in 2024 OOS. CV consistency is the real blocker.

S6 / S7 calibrations (``docs/research/null-calibration-farm-v1.md``):

* Deflated Sharpe ratio follows Bailey & López de Prado (2014): per-period
  Sharpe, skewness/kurtosis-adjusted PSR, and a threshold ``SR0`` built from
  the *cross-trial* variance of the trials' Sharpe ratios and the caller's
  trial count. It is reported and no longer decides (see the next point). When
  it is unavailable (multi-trial with no ``trial_sharpes``), the verdict caps
  at MARGINAL and records why in ``details``.
* ROBUST requires ``max_sharpe_passed``, the luck test
  :func:`max_sharpe_test`, since 2026-12-30: the observed Sharpe must beat the
  best of ``n_models_tested`` worthless trials with 95% confidence. The DSR's
  bar grows with real differences between the trials, so losing trials could
  sink a good one. Serially dependent returns count as fewer observations
  (recommendation 4). With one trial and independent returns the two are the
  same number.
* Recommendation 1 (null-calibration-farm-v1): the permutation null runs on
  gross returns (``cost_bps=0``) so null draws do not pay artificially inflated
  turnover cost relative to a persistent real signal. Transaction costs remain
  in the net-Sharpe threshold, CV consistency, and DSR.
* Recommendation 2 (null-calibration-farm-v1): the data-driven permutation block
  length takes ``max(returns acf1 block, ceil(signal rank half-life))`` from the
  mean lag-1 cross-sectional rank autocorrelation of ``signal``, keeping the
  overlap floor (``overlap_depth + 1``) and ``MIN_BLOCKS`` cap.
* p-values are ``(1 + #null >= observed) / (perms + 1)`` (never 0), the
  default permutation count is derived from the smallest threshold the
  verdict uses (:func:`analysis.ledger_steered_exploration.perms_for_threshold`),
  and every result reports ``min_attainable_p``.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from typing import Any, NamedTuple

import numpy as np
import pandas as pd
from scipy import stats

from alpha_research.validation.metrics import (
    eligible_panels,
    long_short_book,
    long_short_returns,
    outcome_coverage,
    rank_ic,
    sharpe_ratio,
)
from analysis.ledger_steered_exploration import (
    PERMS_CAP,
    PERMS_MARGIN,
    min_attainable_p,
    perms_for_threshold,
)
from analysis.offline_research_proof import (
    MIN_BLOCKS,
    autocorrelation_block,
    block_permutations,
    lag1_autocorrelation,
)

EULER_GAMMA = 0.5772156649015329
# The smallest p threshold the verdict uses (ROBUST needs permutation p < 0.05).
PERMUTATION_ALPHA = 0.05
PERMUTATION_FLOOR = 999
DSR_CONFIDENCE = 0.95
# Names the rule behind ``max_sharpe_passed`` in every record that carries it.
LUCK_TEST_VERSION = "max-sharpe/1"


@dataclass(frozen=True)
class GauntletResult:
    verdict: str  # ROBUST, MARGINAL, UNSTABLE
    permutation_p: float
    permutation_passed: bool
    deflated_sharpe_passed: bool  # the DSR's own rule (dsr > 0.95): reported, decides nothing
    observed_sharpe: float  # net Sharpe: carried-cost accounting, not daily executable P&L
    deflated_threshold: float
    subsample_stability: float
    subsample_passed: bool
    decay_monotonic: bool
    cv_consistency: float
    cv_passed: bool
    details: dict[str, Any]
    # Bailey & López de Prado DSR = P[true SR > SR0]; None when it cannot be
    # computed (several trials but no cross-trial Sharpe variance supplied).
    deflated_sharpe: float | None = None
    min_attainable_p: float = math.nan
    n_permutations: int = 0
    permutation_block: int = 1
    # The luck test, which ROBUST requires, and the rule that produced it.
    max_sharpe_passed: bool = False
    luck_test_version: str | None = None
    # The luck test's 95% does not hold for returns this serially dependent: a pass is provisional.
    calibration_limited: bool = False


class PermutationResult(NamedTuple):
    p_value: float
    observed_sharpe: float  # annualized, as reported by sharpe_ratio()
    min_attainable_p: float  # 1 / (n_permutations + 1)
    n_permutations: int
    block: int  # permutation block length, in signal dates
    block_basis: dict[str, Any]


@dataclass(frozen=True)
class DeflatedSharpe:
    """Bailey & López de Prado (2014) deflated Sharpe ratio. All Sharpe values per period."""

    dsr: float  # Phi((SR - SR0) sqrt(T - 1) / sqrt(1 - g3 SR + (g4 - 1) / 4 SR^2))
    passed: bool  # dsr > confidence
    sharpe: float  # observed per-period Sharpe ratio
    sr0: float  # sqrt(V[SR_n]) * E[max of n_trials standard normals]
    expected_max_z: float
    n_trials: int
    n_observations: int
    trial_sharpe_variance: float
    skewness: float
    kurtosis: float  # non-excess (normal = 3)
    confidence: float


def _signal_rank_persistence(signal: pd.DataFrame) -> tuple[float | None, float | None]:
    """Mean lag-1 cross-sectional rank autocorrelation across assets and its half-life.

    Per Recommendation 2 of ``docs/research/null-calibration-farm-v1.md``, sizing
    the block from the signal's own persistence prevents persistent null signals
    against white returns from collapsing to block length 1.
    """
    if signal.empty or len(signal) < 3 or signal.shape[1] == 0:
        return None, None
    ranks = signal.rank(axis=1, pct=True)
    acfs: list[float] = []
    for col in ranks.columns:
        vals = ranks[col].dropna().to_numpy(dtype=float)
        phi = lag1_autocorrelation(vals)
        if phi is not None and math.isfinite(phi):
            acfs.append(float(phi))
    if not acfs:
        return None, None
    mean_phi = float(np.mean(acfs))
    if mean_phi <= 0.0:
        return mean_phi, None
    clamped = min(mean_phi, 0.99)
    half_life = -math.log(2.0) / math.log(clamped)
    return mean_phi, half_life


def permutation_block_length(
    ls_returns: pd.Series | np.ndarray,
    block: int = 0,
    overlap_depth: int = 0,
    signal: pd.DataFrame | None = None,
) -> tuple[int, dict[str, Any]]:
    """Permutation block (in dates) for the gauntlet's null.

    A declared ``block`` is used as is, but never below ``overlap_depth + 1``
    (refused). ``block=0`` takes ``max(returns acf1 block, ceil(signal rank
    half-life))`` (Recommendation 2 of ``docs/research/null-calibration-farm-v1.md``),
    keeping the overlap floor ``overlap_depth + 1`` and the ``MIN_BLOCKS`` cap.
    """
    if overlap_depth < 0 or block < 0:
        raise ValueError("block and overlap_depth must be >= 0")
    floor = overlap_depth + 1
    if block:
        if block < floor:
            raise ValueError(
                f"permutation block {block} is shorter than overlap depth + 1 = {floor}"
            )
        return int(block), {"rule": "declared", "overlap_floor": floor}
    ret_size, basis = autocorrelation_block(np.asarray(ls_returns, dtype=float), overlap_depth)
    size = int(ret_size)
    basis = dict(basis)
    basis["returns_block"] = int(ret_size)

    if signal is not None and len(signal) >= 3:
        n_dates = len(signal)
        sig_phi, sig_hl = _signal_rank_persistence(signal)
        sig_band = 2.0 / math.sqrt(n_dates)
        sig_cap = max(1, n_dates // MIN_BLOCKS)
        sig_block = floor
        if sig_phi is not None and sig_phi > sig_band and sig_hl is not None:
            # Cover two rank half-lives (decay to <= 25% correlation across block
            # boundaries, compensating for finite-sample rank-acf downward bias so
            # AR(1) phi=0.95 lands in the doc's calibrated ~14-20 block range).
            sig_wanted = math.ceil(2.0 * sig_hl)
            sig_block = max(floor, min(sig_wanted, sig_cap))
        else:
            sig_wanted = floor
        basis["signal_rank_acf1"] = sig_phi
        basis["signal_rank_half_life"] = sig_hl
        basis["signal_block"] = int(sig_block)
        if sig_block > size:
            size = int(sig_block)
            basis["rule"] = (
                f"max(returns_block={ret_size}, ceil(2*signal_rank_half_life)={sig_wanted} "
                f"capped at n//{MIN_BLOCKS}={sig_cap}, floor {floor})"
            )
            if sig_block < sig_wanted:
                basis["caveat"] = (
                    f"signal persistence block capped at {sig_block} < {sig_wanted} "
                    f"(n={n_dates}, >= {MIN_BLOCKS} blocks)"
                )
    return int(size), basis


def permutation_test(
    signal: pd.DataFrame,
    forward_returns: pd.DataFrame,
    n_shuffles: int | None = None,
    top_n: int = 5,
    cost_bps: float = 10.0,
    seed: int = 42,
    *,
    block: int = 0,
    overlap_depth: int = 0,
    alpha: float = PERMUTATION_ALPHA,
    perms_cap: int = PERMS_CAP,
) -> PermutationResult:
    """
    Block-permute the signal's dates, recompute gross Sharpe. If the real
    signal's gross Sharpe is not in the extreme upper tail of that null, the
    signal is noise.

    Per Recommendation 1 of ``docs/research/null-calibration-farm-v1.md``,
    both the observed statistic and every null draw inside the permutation test
    run on gross returns (``cost_bps=0.0``) so the null does not suffer
    artificially inflated turnover drag when a persistent signal is shuffled.
    Transaction costs remain enforced in ``run_gauntlet``'s net Sharpe, CV
    consistency, and DSR. ``cost_bps`` is retained in the signature for API
    compatibility.

    Contiguous blocks of dates keep their internal order (the signal's serial
    correlation is kept); see :func:`permutation_block_length` for the block
    sizing (Recommendation 2: signal rank persistence + returns autocorrelation).
    ``n_shuffles=None`` derives the count so the minimum attainable p is at
    least ``PERMS_MARGIN`` x below ``alpha`` (floor 999); it raises
    ``PermutationBudgetError`` if ``perms_cap`` cannot reach that.

    Returns a :class:`PermutationResult` (one-sided upper-tail p).
    """
    del cost_bps  # Permutation null runs on gross returns (null-calibration-farm-v1 rec 1)
    if n_shuffles is None:
        n_shuffles = perms_for_threshold(alpha, floor=PERMUTATION_FLOOR, cap=perms_cap)
    if n_shuffles < 1:
        raise ValueError("n_shuffles must be >= 1")
    real_ls = long_short_returns(signal, forward_returns, top_n, 0.0)
    observed = sharpe_ratio(real_ls)
    size, basis = permutation_block_length(
        real_ls.dropna(), block, overlap_depth, signal=signal
    )

    dates = signal.index
    null_sharpes = np.empty(n_shuffles)
    for i, order in enumerate(block_permutations(len(dates), size, int(n_shuffles), int(seed))):
        shuffled_signal = signal.iloc[order]
        shuffled_signal.index = dates
        shuffled_ls = long_short_returns(
            shuffled_signal, forward_returns, top_n, 0.0
        )
        null_sharpes[i] = sharpe_ratio(shuffled_ls)

    extreme = int(np.sum(null_sharpes >= observed - 1e-12))
    return PermutationResult(
        p_value=(1 + extreme) / (n_shuffles + 1),
        observed_sharpe=observed,
        min_attainable_p=min_attainable_p(n_shuffles),
        n_permutations=int(n_shuffles),
        block=size,
        block_basis=basis,
    )


def expected_max_sharpe(n_trials: int, trial_sharpe_variance: float) -> tuple[float, float]:
    """Expected maximum Sharpe of ``n_trials`` null trials (Bailey & López de Prado 2014).

    SR0 = sqrt(V[SR_n]) * ((1 - g) Phi^-1(1 - 1/N) + g Phi^-1(1 - 1/(N e))),
    g the Euler-Mascheroni constant, V[SR_n] the variance of the trials'
    Sharpe ratios across trials. Returns ``(SR0, E[max z])``; one trial
    deflates nothing (SR0 = 0).
    """
    if int(n_trials) != n_trials or n_trials < 1:
        raise ValueError("n_trials must be a positive integer")
    if not math.isfinite(trial_sharpe_variance) or trial_sharpe_variance < 0:
        raise ValueError("trial_sharpe_variance must be finite and >= 0")
    if n_trials == 1:
        return 0.0, 0.0
    z = (1 - EULER_GAMMA) * stats.norm.ppf(1 - 1 / n_trials) + EULER_GAMMA * stats.norm.ppf(
        1 - 1 / (n_trials * math.e)
    )
    return float(math.sqrt(trial_sharpe_variance) * z), float(z)


def probabilistic_sharpe_ratio(
    sharpe: float,
    benchmark_sharpe: float,
    n_observations: float,
    skewness: float = 0.0,
    kurtosis: float = 3.0,
) -> float:
    """PSR: P[true SR > benchmark] for a per-period Sharpe over ``n_observations``.

    Phi((SR - SR*) sqrt(T - 1) / sqrt(1 - g3 SR + (g4 - 1) / 4 SR^2)), with
    g3 the skewness and g4 the (non-excess) kurtosis of the returns.
    """
    values = (sharpe, benchmark_sharpe, skewness, kurtosis)
    if not all(math.isfinite(v) for v in values):
        raise ValueError("Sharpe, skewness and kurtosis must be finite")
    if n_observations < 2:
        raise ValueError("PSR needs at least 2 observations")
    spread = 1 - skewness * sharpe + (kurtosis - 1) / 4 * sharpe**2
    if spread <= 0:
        raise ValueError("non-positive Sharpe-ratio variance (check skewness/kurtosis)")
    z = (sharpe - benchmark_sharpe) * math.sqrt(n_observations - 1) / math.sqrt(spread)
    return float(stats.norm.cdf(z))


def trial_sharpe_variance(trial_sharpes: Sequence[float]) -> float:
    """Sample variance (ddof=1) of the trials' per-period Sharpe ratios."""
    arr = np.asarray(trial_sharpes, dtype=float)
    if arr.ndim != 1 or len(arr) < 2 or not np.all(np.isfinite(arr)):
        raise ValueError("need >= 2 finite per-period trial Sharpe ratios")
    return float(np.var(arr, ddof=1))


def deflated_sharpe_ratio(
    sharpe: float,
    n_trials: int,
    n_observations: int,
    trial_sharpe_variance: float,
    skewness: float = 0.0,
    kurtosis: float = 3.0,
    confidence: float = DSR_CONFIDENCE,
) -> DeflatedSharpe:
    """
    Bailey & López de Prado (2014), "The Deflated Sharpe Ratio".

    DSR = PSR(SR0): the probability that the true Sharpe exceeds the expected
    maximum Sharpe of ``n_trials`` null trials. Every Sharpe input is **per
    period** (divide an annualized Sharpe by sqrt(periods per year) and an
    annualized variance by periods per year). ``trial_sharpe_variance`` is the
    variance of the Sharpe ratios *across* the trials (not the observed
    Sharpe's own standard error); ``n_trials`` comes from the caller's ledger.
    ``passed`` is ``dsr > confidence``.
    """
    if not 0 < confidence < 1:
        raise ValueError("confidence must be in (0, 1)")
    sr0, z = expected_max_sharpe(n_trials, trial_sharpe_variance)
    dsr = probabilistic_sharpe_ratio(sharpe, sr0, n_observations, skewness, kurtosis)
    return DeflatedSharpe(
        dsr=dsr,
        passed=bool(dsr > confidence),
        sharpe=float(sharpe),
        sr0=sr0,
        expected_max_z=z,
        n_trials=int(n_trials),
        n_observations=int(n_observations),
        trial_sharpe_variance=float(trial_sharpe_variance),
        skewness=float(skewness),
        kurtosis=float(kurtosis),
        confidence=float(confidence),
    )


@dataclass(frozen=True)
class MaxSharpeTest:
    """How likely the best of the null trials is to stay below the observed Sharpe."""

    confidence: float  # at least P[max Sharpe of n_trials null trials < observed], floored at 0
    passed: bool  # confidence > required
    required: float
    n_trials: int  # every declared trial
    n_measured: int  # trials whose joint returns were resampled (0: none)
    method: str  # "union_bound" or "block_bootstrap_max"
    block: int | None = None
    n_bootstrap: int | None = None


def dependence_is_capped(basis: dict[str, Any], overlap_depth: int = 0) -> bool:
    """True where serial dependence is too strong for the block to cover (:func:`autocorrelation_block`).

    The ``MIN_BLOCKS`` cap bound the block, and the declared overlap alone (a
    lag-1 autocorrelation of ``d / (d + 1)``) does not explain the dependence.
    Measured there, a 95% luck test passed 10% of noise (95% CI 7.7-12.9%), so
    a pass is provisional.
    """
    if not str(basis.get("caveat", "")).startswith("block capped"):
        return False
    explained = overlap_depth / (overlap_depth + 1) + basis["band_2se"]
    return abs(basis["acf1"]) > explained if overlap_depth else True


def effective_observations(returns: Sequence[float], overlap_depth: int = 0) -> float:
    """``T`` less what positive serial dependence costs a mean's standard error.

    ``T / (1 + 2 sum_k (1 - k / L) acf_k)``, Bartlett weights over the block
    ``L`` of :func:`autocorrelation_block`, and never above ``T``
    (null-calibration-farm-v1, recommendation 4: AR(1) returns with phi = 0.2
    doubled the size of a test that took them as independent).
    """
    arr = np.asarray(returns, dtype=float)
    n = len(arr)
    block, _ = autocorrelation_block(arr, int(overlap_depth))
    centred = arr - arr.mean()
    power = float(centred @ centred)
    if power <= 0 or block <= 1:
        return float(n)
    inflation = 1 + 2 * sum(
        (1 - k / block) * float(centred[k:] @ centred[:-k]) / power for k in range(1, block)
    )
    return n / max(1.0, inflation)


def max_sharpe_test(
    sharpe: float,
    n_trials: int,
    n_observations: float,
    skewness: float = 0.0,
    kurtosis: float = 3.0,
    confidence: float = DSR_CONFIDENCE,
) -> MaxSharpeTest:
    """Does the best of ``n_trials`` beat what luck gives the best of ``n_trials``?

    ``1 - n_trials * (1 - PSR(0))``, floored at 0: a lower bound on the chance
    that ``n_trials`` worthless trials all land below the observed per-period
    Sharpe. It is the union bound, so it holds however the trials depend on each
    other, negatively correlated ones included (``PSR(0) ** n_trials`` would
    need independence, or positive dependence). What it cannot see from summary
    figures is a trial whose own returns are more serially dependent than the
    judged one's. The null comes from the sampling error of one trial, never
    from how far apart the trials' Sharpes are. That spread also holds real differences in skill, so in the
    deflated Sharpe ratio a batch with losing trials raises the bar for a good
    one. ``n_observations`` should be :func:`effective_observations` when the
    returns are serially dependent. Correlated trials make the bound loose; with
    the trials' returns in hand use :func:`alpha_research.validation.overfitting.matrix_max_sharpe`.
    """
    if int(n_trials) != n_trials or n_trials < 1:
        raise ValueError("n_trials must be a positive integer")
    if not 0 < confidence < 1:
        raise ValueError("confidence must be in (0, 1)")
    single = probabilistic_sharpe_ratio(sharpe, 0.0, n_observations, skewness, kurtosis)
    value = max(0.0, 1 - int(n_trials) * (1 - single))
    return MaxSharpeTest(
        confidence=value,
        passed=bool(value > confidence),
        required=float(confidence),
        n_trials=int(n_trials),
        n_measured=0,
        method="union_bound",
    )


def subsample_stability(
    signal: pd.DataFrame,
    forward_returns: pd.DataFrame,
    n_splits: int = 20,
    top_n: int = 5,
    cost_bps: float = 10.0,
    seed: int = 42,
) -> float:
    """
    Split tickers into random halves N times. Compute RankIC on each half.
    Signal should be broad-based — stability > 50% means not concentrated.

    Returns fraction of splits where both halves have positive mean IC.
    """
    tickers = signal.columns.tolist()
    if len(tickers) < 4:
        return 0.0

    stable_count = 0
    rng = np.random.default_rng(seed)

    for _ in range(n_splits):
        rng.shuffle(tickers)
        mid = len(tickers) // 2
        half_a = tickers[:mid]
        half_b = tickers[mid:]

        ic_a = rank_ic(signal[half_a], forward_returns.reindex(columns=half_a))
        ic_b = rank_ic(signal[half_b], forward_returns.reindex(columns=half_b))

        if len(ic_a) > 5 and len(ic_b) > 5:
            if ic_a.mean() > 0 and ic_b.mean() > 0:
                stable_count += 1

    return stable_count / n_splits


def decay_analysis(
    signal: pd.DataFrame,
    forward_returns: pd.DataFrame,
    horizons: tuple[int, ...] = (1, 2, 5, 10, 20),
) -> tuple[bool, dict[int, float]]:
    """
    Compute RankIC at multiple forward horizons. Real signals decay smoothly;
    noise shows erratic patterns.

    Returns (is_monotonically_decaying, {horizon: mean_ic}).
    """
    results = {}
    for h in horizons:
        ic = rank_ic(signal, forward_returns, horizon=h)
        results[h] = float(ic.mean()) if len(ic) > 0 else 0.0

    # Check monotonic decay (allowing small violations)
    values = list(results.values())
    if len(values) < 2:
        return True, results

    violations = sum(
        1 for i in range(1, len(values)) if values[i] > values[i - 1] + 0.002
    )
    is_monotonic = violations <= 1  # Allow 1 violation
    return is_monotonic, results


def cv_consistency(
    signal: pd.DataFrame,
    forward_returns: pd.DataFrame,
    n_folds: int = 3,
    top_n: int = 5,
    cost_bps: float = 10.0,
) -> float:
    """
    Expanding-window cross-validation. Fraction of folds with positive
    validation net Sharpe.

    This is the hardest bar — QuantaAlpha never achieved > 67% across
    COVID/post-COVID/Ukraine regimes.
    """
    n_dates = len(signal)
    if n_dates < n_folds * 60:
        return 0.0

    fold_size = n_dates // (n_folds + 1)
    positive_folds = 0

    for fold in range(n_folds):
        val_start = (fold + 1) * fold_size
        val_end = min(val_start + fold_size, n_dates)

        val_signal = signal.iloc[val_start:val_end]
        val_returns = forward_returns.iloc[val_start:val_end]

        ls_ret = long_short_returns(val_signal, val_returns, top_n, cost_bps)
        if len(ls_ret) > 10 and sharpe_ratio(ls_ret) > 0:
            positive_folds += 1

    return positive_folds / n_folds


def run_gauntlet(
    signal: pd.DataFrame,
    forward_returns: pd.DataFrame,
    n_models_tested: int = 1,
    top_n: int = 5,
    cost_bps: float = 10.0,
    n_permutations: int | None = None,
    n_subsample_splits: int = 20,
    seed: int = 42,
    *,
    trial_sharpes: Sequence[float] | None = None,
    periods_per_year: int = 252,
    block: int = 0,
    overlap_depth: int = 0,
    permutation_alpha: float = PERMUTATION_ALPHA,
    outcome_horizon: int = 0,
    as_of: Any = None,
    calendar: Any = None,
) -> GauntletResult:
    """
    Run the full 5-test False Discovery Gauntlet.

    ``n_models_tested`` is the number of trials behind this signal and
    ``trial_sharpes`` their per-period Sharpe ratios (all of them, this one
    included); they are the evidence for the declared count, and the reported
    deflated Sharpe needs their cross-trial variance. With
    several trials and no ``trial_sharpes`` the DSR is reported unavailable
    and ``deflated_sharpe_passed`` is False. ``n_permutations=None`` derives
    the count from ``permutation_alpha`` (see :func:`permutation_test`).

    ``outcome_horizon``, ``as_of`` and ``calendar`` (the complete session
    calendar, independent of labels) declare the eligibility window
    (:func:`~alpha_research.validation.metrics.long_short_book`); every test
    reads only the eligible dates, with ``forward_returns`` aligned to the
    decision dates so an absent outcome row is a NaN row. The net book's
    coverage is computed before the verdict: a partial, uncharged or
    label-index book (``net_pass_blocked_reason`` set) is never ROBUST
    (downgraded to MARGINAL with the reason in ``verdict_downgrade_reason``)
    and never passes the net Sharpe threshold.
    The net Sharpe is carried-cost accounting, not daily executable P&L.

    Returns GauntletResult with verdict: ROBUST, MARGINAL, or UNSTABLE.
    """
    if int(n_models_tested) != n_models_tested or n_models_tested < 1:
        raise ValueError("n_models_tested must be a positive integer")
    if trial_sharpes is not None and len(trial_sharpes) != n_models_tested:
        raise ValueError("trial_sharpes must hold one per-period Sharpe per tested model")

    # 0. The net book over the eligibility window (chronological, declared,
    # never read from outcomes) and its coverage, which the verdict consults.
    book = long_short_book(
        signal, forward_returns, top_n, cost_bps,
        outcome_horizon=outcome_horizon, as_of=as_of, calendar=calendar,
    )
    coverage = outcome_coverage(book)
    if book.attrs["mature_through"] is None:
        raise ValueError("no decision date is mature by as_of: nothing to evaluate")
    signal, forward_returns = eligible_panels(
        signal, forward_returns, book.attrs["mature_through"]
    )
    # One outcome row per decision date: an absent row becomes a NaN row, so
    # the positional CV folds and decay shifts read the dates the book read.
    forward_returns = forward_returns.reindex(index=signal.index)

    # 1. Permutation test (block null)
    perm = permutation_test(
        signal,
        forward_returns,
        n_permutations,
        top_n,
        cost_bps,
        seed=seed,
        block=block,
        overlap_depth=overlap_depth,
        alpha=permutation_alpha,
    )
    perm_p, observed_sr = perm.p_value, perm.observed_sharpe

    # 2. Deflated Sharpe (per-period Sharpe, cross-trial variance). The net
    # series comes from the frozen book, whose coverage labels are reported.
    ls_ret = book["return"].dropna().astype(float)
    returns_arr = ls_ret.dropna().values
    skew = float(stats.skew(returns_arr)) if len(returns_arr) > 10 else 0.0
    kurt = float(stats.kurtosis(returns_arr, fisher=False)) if len(returns_arr) > 10 else 3.0
    per_period_sr = sharpe_ratio(ls_ret, annualize=1)
    # The luck test decides; the DSR and its bar are reported beside it.
    dsr: DeflatedSharpe | None = None
    luck: MaxSharpeTest | None = None
    limited = False
    dsr_note = None
    if len(returns_arr) < 2:
        dsr_note = "fewer than 2 long-short returns"
    elif n_models_tested == 1:
        dsr = deflated_sharpe_ratio(per_period_sr, 1, len(returns_arr), 0.0, skew, kurt)
    elif trial_sharpes is None:
        dsr_note = (
            f"{n_models_tested} trials but no trial_sharpes: the cross-trial Sharpe "
            "variance is unknown, so SR0 cannot be computed"
        )
    else:
        dsr = deflated_sharpe_ratio(
            per_period_sr,
            n_models_tested,
            len(returns_arr),
            trial_sharpe_variance(trial_sharpes),
            skew,
            kurt,
        )
    if dsr is not None:
        n_effective = max(2.0, effective_observations(returns_arr, overlap_depth))
        limited = dependence_is_capped(
            autocorrelation_block(returns_arr, int(overlap_depth))[1], int(overlap_depth)
        )
        luck = max_sharpe_test(per_period_sr, n_models_tested, n_effective, skew, kurt)

    # 3. Subsample stability
    sub_stab = subsample_stability(
        signal, forward_returns, n_subsample_splits, top_n, cost_bps, seed=seed
    )

    # 4. Decay analysis
    decay_mono, decay_ics = decay_analysis(signal, forward_returns)

    # 5. CV consistency
    cv_con = cv_consistency(signal, forward_returns, top_n=top_n, cost_bps=cost_bps)

    # Compute net Sharpe for threshold check
    net_sharpe = sharpe_ratio(ls_ret)
    dsr_passed = bool(dsr is not None and dsr.passed)  # reported only
    luck_passed = bool(luck is not None and luck.passed)

    # Verdict: ROBUST requires max_sharpe_passed (the luck test) and a full-book
    # net series; if it fails or cannot be computed (e.g. multi-trial without
    # trial_sharpes), or the net book is partial or uncharged, cap at the
    # next-lower verdict (MARGINAL) and record why.
    net_blocked = coverage["net_pass_blocked_reason"]
    base_robust_ok = (
        cv_con >= 0.75 and perm_p < 0.05 and sub_stab > 0.50 and net_sharpe > 0.3
    )
    downgrades: list[str] = []
    if base_robust_ok and not luck_passed:
        if luck is None:
            downgrades.append(f"luck test unavailable ({dsr_note})")
        else:
            downgrades.append(
                f"luck test failed ({luck.confidence:.4f} <= {luck.required:.2f} that it beats "
                f"the best of {luck.n_trials} worthless trials)"
            )
    if base_robust_ok and luck_passed and limited:
        downgrades.append(
            "luck test provisional: the returns are too serially dependent for its 95% to hold"
        )
    if base_robust_ok and net_blocked is not None:
        downgrades.append(net_blocked)
    verdict_downgrade_reason: str | None = None
    if base_robust_ok and not downgrades:
        verdict = "ROBUST"
    elif cv_con >= 0.50 and perm_p < 0.10:
        verdict = "MARGINAL"
        if downgrades:
            verdict_downgrade_reason = "Downgraded from ROBUST to MARGINAL: " + "; ".join(
                downgrades
            )
    else:
        verdict = "UNSTABLE"

    details: dict[str, Any] = {
        "net_sharpe": net_sharpe,
        "permutation_gross_sharpe": observed_sr,
        "decay_ics": decay_ics,
        "n_days": len(ls_ret),
        "passes_net_sharpe_threshold": net_sharpe > 1.4 and net_blocked is None,
        "permutation_block_basis": perm.block_basis,
        "permutation_resolution_ok": perm.min_attainable_p * PERMS_MARGIN
        <= permutation_alpha,
        "per_period_sharpe": per_period_sr,
        **coverage,
    }
    if dsr is not None:
        details["deflated_sharpe"] = {
            "dsr": dsr.dsr,
            "sr0_per_period": dsr.sr0,
            "expected_max_z": dsr.expected_max_z,
            "n_trials": dsr.n_trials,
            "trial_sharpe_variance": dsr.trial_sharpe_variance,
            "skewness": dsr.skewness,
            "kurtosis": dsr.kurtosis,
        }
        details["max_sharpe_test"] = {**asdict(luck), "n_effective": n_effective}
    else:
        details["deflated_sharpe_unavailable"] = dsr_note
    if verdict_downgrade_reason is not None:
        details["verdict_downgrade_reason"] = verdict_downgrade_reason

    return GauntletResult(
        verdict=verdict,
        permutation_p=perm_p,
        permutation_passed=perm_p < 0.05,
        deflated_sharpe_passed=dsr_passed,
        observed_sharpe=net_sharpe,
        # SR0 annualized, in the same units as observed_sharpe
        deflated_threshold=(
            dsr.sr0 * math.sqrt(periods_per_year) if dsr is not None else math.nan
        ),
        subsample_stability=sub_stab,
        subsample_passed=sub_stab > 0.50,
        decay_monotonic=decay_mono,
        cv_consistency=cv_con,
        cv_passed=cv_con >= 0.75,
        details=details,
        deflated_sharpe=None if dsr is None else dsr.dsr,
        min_attainable_p=perm.min_attainable_p,
        n_permutations=perm.n_permutations,
        permutation_block=perm.block,
        max_sharpe_passed=luck_passed,
        luck_test_version=None if luck is None else LUCK_TEST_VERSION,
        calibration_limited=limited,
    )
