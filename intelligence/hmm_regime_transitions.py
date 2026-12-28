"""CAT-121 — HMM regime transition matrix.

The ALPHA-5 liquidity regime classifier (intelligence/liquidity_regime.py)
returns a discrete state from a static percentile rule. That's a fine
point-in-time classifier but it has no memory of WHICH regime we came
from, so it can't tell the oracle:

  "We just flipped from NEUTRAL to TIGHTENING — expect 3 more days in
   TIGHTENING before any reversal, with 72% historical probability."

This module layers a Markov transition model on top of the liquidity
regime classifier. Given a historical time series of regime states,
it fits a first-order transition matrix P[i→j] and exposes three
predictions:

  transition_matrix(history)  → N×N probability matrix
  next_state_distribution(curr, P)  → P[next | curr]
  forecast_horizon(curr, P, steps)  → [P(state_t) for t in 1..steps]

Plus a stickiness metric (diagonal dominance) and a regime-half-life
estimator (1 / (1 - P[i→i])).

Why not a real HMM with hidden states? The states ARE observable
(from the classifier). A real HMM would add emission distributions
over continuous features — that's overkill for a 5-state regime model
with ~440 daily observations. The Markov matrix captures 95% of the
value at 5% of the complexity.

All functions are pure of DB semantics. A thin DB wrapper reads the
regime history from the calibration snapshot table.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

import numpy as np
from sqlalchemy import text
from sqlalchemy.engine import Engine


# ── Default state ordering (mirrors ALPHA-5) ────────────────────────────

DEFAULT_STATES: tuple[str, ...] = (
    "CRISIS",
    "TIGHTENING",
    "NEUTRAL",
    "EXPANSION",
    "EXPANSION_STRONG",
)

# The states ``regime_history.regime`` holds (its CHECK constraint in
# schema.sql), which are not the ALPHA-5 states above. A history read from that
# table must be fitted on these: ``fit_transition_matrix`` skips every
# transition into or out of a state it is not given.
REGIME_HISTORY_STATES: tuple[str, ...] = ("CRISIS", "FRAGILE", "NEUTRAL", "GROWTH")

# Laplace smoothing to avoid zero probabilities when a transition
# hasn't been observed yet.
_LAPLACE_ALPHA = 0.5

# Minimum history length before we trust the transition matrix
_MIN_HISTORY = 30


# ── Data classes ─────────────────────────────────────────────────────────


@dataclass(frozen=True)
class TransitionMatrix:
    """Row-stochastic N×N matrix plus metadata."""

    states: tuple[str, ...]
    matrix: list[list[float]]  # [from][to]
    transitions_observed: int
    stickiness_per_state: dict[str, float]   # P[i→i] per state
    half_life_days: dict[str, float]          # -log(2)/log(P[i→i])

    def row(self, state: str) -> dict[str, float]:
        """Return the P[next | from=state] distribution as a dict."""
        try:
            idx = self.states.index(state)
        except ValueError:
            return {}
        return {self.states[j]: self.matrix[idx][j] for j in range(len(self.states))}

    def to_dict(self) -> dict[str, Any]:
        return {
            "states": list(self.states),
            "matrix": [[round(v, 4) for v in row] for row in self.matrix],
            "transitions_observed": self.transitions_observed,
            "stickiness_per_state": {
                k: round(v, 4) for k, v in self.stickiness_per_state.items()
            },
            "half_life_days": {
                k: round(v, 2) for k, v in self.half_life_days.items()
            },
        }


@dataclass(frozen=True)
class RegimeForecast:
    """Forward regime probability trajectory."""

    current_state: str
    horizons: list[int]
    distributions: list[dict[str, float]]   # per horizon, state → P

    def most_likely_at(self, horizon_idx: int) -> tuple[str, float]:
        """Return (state, probability) at the given horizon index."""
        dist = self.distributions[horizon_idx]
        best = max(dist.items(), key=lambda kv: kv[1])
        return best

    def to_dict(self) -> dict[str, Any]:
        return {
            "current_state": self.current_state,
            "horizons": list(self.horizons),
            "distributions": [
                {k: round(v, 4) for k, v in dist.items()}
                for dist in self.distributions
            ],
        }


# ── Core math ────────────────────────────────────────────────────────────


def fit_transition_matrix(
    history: Sequence[str],
    states: Sequence[str] = DEFAULT_STATES,
    *,
    laplace_alpha: float = _LAPLACE_ALPHA,
) -> TransitionMatrix:
    """Fit a first-order Markov transition matrix from a state history.

    Uses Laplace smoothing (add ``laplace_alpha`` to every count) so no
    transition has zero probability even if it wasn't observed in the
    training window.

    ``history`` is a sequence of state strings ordered oldest → newest.
    """
    n = len(states)
    state_idx = {s: i for i, s in enumerate(states)}

    counts = np.full((n, n), laplace_alpha, dtype=float)
    transitions_observed = 0

    for i in range(len(history) - 1):
        from_state = history[i]
        to_state = history[i + 1]
        fi = state_idx.get(from_state)
        ti = state_idx.get(to_state)
        if fi is None or ti is None:
            continue
        counts[fi][ti] += 1.0
        transitions_observed += 1

    # Row-normalize
    row_sums = counts.sum(axis=1, keepdims=True)
    matrix = np.full_like(counts, 1.0 / n, dtype=float)
    np.divide(counts, row_sums, out=matrix, where=row_sums > 0)

    # Stickiness = diagonal
    stickiness = {states[i]: float(matrix[i][i]) for i in range(n)}

    # Half-life = -log(2) / log(P[i→i]) when P<1; cap at 1 year
    half_life: dict[str, float] = {state: half_life_steps(stickiness[state]) for state in states}

    return TransitionMatrix(
        states=tuple(states),
        matrix=matrix.tolist(),
        transitions_observed=transitions_observed,
        stickiness_per_state=stickiness,
        half_life_days=half_life,
    )


def half_life_steps(stay_probability: float) -> float:
    """Steps until half the mass has left a state that is kept with ``stay_probability`` each step.

    ``-log(2) / log(p)``, capped at 365; 0 when the state is never kept.
    """
    import math
    p = float(stay_probability)
    if p >= 0.9999:
        return 365.0  # capped
    if p <= 1e-6:
        return 0.0
    return min(365.0, max(0.0, -math.log(2) / math.log(p)))


# ── Fixed-step counts on a dated history (GRID #1306) ───────────────────

# A probability is served only when its from-state was left at least this
# many times in the history. Below it the answer is "insufficient history".
MIN_FROM_COUNT = 30


@dataclass(frozen=True)
class StepTransitions:
    """Raw transition counts on one fixed step. No smoothing: a count is what was seen."""

    step: int                               # positions between the two ends of every counted pair
    counts: dict[str, dict[str, int]]       # [from][to]
    pairs_counted: int
    pairs_skipped: int                      # an observation with none exactly ``step`` positions after it
    observations: int
    state_counts: dict[str, int]            # observations per state, counted or not

    def from_count(self, state: str) -> int:
        return sum(self.counts.get(state, {}).values())

    def row(self, state: str, *, min_from_count: int = MIN_FROM_COUNT) -> dict[str, Any]:
        """What followed ``state`` one step later: counts, and probabilities when there are enough.

        ``status`` is ``ok`` or ``insufficient_history``. With too few counts the probabilities are
        withheld (an empty list); the counts are still shown.
        """
        row = self.counts.get(state, {})
        n = sum(row.values())
        enough = n >= min_from_count
        ordered = sorted(row.items(), key=lambda kv: (-kv[1], kv[0]))
        stay = row.get(state, 0) / n if n else None
        return {
            "status": "ok" if enough else "insufficient_history",
            "from_state": state,
            "from_count": n,
            "min_from_count": min_from_count,
            "next": [{"state": to, "count": c, "probability": round(c / n, 4)} for to, c in ordered] if enough else [],
            "next_counts": dict(ordered),
            "stay_probability": round(stay, 4) if enough and stay is not None else None,
            "half_life_steps": round(half_life_steps(stay), 2) if enough and stay is not None else None,
        }


def count_step_transitions(
    history: Sequence[tuple[int, str]],
    *,
    step: int = 1,
) -> StepTransitions:
    """Count ``state(t) -> state(t + step)`` over a history of ``(position, state)`` pairs.

    ``position`` is the observation's index on the caller's own clock (for a
    daily history, the session's ordinal on the trading calendar). A pair is
    counted only when both ends exist and are exactly ``step`` positions
    apart, so a gap in the history never turns into a longer step. Positions
    must be unique; order does not matter.
    """
    if step < 1:
        raise ValueError("step must be at least 1")
    by_pos: dict[int, str] = {}
    for pos, state in history:
        if pos in by_pos:
            raise ValueError(f"position {pos} appears twice")
        by_pos[int(pos)] = str(state)
    counts: dict[str, dict[str, int]] = {}
    state_counts: dict[str, int] = {}
    counted = skipped = 0
    last = max(by_pos) if by_pos else None
    for pos in sorted(by_pos):
        state = by_pos[pos]
        state_counts[state] = state_counts.get(state, 0) + 1
        nxt = by_pos.get(pos + step)
        if nxt is None:
            # The newest ``step`` positions have no later end yet: not a gap.
            if last is not None and pos + step <= last:
                skipped += 1
            continue
        row = counts.setdefault(state, {})
        row[nxt] = row.get(nxt, 0) + 1
        counted += 1
    return StepTransitions(step=step, counts=counts, pairs_counted=counted, pairs_skipped=skipped,
                           observations=len(by_pos), state_counts=state_counts)


def next_state_distribution(
    current_state: str,
    transition: TransitionMatrix,
) -> dict[str, float]:
    """Return P[next_state | current_state] as a dict."""
    return transition.row(current_state)


def forecast_horizon(
    current_state: str,
    transition: TransitionMatrix,
    steps: int = 7,
) -> RegimeForecast:
    """Multi-step forward regime forecast via matrix power iteration.

    Returns a ``RegimeForecast`` with a distribution at each step
    1..steps. Step 0 is the current state as a delta distribution.
    """
    n = len(transition.states)
    try:
        curr_idx = transition.states.index(current_state)
    except ValueError:
        # Unknown state → uniform forecast
        return RegimeForecast(
            current_state=current_state,
            horizons=list(range(1, steps + 1)),
            distributions=[
                {s: 1.0 / n for s in transition.states}
                for _ in range(steps)
            ],
        )

    P = np.asarray(transition.matrix)
    state_vec = np.zeros(n)
    state_vec[curr_idx] = 1.0

    horizons: list[int] = []
    distributions: list[dict[str, float]] = []

    P_k = np.eye(n)
    for step in range(1, steps + 1):
        P_k = P_k @ P
        probs = state_vec @ P_k
        horizons.append(step)
        distributions.append({
            transition.states[j]: float(probs[j]) for j in range(n)
        })

    return RegimeForecast(
        current_state=current_state,
        horizons=horizons,
        distributions=distributions,
    )


def compute_entropy(distribution: dict[str, float]) -> float:
    """Shannon entropy (base 2) of a regime distribution.

    Used as a "how confident is the forecast" metric — entropy = 0 means
    the next state is known exactly, entropy = log2(n) means maximum
    uncertainty (uniform distribution).
    """
    import math
    total = 0.0
    for p in distribution.values():
        if p > 0:
            total -= p * math.log2(p)
    return total


# ── DB wrapper ───────────────────────────────────────────────────────────


def read_regime_history(
    engine: Engine,
    *,
    lookback_days: int = 730,
) -> list[str]:
    """Read the daily regime labels from ``regime_history``, oldest first.

    ``scripts/auto_regime.py`` writes one row per ``obs_date``. An empty list
    means the window holds no rows. A failed query raises: until 2026-12-21
    this selected columns the table has never had and returned ``[]``, which
    the daily refit reported as "insufficient history".
    """
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT regime
                FROM regime_history
                WHERE obs_date >= CURRENT_DATE - :days * INTERVAL '1 day'
                ORDER BY obs_date ASC
                """
            ),
            {"days": int(lookback_days)},
        ).fetchall()
    return [str(r[0]).upper() for r in rows]


def fit_from_db(engine: Engine, *, lookback_days: int = 730) -> TransitionMatrix | None:
    """Read regime history from the DB and fit a transition matrix.

    Returns None when history is too thin (<30 observations). A failed read raises.
    """
    history = read_regime_history(engine, lookback_days=lookback_days)
    if len(history) < _MIN_HISTORY:
        return None
    return fit_transition_matrix(history, REGIME_HISTORY_STATES)
