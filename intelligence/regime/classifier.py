"""
Regime classification engine.

Classifies the macro state into named regime labels across 5 axes:
  1. Risk Appetite (risk_on / risk_off / neutral)
  2. Monetary Policy (tightening / easing / holding)
  3. Economic Cycle (expansion / contraction / late_cycle / early_cycle)
  4. Stress Level (stress / complacency / normal)
  5. Data Credibility (high_divergence / low_divergence / moderate)

Each label includes confidence score and the dimensions that drove it.
Also computes regime transition probabilities from historical data.

Two input modes (#1305):

* ``classify_regime(sv)``: every input comes from the state vector, as
  before. The history routes and the transition analysis use this.
* ``classify_regime(sv, market_state=...)``: the credit, volatility, trend
  and curve inputs come from the market-state record
  (:class:`MarketStateInputs`), which reads each variable against its own
  trailing baseline and says when an input is stale. The state vector keeps
  the axes the record does not cover. In this mode a credit, volatility,
  trend or curve input that the record does not hold as ``ok`` is missing:
  it is never taken from the state vector instead.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

import numpy as np
from sqlalchemy.engine import Engine

from intelligence.regime.state_vector import (
    StateVector,
    DIM_NAMES,
    load_cached_vectors,
)


@dataclass(frozen=True)
class RegimeLabel:
    """Single regime axis classification."""
    axis: str           # e.g. 'risk_appetite'
    label: str          # e.g. 'risk_off'
    confidence: float   # 0-1
    drivers: tuple[str, ...]  # which dimensions drove this

    def to_dict(self) -> dict[str, Any]:
        return {
            'axis': self.axis,
            'label': self.label,
            'confidence': round(self.confidence, 3),
            'drivers': list(self.drivers),
        }


@dataclass(frozen=True)
class RegimeClassification:
    """Complete regime classification across all axes."""
    labels: tuple[RegimeLabel, ...]
    composite_label: str               # e.g. "RISK_OFF | TIGHTENING | LATE_CYCLE | STRESS"
    historical_frequency: float        # how often this combo has occurred
    avg_duration_days: float | None    # typical regime duration
    transition_probabilities: dict[str, float]  # probability of shifting to each state
    # Where the credit, volatility, trend and curve inputs came from: the
    # market-state row's date and each input's source and status
    # (MarketStateInputs.to_dict), or None when every input came from the
    # state vector.
    market_state: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            'composite_label': self.composite_label,
            'axes': [l.to_dict() for l in self.labels],
            'historical_frequency': round(self.historical_frequency, 4),
            'avg_duration_days': round(self.avg_duration_days, 1) if self.avg_duration_days else None,
            'transition_probabilities': {k: round(v, 3) for k, v in self.transition_probabilities.items()},
            'input_basis': _input_basis(self.market_state),
            'market_state': self.market_state,
        }


# ── Market-state inputs (#1305) ──────────────────────────────────────────

INPUT_BASIS_VECTOR = 'state_vector'
INPUT_BASIS_RECORD = 'market_state_record+state_vector'
# The record was asked for and none of its inputs could be used: the covered
# inputs are missing, and only the state vector's other axes were read.
INPUT_BASIS_RECORD_MISSING = 'state_vector (market-state inputs missing)'
MARKET_STATE_SOURCE = 'market_state_daily'
# The record variables the classifier reads, by what they stand for.
MARKET_STATE_VARIABLES: tuple[str, ...] = (
    'vix', 'vix_term', 'hy_spread', 'ig_spread', 'yield_curve', 'spy_vs_50d', 'spy_vs_200d',
)
# A record more than this many NYSE sessions behind the decision date is not
# used: its "ok" statuses were judged against its own session, not the
# decision's. Two is what the writer's schedule gives on every day: session
# D's record is written on the evening of the next weekday, so until that
# evening the newest row is two sessions back (measured by replaying the
# schedule on the pinned calendar, 2019 to 2027; a calendar-day limit of 4
# fails on 80 days around holidays). One missed nightly run therefore leaves
# the inputs missing until the writer catches up. Sessions are counted on the
# record's own pinned XNYS calendar (market_state.sessions_after).
MAX_RECORD_AGE_SESSIONS = 2
# Cut-offs on the record's robust z, at its own label bands. Only the z
# cut-offs: the percentile cuts and the score cuts that pick a label are
# carried over from the state-vector rules.
# (trailing-robust/1: normal below 1, above/below from 1, high/low from 2).
Z_AWAY = 1.0
Z_FAR = 2.0


def _input_basis(market_state: dict[str, Any] | None) -> str:
    if market_state is None:
        return INPUT_BASIS_VECTOR
    return INPUT_BASIS_RECORD if market_state.get('inputs_used') else INPUT_BASIS_RECORD_MISSING


def _finite(raw: Any) -> float | None:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    return float(raw) if math.isfinite(raw) else None


@dataclass(frozen=True)
class MarketStateInputs:
    """The market-state row a classification reads, and what each input was.

    Build it with :meth:`from_read` from an as-of read
    (``market_state_reader.read_decision_record``). ``readings`` holds only
    the variables in :data:`MARKET_STATE_VARIABLES`. An input is usable only
    when its status is ``ok`` and its value is a finite number; ``stale``,
    ``no_baseline``, ``unavailable`` and absent inputs are missing.
    """
    decision_date: date
    row_date: date | None = None
    computed_at: datetime | None = None
    rule: str | None = None
    from_archive: bool = False
    problem: str | None = None            # why no row is used, when none is
    readings: dict[str, dict[str, Any]] = field(default_factory=dict)

    @classmethod
    def from_read(cls, read: Any, decision_date: date) -> MarketStateInputs:
        """From a ``DecisionRead``. A failed read, no row, or a row too old gives inputs that are all missing."""
        rec = getattr(read, 'record', None)
        if rec is None:
            return cls(decision_date=decision_date,
                       problem=getattr(read, 'problem', None) or 'no market-state record was written by the decision time')
        base = {'decision_date': decision_date, 'row_date': rec.session, 'computed_at': rec.computed_at,
                'rule': rec.rule, 'from_archive': rec.from_archive}
        if rec.session > decision_date:
            return cls(**base, problem=f'record for {rec.session} is after the decision date {decision_date}')
        try:
            from intelligence.regime.market_state import sessions_after
            age, _lower_bound = sessions_after(rec.session, decision_date)
        except Exception as exc:  # noqa: BLE001 -- a date outside the pinned calendar: the age is unknown
            return cls(**base, problem=f'record age not countable ({type(exc).__name__}): {exc}')
        if age > MAX_RECORD_AGE_SESSIONS:
            return cls(**base, problem=(f'record for {rec.session} is {age} sessions behind the decision date '
                                        f'{decision_date} (limit {MAX_RECORD_AGE_SESSIONS})'))
        variables = rec.record.get('variables')
        if not isinstance(variables, dict):
            return cls(**base, problem='record has no variables')
        readings = {name: variables[name] for name in MARKET_STATE_VARIABLES if isinstance(variables.get(name), dict)}
        return cls(**base, readings=readings)

    def _usable(self, name: str) -> dict[str, Any] | None:
        reading = self.readings.get(name)
        if reading is None or reading.get('status') != 'ok' or _finite(reading.get('value')) is None:
            return None
        return reading

    def value(self, name: str) -> float | None:
        reading = self._usable(name)
        return _finite(reading.get('value')) if reading else None

    def z(self, name: str) -> float | None:
        reading = self._usable(name)
        return _finite(reading.get('robust_z')) if reading else None

    def percentile(self, name: str) -> float | None:
        reading = self._usable(name)
        return _finite(reading.get('percentile')) if reading else None

    def to_dict(self) -> dict[str, Any]:
        inputs: dict[str, Any] = {}
        for name in MARKET_STATE_VARIABLES:
            reading = self.readings.get(name)
            status = reading.get('status') if reading else 'absent'
            inputs[name] = {
                'source': MARKET_STATE_SOURCE,
                'status': status if isinstance(status, str) else 'absent',
                'used': self._usable(name) is not None,
                'obs_date': reading.get('obs_date') if reading else None,
                'value': _finite(reading.get('value')) if reading else None,
                'robust_z': _finite(reading.get('robust_z')) if reading else None,
                'label': reading.get('label') if reading else None,
            }
        return {
            'source': MARKET_STATE_SOURCE,
            'decision_date': self.decision_date.isoformat(),
            'row_date': self.row_date.isoformat() if self.row_date else None,
            'computed_at': self.computed_at.isoformat() if self.computed_at else None,
            'rule': self.rule,
            'from_archive': self.from_archive,
            'problem': self.problem,
            'max_record_age_sessions': MAX_RECORD_AGE_SESSIONS,
            'inputs_used': sum(1 for name in MARKET_STATE_VARIABLES if self._usable(name) is not None),
            'inputs': inputs,
        }


# ── Dimension index helpers ──────────────────────────────────────────────

def _idx(name: str) -> int:
    return DIM_NAMES.index(name)


def _val(sv: StateVector, name: str) -> float | None:
    try:
        return sv.values[_idx(name)]
    except (ValueError, IndexError):
        return None


# ── Axis classifiers ─────────────────────────────────────────────────────

def _risk_appetite_from_record(sv: StateVector, ms: MarketStateInputs) -> RegimeLabel:
    """Risk appetite with VIX, the HY spread and the SPY trend read from the market-state record."""
    score = 0.0  # positive = risk-on, negative = risk-off
    drivers: list[str] = []
    n_inputs = 0

    vix_z = ms.z('vix')
    if vix_z is not None:
        n_inputs += 1
        if vix_z <= -Z_AWAY:
            score += 1.0
            drivers.append('low_vix')
        elif vix_z >= Z_AWAY:
            score -= 1.0
            drivers.append('high_vix')

    vix_pct = ms.percentile('vix')
    if vix_pct is not None:
        n_inputs += 1
        if vix_pct < 0.3:
            score += 0.8
            drivers.append('vix_low_percentile')
        elif vix_pct > 0.7:
            score -= 0.8
            drivers.append('vix_high_percentile')

    hy_z = ms.z('hy_spread')
    if hy_z is not None:
        n_inputs += 1
        if hy_z <= -Z_AWAY:
            score += 0.7
            drivers.append('tight_hy_spread')
        elif hy_z >= Z_AWAY:
            score -= 0.7
            drivers.append('wide_hy_spread')

    # Trend: where SPY stands against both averages today, not the ratio of
    # the averages (which stays above 1 long after the price has fallen
    # through them). Both distances are needed.
    d50, d200 = ms.value('spy_vs_50d'), ms.value('spy_vs_200d')
    if d50 is not None and d200 is not None:
        n_inputs += 1
        if d50 > 0 and d200 > 0:
            score += 0.6
            drivers.append('spy_above_50d_and_200d')
        elif d50 < 0 and d200 < 0:
            score -= 0.6
            drivers.append('spy_below_50d_and_200d')

    rsi = _val(sv, 'spy_rsi')   # not in the record
    if rsi is not None:
        n_inputs += 1
        if rsi > 0.5:
            score += 0.4
            drivers.append('overbought_rsi')
        elif rsi < -0.5:
            score -= 0.4
            drivers.append('oversold_rsi')

    if n_inputs == 0:
        return RegimeLabel('risk_appetite', 'unknown', 0.0, ())

    norm_score = score / n_inputs
    confidence = min(1.0, abs(norm_score))
    if norm_score > 0.3:
        label = 'risk_on'
    elif norm_score < -0.3:
        label = 'risk_off'
    else:
        label = 'neutral'
    return RegimeLabel('risk_appetite', label, confidence, tuple(drivers))


def _classify_risk_appetite(sv: StateVector, market_state: MarketStateInputs | None = None) -> RegimeLabel:
    """Risk-on / risk-off / neutral based on VIX, spreads, momentum."""
    if market_state is not None:
        return _risk_appetite_from_record(sv, market_state)
    vix = _val(sv, 'vix_level')
    vix_pct = _val(sv, 'vix_percentile')
    hy = _val(sv, 'hy_spread_level')
    momentum = _val(sv, 'spy_momentum')
    rsi = _val(sv, 'spy_rsi')

    score = 0.0  # positive = risk-on, negative = risk-off
    drivers = []
    n_inputs = 0

    if vix is not None:
        n_inputs += 1
        if vix < -0.5:   # below-average VIX (z-scored)
            score += 1.0
            drivers.append('low_vix')
        elif vix > 0.5:
            score -= 1.0
            drivers.append('high_vix')

    if vix_pct is not None:
        n_inputs += 1
        if vix_pct < 0.3:
            score += 0.8
            drivers.append('vix_low_percentile')
        elif vix_pct > 0.7:
            score -= 0.8
            drivers.append('vix_high_percentile')

    if hy is not None:
        n_inputs += 1
        if hy < -0.5:
            score += 0.7
            drivers.append('tight_hy_spread')
        elif hy > 0.5:
            score -= 0.7
            drivers.append('wide_hy_spread')

    if momentum is not None:
        n_inputs += 1
        if momentum > 1.02:
            score += 0.6
            drivers.append('bullish_momentum')
        elif momentum < 0.98:
            score -= 0.6
            drivers.append('bearish_momentum')

    if rsi is not None:
        n_inputs += 1
        if rsi > 0.5:  # RSI > 62.5 (normalized)
            score += 0.4
            drivers.append('overbought_rsi')
        elif rsi < -0.5:  # RSI < 37.5
            score -= 0.4
            drivers.append('oversold_rsi')

    if n_inputs == 0:
        return RegimeLabel('risk_appetite', 'unknown', 0.0, ())

    norm_score = score / n_inputs
    confidence = min(1.0, abs(norm_score))

    if norm_score > 0.3:
        label = 'risk_on'
    elif norm_score < -0.3:
        label = 'risk_off'
    else:
        label = 'neutral'

    return RegimeLabel('risk_appetite', label, confidence, tuple(drivers))


def _classify_monetary_policy(sv: StateVector) -> RegimeLabel:
    """Tightening / easing / holding based on rates, liquidity, M2."""
    ff_dir = _val(sv, 'fed_funds_dir')
    liq_chg = _val(sv, 'fed_net_liq_chg')
    m2 = _val(sv, 'm2_growth')
    real_ff = _val(sv, 'real_fed_funds')

    score = 0.0  # positive = tightening, negative = easing
    drivers = []
    n_inputs = 0

    if ff_dir is not None:
        n_inputs += 1
        if ff_dir > 0.25:
            score += 1.0
            drivers.append('hiking')
        elif ff_dir < -0.25:
            score -= 1.0
            drivers.append('cutting')

    if liq_chg is not None:
        n_inputs += 1
        if liq_chg < -0.5:  # z-scored: net liquidity declining
            score += 0.8
            drivers.append('liquidity_draining')
        elif liq_chg > 0.5:
            score -= 0.8
            drivers.append('liquidity_injecting')

    if m2 is not None:
        n_inputs += 1
        if m2 < -0.02:
            score += 0.6
            drivers.append('m2_contracting')
        elif m2 > 0.05:
            score -= 0.6
            drivers.append('m2_expanding')

    if real_ff is not None:
        n_inputs += 1
        if real_ff > 2.0:
            score += 0.5
            drivers.append('restrictive_real_rate')
        elif real_ff < 0:
            score -= 0.5
            drivers.append('negative_real_rate')

    if n_inputs == 0:
        return RegimeLabel('monetary_policy', 'unknown', 0.0, ())

    norm_score = score / n_inputs
    confidence = min(1.0, abs(norm_score))

    if norm_score > 0.3:
        label = 'tightening'
    elif norm_score < -0.3:
        label = 'easing'
    else:
        label = 'holding'

    return RegimeLabel('monetary_policy', label, confidence, tuple(drivers))


def _classify_economic_cycle(sv: StateVector, market_state: MarketStateInputs | None = None) -> RegimeLabel:
    """Expansion / contraction / late_cycle / early_cycle."""
    ue_level = _val(sv, 'unemployment_level')
    ue_dir = _val(sv, 'unemployment_dir')
    ip_yoy = _val(sv, 'industrial_prod_yoy')
    curve = _val(sv, 'yield_curve_level') if market_state is None else None
    _val(sv, 'consumer_sentiment')
    _val(sv, 'capacity_util')

    drivers = []
    signals = {}

    if ue_dir is not None:
        signals['ue_rising'] = ue_dir > 0.1
        signals['ue_falling'] = ue_dir < -0.1

    if ip_yoy is not None:
        signals['ip_positive'] = ip_yoy > 0
        signals['ip_negative'] = ip_yoy < 0

    if curve is not None:
        signals['curve_inverted'] = curve < -0.5  # z-scored
        signals['curve_steep'] = curve > 0.5

    if market_state is not None:
        # Inverted means the 10y-2y spread itself is below zero. A z-score
        # against a long history calls a positive spread "inverted" whenever
        # it is below its average. Steep is a positive spread that is also
        # well above its own trailing normal.
        spread = market_state.value('yield_curve')
        if spread is not None:
            spread_z = market_state.z('yield_curve')
            signals['curve_inverted'] = spread < 0
            signals['curve_steep'] = spread > 0 and spread_z is not None and spread_z >= Z_AWAY

    if ue_level is not None:
        signals['ue_low'] = ue_level < -0.5  # z-scored: below average
        signals['ue_high'] = ue_level > 0.5

    if not signals:
        return RegimeLabel('economic_cycle', 'unknown', 0.0, ())

    # Late cycle: low unemployment + inverted curve
    if signals.get('ue_low') and signals.get('curve_inverted'):
        drivers.extend(['low_unemployment', 'inverted_curve'])
        return RegimeLabel('economic_cycle', 'late_cycle', 0.8, tuple(drivers))

    # Early cycle: high unemployment + steepening curve + cutting
    if signals.get('ue_high') and signals.get('curve_steep'):
        drivers.extend(['high_unemployment', 'steep_curve'])
        return RegimeLabel('economic_cycle', 'early_cycle', 0.7, tuple(drivers))

    # Contraction: rising UE + negative IP
    if signals.get('ue_rising') and signals.get('ip_negative'):
        drivers.extend(['rising_unemployment', 'negative_ip'])
        return RegimeLabel('economic_cycle', 'contraction', 0.8, tuple(drivers))

    # Expansion: falling UE + positive IP
    if signals.get('ue_falling') and signals.get('ip_positive'):
        drivers.extend(['falling_unemployment', 'positive_ip'])
        return RegimeLabel('economic_cycle', 'expansion', 0.7, tuple(drivers))

    return RegimeLabel('economic_cycle', 'mixed', 0.4, tuple(drivers))


def _stress_from_record(ms: MarketStateInputs) -> RegimeLabel:
    """Stress with VIX, the VIX term structure and both credit spreads read from the market-state record."""
    score = 0.0  # positive = stressed, negative = complacent
    drivers: list[str] = []
    n_inputs = 0

    vix_z = ms.z('vix')
    if vix_z is not None:
        n_inputs += 1
        if vix_z >= Z_FAR:
            score += 1.0
            drivers.append('vix_extreme')
        elif vix_z >= Z_AWAY:
            score += 0.5
            drivers.append('vix_elevated')
        elif vix_z <= -Z_AWAY:
            score -= 1.0
            drivers.append('vix_suppressed')

    term = ms.value('vix_term')     # VIX / VIX3M: above 1, near-term fear is priced over the next quarter's
    if term is not None:
        n_inputs += 1
        if term > 1.0:
            score += 0.8
            drivers.append('vix_above_vix3m')

    hy_z = ms.z('hy_spread')
    if hy_z is not None:
        n_inputs += 1
        if hy_z >= Z_FAR:
            score += 0.8
            drivers.append('hy_blowout')
        elif hy_z >= Z_AWAY:
            score += 0.4
            drivers.append('hy_wide')
        elif hy_z <= -Z_AWAY:
            score -= 0.6
            drivers.append('hy_compressed')

    ig_z = ms.z('ig_spread')
    if ig_z is not None:
        n_inputs += 1
        if ig_z >= Z_FAR:
            score += 0.6
            drivers.append('ig_stress')
        elif ig_z >= Z_AWAY:
            score += 0.3
            drivers.append('ig_wide')
        elif ig_z <= -Z_AWAY:
            score -= 0.4
            drivers.append('ig_tight')

    vix_pct = ms.percentile('vix')
    if vix_pct is not None:
        n_inputs += 1
        if vix_pct < 0.15:
            score -= 0.8
            drivers.append('extreme_complacency')
        elif vix_pct > 0.85:
            score += 0.8
            drivers.append('extreme_fear')

    if n_inputs == 0:
        return RegimeLabel('stress_level', 'unknown', 0.0, ())

    norm_score = score / n_inputs
    confidence = min(1.0, abs(norm_score))
    if norm_score > 0.4:
        label = 'stress'
    elif norm_score < -0.4:
        label = 'complacency'
    else:
        label = 'normal'
    return RegimeLabel('stress_level', label, confidence, tuple(drivers))


def _classify_stress(sv: StateVector, market_state: MarketStateInputs | None = None) -> RegimeLabel:
    """Stress / complacency / normal."""
    if market_state is not None:
        return _stress_from_record(market_state)
    vix = _val(sv, 'vix_level')
    hy = _val(sv, 'hy_spread_level')
    ig = _val(sv, 'ig_spread_level')
    vix_pct = _val(sv, 'vix_percentile')

    score = 0.0  # positive = stressed, negative = complacent
    drivers = []
    n_inputs = 0

    if vix is not None:
        n_inputs += 1
        if vix > 1.5:
            score += 1.0
            drivers.append('vix_extreme')
        elif vix > 0.5:
            score += 0.5
            drivers.append('vix_elevated')
        elif vix < -1.0:
            score -= 1.0
            drivers.append('vix_suppressed')

    if hy is not None:
        n_inputs += 1
        if hy > 1.5:
            score += 0.8
            drivers.append('hy_blowout')
        elif hy < -0.8:
            score -= 0.6
            drivers.append('hy_compressed')

    if ig is not None:
        n_inputs += 1
        if ig > 1.5:
            score += 0.6
            drivers.append('ig_stress')
        elif ig < -0.8:
            score -= 0.4
            drivers.append('ig_tight')

    if vix_pct is not None:
        n_inputs += 1
        if vix_pct < 0.15:
            score -= 0.8
            drivers.append('extreme_complacency')
        elif vix_pct > 0.85:
            score += 0.8
            drivers.append('extreme_fear')

    if n_inputs == 0:
        return RegimeLabel('stress_level', 'unknown', 0.0, ())

    norm_score = score / n_inputs
    confidence = min(1.0, abs(norm_score))

    if norm_score > 0.4:
        label = 'stress'
    elif norm_score < -0.4:
        label = 'complacency'
    else:
        label = 'normal'

    return RegimeLabel('stress_level', label, confidence, tuple(drivers))


def _classify_credibility(sv: StateVector) -> RegimeLabel:
    """Data credibility based on cross-reference divergence score."""
    xref = _val(sv, 'crossref_divergence')

    if xref is None:
        return RegimeLabel('data_credibility', 'unknown', 0.0, ())

    if xref > 2.0:
        return RegimeLabel('data_credibility', 'high_divergence', 0.9, ('crossref_score_extreme',))
    elif xref > 1.0:
        return RegimeLabel('data_credibility', 'moderate_divergence', 0.6, ('crossref_score_elevated',))
    else:
        return RegimeLabel('data_credibility', 'credible', 0.7, ('crossref_score_low',))


# ── Main classifier ──────────────────────────────────────────────────────

def classify_regime(sv: StateVector, market_state: MarketStateInputs | None = None) -> RegimeClassification:
    """Classify the macro state across all 5 axes.

    With ``market_state``, the credit, volatility, trend and curve inputs
    come from that market-state row and nowhere else (see the module
    docstring); the result names the row and each input's status.
    """
    labels = (
        _classify_risk_appetite(sv, market_state),
        _classify_monetary_policy(sv),
        _classify_economic_cycle(sv, market_state),
        _classify_stress(sv, market_state),
        _classify_credibility(sv),
    )

    # Composite label
    parts = [l.label.upper() for l in labels if l.label != 'unknown']
    composite = ' | '.join(parts) if parts else 'UNKNOWN'

    return RegimeClassification(
        labels=labels,
        composite_label=composite,
        historical_frequency=0.0,    # populated by transition analysis
        avg_duration_days=None,
        transition_probabilities={},
        market_state=market_state.to_dict() if market_state is not None else None,
    )


def read_market_state_inputs(engine: Engine, decision_date: date, known_at: datetime | None = None) -> MarketStateInputs:
    """The market-state inputs for a classification of ``decision_date`` made at ``known_at`` (default: now).

    Joins by received time (#1191): the newest session on or before
    ``decision_date`` whose record had been written by ``known_at``. Never
    raises; a failed read gives inputs that are all missing, with the problem
    named.
    """
    from intelligence.regime.market_state_reader import read_decision_record

    known_at = known_at or datetime.now(timezone.utc)
    try:
        read = read_decision_record(engine, on_or_before=decision_date, known_at=known_at)
    except Exception as exc:  # noqa: BLE001 -- a classification degrades, it does not fail
        return MarketStateInputs(decision_date=decision_date, problem=f'read failed ({type(exc).__name__})')
    return MarketStateInputs.from_read(read, decision_date)


def classify_regime_with_history(
    engine: Engine,
    sv: StateVector,
    lookback_days: int = 60,
) -> RegimeClassification:
    """Classify regime and compute transition probabilities from history."""
    base = classify_regime(sv)

    # Load historical vectors and classify them
    cached = load_cached_vectors(engine)
    if len(cached) < 50:
        return base

    # Classify all historical states
    historical_labels: list[tuple[date, str]] = []
    for hsv in cached:
        hclass = classify_regime(hsv)
        historical_labels.append((hsv.as_of_date, hclass.composite_label))

    # Frequency of current composite label
    current_label = base.composite_label
    match_count = sum(1 for _, l in historical_labels if l == current_label)
    frequency = match_count / len(historical_labels) if historical_labels else 0.0

    # Average duration: consecutive stretches of same label
    durations: list[int] = []
    current_stretch = 1
    for i in range(1, len(historical_labels)):
        if historical_labels[i][1] == historical_labels[i-1][1]:
            current_stretch += 1
        else:
            if historical_labels[i-1][1] == current_label:
                days = (historical_labels[i][0] - historical_labels[i - current_stretch][0]).days
                durations.append(days)
            current_stretch = 1

    avg_duration = float(np.mean(durations)) if durations else None

    # Transition probabilities: what label follows the current one
    transitions: dict[str, int] = {}
    for i in range(len(historical_labels) - 1):
        if historical_labels[i][1] == current_label:
            next_label = historical_labels[i + 1][1]
            transitions[next_label] = transitions.get(next_label, 0) + 1

    total_transitions = sum(transitions.values())
    transition_probs = {
        k: v / total_transitions
        for k, v in sorted(transitions.items(), key=lambda x: x[1], reverse=True)
    } if total_transitions > 0 else {}

    return RegimeClassification(
        labels=base.labels,
        composite_label=current_label,
        historical_frequency=frequency,
        avg_duration_days=avg_duration,
        transition_probabilities=transition_probs,
        market_state=base.market_state,
    )
