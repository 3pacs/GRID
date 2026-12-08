"""Feature families an Oracle model can actually read.

``OracleEngine._oracle_one_ticker`` reads a model's ``signal_families`` when
the signal registry returns nothing for it: ``_gather_signals`` takes every
``feature_registry`` row of those families with ``model_eligible``, keeps the
ones with at least 5 observations in the trailing 30 days (PIT), and only
features with a non-zero polarity (``oracle.feature_polarity``) can vote. A
model with fewer than 3 such signals, or none with a direction, never votes.

Production on 2026-12-01 (read-only): 303 of the 305 active models were made
by the evolver with ``signal_families = []`` (``ModelEvolver._from_hypothesis``
passed ``families=[]`` until it was made to refuse them on 2026-11-21), so 191
of them had nothing to read at all. This module gives the evolver, and the
operator scripts that repair the roster, one shared answer to:

* :func:`derive_families`: which feature families a model's signal sources
  measure (:data:`SOURCE_FAMILIES`, deliberately conservative);
* :func:`family_reach`: how many readable and directional features each
  family has now, by the engine's own rule;
* :func:`model_fitness`: whether a family set can produce a vote.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any, Iterable

from loguru import logger as log
from sqlalchemy import text

#: The engine's own thresholds (oracle/engine.py ``_gather_signals`` and the
#: ``len(signals) < 3`` exit).
SIGNAL_WINDOW_DAYS = 30
MIN_OBSERVATIONS = 5
MIN_SIGNALS = 3

#: What each signal source measures, as feature families. Reviewable data:
#: a source is listed only when one or more feature families measure the same
#: thing. GRID's own outputs (``snap:llm_task_*``, ``snap:regime_detection``,
#: ``trust_scorer``, ``cross_reference``, ``sector_network``, ``thesis_tracker``,
#: ``flow_thesis``...) are not listed: they are inferences, not measurements,
#: and give a model nothing to read. ``feature:<family>`` maps to itself.
#: A family is kept only if :func:`family_reach` finds readable features in it,
#: so mapping to a family with none (``flows``, ``insider``) adds nothing.
SOURCE_FAMILIES: dict[str, tuple[str, ...]] = {
    # alpha_research factor and regime signals (alpha_research/adapters/signal_adapter.py)
    "alpha_research:dual_horizon_equity": ("equity",),
    "alpha_research:vol_regime_equity": ("equity",),
    "alpha_research:vol_price_divergence": ("equity",),
    "alpha_research:vix_exposure": ("vol",),
    "alpha_research:credit_cycle": ("credit",),
    # signal_data event types (intelligence/hypothesis_engine.py ``sig:<type>``)
    "sig:unusual_options": ("sentiment",),
    "sig:whale_options": ("sentiment",),
    "sig:darkpool": ("flows",),
    "sig:breaking_news": ("sentiment",),
    "sig:geopolitical_tension": ("sentiment",),
    "sig:geopolitical_tone": ("sentiment",),
    "sig:momentum_steady": ("equity",),
    "sig:insider": ("insider",),
    "sig:congressional": ("insider",),
    "sig:dex_liquidity_spike": ("crypto",),
    "snap:congressional_trade": ("insider",),
    # registry modules that measure flows
    "dollar_flows": ("flows",),
}
FEATURE_SOURCE_PREFIX = "feature:"


def families_for_source(source: str) -> tuple[str, ...]:
    """The feature families ``source`` measures (empty when it measures none)."""
    name = (source or "").strip()
    if name.startswith(FEATURE_SOURCE_PREFIX):
        family = name[len(FEATURE_SOURCE_PREFIX):].strip()
        return (family,) if family else ()
    return SOURCE_FAMILIES.get(name, ())


@dataclass(frozen=True)
class FamilyReach:
    """Readable features of one family now: with data, and of those, directional."""

    features: int
    directional: int


def derive_families(sources: Iterable[str], reach: dict[str, FamilyReach]) -> list[str]:
    """Sorted families measured by ``sources`` that have at least one directional readable feature."""
    found: set[str] = set()
    for source in sources or ():
        for family in families_for_source(str(source)):
            got = reach.get(family)
            if got is not None and got.directional > 0:
                found.add(family)
    return sorted(found)


@dataclass(frozen=True)
class Fitness:
    families: tuple[str, ...]
    features: int
    directional: int

    @property
    def can_vote(self) -> bool:
        """At least 3 readable signals and one with a direction: the engine's two exits passed."""
        return self.features >= MIN_SIGNALS and self.directional > 0


def model_fitness(families: Iterable[str], reach: dict[str, FamilyReach]) -> Fitness:
    fams = tuple(sorted({str(f) for f in families or ()}))
    features = sum(reach.get(f, FamilyReach(0, 0)).features for f in fams)
    directional = sum(reach.get(f, FamilyReach(0, 0)).directional for f in fams)
    return Fitness(fams, features, directional)


@dataclass(frozen=True)
class FeatureCoverage:
    """What the engine could read now, and what it could read at most.

    ``reach``: readable features per family (:func:`family_reach`).
    ``eligible``: ``model_eligible`` features registered per family, readable or
    not. The difference is what a destructive decision must not ignore: a
    family with eligible features that are not readable now (``partial``) is
    temporarily unknown, not unsupported.
    """

    reach: dict[str, FamilyReach]
    eligible: dict[str, int]

    @property
    def complete(self) -> bool:
        """The read worked at all: features are registered and some are readable."""
        return bool(self.eligible) and any(r.features > 0 for r in self.reach.values())

    def status(self, family: str) -> str:
        """``unsupported`` (no eligible feature), ``complete`` (all readable now) or ``partial``."""
        eligible = int(self.eligible.get(family, 0))
        if eligible <= 0:
            return "unsupported"
        readable = self.reach.get(family, FamilyReach(0, 0)).features
        return "complete" if readable >= eligible else "partial"


def family_coverage(engine: Any, as_of: date | None = None) -> FeatureCoverage:
    """Per family: model-eligible features, and those with >= 5 PIT observations in the trailing 30 days.

    The same read ``OracleEngine._gather_signals`` makes (``PITStore`` feature
    matrix, ``LATEST_AS_OF``, as of ``as_of``), so a family counted here is one
    the engine can read. ``directional`` counts those whose polarity is not 0.
    """
    from oracle.feature_polarity import resolve_feature_polarity
    from store.pit import PITStore

    as_of = as_of or date.today()
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT id, name, family FROM feature_registry WHERE model_eligible = TRUE"
        )).fetchall()
    meta = {int(r[0]): (str(r[1]), str(r[2])) for r in rows}
    eligible: dict[str, int] = {}
    for _name, family in meta.values():
        eligible[family] = eligible.get(family, 0) + 1
    reach: dict[str, list[int]] = {}
    if meta:
        matrix = PITStore(engine).get_feature_matrix(
            list(meta), start_date=as_of - timedelta(days=SIGNAL_WINDOW_DAYS), end_date=as_of,
            as_of_date=as_of, vintage_policy="LATEST_AS_OF",
        )
        for fid in getattr(matrix, "columns", []):
            name, family = meta.get(int(fid), (None, None))
            if name is None or matrix[fid].dropna().shape[0] < MIN_OBSERVATIONS:
                continue
            counts = reach.setdefault(family, [0, 0])
            counts[0] += 1
            polarity, _source = resolve_feature_polarity(name, family)
            counts[1] += int(polarity != 0)
    out = {family: FamilyReach(c[0], c[1]) for family, c in sorted(reach.items())}
    log.info("family_reach as of {d}: {r} (eligible {e})", d=as_of,
             r={f: (v.features, v.directional) for f, v in out.items()}, e=dict(sorted(eligible.items())))
    return FeatureCoverage(reach=out, eligible=dict(sorted(eligible.items())))


def family_reach(engine: Any, as_of: date | None = None) -> dict[str, FamilyReach]:
    """Readable and directional features per family now (:func:`family_coverage`'s ``reach``)."""
    return family_coverage(engine, as_of).reach
