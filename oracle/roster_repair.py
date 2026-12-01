"""Operator plans for repairing the Oracle's model roster (dry-run first).

Production on 2026-12-01 (read-only): all 305 active models were made by the
evolver, 303 of them with ``signal_families = []``; the 9 hand-built models
(``created_by = 'human'``) were inactive. Anik's decision: reactivate the
hand-built models that can vote, and give the evolver models real families
or retire them.

Activation of an Oracle model is the ``oracle_models.active`` flag (the
engine loads ``active IS TRUE``; ``ModelFactory.active_model_names`` admits on
it). There is no promotion path in code: ``oracle/model_evolver.py`` stages new
models inactive and says they are promoted "only by an operator after review".
These plans are that review, printed before anything is written.
(``governance/registry.py`` is a different lifecycle, for ``model_registry``.)

Two things decide whether a model can vote (``oracle/engine.py``):

* its families must give at least 3 readable signals and one directional one
  (:func:`oracle.model_families.model_fitness`);
* with ``GRID_SIGNAL_REGISTRY=1`` (production), the families are read only when
  the registry returns no row for the model's ``signal_sources``. A model whose
  sources reach any registry row (``trust_scorer`` alone has 3,060 neutral
  market-wide rows) never reads its families: it ties instead. The plans
  report that as ``families_shadowed_by`` and offer to clear the sources.

Pure functions here; ``scripts/oracle_reactivate_hand_built_models.py`` and
``scripts/oracle_backfill_model_families.py`` read the database and apply.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Iterable

from oracle.model_families import FamilyReach, derive_families, families_for_source, model_fitness

HAND_BUILT = "human"
#: Tickers whose registry rows the plans count (the forward cohort).
COHORT = ("SPY", "QQQ")


def parse_list(value: Any) -> list[str]:
    """A JSON list column as strings (``[]`` for NULL or anything else)."""
    if value is None:
        return []
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return []
        if isinstance(value, str):              # double-encoded
            return parse_list(value)
    return [str(v) for v in value] if isinstance(value, list) else []


@dataclass(frozen=True)
class RegistryReach:
    """Registry rows the model's sources reach now for the cohort: all, and directional."""

    rows: int
    directional: int


@dataclass
class ModelPlan:
    name: str
    action: str                      # "reactivate", "set_families", "retire", "skip"
    reason: str
    families_before: list[str]
    families_after: list[str]
    sources_before: list[str]
    sources_after: list[str]
    features: int = 0
    directional: int = 0
    families_shadowed_by: RegistryReach | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        out = {k: v for k, v in self.__dict__.items() if k != "families_shadowed_by"}
        shadow = self.families_shadowed_by
        out["families_shadowed_by"] = None if shadow is None else {"rows": shadow.rows,
                                                                    "directional": shadow.directional}
        return out


def _shadow(sources: list[str], registry: dict[str, RegistryReach]) -> RegistryReach | None:
    rows = sum(registry.get(s, RegistryReach(0, 0)).rows for s in sources)
    directional = sum(registry.get(s, RegistryReach(0, 0)).directional for s in sources)
    return RegistryReach(rows, directional) if rows else None


def plan_reactivation(
    models: Iterable[dict[str, Any]], reach: dict[str, FamilyReach],
    registry: dict[str, RegistryReach], *, clear_sources: bool = False,
) -> list[ModelPlan]:
    """Which inactive hand-built models to reactivate, and how.

    ``models``: rows with ``name``, ``active``, ``created_by``,
    ``signal_families``, ``signal_sources``. Only inactive hand-built models
    can be reactivated, and only when their families can vote. With
    ``clear_sources`` a reactivated model's ``signal_sources`` become ``[]`` so
    the engine reads its families (its votes are then exactly its families').
    """
    plans = []
    for row in models:
        name = str(row["name"])
        families = parse_list(row.get("signal_families"))
        sources = parse_list(row.get("signal_sources"))
        fit = model_fitness(families, reach)
        shadow = _shadow(sources, registry)
        base = dict(name=name, families_before=families, families_after=families,
                    sources_before=sources, sources_after=sources,
                    features=fit.features, directional=fit.directional)
        if row.get("created_by") != HAND_BUILT:
            plans.append(ModelPlan(action="skip", reason="not hand-built", **base))
        elif row.get("active") is True:
            plans.append(ModelPlan(action="skip", reason="already active", **base))
        elif not fit.can_vote:
            plans.append(ModelPlan(
                action="skip", reason=(f"families {families} give {fit.features} readable signal(s), "
                                       f"{fit.directional} directional: cannot vote"), **base))
        else:
            after = [] if clear_sources else sources
            plans.append(ModelPlan(
                action="reactivate", reason="families can vote", **{**base, "sources_after": after},
                families_shadowed_by=None if clear_sources else shadow))
    return plans


def plan_backfill(
    models: Iterable[dict[str, Any]], reach: dict[str, FamilyReach],
    registry: dict[str, RegistryReach], scored: dict[str, int],
    taken_signatures: Iterable[tuple[str, ...]] = (),
) -> list[ModelPlan]:
    """Families for active models that have none, or retirement.

    Each model's families are derived from its sources. A model whose derived
    families cannot vote is retired. Models that derive the same family set
    would vote identically whenever they read families (the evolver refuses
    such functional clones), so one keeps it (most scored predictions, then
    name) and the rest are retired, as is any model whose set already belongs
    to a model with families (``taken_signatures``).
    """
    taken = {tuple(sorted(sig)) for sig in taken_signatures if sig}
    candidates = []
    plans: list[ModelPlan] = []
    for row in models:
        name = str(row["name"])
        families = parse_list(row.get("signal_families"))
        sources = parse_list(row.get("signal_sources"))
        if families or row.get("active") is not True:
            continue
        derived = derive_families(sources, reach)
        fit = model_fitness(derived, reach)
        base = dict(name=name, families_before=families, sources_before=sources, sources_after=sources,
                    features=fit.features, directional=fit.directional,
                    families_shadowed_by=_shadow(sources, registry),
                    extra={"scored": int(scored.get(name, 0))})
        if not fit.can_vote:
            unread = sorted(s for s in sources if not families_for_source(s))
            plans.append(ModelPlan(
                action="retire", reason=(f"no readable families: sources measure {derived or 'none'} "
                                         f"({fit.features} readable, {fit.directional} directional)"),
                families_after=[], **{**base, "extra": {**base["extra"], "unmapped_sources": unread}}))
        else:
            candidates.append((tuple(derived), base))
    by_signature: dict[tuple[str, ...], list[dict[str, Any]]] = {}
    for sig, base in candidates:
        by_signature.setdefault(sig, []).append(base)
    for sig in sorted(by_signature):
        group = sorted(by_signature[sig], key=lambda b: (-b["extra"]["scored"], b["name"]))
        keeper = None if sig in taken else group[0]["name"]
        for base in group:
            if base["name"] == keeper:
                plans.append(ModelPlan(action="set_families", reason="families derived from its sources",
                                       families_after=list(sig), **base))
            else:
                owner = keeper or "an existing model with families"
                plans.append(ModelPlan(action="retire", reason=f"functional clone of {owner} on {list(sig)}",
                                       families_after=[], **base))
    return sorted(plans, key=lambda p: (p.action, p.name))


def summarize(plans: Iterable[ModelPlan]) -> dict[str, int]:
    out: dict[str, int] = {}
    for plan in plans:
        out[plan.action] = out.get(plan.action, 0) + 1
    return dict(sorted(out.items()))


# ── Plan identity ─────────────────────────────────────────────────────


def plan_digest(plans: Iterable[ModelPlan]) -> str:
    """SHA-256 of what a plan would write. ``--apply`` must quote the dry-run's digest."""
    import hashlib

    body = sorted(
        (p.name, p.action, p.families_after, p.sources_after)
        for p in plans if p.action != "skip"
    )
    return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()


# ── Reads (read-only) ─────────────────────────────────────────────────


def load_models(conn: Any) -> list[dict[str, Any]]:
    from sqlalchemy import text

    rows = conn.execute(text(
        "SELECT name, active, created_by, signal_families, signal_sources FROM oracle_models ORDER BY name"
    )).mappings().all()
    return [dict(r) for r in rows]


def registry_reach(conn: Any) -> dict[str, RegistryReach]:
    """Per source module: registry rows valid now for the cohort or market-wide, and how many are directional."""
    from sqlalchemy import text

    rows = conn.execute(text(
        "SELECT source_module, COUNT(*),"
        " COUNT(*) FILTER (WHERE direction IN ('bullish', 'bearish'))"
        " FROM signal_registry"
        " WHERE valid_from <= NOW() AND (valid_until IS NULL OR valid_until > NOW())"
        " AND (ticker = ANY(:cohort) OR ticker IS NULL OR ticker = '')"
        " GROUP BY source_module"
    ), {"cohort": list(COHORT)}).fetchall()
    return {str(r[0]): RegistryReach(int(r[1]), int(r[2])) for r in rows}


def scored_counts(conn: Any) -> dict[str, int]:
    """Scored, dedup-kept predictions per model (public cohort; the evolver's own population)."""
    from sqlalchemy import text

    from store.options_provenance import VISIBLE_ORACLE_PREDICTIONS

    rows = conn.execute(text(
        "SELECT p.model_name, COUNT(*) FROM " + VISIBLE_ORACLE_PREDICTIONS + " p"
        " WHERE p.verdict IN ('hit', 'miss', 'partial') AND p.dedup_keep = TRUE"
        " AND p.id NOT LIKE 'astrogrid:%' GROUP BY p.model_name"
    )).fetchall()
    return {str(r[0]): int(r[1]) for r in rows}


# ── Writes (operator, one transaction, all or nothing) ───────────────

AUDIT_NOTE_PREFIX = "operator:roster_repair:"


class PlanDrift(RuntimeError):
    """The roster changed between the plan and the write; nothing was written."""


def apply_plans(conn: Any, plans: Iterable[ModelPlan], *, kind: str, actions: set[str]) -> dict[str, int]:
    """Write the chosen actions of a plan on ``conn``'s transaction; raise :class:`PlanDrift` on any mismatch.

    Each statement repeats the plan's precondition in its ``WHERE``; a row that
    no longer matches changes nothing and raises, so the caller's transaction
    rolls back. One audit row in ``oracle_iterations`` records what changed and
    what each model had before.
    """
    from sqlalchemy import text

    statements = {
        "reactivate": (
            "UPDATE oracle_models SET active = TRUE, signal_sources = :src, last_updated = NOW()"
            " WHERE name = :n AND active IS FALSE AND created_by = 'human'"),
        # Empty families: NULL, [] or a double-encoded "[]".
        "set_families": (
            "UPDATE oracle_models SET signal_families = :fam, last_updated = NOW()"
            " WHERE name = :n AND active IS TRUE AND (signal_families IS NULL"
            " OR signal_families = '[]'::jsonb OR signal_families = '\"[]\"'::jsonb)"),
        "retire": "UPDATE oracle_models SET active = FALSE, last_updated = NOW() WHERE name = :n AND active IS TRUE",
    }
    done: dict[str, int] = {}
    changed = []
    for plan in plans:
        if plan.action not in actions:
            continue
        result = conn.execute(text(statements[plan.action]), {
            "n": plan.name, "src": json.dumps(plan.sources_after), "fam": json.dumps(plan.families_after)})
        if getattr(result, "rowcount", 0) != 1:
            raise PlanDrift(f"{plan.name}: {plan.action} matched {getattr(result, 'rowcount', 0)} rows")
        done[plan.action] = done.get(plan.action, 0) + 1
        changed.append({"name": plan.name, "action": plan.action,
                        "families_before": plan.families_before, "families_after": plan.families_after,
                        "sources_before": plan.sources_before, "sources_after": plan.sources_after})
    if changed:
        conn.execute(text(
            "INSERT INTO oracle_iterations (models_updated, predictions_scored, weight_changes, notes)"
            " VALUES (:k, 0, :wc, :note)"
        ), {"k": len(changed), "wc": json.dumps({"changed": changed}),
            "note": AUDIT_NOTE_PREFIX + kind + ":" + ",".join(sorted(done))})
    return done
