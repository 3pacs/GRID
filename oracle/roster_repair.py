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
    before: dict[str, Any]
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


def before_image(row: dict[str, Any]) -> dict[str, Any]:
    """Keep raw JSONB text: SQL NULL, JSON null, [] and a JSON string differ."""
    return {key: row[key] for key in (
        "version", "active", "created_by", "families_json", "sources_json")}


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
        base = dict(name=name, before=before_image(row), families_before=families, families_after=families,
                    sources_before=sources, sources_after=sources,
                    features=fit.features, directional=fit.directional)
        if row.get("created_by") != HAND_BUILT:
            plans.append(ModelPlan(action="skip", reason="not hand-built", **base))
        elif row.get("active") is not False:
            plans.append(ModelPlan(action="skip", reason="already active" if row.get("active") else "unknown activation", **base))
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
) -> list[ModelPlan]:
    """Only additive repairs to evolver rows. No automatic retirement.

    Reach is a current observation, not a completeness proof; two models
    sharing fallback families may use different registry votes or parameters.
    Neither an empty mapping nor a duplicate signature proves obsolescence.
    """
    plans: list[ModelPlan] = []
    for row in models:
        families = parse_list(row["signal_families"])
        sources = parse_list(row["signal_sources"])
        if families or row["active"] is not True:
            continue
        name = row["name"]
        mapped = sorted({family for src in sources for family in families_for_source(src)})
        derived = derive_families(sources, reach)
        fit = model_fitness(derived, reach)
        reason = "families derived from its sources"
        action = "set_families"
        # Only touch an actual NULL/empty array (including legacy string "[]"),
        # never a malformed value that parse_list happens to read as empty.
        raw = row["families_json"]
        if not str(row["created_by"]).startswith("evolver:"):
            action, reason = "skip", "not an evolver model"
        elif raw is not None and json.loads(raw) not in ([], "[]"):
            action, reason = "skip", "invalid or unsupported family representation"
        elif not mapped:
            action, reason = "skip", "no supported source mapping; retirement not authorized"
        elif not reach or any(family not in reach for family in mapped):
            action, reason = "skip", "family coverage unavailable or incomplete"
        elif not fit.can_vote:
            action, reason = "skip", "no demonstrated readable fallback; retirement not authorized"
        plans.append(ModelPlan(name=name, before=before_image(row), action=action, reason=reason,
                               families_before=families, families_after=derived if action != "skip" else families,
                               sources_before=sources, sources_after=sources, features=fit.features,
                               directional=fit.directional, families_shadowed_by=_shadow(sources, registry),
                               extra={"scored": int(scored.get(name, 0))}))
    return sorted(plans, key=lambda p: (p.action, p.name))


def summarize(plans: Iterable[ModelPlan]) -> dict[str, int]:
    out: dict[str, int] = {}
    for plan in plans:
        out[plan.action] = out.get(plan.action, 0) + 1
    return dict(sorted(out.items()))


# ── Plan identity ─────────────────────────────────────────────────────


def plan_digest(plans: Iterable[ModelPlan], *, kind: str, actions: set[str], max_changes: int) -> str:
    """Versioned authorization for this mode, selection, cap and complete plan."""
    import hashlib

    body = {"version": 2, "kind": kind, "actions": sorted(actions), "max_changes": max_changes,
            "plans": [p.to_dict() for p in sorted(plans, key=lambda p: p.name)]}
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


# ── Reads (read-only) ─────────────────────────────────────────────────


def load_models(conn: Any) -> list[dict[str, Any]]:
    from sqlalchemy import text

    rows = conn.execute(text(
        "SELECT name, version, active, created_by, signal_families, signal_sources, signal_families::text AS families_json, signal_sources::text AS sources_json FROM oracle_models ORDER BY name"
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


def apply_plans(conn: Any, plans: Iterable[ModelPlan], *, kind: str, actions: set[str],
                max_changes: int, approved_digest: str) -> dict[str, int]:
    """Write the chosen actions of a plan on ``conn``'s transaction; raise :class:`PlanDrift` on any mismatch.

    Each statement repeats the plan's precondition in its ``WHERE``; a row that
    no longer matches changes nothing and raises, so the caller's transaction
    rolls back. One audit row in ``oracle_iterations`` records what changed and
    what each model had before.
    """
    from sqlalchemy import text

    plans = list(plans)
    allowed = {"backfill": {"set_families"}, "deactivate": {"retire"}, "reactivate": {"reactivate"}}
    if actions != allowed.get(kind) or max_changes < 0:
        raise PlanDrift("invalid action selection or cap")
    if approved_digest != plan_digest(plans, kind=kind, actions=actions, max_changes=max_changes):
        raise PlanDrift("authorization does not match this complete plan")
    chosen = [plan for plan in plans if plan.action in actions]
    if len(chosen) > max_changes or len({p.name for p in chosen}) != len(chosen):
        raise PlanDrift("write cap exceeded or duplicate target")
    cas = (" WHERE name = :n AND version IS NOT DISTINCT FROM :old_version"
           " AND active IS NOT DISTINCT FROM :old_active AND created_by IS NOT DISTINCT FROM :old_creator"
           " AND signal_families IS NOT DISTINCT FROM CAST(:old_families AS jsonb)"
           " AND signal_sources IS NOT DISTINCT FROM CAST(:old_sources AS jsonb)")
    statements = {
        "reactivate": "UPDATE oracle_models SET active = TRUE, signal_sources = CAST(:src AS jsonb), last_updated = NOW()",
        "set_families": "UPDATE oracle_models SET signal_families = CAST(:fam AS jsonb), last_updated = NOW()",
        "retire": "UPDATE oracle_models SET active = FALSE, last_updated = NOW()",
    }
    done: dict[str, int] = {}
    changed = []
    for plan in plans:
        if plan.action not in actions:
            continue
        result = conn.execute(text(statements[plan.action] + cas), {
            "n": plan.name, "old_version": plan.before["version"], "old_active": plan.before["active"],
            "old_creator": plan.before["created_by"], "old_families": plan.before["families_json"],
            "old_sources": plan.before["sources_json"],
            "src": (plan.before["sources_json"] if plan.sources_after == plan.sources_before
                    else json.dumps(plan.sources_after)), "fam": json.dumps(plan.families_after)})
        if getattr(result, "rowcount", 0) != 1:
            raise PlanDrift(f"{plan.name}: {plan.action} matched {getattr(result, 'rowcount', 0)} rows")
        done[plan.action] = done.get(plan.action, 0) + 1
        changed.append({"before": plan.before, "name": plan.name, "action": plan.action,
                        "families_before": plan.families_before, "families_after": plan.families_after,
                        "sources_before": plan.sources_before, "sources_after": plan.sources_after})
    if changed:
        conn.execute(text(
            "INSERT INTO oracle_iterations (models_updated, predictions_scored, weight_changes, notes)"
            " VALUES (:k, 0, :wc, :note)"
        ), {"k": len(changed), "wc": json.dumps({"changed": changed, "plan_sha": approved_digest, "max_changes": max_changes}),
            "note": AUDIT_NOTE_PREFIX + kind + ":" + ",".join(sorted(done))})
    return done
