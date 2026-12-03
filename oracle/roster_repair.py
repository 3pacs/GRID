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

What an apply may do (Codex hold 6138644952 on #1542):

* **It writes the reviewed plan or nothing.** The digest an apply must quote
  covers the run's kind, the selected actions, their caps, and every model in
  the plan with its full before-image (identity, active flag, families,
  sources, filters) and the values it would get. In the write transaction the
  rows are locked (``FOR UPDATE``) and compared with that before-image; any
  difference raises :class:`PlanDrift` and the transaction rolls back.
* **Missing coverage never becomes retirement.** A model whose families cannot
  vote is retired only when that is structural: its sources measure nothing
  (no mapping), or every family they map to has all its eligible features
  readable now, or has none registered. A family with eligible features that
  are not readable now is *unknown*, and the model is ``blocked``. With no
  coverage at all, every such model is blocked. The writer re-checks each
  retirement's recorded basis and refuses one without it.
* **Dedup only on identical engine inputs.** Two models vote in the same
  direction on every ticker only when the engine gives them the same signals:
  the same registry subscriptions (``signal_sources`` and ``signal_filters``,
  read first) and the same families (read when the registry has nothing). A
  model is retired as a clone only when another keeps exactly those inputs.
  Equal family sets alone are not enough.

Pure planning here; ``scripts/oracle_reactivate_hand_built_models.py`` and
``scripts/oracle_backfill_model_families.py`` read the database and apply.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Iterable

from oracle.model_families import (
    MIN_SIGNALS,
    FamilyReach,
    FeatureCoverage,
    derive_families,
    families_for_source,
    model_fitness,
)

HAND_BUILT = "human"
#: Tickers whose registry rows the plans count (the forward cohort).
COHORT = ("SPY", "QQQ")
#: Actions each kind of run may write.
KIND_ACTIONS: dict[str, frozenset[str]] = {
    "reactivate": frozenset({"reactivate"}),
    "deactivate": frozenset({"retire"}),
    "backfill": frozenset({"set_families", "retire"}),
}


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


def parse_filters(value: Any) -> dict[str, Any]:
    """``signal_filters`` as a dict (``{}`` for NULL or anything else)."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
        if isinstance(value, str):
            return parse_filters(value)
    return dict(value) if isinstance(value, dict) else {}


@dataclass(frozen=True)
class RowImage:
    """One ``oracle_models`` row as the plan saw it; compared again inside the write."""

    name: str
    active: bool | None
    created_by: str | None
    families: tuple[str, ...]
    sources: tuple[str, ...]
    filters: str                    # canonical JSON of signal_filters

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "RowImage":
        active = row.get("active")
        return cls(
            name=str(row["name"]),
            active=None if active is None else bool(active),
            created_by=None if row.get("created_by") is None else str(row.get("created_by")),
            families=tuple(parse_list(row.get("signal_families"))),
            sources=tuple(parse_list(row.get("signal_sources"))),
            filters=json.dumps(parse_filters(row.get("signal_filters")), sort_keys=True),
        )

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "active": self.active, "created_by": self.created_by,
                "families": list(self.families), "sources": list(self.sources),
                "filters": json.loads(self.filters)}


def engine_inputs(families: Iterable[str], sources: Iterable[str], filters: str) -> tuple:
    """What decides a model's vote direction in ``OracleEngine._oracle_one_ticker``.

    The registry rows its ``signal_sources`` reach (``signal_filters`` can drop
    some), else its ``signal_families``. Weight and calibration change
    confidence, not direction. Two models with equal inputs vote alike on
    every ticker; equal families alone do not show that.
    """
    return (tuple(sorted(set(families))), tuple(sorted(set(sources))), filters)


@dataclass(frozen=True)
class RegistryReach:
    """Registry rows the model's sources reach now for the cohort: all, and directional."""

    rows: int
    directional: int


@dataclass
class ModelPlan:
    name: str
    action: str                      # "reactivate", "set_families", "retire", "skip", "blocked"
    reason: str
    before: RowImage
    families_after: list[str]
    sources_after: list[str]
    active_after: bool | None
    features: int = 0
    directional: int = 0
    families_shadowed_by: RegistryReach | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def families_before(self) -> list[str]:
        return list(self.before.families)

    @property
    def sources_before(self) -> list[str]:
        return list(self.before.sources)

    def to_dict(self) -> dict[str, Any]:
        shadow = self.families_shadowed_by
        return {
            "name": self.name, "action": self.action, "reason": self.reason,
            "before": self.before.to_dict(),
            "after": {"active": self.active_after, "families": list(self.families_after),
                      "sources": list(self.sources_after)},
            "features": self.features, "directional": self.directional,
            "families_shadowed_by": None if shadow is None else {"rows": shadow.rows,
                                                                 "directional": shadow.directional},
            "extra": self.extra,
        }


def _shadow(sources: Iterable[str], registry: dict[str, RegistryReach]) -> RegistryReach | None:
    sources = list(sources)
    rows = sum(registry.get(s, RegistryReach(0, 0)).rows for s in sources)
    directional = sum(registry.get(s, RegistryReach(0, 0)).directional for s in sources)
    return RegistryReach(rows, directional) if rows else None


def _unchanged(before: RowImage, action: str, reason: str, **kw: Any) -> ModelPlan:
    return ModelPlan(name=before.name, action=action, reason=reason, before=before,
                     families_after=list(before.families), sources_after=list(before.sources),
                     active_after=before.active, **kw)


def plan_reactivation(
    models: Iterable[dict[str, Any]], reach: dict[str, FamilyReach],
    registry: dict[str, RegistryReach], *, clear_sources: bool = False,
) -> list[ModelPlan]:
    """Which inactive hand-built models to reactivate, and how.

    ``models``: ``oracle_models`` rows. Only inactive hand-built models can be
    reactivated, and only when their families can vote. With
    ``clear_sources`` a reactivated model's ``signal_sources`` become ``[]`` so
    the engine reads its families (its votes are then exactly its families').
    """
    plans = []
    for row in models:
        before = RowImage.from_row(row)
        fit = model_fitness(before.families, reach)
        shadow = _shadow(before.sources, registry)
        kw = dict(features=fit.features, directional=fit.directional)
        if before.created_by != HAND_BUILT:
            plans.append(_unchanged(before, "skip", "not hand-built", **kw))
        elif before.active is not False:
            plans.append(_unchanged(before, "skip", "already active" if before.active else
                                    "admission unknown (active is NULL)", **kw))
        elif not fit.can_vote:
            plans.append(_unchanged(before, "skip", (
                f"families {list(before.families)} give {fit.features} readable signal(s), "
                f"{fit.directional} directional: cannot vote"), **kw))
        else:
            plans.append(ModelPlan(
                name=before.name, action="reactivate", reason="families can vote", before=before,
                families_after=list(before.families),
                sources_after=[] if clear_sources else list(before.sources), active_after=True,
                families_shadowed_by=None if clear_sources else shadow, **kw))
    return plans


def plan_deactivation(models: Iterable[dict[str, Any]], names: Iterable[str]) -> list[ModelPlan]:
    """Rollback of a reactivation: the named hand-built models, if active, go inactive."""
    wanted = set(names)
    plans = []
    for row in models:
        before = RowImage.from_row(row)
        if before.name not in wanted:
            continue
        if before.created_by != HAND_BUILT:
            plans.append(_unchanged(before, "skip", "not hand-built"))
        elif before.active is not True:
            plans.append(_unchanged(before, "skip", "already inactive"))
        else:
            plan = _unchanged(before, "retire", "operator rollback", extra={"basis": "operator_rollback"})
            plan.active_after = False
            plans.append(plan)
    return plans


def plan_backfill(
    models: Iterable[dict[str, Any]], coverage: FeatureCoverage,
    registry: dict[str, RegistryReach], scored: dict[str, int],
) -> list[ModelPlan]:
    """Families for active models that have none, retirement, or ``blocked``.

    * Families derived from the sources can vote -> ``set_families``, unless
      another model has the same engine inputs (:func:`engine_inputs`): then
      one keeps them (an existing model with families, else the most scored,
      then name) and the others retire as clones.
    * They cannot vote -> ``retire`` only when that is structural (see the
      module docstring); otherwise ``blocked``, which nothing writes.
    """
    rows = [dict(r) for r in models]
    held: dict[tuple, list[RowImage]] = {}
    for row in rows:
        image = RowImage.from_row(row)
        if image.active is True and image.families:
            key = engine_inputs(image.families, image.sources, image.filters)
            held.setdefault(key, []).append(image)
    reach = coverage.reach
    plans: list[ModelPlan] = []
    candidates: dict[tuple, list[dict[str, Any]]] = {}
    for row in rows:
        before = RowImage.from_row(row)
        if before.families or before.active is not True:
            continue
        mapped = sorted({f for s in before.sources for f in families_for_source(s)})
        derived = derive_families(before.sources, reach)
        fit = model_fitness(derived, reach)
        shadow = _shadow(before.sources, registry)
        kw = dict(features=fit.features, directional=fit.directional, families_shadowed_by=shadow)
        extra = {"scored": int(scored.get(before.name, 0)), "registry_backed": shadow is not None}
        if fit.can_vote:
            key = engine_inputs(derived, before.sources, before.filters)
            candidates.setdefault(key, []).append(dict(before=before, derived=derived, kw=kw, extra=extra))
            continue
        status = {f: coverage.status(f) for f in mapped}
        unmapped = sorted(s for s in before.sources if not families_for_source(s))
        extra.update(mapped_family_status=status, unmapped_sources=unmapped,
                     coverage_complete=coverage.complete)
        if not coverage.complete:
            plans.append(_unchanged(before, "blocked", (
                "feature coverage unavailable (no eligible or no readable features): "
                "cannot tell an unsupported source from missing data"), extra=extra, **kw))
        elif any(v == "partial" for v in status.values()):
            partial = sorted(f for f, v in status.items() if v == "partial")
            detail = ", ".join(f"{f} {reach.get(f, FamilyReach(0, 0)).features}/{coverage.eligible.get(f, 0)}"
                               for f in partial)
            plans.append(_unchanged(before, "blocked", (
                f"availability unknown: {detail} eligible features readable now"), extra=extra, **kw))
        else:
            plan = _unchanged(before, "retire", (
                f"cannot vote, structurally: sources map to {status or 'no family'} "
                f"({fit.features} readable, {fit.directional} directional)"),
                extra={**extra, "basis": "unsupported"}, **kw)
            plan.active_after = False
            plans.append(plan)
    for key in sorted(candidates):
        group = sorted(candidates[key], key=lambda c: (-c["extra"]["scored"], c["before"].name))
        holders = sorted(held.get(key, []), key=lambda h: h.name)
        keeper = holders[0].name if holders else group[0]["before"].name
        for c in group:
            before, derived = c["before"], c["derived"]
            if before.name == keeper:
                plans.append(ModelPlan(
                    name=before.name, action="set_families", reason="families derived from its sources",
                    before=before, families_after=list(derived), sources_after=list(before.sources),
                    active_after=True, extra=c["extra"], **c["kw"]))
                continue
            extra = {**c["extra"], "basis": "clone", "keeper": keeper, "derived": list(derived)}
            if holders:
                extra["keeper_before"] = holders[0].to_dict()
            plan = _unchanged(before, "retire", (
                f"same engine inputs as {keeper} (families {list(derived)}, same sources and filters)"),
                extra=extra, **c["kw"])
            plan.active_after = False
            plans.append(plan)
    return sorted(plans, key=lambda p: (p.action, p.name))


def summarize(plans: Iterable[ModelPlan]) -> dict[str, int]:
    out: dict[str, int] = {}
    for plan in plans:
        out[plan.action] = out.get(plan.action, 0) + 1
    return dict(sorted(out.items()))


# ── Plan identity ─────────────────────────────────────────────────────


def plan_digest(plans: Iterable[ModelPlan], *, kind: str, actions: Iterable[str],
                caps: dict[str, int | None]) -> str:
    """SHA-256 of the whole reviewed plan. ``--apply`` must quote the dry run's digest.

    Binds the kind of run, the selected actions and their caps, and every model
    in the plan (skipped and blocked ones too) with its before-image and the
    values it would get.
    """
    selected = sorted(set(actions))
    body = {
        "kind": kind,
        "actions": selected,
        "caps": {a: caps.get(a) for a in selected},
        "plans": sorted((p.to_dict() for p in plans), key=lambda d: (d["name"], d["action"])),
    }
    return hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()


# ── Reads (read-only) ─────────────────────────────────────────────────

def load_models(conn: Any) -> list[dict[str, Any]]:
    from sqlalchemy import text

    rows = conn.execute(text(
        "SELECT name, active, created_by, signal_families, signal_sources, signal_filters"
        " FROM oracle_models ORDER BY name")).mappings().all()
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


class PlanRefused(RuntimeError):
    """The plan or the selection is not one the writer accepts; nothing was written."""


_STATEMENTS = {
    "reactivate": (
        "UPDATE oracle_models SET active = TRUE, signal_sources = CAST(:src AS jsonb), last_updated = NOW()"
        " WHERE name = :n AND active IS FALSE AND created_by = 'human'"),
    "set_families": (
        "UPDATE oracle_models SET signal_families = CAST(:fam AS jsonb), last_updated = NOW()"
        " WHERE name = :n AND active IS TRUE"),
    "retire": "UPDATE oracle_models SET active = FALSE, last_updated = NOW() WHERE name = :n AND active IS TRUE",
}


def _check_basis(plan: ModelPlan, kind: str, selected: list[ModelPlan]) -> None:
    """Refuse a write the plan does not justify on its own record."""
    b = plan.before
    fail = None
    basis = plan.extra.get("basis")
    if kind == "reactivate":
        if not (b.created_by == HAND_BUILT and b.active is False and plan.active_after is True):
            fail = "reactivate needs an inactive hand-built model"
    elif kind == "deactivate":
        if not (basis == "operator_rollback" and b.created_by == HAND_BUILT and b.active is True):
            fail = "deactivate needs an active hand-built model named for rollback"
    elif plan.action == "set_families":
        if not (b.active is True and not b.families and plan.families_after and plan.features >= MIN_SIGNALS
                and plan.directional > 0):
            fail = "set_families needs an active model without families and families that can vote"
    elif plan.action == "retire":
        if not (b.active is True and not b.families):
            fail = "backfill retires only active models without families"
        elif basis == "unsupported":
            status = plan.extra.get("mapped_family_status")
            if plan.extra.get("coverage_complete") is not True or not isinstance(status, dict) \
                    or any(v not in ("unsupported", "complete") for v in status.values()):
                fail = "retirement without complete feature coverage"
        elif basis == "clone":
            keeper = plan.extra.get("keeper")
            kept_here = any(p.name == keeper and p.action == "set_families"
                            and p.families_after == plan.extra.get("derived") for p in selected)
            if not keeper or not (kept_here or plan.extra.get("keeper_before")):
                fail = f"clone of {keeper!r} whose keeper is not written in this transaction or bound"
        else:
            fail = f"retirement without a recorded basis ({basis!r})"
    if fail:
        raise PlanRefused(f"{plan.name}: {fail}")


def apply_plans(
    conn: Any, plans: Iterable[ModelPlan], *, kind: str, actions: set[str],
    caps: dict[str, int | None], plan_sha: str | None = None,
) -> dict[str, int]:
    """Write the selected actions of a reviewed plan on ``conn``'s transaction.

    Refuses (:class:`PlanRefused`) an unknown kind or action, a selected action
    without a cap or over it, and any write whose recorded basis does not
    justify it. Then locks every row it will write (and every keeper it relies
    on) with ``FOR UPDATE`` and compares it with the plan's before-image: any
    difference raises :class:`PlanDrift`. Raising inside the caller's
    ``engine.begin()`` rolls the whole write back. One audit row in
    ``oracle_iterations`` records each model's before and after.
    """
    from sqlalchemy import text

    plans = list(plans)
    allowed = KIND_ACTIONS.get(kind)
    actions = set(actions)
    if allowed is None or not actions or not actions <= allowed:
        raise PlanRefused(f"kind {kind!r} cannot write {sorted(actions)}")
    selected = [p for p in plans if p.action in actions]
    for action in sorted(actions):
        cap = caps.get(action)
        count = sum(1 for p in selected if p.action == action)
        if cap is None or cap < 0:
            raise PlanRefused(f"{action}: no cap given")
        if count > cap:
            raise PlanRefused(f"{action}: {count} writes exceed the cap of {cap}")
    for plan in selected:
        _check_basis(plan, kind, selected)
    if not selected:
        return {}

    keepers = {p.extra["keeper_before"]["name"]: p.extra["keeper_before"]
               for p in selected if isinstance(p.extra.get("keeper_before"), dict)}
    names = sorted({p.name for p in selected} | set(keepers))
    locked = conn.execute(text(
        "SELECT name, active, created_by, signal_families, signal_sources, signal_filters"
        " FROM oracle_models WHERE name = ANY(:names) ORDER BY name FOR UPDATE"
    ), {"names": names}).mappings().all()
    current = {str(r["name"]): RowImage.from_row(dict(r)) for r in locked}
    for plan in selected:
        if current.get(plan.name) != plan.before:
            now = current.get(plan.name)
            raise PlanDrift(f"{plan.name}: row is {now.to_dict() if now else 'missing'}, "
                            f"plan expected {plan.before.to_dict()}")
    for name, image in keepers.items():
        now = current.get(name)
        if now is None or now.to_dict() != image:
            raise PlanDrift(f"{name}: keeper is {now.to_dict() if now else 'missing'}, plan expected {image}")

    done: dict[str, int] = {}
    changed = []
    for plan in selected:
        result = conn.execute(text(_STATEMENTS[plan.action]), {
            "n": plan.name, "src": json.dumps(plan.sources_after), "fam": json.dumps(plan.families_after)})
        if getattr(result, "rowcount", 0) != 1:
            raise PlanDrift(f"{plan.name}: {plan.action} matched {getattr(result, 'rowcount', 0)} rows")
        done[plan.action] = done.get(plan.action, 0) + 1
        changed.append({"name": plan.name, "action": plan.action, "basis": plan.extra.get("basis"),
                        "before": plan.before.to_dict(),
                        "after": {"active": plan.active_after, "families": plan.families_after,
                                  "sources": plan.sources_after}})
    conn.execute(text(
        "INSERT INTO oracle_iterations (models_updated, predictions_scored, weight_changes, notes)"
        " VALUES (:k, 0, CAST(:wc AS jsonb), :note)"
    ), {"k": len(changed), "wc": json.dumps({"plan_sha": plan_sha, "caps": caps, "changed": changed}),
        "note": AUDIT_NOTE_PREFIX + kind + ":" + ",".join(sorted(done))})
    return done
