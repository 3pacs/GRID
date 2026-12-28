"""
GRID model governance registry.

Manages the model lifecycle state machine with enforced transition rules,
gate checks, and an append-only transition log. Ensures only one PRODUCTION
model per layer at any time.

One guarded path (#1308)
------------------------
Every state change (``transition()``, the demotion of the old PRODUCTION
model, ``flag_model()``, ``rollback()``) goes through ``_apply()`` inside one
database transaction that:

1. takes a per-layer advisory lock, so transitions in one layer run one at a
   time (two concurrent promotions cannot both read the same starting state);
2. reads the model row ``FOR UPDATE`` and checks the edge against
   ``_VALID_TRANSITIONS`` on that locked state;
3. runs the edge's gate, if it has one (``_GATED_EDGES``);
4. writes one row to ``model_registry_transitions`` (from, to, path,
   operator, reason, gate result, time, transaction);
5. updates the row with ``WHERE id = :id AND state = :current``.

Any refusal raises ``ValueError`` and rolls the whole transaction back, so a
rollback that cannot restore the predecessor does not retire the current
model either. In the database, ``model_registry_guard_state`` refuses a state
change that the same transaction did not log
(``migrations/versions/model_reg_transitions_20261222.py``).

Edges
-----
* CANDIDATE -> SHADOW -> STAGING -> PRODUCTION is the promotion path, each
  step gated (``validation.gates.GateChecker``).
* PRODUCTION -> SHADOW is the demotion: it happens only when another model
  in the same layer is promoted to PRODUCTION, never on its own.
* PRODUCTION -> FLAGGED is a flag (``flag_model()``, from monitoring, or an
  operator through ``transition()``).
* FLAGGED -> PRODUCTION reinstates a flagged model and takes the PRODUCTION
  gate again.
* Any state except RETIRED -> RETIRED. RETIRED is terminal.
* Rollback uses only these edges: the current model (PRODUCTION or FLAGGED)
  -> RETIRED, then its predecessor SHADOW -> STAGING -> PRODUCTION, each with
  its gate. A RETIRED predecessor cannot be restored.

What serves while a model is FLAGGED
------------------------------------
Nothing. A FLAGGED model does not serve, and nothing serves in its place:
``get_production_model(layer)`` returns None for the layer, with no fallback
to the flagged model or to its predecessor (the predecessor would be an
ungated promotion). Consumers take their no-model path; for example
``scripts/auto_regime.py`` answers regime UNKNOWN when the REGIME layer has
no PRODUCTION model. The layer serves again when an operator reinstates the
flagged model (FLAGGED -> PRODUCTION), promotes another model, or rolls back
to the predecessor; retiring the flagged model alone leaves the layer empty.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from validation.gates import GateChecker

STATES: tuple[str, ...] = ("CANDIDATE", "SHADOW", "STAGING", "PRODUCTION", "FLAGGED", "RETIRED")

# Valid state transitions: current_state -> allowed target states.
# The CHECK constraint model_registry_transitions_edge holds the same edges.
_VALID_TRANSITIONS: dict[str, set[str]] = {
    "CANDIDATE": {"SHADOW", "RETIRED"},
    "SHADOW": {"STAGING", "RETIRED"},
    "STAGING": {"PRODUCTION", "RETIRED"},
    "PRODUCTION": {"FLAGGED", "RETIRED", "SHADOW"},
    "FLAGGED": {"RETIRED", "PRODUCTION"},
    "RETIRED": set(),
}

# Edges that only one entry point may take: (from, to) -> path.
_RESTRICTED_EDGES: dict[tuple[str, str], str] = {
    ("PRODUCTION", "SHADOW"): "demotion",
}

# Edges that run a promotion gate (GateChecker.check_all_gates on the target).
_GATED_EDGES: frozenset[tuple[str, str]] = frozenset({
    ("CANDIDATE", "SHADOW"),
    ("SHADOW", "STAGING"),
    ("STAGING", "PRODUCTION"),
    ("FLAGGED", "PRODUCTION"),
})

#: What serves for a layer whose model is FLAGGED: nothing (see module docstring).
FLAGGED_SERVES: None = None

_PATHS: frozenset[str] = frozenset({"transition", "demotion", "flag", "rollback"})

_LAYER_LOCK_SQL = text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))")

_READ_LAYER_SQL = text("SELECT layer FROM model_registry WHERE id = :id")

_LOCK_MODEL_SQL = text(
    "SELECT state, layer, predecessor_id FROM model_registry WHERE id = :id FOR UPDATE"
)

_LOCK_OTHER_PRODUCTION_SQL = text(
    "SELECT id FROM model_registry "
    "WHERE layer = :layer AND state = 'PRODUCTION' AND id != :mid "
    "ORDER BY id FOR UPDATE"
)

_LOG_SQL = text(
    "INSERT INTO model_registry_transitions "
    "(model_id, from_state, to_state, path, operator, reason, gate_result, related_model_id) "
    "VALUES (:mid, :from_state, :to_state, :path, :operator, :reason, "
    "CAST(:gate_result AS JSONB), :related)"
)

_SET_PRODUCTION_SQL = text(
    "UPDATE model_registry "
    "SET state = 'PRODUCTION', updated_at = :now, promoted_at = :now, promoted_by = :operator "
    "WHERE id = :id AND state = :current RETURNING id"
)

_SET_RETIRED_SQL = text(
    "UPDATE model_registry "
    "SET state = 'RETIRED', updated_at = :now, retired_at = :now, retire_reason = :reason "
    "WHERE id = :id AND state = :current RETURNING id"
)

_SET_STATE_SQL = text(
    "UPDATE model_registry "
    "SET state = :state, updated_at = :now "
    "WHERE id = :id AND state = :current RETURNING id"
)


class TransitionConflict(ValueError):
    """The model's state changed between the guarded read and the write."""


def layer_lock_key(layer: str) -> str:
    """Advisory-lock key that serialises transitions within one layer."""
    return "grid.model_registry.layer:" + layer


class ModelRegistry:
    """Model lifecycle state machine with gate enforcement.

    Manages model transitions through CANDIDATE -> SHADOW -> STAGING ->
    PRODUCTION -> FLAGGED -> RETIRED, enforcing gate requirements at each
    promotion step and logging every change to ``model_registry_transitions``.

    Attributes:
        engine: SQLAlchemy engine for database operations.
        gate_checker: GateChecker for validating promotion requirements.
    """

    def __init__(self, db_engine: Engine) -> None:
        """Initialise the model registry.

        Parameters:
            db_engine: SQLAlchemy engine connected to the GRID database.
        """
        self.engine = db_engine
        self.gate_checker = GateChecker(db_engine)
        log.info("ModelRegistry initialised")

    # ------------------------------------------------------------------
    # The guarded path
    # ------------------------------------------------------------------

    def _lock_layer(self, conn: Connection, model_id: int) -> str:
        """Take the layer's transaction-scoped advisory lock; return the layer."""
        row = conn.execute(_READ_LAYER_SQL, {"id": model_id}).fetchone()
        if row is None:
            raise ValueError(f"Model {model_id} not found")
        layer = row[0]
        conn.execute(_LAYER_LOCK_SQL, {"key": layer_lock_key(layer)})
        return layer

    def _gate(self, model_id: int, current: str, new_state: str) -> dict[str, Any]:
        """Gate result for one edge; edges without a gate pass with ``gated`` False."""
        if (current, new_state) not in _GATED_EDGES:
            return {
                "passed": True,
                "gated": False,
                "details": [f"No gate on {current} -> {new_state}"],
            }
        result = self.gate_checker.check_all_gates(model_id, new_state)
        return {
            "passed": bool(result.get("passed")),
            "gated": True,
            "details": [str(d) for d in result.get("details", [])],
        }

    def _apply(
        self,
        conn: Connection,
        model_id: int,
        new_state: str,
        operator_id: str,
        reason: str,
        path: str,
        *,
        layer: str,
        related_model_id: int | None = None,
        required_from: frozenset[str] | None = None,
        required_message: str | None = None,
    ) -> str:
        """Apply one state change inside ``conn``'s transaction; return the old state.

        The caller holds the layer lock (``_lock_layer``). Raises ValueError,
        which rolls back the caller's transaction, on any refusal.
        """
        if path not in _PATHS:
            raise ValueError(f"Unknown transition path {path!r}")
        row = conn.execute(_LOCK_MODEL_SQL, {"id": model_id}).fetchone()
        if row is None:
            raise ValueError(f"Model {model_id} not found")
        current, row_layer = row[0], row[1]
        if row_layer != layer:
            raise TransitionConflict(
                f"Model {model_id} is in layer {row_layer}, not {layer}; retry"
            )

        if required_from is not None and current not in required_from:
            raise ValueError(
                required_message
                or f"Model {model_id} is in state {current}, expected one of {sorted(required_from)}"
            )

        allowed = _VALID_TRANSITIONS.get(current, set())
        if new_state not in allowed:
            raise ValueError(
                f"Invalid transition: {current} -> {new_state}. "
                f"Allowed transitions from {current}: {allowed}"
            )
        restricted = _RESTRICTED_EDGES.get((current, new_state))
        if restricted is not None and restricted != path:
            raise ValueError(
                f"Invalid transition: {current} -> {new_state} happens only as a {restricted} "
                f"(when another model in the layer is promoted to PRODUCTION)"
            )

        gate_result = self._gate(model_id, current, new_state)
        if not gate_result["passed"]:
            raise ValueError(
                f"Gate check failed for {current} -> {new_state}: {gate_result['details']}"
            )

        if new_state == "PRODUCTION":
            others = conn.execute(
                _LOCK_OTHER_PRODUCTION_SQL, {"layer": layer, "mid": model_id}
            ).fetchall()
            for other in others:
                log.info(
                    "Demoting existing PRODUCTION model {eid} to SHADOW", eid=other[0]
                )
                self._apply(
                    conn,
                    other[0],
                    "SHADOW",
                    operator_id,
                    f"Demoted: model {model_id} promoted to PRODUCTION in layer {layer}",
                    "demotion",
                    layer=layer,
                    related_model_id=model_id,
                    required_from=frozenset({"PRODUCTION"}),
                )

        conn.execute(
            _LOG_SQL,
            {
                "mid": model_id,
                "from_state": current,
                "to_state": new_state,
                "path": path,
                "operator": operator_id,
                "reason": reason,
                "gate_result": json.dumps(gate_result, sort_keys=True),
                "related": related_model_id,
            },
        )

        now = datetime.now(timezone.utc)
        params: dict[str, Any] = {"id": model_id, "current": current, "now": now}
        if new_state == "PRODUCTION":
            stmt = _SET_PRODUCTION_SQL
            params["operator"] = operator_id
        elif new_state == "RETIRED":
            stmt = _SET_RETIRED_SQL
            params["reason"] = reason
        else:
            stmt = _SET_STATE_SQL
            params["state"] = new_state
        if conn.execute(stmt, params).fetchone() is None:
            raise TransitionConflict(
                f"Model {model_id} left state {current} before {current} -> {new_state} was written"
            )

        log.info(
            "Transition logged — model={m}: {old} -> {new} (path={p}, operator={o})",
            m=model_id,
            old=current,
            new=new_state,
            p=path,
            o=operator_id,
        )
        return current

    # ------------------------------------------------------------------
    # Entry points
    # ------------------------------------------------------------------

    def transition(
        self,
        model_id: int,
        new_state: str,
        operator_id: str,
        reason: str | None = None,
    ) -> bool:
        """Transition a model to a new state through the guarded path.

        Validates the edge on the locked current state, checks its gate,
        demotes the layer's existing PRODUCTION model when promoting, and
        logs every change.

        Parameters:
            model_id: The model_registry.id to transition.
            new_state: The target state.
            operator_id: Identifier of the operator authorising the transition.
            reason: Optional reason for the transition.

        Returns:
            bool: True on successful transition.

        Raises:
            ValueError: If the transition is not allowed, gates fail, the
                        model is not found, or its state changed concurrently
                        (``TransitionConflict``).
        """
        log.info(
            "Transition requested — model={m}, target={t}, operator={o}",
            m=model_id,
            t=new_state,
            o=operator_id,
        )
        with self.engine.begin() as conn:
            layer = self._lock_layer(conn, model_id)
            self._apply(
                conn,
                model_id,
                new_state,
                operator_id,
                reason or "Operator decision",
                "transition",
                layer=layer,
            )
        return True

    def get_production_model(self, layer: str) -> dict[str, Any] | None:
        """Return the model that serves a layer: its PRODUCTION model, or None.

        A FLAGGED model does not serve and nothing replaces it (see the module
        docstring): while a layer's model is FLAGGED this returns None.

        Parameters:
            layer: Model layer ('REGIME', 'TACTICAL', or 'EXECUTION').

        Returns:
            dict: Model record, or None if no PRODUCTION model exists
                  for this layer.
        """
        with self.engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT * FROM model_registry "
                    "WHERE layer = :layer AND state = 'PRODUCTION'"
                ),
                {"layer": layer},
            ).fetchone()

        if row is None:
            log.info("No PRODUCTION model for layer {l}", l=layer)
            return None

        return dict(row._mapping)

    def flag_model(self, model_id: int, reason: str, operator_id: str = "monitoring") -> bool:
        """Flag a PRODUCTION model (automatic, from monitoring).

        The model stops serving; see the module docstring for what serves
        while it is FLAGGED.

        Parameters:
            model_id: The model_registry.id to flag.
            reason: Reason for flagging.
            operator_id: Who flagged it (defaults to ``monitoring``).

        Returns:
            bool: True on success.

        Raises:
            ValueError: If the model is not in PRODUCTION state.
        """
        log.warning("Flagging model {m}: {r}", m=model_id, r=reason)
        with self.engine.begin() as conn:
            layer = self._lock_layer(conn, model_id)
            self._apply(
                conn,
                model_id,
                "FLAGGED",
                operator_id,
                reason,
                "flag",
                layer=layer,
                required_from=frozenset({"PRODUCTION"}),
                required_message=f"Can only flag PRODUCTION models. Model {model_id} is not in PRODUCTION.",
            )
        log.warning("Model {m} flagged — reason: {r}", m=model_id, r=reason)
        return True

    def rollback(self, model_id: int, operator_id: str) -> bool:
        """Roll back a model: retire it and restore its predecessor to PRODUCTION.

        All in one transaction through the guarded path: the model
        (PRODUCTION or FLAGGED) -> RETIRED, then the predecessor
        SHADOW -> STAGING (if it is in SHADOW) -> PRODUCTION, each edge with
        its gate. If any step is refused, nothing changes.

        Parameters:
            model_id: The model to retire.
            operator_id: Operator authorising the rollback.

        Returns:
            bool: True on success.

        Raises:
            ValueError: If the model is not PRODUCTION or FLAGGED, has no
                        predecessor, the predecessor is not in the same layer
                        or not in SHADOW/STAGING, or a gate refuses.
        """
        log.info("Rollback requested — model={m}, operator={o}", m=model_id, o=operator_id)

        with self.engine.begin() as conn:
            layer = self._lock_layer(conn, model_id)
            model = conn.execute(_LOCK_MODEL_SQL, {"id": model_id}).fetchone()
            if model is None:
                raise ValueError(f"Model {model_id} not found")
            state, predecessor_id = model[0], model[2]
            if state not in ("PRODUCTION", "FLAGGED"):
                raise ValueError(
                    f"Can only roll back a PRODUCTION or FLAGGED model; model {model_id} is {state}"
                )
            if predecessor_id is None:
                raise ValueError(f"Model {model_id} has no predecessor — cannot rollback")

            pred = conn.execute(_LOCK_MODEL_SQL, {"id": predecessor_id}).fetchone()
            if pred is None:
                raise ValueError(f"Predecessor {predecessor_id} of model {model_id} not found")
            pred_state, pred_layer = pred[0], pred[1]
            if pred_layer != layer:
                raise ValueError(
                    f"Predecessor {predecessor_id} is in layer {pred_layer}, not {layer}"
                )
            if pred_state not in ("SHADOW", "STAGING"):
                raise ValueError(
                    f"Predecessor {predecessor_id} is {pred_state}; rollback restores only a "
                    f"SHADOW or STAGING predecessor"
                )

            self._apply(
                conn, model_id, "RETIRED", operator_id,
                f"Rollback: retired, predecessor {predecessor_id} restored",
                "rollback", layer=layer, related_model_id=predecessor_id,
            )
            if pred_state == "SHADOW":
                self._apply(
                    conn, predecessor_id, "STAGING", operator_id,
                    f"Rollback of model {model_id}",
                    "rollback", layer=layer, related_model_id=model_id,
                )
            self._apply(
                conn, predecessor_id, "PRODUCTION", operator_id,
                f"Rollback of model {model_id}",
                "rollback", layer=layer, related_model_id=model_id,
            )

        log.info(
            "Rollback complete — model {m} retired, predecessor {p} promoted",
            m=model_id,
            p=predecessor_id,
        )
        return True

    def transition_history(self, model_id: int) -> list[dict[str, Any]]:
        """Return a model's logged transitions, oldest first."""
        with self.engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT id, model_id, from_state, to_state, path, operator, reason, "
                    "gate_result, related_model_id, transitioned_at, recorded_at, backfilled "
                    "FROM model_registry_transitions WHERE model_id = :mid ORDER BY id"
                ),
                {"mid": model_id},
            ).fetchall()
        return [dict(r._mapping) for r in rows]


if __name__ == "__main__":
    from db import get_engine

    registry = ModelRegistry(db_engine=get_engine())

    for layer in ("REGIME", "TACTICAL", "EXECUTION"):
        prod = registry.get_production_model(layer)
        if prod:
            print(f"  {layer}: {prod['name']} v{prod['version']}")
        else:
            print(f"  {layer}: (none)")
