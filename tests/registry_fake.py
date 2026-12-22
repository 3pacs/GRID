"""In-memory stand-in for the SQL that governance/registry.py runs.

It answers each statement ``ModelRegistry`` issues, keeps
``model_registry_transitions`` as a list, rolls back a ``begin()`` block that
raises, and refuses a state change that the same transaction did not log (the
``model_registry_guard_state`` trigger). Unit tests use it to check the guarded
path without PostgreSQL; ``tests/test_model_registry_transitions_pg.py``
proves the same behaviour on a real database.
"""

from __future__ import annotations

import copy
import re
from contextlib import contextmanager
from typing import Any, Callable, Iterator


class _Row(tuple):
    """A tuple row that also offers ``_mapping`` like SQLAlchemy's Row."""

    def __new__(cls, values: tuple, mapping: dict[str, Any]):
        row = super().__new__(cls, values)
        row._mapping = mapping
        return row


class _Result:
    def __init__(self, rows: list[_Row]):
        self._rows = rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class FakeRegistryDB:
    """Engine-like object holding model_registry rows and the transition log."""

    def __init__(self, models: list[dict[str, Any]] | None = None):
        self.models: dict[int, dict[str, Any]] = {}
        self.log: list[dict[str, Any]] = []
        self.locks: list[str] = []
        self.statements: list[str] = []
        # Called after the FOR UPDATE read of a model, to simulate a concurrent writer.
        self.after_lock_hook: Callable[[int], None] | None = None
        self._txn: int = 0
        for m in models or []:
            self.add(**m)

    def add(self, id: int, state: str, layer: str = "REGIME", predecessor_id: int | None = None,
            name: str | None = None) -> None:
        self.models[id] = {
            "id": id, "state": state, "layer": layer, "predecessor_id": predecessor_id,
            "name": name or f"model-{id}", "version": "1", "promoted_at": None, "promoted_by": None,
            "retired_at": None, "retire_reason": None, "updated_at": None,
        }

    def state(self, model_id: int) -> str:
        return self.models[model_id]["state"]

    # -- engine API --------------------------------------------------------

    @contextmanager
    def begin(self) -> Iterator["_FakeConn"]:
        snapshot = (copy.deepcopy(self.models), list(self.log))
        self._txn += 1
        try:
            yield _FakeConn(self, self._txn)
        except BaseException:
            self.models, self.log = snapshot
            raise

    @contextmanager
    def connect(self) -> Iterator["_FakeConn"]:
        yield _FakeConn(self, None)


class _FakeConn:
    def __init__(self, db: FakeRegistryDB, txn: int | None):
        self.db = db
        self.txn = txn

    def execute(self, clause: Any, params: dict[str, Any] | None = None) -> _Result:
        sql = re.sub(r"\s+", " ", str(clause)).strip()
        p = params or {}
        db = self.db
        db.statements.append(sql)

        if "pg_advisory_xact_lock" in sql:
            db.locks.append(p["key"])
            return _Result([])

        if sql.startswith("SELECT layer FROM model_registry WHERE id"):
            m = db.models.get(p["id"])
            return _Result([] if m is None else [_Row((m["layer"],), {"layer": m["layer"]})])

        if sql.startswith("SELECT state, layer, predecessor_id FROM model_registry") and "FOR UPDATE" in sql:
            m = db.models.get(p["id"])
            if m is None:
                return _Result([])
            row = _Row((m["state"], m["layer"], m["predecessor_id"]), dict(m))
            if db.after_lock_hook is not None:
                db.after_lock_hook(p["id"])
            return _Result([row])

        if sql.startswith("SELECT id FROM model_registry WHERE layer = :layer AND state = 'PRODUCTION'"):
            ids = sorted(i for i, m in db.models.items()
                         if m["layer"] == p["layer"] and m["state"] == "PRODUCTION" and i != p["mid"])
            return _Result([_Row((i,), {"id": i}) for i in ids])

        if sql.startswith("SELECT * FROM model_registry WHERE layer = :layer AND state = 'PRODUCTION'"):
            rows = [m for m in db.models.values() if m["layer"] == p["layer"] and m["state"] == "PRODUCTION"]
            return _Result([_Row(tuple(m.values()), dict(m)) for m in rows])

        if sql.startswith("INSERT INTO model_registry_transitions"):
            if self.txn is None:
                raise AssertionError("transition logged outside a transaction")
            db.log.append({
                "model_id": p["mid"], "from_state": p["from_state"], "to_state": p["to_state"],
                "path": p["path"], "operator": p["operator"], "reason": p["reason"],
                "gate_result": p["gate_result"], "related_model_id": p["related"], "txn": self.txn,
            })
            return _Result([])

        if sql.startswith("UPDATE model_registry SET state"):
            if self.txn is None:
                raise AssertionError("state written outside a transaction")
            m = db.models.get(p["id"])
            if m is None or m["state"] != p["current"]:
                return _Result([])
            target = p.get("state")
            if target is None:
                target = "PRODUCTION" if "state = 'PRODUCTION'" in sql else "RETIRED"
            if not any(e["model_id"] == p["id"] and e["from_state"] == m["state"] and e["to_state"] == target
                       and e["txn"] == self.txn for e in db.log):
                raise RuntimeError(f"guard: unlogged state change {m['state']} -> {target}")
            m["state"] = target
            m["updated_at"] = p["now"]
            if target == "PRODUCTION":
                m["promoted_at"], m["promoted_by"] = p["now"], p["operator"]
            if target == "RETIRED":
                m["retired_at"], m["retire_reason"] = p["now"], p["reason"]
            return _Result([_Row((p["id"],), {"id": p["id"]})])

        raise AssertionError(f"FakeRegistryDB does not know this statement: {sql}")


class StubGates:
    """GateChecker stand-in: passes every gate unless told otherwise."""

    def __init__(self, passed: bool | dict[str, bool] = True):
        self.passed = passed
        self.calls: list[tuple[int, str]] = []

    def check_all_gates(self, model_id: int, target_state: str) -> dict[str, Any]:
        self.calls.append((model_id, target_state))
        ok = self.passed if isinstance(self.passed, bool) else self.passed.get(target_state, True)
        return {"passed": ok, "details": [f"stub gate {target_state}: {'PASS' if ok else 'FAIL'}"]}


def make_registry(db: Any, gates: Any = None):
    """A ModelRegistry on ``db`` without running __init__ (no GateChecker, no logging)."""
    from governance.registry import ModelRegistry

    registry = ModelRegistry.__new__(ModelRegistry)
    registry.engine = db
    registry.gate_checker = gates if gates is not None else StubGates()
    return registry
