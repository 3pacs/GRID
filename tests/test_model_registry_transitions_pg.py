"""model_registry state changes go through one guarded, logged path (#1308).

The schema-parity test runs everywhere. The rest need real PostgreSQL (advisory locks, ``FOR UPDATE``, plpgsql
triggers): each runs in a throwaway schema on the shared ``pg_engine`` fixture (``GRID_TEST_DB_URL``), and CI runs
this file in its own step that fails on any skip. Against a real database they prove:

* the migration backfills one row per existing model, marked as backfilled, and says that a PRODUCTION model with
  no ``promoted_at`` got there outside ``ModelRegistry.transition()``; a second run adds nothing;
* a raw state UPDATE is refused, other columns still update, and an INSERT is logged as ``created``;
* the log refuses UPDATE, DELETE and TRUNCATE;
* two concurrent promotions of one model: one wins, the other is refused, one log row;
* two concurrent promotions in one layer run one after the other and leave one PRODUCTION model, the first one
  demoted through the log;
* rollback retires the model and restores its predecessor through logged edges, and a refused gate undoes all of it;
* while a model is FLAGGED nothing serves for its layer;
* without the TRIGGER privilege on model_registry the upgrade still creates and backfills the log;
* a re-apply does not wait behind an open reader, and the upgrade fails within its 5 s lock_timeout behind an open
  writer;
* downgrade refuses once a change is logged.
"""

from __future__ import annotations

import importlib
import re
import threading
import time
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError

from tests.registry_fake import StubGates, make_registry

ROOT = Path(__file__).resolve().parents[1]
_MIGRATION = "migrations.versions.model_reg_transitions_20261222"

# model_registry as schema.sql declares it, without the hypothesis_registry foreign key.
_LEGACY_DDL = """
CREATE TABLE model_registry (
    id                    SERIAL PRIMARY KEY,
    name                  TEXT NOT NULL,
    layer                 TEXT NOT NULL CHECK (layer IN ('REGIME', 'TACTICAL', 'EXECUTION')),
    version               TEXT NOT NULL,
    state                 TEXT NOT NULL DEFAULT 'CANDIDATE'
                          CHECK (state IN ('CANDIDATE', 'SHADOW', 'STAGING', 'PRODUCTION', 'FLAGGED', 'RETIRED')),
    hypothesis_id         INTEGER NOT NULL,
    validation_run_id     INTEGER,
    feature_set           INTEGER[] NOT NULL,
    parameter_snapshot    JSONB NOT NULL,
    baseline_id           INTEGER,
    promoted_at           TIMESTAMPTZ,
    promoted_by           TEXT,
    retired_at            TIMESTAMPTZ,
    retire_reason         TEXT,
    predecessor_id        INTEGER REFERENCES model_registry(id),
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX one_production_per_layer ON model_registry (layer) WHERE state = 'PRODUCTION';
"""


def _squash(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def test_schema_sql_declares_exactly_what_the_migration_installs():
    m = importlib.import_module(_MIGRATION)
    schema = _squash((ROOT / "schema.sql").read_text())
    for statement in (m.TRANSITIONS_TABLE, m.TRANSITIONS_INDEX, m.APPEND_ONLY_FUNCTION, m.GUARD_FUNCTION,
                      m.LOG_INSERT_FUNCTION, *m.LOG_TRIGGERS, *m.REGISTRY_TRIGGERS):
        assert _squash(statement) + ";" in schema, statement.strip().splitlines()[0]


# ── real PostgreSQL ──────────────────────────────────────────────────────────


@pytest.fixture()
def scratch(pg_engine: Engine):
    schema = f"model_reg_{uuid4().hex[:12]}"
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(pg_engine.url.update_query_dict({"options": f"-csearch_path={schema}"}),
                           pool_size=6)
    with engine.begin() as conn:
        conn.exec_driver_sql(_LEGACY_DDL)
    engine.schema_name = schema  # type: ignore[attr-defined]
    try:
        yield engine
    finally:
        engine.dispose()
        with pg_engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))


def _run(engine: Engine, fn_name: str, role: str | None = None) -> None:
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    migration = importlib.import_module(_MIGRATION)
    with engine.connect() as conn:
        trans = conn.begin()
        try:
            if role is not None:
                conn.execute(text(f'SET LOCAL ROLE "{role}"'))
            real_op = migration.op
            migration.op = Operations(MigrationContext.configure(conn))
            try:
                getattr(migration, fn_name)()
            finally:
                migration.op = real_op
            trans.commit()
        except Exception:
            trans.rollback()
            raise


def _insert(engine: Engine, name: str, state: str, layer: str = "REGIME", predecessor_id: int | None = None,
            promoted_at: bool = False) -> int:
    with engine.begin() as conn:
        return conn.execute(
            text("INSERT INTO model_registry (name, layer, version, state, hypothesis_id, feature_set, "
                 "parameter_snapshot, predecessor_id, promoted_at, promoted_by) "
                 "VALUES (:n, :l, '1', :s, 1, '{1}', '{}'::jsonb, :p, "
                 "CASE WHEN :pa THEN now() END, CASE WHEN :pa THEN 'op' END) RETURNING id"),
            {"n": name, "l": layer, "s": state, "p": predecessor_id, "pa": promoted_at},
        ).scalar_one()


def _state(engine: Engine, model_id: int) -> str:
    with engine.connect() as conn:
        return conn.execute(text("SELECT state FROM model_registry WHERE id = :i"), {"i": model_id}).scalar_one()


def _log(engine: Engine, model_id: int | None = None):
    sql = ("SELECT model_id, from_state, to_state, path, operator, related_model_id, backfilled "
           "FROM model_registry_transitions")
    params = {}
    if model_id is not None:
        sql += " WHERE model_id = :m"
        params["m"] = model_id
    with engine.connect() as conn:
        return conn.execute(text(sql + " ORDER BY id"), params).all()


@pytest.fixture()
def migrated(scratch):
    _run(scratch, "upgrade")
    return scratch


def test_backfill_records_how_each_model_reached_its_state(scratch):
    regime = _insert(scratch, "GRID-REGIME-v1", "PRODUCTION")  # PRODUCTION, promoted_at NULL
    candidate = _insert(scratch, "cand", "CANDIDATE")
    promoted = _insert(scratch, "tact", "PRODUCTION", layer="TACTICAL", promoted_at=True)
    shadow = _insert(scratch, "shadow", "SHADOW")

    _run(scratch, "upgrade")

    with scratch.connect() as conn:
        rows = conn.execute(text(
            "SELECT model_id, from_state, to_state, path, backfilled, reason, transitioned_at, gate_result "
            "FROM model_registry_transitions ORDER BY model_id")).all()
    by_model = {r.model_id: r for r in rows}
    assert set(by_model) == {regime, candidate, promoted, shadow}
    assert all(r.path == "backfill" and r.backfilled and r.from_state is None for r in rows)
    assert by_model[regime].to_state == "PRODUCTION"
    assert "outside ModelRegistry.transition()" in by_model[regime].reason
    assert by_model[regime].transitioned_at is None
    assert by_model[promoted].transitioned_at is not None
    assert by_model[candidate].transitioned_at is not None
    assert by_model[shadow].transitioned_at is None
    assert by_model[regime].gate_result["passed"] is None

    _run(scratch, "upgrade")  # idempotent
    assert len(_log(scratch)) == 4


def test_raw_state_update_is_refused_and_inserts_are_logged(migrated):
    model = _insert(migrated, "m", "CANDIDATE")
    assert _log(migrated, model) == [(model, None, "CANDIDATE", "created", "insert by role " + _role(migrated),
                                      None, False)]

    with pytest.raises(DBAPIError, match="must be logged"):
        with migrated.begin() as conn:
            conn.execute(text("UPDATE model_registry SET state = 'SHADOW' WHERE id = :i"), {"i": model})
    assert _state(migrated, model) == "CANDIDATE"

    with migrated.begin() as conn:  # a change that leaves state alone is not a transition
        conn.execute(text("UPDATE model_registry SET validation_run_id = 7 WHERE id = :i"), {"i": model})

    # A logged edge that is not in the transition table is refused by the CHECK.
    with pytest.raises(DBAPIError, match="model_registry_transitions_edge"):
        with migrated.begin() as conn:
            conn.execute(text(
                "INSERT INTO model_registry_transitions (model_id, from_state, to_state, path, operator, reason, "
                "gate_result) VALUES (:i, 'CANDIDATE', 'PRODUCTION', 'transition', 'x', 'y', '{}'::jsonb)"),
                {"i": model})


def _role(engine: Engine) -> str:
    with engine.connect() as conn:
        return conn.execute(text("SELECT current_user")).scalar_one()


def test_the_log_is_append_only(migrated):
    model = _insert(migrated, "m", "CANDIDATE")
    make_registry(migrated).transition(model, "SHADOW", "op")
    for statement in ("UPDATE model_registry_transitions SET reason = 'edited'",
                      "DELETE FROM model_registry_transitions",
                      "TRUNCATE model_registry_transitions"):
        with pytest.raises(DBAPIError, match="append-only"):
            with migrated.begin() as conn:
                conn.execute(text(statement))
    assert len(_log(migrated, model)) == 2


class _BlockingGates(StubGates):
    """Passes every gate; the first call waits until the test releases it."""

    def __init__(self):
        super().__init__()
        self.entered = threading.Event()
        self.release = threading.Event()

    def check_all_gates(self, model_id, target_state):
        first = not self.calls
        result = super().check_all_gates(model_id, target_state)
        if first:
            self.entered.set()
            assert self.release.wait(30), "the test never released the first gate"
        return result


def _wait_for_advisory_waiter(engine: Engine) -> None:
    deadline = time.monotonic() + 15
    with engine.connect() as conn:
        while time.monotonic() < deadline:
            waiting = conn.execute(text(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")).scalar_one()
            if waiting:
                return
            time.sleep(0.05)
    raise AssertionError("the second transition never waited on the layer lock")


def _race(engine: Engine, first: tuple[int, str], second: tuple[int, str]) -> list:
    gates = _BlockingGates()
    registry = make_registry(engine, gates)
    outcomes: list = [None, None]

    def run(slot: int, model_id: int, target: str) -> None:
        try:
            outcomes[slot] = registry.transition(model_id, target, f"op-{slot}")
        except Exception as exc:  # noqa: BLE001 - the outcome is the assertion
            outcomes[slot] = exc

    t1 = threading.Thread(target=run, args=(0, *first))
    t1.start()
    assert gates.entered.wait(15), "the first transition never reached its gate"
    t2 = threading.Thread(target=run, args=(1, *second))
    t2.start()
    try:
        _wait_for_advisory_waiter(engine)
    finally:
        gates.release.set()
        t1.join(30)
        t2.join(30)
    assert not t1.is_alive() and not t2.is_alive()
    return outcomes


def test_concurrent_double_promotion_of_one_model_has_one_winner(migrated):
    model = _insert(migrated, "m", "STAGING")

    outcomes = _race(migrated, (model, "PRODUCTION"), (model, "PRODUCTION"))

    assert outcomes[0] is True
    assert isinstance(outcomes[1], ValueError)
    assert "PRODUCTION -> PRODUCTION" in str(outcomes[1])
    assert _state(migrated, model) == "PRODUCTION"
    assert [r[1:4] for r in _log(migrated, model)] == [
        (None, "STAGING", "created"),
        ("STAGING", "PRODUCTION", "transition"),
    ]


def test_concurrent_promotions_in_one_layer_leave_one_production_model(migrated):
    first = _insert(migrated, "a", "STAGING")
    second = _insert(migrated, "b", "STAGING")

    outcomes = _race(migrated, (first, "PRODUCTION"), (second, "PRODUCTION"))

    assert outcomes == [True, True]
    assert _state(migrated, first) == "SHADOW"
    assert _state(migrated, second) == "PRODUCTION"
    edges = [r[:4] for r in _log(migrated) if r[3] != "created"]
    assert edges == [
        (first, "STAGING", "PRODUCTION", "transition"),
        (first, "PRODUCTION", "SHADOW", "demotion"),
        (second, "STAGING", "PRODUCTION", "transition"),
    ]


def test_rollback_goes_through_the_guarded_path(migrated):
    old = _insert(migrated, "old", "SHADOW")
    new = _insert(migrated, "new", "PRODUCTION", predecessor_id=old, promoted_at=True)

    # A refused gate leaves everything as it was.
    with pytest.raises(ValueError, match="Gate check failed"):
        make_registry(migrated, StubGates(passed={"PRODUCTION": False})).rollback(new, "admin")
    assert (_state(migrated, new), _state(migrated, old)) == ("PRODUCTION", "SHADOW")
    assert all(r[3] == "created" for r in _log(migrated))

    assert make_registry(migrated).rollback(new, "admin") is True

    assert (_state(migrated, new), _state(migrated, old)) == ("RETIRED", "PRODUCTION")
    edges = [r[:6] for r in _log(migrated) if r[3] != "created"]
    assert edges == [
        (new, "PRODUCTION", "RETIRED", "rollback", "admin", old),
        (old, "SHADOW", "STAGING", "rollback", "admin", new),
        (old, "STAGING", "PRODUCTION", "rollback", "admin", new),
    ]
    with migrated.connect() as conn:
        txids = conn.execute(text("SELECT DISTINCT txid FROM model_registry_transitions WHERE path = 'rollback'")).all()
    assert len(txids) == 1


def test_nothing_serves_while_the_layer_model_is_flagged(migrated):
    old = _insert(migrated, "old", "SHADOW")
    new = _insert(migrated, "new", "PRODUCTION", predecessor_id=old, promoted_at=True)
    registry = make_registry(migrated, StubGates(passed={"PRODUCTION": False}))
    assert registry.get_production_model("REGIME")["id"] == new

    registry.flag_model(new, "drift")

    assert registry.get_production_model("REGIME") is None
    assert _state(migrated, old) == "SHADOW"
    with pytest.raises(ValueError, match="Gate check failed"):
        registry.transition(new, "PRODUCTION", "op")
    assert registry.get_production_model("REGIME") is None
    assert [r[1:5] for r in _log(migrated, new)][-1] == ("PRODUCTION", "FLAGGED", "flag", "monitoring")


def test_upgrade_without_the_trigger_privilege_still_creates_and_backfills_the_log(scratch, pg_engine):
    model = _insert(scratch, "m", "PRODUCTION")
    role = f"model_reg_app_{uuid4().hex[:8]}"
    schema = scratch.schema_name  # type: ignore[attr-defined]
    with pg_engine.begin() as conn:
        conn.execute(text(f'CREATE ROLE "{role}" NOLOGIN'))
        conn.execute(text(f'GRANT USAGE, CREATE ON SCHEMA "{schema}" TO "{role}"'))
        conn.execute(text(f'GRANT SELECT, INSERT, UPDATE ON "{schema}".model_registry TO "{role}"'))
    try:
        _run(scratch, "upgrade", role=role)
        with scratch.connect() as conn:
            triggers = conn.execute(text(
                "SELECT tgname FROM pg_trigger WHERE tgrelid = 'model_registry'::regclass AND NOT tgisinternal"
            )).scalars().all()
        assert triggers == []
        assert [r[:4] for r in _log(scratch)] == [(model, None, "PRODUCTION", "backfill")]
    finally:
        with pg_engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            conn.execute(text(f'DROP OWNED BY "{role}"'))
            conn.execute(text(f'DROP ROLE "{role}"'))


def test_a_reapply_does_not_wait_behind_an_open_reader(migrated):
    """CREATE OR REPLACE TRIGGER takes SHARE ROW EXCLUSIVE, which a reader's ACCESS SHARE does not block.

    DROP TRIGGER would need ACCESS EXCLUSIVE and, with the 5 s lock_timeout, fail here instead.
    """
    _insert(migrated, "m", "CANDIDATE")
    with migrated.connect() as reader:
        held = reader.begin()
        reader.execute(text("SELECT count(*) FROM model_registry")).scalar_one()
        started = time.monotonic()
        _run(migrated, "upgrade")
        assert time.monotonic() - started < 4
        held.rollback()
    with migrated.connect() as conn:
        triggers = conn.execute(text(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid = 'model_registry'::regclass AND NOT tgisinternal"
        )).scalar_one()
    assert triggers == 2


def test_the_upgrade_fails_fast_behind_an_open_writer(scratch):
    model = _insert(scratch, "m", "CANDIDATE")
    with scratch.connect() as writer:
        held = writer.begin()
        writer.execute(text("UPDATE model_registry SET validation_run_id = 1 WHERE id = :i"), {"i": model})
        started = time.monotonic()
        with pytest.raises(DBAPIError, match="lock timeout"):
            _run(scratch, "upgrade")
        assert time.monotonic() - started < 15
        held.rollback()
    with scratch.connect() as conn:
        assert conn.execute(text("SELECT to_regclass('model_registry_transitions')")).scalar_one() is None


def test_downgrade_refuses_once_a_change_is_logged(scratch):
    model = _insert(scratch, "m", "CANDIDATE")
    _run(scratch, "upgrade")
    _run(scratch, "downgrade")  # only backfill rows: allowed
    _run(scratch, "upgrade")
    make_registry(scratch).transition(model, "SHADOW", "op")
    with pytest.raises(DBAPIError, match="downgrade refused"):
        _run(scratch, "downgrade")
