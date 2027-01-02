"""The admin confidence tables on a real PostgreSQL: the migration, both nightly builds, and the lookups.

Uses the shared pg_engine only when the database name ends in ``_test``; each
test owns a temporary schema, built by the migration itself. No production data.
"""

from __future__ import annotations

import importlib.util
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateSchema, DropSchema

from intelligence import admin_confidence as ac
from intelligence import confidence_calibration as cc
from intelligence import raw_confidence as rc
from store.options_provenance import ORACLE_PRIVATE_USE_KEY, ORACLE_PRIVATE_USE_SCHWAB

MIGRATION = Path(__file__).resolve().parents[1] / "migrations/versions/confidence_admin_cells_20261229.py"

_DDL = """
CREATE TABLE oracle_predictions (
    id SERIAL PRIMARY KEY, created_at TIMESTAMPTZ, ticker TEXT, direction TEXT, expiry DATE,
    confidence DOUBLE PRECISION, model_name TEXT, flow_context JSONB, verdict TEXT,
    scored_at TIMESTAMPTZ, dedup_keep BOOLEAN DEFAULT TRUE, recording_policy TEXT
)
"""


def _migration():
    pytest.importorskip("alembic")
    spec = importlib.util.spec_from_file_location("confidence_admin_cells_20261229", MIGRATION)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def pg(pg_engine: Engine, monkeypatch):
    if not (pg_engine.url.database or "").endswith("_test"):
        pytest.skip("needs a database name ending in _test")
    schema = "admin_confidence_pg_" + uuid4().hex
    with pg_engine.begin() as conn:
        conn.execute(CreateSchema(schema))
    engine = create_engine(
        pg_engine.url, connect_args={"options": "-c search_path=" + schema + " -c statement_timeout=5000"})
    migration = _migration()
    rc.invalidate_cache()
    cc.invalidate_cache()
    try:
        with engine.begin() as conn:
            conn.execute(text(_DDL))
        cc.ensure_tables(engine)
        for _ in range(2):  # a second run finds both tables and changes nothing
            with engine.begin() as conn:
                monkeypatch.setattr(migration, "op", SimpleNamespace(execute=lambda sql, c=conn: c.execute(text(sql))))
                migration.upgrade()
        yield engine
    finally:
        rc.invalidate_cache()
        cc.invalidate_cache()
        engine.dispose()
        with pg_engine.begin() as conn:
            conn.execute(DropSchema(schema, cascade=True))


def _seed(engine: Engine, *, months: int = 8, private: str = "all", early: bool = False, late: bool = False) -> int:
    """``months`` of calls: model ``m`` at raw 0.65 is right far more often than the rest, which hit one in four.

    ``private``: which forecasts carry the private-use tag (``all``, ``m`` or ``none``).
    """
    rows = []
    today = datetime.now(timezone.utc).date()
    for month in range(1, months + 1):
        # Counted in calendar months: steps of 30 days put two expiries in one month on some dates.
        year, index = divmod(today.year * 12 + today.month - 1 - month, 12)
        expiry = date(year, index + 1, 15)
        graded = datetime.combine(expiry, datetime.min.time(), timezone.utc) + timedelta(days=-3 if early else 2)
        for day in range(4):
            created = datetime.combine(expiry - timedelta(days=5 + day), datetime.min.time(), timezone.utc)
            if late:  # made after the close it is graded on
                created = graded - timedelta(hours=1 + day)
            for k in range(20):
                skilled = k >= 12
                hit = (month % 2 == 0 or (k + day) % 4 != 0) if skilled else (k + day) % 4 == 0
                context = {rc.RAW_KEY: 0.65} if skilled else {}
                if private == "all" or (private == "m" and skilled):
                    context[ORACLE_PRIVATE_USE_KEY] = ORACLE_PRIVATE_USE_SCHWAB
                rows.append({"c": created, "t": f"T{k}", "e": expiry, "m": "m" if skilled else "rest",
                             "f": json.dumps(context), "v": "hit" if hit else "miss", "s": graded})
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO oracle_predictions (created_at, ticker, direction, expiry, confidence, model_name,"
            " flow_context, verdict, scored_at) VALUES (:c, :t, 'CALL', :e, 0.05, :m, CAST(:f AS JSONB), :v, :s)"), rows)
    return len(rows)


def _second_engine(pg: Engine, settings: str = "") -> Engine:
    """Another connection pool on the test's own schema."""
    with pg.connect() as conn:
        schema = conn.execute(text("SELECT current_schema()")).scalar()
    return create_engine(pg.url, connect_args={"options": f"-c search_path={schema} {settings}".strip()})


def _curves(engine: Engine) -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(
            "SELECT model_name, bucket_lower, n_predictions, n_hits FROM confidence_reliability_curves"
            " ORDER BY model_name, bucket_lower"))]


def _cells(engine: Engine) -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(
            "SELECT model_name, bucket_lower, calls, private_use_calls, measured, hits, status"
            " FROM confidence_admin_cells ORDER BY model_name, bucket_lower"))]


def _forecasts(engine: Engine) -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text(
            "SELECT id, confidence, flow_context::text, verdict FROM oracle_predictions schwab_o ORDER BY id"))]


def test_private_use_forecasts_teach_the_admin_table_and_nothing_else(pg: Engine):
    n = _seed(pg, private="all")
    forecasts = _forecasts(pg)

    # The public builds learn nothing from them, as before.
    assert cc.build_reliability_curves(pg)["rows_written"] == 0
    public = rc.build_raw_cells(pg)
    assert (public["failed"], public["calls"]) == (False, 0) and _curves(pg) == []

    summary = ac.build_admin_cells(pg)
    assert summary == {"failed": False, "calls": n, "calls_with_raw": 8 * 4 * 8, "private_use_calls": n,
                       "cells": 1, "measured_cells": 1, "proven_cells": 1}
    [(name, lower, calls, private, measured, hits, status)] = _cells(pg)
    assert (name, lower, calls, private, measured, status) == ("m", 0.6, 256, 256, True, "proven")
    assert 0 < hits < calls

    # Nothing a forecast reads has changed: not the shared table, not the lookups, not the forecasts.
    assert _curves(pg) == [] and _forecasts(pg) == forecasts
    cc.invalidate_cache()
    rc.invalidate_cache()
    assert cc.calibrate_confidence(0.65, "m", pg) == 0.65
    assert rc.confidence_context(0.65, "m", pg) == {
        "confidence_raw": 0.65, "confidence_status": "unproven", "confidence_measured": None}

    payload = ac.read_admin_cells(pg)
    assert (payload["available"], payload["total"], payload["stale"]) == (True, 1, False)
    assert payload["build"]["private_use_calls"] == n
    [entry] = payload["entries"]
    assert (entry["available"], entry["judgement"], entry["hit_rate"]) == (True, "proven", pytest.approx(hits / calls))
    assert ac.read_admin_cells(pg, model="rest")["total"] == 0


def test_the_nightly_order_leaves_each_table_to_its_own_build(pg: Engine):
    """Public forecasts teach both; the operational rebuild's TRUNCATE does not reach the admin cells."""
    _seed(pg, private="none")
    assert not ac.build_admin_cells(pg)["failed"]
    admin = _cells(pg)
    assert [(c[0], c[2], c[3]) for c in admin] == [("m", 256, 0)]

    assert cc.build_reliability_curves(pg)["rows_written"] == 2  # TRUNCATE, then the operational rows
    rc.build_raw_cells(pg)
    assert [c[0] for c in _curves(pg)] == ["m", rc.RAW_CURVE_PREFIX + "m", "rest"]
    assert _cells(pg) == admin

    curves = _curves(pg)
    assert not ac.build_admin_cells(pg)["failed"]
    assert _curves(pg) == curves  # and the admin build does not reach the shared table
    raw_cell = next(c for c in curves if c[0] == rc.RAW_CURVE_PREFIX + "m")
    assert (admin[0][2], admin[0][5]) == (raw_cell[2], raw_cell[3])  # same forecasts, same cell


def test_a_mixed_cohort_counts_only_its_private_use_calls(pg: Engine):
    n = _seed(pg, private="m")
    assert rc.build_raw_cells(pg)["calls"] == n - 8 * 4 * 8 and _curves(pg) == []
    summary = ac.build_admin_cells(pg)
    assert (summary["calls"], summary["private_use_calls"]) == (n, 8 * 4 * 8)
    assert [(c[2], c[3]) for c in _cells(pg)] == [(256, 256)]


def test_a_small_cell_is_stored_and_served_without_a_number(pg: Engine):
    _seed(pg, months=4)
    summary = ac.build_admin_cells(pg)
    assert (summary["cells"], summary["measured_cells"]) == (1, 0)
    assert _cells(pg) == [("m", 0.6, 128, 128, False, None, "provisional")]
    [entry] = ac.read_admin_cells(pg)["entries"]
    assert (entry["available"], entry["hit_rate"], entry["hits"], entry["p"]) == (False, None, None, None)
    assert entry["reason"] == "below the minimum coverage: 16 of 20 days, 4 of 6 expiry months"


@pytest.mark.parametrize("left_out", [{"early": True}, {"late": True}])
def test_calls_graded_early_or_made_late_teach_nothing(pg: Engine, left_out: dict):
    _seed(pg, **left_out)
    summary = ac.build_admin_cells(pg)
    assert (summary["failed"], summary["calls"], summary["cells"]) == (False, 0, 0) and _cells(pg) == []
    payload = ac.read_admin_cells(pg)
    assert (payload["available"], payload["total"]) == (True, 0) and payload["reason"]


_INSERT_CELL = text(
    "INSERT INTO confidence_admin_cells (model_name, bucket_lower, bucket_upper, calls, private_use_calls,"
    " created_days, expiry_months, measured, hits, excess, p, status, built_at)"
    " VALUES (:m, 0.6, 0.7, :calls, :calls, :days, :months, :measured, :hits, :excess, :p, :status, NOW())")
_SMALL = {"calls": 12, "days": 3, "months": 1}
_COVERED = {"calls": 40, "days": 25, "months": 7}
_NO_NUMBER = {"measured": False, "hits": None, "excess": None, "p": None, "status": "provisional"}
_NUMBER = {"measured": True, "hits": 9, "excess": 0.2, "p": 0.01, "status": "proven"}


@pytest.mark.parametrize("bad", [
    {**_SMALL, **_NUMBER},                                  # Codex review of 628cc753: marked measured, 12 calls
    {**_COVERED, **_NUMBER, "calls": 29},                   # each minimum on its own
    {**_COVERED, **_NUMBER, "days": 19},
    {**_COVERED, **_NUMBER, "months": 5},
    {**_SMALL, **_NO_NUMBER, "hits": 9},                    # not measured, yet a number
    {**_SMALL, **_NO_NUMBER, "excess": 0.2},
    {**_SMALL, **_NO_NUMBER, "p": 0.01},
    {**_SMALL, **_NO_NUMBER, "status": "proven"},
    {**_COVERED, **_NUMBER, "hits": None},                  # measured, yet a number missing
    {**_COVERED, **_NUMBER, "hits": 41},                    # or out of its range
    {**_COVERED, **_NUMBER, "p": 1.5},
    {**_COVERED, **_NUMBER, "p": float("nan")},
    {**_COVERED, **_NUMBER, "excess": -1.5},
    {**_COVERED, **_NUMBER, "excess": float("inf")},
])
def test_the_table_refuses_a_number_without_the_coverage_or_out_of_range(pg: Engine, bad: dict):
    with pytest.raises(IntegrityError), pg.begin() as conn:
        conn.execute(_INSERT_CELL, {"m": "m", **bad})
    assert _cells(pg) == []


def test_the_table_takes_a_small_cell_without_a_number_and_a_covered_one_with(pg: Engine):
    with pg.begin() as conn:
        conn.execute(_INSERT_CELL, {"m": "small", **_SMALL, **_NO_NUMBER})
        conn.execute(_INSERT_CELL, {"m": "covered", **_COVERED, **_NUMBER})
    assert [(c[0], c[4]) for c in _cells(pg)] == [("covered", True), ("small", False)]


def test_a_build_that_commits_during_a_read_does_not_mix_into_it(pg: Engine):
    """The payload's build time, count and cells are one build's: here the one before the commit."""
    from sqlalchemy import event

    _seed(pg, private="all")
    assert not ac.build_admin_cells(pg)["failed"]
    old = ac.read_admin_cells(pg)
    assert (old["total"], old["build"]["cells"]) == (1, 1)

    other = _second_engine(pg)
    committed: list[dict] = []

    def _commit_a_build_after_the_first_read(conn, cursor, statement, parameters, context, executemany):
        if "COUNT(*) FROM confidence_admin_cells" in statement and not committed:
            with other.begin() as writer:  # every forecast gone: the new build has no cell
                writer.execute(text("DELETE FROM oracle_predictions"))
            committed.append(ac.build_admin_cells(other))

    event.listen(pg, "before_cursor_execute", _commit_a_build_after_the_first_read)
    try:
        during = ac.read_admin_cells(pg)
    finally:
        event.remove(pg, "before_cursor_execute", _commit_a_build_after_the_first_read)
        other.dispose()

    assert committed == [{"failed": False, "calls": 0, "calls_with_raw": 0, "private_use_calls": 0,
                          "cells": 0, "measured_cells": 0, "proven_cells": 0}]
    assert {k: during[k] for k in ("as_of", "total", "entries", "build")} == \
        {k: old[k] for k in ("as_of", "total", "entries", "build")}
    after = ac.read_admin_cells(pg)
    assert (after["total"], after["entries"], after["build"]["cells"]) == (0, [], 0) and after["as_of"] > old["as_of"]


def test_a_second_build_waits_for_the_first(pg: Engine):
    """While one transaction holds the build lock, another build cannot start; it changes nothing."""
    _seed(pg)
    assert not ac.build_admin_cells(pg)["failed"]
    cells, builds = _cells(pg), ac.read_admin_cells(pg)["build"]

    hurried = _second_engine(pg, "-c lock_timeout=300")
    try:
        with pg.begin() as holder:
            holder.execute(text(ac._BUILD_LOCK_SQL), {"key": ac.BUILD_LOCK})
            assert ac.build_admin_cells(hurried)["failed"]
        assert _cells(pg) == cells and ac.read_admin_cells(pg)["build"] == builds
        assert not ac.build_admin_cells(hurried)["failed"]  # free again once the holder is done
    finally:
        hurried.dispose()


def test_before_the_first_build_the_payload_is_unavailable(pg: Engine):
    payload = ac.read_admin_cells(pg)
    assert (payload["available"], payload["as_of"], payload["entries"]) == (False, None, [])


def test_a_failed_build_keeps_the_previous_cells(pg: Engine, monkeypatch):
    _seed(pg)
    ac.build_admin_cells(pg)
    cells = _cells(pg)
    monkeypatch.setattr(ac, "_INSERT_BUILD", "INSERT INTO confidence_admin_builds (built_at) VALUES (NULL)")
    assert ac.build_admin_cells(pg)["failed"]
    assert _cells(pg) == cells


def test_downgrade_drops_both_tables_and_upgrade_makes_them_again(pg: Engine, monkeypatch):
    migration = _migration()

    def _tables() -> list[str]:
        with pg.connect() as conn:
            return [r[0] for r in conn.execute(text(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()"
                " AND table_name LIKE 'confidence_admin%' ORDER BY table_name"))]

    assert _tables() == ["confidence_admin_builds", "confidence_admin_cells"]
    for step, expected in ((migration.downgrade, []), (migration.upgrade, ["confidence_admin_builds",
                                                                         "confidence_admin_cells"])):
        with pg.begin() as conn:
            monkeypatch.setattr(migration, "op", SimpleNamespace(execute=lambda sql, c=conn: c.execute(text(sql))))
            step()
        assert _tables() == expected
    with pg.connect() as conn:  # the shared table is not the migration's to drop
        assert conn.execute(text("SELECT COUNT(*) FROM confidence_reliability_curves")).scalar() == 0
