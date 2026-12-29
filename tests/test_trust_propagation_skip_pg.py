"""Real-PostgreSQL proof that trust propagation skips rows that already hold the numbers.

The pass used to rewrite every ``signal_sources`` row of every source, changed or not. The stored
values must be the same as before; only the needless writes go. Each test gets a disposable schema.
Skipped without PostgreSQL (``GRID_TEST_DB_URL`` or ``DB_URL``).
"""

from __future__ import annotations

import os
import uuid
from contextlib import contextmanager
from datetime import date, timedelta

import pytest
from sqlalchemy import create_engine, event, text

os.environ.setdefault("ENVIRONMENT", "development")
os.environ.setdefault("DB_PASSWORD", "testpass")

from intelligence import trust_scorer as ts  # noqa: E402

_DB_URL = os.environ.get("GRID_TEST_DB_URL") or os.environ.get("DB_URL")
pytestmark = [
    pytest.mark.skipif(not _DB_URL, reason="requires disposable PostgreSQL via GRID_TEST_DB_URL or DB_URL"),
    pytest.mark.xdist_group("postgres"),
]

DAY = date(2026, 12, 28)
TRUST = ("trust_score", "hit_count", "miss_count", "avg_lead_time_hours")


@contextmanager
def _schema(number: str):
    admin = create_engine(_DB_URL)
    name = "trust_skip_" + uuid.uuid4().hex[:12]
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{name}"'))
    engine = create_engine(_DB_URL, connect_args={"options": f"-csearch_path={name}"})
    try:
        with engine.begin() as conn:
            conn.execute(text(f"""
                CREATE TABLE signal_sources (
                    id BIGSERIAL PRIMARY KEY, source_type TEXT NOT NULL, source_id TEXT NOT NULL,
                    ticker TEXT, signal_date DATE NOT NULL, signal_type TEXT NOT NULL,
                    signal_value JSONB, outcome TEXT, outcome_return NUMERIC, scored_at TIMESTAMPTZ,
                    trust_score {number} DEFAULT 0.5, hit_count INTEGER DEFAULT 0,
                    miss_count INTEGER DEFAULT 0, avg_lead_time_hours {number},
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"""))
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{name}" CASCADE'))
        admin.dispose()


@pytest.fixture(params=["DOUBLE PRECISION", "NUMERIC"])
def engine(request, monkeypatch):
    """Both column types: ``_ensure_tables`` creates the first, ``schema.sql`` the second."""
    monkeypatch.setattr(ts, "_ensure_tables", lambda _: None)
    monkeypatch.setattr(ts, "use_corrected_outcomes", lambda: False)
    with _schema(request.param) as eng:
        _add(eng, "news", "a", ["CORRECT"] * 60 + ["WRONG"] * 43 + ["PENDING"] * 9)
        _add(eng, "news", "b", ["WRONG", "CORRECT", None])
        _add(eng, "quiverquant:house", "qq_house_trading:", ["CORRECT", "WRONG", "WRONG"], keyed=True)
        _add(eng, "news", "never-scored", ["PENDING"])
        yield eng


def _add(engine, source_type, source_id, outcomes, *, keyed=False):
    with engine.begin() as conn:
        for i, outcome in enumerate(outcomes):
            conn.execute(text("""
                INSERT INTO signal_sources
                    (source_type, source_id, ticker, signal_date, signal_type, outcome, outcome_return)
                VALUES (:t, :s, :k, :d, 'BUY', :o, 0.0125)"""), {
                "t": source_type, "s": f"{source_id}act{i}" if keyed else source_id,
                "k": f"T{i % 7}", "d": DAY - timedelta(days=i * 3), "o": outcome})


def _run(monkeypatch, engine, day=DAY, **kwargs):
    """One pass on ``day``; returns its result and the rows each UPDATE changed."""
    compute = getattr(ts.compute_trust_scores, "__wrapped__", ts.compute_trust_scores)

    def fixed_day(eng):
        return compute(eng, today=day)

    fixed_day.__wrapped__ = compute
    monkeypatch.setattr(ts, "compute_trust_scores", fixed_day)
    updates: list[int] = []

    def after(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("UPDATE"):
            updates.append(cursor.rowcount)

    event.listen(engine, "after_cursor_execute", after)
    try:
        return ts.update_trust_scores(engine, **kwargs), updates
    finally:
        event.remove(engine, "after_cursor_execute", after)


def _rows(engine):
    with engine.connect() as conn:
        return {r["id"]: dict(r) for r in conn.execute(text(
            "SELECT *, xmin::text AS version FROM signal_sources ORDER BY id")).mappings()}


def _assert_stored_equals_computed(engine, result):
    """What the unconditional UPDATE guaranteed: every row of a scored source holds its numbers."""
    by_key = {(s["source_type"], s["source_id"]): s for s in result.get("ranked_sources", result["sources"])}
    seen = set()
    for row in _rows(engine).values():
        source = by_key.get((row["source_type"], ts.feed_source_id(row["source_id"])))
        if source is None:
            assert row["source_id"] == "never-scored" and float(row["trust_score"]) == 0.5
            continue
        seen.add((source["source_type"], source["source_id"]))
        assert [float(row[c]) for c in TRUST] == [float(source[c]) for c in TRUST]
    assert seen == set(by_key)


def test_first_pass_writes_every_row_and_nothing_else_on_it(engine, monkeypatch):
    before = _rows(engine)
    result, updates = _run(monkeypatch, engine)
    assert sum(updates) == 112 + 3 + 3 == sum(s["propagated_rows"] for s in result["sources"])
    assert max(updates) <= 50
    _assert_stored_equals_computed(engine, result)
    drop = {*TRUST, "version"}
    after = _rows(engine)
    assert {i: {k: v for k, v in r.items() if k not in drop} for i, r in before.items()} \
        == {i: {k: v for k, v in r.items() if k not in drop} for i, r in after.items()}


def test_second_pass_of_the_day_writes_nothing(engine, monkeypatch):
    first, _ = _run(monkeypatch, engine)
    before = _rows(engine)
    second, updates = _run(monkeypatch, engine)
    assert updates == []
    assert _rows(engine) == before, "same row versions, so no row was rewritten"
    assert [s["propagated_rows"] for s in second["sources"]] == [0, 0, 0]

    def scores(result):
        return [{k: v for k, v in s.items() if k != "propagated_rows"} for s in result["sources"]]
    assert scores(second) == scores(first)


def test_a_new_row_of_a_known_source_is_the_only_row_written(engine, monkeypatch):
    _run(monkeypatch, engine)
    before = _rows(engine)
    _add(engine, "news", "a", ["PENDING"])
    result, updates = _run(monkeypatch, engine)
    assert sum(updates) == 1
    after = _rows(engine)
    assert {i: after[i] for i in before} == before
    _assert_stored_equals_computed(engine, result)


def test_a_new_outcome_rewrites_its_source_only(engine, monkeypatch):
    _run(monkeypatch, engine)
    before = _rows(engine)
    with engine.begin() as conn:
        conn.execute(text("UPDATE signal_sources SET outcome = 'CORRECT' WHERE source_id = 'b' AND outcome IS NULL"))
    result, updates = _run(monkeypatch, engine)
    assert sum(updates) == 3
    assert all(r["source_id"] == "b" for i, r in _rows(engine).items() if r != before[i])
    _assert_stored_equals_computed(engine, result)


@pytest.mark.parametrize("change", [
    "trust_score = 0.9", "trust_score = NULL", "hit_count = 7", "miss_count = NULL", "avg_lead_time_hours = 1.5",
])
def test_a_value_another_step_overwrote_is_put_back(engine, monkeypatch, change):
    """The actor sync writes trust_score before each propagation, so this happens every cycle."""
    _run(monkeypatch, engine)
    with engine.begin() as conn:
        conn.execute(text(f"UPDATE signal_sources SET {change} WHERE id = 5"))
    result, updates = _run(monkeypatch, engine)
    assert sum(updates) == 1
    _assert_stored_equals_computed(engine, result)


def test_the_next_day_stores_the_decayed_scores(engine, monkeypatch):
    first, _ = _run(monkeypatch, engine)
    later, updates = _run(monkeypatch, engine, day=DAY + timedelta(days=30))
    assert [s["trust_score"] for s in later["sources"]] != [s["trust_score"] for s in first["sources"]]
    assert sum(updates) == 118
    _assert_stored_equals_computed(engine, later)


def test_a_paused_pass_moves_its_cursor_over_skipped_sources(engine, monkeypatch):
    _run(monkeypatch, engine)
    left = iter([True, True, False])
    paused, updates = _run(monkeypatch, engine, should_continue=lambda: next(left))
    assert updates == [] and paused["complete"] is False
    assert paused["resume_after"] == ["news", "b"] and paused["total"] == 2
    done, _ = _run(monkeypatch, engine, should_continue=lambda: True, resume_after=paused["resume_after"])
    assert done["complete"] is True and [s["source_id"] for s in done["sources"]] == ["qq_house_trading"]


def test_a_cancelled_read_skips_nothing(engine, monkeypatch):
    """The read is only a saving. Without it every source is walked, as before."""
    _run(monkeypatch, engine)
    before = _rows(engine)
    monkeypatch.setattr(ts, "_STORED_TRUST_TIMEOUT_MS", 50)
    monkeypatch.setattr(ts, "_STORED_TRUST_SQL", "SELECT pg_sleep(5)")
    walked = []
    propagate = ts._propagate_trust
    monkeypatch.setattr(ts, "_propagate_trust",
                        lambda eng, entry: walked.append(entry["source_id"]) or propagate(eng, entry))
    result, updates = _run(monkeypatch, engine)
    assert sorted(walked) == ["a", "b", "qq_house_trading"]
    assert sum(updates) == 0 and _rows(engine) == before
    _assert_stored_equals_computed(engine, result)


def test_the_read_limit_does_not_outlive_the_read(engine, monkeypatch):
    with engine.connect() as conn:
        default = conn.execute(text("SHOW statement_timeout")).scalar()
    _run(monkeypatch, engine)
    with engine.connect() as conn:
        assert conn.execute(text("SHOW statement_timeout")).scalar() == default
