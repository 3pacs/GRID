"""PostgreSQL proof of the recordable-miss population (intelligence/miss_population.py, slice E PR 1).

The rule is written twice on purpose: once in SQL (``population_sql``, what PostgresMissStore runs) and once in
Python (``refusal``, what the writer guard and InMemoryMissStore use). This file proves on a real server that
both select exactly the same rows, in the same order, for every store method and several windows, over rows
built to sit on each edge of the rule: AstroGrid ids, private-use rows hidden by the visible view, every
non-gradeable direction, NaN / +/-Infinity / NULL / 1e400 returns, unscored and future-dated misses, and the
window's own edges. It also runs every caller (batch, coverage, backfill, writer guard) on PostgreSQL.
"""
from __future__ import annotations

import json
import os
import uuid
from datetime import date, datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, text

import intelligence.postmortem as pm_mod
from intelligence.miss_population import (
    PREDICTIONS,
    SOURCES,
    TRADES,
    InMemoryMissStore,
    PostgresMissStore,
    Window,
)
from intelligence.postmortem import ANALYSIS_LLM, ANALYSIS_RULES, PostMortem

# A fixed clock for the whole file: no window here reads the real clock or the database's.
NOW = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def pg():
    db_url = os.environ.get("GRID_TEST_DB_URL")
    if not db_url:
        if os.environ.get("REQUIRE_POSTMORTEM_PG") == "1":
            pytest.fail("GRID_TEST_DB_URL is required for the miss-population PostgreSQL proof")
        pytest.skip("GRID_TEST_DB_URL is not configured")
    admin = create_engine(db_url, pool_pre_ping=True)
    schema = f"misspop_{uuid.uuid4().hex[:12]}"
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(
        admin.url, pool_size=2, max_overflow=0,
        connect_args={"options": f"-csearch_path={schema}"},
    )
    try:
        with engine.begin() as conn:
            # The columns the population and the prediction writer read; types follow the real tables
            # (oracle/engine.py: pnl_pct DOUBLE PRECISION; schema.sql: actual_return NUMERIC).
            conn.execute(text(
                "CREATE TABLE oracle_predictions (id text PRIMARY KEY, ticker text DEFAULT 'SPY',"
                " direction text, target_price double precision, entry_price double precision, expiry date,"
                " confidence double precision, expected_move_pct double precision, model_name text,"
                " signals jsonb, anti_signals jsonb, flow_context jsonb DEFAULT '{}'::jsonb, verdict text,"
                " actual_price double precision, actual_move_pct double precision, pnl_pct double precision,"
                " scored_at timestamptz, score_notes text, created_at timestamptz)"
            ))
            conn.execute(text(
                "CREATE TABLE options_recommendations (id integer PRIMARY KEY, outcome text, "
                "closed_at timestamptz, actual_return numeric, signals jsonb, opposing_signals jsonb)"
            ))
        pm_mod._ensure_tables(engine)   # the real trade_postmortems DDL
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def _pred(engine, pid, scored_at, *, pnl="-2.0", direction="CALL", verdict="miss", flow="{}"):
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO oracle_predictions (id, direction, verdict, pnl_pct, scored_at, flow_context,"
            " created_at, expiry, entry_price, target_price, model_name)"
            " VALUES (:i, :d, :v, CAST(:p AS double precision), :s, CAST(:f AS jsonb),"
            " :c, DATE '2026-11-20', 590.0, 600.0, 'm')"
        ), {"i": pid, "d": direction, "v": verdict, "p": pnl, "s": scored_at, "f": flow,
            "c": (scored_at or NOW) - timedelta(days=7)})


def _trade(engine, tid, closed_at, *, ret="-0.4", outcome="LOSS"):
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO options_recommendations (id, outcome, closed_at, actual_return)"
            " VALUES (:i, :o, :c, CAST(:r AS numeric))"
        ), {"i": tid, "o": outcome, "c": closed_at, "r": ret})


def _pm(method=ANALYSIS_RULES) -> PostMortem:
    return PostMortem(
        trade_id=0, ticker="SPY", direction="CALL", outcome="miss", actual_return=-0.02,
        data_at_decision={}, thesis_at_decision="t", sanity_results_at_decision={},
        what_actually_happened="w", price_path=[], failure_category="wrong_signal", root_cause="rc",
        which_signals_were_wrong=[], which_signals_were_right=[], what_we_missed="x",
        recommended_fix="rc", confidence_in_analysis=None, generated_at=NOW.isoformat(), analysis_method=method,
    )


@pytest.fixture
def edges(pg):
    seed_edges(pg)
    return pg


def seed_edges(pg) -> None:
    """Rows on every edge of the rule and the window, plus a few postmortem records."""
    d = timedelta(days=1)
    for k in range(6):
        _pred(pg, f"ok{k}", NOW - k * 3 * d)                     # 0, 3, ..., 15 days ago
    _pred(pg, "tie-a", NOW - 4 * d)
    _pred(pg, "tie-b", NOW - 4 * d)
    _pred(pg, "zero", NOW - 2 * d, pnl="0")
    _pred(pg, "bull", NOW - 2 * d, direction="BULLISH")
    _pred(pg, "bear", NOW - 2 * d, direction="BEARISH")
    _pred(pg, "put", NOW - 2 * d, direction="PUT")
    _pred(pg, "edge-in", NOW - 30 * d)                         # exactly now - 30 d: inside
    _pred(pg, "edge-out", NOW - 30 * d - timedelta(seconds=1))
    _pred(pg, "may", datetime(2026, 5, 20, 21, 0, tzinfo=timezone.utc))
    _pred(pg, "astrogrid:2026-12-01:mars", NOW - d)
    _pred(pg, "private", NOW - d, flow=json.dumps({"private_use": "schwab"}))
    _pred(pg, "private-other", NOW - d, flow=json.dumps({"private_use": "other"}))
    for direction in ("NEUTRAL", "NONE", "pending_analysis", "call"):
        _pred(pg, f"dir-{direction}", NOW - d, direction=direction)
    _pred(pg, "dir-null", NOW - d, direction=None)
    for name, pnl in (("nan", "NaN"), ("inf", "Infinity"), ("ninf", "-Infinity"), ("null", None)):
        _pred(pg, f"pnl-{name}", NOW - d, pnl=pnl)
    _pred(pg, "hit", NOW - d, verdict="hit")
    _pred(pg, "unscored", None)
    _pred(pg, "future", NOW + timedelta(hours=1))
    _pred(pg, "rec-rules", NOW - 5 * d)
    _pred(pg, "rec-llm", NOW - 6 * d)
    _trade(pg, 1, NOW - d)
    _trade(pg, 2, NOW - 2 * d, outcome="EXPIRED", ret="0")
    _trade(pg, 3, NOW - d, outcome="WIN")
    _trade(pg, 4, NOW - d, ret="NaN")
    _trade(pg, 5, NOW - d, ret=None)
    _trade(pg, 6, NOW - d, ret="1e400")
    _trade(pg, 7, NOW - 40 * d)
    _trade(pg, 8, None)
    _trade(pg, 9, NOW - 3 * d)
    pm_mod._store_postmortem(pg, _pm(ANALYSIS_RULES), trade_id=None, prediction_id="rec-rules")
    pm_mod._store_postmortem(pg, _pm(ANALYSIS_LLM), trade_id=None, prediction_id="rec-llm")
    pm_mod._store_postmortem(pg, _pm(ANALYSIS_RULES), trade_id=9, prediction_id=None)


def _in_memory_twin(engine) -> InMemoryMissStore:
    """The same rows, read raw (no view, no filter), for the Python rule to judge."""
    with engine.connect() as conn:
        preds = [dict(r._mapping) for r in conn.execute(text(
            "SELECT id, direction, verdict, pnl_pct, scored_at, flow_context FROM oracle_predictions"))]
        trades = [dict(r._mapping) for r in conn.execute(text(
            "SELECT id, outcome, actual_return, closed_at FROM options_recommendations"))]
        records = [
            {"prediction_id": r[0], "trade_id": r[1], "narrated": not r[2]}
            for r in conn.execute(text(
                "SELECT tp.prediction_id, tp.trade_id, " + pm_mod.UNNARRATED_SQL + " FROM trade_postmortems tp"))
        ]
    return InMemoryMissStore(predictions=preds, trades=trades, records=records)


WINDOWS = {
    "last 30 days": Window.last_days(NOW, 30),
    "last 7 days": Window.last_days(NOW, 7),
    "no lower bound": Window(now=NOW),
    "date bounds": Window.between_dates(NOW, on_or_after=date(2026, 11, 20), before=date(2026, 12, 1)),
    "an earlier now": Window.last_days(NOW - timedelta(days=10), 30),
    "a later now": Window.last_days(NOW + timedelta(days=2), 30),
}


@pytest.mark.parametrize("window_name", sorted(WINDOWS))
@pytest.mark.parametrize("source", SOURCES)
def test_the_sql_and_the_python_rule_select_the_same_rows(edges, source, window_name):
    window = WINDOWS[window_name]
    sql_store, py_store = PostgresMissStore(edges), _in_memory_twin(edges)
    assert sql_store.unrecorded(source, window) == py_store.unrecorded(source, window)
    assert sql_store.unrecorded(source, window, limit=3) == py_store.unrecorded(source, window, limit=3)
    assert sql_store.count_unrecorded(source, window) == py_store.count_unrecorded(source, window)
    assert sql_store.count_unrecorded(source, window, bound=2, timeout_ms=3000) == \
        py_store.count_unrecorded(source, window, bound=2)
    assert sql_store.unrecorded_by_month(source, window) == py_store.unrecorded_by_month(source, window)
    assert sql_store.coverage(source, window) == py_store.coverage(source, window)
    after = None
    while True:
        sql_page = sql_store.unrecorded_page(source, window, after=after, page_size=2)
        assert sql_page == py_store.unrecorded_page(source, window, after=after, page_size=2)
        if not sql_page:
            break
        after = (sql_page[-1].miss_at, sql_page[-1].id)


def test_the_last_30_days_hold_exactly_the_recordable_misses(edges):
    store = PostgresMissStore(edges)
    window = WINDOWS["last 30 days"]
    ids = [c.id for c in store.unrecorded(PREDICTIONS, window)]
    assert set(ids) == {"ok0", "ok1", "ok2", "ok3", "ok4", "ok5", "tie-a", "tie-b", "zero", "bull", "bear", "put",
                        "edge-in", "private-other"}
    assert ids[0] == "ok0" and ids.index("tie-b") < ids.index("tie-a")          # newest first, id DESC on ties
    assert [c.id for c in store.unrecorded(TRADES, window)] == [1, 2]
    assert store.coverage(PREDICTIONS, window).__dict__ == {"eligible": 16, "recorded": 2, "narrated": 1}
    assert store.coverage(TRADES, window).__dict__ == {"eligible": 3, "recorded": 1, "narrated": 0}


# ── every caller on PostgreSQL ──────────────────────────────────────────────────────────────────────


def _spy_writers(monkeypatch):
    written: list = []

    def _record(engine, ident, **_k):
        written.append(ident)
        is_trade = isinstance(ident, int)
        pm_mod._store_postmortem(engine, _pm(), trade_id=ident if is_trade else None,
                                 prediction_id=None if is_trade else ident)
        return _pm()

    monkeypatch.setattr(pm_mod, "generate_prediction_postmortem", _record)
    monkeypatch.setattr(pm_mod, "generate_postmortem", _record)
    monkeypatch.setattr(pm_mod, "narrate_postmortem", lambda *_a, **_k: None)
    return written


def test_the_batch_records_only_recordable_misses_of_its_window(edges, monkeypatch):
    written = _spy_writers(monkeypatch)
    pm_mod.batch_postmortem(edges, days=30, limit=0, now=NOW)
    assert set(written) == {"ok0", "ok1", "ok2", "ok3", "ok4", "ok5", "tie-a", "tie-b", "zero", "bull", "bear", "put",
                            "edge-in", "private-other", 1, 2}
    cov = pm_mod.postmortem_coverage(edges, days=30, now=NOW)
    assert cov["not_analysed"] == 0 and cov["eligible"] == 19


def test_the_batch_window_derives_from_now(edges, monkeypatch):
    written = _spy_writers(monkeypatch)
    pm_mod.batch_postmortem(edges, days=30, limit=0, now=NOW - timedelta(days=25))
    # [now - 55 d, now - 25 d]: the old trade, and no prediction except those scored before NOW - 25 d.
    assert set(written) == {"edge-in", "edge-out", 7}


def test_coverage_excludes_astrogrid_and_non_gradeable_misses(edges):
    cov = pm_mod.postmortem_coverage(edges, days=30, now=NOW)
    assert cov["predictions"] == {"eligible": 16, "recorded": 2, "narrated": 1, "not_analysed": 14}
    assert cov["trades"] == {"eligible": 3, "recorded": 1, "narrated": 0, "not_analysed": 2}


def test_the_backfill_selects_only_recordable_misses(edges, monkeypatch):
    import scripts.postmortem_backfill as bf

    written = _spy_writers(monkeypatch)
    counts = bf.count_unrecorded(edges, now=NOW)
    assert counts["predictions"]["by_month"] == {"2026-05": 1, "2026-11": 9, "2026-12": 6}
    assert counts["trades"]["total"] == 3                                  # 1, 2 and the 40-day-old 7
    stats = bf.run_backfill(edges, now=NOW, page_size=4)
    assert stats["selected"] == stats["written"] == 19
    assert not any(str(i).startswith("astrogrid:") or str(i).startswith("dir-") for i in written)
    assert bf.count_unrecorded(edges, now=NOW)["predictions"]["total"] == 0


def _legacy_record(engine, *, prediction_id=None, trade_id=None, generated_at):
    """A pre-existing rule-based record, written straight to the table (as older writers did, before
    the writer guard): it is narratable and the newest copy of its source."""
    analysis = {"analysis_method": ANALYSIS_RULES, "actual_return_unit": "percent_points"}
    with engine.begin() as conn:
        row_id = conn.execute(text(
            "INSERT INTO trade_postmortems (trade_id, prediction_id, ticker, outcome, failure_category,"
            " what_we_missed, full_analysis, generated_at)"
            " VALUES (:t, :p, 'SPY', 'miss', 'wrong_signal', 'x', CAST(:fa AS jsonb), :g) RETURNING id"
        ), {"t": trade_id, "p": prediction_id, "fa": json.dumps(analysis), "g": generated_at}).scalar()
    return int(row_id)


@pytest.mark.parametrize("limit", [1, 0])
def test_narration_selects_only_records_of_recordable_misses_up_to_now(pg, monkeypatch, limit):
    """Codex HOLD on #1560: phase 2 joined old records on lower date bounds and visibility only.

    Pre-existing records whose source is AstroGrid, non-gradeable, or dated after the batch's ``now``
    are all newer than the one valid sibling; under narration limit 1 they used to take the slot.
    Now only the valid sibling is narrated, with the limit (1) and without it (0: no cap).
    """
    d = timedelta(days=1)
    later = NOW + timedelta(hours=1)
    _pred(pg, "astrogrid:2026-12-02:venus", NOW - d)
    _pred(pg, "neutral", NOW - d, direction="NEUTRAL")
    _pred(pg, "future", later)
    _trade(pg, 41, later)
    _pred(pg, "valid", NOW - 3 * d)
    bad = [
        _legacy_record(pg, prediction_id="astrogrid:2026-12-02:venus", generated_at=NOW - d),
        _legacy_record(pg, prediction_id="neutral", generated_at=NOW - d),
        _legacy_record(pg, prediction_id="future", generated_at=later + timedelta(minutes=5)),
        _legacy_record(pg, trade_id=41, generated_at=later + timedelta(minutes=5)),
    ]
    valid = _legacy_record(pg, prediction_id="valid", generated_at=NOW - 2 * d)

    written = _spy_writers(monkeypatch)
    narrated: list[int] = []
    monkeypatch.setattr(pm_mod, "narrate_postmortem", lambda _e, row_id: narrated.append(row_id))
    pm_mod.batch_postmortem(pg, days=30, limit=limit, now=NOW)

    assert written == []                       # nothing to record: the valid miss already has its record
    assert narrated == [valid]
    assert not set(narrated) & set(bad)
    # Coverage counts the same population: one recordable prediction, recorded, not yet narrated.
    cov = pm_mod.postmortem_coverage(pg, days=30, now=NOW)
    assert cov["predictions"] == {"eligible": 1, "recorded": 1, "narrated": 0, "not_analysed": 0}
    assert cov["trades"]["eligible"] == 0


@pytest.mark.parametrize("pid", ["astrogrid:2026-12-01:mars", "dir-NEUTRAL", "dir-null", "unscored", "private",
                                 "pnl-nan", "hit"])
def test_the_writer_refuses_what_the_population_excludes(edges, pid):
    emitted = pm_mod.InMemoryEmit()
    assert pm_mod.generate_prediction_postmortem(edges, pid, narrate=False, emit=emitted) is None
    with edges.connect() as conn:
        n = conn.execute(text("SELECT COUNT(*) FROM trade_postmortems WHERE prediction_id = :p"), {"p": pid}).scalar()
    assert n == 0 and emitted.events == []


# ── the read-only parity script ─────────────────────────────────────────────────────────────────────


def test_the_parity_script_counts_each_callers_population_before_and_after(edges):
    from scripts.miss_population_parity import run

    with edges.connect() as conn:
        before_rows = conn.execute(text("SELECT COUNT(*) FROM trade_postmortems")).scalar()
    out = run(edges, NOW, 30)
    assert out["read_only"] is True and out["now"] == NOW.isoformat()
    c = out["callers"]
    # batch: five non-gradeable directions, a miss dated after now, and one between the old date
    # cutoff (2026-11-03 00:00) and the new instant cutoff (2026-11-03 12:00) leave the population.
    assert c["batch"]["predictions"] == {"before": 21, "after": 14, "lost": 7, "gained": 0,
                                         "lost_by_reason": {"after_now": 1, "direction": 5, "window_edge": 1}}
    assert c["batch"]["trades"] == {"before": 2, "after": 2, "lost": 0, "gained": 0, "lost_by_reason": {}}
    assert c["coverage"]["predictions"]["before"] == 23 and c["coverage"]["predictions"]["after"] == 16
    assert c["coverage"]["trades"] == {"before": 3, "after": 3, "lost": 0, "gained": 0, "lost_by_reason": {}}
    assert c["backfill"]["predictions"] == {"before": 23, "after": 16, "lost": 7, "gained": 0,
                                            "lost_by_reason": {"after_now": 1, "direction": 5, "unscored": 1}}
    assert c["backfill"]["trades"] == {"before": 4, "after": 3, "lost": 1, "gained": 0,
                                       "lost_by_reason": {"undated": 1}}
    # The retired runner took AstroGrid too; nothing selects through it now.
    assert c["runner"]["predictions"]["before"] == 22 and c["runner"]["predictions"]["after"] is None
    assert c["runner"]["predictions"]["lost_by_reason"] == {
        "after_now": 1, "astrogrid": 1, "direction": 5, "runner_retired": 15}
    with edges.connect() as conn:                       # read-only: nothing written
        assert conn.execute(text("SELECT COUNT(*) FROM trade_postmortems")).scalar() == before_rows


def test_the_parity_script_cannot_write(edges, monkeypatch):
    import scripts.miss_population_parity as parity

    def _write(conn, now, days):
        conn.execute(text("DELETE FROM trade_postmortems"))

    monkeypatch.setattr(parity, "compare", _write)
    with pytest.raises(Exception, match="read-only"):
        parity.run(edges, NOW, 30)
