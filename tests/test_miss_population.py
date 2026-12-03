"""The recordable-miss population has one rule and one home (intelligence/miss_population.py, slice E PR 1).

Before 2026-12-03 about ten places spelled "which miss gets a postmortem", and not the same way: the parallel
runner and the writer accepted AstroGrid, no selector checked the direction, and the windows read
``date.today()`` or ``CURRENT_DATE``. These tests cross the module's interface (the rule, the window, the SQL
builder and the in-memory store adapter) and every caller's use of it; tests/test_miss_population_pg.py proves
the PostgreSQL adapter selects exactly the rows the in-memory one does.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

os.environ.setdefault("DB_PASSWORD", "ci_placeholder_pw")

import intelligence.postmortem as pm_mod
from evaluation.realized_outcomes import GRADEABLE_DIRECTIONS
from intelligence import miss_population as mp
from intelligence.miss_population import (
    PREDICTIONS,
    TRADES,
    Candidate,
    Coverage,
    InMemoryMissStore,
    Window,
    is_recordable,
    population_sql,
    refusal,
)

NOW = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)


def _pred(pid="p", *, scored_at=NOW - timedelta(days=1), verdict="miss", pnl=-2.0, direction="CALL", flow=None):
    row = {"id": pid, "verdict": verdict, "pnl_pct": pnl, "direction": direction, "scored_at": scored_at}
    if flow is not None:
        row["flow_context"] = flow
    return row


def _trade(tid=1, *, closed_at=NOW - timedelta(days=1), outcome="LOSS", ret=-0.4):
    return {"id": tid, "outcome": outcome, "actual_return": ret, "closed_at": closed_at}


# ── the rule ────────────────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("row,recordable", [
    (_pred(), True),
    (_pred(pnl=0.0), True),                                      # a measured 0 is a value
    (_pred(pnl=Decimal("-1.5")), True),
    (_pred(pid="astrogrid:2026-11-30:mars"), False),             # AstroGrid: excluded everywhere (Q2)
    (_pred(pid="xastrogrid:1"), True),                           # only the prefix
    (_pred(verdict="hit"), False),
    (_pred(verdict="partial"), False),
    (_pred(verdict=None), False),
    (_pred(pnl=None), False),
    (_pred(pnl=float("nan")), False),
    (_pred(pnl=float("inf")), False),
    (_pred(pnl=float("-inf")), False),
    (_pred(pnl=""), False),
    (_pred(pnl=True), False),
    (_pred(direction="NEUTRAL"), False),
    (_pred(direction="NONE"), False),
    (_pred(direction="pending_analysis"), False),
    (_pred(direction="call"), False),                            # read, never rewritten: exact values
    (_pred(direction=None), False),
    (_pred(scored_at=None), False),
    (_pred(flow={"private_use": "schwab"}), False),              # not in the visible view
    (_pred(flow={"private_use": "other"}), True),
    (_pred(flow={}), True),
    (_pred(pid=None), False),
])
def test_the_prediction_rule(row, recordable):
    assert is_recordable(PREDICTIONS, row) is recordable
    assert (refusal(PREDICTIONS, row) is None) is recordable


@pytest.mark.parametrize("direction", sorted(GRADEABLE_DIRECTIONS))
def test_every_gradeable_direction_of_the_grading_module_is_recordable(direction):
    # The same mapping evaluation/realized_outcomes grades by: CALL, PUT, BULLISH, BEARISH.
    assert is_recordable(PREDICTIONS, _pred(direction=direction))
    assert GRADEABLE_DIRECTIONS == {"CALL", "PUT", "BULLISH", "BEARISH"}


@pytest.mark.parametrize("row,recordable", [
    (_trade(), True),
    (_trade(outcome="EXPIRED"), True),
    (_trade(ret=0), True),                                       # a measured 0 is a value
    (_trade(ret=Decimal("-0.62")), True),
    (_trade(outcome="WIN"), False),
    (_trade(outcome=None), False),
    (_trade(ret=None), False),
    (_trade(ret=Decimal("NaN")), False),
    (_trade(ret=float("nan")), False),
    (_trade(ret=Decimal("1e400")), False),                       # storable in NUMERIC, not a return
    (_trade(ret=1e300), False),                                  # the SQL twin: ABS(x) < 1e300
    (_trade(ret=-9.99e299), True),
])
def test_the_trade_rule_is_todays(row, recordable):
    assert is_recordable(TRADES, row) is recordable


def test_an_unknown_source_is_an_error():
    with pytest.raises(ValueError):
        refusal("hypotheses", {})
    with pytest.raises(ValueError):
        population_sql("hypotheses", Window(now=NOW))


# ── the window derives from an aware now ────────────────────────────────────────────────────────────


def test_the_window_needs_an_aware_now():
    with pytest.raises(ValueError):
        Window(now=datetime(2026, 12, 3, 12, 0))
    with pytest.raises(ValueError):
        Window.last_days(datetime(2026, 12, 3, 12, 0), 30)
    with pytest.raises(ValueError):
        Window(now=NOW, since=datetime(2026, 11, 1))


def test_the_last_days_window_is_inclusive_at_both_ends_and_never_reaches_past_now():
    w = Window.last_days(NOW, 30)
    assert w.since == NOW - timedelta(days=30) and w.now == NOW and w.before is None
    assert w.contains(NOW) and w.contains(NOW - timedelta(days=30))
    assert not w.contains(NOW - timedelta(days=30, seconds=1))
    assert not w.contains(NOW + timedelta(seconds=1))            # a miss dated after now: never
    assert not w.contains(None)


def test_the_window_is_the_same_instant_in_any_zone():
    eastern = NOW.astimezone(timezone(timedelta(hours=-5)))
    assert Window.last_days(eastern, 30) == Window.last_days(NOW, 30)


def test_date_bounds_are_utc_days():
    w = Window.between_dates(NOW, on_or_after=date(2026, 5, 1), before=date(2026, 6, 1))
    assert w.since == datetime(2026, 5, 1, tzinfo=timezone.utc)
    assert w.before == datetime(2026, 6, 1, tzinfo=timezone.utc)
    assert w.contains(datetime(2026, 5, 31, 23, 59, tzinfo=timezone.utc))
    assert not w.contains(datetime(2026, 6, 1, tzinfo=timezone.utc))


def test_the_sql_binds_every_value_and_reads_no_database_clock():
    sql, params = population_sql(PREDICTIONS, Window.last_days(NOW, 30), unrecorded=True)
    assert params == {"mp_now": NOW, "mp_since": NOW - timedelta(days=30)}
    assert "CURRENT_DATE" not in sql and "now()" not in sql.lower()
    assert str(NOW.year) not in sql                              # no value spliced into the text
    assert "src.direction IN ('BEARISH', 'BULLISH', 'CALL', 'PUT')" in sql
    assert "src.id NOT LIKE 'astrogrid:%'" in sql
    assert "src.scored_at IS NOT NULL" in sql and "src.verdict = 'miss'" in sql
    assert "pnl_pct::float8 NOT IN ('NaN'::float8, 'Infinity'::float8, '-Infinity'::float8)" in sql
    assert "NOT EXISTS (SELECT 1 FROM trade_postmortems tp_r WHERE tp_r.prediction_id = src.id)" in sql
    assert sql.startswith("FROM (SELECT schwab_o.* FROM oracle_predictions schwab_o")   # the visible view
    tsql, _ = population_sql(TRADES, Window(now=NOW))
    assert "src.outcome IN ('LOSS', 'EXPIRED')" in tsql and "ABS(src.actual_return) < 1e300" in tsql
    assert "::float8" not in tsql                                 # NUMERIC compared in NUMERIC
    assert "trade_postmortems" not in tsql                        # unrecorded=False: every recordable miss


# ── the in-memory adapter ───────────────────────────────────────────────────────────────────────────


def _store():
    return InMemoryMissStore(
        predictions=[
            _pred("new", scored_at=NOW - timedelta(hours=1)),
            _pred("mid", scored_at=NOW - timedelta(days=2)),
            _pred("tie-a", scored_at=NOW - timedelta(days=3)),
            _pred("tie-b", scored_at=NOW - timedelta(days=3)),
            _pred("may", scored_at=datetime(2026, 5, 20, 21, 0, tzinfo=timezone.utc)),
            _pred("astrogrid:x", scored_at=NOW - timedelta(days=1)),
            _pred("neutral", direction="NEUTRAL"),
            _pred("future", scored_at=NOW + timedelta(hours=1)),
            _pred("done", scored_at=NOW - timedelta(days=4)),
            _pred("told", scored_at=NOW - timedelta(days=5)),
        ],
        trades=[_trade(1), _trade(2, outcome="WIN"), _trade(3, closed_at=None)],
        records=[{"prediction_id": "done", "narrated": False}, {"prediction_id": "told", "narrated": True}],
    )


def test_unrecorded_is_newest_first_with_id_ties_and_honours_the_limit():
    store = _store()
    w = Window.last_days(NOW, 30)
    assert [c.id for c in store.unrecorded(PREDICTIONS, w)] == ["new", "mid", "tie-b", "tie-a"]
    assert [c.id for c in store.unrecorded(PREDICTIONS, w, limit=2)] == ["new", "mid"]
    assert store.count_unrecorded(PREDICTIONS, w) == 4 and store.count_unrecorded(PREDICTIONS, w, bound=3) == 3
    assert [c.id for c in store.unrecorded(TRADES, w)] == [1]


def test_keyset_pages_walk_every_unrecorded_miss_once():
    store = _store()
    w = Window(now=NOW)
    seen, after = [], None
    while True:
        page = store.unrecorded_page(PREDICTIONS, w, after=after, page_size=2)
        if not page:
            break
        seen += [c.id for c in page]
        after = (page[-1].miss_at, page[-1].id)
    assert seen == ["new", "mid", "tie-b", "tie-a", "may"]
    assert store.unrecorded_by_month(PREDICTIONS, w) == {"2026-05": 1, "2026-11": 2, "2026-12": 2}


def test_coverage_counts_recordable_recorded_and_narrated():
    assert _store().coverage(PREDICTIONS, Window.last_days(NOW, 30)) == Coverage(eligible=6, recorded=2, narrated=1)


def test_the_window_moves_with_now():
    store = _store()
    later = NOW + timedelta(days=29)        # its window starts at NOW - 1 day
    assert [c.id for c in store.unrecorded(PREDICTIONS, Window.last_days(later, 30))] == ["future", "new"]
    assert [c.id for c in store.unrecorded(PREDICTIONS, Window.last_days(NOW + timedelta(days=60), 30))] == []


# ── every caller selects through the module: AstroGrid and non-gradeable rows never reach a writer ────


def _population_with_excluded_rows():
    return InMemoryMissStore(
        predictions=[
            _pred("ok", scored_at=NOW - timedelta(days=1)),
            _pred("astrogrid:2026-12-02:venus", scored_at=NOW - timedelta(days=1)),
            _pred("neutral", direction="NEUTRAL", scored_at=NOW - timedelta(days=1)),
            _pred("old", scored_at=NOW - timedelta(days=45)),
        ],
        trades=[_trade(5, closed_at=NOW - timedelta(days=2)), _trade(6, closed_at=NOW - timedelta(days=45))],
    )


class _NoNarrationEngine:
    def connect(self):
        class _Conn:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, stmt, params=None):
                res = MagicMock()
                res.fetchall.return_value = []
                return res

        return _Conn()


def _batch_written(monkeypatch, now):
    monkeypatch.setattr(pm_mod, "_ensure_tables", lambda _e: None)
    monkeypatch.setattr(pm_mod, "_log_aggregate_patterns", lambda *_a, **_k: None)
    written: list = []

    def _record(_e, ident, **_k):
        written.append(ident)
        return SimpleNamespace(ticker="X", failure_category="c", actual_return=-0.1, which_signals_were_wrong=[])

    monkeypatch.setattr(pm_mod, "generate_prediction_postmortem", _record)
    monkeypatch.setattr(pm_mod, "generate_postmortem", _record)
    pm_mod.batch_postmortem(_NoNarrationEngine(), days=30, now=now, population=_population_with_excluded_rows())
    return written


def test_the_batch_selects_only_recordable_misses_of_its_window(monkeypatch):
    assert _batch_written(monkeypatch, NOW) == [5, "ok"]


def test_the_batch_window_derives_from_now(monkeypatch):
    assert _batch_written(monkeypatch, NOW - timedelta(days=20)) == [6, "old"]


def test_the_batch_without_now_reads_the_clock_seam(monkeypatch):
    monkeypatch.setattr(pm_mod, "_utcnow", lambda: NOW)
    monkeypatch.setattr(pm_mod, "_ensure_tables", lambda _e: None)
    monkeypatch.setattr(pm_mod, "_log_aggregate_patterns", lambda *_a, **_k: None)
    seen: list = []

    class _Spy(InMemoryMissStore):
        def unrecorded(self, source, window, *, limit=None):
            seen.append(window)
            return []

    pm_mod.batch_postmortem(_NoNarrationEngine(), days=30, population=_Spy())
    assert seen and all(w == Window.last_days(NOW, 30) for w in seen)


def test_coverage_counts_only_recordable_misses_and_its_window_derives_from_now():
    cov = pm_mod.postmortem_coverage(object(), days=30, now=NOW, population=_population_with_excluded_rows())
    assert cov["predictions"] == {"eligible": 1, "recorded": 0, "narrated": 0, "not_analysed": 1}
    assert cov["trades"] == {"eligible": 1, "recorded": 0, "narrated": 0, "not_analysed": 1}
    earlier = pm_mod.postmortem_coverage(object(), days=30, now=NOW - timedelta(days=20),
                                         population=_population_with_excluded_rows())
    assert earlier["predictions"]["eligible"] == 1 and earlier["eligible"] == 2   # "old" and trade 6 instead


def test_the_backfill_counts_and_records_only_recordable_misses():
    import scripts.postmortem_backfill as bf

    store = _population_with_excluded_rows()
    counts = bf.count_unrecorded(object(), now=NOW, store=store)
    assert counts["predictions"]["total"] == 2 and counts["trades"]["total"] == 2   # "ok" and "old"; 5 and 6
    written: list = []
    stats = bf.run_backfill(object(), now=NOW, store=store, writers={
        PREDICTIONS: lambda _e, i, **k: written.append(i) or "pm",
        TRADES: lambda _e, i, **k: written.append(i) or "pm",
    })
    assert written == ["ok", "old", 5, 6]
    assert stats == {"selected": 4, "written": 4, "skipped": 0, "errors": 0, "stopped": 0}


def test_the_backfill_window_derives_from_now():
    import scripts.postmortem_backfill as bf

    store = _population_with_excluded_rows()
    assert list(bf.iter_unrecorded(object(), PREDICTIONS, now=NOW - timedelta(days=10), store=store)) == ["old"]
    assert list(bf.iter_unrecorded(object(), PREDICTIONS, scored_before=date(2026, 11, 1),
                                   now=NOW, store=store)) == ["old"]


def test_the_parallel_runner_is_retired():
    # Nothing in cron, systemd, Hermes or the docs ran it (PR body); its population ignored AstroGrid.
    import importlib.util

    assert importlib.util.find_spec("scripts.parallel_postmortem_runner") is None


def test_candidates_carry_the_miss_instant():
    store = InMemoryMissStore(predictions=[_pred("a", scored_at=NOW - timedelta(days=1))])
    assert store.unrecorded(PREDICTIONS, Window(now=NOW)) == [Candidate("a", NOW - timedelta(days=1))]
    assert mp.miss_at_sql(PREDICTIONS) == "src.scored_at" and mp.miss_at_sql(TRADES) == "src.closed_at"
