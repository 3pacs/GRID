"""GRID#1583 decision 1: rescore the stale-zero misses by id, append-only.

Covers the ``prediction_ids`` filter of
:func:`evaluation.realized_outcomes.rescore_predictions` and the run script
``scripts/rescore_stale_zero_misses.py`` (count guard, dry run, apply,
fingerprint of the original rows before and after).
"""

from __future__ import annotations

from datetime import timedelta

import pytest
from sqlalchemy import text

import evaluation.realized_outcomes as ro
import scripts.rescore_stale_zero_misses as script
from evaluation.realized_outcomes import rescore_predictions
from tests.test_realized_outcomes import (
    AFTER,
    TUE,
    _close,
    _engine,
    _ny,
    _row,
    _rows,
    _with_rescore_table,
)


def _seeded():
    eng = _with_rescore_table(_engine())
    with eng.begin() as c:
        # The stale-zero misses: stored miss, exit == entry, pnl 0.
        for pid, ticker in (("z-1", "SPY"), ("z-2", "QQQ"), ("z-3", "IWM")):
            _row(c, pid, ticker, TUE, verdict="miss")
            c.execute(text(
                "UPDATE oracle_predictions SET actual_price = entry_price, actual_move_pct = 0, "
                "pnl_pct = 0 WHERE id = :id"), {"id": pid})
        _row(c, "other", "SPY", TUE, verdict="miss")      # graded, not in the list
        _row(c, "pending", "SPY", TUE)                      # never a candidate
        _close(c, "SPY", TUE, 103.0, _ny(TUE, 19))
        _close(c, "QQQ", TUE, 99.0, _ny(TUE, 19))
        _close(c, "IWM", TUE, 100.4, _ny(TUE, 19))
    return eng


def _rescores(eng) -> dict[str, tuple]:
    with eng.connect() as c:
        return {r[0]: tuple(r[1:]) for r in c.execute(text(
            "SELECT prediction_id, scoring_version, status, verdict, pnl_pct, prior_verdict, "
            "official FROM oracle_prediction_rescores"))}


# ── rescore_predictions(prediction_ids=...) ─────────────────────────────────

def test_ids_limit_the_candidates_and_a_dry_run_writes_nothing():
    eng = _seeded()
    before = _rows(eng)
    run = rescore_predictions(eng, rule=ro.LIVE_RULE, now=AFTER + timedelta(days=5),
                              prediction_ids=["z-1", "z-2", "z-3", "pending", "absent"])
    s = run.summary()
    assert s["mode"] == "dry_run" and s["rows_appended"] == 0
    # Only the three graded listed rows: "other" is not listed, "pending" is not
    # graded, "absent" does not exist.
    assert s["counts"] == {"already_rescored": 0, "hit": 1, "miss": 1, "partial": 1,
                           "rows_to_append": 3}
    assert s["transitions"] == {"miss->hit": 1, "miss->miss": 1, "miss->partial": 1}
    assert _rows(eng) == before
    assert _rescores(eng) == {}


def test_ids_apply_appends_only_those_rows_once_and_never_touches_predictions():
    eng = _seeded()
    before = _rows(eng)
    now = AFTER + timedelta(days=5)
    first = rescore_predictions(eng, rule=ro.LIVE_RULE, now=now, apply=True,
                                prediction_ids=("z-3", "z-1", "z-2", "z-1"))
    second = rescore_predictions(eng, rule=ro.LIVE_RULE, now=now, apply=True,
                                 prediction_ids=["z-1", "z-2", "z-3"])
    assert first.rows_appended == 3 and second.rows_appended == 0
    assert second.counts["already_rescored"] == 3
    assert _rows(eng) == before
    rows = _rescores(eng)
    assert set(rows) == {"z-1", "z-2", "z-3"}
    version = ro.LIVE_RULE.version
    assert rows["z-1"] == (version, "verdict", "hit", 3.0, "miss", 0)
    assert rows["z-2"] == (version, "verdict", "miss", -1.0, "miss", 0)
    assert rows["z-3"][:4] == (version, "verdict", "partial", 0.4)


def test_ids_and_expiry_bounds_combine():
    eng = _seeded()
    run = rescore_predictions(eng, rule=ro.LIVE_RULE, now=AFTER + timedelta(days=5),
                              prediction_ids=["z-1"], expiry_to=TUE - timedelta(days=1))
    assert run.counts["rows_to_append"] == 0


@pytest.mark.parametrize("bad, message", [
    ([], "empty"),
    ("z-1", "not one string"),
    ([f"id-{i}" for i in range(ro.MAX_RESCORE_IDS + 1)], "at most"),
])
def test_bad_id_lists_are_refused(bad, message):
    with pytest.raises(ValueError, match=message):
        rescore_predictions(_seeded(), rule=ro.LIVE_RULE, prediction_ids=bad)


def test_no_ids_keeps_the_full_candidate_set():
    eng = _seeded()
    run = rescore_predictions(eng, rule=ro.LIVE_RULE, now=AFTER + timedelta(days=5))
    assert run.counts["rows_to_append"] == 4             # z-1..z-3 and "other"


# ── scripts/rescore_stale_zero_misses.py ────────────────────────────────────

def test_script_refuses_a_wrong_count_and_runs_nothing():
    eng = _seeded()
    summary, code = script.run(eng, expect=1013, apply=True, ids=["z-1", "z-2", "z-3"])
    assert code == 4 and "expected 1013" in summary["refused"]
    assert "rescore" not in summary
    assert _rescores(eng) == {}


@pytest.mark.parametrize("ids, reason", [
    (["z-1", "z-2", "other"], "pnl 0 missing"),       # a miss whose stored pnl is not 0
    (["z-1", "z-2", "pending"], "not a miss"),
    (["z-1", "z-2", "absent"], "not a prediction"),
])
def test_script_refuses_ids_that_are_not_stored_zero_misses(ids, reason):
    eng = _seeded()
    with eng.begin() as c:
        c.execute(text("UPDATE oracle_predictions SET pnl_pct = -1.5 WHERE id = 'other'"))
    summary, code = script.run(eng, expect=3, apply=True, ids=ids)
    assert code == 5, reason
    assert "nothing run" in summary["refused"] and "rescore" not in summary
    assert _rescores(eng) == {}


def test_script_refuses_a_zero_return_that_is_not_a_miss():
    # pnl_pct = 0 alone is not enough: a hit with a 0 return is not one of the ruling's misses.
    eng = _seeded()
    with eng.begin() as c:
        c.execute(text("UPDATE oracle_predictions SET verdict = 'hit', pnl_pct = 0 WHERE id = 'other'"))
    summary, code = script.run(eng, expect=3, apply=True, ids=["z-1", "z-2", "other"])
    assert code == 5 and summary["stored_zero_misses"] == 2
    assert _rescores(eng) == {}


def test_script_fails_on_a_short_append(monkeypatch):
    eng = _seeded()
    monkeypatch.setattr(script, "appended", lambda *_a, **_k: 2)
    summary, code = script.run(eng, expect=3, apply=True, ids=["z-1", "z-2", "z-3"])
    assert code == 6 and "expected 3" in summary["error"]


def test_script_dry_run_reports_and_writes_nothing():
    eng = _seeded()
    summary, code = script.run(eng, expect=3, apply=False, ids=["z-1", "z-2", "z-3"])
    assert code == 0
    assert summary["rescore"]["mode"] == "dry_run"
    assert summary["rescore"]["counts"]["rows_to_append"] == 3
    assert summary["predictions_unchanged"] is True
    assert summary["predictions_before"]["rows"] == 3
    assert summary["stored_zero_misses"] == 3
    assert "rescore_rows_for_ids" not in summary
    assert _rescores(eng) == {}


def test_script_apply_appends_and_proves_the_originals_unchanged():
    eng = _seeded()
    before = _rows(eng)
    summary, code = script.run(eng, expect=3, apply=True, ids=["z-1", "z-2", "z-3"])
    assert code == 0
    assert summary["rescore"]["rows_appended"] == 3
    assert summary["rescore_rows_for_ids"] == 3
    assert summary["predictions_unchanged"] is True
    assert summary["predictions_before"] == summary["predictions_after"]
    assert summary["rule"] == "oracle_expiry_close_v3"
    assert _rows(eng) == before
    # A second apply appends nothing and still passes.
    again, code = script.run(eng, expect=3, apply=True, ids=["z-1", "z-2", "z-3"])
    assert code == 0 and again["rescore"]["rows_appended"] == 0
    assert again["rescore_rows_for_ids"] == 3


def test_script_fails_when_the_original_rows_change(monkeypatch):
    eng = _seeded()
    real = script.rescore_predictions

    def tampering(engine, **kwargs):
        with engine.begin() as c:
            c.execute(text("UPDATE oracle_predictions SET score_notes = 'x' WHERE id = 'z-1'"))
        return real(engine, **kwargs)

    monkeypatch.setattr(script, "rescore_predictions", tampering)
    summary, code = script.run(eng, expect=3, apply=False, ids=["z-1", "z-2", "z-3"])
    assert code == 3 and summary["predictions_unchanged"] is False


def test_fingerprint_covers_every_column_and_only_the_listed_rows():
    eng = _seeded()
    a = script.fingerprint(eng, ["z-1", "z-2"])
    assert a["rows"] == 2
    with eng.begin() as c:
        c.execute(text("UPDATE oracle_predictions SET confidence = 0.61 WHERE id = 'other'"))
    assert script.fingerprint(eng, ["z-1", "z-2"]) == a
    with eng.begin() as c:
        c.execute(text("UPDATE oracle_predictions SET confidence = 0.61 WHERE id = 'z-2'"))
    assert script.fingerprint(eng, ["z-1", "z-2"]) != a


def test_selector_is_the_documented_postmortem_zero_rule():
    sql = " ".join(script.STALE_ZERO_IDS_SQL.split())
    assert "tp.prediction_id IS NOT NULL" in sql
    assert "(tp.full_analysis->>'actual_return')::numeric = 0" in sql
    assert script._parse_args(["--expect", "1013"]).apply is False


def test_ids_page_through_small_chunks_once_each():
    eng = _seeded()
    with eng.begin() as c:
        _row(c, "z-4", "SPY", TUE - timedelta(days=1), verdict="miss")   # an earlier expiry
        _close(c, "SPY", TUE - timedelta(days=1), 101.0, _ny(TUE - timedelta(days=1), 19))
    ids = ["z-1", "z-2", "z-3", "z-4"]
    for chunk in (1, 2, 3, 100):
        run = rescore_predictions(eng, rule=ro.LIVE_RULE, now=AFTER + timedelta(days=5),
                                  prediction_ids=ids, chunk_size=chunk)
        assert run.counts["rows_to_append"] == 4, chunk
    applied = rescore_predictions(eng, rule=ro.LIVE_RULE, now=AFTER + timedelta(days=5),
                                  prediction_ids=ids, chunk_size=1, apply=True)
    assert applied.rows_appended == 4 and set(_rescores(eng)) == set(ids)
