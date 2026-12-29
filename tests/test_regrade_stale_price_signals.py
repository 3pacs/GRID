"""The regrade changes only grades that an old options price made, and can be undone.

PostgreSQL only: the row filter uses its regular expressions. CI runs this in the "Options Schwab-provenance
PostgreSQL contract" step, which fails on a skip.
"""

from __future__ import annotations

import gzip
from datetime import date, datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from scripts import regrade_stale_price_signals as regrade
from tests.test_options_column_reads import PUBLIC_DAY, _block, _close, db  # noqa: F401

pytestmark = pytest.mark.parametrize("db", ["pg"], indirect=True)
SIGNAL_DAY = PUBLIC_DAY + timedelta(days=10)    # both legs then fall on the old public day (spot 600)
SCORED = datetime(2026, 12, 20, tzinfo=timezone.utc)
FIXED = datetime(2026, 12, 30, tzinfo=timezone.utc)


@pytest.fixture
def graded(db):  # noqa: F811
    ddl = _block("CREATE TABLE IF NOT EXISTS signal_sources (", "\n);")
    with db.begin() as conn:
        conn.execute(text(ddl))
        for offset in range(-3, 14):
            _close(conn, "YF:SPY:close", "yfinance", SIGNAL_DAY + timedelta(days=offset), 500.0 + 3 * offset)
    return db


def _add(engine, row_id: int, *, ret: str = "0.0000", outcome: str = "WRONG", day: date = SIGNAL_DAY,
         value: str = '{"direction": "CALL"}', source: str = "options_flow", at: datetime | None = SCORED) -> None:
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO signal_sources (id, source_type, source_id, ticker, signal_date, signal_type, signal_value, "
            "outcome, outcome_return, scored_at, created_at) VALUES (:id, :s, :sid, 'SPY', :d, 'UNUSUAL_OPTIONS', :v, "
            ":o, CAST(:r AS NUMERIC), CAST(:at AS TIMESTAMPTZ), now())"),
            {"id": row_id, "s": source, "sid": f"s{row_id}", "d": day, "v": value, "o": outcome, "r": ret, "at": at})


def _rows(engine) -> dict[int, tuple]:
    with engine.connect() as conn:
        return {r[0]: (r[1], round(float(r[2]), 4), r[3]) for r in conn.execute(text(
            "SELECT id, outcome, outcome_return, scored_at FROM signal_sources ORDER BY id"))}


def test_apply_changes_the_affected_grade_and_undo_restores_it(graded, tmp_path) -> None:
    _add(graded, 1)
    _add(graded, 2, value='{"direction": "PUT"}')
    before, saved = _rows(graded), str(tmp_path / "old.csv.gz")

    summary, code = regrade.run(graded, fix_live_at=FIXED)
    assert (code, summary["to_change"]) == (0, 2) and _rows(graded) == before
    summary, code = regrade.run(graded, fix_live_at=FIXED, apply=True, expect=2, evidence=saved)
    assert (code, summary["written"]) == (0, 2)
    after = _rows(graded)
    assert after[1][:2] == ("CORRECT", 4.2) and after[2][:2] == ("WRONG", 4.2)   # 500 to 521
    with gzip.open(saved, "rt") as fh:
        assert "WRONG,0" in fh.read()

    # A second run finds nothing left to change.
    assert regrade.run(graded, fix_live_at=FIXED)[0]["to_change"] == 0
    summary, code = regrade.undo(graded, saved, datetime.fromisoformat(summary["regraded_at"]))
    assert code == 0 and _rows(graded) == before


@pytest.mark.parametrize(("change", "reason"), [
    ({"ret": "2.5"}, "old_price_does_not_reproduce_the_grade"),
    ({"day": PUBLIC_DAY - timedelta(days=5)}, "not_affected"),               # eval day is close to its row
    ({"value": '{"direction": "?"}'}, "direction_unknown"),
    ({"source": "insider", "value": '{"direction": "buy", "price": 600}', "day": SIGNAL_DAY - timedelta(days=3)},
     "regrade"),
    ({"source": "insider", "value": '{"direction": "buy", "price": 300}', "ret": "100"},
     "signal_price_on_another_basis"),
    ({"day": SIGNAL_DAY + timedelta(days=60)}, "no_public_close"),
    ({"at": None}, "no_scoring_time"),
    ({"ret": "NaN"}, "old_price_does_not_reproduce_the_grade"),
])
def test_each_row_is_judged_on_its_evidence(graded, change, reason) -> None:
    _add(graded, 1, **change)
    summary, code = regrade.run(graded, fix_live_at=FIXED)
    assert code == 0 and summary["reasons"] == {reason: 1}


def test_a_split_between_the_closes_keeps_the_stored_grade(graded) -> None:
    _add(graded, 1)
    with graded.begin() as conn:
        conn.execute(text("UPDATE raw_series SET value = value / 8 WHERE obs_date >= :d"),
                     {"d": SIGNAL_DAY + timedelta(days=3)})
    assert regrade.run(graded, fix_live_at=FIXED)[0]["reasons"] == {"split_sized_jump": 1}


def test_a_recorded_split_too_small_to_look_like_one_keeps_the_stored_grade(graded) -> None:
    """FDX, 2026-06-01: a factor of 1.241 is under SPLIT_JUMP."""
    _add(graded, 1)
    with graded.begin() as conn:
        _close(conn, "YF:SPY:split_factor", "yfinance", SIGNAL_DAY + timedelta(days=2), 1.241)
    assert regrade.run(graded, fix_live_at=FIXED)[0]["reasons"] == {"recorded_split": 1}


@pytest.mark.parametrize(("factor", "reason", "eval_offset"), [
    (1.0005, "regrade", 7),     # both sources report the session: agreement is enough
    (1.02, "regrade", 6),       # they disagree on the last day: the day before stands in
])
def test_closes_held_from_two_sources(graded, tmp_path, factor, reason, eval_offset) -> None:
    _add(graded, 1)
    with graded.begin() as conn:
        _close(conn, "YF:SPY:close", "TIINGO", SIGNAL_DAY + timedelta(days=7), 521.0 * factor)
    path = str(tmp_path / "e.gz")
    assert regrade.run(graded, fix_live_at=FIXED, evidence=path)[0]["reasons"] == {reason: 1}
    with gzip.open(path, "rt") as fh:
        assert fh.read().strip().endswith((SIGNAL_DAY + timedelta(days=eval_offset)).isoformat())


def test_a_day_only_tiingo_holds_is_used(graded) -> None:
    _add(graded, 1)
    with graded.begin() as conn:
        conn.execute(text("UPDATE raw_series SET source_id = 1"))
    assert regrade.run(graded, fix_live_at=FIXED)[0]["reasons"] == {"regrade": 1}


def test_nothing_is_written_while_new_grades_still_use_an_old_price(graded, tmp_path) -> None:
    _add(graded, 1)
    _add(graded, 2, at=FIXED + timedelta(hours=1))
    before = _rows(graded)
    summary, code = regrade.run(graded, fix_live_at=FIXED, apply=True, expect=1, evidence=str(tmp_path / "a.gz"))
    assert (code, summary["affected_after_fix"]) == (5, 1) and _rows(graded) == before


def test_a_wrong_count_or_a_changed_row_writes_nothing(graded, tmp_path, monkeypatch) -> None:
    _add(graded, 1)
    _add(graded, 2, value='{"direction": "PUT"}')
    before = _rows(graded)
    assert regrade.run(graded, fix_live_at=FIXED, apply=True, expect=9, evidence=str(tmp_path / "a.gz"))[1] == 4
    assert _rows(graded) == before

    real = regrade._write

    def raced(conn, rows):
        return real(conn, [{**rows[0], "was_ret": "7"}, *rows[1:]])

    monkeypatch.setattr(regrade, "_write", raced)
    assert regrade.run(graded, fix_live_at=FIXED, apply=True, expect=2, evidence=str(tmp_path / "b.gz"))[1] == 6
    assert _rows(graded) == before


def test_saved_grades_are_never_overwritten(graded, tmp_path) -> None:
    _add(graded, 1)
    path = tmp_path / "old.csv.gz"
    path.write_bytes(b"kept")
    with pytest.raises(FileExistsError):
        regrade.run(graded, fix_live_at=FIXED, apply=True, expect=1, evidence=str(path))
    assert path.read_bytes() == b"kept" and _rows(graded)[1][0] == "WRONG"


def test_a_hidden_schwab_day_is_never_the_old_price(graded) -> None:
    """The seeded Schwab row is newer than the public one: the rebuilt lookup must not see it."""
    _add(graded, 1)
    with graded.begin() as conn:
        conn.execute(text("UPDATE options_daily_signals SET spot_price = 777 WHERE signal_date > :d"), {"d": PUBLIC_DAY})
    assert regrade.run(graded, fix_live_at=FIXED)[0]["reasons"] == {"regrade": 1}
