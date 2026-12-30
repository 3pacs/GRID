"""The regrade changes only grades that an old options price made, and can be undone.

PostgreSQL only: the row filter uses its regular expressions. CI runs this in the "Options Schwab-provenance
PostgreSQL contract" step, which fails on a skip.
"""

from __future__ import annotations

import csv
import gzip
import json
import os
from datetime import date, datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from scripts import regrade_stale_price_signals as regrade
from tests.test_options_column_reads import PUBLIC_DAY, SOURCES, _block, _close, db  # noqa: F401

pytestmark = pytest.mark.parametrize("db", ["pg"], indirect=True)
SIGNAL_DAY = PUBLIC_DAY + timedelta(days=10)    # both legs then fall on the old public day (spot 600)
SCORED = datetime(2026, 12, 20, tzinfo=timezone.utc)
FIXED = datetime(2026, 12, 30, tzinfo=timezone.utc)


@pytest.fixture
def graded(db):  # noqa: F811
    ddl = _block("CREATE TABLE IF NOT EXISTS signal_sources (", "\n);")
    with db.begin() as conn:
        conn.execute(text(ddl))
        for offset in range(-3, 16):
            _close(conn, "YF:SPY:close", "TIINGO", SIGNAL_DAY + timedelta(days=offset), 500.0 + 3 * offset)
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


def _digest(engine) -> str:
    return regrade.run(engine, fix_live_at=FIXED)[0]["plan_digest"]


def _apply(engine, path, expect: str | None = None):
    return regrade.run(engine, fix_live_at=FIXED, apply=True, expect=expect or _digest(engine), evidence=str(path))


def _state(path) -> str:
    return json.loads(regrade._receipt_path(str(path)).read_text())["state"]


def test_apply_changes_the_affected_grade_and_undo_restores_it(graded, tmp_path) -> None:
    _add(graded, 1)
    _add(graded, 2, value='{"direction": "PUT"}')
    before, saved = _rows(graded), str(tmp_path / "old.csv.gz")

    summary, code = regrade.run(graded, fix_live_at=FIXED)
    assert (code, summary["to_change"]) == (0, 2) and _rows(graded) == before
    summary, code = _apply(graded, saved, summary["plan_digest"])
    assert (code, summary["written"]) == (0, 2)
    after = _rows(graded)
    assert after[1][:2] == ("CORRECT", 4.2) and after[2][:2] == ("WRONG", 4.2)   # 500 to 521
    with gzip.open(saved, "rt") as fh:
        assert "WRONG,0" in fh.read()
    assert _state(saved) == "committed"
    for path in (saved, regrade._receipt_path(saved)):
        assert os.stat(path).st_mode & 0o777 == 0o600

    # A second run finds nothing left to change.
    assert regrade.run(graded, fix_live_at=FIXED)[0]["to_change"] == 0
    summary, code = regrade.undo(graded, saved)
    assert code == 0 and _rows(graded) == before and _state(saved) == "undone"
    assert regrade.undo(graded, saved)[1] == 7


@pytest.mark.parametrize(("change", "reason"), [
    ({"ret": "2.5"}, "old_price_does_not_reproduce_the_grade"),
    ({"day": PUBLIC_DAY - timedelta(days=5)}, "not_affected"),               # eval day is close to its row
    ({"value": '{"direction": "?"}'}, "direction_unknown"),
    ({"source": "insider", "value": '{"direction": "buy", "price": 600}', "day": SIGNAL_DAY - timedelta(days=3)},
     "regrade"),
    ({"source": "insider", "value": '{"direction": "buy", "price": 300}', "ret": "100"},
     "signal_price_on_another_basis"),
    ({"day": SIGNAL_DAY + timedelta(days=60)}, "no_completed_close"),
    ({"at": None}, "no_scoring_time"),
    ({"ret": "NaN"}, "old_price_does_not_reproduce_the_grade"),
    ({"source": "insider", "value": '{"direction": "buy", "price": "NaN"}'}, None),
])
def test_each_row_is_judged_on_its_evidence(graded, change, reason) -> None:
    _add(graded, 1, **change)
    summary, code = regrade.run(graded, fix_live_at=FIXED)
    assert code == 0
    if reason is None:
        assert summary["to_change"] == 0
    else:
        assert summary["reasons"] == {reason: 1}


def test_an_old_price_that_is_not_a_number_reproduces_nothing(graded) -> None:
    """PostgreSQL sorts NaN above every number, so ``spot_price > 0`` lets it through."""
    _add(graded, 1)
    with graded.begin() as conn:
        conn.execute(text("UPDATE options_daily_signals SET spot_price = 'NaN'"))
    assert regrade.run(graded, fix_live_at=FIXED)[0]["reasons"] == {"old_price_does_not_reproduce_the_grade": 1}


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


@pytest.mark.parametrize(("offset", "factor", "reason"), [
    (7, 1.0001, "regrade"),             # every capture of the session agrees
    (7, 1.002, "closes_disagree"),      # the day before must not stand in for the last day
    (0, 1.002, "closes_disagree"),
    (3, 1.002, "regrade"),              # neither leg uses that day
])
def test_every_capture_of_a_close_must_agree(graded, offset, factor, reason) -> None:
    _add(graded, 1)
    with graded.begin() as conn:
        _close(conn, "YF:SPY:close", "yfinance", SIGNAL_DAY + timedelta(days=offset), (500.0 + 3 * offset) * factor)
    assert regrade.run(graded, fix_live_at=FIXED)[0]["reasons"] == {reason: 1}


@pytest.mark.parametrize(("sql", "reason"), [
    ("DELETE FROM raw_series WHERE obs_date = :d", "no_completed_close"),            # the day before is on record
    ("UPDATE raw_series SET pull_timestamp = pull_timestamp - interval '6 hours' WHERE obs_date = :d",
     "no_completed_close"),                                                          # taken before the close
    ("UPDATE raw_series SET source_id = :yahoo WHERE obs_date = :d", "only_yahoo_close"),
])
def test_only_the_days_own_completed_close_is_used(graded, sql, reason) -> None:
    _add(graded, 1)
    with graded.begin() as conn:
        params = {"d": SIGNAL_DAY + timedelta(days=7)} | ({"yahoo": SOURCES["yfinance"]} if ":yahoo" in sql else {})
        conn.execute(text(sql), params)
    assert regrade.run(graded, fix_live_at=FIXED)[0]["reasons"] == {reason: 1}


@pytest.mark.parametrize("sources", [("yfinance",), ("yfinance", "TIINGO")])
def test_an_index_keeps_its_grade(graded, sources) -> None:
    """The shared reader lets Yahoo alone price an index; the repair doesn't. Tiingo sells no index: a TIINGO
    row under one is another instrument's price, which the reader drops, so it can't vouch for Yahoo's."""
    _add(graded, 1)
    with graded.begin() as conn:
        for sql in ("DELETE FROM raw_series", "UPDATE signal_sources SET ticker = '^SPX'",
                    "UPDATE options_daily_signals SET ticker = '^SPX'"):
            conn.execute(text(sql))
        for offset in (0, 7):
            for source in sources:
                _close(conn, "YF:^SPX:close", source, SIGNAL_DAY + timedelta(days=offset), 500.0 + 3 * offset)
    assert regrade.run(graded, fix_live_at=FIXED)[0]["reasons"] == {"only_yahoo_close": 1}


def test_a_weekend_day_uses_the_session_before_it(graded, tmp_path) -> None:
    saturday = SIGNAL_DAY + timedelta(days=(5 - SIGNAL_DAY.weekday()) % 7)
    _add(graded, 1, day=saturday)
    path = str(tmp_path / "e.gz")
    assert regrade.run(graded, fix_live_at=FIXED, evidence=path)[0]["reasons"] == {"regrade": 1}
    with gzip.open(path, "rt") as fh:
        row = next(csv.DictReader(fh))
    assert row["entry_day"] == (saturday - timedelta(days=1)).isoformat()
    assert row["eval_day"] == (saturday + timedelta(days=6)).isoformat()


def test_nothing_is_written_while_new_grades_still_use_an_old_price(graded, tmp_path) -> None:
    _add(graded, 1)
    _add(graded, 2, at=FIXED + timedelta(hours=1))
    before = _rows(graded)
    summary, code = _apply(graded, tmp_path / "a.gz")
    assert (code, summary["affected_after_fix"]) == (5, 1) and _rows(graded) == before


def test_another_plan_of_the_same_size_writes_nothing(graded, tmp_path) -> None:
    _add(graded, 1)
    reviewed = _digest(graded)
    with graded.begin() as conn:
        conn.execute(text("UPDATE signal_sources SET id = 2"))
    before = _rows(graded)
    summary, code = _apply(graded, tmp_path / "a.gz", reviewed)
    assert (code, summary["to_change"]) == (4, 1) and _rows(graded) == before
    later = FIXED + timedelta(hours=1)
    assert regrade.run(graded, fix_live_at=later)[0]["plan_digest"] != _digest(graded)


@pytest.mark.parametrize("change", [
    "outcome_return = 7", "signal_value = '{\"direction\": \"PUT\"}'", "ticker = 'QQQ'", "signal_type = 'OTHER'",
    "signal_date = signal_date - 1", "source_type = 'insider'", "source_id = 'other'",
])
def test_a_row_that_changes_after_the_read_rolls_everything_back(graded, tmp_path, monkeypatch, change) -> None:
    _add(graded, 1)
    _add(graded, 2)
    real = regrade._write

    def raced(conn, rows):
        with graded.begin() as other:
            other.execute(text("UPDATE signal_sources SET " + change + " WHERE id = 2"))
        return real(conn, rows)

    monkeypatch.setattr(regrade, "_write", raced)
    before = _rows(graded)[1]
    assert _apply(graded, tmp_path / "b.gz")[1] == 6
    assert _rows(graded)[1] == before and _state(tmp_path / "b.gz") == "rolled_back"
    assert regrade.undo(graded, str(tmp_path / "b.gz"))[1] == 7


def test_a_failed_write_is_recorded_and_changes_nothing(graded, tmp_path, monkeypatch) -> None:
    _add(graded, 1)
    before, real = _rows(graded), regrade._write

    def broken(conn, rows):
        real(conn, rows)
        raise OSError("connection lost")

    monkeypatch.setattr(regrade, "_write", broken)
    with pytest.raises(OSError):
        _apply(graded, tmp_path / "b.gz")
    assert _rows(graded) == before and _state(tmp_path / "b.gz") == "rolled_back"


@pytest.mark.parametrize("failing", [1, 2])    # the evidence, then the receipt
def test_nothing_is_written_when_the_old_grades_cannot_be_saved(graded, tmp_path, monkeypatch, failing) -> None:
    _add(graded, 1)
    before, digest, real, calls = _rows(graded), _digest(graded), regrade._save_new, []

    def full(path, data):
        calls.append(path)
        if len(calls) == failing:
            raise OSError("no space left on device")
        real(path, data)

    monkeypatch.setattr(regrade, "_save_new", full)
    with pytest.raises(OSError):
        _apply(graded, tmp_path / "b.gz", digest)
    assert len(calls) == failing and _rows(graded) == before


def test_undo_refuses_a_changed_file_another_database_or_a_changed_row(graded, tmp_path) -> None:
    _add(graded, 1)
    _add(graded, 2)
    path = tmp_path / "b.gz"
    assert _apply(graded, path)[1] == 0
    after, saved, receipt = _rows(graded), path.read_bytes(), regrade._receipt_path(str(path))
    path.write_bytes(saved + b"x")
    assert regrade.undo(graded, str(path))[1] == 7
    path.write_bytes(saved)
    good = receipt.read_text()
    receipt.write_text(good.replace('"cluster": "', '"cluster": "9'))
    assert regrade.undo(graded, str(path))[1] == 7
    receipt.write_text(good)
    assert _rows(graded) == after

    with graded.begin() as conn:
        conn.execute(text("UPDATE signal_sources SET signal_value = '{}' WHERE id = 2"))
    assert regrade.undo(graded, str(path))[1] == 6
    assert _rows(graded) == after and _state(path) == "committed"


def test_undo_settles_a_regrade_whose_end_was_not_recorded(graded, tmp_path, monkeypatch) -> None:
    """The process died after the commit: the receipt still says "writing"."""
    _add(graded, 1)
    before, path = _rows(graded), tmp_path / "b.gz"
    with monkeypatch.context() as patch:
        patch.setattr(regrade, "_set_state", lambda *_: None)
        assert _apply(graded, path)[1] == 0
    assert _state(path) == "writing" and _rows(graded) != before
    assert regrade.undo(graded, str(path))[1] == 0 and _rows(graded) == before


def test_saved_grades_are_never_overwritten(graded, tmp_path) -> None:
    _add(graded, 1)
    path = tmp_path / "old.csv.gz"
    path.write_bytes(b"kept")
    with pytest.raises(FileExistsError):
        _apply(graded, path)
    assert path.read_bytes() == b"kept" and _rows(graded)[1][0] == "WRONG"


def test_a_hidden_schwab_day_is_never_the_old_price(graded) -> None:
    """The seeded Schwab row is newer than the public one: the rebuilt lookup must not see it."""
    _add(graded, 1)
    with graded.begin() as conn:
        conn.execute(text("UPDATE options_daily_signals SET spot_price = 777 WHERE signal_date > :d"), {"d": PUBLIC_DAY})
    assert regrade.run(graded, fix_live_at=FIXED)[0]["reasons"] == {"regrade": 1}
