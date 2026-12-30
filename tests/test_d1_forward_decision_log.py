"""The forward D1 decision-log writer and comparison runner, without a database (GRID #1131).

* **Switched off.** No window-open receipt is committed; both refuse before a connection is made or a file exists.
* **Side, strength and quintile** follow rule 5's adjusted closes and ``analysis.d1_ranking``.
* **The log** is appended once, chained, and read back by the frozen reader.
* **The cause** a stopped company is reported under.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from analysis import d1_forward_look as LK
from analysis import d1_forward_universe as FU
from analysis import d1_ranking as K
from analysis import d1_selection as S
from evals.e2v3 import d1_stream as T
from evals.e2v4 import d1_reader as DR
from evals.e2v4 import source_log as SL
from ingestion.d1_forward import decision_log as DL
from tests.d1_forward_support import WeekdayCalendar
from tests.test_e2v4_d1_controls import BPS, receipt

CAL = WeekdayCalendar()
DAY0 = date(2027, 3, 10)
ACCEPTED = datetime(2027, 3, 9, 22, 0, tzinfo=UTC)  # after the close of the 9th: P-1 is the 9th, day 0 the 10th
WINDOW = DR.Window.from_receipt(receipt())
D = Decimal


def open_window(root: Path, **kw) -> Path:
    path = root / DL.WINDOWS / f"{kw.get('family', 'D1-F1')}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(receipt(**kw)), encoding="utf-8")
    return path


def _never(*_a, **_k):
    raise AssertionError("a closed window must open no connection and need no run directory")


# ------------------------------------------------------------------------------------------- switched off


def test_no_window_is_open_in_this_repository():
    """Opening a family's window is the owner's own decision: its change to this test shows it was made."""
    assert DL.windows() == {}


def test_the_writer_and_the_runner_refuse_before_touching_anything(tmp_path, capsys, monkeypatch):
    with pytest.raises(DL.NotOpen):
        DL.write(_never, _never, DAY0, cal=CAL)
    for run in (LK.look, LK.state):
        with pytest.raises(DL.NotOpen):
            run(_never, tmp_path, "D1-F1", 5)
    monkeypatch.setattr(DL.ST, "run_dir", _never)
    assert DL.main(["write", "--session", DAY0.isoformat()], engine=_never) == 2
    assert LK.main(["status", "--family", "D1-F1", "--horizon", "5"], engine=_never) == 2
    assert LK.main(["look", "--family", "D1-F2", "--horizon", "20"], engine=_never) == 2
    assert [json.loads(x)["status"] for x in capsys.readouterr().out.splitlines()] == ["NotOpen"] * 3
    assert list(tmp_path.iterdir()) == []


def test_a_window_opens_from_its_own_checked_receipt_and_from_w0(tmp_path):
    path = open_window(tmp_path)
    assert set(DL.windows(tmp_path)) == {"D1-F1"}
    with pytest.raises(DL.NotOpen):  # a session before W0 is still closed
        DL.write(_never, _never, WINDOW.w0 - timedelta(days=3), root=tmp_path, cal=CAL)
    path.rename(path.with_name("D1-F2.json"))
    with pytest.raises(ValueError, match="opens D1-F1"):
        DL.windows(tmp_path)
    path.with_name("D1-F2.json").write_text(json.dumps(receipt(owner_approval="")), encoding="utf-8")
    with pytest.raises(ValueError, match="owner"):
        DL.windows(tmp_path)


# ------------------------------------------------------------------------------------------- side and strength


def _bar(close, div="0", split="1") -> FU.Bar:
    return FU.Bar(D(close), D(1_000_000), D(div), D(split))


def _tape(c0="104") -> dict[date, FU.Bar]:
    days = S._sessions_ending(DAY0, 62, CAL)
    tape = {day: _bar("100" if i % 2 else "101") for i, day in enumerate(days)}
    tape[DAY0] = _bar(c0)
    return tape


LINE = {"accession": "0000999001-27-000010", "family": "D1-F1", "class": "READ", "exclusion_kind": None,
        "perma": "P1", "linked_ciks": ["0000999001"], "sector": "XLK", "median_dollar_volume": 30_000_000.0,
        "day0": DAY0.isoformat()}


def test_a_read_event_gets_the_rankings_strength_and_the_moves_side():
    tape = _tape()
    cls, call = DL.call_of(LINE, WINDOW, ACCEPTED, tape, CAL)
    closes = [float(tape[d].close) for d in S._sessions_ending(DAY0, 62, CAL)]
    want = K.event_strength(closes[:61], closes[61]).value
    assert (cls, call["side"], float(call["strength"])) == (T.READ, 1, pytest.approx(want))
    assert call["quintile"] == K.quintile(want, [float(b) for b in BPS]) == 5
    assert DL.call_of(LINE, WINDOW, ACCEPTED, _tape("99"), CAL)[1]["side"] == -1
    r = T.record(accession=LINE["accession"], family="D1-F1", horizon=5, day0=DAY0, entry_date=date(2027, 3, 11),
                 exit_date=date(2027, 3, 17), run_at=T.deadline(DAY0).isoformat(), cls=cls, **call)
    assert T.parse(r).issuer_cik == "0000999001"


def test_a_split_and_a_dividend_do_not_move_the_strength():
    plain = DL.call_of(LINE, WINDOW, ACCEPTED, _tape(), CAL)[1]
    tape = _tape()
    days = S._sessions_ending(DAY0, 62, CAL)
    for day in days[:30]:  # a 2-for-1 split on session 30, day 0 included in the new basis
        tape[day] = _bar(tape[day].close * 2)
    tape[days[30]] = _bar(tape[days[30]].close, split="2")
    assert float(DL.call_of(LINE, WINDOW, ACCEPTED, tape, CAL)[1]["strength"]) == pytest.approx(float(plain["strength"]))
    tape = _tape("103")
    tape[DAY0] = _bar("103", div="1")  # day 0 is an ex-date: the day's return counts the dividend
    moved = DL.adjusted_closes(tape, days)
    assert float(moved[-1] / moved[-2]) == pytest.approx(float(FU.day0_move(tape, days[-2:]) + 1)) == pytest.approx(104 / float(_tape()[days[-2]].close))


def test_day_0_can_follow_p_minus_1_by_two_sessions():
    """Accepted at 15:58 on the 9th: less than five minutes before that close, so day 0 is the 10th and P-1 the 8th."""
    accepted = datetime(2027, 3, 9, 15, 58, tzinfo=S.ET)
    assert S.day0_for(accepted, CAL) == DAY0 and S.prev_close_date(accepted, CAL) == date(2027, 3, 8)
    tape = _tape() | {d: _bar("100") for d in S._sessions_ending(DAY0, 63, CAL)[:1]}
    tape[date(2027, 3, 9)] = _bar("150")
    cls, call = DL.call_of(LINE, WINDOW, accepted, tape, CAL)
    base = [float(tape[d].close) for d in S._sessions_ending(date(2027, 3, 8), 61, CAL)]
    assert cls == T.READ and float(call["strength"]) == pytest.approx(K.event_strength(base, 104.0).value)


def test_an_input_the_strength_needs_and_d_lacks_excludes_the_event_by_its_kind():
    days = S._sessions_ending(DAY0, 62, CAL)
    for state, kind in ((S.EXCLUDED_LATE_INPUT, "late"), (S.EXCLUDED_REVISED_INPUT, "revised"), ("missing", "missing"),
                        (S.EXCLUDED_UNKNOWN_AVAILABILITY, "unknown"), (_bar("0"), "missing")):
        tape = {**_tape(), days[0]: state}  # the 61st close, which the universe run does not check
        assert DL.call_of(LINE, WINDOW, ACCEPTED, tape, CAL) == (T.EXCLUDED, {"exclusion_kind": kind})
    flat = {d: _bar("100") for d in days} | {DAY0: _bar("104")}
    assert DL.call_of(LINE, WINDOW, ACCEPTED, flat, CAL) == (T.EXCLUDED, {"exclusion_kind": "missing"})


# ------------------------------------------------------------------------------------------- the log


def _records(n: int) -> list[dict]:
    return [T.record(accession=f"0000999001-27-{n:06d}", family="D1-F1", horizon=h, day0=DAY0,
                     entry_date=date(2027, 3, 11), exit_date=date(2027, 4, 7), run_at=T.deadline(DAY0).isoformat(),
                     cls=T.NOT_ELIGIBLE) for h in T.HORIZONS]


def test_the_log_is_appended_once_and_reads_back(tmp_path):
    path, now = tmp_path / "log.jsonl", T.deadline(DAY0)
    assert DL._append(path, _records(1), now) == 2
    first = path.read_bytes()
    assert DL._append(path, _records(1), now) == 0 and path.read_bytes() == first
    assert DL._append(path, [*_records(1), *_records(2)], now) == 2 and path.read_bytes().startswith(first)
    log = DR.load(path, now)
    assert len(log.decisions) == 4 and log.activity["quarantined_records"] == 0
    path.write_bytes(first[:-5])
    with pytest.raises(SL.ChainError):
        DL._append(path, _records(3), now)
    assert path.read_bytes() == first[:-5]


# ------------------------------------------------------------------------------------------- a stopped company


def _f(form: str, kind: str | None = None, items=None) -> dict:
    return {"form": form, "items": items, "cover_12b": None if kind is None else {"kind": kind}}


@pytest.mark.parametrize(("filings", "cause"), [
    ([], None), ([_f("8-K", items=["5.01"])], None), ([_f("25-NSE", "NONE")], None),
    ([_f("25-NSE", "REM")], "delisted"), ([_f("25-NSE", "REM"), _f("8-K", items=["2.01", "5.01"])], "acquired"),
    ([_f("25", "BREAK")], "unknown"), ([_f("15-12B")], "unknown"), ([_f("15-12B"), _f("25", "REM")], "delisted")])
def test_the_cause_is_what_a_stored_filing_states(filings, cause):
    assert LK.stop_cause(filings) == cause


def test_the_calendar_reaches_the_earliest_placebo_and_today():
    held = LK.held_sessions(WINDOW.w0, date(2027, 3, 13), CAL)
    assert held[60] == WINDOW.w0 and held[-1] == date(2027, 3, 12) and list(held) == sorted(set(held))
    assert LK.held_sessions(WINDOW.w0, date(2027, 2, 1), CAL)[-1] == WINDOW.w0
