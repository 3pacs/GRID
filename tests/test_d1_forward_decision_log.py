"""The forward D1 decision-log writer and comparison runner, without a database (GRID #1131).

* **Switched off.** No window-open receipt is committed; both refuse before a connection is made or a file exists.
* **Side, strength and quintile** follow rule 5's adjusted closes and ``analysis.d1_ranking``.
* **The log** is appended once, chained, and read back by the frozen reader.
* **The cause** a stopped company is reported under.
"""

from __future__ import annotations

import json
import subprocess
import threading
import time
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from analysis import d1_forward_look as LK
from analysis import d1_forward_universe as FU
from analysis import d1_ranking as K
from analysis import d1_selection as S
from evals.e2v3 import d1_stream as T
from evals.e2v4 import VERSION
from evals.e2v4 import d1_reader as DR
from evals.e2v4 import manifest as MF
from evals.e2v4 import source_log as SL
from ingestion.d1_forward import decision_log as DL
from tests.d1_forward_support import WeekdayCalendar
from tests.test_e2v4_d1_controls import BPS, receipt

CAL = WeekdayCalendar()
DAY0 = date(2027, 3, 10)
ACCEPTED = datetime(2027, 3, 9, 22, 0, tzinfo=UTC)  # after the close of the 9th: P-1 is the 9th, day 0 the 10th
WINDOW = DR.Window.from_receipt(receipt())
D = Decimal


WRITER = [DL.PRODUCER_VERSION]


def _git(root: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                    "-c", "commit.gpgsign=false", *args], check=True, capture_output=True)


def commit(root: Path, *, on_main: bool = True) -> None:
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "--allow-empty", "-m", "test")
    if on_main:
        _git(root, "update-ref", DL.MAIN, "HEAD")


def seal(**kw) -> dict:
    return receipt(**{"e2_version": VERSION, "e2_manifest_sha256": MF.verify()["manifest_sha256"],
                      "decision_log_producer": DL.PRODUCER_VERSION, **kw})


def sign(root: Path, approved_by: str = "the owner (test)", sha: str | None = None) -> None:
    entry = {"path": "evals/e2v4", "version": VERSION, "approved_by": approved_by,
             "manifest_sha256": sha or MF.verify()["manifest_sha256"]}
    (root / DL.REGISTRY).parent.mkdir(parents=True, exist_ok=True)
    (root / DL.REGISTRY).write_text(json.dumps({"entries": [entry]}), encoding="utf-8")


def open_window(root: Path, **kw) -> Path:
    """A repository on its own main that holds a signed e2-v4 and one family's sealed receipt."""
    path = root / DL.WINDOWS / f"{kw.get('family', 'D1-F1')}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    if not (root / ".git").exists():
        _git(root, "init", "-q")
        sign(root)
    path.write_text(json.dumps(seal(**kw)), encoding="utf-8")
    commit(root)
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
    for run in (LK.look, LK.snapshot, LK.state):
        with pytest.raises(DL.NotOpen):
            run(_never, tmp_path, "D1-F1", 5)
    monkeypatch.setattr(DL.ST, "run_dir", _never)
    assert DL.main(["write", "--session", DAY0.isoformat()], engine=_never) == 2
    assert LK.main(["status", "--family", "D1-F1", "--horizon", "5"], engine=_never) == 2
    assert LK.main(["look", "--family", "D1-F2", "--horizon", "20"], engine=_never) == 2
    assert LK.main(["snapshot", "--family", "D1-F2", "--horizon", "20"], engine=_never) == 2
    assert [json.loads(x)["status"] for x in capsys.readouterr().out.splitlines()] == ["NotOpen"] * 4
    assert list(tmp_path.iterdir()) == []


def test_a_window_opens_from_its_own_checked_receipt_and_from_w0(tmp_path):
    path = open_window(tmp_path)
    assert set(DL.windows(tmp_path, WRITER)) == {"D1-F1"}
    with pytest.raises(DL.NotOpen):  # a session before W0 is still closed
        DL.write(_never, _never, WINDOW.w0 - timedelta(days=3), root=tmp_path, cal=CAL, qualified_writer=WRITER)
    path.rename(path.with_name("D1-F2.json"))
    commit(tmp_path)
    with pytest.raises(ValueError, match="opens D1-F1"):
        DL.windows(tmp_path, WRITER)
    path.with_name("D1-F2.json").write_text(json.dumps(seal(owner_approval="")), encoding="utf-8")
    commit(tmp_path)
    with pytest.raises(ValueError, match="owner"):
        DL.windows(tmp_path, WRITER)


def _refused(root: Path, why: str, qualified=WRITER) -> None:
    """Both programs refuse, with no engine made and no run directory asked for."""
    with pytest.raises(ValueError, match=why):
        DL.write(_never, _never, DAY0, root=root, cal=CAL, qualified_writer=qualified)
    for run in (LK.look, LK.snapshot, LK.state):
        with pytest.raises(ValueError, match=why):
            run(_never, root / "runs", "D1-F1", 5, root=root, qualified=qualified)


def test_a_receipt_that_is_not_the_committed_one_opens_nothing(tmp_path):
    root = tmp_path / "root"
    path = open_window(root)
    good = path.read_text()
    path.write_text(json.dumps(seal(owner_approval="yes, but edited on the host")), encoding="utf-8")
    _refused(root, "not the committed one")
    path.write_text(good, encoding="utf-8")
    fake = path.with_name("D1-F2.json")
    fake.write_text(json.dumps(seal(family="D1-F2")), encoding="utf-8")
    _refused(root, "nothing proves")  # an untracked file
    _git(root, "add", "-A")
    _refused(root, "nothing proves")  # staged is not committed
    commit(root, on_main=False)
    _refused(root, "nothing proves")  # committed on a branch that main does not hold
    commit(root)
    assert set(DL.windows(root, WRITER)) == set(T.FAMILIES)
    fake.unlink()
    fake.symlink_to(path)
    _refused(root, "symlink")


def test_a_receipt_with_no_repository_opens_nothing(tmp_path):
    path = tmp_path / DL.WINDOWS / "D1-F1.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(seal()), encoding="utf-8")
    _refused(tmp_path, "nothing proves")


def test_a_receipt_rests_on_the_signed_release_and_a_qualified_writer(tmp_path):
    root = tmp_path / "root"
    open_window(root)
    _refused(root, "not in the qualified-versions record", [])
    _refused(root, "not in the qualified-versions record", None)  # the real record: not qualified yet
    for kw, why in (({"approved_by": "PENDING: a proposal"}, "not signed off"), ({"approved_by": " "}, "not signed off"),
                    ({"sha": "0" * 64}, "does not hold the e2-v4 that runs")):
        sign(root, **kw)
        _refused(root, "not the committed one")
        commit(root)
        _refused(root, why)
    sign(root)
    for kw, why in (({"e2_manifest_sha256": "0" * 64}, "not sealed for the e2-v4"),
                    ({"e2_version": "e2-v3"}, "not sealed for the e2-v4"),
                    ({"decision_log_producer": "someone-else"}, "not sealed for d1-decision-log")):
        open_window(root, **kw)
        _refused(root, why)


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


OPEN = T.entry_open(date(2027, 3, 11))


def _add(path: Path, records, clock=lambda: T.deadline(DAY0)) -> tuple[int, str | None]:
    return DL._append(path, records, clock, OPEN)


def _receipt(head: str | None, at: datetime) -> dict:
    return {"through_sha256": head, "completed_db": at.isoformat()}


def test_the_log_is_appended_once_and_reads_back(tmp_path):
    path, now = tmp_path / "log.jsonl", T.deadline(DAY0)
    assert _add(path, []) == (0, None) and not path.exists()
    n, head = _add(path, _records(1))
    first = path.read_bytes()
    assert n == 2 and head == SL.sha256_hex(first.splitlines()[-1])
    assert _add(path, _records(1)) == (0, head) and path.read_bytes() == first
    n, head = _add(path, [*_records(1), *_records(2)])
    assert n == 2 and path.read_bytes().startswith(first)
    log = DR.load(path, now, [_receipt(head, now)])
    assert len(log.decisions) == 4 and log.activity["quarantined_records"] == 0
    assert {d.cls for d in log.decisions} == {T.NOT_ELIGIBLE}
    path.write_bytes(first[:-5])
    with pytest.raises(SL.ChainError):
        _add(path, _records(3))
    assert path.read_bytes() == first[:-5]


def test_nothing_is_appended_at_or_after_the_entry_open(tmp_path):
    path = tmp_path / "log.jsonl"
    with pytest.raises(DL.WriteRefused, match="opened"):
        _add(path, _records(1), lambda: OPEN)
    assert not path.exists()
    n, head = _add(path, _records(1), lambda: OPEN - timedelta(microseconds=1))
    assert n == 2
    # lines already there need no clock: a rerun can still say what they are
    assert _add(path, _records(1), _never) == (0, head)


def test_a_decision_counts_only_when_a_receipt_puts_it_on_disk_before_its_open(tmp_path):
    path, later = tmp_path / "log.jsonl", OPEN + timedelta(days=1)
    _, first = _add(path, _records(1))
    _, last = _add(path, _records(2))
    in_time = OPEN - timedelta(microseconds=1)

    def classes(*receipts, now=later):
        log = DR.load(path, now, receipts)
        late = log.activity["not_proven_on_disk_before_entry"]
        assert late == sum((d.cls, d.exclusion_kind) == (T.EXCLUDED, "late") for d in log.decisions)
        return late

    assert classes() == 4 and classes(_receipt("0" * 64, in_time)) == 4
    assert classes(_receipt(first, in_time)) == 2  # it proves the lines up to its own, and none after
    assert classes(_receipt(last, in_time)) == 0
    assert classes(_receipt(last, OPEN)) == 4 and classes(_receipt(first, in_time), _receipt(last, OPEN)) == 2
    assert classes(_receipt(last, OPEN), _receipt(last, in_time)) == 0
    assert classes(_receipt(last, in_time), now=in_time - timedelta(seconds=1)) == 4  # not known yet at that instant


def test_parallel_writers_never_break_the_chain_or_repeat_a_record(tmp_path):
    path, start, got = tmp_path / "log.jsonl", threading.Barrier(8), []

    def clock() -> datetime:
        time.sleep(0.02)  # between the check of the log and the write: another writer would get in here
        return T.deadline(DAY0)

    def run(n: int) -> None:
        start.wait()
        got.append(_add(path, [*_records(0), *_records(1 + n % 4)], clock)[0])

    threads = [threading.Thread(target=run, args=(n,)) for n in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    pairs = SL.verify(path, prereg_sha256=DR.prereg_sha256())
    ids = [r["prediction_id"] for _, r in pairs[1:]]
    assert len(ids) == len(set(ids)) == sum(got) == 10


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
