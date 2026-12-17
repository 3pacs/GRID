"""The durable card record (GRID #1131 item 4): append-only, hash-chained, written before outcomes. Records are
built by ``analysis.d1_research_cards`` from hand-made envelope histories; the record is written by
``store.RunLog`` in a temporary run directory. No database, price or outcome is read."""

from __future__ import annotations

import io
import json
import re
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from analysis import d1_card_record as CR
from analysis import d1_event_envelopes as DE
from analysis import d1_research_cards as RC
from ingestion.d1_forward import morning_check as MC
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR
from tests.test_d1_event_envelopes import ACC1, decide_run, decision, read, row
from tests.test_d1_research_cards import AT, PERMA, hist

ROOT = Path(__file__).resolve().parents[1]
ACC2 = "0000999001-26-000002"


class Clock:
    """A database clock that moves one second per read."""

    def __init__(self, start: datetime) -> None:
        self.t = start

    def __call__(self) -> datetime:
        self.t += timedelta(seconds=1)
        return self.t


def write(root: Path, records, run_id: str = "c1", *, start: datetime = AT, cutoff: datetime = AT) -> dict:
    return CR.record(root, records, run_id=run_id, cutoff=cutoff, db_now=Clock(start), code={"files_sha256": {}},
                     accepted=[UR.PRODUCER_VERSION], clock=Clock(start))


def card(tmp_path: Path, perma: str | None = PERMA) -> dict:
    return RC.card_of(hist(tmp_path / f"links-{perma}", dec=decision(ACC1, perma)), AT)


def lines(root: Path) -> list[dict]:
    return ST.read_records(root, CR.PRODUCER)


# ------------------------------------------------------------------------------------------------ outcome window

@pytest.mark.parametrize("day0,opens", [
    ("2026-12-16", datetime(2026, 12, 17, 14, 30, tzinfo=UTC)),   # Wednesday -> Thursday 09:30 New York
    (date(2026, 12, 18), datetime(2026, 12, 21, 14, 30, tzinfo=UTC)),  # Friday -> Monday
    ("2026-12-24", datetime(2026, 12, 28, 14, 30, tzinfo=UTC)),   # Christmas Friday is closed
    ("2026-07-02", datetime(2026, 7, 6, 13, 30, tzinfo=UTC)),     # July 3 observed; summer time
    (None, None),
])
def test_the_outcome_window_opens_at_the_next_session_s_open(day0, opens) -> None:
    assert CR.outcome_window_opens(day0) == opens


# ------------------------------------------------------------------------------------------------ writing

def test_a_run_writes_start_one_line_per_card_and_an_ok_end(tmp_path: Path) -> None:
    c = card(tmp_path)
    got = write(tmp_path, [c])
    assert (got["written"], got["new"], got["unchanged"]) == (1, 1, 0)
    ls = lines(tmp_path)
    assert [x["kind"] for x in ls] == ["run_start", "card", "run_end"]
    start, line, end = ls
    assert start["cutoff"] == ST._iso(AT) and start["accepted_producers"] == [UR.PRODUCER_VERSION]
    assert (line["card_id"], line["version_id"], line["card_kind"]) == (c["card_id"], c["version_id"], RC.CARD)
    assert line["body"] == json.loads(json.dumps(c["body"])) and line["supersedes"] is None
    assert line["outcome_window_opens"] == "2026-12-17T14:30:00.000000Z" and line["day0"] == "2026-12-16"
    assert end["status"] == "OK" and end["written"] == 1 and ST.verify_chain(next(
        (tmp_path / CR.PRODUCER).glob("runs-*.jsonl"))) == []
    versions, problems = CR.recorded(tmp_path)
    (v,) = versions[c["card_id"]]
    assert problems == [] and v["recorded_at"] == CR._t(end["ended_db"]) and v["before_outcome_window"] is True


def test_the_same_version_is_written_once(tmp_path: Path) -> None:
    c = card(tmp_path)
    write(tmp_path, [c])
    again = write(tmp_path, [c], "c2", start=AT + timedelta(minutes=5))
    assert (again["written"], again["unchanged"]) == (0, 1)
    assert [x["kind"] for x in lines(tmp_path)].count("card") == 1
    assert len(CR.recorded(tmp_path)[0][c["card_id"]]) == 1


def test_a_changed_card_is_a_new_version_that_names_the_one_it_supersedes(tmp_path: Path) -> None:
    before = RC.card_of(hist(), AT)  # not decided yet: an abstention
    after = card(tmp_path)
    assert before["card_id"] == after["card_id"] and before["version_id"] != after["version_id"]
    write(tmp_path, [before])
    got = write(tmp_path, [after], "c2", start=AT + timedelta(minutes=5))
    assert (got["written"], got["superseding"]) == (1, 1)
    a, b = CR.recorded(tmp_path)[0][after["card_id"]]
    assert (a["card_kind"], b["card_kind"]) == (RC.ABSTENTION, RC.CARD) and b["supersedes"] == a["version_id"]
    assert a["recorded_at"] < b["recorded_at"]


def test_a_b_a_is_three_recorded_versions(tmp_path: Path) -> None:
    x, y = RC.card_of(hist(), AT), card(tmp_path)
    for n, c in enumerate((x, y, x)):
        write(tmp_path, [c], f"c{n}", start=AT + timedelta(minutes=5 * n))
    assert [v["version_id"] for v in CR.recorded(tmp_path)[0][x["card_id"]]] == [x["version_id"], y["version_id"],
                                                                               x["version_id"]]


def test_nothing_is_rewritten_or_deleted(tmp_path: Path) -> None:
    write(tmp_path, [RC.card_of(hist(), AT)])
    path = next((tmp_path / CR.PRODUCER).glob("runs-*.jsonl"))
    first = path.read_bytes()
    write(tmp_path, [card(tmp_path)], "c2", start=AT + timedelta(minutes=5))
    assert path.read_bytes().startswith(first)  # appended, never changed


def test_a_run_without_an_ok_end_records_nothing_and_the_next_run_writes_it_again(tmp_path: Path) -> None:
    c = card(tmp_path)
    with ST.RunLog(tmp_path, CR.PRODUCER, CR.RECORD_VERSION, "crashed", clock=Clock(AT)) as log:
        log.write("run_start", cutoff=ST._iso(AT))
        log.write("card", card_id=c["card_id"], version_id=c["version_id"], card_kind=c["kind"], supersedes=None,
                  day0="2026-12-16", outcome_window_opens=None, body=c["body"], read=c["read"])
    assert CR.recorded(tmp_path) == ({}, [])
    got = write(tmp_path, [c], "c2", start=AT + timedelta(minutes=5))
    assert got["new"] == 1 and CR.recorded(tmp_path)[0][c["card_id"]][0]["run_id"] == "c2"


def test_a_card_recorded_after_its_window_opened_is_not_before_outcomes(tmp_path: Path) -> None:
    late = datetime(2026, 12, 17, 14, 30, tzinfo=UTC)
    c = card(tmp_path)
    write(tmp_path, [c], start=late - timedelta(seconds=1))  # ends one second after the open
    (v,) = CR.recorded(tmp_path)[0][c["card_id"]]
    assert v["recorded_at"] > v["outcome_window_opens"] and v["before_outcome_window"] is False
    assert CR.summary(CR.recorded(tmp_path)[0])["first_version_vs_outcome_window"] == {"NOT_BEFORE": 1}


def test_a_card_with_no_day0_is_recorded_with_no_window(tmp_path: Path) -> None:
    write(tmp_path, [RC.card_of(hist(), AT)])
    (v,) = next(iter(CR.recorded(tmp_path)[0].values()))
    assert (v["outcome_window_opens"], v["before_outcome_window"]) == (None, None)
    assert CR.summary(CR.recorded(tmp_path)[0])["first_version_vs_outcome_window"] == {"NO_DAY0": 1}


# ------------------------------------------------------------------------------------------------ refusals

def test_a_broken_record_withholds_everything_and_stops_the_next_run_before_any_line(tmp_path: Path) -> None:
    write(tmp_path, [card(tmp_path)])
    path = next((tmp_path / CR.PRODUCER).glob("runs-*.jsonl"))
    path.write_text(path.read_text(encoding="ascii").replace('"card_kind":"CARD"', '"card_kind":"XXXX"'),
                    encoding="ascii")
    versions, problems = CR.recorded(tmp_path)
    assert versions == {} and "sha256" in problems[0]
    broken = path.read_bytes()
    with pytest.raises(CR.CardRecordError, match="does not verify"):
        write(tmp_path, [RC.card_of(hist(), AT)], "c2")
    assert path.read_bytes() == broken
    assert MC.check_records(tmp_path).ok is False  # the morning check's chain check sees the card record too


def test_a_non_json_line_withholds_everything(tmp_path: Path) -> None:
    write(tmp_path, [card(tmp_path)])
    path = next((tmp_path / CR.PRODUCER).glob("runs-*.jsonl"))
    path.write_text(path.read_text(encoding="ascii") + "{not json\n", encoding="ascii")
    versions, problems = CR.recorded(tmp_path)
    assert versions == {} and problems


def test_a_cutoff_after_the_database_clock_is_refused_before_any_line(tmp_path: Path) -> None:
    with pytest.raises(CR.CardRecordError, match="after the database clock"):
        write(tmp_path, [card(tmp_path)], cutoff=AT + timedelta(hours=1))
    assert lines(tmp_path) == []


def test_two_writers_never_run_at_once(tmp_path: Path) -> None:
    with ST.RunLog(tmp_path, CR.PRODUCER, CR.RECORD_VERSION, "holder", clock=Clock(AT)), \
            pytest.raises(ST.Busy):
        write(tmp_path, [card(tmp_path)])


def test_the_morning_check_verifies_the_card_record(tmp_path: Path) -> None:
    write(tmp_path, [card(tmp_path)])
    assert (tmp_path / CR.PRODUCER) in MC.producer_dirs(tmp_path)
    assert MC.check_records(tmp_path).ok is True


# ------------------------------------------------------------------------------------------------ commands

def _fake_histories(monkeypatch) -> None:
    monkeypatch.setattr(DE, "read_histories", lambda engine, lo, hi, at, accepted, links=None: [
        DE.history_from_read(read([row(ACC1)]), at, links=(links or {}).get(ACC1, ()))])


def test_the_cards_command_records_with_record_and_reports_it(monkeypatch, tmp_path: Path) -> None:
    decide_run(tmp_path, "r1", [decision(ACC1, PERMA)])
    _fake_histories(monkeypatch)
    monkeypatch.setattr(ST, "db_now", lambda engine: AT + timedelta(minutes=1))
    argv = ["--from", "2026-12-16", "--to", "2026-12-17", "--at", AT.isoformat(), "--run-dir", str(tmp_path)]
    out = io.StringIO()
    assert RC.main([*argv, "--record"], engine=object(), accepted=[UR.PRODUCER_VERSION], out=out) == 0
    run = json.loads(out.getvalue().splitlines()[0])
    assert run["recorded"]["written"] == 1 and run["recorded"]["run_id"].startswith("cards-20261217T010230Z-")
    assert set(run["code"]["files_sha256"]) == set(RC.CODE) and "analysis/d1_card_record.py" in RC.CODE
    out2 = io.StringIO()
    assert RC.main([*argv, "--record"], engine=object(), accepted=[UR.PRODUCER_VERSION], out=out2) == 0
    assert json.loads(out2.getvalue().splitlines()[0])["recorded"]["unchanged"] == 1
    out3 = io.StringIO()  # without --record nothing is written
    RC.main(argv, engine=object(), accepted=[UR.PRODUCER_VERSION], out=out3)
    assert json.loads(out3.getvalue().splitlines()[0])["recorded"] is None
    assert [x["kind"] for x in lines(tmp_path)].count("card") == 1
    rec = io.StringIO()
    assert CR.main(["--run-dir", str(tmp_path)], out=rec) == 0
    assert json.loads(rec.getvalue())["summary"]["first_version_vs_outcome_window"] == {"BEFORE": 1}


def test_record_without_a_run_dir_fails_after_printing(monkeypatch) -> None:
    def no_run_dir(settings=None):
        raise ST.D1StoreError("GRID_D1_RUN_DIR is not set")

    monkeypatch.setattr(ST, "run_dir", no_run_dir)
    _fake_histories(monkeypatch)
    out = io.StringIO()
    assert RC.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", AT.isoformat(), "--record"],
                   engine=object(), accepted=[], out=out) == 1
    run, line = (json.loads(x) for x in out.getvalue().splitlines())
    assert run["recorded"] == {"error": "NO_RUN_DIR"} and line["kind"] == "record"


def test_a_broken_record_makes_the_cards_command_exit_1(monkeypatch, tmp_path: Path) -> None:
    write(tmp_path, [card(tmp_path)])
    path = next((tmp_path / CR.PRODUCER).glob("runs-*.jsonl"))
    path.write_text(path.read_text(encoding="ascii").replace("CARD", "XXXX"), encoding="ascii")
    _fake_histories(monkeypatch)
    monkeypatch.setattr(ST, "db_now", lambda engine: AT + timedelta(minutes=1))
    out = io.StringIO()
    assert RC.main(["--from", "2026-12-16", "--to", "2026-12-17", "--at", AT.isoformat(), "--run-dir",
                    str(tmp_path), "--record"], engine=object(), accepted=[], out=out) == 1
    assert "CardRecordError" in json.loads(out.getvalue().splitlines()[0])["recorded"]["error"]


# ------------------------------------------------------------------------------------------------ hard limits

def test_the_record_reads_no_price_or_outcome_and_is_not_a_qualified_file() -> None:
    from ingestion.d1_forward import qualified_versions as QV

    src = (ROOT / "analysis/d1_card_record.py").read_text(encoding="utf-8")
    assert "read_bars" not in src and "d1_visibility" not in src and "sqlalchemy" not in src
    assert re.search(r"(?<![\w.])text\(", src) is None  # no SQL of its own
    rec = QV.load()
    assert QV.mismatches(rec) == []
    assert "analysis/d1_card_record.py" not in {p for e in rec["entries"] for p in QV.files_of(e)}
