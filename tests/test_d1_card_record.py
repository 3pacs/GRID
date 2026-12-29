"""The durable card record (GRID #1131 item 4): append-only, hash-chained, written before outcomes. Records are
built by ``analysis.d1_research_cards`` from hand-made envelope histories; the record is written by
``store.RunLog`` in a temporary run directory. No database, price or outcome is read."""

from __future__ import annotations

import io
import json
import re
import shutil
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from analysis import d1_card_record as CR
from analysis import d1_event_envelopes as DE
from analysis import d1_forward_universe as FU
from analysis import d1_research_cards as RC
from ingestion.d1_forward import morning_check as MC
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR
from tests.test_d1_event_envelopes import ACC1, SESSION, decide_run, decision, read, row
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


def test_the_summary_judges_the_first_dated_version_too(tmp_path: Path) -> None:
    # note 1 on #1747: first recorded undecided (no day 0), then decided before the window, then changed after it
    opens = datetime(2026, 12, 17, 14, 30, tzinfo=UTC)
    undecided = RC.card_of(hist(), AT)
    decided = card(tmp_path)
    changed = RC.card_of(hist(tmp_path / "l3", dec=decision(ACC1, PERMA, **{"class": FU.EXCLUDED, "reason": "R"})),
                         AT)
    for n, (c, start) in enumerate(((undecided, AT), (decided, AT + timedelta(minutes=5)),
                                    (changed, opens + timedelta(minutes=1)))):
        write(tmp_path, [c], f"c{n}", start=start)
    versions = CR.recorded(tmp_path)[0]
    assert [v["before_outcome_window"] for v in versions[decided["card_id"]]] == [None, True, False]
    got = CR.summary(versions)
    assert got["first_version_vs_outcome_window"] == {"NO_DAY0": 1}
    assert got["first_dated_version_vs_outcome_window"] == {"BEFORE": 1}
    assert CR.summary({"x": [versions[decided["card_id"]][0]]})["first_dated_version_vs_outcome_window"] == {
        "NO_DAY0": 1}  # never dated


def test_a_card_recorded_exactly_at_the_open_is_not_before_outcomes(tmp_path: Path) -> None:
    # note 4 on #1747: the window is half-open; 09:30:00.000000 itself is too late
    opens = datetime(2026, 12, 17, 14, 30, tzinfo=UTC)
    c = card(tmp_path)
    write(tmp_path, [c], start=opens - timedelta(seconds=2))  # started 09:29:59, ended 09:30:00 exactly
    (v,) = CR.recorded(tmp_path)[0][c["card_id"]]
    assert v["recorded_at"] == v["outcome_window_opens"] == opens and v["before_outcome_window"] is False


def _run(root: Path, run_id: str, c: dict, *, cutoff: datetime, status: str | None) -> None:
    """A run written by hand: a card line, then a run end with ``status`` (or none at all)."""
    with ST.RunLog(root, CR.PRODUCER, CR.RECORD_VERSION, run_id, clock=Clock(AT)) as log:
        log.write("run_start", cutoff=ST._iso(cutoff))
        log.write("card", card_id=c["card_id"], version_id=c["version_id"], card_kind=c["kind"], supersedes=None,
                  day0="2026-12-16", outcome_window_opens=None, body=c["body"], read=c["read"])
        if status is not None:
            log.write("run_end", ended_db=ST._iso(AT + timedelta(seconds=5)), status=status)


def test_a_run_that_did_not_end_ok_records_nothing(tmp_path: Path) -> None:
    # note 4 on #1747: record() never writes a non-OK end, but a reader must not trust one
    _run(tmp_path, "failed", card(tmp_path), cutoff=AT, status="FAILED")
    assert CR.recorded(tmp_path) == ({}, [])


# ------------------------------------------------------------------------------------------------ cutoffs

def test_a_cutoff_earlier_than_the_latest_recorded_one_is_refused_before_any_line(tmp_path: Path) -> None:
    # note 2 on #1747: supersedes is record order, so a replay of older knowledge must not supersede newer
    later = AT + timedelta(hours=1)
    c = card(tmp_path)
    write(tmp_path, [c], "c1", start=AT + timedelta(hours=2), cutoff=later)
    before = len(lines(tmp_path))
    with pytest.raises(CR.CardRecordError, match="earlier than the latest recorded cutoff"):
        write(tmp_path, [RC.card_of(hist(), AT)], "c2", start=AT + timedelta(hours=3), cutoff=AT)
    assert len(lines(tmp_path)) == before
    same = write(tmp_path, [c], "c3", start=AT + timedelta(hours=3), cutoff=later)
    assert same["unchanged"] == 1  # the same cutoff again is allowed


def test_a_cutoff_between_two_recorded_cutoffs_is_refused(tmp_path: Path) -> None:
    # note 1 on #1748: the latest cutoff is the max of the recorded ones, not the min
    c1, c2 = AT + timedelta(hours=1), AT + timedelta(hours=3)
    write(tmp_path, [card(tmp_path)], "c1", start=AT + timedelta(hours=2), cutoff=c1)
    write(tmp_path, [card(tmp_path)], "c2", start=AT + timedelta(hours=4), cutoff=c2)
    assert CR.last_cutoff(lines(tmp_path)) == c2
    before = len(lines(tmp_path))
    with pytest.raises(CR.CardRecordError, match="earlier than the latest recorded cutoff"):
        write(tmp_path, [card(tmp_path)], "c3", start=AT + timedelta(hours=5), cutoff=AT + timedelta(hours=2))
    assert len(lines(tmp_path)) == before


@pytest.mark.parametrize("status", [None, "FAILED"])
def test_only_runs_that_ended_ok_set_the_latest_cutoff(tmp_path: Path, status) -> None:
    _run(tmp_path, "unfinished", card(tmp_path), cutoff=AT + timedelta(hours=5), status=status)
    assert CR.last_cutoff(lines(tmp_path)) is None
    got = write(tmp_path, [card(tmp_path)], "c2", start=AT + timedelta(minutes=5))
    assert got["new"] == 1 and CR.last_cutoff(lines(tmp_path)) == AT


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


# ------------------------------------------------------------------------------------------------ off-host anchor

class Hub:
    """A stand-in for the agent-report wrapper: keeps each post, and prints its ``sent`` line unless told not to."""

    def __init__(self, *, spool: bool = False, other_slug: bool = False) -> None:
        self.posts: dict[str, str] = {}
        self.spool, self.other_slug = spool, other_slug

    def __call__(self, agent: str, slug: str, body: Path) -> str:
        if self.spool:  # the wrapper exits 0 but only spooled the post
            return f"agent-report: hub POST failed for {agent}/{slug}; spooled for retry (fail-soft)"
        self.posts[slug] = body.read_text(encoding="ascii")
        shown = f"{slug}-x" if self.other_slug else slug
        return f"[2026-12-17T02:00:00Z] agent-report sent: {agent}/{shown} from host-a"


def two_runs(tmp_path: Path) -> None:
    write(tmp_path, [RC.card_of(hist(), AT)], "c1")
    write(tmp_path, [card(tmp_path)], "c2", start=AT + timedelta(minutes=5))


def test_each_run_end_is_posted_once_with_only_its_id_hash_and_count(tmp_path: Path) -> None:
    two_runs(tmp_path)
    hub = Hub()
    got = CR.deliver(tmp_path, hub, run_id="w1")
    assert got == {"delivered": ["c1", "c2"], "failed": []}
    ends, _ = CR.run_ends(tmp_path)
    assert list(hub.posts) == ["card-record-c1", "card-record-c2"]
    for e in ends:
        body = hub.posts[CR.slug_of(e["run_id"])]
        assert CR.anchor_line(e) in body and e["written"] == 1
        assert PERMA not in body and ACC1 not in body and "tiingo" not in body and "d1-card:" not in body
    assert CR.pending(tmp_path) == ([], [])
    again = Hub()
    assert CR.deliver(tmp_path, again, run_id="w2") == {"delivered": [], "failed": []} and again.posts == {}
    notes, _ = CR.delivered(tmp_path)
    assert notes["c1"]["sent_line"].endswith("agent-report sent: d1-card-record/card-record-c1 from host-a")


@pytest.mark.parametrize("hub", [Hub(spool=True), Hub(other_slug=True), lambda a, s, b: ""])
def test_a_post_without_its_sent_line_stays_pending(tmp_path: Path, hub) -> None:
    two_runs(tmp_path)
    assert CR.deliver(tmp_path, hub, run_id="w1") == {"delivered": [], "failed": ["c1", "c2"]}
    assert [r["run_id"] for r in CR.pending(tmp_path)[0]] == ["c1", "c2"]
    assert CR.deliver(tmp_path, Hub(), run_id="w2")["delivered"] == ["c1", "c2"]  # posted next time


@pytest.mark.parametrize("status", [None, "FAILED"])
def test_a_run_that_did_not_end_ok_is_not_posted(tmp_path: Path, status) -> None:
    _run(tmp_path, "crashed", card(tmp_path), cutoff=AT, status=status)
    assert CR.run_ends(tmp_path) == ([], [])
    hub = Hub()
    assert CR.deliver(tmp_path, hub, run_id="w1") == {"delivered": [], "failed": []} and hub.posts == {}


def _rewrite(path: Path, change) -> None:
    """Rewrite a run-record file whole, every hash recomputed: its own chain still verifies."""
    out, prev = [], ST.GENESIS
    for x in path.read_text(encoding="ascii").splitlines():
        body = json.loads(x)
        body.pop("sha256")
        change(body)
        body["prev_sha256"] = prev
        body["sha256"] = prev = ST._line_sha(body)
        out.append(json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True))
    path.write_text("\n".join(out) + "\n", encoding="ascii")


def _texts(hub: Hub) -> list[str]:
    return list(hub.posts.values())


def test_the_anchors_find_a_record_rewritten_whole(tmp_path: Path) -> None:
    two_runs(tmp_path)
    hub = Hub()
    CR.deliver(tmp_path, hub, run_id="w1")
    assert CR.check_anchors(tmp_path, _texts(hub))["intact"] is True
    (path,) = (tmp_path / CR.PRODUCER).glob("runs-*.jsonl")

    def flip(body: dict) -> None:
        if body.get("kind") == "card" and body["run_id"] == "c2":
            body["card_kind"] = RC.ABSTENTION

    _rewrite(path, flip)
    assert ST.verify_chain(path) == [] and CR.recorded(tmp_path)[1] == []  # the disk alone cannot tell
    got = CR.check_anchors(tmp_path, _texts(hub))
    assert got["intact"] is False and [r["state"] for r in got["runs"]] == [CR.ANCHORED, CR.MISMATCH]


def test_the_anchors_find_a_removed_run_and_an_unanchored_one(tmp_path: Path) -> None:
    two_runs(tmp_path)
    hub = Hub()
    CR.deliver(tmp_path, hub, run_id="w1")
    (path,) = (tmp_path / CR.PRODUCER).glob("runs-*.jsonl")
    keep = [x for x in path.read_text(encoding="ascii").splitlines() if json.loads(x)["run_id"] == "c1"]
    path.write_text("\n".join(keep) + "\n", encoding="ascii")  # c2 cut from the end: the chain still verifies
    assert ST.verify_chain(path) == []
    got = CR.check_anchors(tmp_path, _texts(hub))
    assert got["unknown_runs"] == ["c2"] and got["intact"] is False
    write(tmp_path, [card(tmp_path / "again")], "c3", start=AT + timedelta(minutes=9))
    assert [r["state"] for r in CR.check_anchors(tmp_path, _texts(hub))["runs"]] == [CR.ANCHORED, CR.UNANCHORED]


def test_broken_witness_notes_stop_delivery(tmp_path: Path) -> None:
    two_runs(tmp_path)
    CR.deliver(tmp_path, Hub(), run_id="w1")
    (path,) = (tmp_path / CR.WITNESS).glob("runs-*.jsonl")
    path.write_text(path.read_text(encoding="ascii").replace('"via":"hub"', '"via":"bus"'), encoding="ascii")
    assert CR.delivered(tmp_path)[1] != []
    with pytest.raises(CR.CardRecordError, match="do not verify"):
        CR.deliver(tmp_path, Hub(), run_id="w2")
    assert MC.check_records(tmp_path).ok is False  # the morning check reads the witness notes too


def test_the_reporter_command_counts_only_a_clean_exit(tmp_path: Path) -> None:
    ok = tmp_path / "ok"
    ok.write_text('#!/usr/bin/env bash\necho "agent-report sent: $1/$2 from host-a"\n', encoding="ascii")
    bad = tmp_path / "bad"
    bad.write_text('#!/usr/bin/env bash\necho "agent-report sent: $1/$2 from host-a"\nexit 3\n', encoding="ascii")
    for f in (ok, bad):
        f.chmod(0o755)
    body = tmp_path / "b.md"
    body.write_text("x", encoding="ascii")
    assert CR.reporter_command(str(ok))("a", "s", body).strip() == "agent-report sent: a/s from host-a"
    assert CR.reporter_command(str(bad))("a", "s", body) == ""
    assert CR.reporter_command(str(tmp_path / "absent"))("a", "s", body) == ""


def test_the_command_posts_pending_ends_and_checks_the_vault(tmp_path: Path) -> None:
    two_runs(tmp_path)
    out = io.StringIO()
    assert CR.main(["--run-dir", str(tmp_path)], out=out) == 0
    assert json.loads(out.getvalue())["witness"] == {"pending": 2, "problems": []}
    hub = Hub()
    out = io.StringIO()
    assert CR.main(["--run-dir", str(tmp_path), "--witness"], out=out, reporter=hub) == 0
    assert json.loads(out.getvalue())["witness"]["delivered"] == ["c1", "c2"]
    vault = tmp_path / "vault"
    for slug, text in hub.posts.items():
        f = vault / "00-Agent-Reports" / "2026-12-17" / f"{CR.WITNESS_AGENT}__host-a__{slug}.md"
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(text, encoding="utf-8")
    out = io.StringIO()
    assert CR.main(["--run-dir", str(tmp_path), "--check-vault", str(vault)], out=out) == 0
    assert json.loads(out.getvalue())["anchors"]["intact"] is True
    out = io.StringIO()
    assert CR.main(["--run-dir", str(tmp_path), "--check-vault", str(tmp_path / "empty")], out=out) == 1
    assert json.loads(out.getvalue())["anchors"]["not_anchored"] == ["c1", "c2"]
    out = io.StringIO()
    assert CR.main(["--run-dir", str(tmp_path), "--witness"], out=out, reporter=Hub(spool=True)) == 0  # none pending
    write(tmp_path, [card(tmp_path / "more")], "c3", start=AT + timedelta(minutes=9))
    out = io.StringIO()
    assert CR.main(["--run-dir", str(tmp_path), "--witness"], out=out, reporter=Hub(spool=True)) == 1
    assert json.loads(out.getvalue())["witness"]["failed"] == ["c3"]


def test_a_record_rewritten_and_posted_again_under_the_same_run_id_still_mismatches(tmp_path: Path) -> None:
    # note 1 on #1750: rewrite the record, delete the witness notes, and the witness posts the new hash under the
    # same run id; the earlier anchor holding the old hash is the whole defence
    two_runs(tmp_path)
    first = Hub()
    CR.deliver(tmp_path, first, run_id="w1")
    (path,) = (tmp_path / CR.PRODUCER).glob("runs-*.jsonl")

    def flip(body: dict) -> None:
        if body.get("kind") == "card" and body["run_id"] == "c2":
            body["card_kind"] = RC.ABSTENTION

    _rewrite(path, flip)
    shutil.rmtree(tmp_path / CR.WITNESS)
    second = Hub()
    assert CR.deliver(tmp_path, second, run_id="w2")["delivered"] == ["c1", "c2"]
    assert CR.check_anchors(tmp_path, _texts(second))["intact"] is True  # the new posts alone agree with the disk
    got = CR.check_anchors(tmp_path, _texts(first) + _texts(second))
    assert [r["state"] for r in got["runs"]] == [CR.ANCHORED, CR.MISMATCH] and got["intact"] is False


def _vault(tmp_path: Path, posts: dict[str, str], created: str = "2026-12-17T02:00:00Z") -> Path:
    vault = tmp_path / "vault"
    for slug, text in posts.items():
        f = vault / "00-Agent-Reports" / "2026-12-17" / f"{CR.WITNESS_AGENT}__host-a__{slug}.md"
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(framed(text, created), encoding="utf-8")
    return vault


def framed(text: str, created: str) -> str:
    """A post as the vault holds it: the hub's front matter, then the body."""
    return f"---\nagent: {CR.WITNESS_AGENT}\nhost: host-a\nslug: s\ncreated_at: {created}\n---\n\n{text}"


def test_only_this_record_s_posts_are_read_from_the_vault(tmp_path: Path) -> None:
    # note 3 on #1750: another agent's report that quotes an anchor line is not an anchor
    two_runs(tmp_path)
    hub = Hub()
    CR.deliver(tmp_path, hub, run_id="w1")
    vault = _vault(tmp_path, hub.posts)
    ends, _ = CR.run_ends(tmp_path)
    forged = CR.anchor_line({**ends[1], "run_end_sha256": "0" * 64})
    day = vault / "00-Agent-Reports" / "2026-12-17"
    (day / "codex__host-b__review-of-card-record-c2.md").write_text(framed(f"quoted:\n{forged}\n", "x"))
    (day / f"{CR.WITNESS_AGENT}__host-a__notes.md").write_text(framed(forged, "x"))  # not a run-end post
    assert len(CR.vault_texts(vault)) == 2
    assert CR.check_anchors(tmp_path, CR.vault_texts(vault))["intact"] is True


def _archive(vault: Path, name: str) -> Path:
    """Move one post as the vault's archive does: bytes unchanged, two directories deeper."""
    old = vault / "00-Agent-Reports" / "2026-12-17" / name
    new = vault / "00-Agent-Reports" / "_Archive" / "2026-12" / "2026-12-17" / name
    new.parent.mkdir(parents=True, exist_ok=True)
    old.rename(new)
    return new


def test_a_post_the_vault_archived_is_still_an_anchor(tmp_path: Path) -> None:
    two_runs(tmp_path)
    hub = Hub()
    CR.deliver(tmp_path, hub, run_id="w1")
    vault = _vault(tmp_path, hub.posts)
    names = sorted(p.name for p in (vault / "00-Agent-Reports" / "2026-12-17").iterdir())
    before = CR.check_anchors(tmp_path, CR.vault_texts(vault))
    assert before["intact"] is True and len(names) == 2
    for name in names:  # first one post archived and one not, then both
        _archive(vault, name)
        assert len(CR.vault_texts(vault)) == 2
        assert CR.check_anchors(tmp_path, CR.vault_texts(vault)) == before


def test_an_archived_post_that_disagrees_is_not_hidden_by_a_newer_one(tmp_path: Path) -> None:
    two_runs(tmp_path)
    hub = Hub()
    CR.deliver(tmp_path, hub, run_id="w1")
    vault = _vault(tmp_path, hub.posts)
    ends, _ = CR.run_ends(tmp_path)
    day = vault / "00-Agent-Reports" / "2026-12-17"
    (kept,) = (p for p in day.iterdir() if CR.anchor_line(ends[1]) in p.read_text(encoding="utf-8"))
    text = kept.read_text(encoding="utf-8")
    archived = _archive(vault, kept.name)
    archived.write_text(text.replace(ends[1]["run_end_sha256"], "0" * 64), encoding="utf-8")
    kept.write_text(text, encoding="utf-8")
    got = CR.check_anchors(tmp_path, CR.vault_texts(vault))
    assert [r["state"] for r in got["runs"]] == [CR.ANCHORED, CR.MISMATCH] and got["intact"] is False


def test_the_archive_is_read_only_where_the_vault_puts_this_record_s_posts(tmp_path: Path) -> None:
    two_runs(tmp_path)
    hub = Hub()
    CR.deliver(tmp_path, hub, run_id="w1")
    vault = _vault(tmp_path, hub.posts)
    ends, _ = CR.run_ends(tmp_path)
    forged = framed(CR.anchor_line({**ends[1], "run_end_sha256": "0" * 64}), "x")
    archive = vault / "00-Agent-Reports" / "_Archive"
    post = f"{CR.WITNESS_AGENT}__host-a__card-record-x.md"
    for f in (archive / "2026-12" / post, archive / "2026-12" / "2026-12-17" / "nested" / post,
              archive / "2026-12" / "2026-12-17" / "codex__host-b__review-of-card-record-c2.md"):
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(forged, encoding="utf-8")
    assert len(CR.vault_texts(vault)) == 2
    assert CR.check_anchors(tmp_path, CR.vault_texts(vault))["intact"] is True


def test_the_anchor_proves_a_card_recorded_before_its_window_only_if_the_hub_had_it_first(tmp_path: Path) -> None:
    # note 2 on #1750: c1's card has no day 0 (no window); c2's card's window opens 09:30 New York on 2026-12-17
    two_runs(tmp_path)
    hub = Hub()
    CR.deliver(tmp_path, hub, run_id="w1")
    opens = CR.outcome_window_opens(SESSION)
    for created, proven in ((opens - timedelta(minutes=1), 1), (opens, 0), (opens + timedelta(hours=1), 0)):
        texts = [framed(t, ST._iso(created)) for t in _texts(hub)]
        got = CR.check_anchors(tmp_path, texts)
        c1, c2 = (r["timing"] for r in got["runs"])
        assert c1 == {"anchored_at": ST._iso(created), "cards": 1, "claimed_before_window": 0,
                      "proven_before_window": 0, "unproven": 0}
        assert c2["claimed_before_window"] == 1 and c2["proven_before_window"] == proven
        assert got["unproven_cards"] == 1 - proven and got["intact"] is True  # a hash check, not a time check
    got = CR.check_anchors(tmp_path, _texts(hub))  # no front matter: no time proven
    assert got["runs"][1]["timing"]["anchored_at"] is None and got["unproven_cards"] == 1


@pytest.mark.parametrize("front", ["---\ncreated_at: 2026-12-17T02:00:00\n---\n", "---\ncreated_at: soon\n---\n",
                                   "created_at: 2026-12-17T02:00:00Z\n", ("---\nslug: s\n---\ncreated_at: "
                                   "2026-12-17T02:00:00Z\n")])
def test_only_a_utc_created_at_in_the_front_matter_times_an_anchor(front: str) -> None:
    assert CR._created_at(front + "body") is None
    assert CR._created_at("---\na: b\ncreated_at: 2026-12-17T02:00:00Z\n---\nbody") == datetime(
        2026, 12, 17, 2, 0, tzinfo=UTC)


def test_the_command_lists_runs_anchored_after_their_window_and_still_passes(tmp_path: Path) -> None:
    two_runs(tmp_path)
    hub = Hub()
    CR.deliver(tmp_path, hub, run_id="w1")
    late = ST._iso(CR.outcome_window_opens(SESSION) + timedelta(days=1))
    out = io.StringIO()
    assert CR.main(["--run-dir", str(tmp_path), "--check-vault", str(_vault(tmp_path, hub.posts, late))],
                   out=out) == 0
    got = json.loads(out.getvalue())["anchors"]
    assert got["anchored_late"] == ["c2"] and got["unproven_cards"] == 1 and got["intact"] is True
    write(tmp_path, [card(tmp_path / "more", "US000000000009")], "c3", start=AT + timedelta(minutes=9))  # unanchored
    out = io.StringIO()
    assert CR.main(["--run-dir", str(tmp_path), "--check-vault", str(tmp_path / "vault")], out=out) == 1
    got = json.loads(out.getvalue())["anchors"]
    assert got["anchored_late"] == ["c2"] and got["not_anchored"] == ["c3"] and got["unproven_cards"] == 2


def test_a_run_is_timed_by_its_earliest_anchor_of_the_current_hash_and_a_mismatch_is_not_timed(
        tmp_path: Path) -> None:
    two_runs(tmp_path)
    hub = Hub()
    CR.deliver(tmp_path, hub, run_id="w1")
    opens = CR.outcome_window_opens(SESSION)
    early, late = ST._iso(opens - timedelta(hours=1)), ST._iso(opens + timedelta(hours=1))
    posts = _texts(hub)
    got = CR.check_anchors(tmp_path, [framed(t, late) for t in posts] + [framed(t, early) for t in posts])
    assert got["runs"][1]["timing"]["anchored_at"] == early and got["unproven_cards"] == 0  # a repost is no later
    (path,) = (tmp_path / CR.PRODUCER).glob("runs-*.jsonl")
    _rewrite(path, lambda body: body.update(card_kind=RC.ABSTENTION) if body.get("run_id") == "c2"
             and body.get("kind") == "card" else None)
    shutil.rmtree(tmp_path / CR.WITNESS)
    again = Hub()
    CR.deliver(tmp_path, again, run_id="w2")
    got = CR.check_anchors(tmp_path, [framed(t, early) for t in posts] + [framed(t, late) for t in _texts(again)])
    c2 = got["runs"][1]
    assert c2["state"] == CR.MISMATCH and c2["timing"]["anchored_at"] is None and c2["timing"]["unproven"] == 1
