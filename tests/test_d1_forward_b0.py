"""The B₀ receipt (docs/research/d0-receipts/d1_forward_b0.py; contract §10.9 rule 2, #1129).

Fixtures are real hash-chained run records for two sessions: 2026-12-15, on which only the collector ran and its
first poll read the feed with a gap, and 2026-12-16, on which all three producers ran on time at their qualified
versions. B₀ is 2026-12-16; any one producer off the rule or off its qualified code moves it.

The sealed receipt's ``reads`` text names the run_start and run_end lines; the collector's status also reads its
``coverage`` lines (``COLLECTOR_KINDS``, as ``edgar_collector status`` does). That text is part of the sealed body and
the script's sha256 is pinned, so it is corrected at the next derive, not here (review note 1 of #1732).
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from ingestion.d1_forward import edgar_collector as EC
from ingestion.d1_forward import price_capture as PC
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / "docs" / "research" / "d0-receipts" / "d1_forward_b0.py"
RESULT = REPO / "docs" / "research" / "d0-receipts" / "d1_forward_b0.result.json"
_spec = importlib.util.spec_from_file_location("d1_forward_b0", SCRIPT)
B0 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(B0)

S1, S2 = date(2026, 12, 15), date(2026, 12, 16)
NOW = datetime(2026, 12, 17, 5, 0, tzinfo=UTC)
REC = QV.load()


def _code(version: str, *, dirty: bool | None = None, files: dict | None = None) -> dict:
    out = {"files_sha256": dict(files if files is not None else QV.entry(REC, version)["named_files"]),
           "revision": "c" * 40}
    if dirty is not None:
        out["dirty"] = dirty
    return out


def _run(root: Path, producer: str, version: str, run_id: str, at: datetime, *lines: tuple[str, dict]) -> None:
    with ST.RunLog(root, producer, version, run_id, clock=lambda: at) as log:
        for kind, fields in lines:
            log.write(kind, **fields)


def _poll(root: Path, run_id: str, started: str, ended: str, *, continuous: bool = True, status: str = "OK",
          version: str = EC.PRODUCER_VERSION, code: dict | None = None) -> None:
    at = datetime.fromisoformat(started)
    _run(root, EC.PRODUCER, version, run_id, at,
         ("run_start", {"mode": "poll", "started_db": started, "code": code or _code(EC.PRODUCER_VERSION)}),
         ("run_end", {"mode": "poll", "started_db": started, "ended_db": ended, "status": status,
                      "continuous": continuous}))


def build(root: Path, *, capture: dict | None = None, capture_code: dict | None = None, snapshot: dict | None = None,
          snap_code: dict | None = None, decide_start: dict | None = None, closing: dict | None = None,
          skip: tuple[str, ...] = ()) -> Path:
    # 2026-12-15: the collector's first poll (15:30 New York time) reads the feed with a gap, so the session is
    # FAILED although its closing poll ran; nothing else runs.
    _poll(root, "poll-1215-1530", "2026-12-15T20:30:00+00:00", "2026-12-15T20:30:09+00:00", continuous=False)
    _poll(root, "poll-1215-1945", "2026-12-16T00:45:05+00:00", "2026-12-16T00:45:12+00:00")
    # 2026-12-16: the closing poll, two scheduled captures, a snapshot before D and the decide after it.
    if "closing" not in skip:
        _poll(root, "poll-1216-1945", "2026-12-17T00:45:05+00:00", "2026-12-17T00:45:12+00:00", **(closing or {}))
    if "capture" not in skip:
        for rid, at in (("cap-1810", datetime(2026, 12, 16, 23, 10, 11, tzinfo=UTC)),
                        ("cap-1920", datetime(2026, 12, 17, 0, 20, 10, tzinfo=UTC))):
            _run(root, PC.PRODUCER, PC.PRODUCER_VERSION, rid, at,
                 ("run_start", {"mode": "daily", "code": capture_code or _code(PC.PRODUCER_VERSION)}),
                 ("run_end", {"mode": "daily", "scheduled": True, "session": S2.isoformat(), "status": "OK",
                              "before_deadline": True, "stored_new": 10451 if rid == "cap-1810" else 0, "failed": 0,
                              **(capture or {})}))
    if "snapshot" not in skip:
        _run(root, UR.PRODUCER, UR.PRODUCER_VERSION, "snap", datetime(2026, 12, 17, 0, 52, 10, tzinfo=UTC),
             ("run_start", {"mode": "snapshot", "session": S2.isoformat(),
                            "code": snap_code or _code(UR.PRODUCER_VERSION, dirty=False)}),
             ("run_end", {"mode": "snapshot", "session": S2.isoformat(), "status": "OK", "before_deadline": True,
                          **(snapshot or {})}))
    if "decide" not in skip:
        _run(root, UR.PRODUCER, UR.PRODUCER_VERSION, "decide", datetime(2026, 12, 17, 1, 1, 13, tzinfo=UTC),
             ("run_start", {"mode": "decide", "session": S2.isoformat(), "qualified": QV.producer_versions(REC),
                            "code": _code(UR.PRODUCER_VERSION, dirty=False), **(decide_start or {})}),
             ("run_end", {"mode": "decide", "session": S2.isoformat(), "status": "OK", "decision_log": True,
                          "events": 51}))
    return root


def _derive(root: Path, through: date = S2) -> dict:
    return B0.derive(root, through, as_of=NOW)


# --------------------------------------------------------------------------------------------- B₀ = 2026-12-16


def test_b0_is_the_first_session_all_three_ran_and_it_verifies(tmp_path: Path) -> None:
    r = _derive(build(tmp_path))
    assert r["b0"] == "2026-12-16" and r["through"] == "2026-12-16"
    first, second = r["sessions"]
    assert first["session"] == "2026-12-15" and first["all_three"] is False
    assert first["collector"]["status"] == "FAILED" and "gap" in first["collector"]["reason"]
    assert first["capture"]["why"] == ["no scheduled daily capture of the session"]
    assert first["universe_run"]["why"] == ["no snapshot", "no decide"]
    assert second["session"] == "2026-12-16" and second["all_three"] is True
    col = second["collector"]
    assert col["status"] == "OK" and col["closing_run_id"] == "poll-1216-1945"
    # The window runs from 12-15's close (less the margin) to D: 12-15's closing poll is in it, its 15:30 gap is not.
    assert [p["run_id"] for p in col["polls"]] == ["poll-1215-1945", "poll-1216-1945"]
    assert [p["closing"] for p in col["polls"]] == [False, True]
    assert [c["run_id"] for c in second["capture"]["runs"]] == ["cap-1810", "cap-1920"]
    assert second["universe_run"]["decide"]["audit_why"] == [] and second["universe_run"]["decide"]["events"] == 51
    for c in B0.cited_lines(r):
        assert set(c) == {"file", "line", "seq", "sha256"} and len(c["sha256"]) == 64
    assert r["receipt_sha256"] == hashlib.sha256(B0.canonical({k: v for k, v in r.items()
                                                                if k != "receipt_sha256"})).hexdigest()
    assert B0.verify(r, tmp_path) == []


def test_it_stops_at_b0_and_a_short_through_finds_none(tmp_path: Path) -> None:
    build(tmp_path)
    r = _derive(tmp_path, through=S1)
    assert r["b0"] is None and [s["session"] for s in r["sessions"]] == ["2026-12-15"]
    assert [s["session"] for s in _derive(tmp_path, through=date(2026, 12, 18))["sessions"]] == ["2026-12-15",
                                                                                                    "2026-12-16"]


@pytest.mark.parametrize("kw, where, why", [
    ({"capture": {"scheduled": False}}, "capture", "no scheduled daily capture ended OK or PARTIAL"),
    ({"capture": {"before_deadline": False}}, "capture", "no scheduled daily capture ended OK or PARTIAL"),
    ({"capture": {"status": "FAILED"}}, "capture", "no scheduled daily capture ended OK or PARTIAL"),
    ({"capture_code": {"files_sha256": {"x.py": "0" * 64}, "revision": "c" * 40}}, "capture",
     "no scheduled daily capture ended OK or PARTIAL"),
    ({"skip": ("capture",)}, "capture", "no scheduled daily capture of the session"),
    ({"snapshot": {"before_deadline": False}}, "universe_run", "no OK snapshot before D"),
    ({"snap_code": {"files_sha256": {}, "revision": "c" * 40, "dirty": True}}, "universe_run",
     "no OK snapshot before D"),
    ({"snap_code": _code(UR.PRODUCER_VERSION, dirty=True)}, "universe_run", "no OK snapshot before D"),
    ({"snap_code": _code(UR.PRODUCER_VERSION)}, "universe_run", "no OK snapshot before D"),  # dirty unknown
    ({"skip": ("snapshot",)}, "universe_run", "no snapshot"),
    ({"skip": ("decide",)}, "universe_run", "no decide"),
    ({"decide_start": {"code": {"files_sha256": {}, "revision": "c" * 40, "dirty": True}}}, "universe_run",
     "audit-run not trusted"),
    ({"skip": ("closing",)}, "collector", "status NOT_RUN"),
    ({"closing": {"continuous": False}}, "collector", "status FAILED"),
    ({"closing": {"version": "d1-edgar-collector-v0"}}, "collector", "not 'd1-edgar-collector-v1'"),
    ({"closing": {"code": {"files_sha256": {}, "revision": "c" * 40}}}, "collector", "files_sha256 differs"),
])
def test_any_producer_off_the_rule_or_its_code_is_not_b0(tmp_path: Path, kw: dict, where: str, why: str) -> None:
    r = _derive(build(tmp_path, **kw))
    assert r["b0"] is None
    day = r["sessions"][-1]
    assert day["session"] == "2026-12-16" and day[where]["ok"] is False
    assert any(why in w for w in day[where]["why"]), day[where]["why"]
    assert B0.verify(r, tmp_path) == []  # a receipt with no B₀ verifies too


def test_a_partial_capture_counts(tmp_path: Path) -> None:
    assert _derive(build(tmp_path, capture={"status": "PARTIAL"}))["b0"] == "2026-12-16"


def test_a_stopped_poll_in_the_window_is_cited_as_failed(tmp_path: Path) -> None:
    build(tmp_path)
    _run(tmp_path, EC.PRODUCER, EC.PRODUCER_VERSION, "poll-stopped", datetime(2026, 12, 16, 15, 0, tzinfo=UTC),
         ("run_start", {"mode": "poll", "started_db": "2026-12-16T15:00:00+00:00", "code": _code(EC.PRODUCER_VERSION)}))
    col = _derive(tmp_path)["sessions"][-1]["collector"]
    stopped = next(p for p in col["polls"] if p["run_id"] == "poll-stopped")
    assert stopped["status"] == "FAILED (no run_end)" and stopped["run_end_line"] is None


# --------------------------------------------------------------------------------------------- verify


def test_verify_finds_a_tampered_receipt_line_or_record(tmp_path: Path) -> None:
    r = _derive(build(tmp_path))
    assert any("receipt_sha256" in w for w in B0.verify({**r, "b0": "2026-12-15"}, tmp_path))
    resealed = B0.seal({**r, "b0": "2026-12-15"})
    assert B0.verify(resealed, tmp_path) == ["the records derive a different receipt"]
    path = tmp_path / UR.PRODUCER / next(p.name for p in (tmp_path / UR.PRODUCER).glob("runs-*.jsonl"))
    text = path.read_text(encoding="ascii")
    path.write_text(text.replace('"events":51', '"events":52'), encoding="ascii")
    why = B0.verify(r, tmp_path)
    assert any("does not hash as cited" in w for w in why) and "the records derive a different receipt" in why


def test_verify_finds_a_missing_records_file(tmp_path: Path) -> None:
    r = _derive(build(tmp_path))
    for p in (tmp_path / PC.PRODUCER).glob("runs-*.jsonl"):
        p.unlink()
    assert any(w.endswith(": missing") for w in B0.verify(r, tmp_path))


def test_main_derives_and_verifies(tmp_path: Path, capsys, monkeypatch) -> None:
    build(tmp_path)
    monkeypatch.setenv("GRID_D1_RUN_DIR", str(tmp_path))
    assert B0.main(["--through", "2026-12-16", "--as-of", NOW.isoformat()]) == 0  # no wall clock
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["b0"] == "2026-12-16" and receipt["records_as_of"] == NOW.isoformat()
    out = tmp_path.parent / f"{tmp_path.name}-receipt.json"
    out.write_text(json.dumps(receipt), encoding="utf-8")
    assert B0.main(["--verify", str(out)]) == 0 and json.loads(capsys.readouterr().out) == {"ok": True, "why": []}
    out.write_text(json.dumps({**receipt, "b0": None}), encoding="utf-8")
    assert B0.main(["--verify", str(out)]) == 1


def test_derive_writes_nothing_and_reads_only(tmp_path: Path) -> None:
    build(tmp_path)
    before = sorted((p.relative_to(tmp_path), p.stat().st_mtime_ns, p.stat().st_size) for p in tmp_path.rglob("*"))
    _derive(tmp_path)
    after = sorted((p.relative_to(tmp_path), p.stat().st_mtime_ns, p.stat().st_size) for p in tmp_path.rglob("*"))
    assert before == after
    src = SCRIPT.read_text(encoding="utf-8")
    for banned in ("writer_engine", "RunLog(", "get_engine", "flock", "open(path, \"a\"", "write_text", "push-"):
        assert banned not in src, banned


def test_the_streamed_lines_are_the_stores_own(tmp_path: Path) -> None:
    build(tmp_path)
    for producer in (EC.PRODUCER, PC.PRODUCER, UR.PRODUCER):
        got = [rec for rec, _ in B0.lines(tmp_path, producer)]
        assert got == ST.read_records(tmp_path, producer, ["run_start", "run_end"])


# --------------------------------------------------------------------------------------------- the sealed result


def test_the_sealed_result_holds_its_seal_and_names_b0() -> None:
    r = json.loads(RESULT.read_text(encoding="utf-8"))
    body = {k: v for k, v in r.items() if k != "receipt_sha256"}
    assert r["receipt_sha256"] == hashlib.sha256(B0.canonical(body)).hexdigest()
    assert r["schema"] == B0.SCHEMA and r["b0"] == "2026-12-16" and r["through"] == "2026-12-16"
    assert datetime.fromisoformat(r["records_as_of"]) > datetime(2026, 12, 17, 1, 1, tzinfo=UTC)
    assert r["script_sha256"] == hashlib.sha256(SCRIPT.read_bytes()).hexdigest()
    assert [s["session"] for s in r["sessions"]] == ["2026-12-15", "2026-12-16"]
    assert [s["all_three"] for s in r["sessions"]] == [False, True]
    for v, named in r["record_named_files"].items():
        assert named == QV.entry(REC, v)["named_files"]


# --------------------------------------------------------------------------------------------- as of the seal (R1)


def test_a_later_run_leaves_the_receipt_verified(tmp_path: Path) -> None:
    r = _derive(build(tmp_path))
    later = datetime(2026, 12, 18, 15, 0, tzinfo=UTC)
    # a hand capture of 12-15, and a later capture, snapshot, decide rerun and poll for 12-16, all after the seal
    for rid, sess, sched in (("hand-1215", S1, False), ("hand-1216", S2, True)):
        _run(tmp_path, PC.PRODUCER, PC.PRODUCER_VERSION, rid, later,
             ("run_start", {"mode": "daily", "code": _code(PC.PRODUCER_VERSION)}),
             ("run_end", {"mode": "daily", "scheduled": sched, "session": sess.isoformat(), "status": "FAILED",
                          "before_deadline": False}))
    _run(tmp_path, UR.PRODUCER, UR.PRODUCER_VERSION, "snap-late", later,
         ("run_start", {"mode": "snapshot", "session": S2.isoformat(), "code": _code(UR.PRODUCER_VERSION, dirty=True)}),
         ("run_end", {"mode": "snapshot", "session": S2.isoformat(), "status": "OK", "before_deadline": False}))
    _poll(tmp_path, "poll-late", "2026-12-18T15:00:00+00:00", "2026-12-18T15:00:09+00:00", continuous=False)
    assert B0.verify(r, tmp_path) == []
    # derived now, the later runs are read (and the receipt differs), so the cut is what keeps it
    now = B0.derive(tmp_path, S2, as_of=datetime(2026, 12, 19, tzinfo=UTC))
    assert now["b0"] == "2026-12-16" and now["sessions"] != r["sessions"]


def test_a_cited_line_edit_still_fails_verify_after_later_runs(tmp_path: Path) -> None:
    r = _derive(build(tmp_path))
    _poll(tmp_path, "poll-late", "2026-12-18T15:00:00+00:00", "2026-12-18T15:00:09+00:00")
    path = next((tmp_path / PC.PRODUCER).glob("runs-*.jsonl"))
    path.write_text(path.read_text(encoding="ascii").replace('"stored_new":10451', '"stored_new":10452'),
                    encoding="ascii")
    why = B0.verify(r, tmp_path)
    assert any("does not hash as cited" in w for w in why) and "the records derive a different receipt" in why


def test_lines_after_the_cut_are_not_read_even_for_the_collector_status(tmp_path: Path) -> None:
    build(tmp_path, skip=("closing",))
    _poll(tmp_path, "poll-1216-1945", "2026-12-17T00:45:05+00:00", "2026-12-17T00:45:12+00:00")  # at its own start
    before = B0.derive(tmp_path, S2, as_of=datetime(2026, 12, 17, 0, 45, tzinfo=UTC))
    after = B0.derive(tmp_path, S2, as_of=NOW)
    assert before["sessions"][-1]["collector"]["status"] == "NOT_RUN" and after["b0"] == "2026-12-16"


def test_as_of_the_present_it_reads_as_the_producers_own_status(tmp_path: Path) -> None:
    build(tmp_path)  # every line is before NOW, so as of NOW the receipt reads what the producers' own status reads
    r = B0.derive(tmp_path, S2, as_of=NOW)  # an explicit instant: no wall clock (review note 3 of #1732)
    st = EC.session_status(tmp_path, S2)
    col = r["sessions"][-1]["collector"]
    assert (col["status"], col["reason"], col["closing_run_id"]) == (st.status, st.reason, st.closing_run_id)
    assert r["sessions"][-1]["universe_run"]["decision_log_run_id"] == UR.decision_log(tmp_path, S2)


def test_a_naive_as_of_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="time-zone aware"):
        B0.derive(build(tmp_path), S2, as_of=datetime(2026, 12, 17))


def test_the_cut_keeps_a_line_at_records_as_of_and_drops_one_a_microsecond_later(tmp_path: Path) -> None:
    """Review note 2 of #1732: the cut is ``at <= records_as_of``, to the microsecond the run records carry."""
    build(tmp_path)
    cut = datetime(2026, 12, 17, 2, 0, 0, 123456, tzinfo=UTC)
    for rid, at in (("cap-at-cut", cut), ("cap-after-cut", cut + timedelta(microseconds=1))):
        _run(tmp_path, PC.PRODUCER, PC.PRODUCER_VERSION, rid, at,
             ("run_start", {"mode": "daily", "code": _code(PC.PRODUCER_VERSION)}),
             ("run_end", {"mode": "daily", "scheduled": False, "session": S2.isoformat(), "status": "OK",
                          "before_deadline": False}))
    stamps = {rec["run_id"]: rec["at"] for rec, _ in B0.lines(tmp_path, PC.PRODUCER)}
    assert stamps["cap-at-cut"] == "2026-12-17T02:00:00.123456Z"  # the store keeps microseconds
    assert stamps["cap-after-cut"] == "2026-12-17T02:00:00.123457Z"
    for producer in (EC.PRODUCER, PC.PRODUCER, UR.PRODUCER):
        at_cut = {rec["run_id"] for rec, _ in B0.lines(tmp_path, producer, as_of=cut)}
        assert at_cut == {rec["run_id"] for rec, _ in B0.lines(tmp_path, producer)} - {"cap-after-cut"}
    r = B0.derive(tmp_path, S2, as_of=cut)
    assert [c["run_id"] for c in r["sessions"][-1]["capture"]["runs"]] == ["cap-1810", "cap-1920", "cap-at-cut"]
    assert r["b0"] == "2026-12-16" and r["records_as_of"] == "2026-12-17T02:00:00.123456+00:00"
    assert B0.verify(r, tmp_path) == []
    one_less = B0.derive(tmp_path, S2, as_of=cut - timedelta(microseconds=1))
    assert "cap-at-cut" not in [c["run_id"] for c in one_less["sessions"][-1]["capture"]["runs"]]
