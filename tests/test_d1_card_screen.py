"""The research-card screen's reader and API (GRID #1131, item 7). Files only: no database and no price.

The cards are the committed live sample's (``docs/research/d1-live-sample``), written again through ``store.RunLog`` so
that each test's record is a whole, verifiable file.
"""

from __future__ import annotations

import ast
import copy
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from analysis import d1_card_record as CR
from analysis import d1_card_screen as CS
from ingestion.d1_forward import store as ST
from tests.d1_forward_support import WeekdayCalendar

REPO = Path(__file__).resolve().parents[1]
SAMPLE = next((REPO / "docs/research/d1-live-sample").glob("*.sample.jsonl"))
CARDS = [r for r in map(json.loads, SAMPLE.read_text(encoding="utf-8").splitlines()) if r["kind"] == "card"]
CAL = WeekdayCalendar()
RUN = datetime(2026, 12, 18, 1, 16, tzinfo=UTC)  # 20:16 New York on Thursday the 17th
NOW = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
READ_CARD = next(c for c in CARDS if c["card_kind"] == "CARD")


@pytest.fixture(autouse=True)
def _no_cache():
    CS._cache.clear()


def write_run(root: Path, cards, at: datetime = RUN, *, run_id: str = "run-1", status: str | None = "OK") -> Path:
    with ST.RunLog(root, CR.PRODUCER, CR.RECORD_VERSION, run_id, clock=lambda: at) as log:
        log.write("run_start", cutoff=ST._iso(at))
        for c in cards:
            log.write("card", **{k: c[k] for k in ("card_id", "version_id", "card_kind", "supersedes", "day0",
                                                   "outcome_window_opens", "body", "read")})
        if status:
            log.write("run_end", ended_db=ST._iso(at + timedelta(minutes=2)), status=status)
        return log.path


def test_the_last_version_of_each_card_is_listed_newest_first(tmp_path):
    write_run(tmp_path, CARDS)
    newer = copy.deepcopy(READ_CARD) | {"version_id": "f" * 64, "supersedes": READ_CARD["version_id"]}
    write_run(tmp_path, [newer], RUN + timedelta(days=1), run_id="run-2")
    state = CS.load(tmp_path, NOW + timedelta(days=1), CAL)
    got = CS.page(state)
    assert (got["status"], got["available"], got["stale"], got["total"]) == ("ok", True, False, len(CARDS))
    assert got["as_of"] == ST._iso(RUN + timedelta(days=1)) and got["files"]["count"] == 2
    row = next(r for r in got["entries"] if r["card_id"] == READ_CARD["card_id"])
    assert (row["version_id"], row["kind"], row["run_id"]) == ("f" * 64, "CARD", "run-2")
    assert row["already_moved"]["value"] == READ_CARD["body"]["already_moved"]["value"]
    assert row["filer_cik"] == "920760" and row["recorded_before_outcomes"] is False  # run-2 is a day later
    days = [r["day0"] or "9999" for r in got["entries"]]
    assert days == sorted(days, reverse=True)
    full = CS.card(state, READ_CARD["card_id"])
    assert full["body"] == READ_CARD["body"] and [v["version_id"] for v in full["versions"]] == [
        READ_CARD["version_id"], "f" * 64]


def test_filters_and_pages_count_the_whole_record(tmp_path):
    write_run(tmp_path, CARDS)
    state = CS.load(tmp_path, NOW, CAL)
    whole = CS.page(state)["counts"]
    assert whole["by_kind"] == {"ABSTENTION": 3, "CARD": 1} and whole["contradicted"] == 1
    held = CS.page(state, kind="ABSTENTION", limit=2)
    assert (held["total"], len(held["entries"]), held["has_more"], held["counts"]) == (3, 2, True, whole)
    assert not CS.page(state, kind="ABSTENTION", limit=2, offset=2)["has_more"]
    assert CS.page(state, reason="NOT_AN_8K")["total"] == 1
    odd = CS.page(state, contradicted=True)["entries"]
    assert [r["contradictions"] for r in odd] == [1]
    assert CS.page(state, family="D1-F9")["entries"] == []


@pytest.mark.parametrize("case", ["none", "empty", "unfinished", "failed", "edited", "cut", "locked"])
def test_a_record_that_cannot_be_shown_says_why_and_shows_no_card(tmp_path, case, monkeypatch):
    want = {"none": "not_initialized", "edited": "record_broken", "cut": "record_broken",
            "locked": "unreadable"}.get(case, "empty")
    if case == "empty":
        (tmp_path / CR.PRODUCER).mkdir()
    elif case != "none":
        path = write_run(tmp_path, CARDS, status={"unfinished": None, "failed": "FAILED"}.get(case, "OK"))
        lines = path.read_bytes().splitlines(keepends=True)
        if case == "edited":
            path.write_bytes(path.read_bytes().replace(b'"NOT_RANKED', b'"RANKED', 1))
        elif case == "cut":
            path.write_bytes(b"".join(lines[:1] + lines[2:]))
        elif case == "locked":
            monkeypatch.setattr(Path, "read_bytes", lambda self: (_ for _ in ()).throw(PermissionError("no")))
    got = CS.page(CS.load(tmp_path, NOW, CAL))
    assert (got["status"], got["available"], got["entries"]) == (want, False, [])
    assert got["reason"] and got["total"] is None and got["counts"] is None and got["as_of"] is None
    assert got["stale"] is None


def test_a_line_still_being_written_is_left_out_and_not_called_broken(tmp_path):
    path = write_run(tmp_path, CARDS)
    first = CS.page(CS.load(tmp_path, NOW, CAL))
    with open(path, "ab") as stream:
        stream.write(b'{"seq":7,"kind":"run_st')
    got = CS.page(CS.load(tmp_path, NOW, CAL))
    assert got["status"] == "ok" and got["entries"] == first["entries"]


def test_the_record_is_stale_once_a_due_run_has_not_ended(tmp_path):
    write_run(tmp_path, CARDS)  # Thursday's run
    stale = lambda *a: CS.load(tmp_path, datetime(*a, tzinfo=UTC), CAL)["stale"]  # noqa: E731
    assert stale(2026, 12, 19, 2, 0) is False  # Friday 21:00 New York: Friday's run may still be going
    assert stale(2026, 12, 19, 4, 0) is True  # Friday 23:00
    write_run(tmp_path, [], datetime(2026, 12, 19, 1, 16, tzinfo=UTC), run_id="run-2")
    assert stale(2026, 12, 21, 20, 0) is False  # Monday afternoon: Friday's is the last one due
    assert stale(2026, 12, 22, 4, 0) is True


def test_only_the_newest_files_are_read_and_an_unchanged_one_once(tmp_path, monkeypatch):
    monkeypatch.setattr(CS, "FILES", 2)
    for n in range(3):
        write_run(tmp_path, CARDS[:1] if n else CARDS, RUN + timedelta(days=n), run_id=f"run-{n}")
    read = []
    index = CS._index
    monkeypatch.setattr(CS, "_index", lambda p: read.append(p.name) or index(p))
    for _ in range(2):
        got = CS.page(CS.load(tmp_path, NOW + timedelta(days=2), CAL))
        assert got["total"] == 1 and got["files"]["count"] == 2
    assert len(read) == 2


def test_a_card_whose_line_changed_after_the_check_is_refused(tmp_path):
    path = write_run(tmp_path, CARDS)
    state = CS.load(tmp_path, NOW, CAL)
    path.write_bytes(path.read_bytes().replace(b'"NOT_RANKED', b'"NOT_RANKEX'))
    with pytest.raises((CS.RecordBroken, ValueError)):
        CS.card(state, READ_CARD["card_id"])


# ------------------------------------------------------------------------------------------------- the API


@pytest.fixture()
def client(tmp_path, monkeypatch):
    from api.auth import require_auth
    from api.routers import research_cards as R

    monkeypatch.setattr(R.settings, "GRID_D1_RUN_DIR", str(tmp_path))
    app = FastAPI()
    app.include_router(R.router)
    app.dependency_overrides[require_auth] = lambda: "t"
    return TestClient(app)


def test_the_api_serves_the_list_and_a_card(client, tmp_path):
    write_run(tmp_path, CARDS)
    got = client.get("/api/v1/research/cards", params={"kind": "CARD"}).json()
    assert got["total"] == 1 and got["research_only"] is True and "not ranked" in got["order"]
    card = client.get(f"/api/v1/research/cards/{READ_CARD['card_id']}").json()
    assert card["body"]["recommendation"]["value"] is None and card["body"]["ranking"]["value"] is None
    assert client.get("/api/v1/research/cards/d1-card:0000000000-26-000000").status_code == 404


def test_the_api_checks_its_input_and_labels_a_missing_record(client):
    assert client.get("/api/v1/research/cards").json()["status"] == "not_initialized"
    assert client.get("/api/v1/research/cards/d1-card:0000000000-26-000000").status_code == 503
    for bad in ({"kind": "BUY"}, {"reason": "x"}, {"limit": 0}, {"limit": 201}, {"offset": -1}):
        assert client.get("/api/v1/research/cards", params=bad).status_code == 422
    assert client.get("/api/v1/research/cards/..%2F..%2Fetc").status_code in (404, 422)


def test_the_api_needs_a_login(tmp_path, monkeypatch):
    from api.routers import research_cards as R

    app = FastAPI()
    app.include_router(R.router)
    assert TestClient(app).get("/api/v1/research/cards").status_code in (401, 403)
    assert '("research_cards", "api.routers.research_cards"' in (REPO / "api/main.py").read_text(encoding="utf-8")


def test_the_reader_writes_nothing_and_reads_no_database():
    tree = ast.parse((REPO / "analysis/d1_card_screen.py").read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = getattr(node.func, "attr", getattr(node.func, "id", ""))
            assert name not in ("RunLog", "write", "write_text", "write_bytes", "mkdir", "unlink", "writer_engine",
                                "connect", "record")
            if name == "open":
                assert node.args[1].value == "rb"
