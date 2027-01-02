"""The research-card screen's reader and API (GRID #1131, item 7). Files only: no database and no price.

The cards are the committed live sample's (``docs/research/d1-live-sample``), written again through ``store.RunLog`` so
that each test's record is a whole, verifiable file.
"""

from __future__ import annotations

import ast
import copy
import json
import os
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
            monkeypatch.setattr(CS.os, "open", lambda *a, **k: (_ for _ in ()).throw(PermissionError("no")))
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
    monkeypatch.setattr(CS, "_index", lambda p, data: read.append(p.name) or index(p, data))
    for _ in range(2):
        got = CS.page(CS.load(tmp_path, NOW + timedelta(days=2), CAL))
        assert got["total"] == 1 and got["files"]["count"] == 2
    assert len(read) == 2


def test_a_card_whose_line_changed_after_the_check_is_refused(tmp_path):
    path = write_run(tmp_path, CARDS)
    state = CS.load(tmp_path, NOW, CAL)
    path.write_bytes(path.read_bytes().replace(b'"NOT_RANKED', b'"NOT_RANKEX'))
    with pytest.raises(CS.RecordBroken):
        CS.card(state, READ_CARD["card_id"])
    path.write_bytes(path.read_bytes()[:200])  # cut inside another line
    with pytest.raises(CS.RecordBroken):
        CS.card(state, READ_CARD["card_id"])


def _write_lines(root: Path, lines: list[dict]) -> Path:
    """A whole file of the record whose chain is right, whatever its lines say."""
    folder = root / CR.PRODUCER
    folder.mkdir(parents=True, exist_ok=True)
    prev, out = ST.GENESIS, []
    for n, line in enumerate(lines, start=1):
        body = {"producer": CR.PRODUCER, "producer_version": CR.RECORD_VERSION, "run_id": "r", "at": ST._iso(RUN),
                **line, "seq": n, "prev_sha256": prev}
        prev = ST._line_sha(body)
        out.append(json.dumps({**body, "sha256": prev}, sort_keys=True, separators=(",", ":")))
    path = folder / "runs-2026-12-17.jsonl"
    path.write_text("\n".join(out) + "\n", encoding="ascii")
    return path


START = {"kind": "run_start", "cutoff": ST._iso(RUN)}
END = {"kind": "run_end", "status": "OK", "ended_db": ST._iso(RUN + timedelta(minutes=2))}
CARD = {k: v for k, v in READ_CARD.items() if k not in ("seq", "prev_sha256", "sha256", "run_id", "at")}


def _body(**kw) -> dict:
    return CARD | {"body": CARD["body"] | kw}


@pytest.mark.parametrize("lines", [
    [START, CARD | {"body": None}, END], [START, CARD | {"body": {}}, END], [START, {"kind": "card"}, END],
    [START, _body(mechanism={**CARD["body"]["mechanism"], "chain": "x"}), END], [START, _body(observations=[1]), END],
    [START, _body(horizons=None), END], [START, _body(priced_in={"value": None}), END],
    [START, CARD | {"read": {"cutoff": "2026-12-18T01:16:00"}}, END], [START, CARD | {"day0": "soon"}, END],
    [START, CARD | {"outcome_window_opens": 5}, END], [START, CARD | {"card_id": "../x"}, END],
    [START, CARD | {"card_kind": "BUY"}, END], [START, CARD, END | {"ended_db": "2026-12-18T01:18:00"}],
    [START, CARD, {"kind": "run_end", "status": "OK"}], [{"kind": "run_start"}, CARD, END], [CARD, END],
    [START, START, CARD, END], [START, CARD, END, END], [START, END, CARD], [START, CARD, END, START, CARD, END],
    [START | {"producer": "someone_else"}, CARD, END], [START | {"run_id": ["r"]}, CARD, END],
    [START, CARD, {"kind": "note"}, END], [START, CARD, {"kind": ["card"]}, END],
], ids=range(24))
def test_a_line_that_hashes_but_is_not_a_card_runs_refuses_the_record(tmp_path, client, lines):
    _write_lines(tmp_path, [START, CARD, END])
    assert client.get("/api/v1/research/cards").json()["total"] == 1
    _write_lines(tmp_path, lines)
    got = client.get("/api/v1/research/cards")
    assert got.status_code == 200 and got.json()["status"] == "record_broken" and got.json()["entries"] == []
    assert "is not a line of a card run" in got.json()["reason"] and str(tmp_path) not in got.text
    one = client.get(f"/api/v1/research/cards/{READ_CARD['card_id']}")
    assert one.status_code == 503 and str(tmp_path) not in one.text


def _fields(shape, at=()):
    """Every field :data:`CS.BODY` names, as a path into a body (``0`` for a list's first element)."""
    if isinstance(shape, CS._Maybe):
        yield from _fields(shape.shape, at)
    elif isinstance(shape, dict):
        for key, part in shape.items():
            yield (*at, key)
            yield from _fields(part, (*at, key))
    elif isinstance(shape, list):
        yield (*at, 0)
        yield from _fields(shape[0], (*at, 0))


#: The sample's card with one of everything the view can print.
FULL = copy.deepcopy(CARD["body"])
FULL["abstention"]["reasons"] = [{"reason": "NOT_AN_8K"}]
FULL["mechanism"]["counterexamples"] = [{"kind": "AN_8K_A_MAY_AMEND_IT", "ids": ["sec-8k:1"]}]
FULL["mechanism"]["chain"][0]["because"] = ["NOT_AN_8K"]
FULL["invalidation"][0]["basis"] = "NONE"


@pytest.mark.parametrize("path", list(_fields(CS.BODY)), ids=lambda p: ".".join(map(str, p)))
def test_an_object_where_the_view_prints_or_lists_a_field_refuses_the_record(tmp_path, client, path):
    _write_lines(tmp_path, [START, _body(**FULL), END])
    assert client.get(f"/api/v1/research/cards/{READ_CARD['card_id']}").status_code == 200
    held = FULL
    for key in path:  # a KeyError or IndexError here means FULL lacks the field
        held = held[key]
    # an object is right where an object belongs, whatever else it holds
    for bad in ([{}], 1.5, *([] if isinstance(held, dict) else [{"x": {}}])):
        body = copy.deepcopy(FULL)
        at = body
        for key in path[:-1]:
            at = at[key]
        at[path[-1]] = bad
        _write_lines(tmp_path, [START, _body(**body), END])
        assert client.get("/api/v1/research/cards").json()["status"] == "record_broken", bad
        assert client.get(f"/api/v1/research/cards/{READ_CARD['card_id']}").status_code == 503


@pytest.mark.parametrize(("part", "value"), [
    ("already_moved", {**CARD["body"]["already_moved"], "value": "NaN"}),
    ("already_moved", {**CARD["body"]["already_moved"], "value": "soon"}),
    ("observations", [{**CARD["body"]["observations"][0], "url": "javascript:alert(1)"}]),
    ("observations", [{**CARD["body"]["observations"][0], "first_public": "yesterday"}]),
    ("observations", [{**CARD["body"]["observations"][0], "first_public": "2026-12-16T21:34:25"}])])
def test_a_number_a_link_or_a_time_that_is_none_refuses_the_record(tmp_path, part, value):
    _write_lines(tmp_path, [START, _body(**{part: value}), END])
    assert CS.load(tmp_path, NOW, CAL)["status"] == "record_broken"


def test_a_value_json_does_not_have_and_a_run_in_two_files_are_refused(tmp_path):
    path = _write_lines(tmp_path, [START, _body(note=float("nan")), END])
    assert CS.load(tmp_path, NOW, CAL)["status"] == "record_broken"
    _write_lines(tmp_path, [START, CARD, END])
    path.with_name("runs-2026-12-16.jsonl").write_bytes(path.read_bytes())
    got = CS.load(tmp_path, NOW, CAL)
    assert got["status"] == "record_broken" and "two files" in got["reason"]


@pytest.mark.parametrize("case", ["link", "folder_link", "pipe", "directory", "large", "long_line"])
def test_only_a_plain_file_of_a_sane_size_is_read(tmp_path, case, monkeypatch):
    path = write_run(tmp_path / "real", CARDS)
    folder = tmp_path / CR.PRODUCER
    if case == "folder_link":
        folder.symlink_to(path.parent)
    else:
        folder.mkdir()
        at = folder / path.name
        if case == "link":
            at.symlink_to(path)
        elif case == "pipe":
            os.mkfifo(at)  # must not wait for a writer
        elif case == "directory":
            at.mkdir()
        else:
            at.write_bytes(path.read_bytes())
            monkeypatch.setattr(CS, "MAX_FILE" if case == "large" else "MAX_LINE", 2000)
    got = CS.page(CS.load(tmp_path, NOW, CAL))
    assert got["status"] in ("record_broken", "unreadable") and got["entries"] == [] and got["total"] is None


def test_a_file_swapped_or_rewritten_at_the_same_size_and_time_is_read_again(tmp_path):
    path = write_run(tmp_path, CARDS)
    good, st = path.read_bytes(), path.stat()
    bad = good.replace(b'"NOT_RANKED', b'"NOT_RANKEX', 1)
    assert CS.load(tmp_path, NOW, CAL)["status"] == "ok" and len(bad) == len(good)
    path.write_bytes(bad)
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert CS.load(tmp_path, NOW, CAL)["status"] == "record_broken"
    path.write_bytes(good)
    assert CS.load(tmp_path, NOW, CAL)["status"] == "ok"
    other = tmp_path / "other"
    other.write_bytes(bad)
    os.utime(other, ns=(st.st_atime_ns, st.st_mtime_ns))
    other.replace(path)
    assert CS.load(tmp_path, NOW, CAL)["status"] == "record_broken"


def test_a_file_that_changes_while_it_is_read_is_read_once_more(tmp_path, monkeypatch):
    path = write_run(tmp_path, CARDS)
    stamp, asked = CS._stamp, []

    def moving(changes: int):
        asked.clear()

        def fake(stream):
            asked.append(1)
            got = stamp(stream)
            return (*got[:4], got[4] + (len(asked) if len(asked) <= changes else 0))
        return fake

    monkeypatch.setattr(CS, "_stamp", moving(1))  # the first read is torn, the second holds
    assert CS.load(tmp_path, NOW, CAL)["status"] == "ok" and len(asked) == 4
    CS._cache.clear()
    monkeypatch.setattr(CS, "_stamp", moving(99))
    got = CS.load(tmp_path, NOW, CAL)
    assert (got["status"], got["cards"]) == ("unreadable", []) and "changed while" in got["reason"]
    # a file that only grew is the record being written: what was there first is served
    CS._cache.clear()
    grown = iter([0, 500])
    monkeypatch.setattr(CS, "_stamp", lambda s: (lambda t, g: (*t[:2], t[2] + g, *t[3:]))(stamp(s), next(grown)))
    with CS._open(path) as stream:
        assert CS._snapshot(stream, path.name)[1] == path.read_bytes()


# ------------------------------------------------------------------------------------------------- the API


@pytest.fixture()
def client(tmp_path, monkeypatch):
    from api.routers import research_cards as R

    monkeypatch.setattr(R.settings, "GRID_D1_RUN_DIR", str(tmp_path))
    app = FastAPI()
    app.include_router(R.router)
    app.dependency_overrides[R.require_admin] = lambda: "t"
    return TestClient(app)


def test_the_api_serves_the_list_and_a_card(client, tmp_path):
    write_run(tmp_path, CARDS)
    reply = client.get("/api/v1/research/cards", params={"kind": "CARD"})
    assert reply.headers["cache-control"] == "no-store, private"
    got = reply.json()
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


def test_only_an_admin_login_gets_a_card_whoever_asked_before(tmp_path, monkeypatch):
    from api.auth import create_token
    from api.routers import research_cards as R

    monkeypatch.setattr(R.settings, "GRID_D1_RUN_DIR", str(tmp_path))
    write_run(tmp_path, CARDS)
    app = FastAPI()
    app.include_router(R.router)
    client = TestClient(app)
    urls = ("/api/v1/research/cards", f"/api/v1/research/cards/{READ_CARD['card_id']}")

    def ask(role: str | None) -> list:
        head = {} if role is None else {"Authorization": f"Bearer {create_token(role=role, username='someone')}"}
        return [client.get(u, headers=head) for u in urls]

    for role, code in ((None, 401), ("contributor", 403), ("admin", 200), ("contributor", 403), ("viewer", 403), (None, 401)):
        got = ask(role)
        assert [r.status_code for r in got] == [code, code]
        if code == 200:
            assert all(r.headers["cache-control"] == "no-store, private" for r in got)
        else:
            assert not any(word in r.text for r in got for word in ("d1-card", "tiingo", "sha256", "0.0"))
    assert '("research_cards", "api.routers.research_cards"' in (REPO / "api/main.py").read_text(encoding="utf-8")


def test_the_reader_writes_nothing_and_reads_no_database():
    tree = ast.parse((REPO / "analysis/d1_card_screen.py").read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = getattr(node.func, "attr", getattr(node.func, "id", ""))
            assert name not in ("RunLog", "write", "write_text", "write_bytes", "mkdir", "unlink", "writer_engine",
                                "connect", "record")
            if name == "open":
                assert "O_RDONLY" in ast.dump(node) and "O_WRONLY" not in ast.dump(node) and "O_RDWR" not in ast.dump(node)
            if name == "fdopen":
                assert node.args[1].value == "rb"
