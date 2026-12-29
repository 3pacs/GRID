"""Capital flow research files must outlive the release that wrote them, and be safe to share."""

import json
import os
import threading
from datetime import date, datetime, timedelta

import pytest

import analysis.capital_flows as flows

DAY = date(2026, 12, 29)


@pytest.fixture
def cache(tmp_path, monkeypatch):
    folder = tmp_path / "capital_flow_research"
    monkeypatch.setattr(flows, "_CACHE_DIR", folder)
    return folder


@pytest.fixture
def engine():
    return flows.CapitalFlowResearchEngine(db_engine=None, llm_client=object())


def _run(made=None, **more):
    made = made or datetime.now()  # noqa: DTZ005 -- the engine stamps runs with local time
    return {"as_of": DAY.isoformat(), "generated_at": made.isoformat(), "sectors": {}, **more}


def test_files_go_to_the_shared_root_where_there_is_one(tmp_path):
    assert flows.capital_flow_cache_dir(shared_root=tmp_path) == tmp_path / "capital_flow_research"


def test_a_host_without_the_shared_root_uses_its_checkout(tmp_path):
    assert flows.capital_flow_cache_dir(shared_root=tmp_path / "absent") == flows._CHECKOUT_CACHE_DIR
    assert flows._CHECKOUT_CACHE_DIR.parts[-2:] == ("outputs", "capital_flow_research")


def test_a_saved_run_is_read_back_as_it_was(cache, engine):
    result = _run()
    engine._save_cache("k", result)
    assert engine._load_cache("k", DAY) == result
    assert [p.name for p in cache.iterdir()] == ["k.json"]


def test_an_unwritable_folder_does_not_stop_the_research(tmp_path, monkeypatch, engine):
    (tmp_path / "a-file").write_text("")
    monkeypatch.setattr(flows, "_CACHE_DIR", tmp_path / "a-file" / "capital_flow_research")
    engine._save_cache("k", _run())
    assert engine._load_cache("k", DAY) is None


@pytest.mark.parametrize("step", ["fsync", "replace"])
def test_a_failed_save_keeps_the_last_good_file_and_leaves_no_litter(cache, engine, monkeypatch, step):
    good = _run(narrative="good")
    engine._save_cache("k", good)

    def full(*_args, **_kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(flows.os, step, full)
    engine._save_cache("k", _run(narrative="lost"))
    monkeypatch.undo()
    monkeypatch.setattr(flows, "_CACHE_DIR", cache)
    assert engine._load_cache("k", DAY) == good
    assert os.listdir(cache) == ["k.json"]


def test_two_writers_and_a_reader_only_ever_see_whole_files(cache, engine):
    runs = [_run(narrative=letter * size) for letter, size in (("a", 200_000), ("b", 50))]
    engine._save_cache("k", runs[0])
    stop, bad = threading.Event(), []

    def write(result):
        for _ in range(40):
            engine._save_cache("k", result)

    def read():
        while not stop.is_set():
            if engine._load_cache("k", DAY) not in runs:
                bad.append(1)

    reader = threading.Thread(target=read)
    writers = [threading.Thread(target=write, args=(r,)) for r in runs]
    reader.start()
    for w in writers:
        w.start()
    for w in writers:
        w.join()
    stop.set()
    reader.join()
    assert not bad
    assert os.listdir(cache) == ["k.json"]


def _stored(**changes):
    data = {"cache_version": flows._CACHE_VERSION, **_run()}
    data.update(changes)
    return json.dumps({k: v for k, v in data.items() if v is not None})


@pytest.mark.parametrize("text", [
    _stored(cache_version=flows._CACHE_VERSION + 1),
    _stored(cache_version=None),
    _stored(as_of="2026-12-28"),
    _stored(generated_at="yesterday"),
    _stored(generated_at=5),
    _stored(generated_at=None),
    _stored(generated_at="2999-01-01T00:00:00"),
    _stored(generated_at=(datetime.now() - timedelta(hours=5)).isoformat()),  # noqa: DTZ005
    "[]", "null", '{"cache_version": 1, "as_', "",
], ids=["newer version", "no version", "other date", "malformed time", "time is a number", "no time",
        "future", "too old", "a list", "null", "cut short", "empty"])
def test_a_file_that_does_not_fit_is_ignored_and_kept(cache, engine, text):
    cache.mkdir()
    (cache / "k.json").write_text(text)
    assert engine._load_cache("k", DAY) is None
    assert (cache / "k.json").read_text() == text


def test_another_version_uses_another_file(engine, monkeypatch):
    before = engine._cache_key(DAY, None)
    monkeypatch.setattr(flows, "_CACHE_VERSION", flows._CACHE_VERSION + 1)
    assert engine._cache_key(DAY, None) != before
