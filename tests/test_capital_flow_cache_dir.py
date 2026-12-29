"""Capital flow research files must outlive the release that wrote them."""

from datetime import date, datetime

import analysis.capital_flows as flows


def test_files_go_to_the_shared_root_where_there_is_one(tmp_path):
    assert flows.capital_flow_cache_dir(shared_root=tmp_path) == tmp_path / "capital_flow_research"


def test_a_host_without_the_shared_root_uses_its_checkout(tmp_path):
    assert flows.capital_flow_cache_dir(shared_root=tmp_path / "absent") == flows._CHECKOUT_CACHE_DIR
    assert flows._CHECKOUT_CACHE_DIR.parts[-2:] == ("outputs", "capital_flow_research")


def _engine():
    return flows.CapitalFlowResearchEngine(db_engine=None, llm_client=object())


def test_a_saved_run_is_read_back(tmp_path, monkeypatch):
    monkeypatch.setattr(flows, "_CACHE_DIR", tmp_path / "capital_flow_research")
    engine = _engine()
    key = engine._cache_key(date(2026, 12, 29), None)
    result = {"generated_at": datetime.now().isoformat(), "sectors": {}}
    engine._save_cache(key, result)
    assert engine._load_cache(key) == result


def test_an_unwritable_folder_does_not_stop_the_research(tmp_path, monkeypatch):
    blocker = tmp_path / "a-file"
    blocker.write_text("")
    monkeypatch.setattr(flows, "_CACHE_DIR", blocker / "capital_flow_research")
    engine = _engine()
    engine._save_cache("k", {"metadata": {}})
    assert engine._load_cache("k") is None
