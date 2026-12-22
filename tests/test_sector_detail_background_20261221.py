"""GET /flows/sectors/{name}/detail serves the last computed copy and never computes inline.

Observed 2026-11-27, after the feature maps had moved out of the request: the page still
passed Cloudflare's ~100 s limit (two HTTP 524s), because the narrative's model call and the
connection graph ran inside it. A background thread now computes, at most one per sector.
"""
from __future__ import annotations

import os
import threading
import types

import pytest

os.environ.setdefault("ENVIRONMENT", "development")
os.environ.setdefault("DB_PASSWORD", "ci_placeholder_pw")

from api.routers import flows

SECTOR = "Technology"


def _payload(price=100.0, features="fresh", features_age=7):
    return {
        "sector": SECTOR, "etf": "XLK", "price": price, "change_1m": 0.02,
        "subsectors": {"Semis": {"weight": 1.0, "actors": [
            {"name": "Nvidia", "ticker": "NVDA", "pct_30d": 0.051},
            {"name": "Export rules", "ticker": None, "pct_30d": None},
        ]}},
        "sector_metrics": {"dark_pool_signal": None},
        "intelligence": {"lever_pullers": [], "convergence": [], "narrative": "", "narrative_state": "pending"},
        "connections": {"nodes": []},
        "feature_snapshot": {"state": features, "age_seconds": None if features == "unavailable" else features_age},
    }


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    def clear():
        for cache in (flows._sector_detail_copies, flows._sector_detail_failed, flows._sector_narrative_cache):
            cache.clear()
        flows._sector_detail_running.clear()

    clear()
    monkeypatch.setattr(flows, "_provenance", lambda tables: {"generated_at": "fixture"})
    monkeypatch.setattr(flows, "_generate_sector_narrative", lambda payload: "A story.")
    yield
    clear()


@pytest.fixture
def started(monkeypatch):
    """Record the background threads instead of running them."""
    threads = []

    class _Thread:
        def __init__(self, target=None, args=(), daemon=None, name=None):
            self.run = lambda: target(*args)
            threads.append(self)

        def start(self):
            pass

    monkeypatch.setattr(flows, "threading", types.SimpleNamespace(Thread=_Thread, Lock=threading.Lock))
    return threads


@pytest.fixture
def clock(monkeypatch):
    now = {"t": 1_800_000_000.0}
    monkeypatch.setattr(flows.time, "time", lambda: now["t"])
    monkeypatch.setattr(flows.time, "monotonic", lambda: now["t"])  # what the caches expire by
    return now


def _state(out):
    return out["detail_snapshot"]["state"]


def test_the_first_request_returns_at_once_with_no_figures(monkeypatch, started):
    monkeypatch.setattr(flows, "_build_sector_detail", lambda name: pytest.fail("computed inline"))
    out = flows.get_sector_detail(SECTOR, "t")
    assert _state(out) == "computing" and out["status"] == "unavailable" and out["reason"]
    assert out["sector"] == SECTOR and out["price"] is None and out["change_1m"] is None
    assert out["subsectors"] == {}
    # None, not []: an empty list would be counted as "0 trades".
    assert all(v is None for v in out["sector_metrics"].values())
    assert len(started) == 1


def test_at_most_one_computation_per_sector_at_a_time(started):
    for _ in range(5):
        assert _state(flows.get_sector_detail(SECTOR, "t")) == "computing"
    assert len(started) == 1
    flows.get_sector_detail("Energy", "t")                    # another sector has its own slot
    assert len(started) == 2


def test_the_finished_copy_is_served_with_its_age_and_narrative(monkeypatch, started, clock):
    monkeypatch.setattr(flows, "_build_sector_detail", lambda name: (_payload(), True))
    flows.get_sector_detail(SECTOR, "t")
    started[0].run()
    clock["t"] += 120
    out = flows.get_sector_detail(SECTOR, "t")
    assert _state(out) == "fresh" and out["detail_snapshot"]["age_seconds"] == 120
    assert out["price"] == 100.0 and "status" not in out
    assert out["intelligence"]["narrative"] == "A story." and out["intelligence"]["narrative_state"] == "ready"
    assert out["feature_snapshot"]["age_seconds"] == 127       # the z-scores aged with the copy
    assert flows._sector_detail_copies.get(SECTOR)["payload"]["feature_snapshot"]["age_seconds"] == 7
    assert len(started) == 1                                   # fresh: no refresh


def test_the_z_scores_go_stale_by_their_own_age_not_the_copys(monkeypatch, started, clock):
    monkeypatch.setattr(flows, "_build_sector_detail", lambda name: (_payload(features_age=250), True))
    flows._refresh_sector_detail(SECTOR)
    assert flows.get_sector_detail(SECTOR, "t")["feature_snapshot"] == {"state": "fresh", "age_seconds": 250}
    clock["t"] += 60                                           # past the maps' own 300 s
    out = flows.get_sector_detail(SECTOR, "t")
    assert _state(out) == "fresh"
    assert out["feature_snapshot"] == {"state": "stale", "age_seconds": 310}


@pytest.mark.parametrize("narrative_after", [0, 200])
def test_a_copy_is_not_served_past_the_life_of_its_z_scores(monkeypatch, started, clock, narrative_after):
    age = flows._FEATURE_MAPS_STALE_TTL - 1000

    def model(payload):
        clock["t"] += narrative_after
        return "A story."

    monkeypatch.setattr(
        flows, "_build_sector_detail", lambda name: (_payload(features="stale", features_age=age), True))
    monkeypatch.setattr(flows, "_generate_sector_narrative", model)
    flows._refresh_sector_detail(SECTOR)
    clock["t"] += 999 - narrative_after
    out = flows.get_sector_detail(SECTOR, "t")
    assert out["price"] == 100.0
    assert out["feature_snapshot"] == {"state": "stale", "age_seconds": round(age + 999)}
    clock["t"] += 2
    out = flows.get_sector_detail(SECTOR, "t")
    assert out["price"] is None and out["feature_snapshot"] is None and out["status"] == "unavailable"


def test_the_z_scores_age_through_a_slow_computation(monkeypatch, started, clock):
    def slow(name):
        clock["t"] += 90
        return _payload(), True

    monkeypatch.setattr(flows, "_build_sector_detail", slow)
    flows._refresh_sector_detail(SECTOR)
    out = flows.get_sector_detail(SECTOR, "t")
    assert out["detail_snapshot"]["age_seconds"] == 0 and out["feature_snapshot"]["age_seconds"] == 97


def test_an_old_copy_is_served_as_stale_while_one_refresh_runs(monkeypatch, started, clock):
    prices = iter([100.0, 101.0])
    monkeypatch.setattr(flows, "_build_sector_detail", lambda name: (_payload(next(prices)), True))
    flows._refresh_sector_detail(SECTOR)
    clock["t"] += flows._SECTOR_DETAIL_TTL + 60
    for _ in range(3):
        out = flows.get_sector_detail(SECTOR, "t")
        assert _state(out) == "stale" and out["price"] == 100.0
        assert out["detail_snapshot"]["age_seconds"] == 360
    assert len(started) == 1
    started[0].run()
    out = flows.get_sector_detail(SECTOR, "t")
    assert _state(out) == "fresh" and out["price"] == 101.0


def test_the_figures_are_published_before_the_model_call(monkeypatch, clock):
    seen = {}

    def slow_model(payload):
        seen.update(flows.get_sector_detail(SECTOR, "t"))
        clock["t"] += 200
        return "Late story."

    monkeypatch.setattr(flows, "_build_sector_detail", lambda name: (_payload(), True))
    monkeypatch.setattr(flows, "_generate_sector_narrative", slow_model)
    flows._refresh_sector_detail(SECTOR)
    assert seen["price"] == 100.0 and seen["intelligence"]["narrative_state"] == "pending"
    out = flows.get_sector_detail(SECTOR, "t")
    assert out["intelligence"]["narrative"] == "Late story."
    assert out["detail_snapshot"]["age_seconds"] == 200        # the narrative does not make the figures newer


def test_a_dead_model_costs_only_the_narrative(monkeypatch):
    def dead(payload):
        raise RuntimeError("model down")

    monkeypatch.setattr(flows, "_build_sector_detail", lambda name: (_payload(), True))
    monkeypatch.setattr(flows, "_generate_sector_narrative", dead)
    flows._refresh_sector_detail(SECTOR)
    out = flows.get_sector_detail(SECTOR, "t")
    assert _state(out) == "fresh" and out["price"] == 100.0
    assert out["intelligence"]["narrative"] == "" and out["intelligence"]["narrative_state"] == "unavailable"


def test_a_failed_first_computation_says_failed_and_is_retried_later(monkeypatch, started):
    def broken(name):
        raise RuntimeError("db down")

    monkeypatch.setattr(flows, "_build_sector_detail", broken)
    flows.get_sector_detail(SECTOR, "t")
    started[0].run()                                           # never raises
    out = flows.get_sector_detail(SECTOR, "t")
    assert _state(out) == "failed" and out["status"] == "unavailable" and out["price"] is None
    assert len(started) == 1                                   # polling does not hammer a failing database
    flows._sector_detail_failed.clear()                        # the retry interval has passed
    assert _state(flows.get_sector_detail(SECTOR, "t")) == "computing"
    assert len(started) == 2


def test_an_incomplete_refresh_never_replaces_a_complete_copy(monkeypatch, started, clock):
    monkeypatch.setattr(flows, "_build_sector_detail", lambda name: (_payload(), True))
    flows._refresh_sector_detail(SECTOR)
    monkeypatch.setattr(flows, "_build_sector_detail", lambda name: (_payload(price=None), False))
    flows._refresh_sector_detail(SECTOR)
    assert flows.get_sector_detail(SECTOR, "t")["price"] == 100.0


def test_an_incomplete_first_copy_is_served_but_retried_soon_and_gets_no_narrative(monkeypatch, started, clock):
    monkeypatch.setattr(flows, "_build_sector_detail", lambda name: (_payload(features="unavailable"), False))
    monkeypatch.setattr(flows, "_generate_sector_narrative", lambda p: pytest.fail("a story from half the figures"))
    flows._refresh_sector_detail(SECTOR)
    out = flows.get_sector_detail(SECTOR, "t")
    assert out["price"] == 100.0 and out["feature_snapshot"]["age_seconds"] is None
    clock["t"] += flows._SECTOR_DETAIL_RETRY_SECONDS + 1
    assert _state(flows.get_sector_detail(SECTOR, "t")) == "stale" and len(started) == 1


def test_a_thread_that_cannot_start_frees_the_slot(monkeypatch):
    class _NoThread:
        def __init__(self, **_k):
            pass

        def start(self):
            raise RuntimeError("can't start new thread")

    monkeypatch.setattr(flows, "threading", types.SimpleNamespace(Thread=_NoThread))
    assert _state(flows.get_sector_detail(SECTOR, "t")) == "failed"
    assert not flows._sector_detail_running


def test_the_prompt_says_not_measured_for_an_unmeasured_change(monkeypatch):
    import sys

    monkeypatch.undo()                                         # the autouse fixture stubs the generator
    prompts = []
    client = types.SimpleNamespace(generate=lambda prompt, temperature: prompts.append(prompt) or {"response": "ok"})
    monkeypatch.setitem(sys.modules, "ollama.client", types.SimpleNamespace(get_client=lambda: client))
    assert flows._generate_sector_narrative({**_payload(), "change_1m": None}) == "ok"
    assert "NVDA (+5.1%)" in prompts[0]
    assert "Export rules (not measured)" in prompts[0]
    assert "ETF XLK 30d change: not measured." in prompts[0]
