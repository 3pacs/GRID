"""Feature families an Oracle model can read (oracle/model_families.py) and the evolver that uses them.

On 2026-12-01, 303 of the 305 active Oracle models had ``signal_families =
[]`` (the evolver's hypothesis seeds), so none could read a feature. These pin
the derivation from signal sources, the engine-equivalent reach check, and
that ``ModelEvolver`` now stages only models whose families can vote. Several
fail on the code before this change (marked "before 12-01").

Offline: fake engines and a stubbed PIT matrix.
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any

import numpy as np
import pandas as pd
import pytest

from oracle import model_families as mf
from oracle.model_evolver import ModelEvolver

READABLE = {
    "equity": mf.FamilyReach(features=40, directional=30),
    "vol": mf.FamilyReach(features=20, directional=12),
    "credit": mf.FamilyReach(features=6, directional=4),
    "sentiment": mf.FamilyReach(features=200, directional=50),
    "rates": mf.FamilyReach(features=10, directional=0),       # all polarity 0: cannot vote
}


# ── Derivation ───────────────────────────────────────────────────────


def test_sources_map_to_the_families_they_measure() -> None:
    assert mf.families_for_source("feature:vol") == ("vol",)
    assert mf.families_for_source("alpha_research:dual_horizon_equity") == ("equity",)
    assert mf.families_for_source("sig:breaking_news") == ("sentiment",)
    # GRID's own inferences measure nothing.
    for source in ("trust_scorer", "snap:llm_task_sector_rotation", "snap:regime_detection", "", "feature:"):
        assert mf.families_for_source(source) == ()


def test_derived_families_keep_only_families_with_directional_readable_features() -> None:
    sources = ["alpha_research:dual_horizon_equity", "alpha_research:credit_cycle", "sig:darkpool",
               "feature:rates", "snap:llm_task_offshore_tier1", "sig:whale_options"]
    # darkpool -> flows (not readable), rates (no direction), the LLM task measures nothing.
    assert mf.derive_families(sources, READABLE) == ["credit", "equity", "sentiment"]
    assert mf.derive_families([], READABLE) == []
    assert mf.derive_families(sources, {}) == []


def test_fitness_is_the_engines_two_exits() -> None:
    assert mf.model_fitness(["equity"], READABLE).can_vote is True
    assert mf.model_fitness(["rates"], READABLE).can_vote is False          # 10 readable, 0 directional
    assert mf.model_fitness([], READABLE).can_vote is False
    two = {"x": mf.FamilyReach(features=2, directional=2)}
    assert mf.model_fitness(["x"], two).can_vote is False                    # < 3 signals


# ── Reach, by the engine's own read ──────────────────────────────────


class _Conn:
    def __init__(self, rows: list[tuple]) -> None:
        self.rows = rows

    def __enter__(self) -> "_Conn":
        return self

    def __exit__(self, *exc: Any) -> bool:
        return False

    def execute(self, stmt: Any, params: Any = None) -> Any:
        assert "model_eligible = TRUE" in str(stmt)
        rows = self.rows

        class _R:
            def fetchall(self) -> list[tuple]:
                return rows

        return _R()


class _Engine:
    def __init__(self, rows: list[tuple]) -> None:
        self.rows = rows

    def connect(self) -> _Conn:
        return _Conn(self.rows)


def test_family_reach_counts_features_with_five_observations_and_a_polarity(monkeypatch) -> None:
    from store import pit

    rows = [(1, "vix_spot", "vol"), (2, "spy_macd", "vol"), (3, "spy_rsi", "vol"),
            (4, "fed_funds_rate", "rates"), (5, "sparse_feature", "vol")]
    days = pd.date_range("2026-11-01", "2026-11-30", freq="D")
    matrix = pd.DataFrame({1: np.arange(30.0), 2: np.arange(30.0), 3: np.arange(30.0), 4: np.arange(30.0),
                           5: [np.nan] * 26 + [1.0, 2.0, 3.0, 4.0]}, index=days)
    seen: dict[str, Any] = {}

    def matrix_for(self, ids, start_date, end_date, as_of_date, vintage_policy):
        seen.update(ids=sorted(ids), window=(start_date, end_date, as_of_date), policy=vintage_policy)
        return matrix

    monkeypatch.setattr(pit.PITStore, "__init__", lambda self, engine: None)
    monkeypatch.setattr(pit.PITStore, "get_feature_matrix", matrix_for)
    reach = mf.family_reach(_Engine(rows), as_of=date(2026, 11, 30))
    # vix_spot -1, spy_macd +1, spy_rsi 0 (non-directional); sparse_feature has 4 observations.
    assert reach["vol"] == mf.FamilyReach(features=3, directional=2)
    assert reach["rates"].features == 1
    assert seen["window"] == (date(2026, 10, 31), date(2026, 11, 30), date(2026, 11, 30))
    assert seen["policy"] == "LATEST_AS_OF"


def test_coverage_tells_unsupported_from_partial(monkeypatch) -> None:
    """Retirement needs this: a family with eligible features that are not readable now is unknown."""
    from store import pit

    rows = [(1, "vix_spot", "vol"), (2, "spy_macd", "vol"), (3, "stale_vol", "vol"), (4, "fed_funds_rate", "rates")]
    days = pd.date_range("2026-11-01", "2026-11-30", freq="D")
    matrix = pd.DataFrame({1: np.arange(30.0), 2: np.arange(30.0), 3: [np.nan] * 30, 4: np.arange(30.0)},
                          index=days)
    monkeypatch.setattr(pit.PITStore, "__init__", lambda self, engine: None)
    monkeypatch.setattr(pit.PITStore, "get_feature_matrix", lambda self, *a, **k: matrix)
    coverage = mf.family_coverage(_Engine(rows), as_of=date(2026, 11, 30))
    assert coverage.eligible == {"rates": 1, "vol": 3}
    assert coverage.complete is True
    assert coverage.status("vol") == "partial"          # 2 of 3 readable now
    assert coverage.status("rates") == "complete"
    assert coverage.status("flows") == "unsupported"    # no eligible feature registered
    assert mf.FeatureCoverage(reach={}, eligible={"vol": 3}).complete is False
    assert mf.FeatureCoverage(reach={}, eligible={}).complete is False


# ── The evolver stages only models that can vote ─────────────────────


class _EvolverDB:
    """Just enough of oracle_models / discovered_hypotheses / signal_registry for ModelEvolver."""

    def __init__(self) -> None:
        self.models: dict[str, dict[str, Any]] = {}
        self.hypotheses: list[tuple] = []
        self.inserts: list[dict[str, Any]] = []

    def connect(self) -> "_EvolverDB":
        return self

    begin = connect

    def __enter__(self) -> "_EvolverDB":
        return self

    def __exit__(self, *exc: Any) -> bool:
        return False

    def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> Any:
        q = " ".join(str(getattr(stmt, "text", stmt)).lower().split())
        params = dict(params or {})
        rows: list[tuple] = []
        rowcount = 1
        if q.startswith("insert into oracle_models"):
            self.inserts.append(params)
            self.models[params["name"]] = {"signal_families": params["fam"], "signal_sources": params["src"],
                                           "active": False, "description": params["desc"]}
        elif "from discovered_hypotheses" in q:
            rows = self.hypotheses
        elif "select 1 from oracle_models where name" in q:
            rows = [(1,)] if params["n"] in self.models else []
        elif "select signal_families from oracle_models" in q:
            rows = [(m["signal_families"],) for m in self.models.values()
                    if m["active"] or m["description"].startswith("[shadow]")]
        elif q.startswith("select name, signal_sources, signal_families"):
            m = self.models.get(params["n"])
            rows = [(params["n"], m["signal_sources"], m["signal_families"], "", None)] if m else []
        elif "from signal_registry" in q:
            rows = [("trust_scorer",)]

        class _R:
            def __init__(self) -> None:
                self.rowcount = rowcount

            def fetchall(self) -> list[tuple]:
                return rows

            def fetchone(self) -> tuple | None:
                return rows[0] if rows else None

        return _R()


@pytest.fixture
def db(monkeypatch) -> _EvolverDB:
    monkeypatch.setattr(mf, "family_reach", lambda engine, as_of=None: dict(READABLE))
    return _EvolverDB()


def _hypothesis(hid: str, *sources: str) -> tuple:
    return (hid, f"{hid} thesis", json.dumps([{"signal_a": s} for s in sources]), 0.9)


def test_a_hypothesis_seed_gets_the_families_its_sources_measure(db) -> None:
    """Before 12-01: staged nothing (families=[] refused); before 11-21: wrote families=[]."""
    db.hypotheses = [_hypothesis("h1", "sig:breaking_news", "alpha_research:vix_exposure")]
    name = ModelEvolver(db)._from_hypothesis()
    assert name == "hyp_h1"
    assert json.loads(db.inserts[0]["fam"]) == ["sentiment", "vol"]
    assert db.inserts[0]["desc"].startswith("[shadow]")


def test_a_hypothesis_whose_sources_measure_nothing_readable_is_not_staged(db) -> None:
    db.hypotheses = [_hypothesis("h2", "snap:llm_task_sector_rotation", "feature:rates")]
    assert ModelEvolver(db)._from_hypothesis() is None
    assert db.inserts == []


def test_a_mutation_of_a_family_less_parent_gets_families_from_its_new_sources(db, monkeypatch) -> None:
    """Before 12-01: refused (the parent's empty families were copied)."""
    db.models["hyp_old"] = {"signal_families": "[]", "active": True, "description": "legacy",
                            "signal_sources": json.dumps(["alpha_research:dual_horizon_equity",
                                                          "sig:whale_options", "trust_scorer"])}
    evolver = ModelEvolver(db)
    monkeypatch.setattr(evolver, "_available_sources", lambda: ["alpha_research:credit_cycle"])
    import oracle.model_evolver as me
    monkeypatch.setattr(me.random, "random", lambda: 0.0)                  # add, not remove
    name = evolver._mutate("hyp_old")
    assert name is not None
    assert json.loads(db.inserts[0]["fam"]) == ["credit", "equity", "sentiment"]


def test_no_insert_without_a_vote_even_with_families(db) -> None:
    """A family set that cannot vote (rates: no directional feature) is refused at insert."""
    evolver = ModelEvolver(db)
    assert evolver._insert(name="x", desc="d", sources=["feature:rates"], families=["rates"],
                           parent=None, created_by="evolver:hypothesis") is False
    assert db.inserts == []


def test_reach_unavailable_stages_nothing(monkeypatch) -> None:
    def broken(engine, as_of=None):
        raise RuntimeError("db down")

    monkeypatch.setattr(mf, "family_reach", broken)
    db = _EvolverDB()
    db.hypotheses = [_hypothesis("h3", "feature:vol")]
    assert ModelEvolver(db)._from_hypothesis() is None
    assert db.inserts == []
