"""Tests for intelligence.sector_health.

Uses a MagicMock Engine that dispatches SQL queries to a side-effect
function, so every test can tailor the rows returned per table.

Covers:
  * end-to-end ``compute_sector_health`` with full data
  * explicit unavailable payload when every sub-score is missing (never a neutral 50)
  * partial coverage reporting when only some sub-scores have data
  * snapshot writer and router refuse to persist/cache an unavailable result
  * trend computation with and without prior snapshot rows
  * narrative template formatting
  * FastAPI endpoint shape + 404 for unknown sectors
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from unittest.mock import MagicMock

import pytest

from intelligence import sector_health as sh

@pytest.fixture(autouse=True)
def stable_source_generation(monkeypatch):
    monkeypatch.setattr(sh, "get_financial_generation", lambda conn, actor_ids: "a" * 32)
    monkeypatch.setattr(sh, "verified_financial_actors", lambda conn, tickers: {t.upper() for t in tickers})
    monkeypatch.setattr(sh, "register_scope", lambda conn, actor_ids: "b" * 32)
    monkeypatch.setattr(sh, "record_list_build", lambda *args: None)


# ─────────────────────────────────────────────────────────────────
# Mock engine helpers
# ─────────────────────────────────────────────────────────────────

def _make_router_engine(side_effect):
    """Build a mock engine whose ``conn.execute`` delegates to the
    ``side_effect`` callable: ``side_effect(sql_text, params) -> MagicMock``
    where the returned mock must support ``.fetchall()`` / ``.fetchone()``.
    """
    engine = MagicMock()
    conn = MagicMock()

    def execute(stmt, *args, **kwargs):
        sql = str(getattr(stmt, "text", stmt))
        params = {}
        try:
            params = stmt.compile().params  # type: ignore[attr-defined]
        except Exception:
            pass
        return side_effect(sql, params)

    conn.execute.side_effect = execute
    engine.connect.return_value.__enter__ = MagicMock(return_value=conn)
    engine.connect.return_value.__exit__ = MagicMock(return_value=False)
    engine.begin.return_value.__enter__ = MagicMock(return_value=conn)
    engine.begin.return_value.__exit__ = MagicMock(return_value=False)
    return engine, conn


def _res(rows=None, one=None):
    """Wrap rows into a MagicMock supporting fetchall/fetchone."""
    m = MagicMock()
    m.fetchall.return_value = rows if rows is not None else []
    if one is not None:
        m.fetchone.return_value = one
    elif rows:
        m.fetchone.return_value = rows[0]
    else:
        m.fetchone.return_value = None
    return m


def _regclass(value: str | None):
    """Return a fetchone-style row for to_regclass queries."""
    return (value,)


# ─────────────────────────────────────────────────────────────────
# Tests
# ─────────────────────────────────────────────────────────────────

def test_compute_sector_health_full_data_returns_0_to_100():
    """With full happy-path data for every sub-score, compute_sector_health
    must return a score in [0, 100], populate every component, and emit
    a narrative string."""

    def side_effect(sql: str, params: dict):
        s = sql.lower()
        if "to_regclass" in s:
            return _res(one=_regclass("public.dummy"))
        if "from capital_flows" in s:
            # One statement serves both financial scorers. Margins expand.
            return _res(rows=[
                ("NVDA", date(2025, 12, 31), "revenue", 1000.0),
                ("NVDA", date(2025, 12, 31), "cogs", 400.0),
                ("NVDA", date(2024, 12, 31), "revenue", 900.0),
                ("NVDA", date(2024, 12, 31), "cogs", 380.0),
                ("NVDA", date(2023, 12, 31), "revenue", 800.0),
                ("NVDA", date(2023, 12, 31), "cogs", 360.0),
                ("NVDA", date(2022, 12, 31), "revenue", 700.0),
                ("NVDA", date(2022, 12, 31), "cogs", 350.0),
                ("NVDA", date(2025, 12, 31), "opex", 200.0),
                ("NVDA", date(2025, 12, 31), "capex", 100.0),
                ("NVDA", date(2025, 12, 31), "dividends", 30.0),
                ("NVDA", date(2025, 12, 31), "buybacks", 40.0),
                ("NVDA", date(2025, 12, 31), "debt_issuance", 20.0),
            ])
        if "from supply_chain_edges" in s:
            # low chokepoint avg → strong chokepoint sub-score
            return _res(one=(0.25,))
        if "from insider_trades" in s:
            return _res(one=(10.0, 2.0))  # strong net buys
        if "from congressional_trades" in s:
            return _res(one=(4.0, 1.0))
        if "from dark_pool_weekly" in s or "from dark_pool" in s:
            return _res(rows=[(0.40,), (0.42,), (0.38,)])  # accumulation
        if "from sector_health_snapshots" in s:
            return _res(one=None)
        return _res()

    engine, _ = _make_router_engine(side_effect)
    result = sh.compute_sector_health(engine, "Technology")

    assert 0.0 <= result["score"] <= 100.0
    assert set(result["components"].keys()) == set(sh.WEIGHTS.keys())
    for k, v in result["components"].items():
        assert 0.0 <= v <= 1.0, f"{k} out of range: {v}"
    assert isinstance(result["narrative"], str) and len(result["narrative"]) > 0
    # No qualified prior observation means trend unavailable.
    assert result["trend_30d"] is None
    # Full-data scenario should be clearly above neutral (50)
    assert result["score"] > 55.0


def test_compute_sector_health_no_data_is_unavailable_not_neutral_50():
    """Every table absent -> explicit unavailable payload, never score 50."""

    def side_effect(sql: str, params: dict):
        s = sql.lower()
        if "to_regclass" in s:
            return _res(one=_regclass(None))  # every table absent
        return _res()

    engine, _ = _make_router_engine(side_effect)
    result = sh.compute_sector_health(engine, "Technology")

    assert result["status"] == "unavailable"
    assert result["score"] is None
    assert result["trend_30d"] is None
    assert result["components"] == {}
    assert result["as_of"] is None
    assert "no underlying data" in result["reason"]
    assert "unavailable" in result["narrative"]
    assert result["data_coverage"]["with_data"] == []
    assert set(result["data_coverage"]["missing_neutral_filled"]) == set(sh.WEIGHTS)


def test_compute_sector_health_partial_data_reports_coverage():
    """Only dark-pool data exists -> the other five are neutral-filled and
    the payload says so; the score is a real number built on that basis."""

    def side_effect(sql: str, params: dict):
        s = sql.lower()
        if "to_regclass" in s:
            name = params.get("n")
            return _res(one=_regclass(name if name == "public.dark_pool_weekly" else None))
        if "from dark_pool_weekly" in s:
            return _res(rows=[(0.40,), (0.42,), (0.38,)])  # accumulation -> 1.0
        return _res()

    engine, _ = _make_router_engine(side_effect)
    result = sh.compute_sector_health(engine, "Technology")

    assert result["status"] == "ok"
    assert result["data_coverage"]["with_data"] == ["dark_pool"]
    assert set(result["data_coverage"]["missing_neutral_filled"]) == set(sh.WEIGHTS) - {"dark_pool"}
    assert result["components"]["dark_pool"] == 1.0
    for k in sh.WEIGHTS:
        if k != "dark_pool":
            assert result["components"][k] == sh.NEUTRAL
    # 0.9 of the weight neutral-filled at 0.5 + 0.1 weight at 1.0 = 0.55
    assert result["score"] == 55.0
    assert "Neutral-filled (no data): " in result["narrative"]
    assert "dark_pool" not in result["narrative"].split("Neutral-filled")[1]


def test_compute_sector_health_query_failure_is_unavailable():
    engine = MagicMock()
    engine.connect.side_effect = RuntimeError("connection refused")

    result = sh.compute_sector_health(engine, "Technology")

    assert result["status"] == "unavailable"
    assert result["score"] is None
    assert "connection refused" in result["reason"]


def test_snapshot_all_sectors_skips_unavailable(monkeypatch):
    """An unavailable sector must never be persisted as a 50.0 snapshot row."""
    engine = MagicMock()
    builds = MagicMock()
    monkeypatch.setattr(sh, "record_list_build", builds)
    monkeypatch.setattr(
        sh, "compute_sector_health",
        lambda _engine, name: sh._unavailable(name, "no underlying data for any component"),
    )

    out = sh.snapshot_all_sectors(engine)

    assert out["snapshots_written"] == 0
    assert out["snapshots_skipped_unavailable"] == len(out["sectors"]) > 0
    assert out["upsert_failed"] == 0
    for entry in out["sectors"].values():
        assert entry["score"] is None
        assert entry["status"] == "unavailable"
    # Nothing to score is recorded as a finished build with no rows, so the
    # rebuild step does not take it for a list that still waits.
    assert [c.args[-1] for c in builds.call_args_list] == [0] * len(out["sectors"])
    assert not any("sector_health_snapshots" in str(c) for c in engine.mock_calls)


def test_snapshot_all_sectors_default_date_is_utc_not_local(monkeypatch):
    """The default ``snapshot_date`` must come from
    ``datetime.now(timezone.utc).date()``, not ``date.today()`` (the
    local calendar date) — Hermes's due-period boundary is a UTC
    concept, and a naive local date would desync from it near midnight
    in any non-UTC deployment timezone."""
    fixed_utc_date = date(2026, 9, 20)

    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 9, 20, 0, 30, tzinfo=tz)

    monkeypatch.setattr(sh, "datetime", _FixedDatetime)
    monkeypatch.setattr(
        sh, "compute_sector_health",
        lambda _engine, name: sh._unavailable(name, "no data"),
    )

    out = sh.snapshot_all_sectors(MagicMock())

    assert out["date"] == fixed_utc_date.isoformat()


def test_snapshot_all_sectors_explicit_snapshot_date_used_for_upsert(monkeypatch):
    """An explicit ``snapshot_date`` (as passed by the Hermes scheduler
    for retry-within-due-period identity) must be the date bound into
    the upsert, not whatever "today" happens to be when the call runs."""
    from analysis.sector_map import SECTOR_MAP

    monkeypatch.setattr(
        sh, "compute_sector_health",
        lambda _engine, name: {
            "score": 60.0, "trend_30d": 0.0, "components": {"stub": True},
            "sec_generation": "a" * 32,
        },
    )

    captured_dates = []

    class _FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, stmt):
            compiled = stmt.compile()
            captured_dates.append(dict(compiled.params)["d"])
            result = MagicMock()
            result.rowcount = 1
            return result

    class _FakeEngine:
        def begin(self):
            return _FakeConn()

        connect = begin

    forced_date = date(2026, 1, 5)
    out = sh.snapshot_all_sectors(_FakeEngine(), snapshot_date=forced_date)

    assert out["date"] == forced_date.isoformat()
    assert out["upsert_failed"] == 0
    assert len(captured_dates) == len(SECTOR_MAP)
    assert all(d == forced_date for d in captured_dates)


def test_snapshot_all_sectors_counts_upsert_failures(monkeypatch):
    """A raised exception during the upsert must be counted in
    ``upsert_failed`` (additive to the existing warning log) so the
    Hermes scheduler can distinguish a partial DB failure from a clean
    run and avoid marking the due period done."""
    from analysis.sector_map import SECTOR_MAP

    monkeypatch.setattr(
        sh, "compute_sector_health",
        lambda _engine, name: {
            "score": 60.0, "trend_30d": 0.0, "components": {"stub": True},
            "sec_generation": "a" * 32,
        },
    )

    engine = MagicMock()
    engine.begin.side_effect = RuntimeError("db gone")

    out = sh.snapshot_all_sectors(engine, snapshot_date=date(2026, 1, 5))

    assert out["snapshots_written"] == 0
    assert out["upsert_failed"] == len(SECTOR_MAP)


def test_endpoint_does_not_cache_unavailable(monkeypatch):

    from api.routers import sector_health as router_mod

    monkeypatch.setattr("utils.financial_cache.get_financial_generation", lambda conn: "a" * 32)

    router_mod._CACHE.clear()
    monkeypatch.setattr(
        "intelligence.sector_health.compute_sector_health",
        lambda engine, name: sh._unavailable(name, "computation failed: boom"),
    )
    monkeypatch.setattr(
        "api.routers.sector_health.get_db_engine", lambda: MagicMock(),
    )

    result = router_mod.get_sector_health("Technology", "test-token")
    assert result["status"] == "unavailable"
    assert result["score"] is None
    assert router_mod._CACHE.get("Technology") is None


def test_trend_from_snapshots_improving_and_deteriorating():
    """Covers both branches of ``_trend_from_snapshots`` + the default."""
    # improving: latest score comfortably above prior
    def improving(sql, params):
        s = sql.lower()
        if "to_regclass" in s:
            return _res(one=_regclass("public.sector_health_snapshots"))
        if "from sector_health_snapshots" in s:
            return _res(one=(40.0,))
        return _res()

    engine, conn = _make_router_engine(improving)
    with engine.connect() as c:
        trend = sh._trend_from_snapshots(c, "Technology", latest_score=55.0)
    assert trend == "improving"

    # deteriorating: latest well below prior
    def deteriorating(sql, params):
        s = sql.lower()
        if "to_regclass" in s:
            return _res(one=_regclass("public.sector_health_snapshots"))
        if "from sector_health_snapshots" in s:
            return _res(one=(70.0,))
        return _res()

    engine, conn = _make_router_engine(deteriorating)
    with engine.connect() as c:
        trend = sh._trend_from_snapshots(c, "Technology", latest_score=55.0)
    assert trend == "deteriorating"

    # no prior snapshot → stable
    def no_prior(sql, params):
        s = sql.lower()
        if "to_regclass" in s:
            return _res(one=_regclass("public.sector_health_snapshots"))
        if "from sector_health_snapshots" in s:
            return _res(one=None)
        return _res()

    engine, conn = _make_router_engine(no_prior)
    with engine.connect() as c:
        trend = sh._trend_from_snapshots(c, "Technology", latest_score=55.0)
    assert trend is None


def test_narrative_template_mentions_score_and_trend_and_levers():
    components = {
        "margin": 0.9, "chokepoints": 0.6, "capital_allocation": 0.5,
        "insider": 0.4, "congress": 0.3, "dark_pool": 0.2,
    }
    text = sh._build_narrative("Consumer Staples", 62.0, components, "improving")
    assert "Consumer Staples" in text
    assert "62" in text
    assert "trending up" in text
    # strongest = margin, weakest = dark_pool
    assert "margin trajectory" in text
    assert "dark-pool" in text


def test_endpoint_shape_and_unknown_sector(monkeypatch):
    """Endpoint returns the documented dict for known sectors and
    raises 404 for unknown ones."""

    from fastapi import HTTPException

    from api.routers import sector_health as router_mod

    monkeypatch.setattr("utils.financial_cache.get_financial_generation", lambda conn: "a" * 32)

    # Avoid the real DB engine and the TTL cache keeping stale values
    # across the two assertions below.
    router_mod._CACHE.clear() if hasattr(router_mod._CACHE, "clear") else None

    fake_result = {
        "sector": "Technology",
        "score": 67.5,
        "trend_30d": "stable",
        "components": {
            "margin": 0.7, "chokepoints": 0.6, "capital_allocation": 0.65,
            "insider": 0.55, "congress": 0.5, "dark_pool": 0.6,
        },
        "narrative": "Technology health 68/100 — stable. Strongest lever: ...",
        "as_of": datetime.now(timezone.utc).isoformat(),
    }

    def fake_compute(engine, sector_name):
        return fake_result

    monkeypatch.setattr(
        "intelligence.sector_health.compute_sector_health", fake_compute,
    )
    monkeypatch.setattr(
        "api.routers.sector_health.get_db_engine", lambda: MagicMock(),
    )

    result = router_mod.get_sector_health("Technology", "test-token")
    assert result["sector"] == "Technology"
    assert 0.0 <= result["score"] <= 100.0
    assert result["trend_30d"] in {"improving", "stable", "deteriorating"}
    assert set(result["components"].keys()) == set(sh.WEIGHTS.keys())
    assert isinstance(result["narrative"], str)
    assert "as_of" in result

    with pytest.raises(HTTPException) as excinfo:
        router_mod.get_sector_health("Atlantis", "test-token")
    assert excinfo.value.status_code == 404
