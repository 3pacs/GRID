"""Honesty test for ``GET /api/v1/intelligence/globe``.

Before this change a country with no GDP/FX/night-lights data at all still
got ``activity_score: 0.5`` — a fabricated "neutral" reading indistinguishable
from a country that genuinely scored neutral on real inputs. This test pins
the honest contract: when nothing could be measured for a country,
``activity_score`` is ``None`` and ``gdp_signal`` is ``"no_data"``, never a
placeholder number.

No database is touched: the engine is a ``MagicMock`` that returns empty
result sets for every query.
"""

from __future__ import annotations

from datetime import date, timedelta
from unittest.mock import MagicMock

from api.routers import intelligence_risk as ir


def _empty_engine():
    """Mock engine whose every query returns an empty result set."""
    engine = MagicMock()
    conn = MagicMock()

    result = MagicMock()
    result.fetchall.return_value = []
    result.fetchone.return_value = None
    conn.execute.return_value = result

    engine.connect.return_value.__enter__ = MagicMock(return_value=conn)
    engine.connect.return_value.__exit__ = MagicMock(return_value=False)
    return engine


def test_country_with_no_data_gets_null_activity_score_not_a_fake_neutral(monkeypatch):
    monkeypatch.setattr(ir, "get_db_engine", lambda: _empty_engine())

    result = ir._build_globe_data()

    assert result["countries"], "expected the fixed country list to be built"
    for country in result["countries"]:
        assert country["gdp_signal"] == "no_data", country
        assert country["activity_score"] is None, country
        assert country["fx_change_1m"] is None, country

    assert "generated_at" in result


def test_source_has_no_fabricated_neutral_default():
    import inspect

    src = inspect.getsource(ir._build_globe_data)
    # The old fallback: `... if score_parts else 0.5`
    assert "else 0.5" not in src


# ── Flows (GR0088) ───────────────────────────────────────────────────────────
# Every unmeasured trade pair used to be a $50B "surplus" arc, and eight capital
# arcs were literals. Only a measured pair may be an arc.


def _flows(monkeypatch, histories=None, error=None):
    asked = {}

    def history(_engine, series_id, since):
        if error:
            raise error
        asked[series_id] = since
        return (histories or {}).get(series_id, [])

    monkeypatch.setattr(ir, "get_db_engine", _empty_engine)
    monkeypatch.setattr(ir, "load_trade_history", history)
    out = ir._build_globe_data()
    if not error:
        assert set(asked) == {"us_china_exports", "us_china_imports"}
        # yearly values are dated January 1 and published the next year
        assert max(asked.values()) <= date.today() - timedelta(days=2 * 365)
    return out["flows"], out["flows_unavailable"]


def test_no_stored_trade_value_means_no_arcs_and_a_reason(monkeypatch):
    flows, why = _flows(monkeypatch)
    assert flows == []
    assert "no usable bilateral trade value" in why["trade"] and "no bilateral capital-flow source" in why["capital"]


def test_a_failed_trade_read_means_no_arcs_and_a_reason(monkeypatch):
    flows, why = _flows(monkeypatch, error=RuntimeError("db down"))
    assert flows == [] and "could not be read" in why["trade"]


def test_each_direction_is_its_own_arc_from_seller_to_buyer(monkeypatch):
    flows, why = _flows(monkeypatch, {
        "us_china_exports": [(date(2024, 1, 1), 148.0e9), (date(2025, 1, 1), 143.5e9)],
        "us_china_imports": [(date(2025, 1, 1), 440.0e9)],
    })
    # Not on the USA-IND arc, where matching "in" inside "china" used to put it.
    assert [(f["from"], f["to"], f["type"], f["volume"], f["as_of"]) for f in flows] == [
        ("USA", "CHN", "trade", 143.5e9, "2025-01-01"), ("CHN", "USA", "trade", 440.0e9, "2025-01-01")]
    assert [f["direction"] for f in flows] == [None, None]
    assert why["trade"] is None


def test_one_measured_direction_is_shown_alone(monkeypatch):
    [flow], why = _flows(monkeypatch, {"us_china_imports": [(date(2025, 1, 1), 440.0e9)]})
    assert (flow["from"], flow["to"]) == ("CHN", "USA") and why["trade"] is None


def test_a_measured_zero_stays_zero_with_its_own_year(monkeypatch):
    [flow], why = _flows(monkeypatch, {"us_china_exports": [(date(2024, 1, 1), 148.0e9), (date(2025, 1, 1), 0.0)]})
    assert (flow["volume"], flow["as_of"]) == (0.0, "2025-01-01") and why["trade"] is None


def test_a_bad_newest_value_is_not_replaced_by_an_older_year(monkeypatch):
    for bad in (float("nan"), float("inf"), -1.0):
        flows, why = _flows(monkeypatch, {"us_china_exports": [(date(2024, 1, 1), 148.0e9), (date(2025, 1, 1), bad)]})
        assert flows == [] and why["trade"]
