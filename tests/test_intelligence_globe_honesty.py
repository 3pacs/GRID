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

from datetime import date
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


def _trade_engine(rows=(), error=None):
    engine = _empty_engine()
    conn = engine.connect.return_value.__enter__.return_value

    def execute(stmt, params=None):
        sql = str(getattr(stmt, "text", stmt))
        res = MagicMock()
        res.fetchall.return_value = []
        if "FROM source_catalog" in sql:
            if error:
                raise error
            res.fetchall.return_value = [(7,)]
        elif "source_id = ANY" in sql:
            assert params["ids"] == ["us_china_bilateral"] and "pull_status = 'SUCCESS'" in sql
            res.fetchall.return_value = list(rows)
        return res

    conn.execute.side_effect = execute
    return engine


def _flows(monkeypatch, engine):
    monkeypatch.setattr(ir, "get_db_engine", lambda: engine)
    out = ir._build_globe_data()
    return out["flows"], out["flows_unavailable"]


def test_no_stored_trade_value_means_no_arcs_and_a_reason(monkeypatch):
    flows, why = _flows(monkeypatch, _trade_engine())
    assert flows == []
    assert "no bilateral trade value" in why["trade"] and "no bilateral capital-flow source" in why["capital"]


def test_a_failed_trade_read_means_no_arcs_and_a_reason(monkeypatch):
    flows, why = _flows(monkeypatch, _trade_engine(error=RuntimeError("db down")))
    assert flows == [] and "could not be read" in why["trade"]


def test_a_measured_pair_keeps_its_own_value_and_claims_no_balance(monkeypatch):
    rows = [("us_china_bilateral", 582.4e9, date(2026, 1, 1)), ("us_china_bilateral", 575.0e9, date(2025, 12, 31))]
    [flow], why = _flows(monkeypatch, _trade_engine(rows))
    # Not on the USA-IND arc, where matching "in" inside "china" used to put it.
    assert (flow["from"], flow["to"], flow["type"], flow["volume"]) == ("USA", "CHN", "trade", 582.4e9)
    assert flow["direction"] is None and flow["as_of"] == "2026-01-01"
    assert why["trade"] is None


def test_a_stored_zero_is_a_missing_record_not_a_measured_zero(monkeypatch):
    flows, why = _flows(monkeypatch, _trade_engine([("us_china_bilateral", 0.0, date(2026, 1, 1))]))
    assert flows == [] and why["trade"]
