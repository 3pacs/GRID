"""Tests for the geo-spatial data endpoints and helper functions."""

from __future__ import annotations

import asyncio
import inspect
import json
from unittest.mock import MagicMock

import pytest

from api.routers.geo import FINANCIAL_CENTERS, _extract_geo


def _resolve_endpoint_result(value):
    if not inspect.isawaitable(value):
        return value
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(value)
    finally:
        loop.close()


# ── _extract_geo helper tests ──────────────────────────────────────


class TestExtractGeo:
    """Tests for the _extract_geo helper function."""

    def test_direct_coordinates_from_metadata(self):
        meta = {"lat": 40.7128, "lng": -74.006}
        result = _extract_geo(meta, "")
        assert result is not None
        assert result["lat"] == 40.7128
        assert result["lng"] == -74.006

    def test_direct_coordinates_from_json_string(self):
        meta = json.dumps({"lat": 51.5074, "lng": -0.1278})
        result = _extract_geo(meta, "")
        assert result is not None
        assert abs(result["lat"] - 51.5074) < 0.001
        assert abs(result["lng"] - (-0.1278)) < 0.001

    def test_jurisdiction_lookup(self):
        meta = {"jurisdiction": "UK"}
        result = _extract_geo(meta, "")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["UK"]["lat"]
        assert result["lng"] == FINANCIAL_CENTERS["UK"]["lng"]

    def test_country_code_lookup(self):
        meta = {"country": "JP"}
        result = _extract_geo(meta, "")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["JP"]["lat"]

    def test_headquarters_country_lookup(self):
        meta = {"headquarters_country": "SG"}
        result = _extract_geo(meta, "")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["SG"]["lat"]

    def test_name_inference_fed(self):
        result = _extract_geo(None, "Federal Reserve")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["US"]["lat"]

    def test_name_inference_treasury(self):
        result = _extract_geo(None, "US Treasury Department")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["US"]["lat"]

    def test_name_inference_boe(self):
        result = _extract_geo(None, "Bank of England")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["UK"]["lat"]

    def test_name_inference_boj(self):
        result = _extract_geo(None, "Bank of Japan")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["JP"]["lat"]

    def test_name_inference_pboc(self):
        result = _extract_geo(None, "PBOC")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["CN"]["lat"]

    def test_name_inference_ecb(self):
        result = _extract_geo(None, "European Central Bank")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["DE"]["lat"]

    def test_no_match_returns_none(self):
        result = _extract_geo(None, "Unknown Entity XYZ")
        assert result is None

    def test_empty_metadata_no_name(self):
        result = _extract_geo({}, "")
        assert result is None

    def test_none_metadata_none_name(self):
        result = _extract_geo(None, None)
        assert result is None

    def test_invalid_json_string_metadata(self):
        result = _extract_geo("not-json", "")
        assert result is None

    def test_invalid_lat_lng_values(self):
        meta = {"lat": "not_a_number", "lng": "bad"}
        result = _extract_geo(meta, "")
        assert result is None

    def test_zero_coordinates_are_a_real_position(self):
        assert _extract_geo({"lat": 0, "lng": 0}, "") == {"lat": 0.0, "lng": 0.0}
        assert _extract_geo({"lat": "0", "lng": 12.5}, "") == {"lat": 0.0, "lng": 12.5}

    def test_coordinate_bounds_are_inclusive(self):
        assert _extract_geo({"lat": 90, "lng": -180}, "") == {"lat": 90.0, "lng": -180.0}
        assert _extract_geo({"lat": "-90", "lng": "180"}, "") == {"lat": -90.0, "lng": 180.0}

    @pytest.mark.parametrize(
        ("lat", "lng"),
        [
            ("NaN", "12"), ("12", "nan"), ("Infinity", "1"), ("1", "-inf"),
            (float("nan"), 1), (1, float("inf")),
            (90.0001, 10), (10, -180.5), ("91", "10"), pytest.param(10**400, 10, id="huge-int"),
            (True, "7"), ("7", False), ([1], 2), ({"v": 1}, 2), (None, 2), ("", "1"),
        ],
    )
    def test_unusable_direct_coordinates_place_nothing(self, lat, lng):
        assert _extract_geo({"lat": lat, "lng": lng}, "") is None

    def test_unusable_direct_coordinates_fall_back_to_the_country(self):
        us = {"lat": FINANCIAL_CENTERS["US"]["lat"], "lng": FINANCIAL_CENTERS["US"]["lng"]}
        for lat, lng in [("NaN", "1"), (95, 0), (True, 1)]:
            assert _extract_geo({"lat": lat, "lng": lng, "country": "US"}, "") == us
        assert _extract_geo({"lat": "Infinity", "lng": 1}, "Federal Reserve Board") == us

    def test_lowercase_country_code(self):
        meta = {"jurisdiction": "uk"}
        result = _extract_geo(meta, "")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["UK"]["lat"]

    def test_long_country_code_truncated(self):
        meta = {"jurisdiction": "USA"}
        result = _extract_geo(meta, "")
        assert result is not None
        assert result["lat"] == FINANCIAL_CENTERS["US"]["lat"]


# ── Financial centers data tests ───────────────────────────────────


class TestFinancialCenters:
    """Verify the financial centers lookup table is well-formed."""

    def test_all_entries_have_required_keys(self):
        for code, data in FINANCIAL_CENTERS.items():
            assert "lat" in data, f"{code} missing lat"
            assert "lng" in data, f"{code} missing lng"
            assert "name" in data, f"{code} missing name"

    def test_lat_lng_are_valid_ranges(self):
        for code, data in FINANCIAL_CENTERS.items():
            assert -90 <= data["lat"] <= 90, f"{code} lat out of range: {data['lat']}"
            assert -180 <= data["lng"] <= 180, f"{code} lng out of range: {data['lng']}"

    def test_key_centers_present(self):
        for code in ["US", "UK", "JP", "CN", "DE", "SG", "HK"]:
            assert code in FINANCIAL_CENTERS, f"{code} missing from FINANCIAL_CENTERS"

    def test_offshore_centers_present(self):
        for code in ["PA", "VG", "KY", "BM"]:
            assert code in FINANCIAL_CENTERS, f"Offshore center {code} missing"


# ── Helper to build mock engine for endpoint tests ────────────────


def _make_mock_engine():
    """Create a mock SQLAlchemy engine with a mock connection."""
    engine = MagicMock()
    conn = MagicMock()
    engine.connect.return_value.__enter__ = MagicMock(return_value=conn)
    engine.connect.return_value.__exit__ = MagicMock(return_value=False)
    return engine, conn


def _make_mock_result(rows):
    """Create a mock result object that returns the given rows via .mappings().all()."""
    mock_mappings = MagicMock()
    mock_mappings.all.return_value = rows
    mock_mappings.__iter__.return_value = iter(rows)
    mock_result = MagicMock()
    mock_result.mappings.return_value = mock_mappings
    return mock_result


# ── API endpoint tests (mocked DB) ────────────────────────────────


class TestGeoFlowsEndpoint:
    """Test /api/v1/geo/flows endpoint with mocked database."""

    def test_flows_returns_structure(self):
        engine, conn = _make_mock_engine()

        conn.execute.side_effect = [
            _make_mock_result([
                {
                    "from_actor": "Federal Reserve",
                    "to_entity": "Bank of England",
                    "amount_estimate": 1_000_000_000,
                    "confidence": "estimated",
                    "flow_date": "2026-03-01",
                    "evidence": "test",
                    "from_category": "sovereign",
                    "from_meta": None,
                    "to_category": "sovereign",
                    "to_meta": None,
                }
            ]),
            _make_mock_result([]),  # dollar_flows empty
        ]

        from api.routers.geo import get_geo_flows

        result = _resolve_endpoint_result(
            get_geo_flows(flow_type="capital", days=90, min_amount=0, engine=engine, _=None)
        )

        assert "flows" in result
        assert "count" in result
        assert result["flow_type"] == "capital"
        assert len(result["flows"]) == 1
        assert result["flows"][0]["from_name"] == "Federal Reserve"
        assert result["flows"][0]["to_name"] == "Bank of England"

    def test_flows_empty_when_no_geo(self):
        engine, conn = _make_mock_engine()

        conn.execute.side_effect = [
            _make_mock_result([
                {
                    "from_actor": "Unknown Corp",
                    "to_entity": "Another Unknown",
                    "amount_estimate": 500_000,
                    "confidence": "rumored",
                    "flow_date": "2026-03-01",
                    "evidence": None,
                    "from_category": None,
                    "from_meta": None,
                    "to_category": None,
                    "to_meta": None,
                }
            ]),
            _make_mock_result([]),
        ]

        from api.routers.geo import get_geo_flows

        result = _resolve_endpoint_result(
            get_geo_flows(flow_type="capital", days=90, min_amount=0, engine=engine, _=None)
        )

        assert result["count"] == 0

    def test_flows_includes_dollar_flows(self):
        engine, conn = _make_mock_engine()

        conn.execute.side_effect = [
            _make_mock_result([]),  # wealth_flows empty
            _make_mock_result([
                {
                    "source_type": "institutional",
                    "actor_name": "Bank of Japan",
                    "ticker": "SPY",
                    "amount_usd": 500_000_000,
                    "direction": "outflow",
                    "confidence": "derived",
                    "flow_date": "2026-03-15",
                }
            ]),
        ]

        from api.routers.geo import get_geo_flows

        result = _resolve_endpoint_result(
            get_geo_flows(flow_type="capital", days=90, min_amount=0, engine=engine, _=None)
        )

        assert result["count"] == 1
        assert result["flows"][0]["from_name"] == "Bank of Japan"
        assert result["flows"][0]["to_name"] == "SPY"


class TestGeoActorsEndpoint:
    """Test /api/v1/geo/actors endpoint."""

    def test_actors_returns_structure(self):
        engine, conn = _make_mock_engine()

        # Percent branch: nothing; 0-1 branch: one row.
        conn.execute.side_effect = [
            _make_mock_result([]),
            _make_mock_result([
                {
                    "id": 1,
                    "name": "Federal Reserve",
                    "category": "sovereign",
                    "tier": 1,
                    "influence_score": 0.95,
                    "influence_01": 0.95,
                    "net_worth_estimate": None,
                    "metadata": json.dumps({"jurisdiction": "US"}),
                }
            ]),
        ]

        from api.routers.geo import get_geo_actors

        result = _resolve_endpoint_result(
            get_geo_actors(min_influence=0.5, category=None, limit=100, engine=engine, _=None)
        )

        assert "actors" in result
        assert "count" in result
        assert len(result["actors"]) == 1
        assert result["actors"][0]["name"] == "Federal Reserve"
        assert result["actors"][0]["lat"] == FINANCIAL_CENTERS["US"]["lat"]

    def test_actors_with_category_filter(self):
        engine, conn = _make_mock_engine()

        conn.execute.return_value = _make_mock_result([])

        from api.routers.geo import get_geo_actors

        result = _resolve_endpoint_result(
            get_geo_actors(min_influence=0, category="sovereign", limit=50, engine=engine, _=None)
        )

        assert result["count"] == 0
        assert conn.execute.called

    def test_actors_filters_no_geo(self):
        engine, conn = _make_mock_engine()

        conn.execute.return_value = _make_mock_result([
            {
                "id": 99,
                "name": "Mystery Corp",
                "category": None,
                "tier": None,
                "influence_score": 0.5,
                "influence_01": 0.5,
                "net_worth_estimate": None,
                "metadata": None,
            }
        ])

        from api.routers.geo import get_geo_actors

        result = _resolve_endpoint_result(
            get_geo_actors(min_influence=0, category=None, limit=100, engine=engine, _=None)
        )

        # No geo for "Mystery Corp" with no metadata -> filtered out
        assert result["count"] == 0


class TestGeoActorsPlaceableBinds:
    """The SQL placeable test is bound from the constants _extract_geo uses."""

    def test_binds_come_from_financial_centers_and_name_hints(self):
        from api.routers.geo import FINANCIAL_CENTERS, NAME_HINTS, _locatable_params

        params = _locatable_params()
        assert params["center_codes"] == list(FINANCIAL_CENTERS)
        fragments = [x for patterns, _ in NAME_HINTS for x in patterns]
        assert params["name_like"] == [f"%{x}%" for x in fragments]
        # A LIKE wildcard in a fragment would match more than _extract_geo's "in".
        assert not any(c in x for x in fragments for c in "%_\\")
        assert all(x == x.lower() for x in fragments)

    def test_name_hints_place_like_before(self):
        from api.routers.geo import FINANCIAL_CENTERS, _extract_geo

        for name, code in [
            ("Federal Reserve Board", "US"), ("Bank of England", "UK"),
            ("Bank of Japan", "JP"), ("PBOC", "CN"), ("ECB", "DE"),
        ]:
            fc = FINANCIAL_CENTERS[code]
            assert _extract_geo(None, name) == {"lat": fc["lat"], "lng": fc["lng"]}
        assert _extract_geo(None, "Nobody In Particular") is None


class TestGeoActorsInfluenceScale:
    """/api/v1/geo/actors reads influence_score on one 0-1 scale.

    These pin the queries' shape; tests/test_geo_actors_pg.py proves their
    behaviour on PostgreSQL (NULL, NaN, infinities, mixed scales, LIMIT).
    """

    def test_returns_the_selected_0_1_value(self):
        from decimal import Decimal

        engine, conn = _make_mock_engine()
        conn.execute.side_effect = [
            _make_mock_result([{
                "id": 7,
                "name": "Percent Actor",
                "category": "billionaire",
                "tier": "regional",
                "influence_score": Decimal("55"),
                "influence_01": Decimal("0.55"),
                "net_worth_estimate": None,
                "metadata": json.dumps({"jurisdiction": "US"}),
            }]),
            _make_mock_result([]),
        ]

        from api.routers.geo import get_geo_actors

        result = _resolve_endpoint_result(
            get_geo_actors(min_influence=0.3, category=None, limit=100, engine=engine, _=None)
        )

        assert result["actors"][0]["influence"] == 0.55
        assert isinstance(result["actors"][0]["influence"], float)

    def _calls(self, conn):
        return [
            (" ".join(str(c[0][0]).split()), c[0][0].compile().params)
            for c in conn.execute.call_args_list
        ]

    def test_two_index_ordered_branches_read_from_a_stream(self):
        from decimal import Decimal

        engine, conn = _make_mock_engine()
        conn.execute.return_value = _make_mock_result([])

        from api.routers.geo import _FETCH, _MAX_SCAN, get_geo_actors

        result = _resolve_endpoint_result(
            get_geo_actors(min_influence=0.3, category=None, limit=100, engine=engine, _=None)
        )
        assert result == {"actors": [], "count": 0, "truncated": False}

        (pct_sql, pct), (frac_sql, frac) = self._calls(conn)
        # Percent branch: finite scores above 1, scaled and capped at 1.
        assert "LEAST(influence_score / 100.0, 1) AS influence_01" in pct_sql
        assert "influence_score > 1 AND influence_score < 'Infinity'" in pct_sql
        assert "influence_score >= :min_pct" in pct_sql
        assert pct["min_pct"] == Decimal("30.0")
        # 0-1 branch, above the floor the percent rows set (none here).
        assert "influence_score <= 1 AND influence_score >= :min_inf" in frac_sql
        assert "influence_score > :above" in frac_sql
        assert frac["min_inf"] == Decimal("0.3")
        assert frac["above"] == Decimal(-1)
        for sql, params in ((pct_sql, pct), (frac_sql, frac)):
            # Each reads idx_actors_influence in order, bounded, from a stream.
            assert sql.endswith("ORDER BY influence_score DESC LIMIT :max_scan")
            assert params["max_scan"] == _MAX_SCAN
            assert "(:cat IS NULL OR category = :cat)" in sql
            assert params["cat"] is None
            # The prefilter tests each country key on its own.
            assert sql.count("= ANY(:center_codes)") == 3
            assert "lower(name) LIKE ANY(:name_like)" in sql
        for call in conn.execute.call_args_list:
            opts = call[0][0].get_execution_options()
            assert opts["stream_results"] is True
            assert opts["yield_per"] == _FETCH

    def test_unplaced_rows_never_take_a_slot_and_the_read_stops_when_settled(self):
        from decimal import Decimal

        from api.routers.geo import get_geo_actors

        def row(i, score, meta, pct=False):
            v = Decimal(score)
            return {
                "id": i, "name": f"a{i}", "category": None, "tier": None,
                "influence_score": v, "influence_01": min(v / 100, Decimal(1)) if pct else v,
                "net_worth_estimate": None, "metadata": meta,
            }

        bad = json.dumps({"lat": "bad", "lng": "12"})
        us = json.dumps({"jurisdiction": "US"})
        engine, conn = _make_mock_engine()
        frac_rows = [row(9, "0.99", bad), row(7, "0.90", us), row(6, "0.80", us), row(5, "0.70", us)]
        frac_result = _make_mock_result(frac_rows)
        frac_iter = iter(frac_rows)
        frac_result.mappings.return_value.__iter__.return_value = frac_iter
        conn.execute.side_effect = [
            _make_mock_result([row(20, "95", bad, pct=True), row(21, "85", us, pct=True)]),
            frac_result,
        ]

        result = _resolve_endpoint_result(
            get_geo_actors(min_influence=0.3, category=None, limit=3, engine=engine, _=None)
        )

        # 0.95 (bad) and 0.99 (bad) take no slot; 0.85 percent, then 0.90 and
        # 0.80 fill three, so the 0.70 row is never needed.
        assert [a["id"] for a in result["actors"]] == [7, 21, 6]
        assert result["truncated"] is False
        assert next(frac_iter)["id"] == 5  # left unread
        frac_result.close.assert_called_once()

    def test_category_filters_both_branches(self):
        engine, conn = _make_mock_engine()
        conn.execute.return_value = _make_mock_result([])

        from api.routers.geo import get_geo_actors

        _resolve_endpoint_result(
            get_geo_actors(min_influence=0, category="billionaire", limit=50, engine=engine, _=None)
        )

        calls = self._calls(conn)
        assert len(calls) == 2
        for sql, params in calls:
            assert "(:cat IS NULL OR category = :cat)" in sql
            assert params["cat"] == "billionaire"


class TestSignalDensityEndpoint:
    """Test /api/v1/geo/signals/density endpoint."""

    def test_density_returns_structure(self):
        engine, conn = _make_mock_engine()

        conn.execute.return_value = _make_mock_result([
            {
                "actor": "Federal Reserve",
                "signal_count": 42,
                "metadata": None,
                "category": "sovereign",
            }
        ])

        from api.routers.geo import get_signal_density

        result = _resolve_endpoint_result(
            get_signal_density(days=30, engine=engine, _=None)
        )

        assert "density" in result
        assert "count" in result
        assert len(result["density"]) == 1
        assert result["density"][0]["weight"] == 42
        assert result["density"][0]["actor"] == "Federal Reserve"

    def test_density_filters_no_geo(self):
        engine, conn = _make_mock_engine()

        conn.execute.return_value = _make_mock_result([
            {
                "actor": "Unknown Entity",
                "signal_count": 5,
                "metadata": None,
                "category": None,
            }
        ])

        from api.routers.geo import get_signal_density

        result = _resolve_endpoint_result(
            get_signal_density(days=30, engine=engine, _=None)
        )

        # No geo for "Unknown Entity", should be filtered out
        assert result["count"] == 0
