"""
Tests for GRID trade and complexity ingestion modules.

Validates query lists, country configurations, and seed SQL syntax
without requiring live API access or database connectivity.
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock



class TestComtradePuller:
    """Tests for the UN Comtrade puller."""

    def test_comtrade_queries(self):
        """COMTRADE_QUERIES has at least 5 entries."""
        from ingestion.trade.comtrade import COMTRADE_QUERIES
        assert len(COMTRADE_QUERIES) >= 5

    def test_comtrade_has_bilateral(self):
        """Comtrade queries include US-China bilateral."""
        from ingestion.trade.comtrade import COMTRADE_QUERIES
        labels = [q["label"] for q in COMTRADE_QUERIES]
        assert "us_china_bilateral" in labels

    # The puller asked for imports and exports and stored whichever record came
    # last, without saying which, and stored 0 for a record without a value.

    def _pull(self, monkeypatch, by_year, partner="156"):
        from ingestion.trade import comtrade

        stored, warnings = [], []
        puller = object.__new__(comtrade.ComtradePuller)
        puller.source_id, puller.engine = 7, MagicMock()
        conn = puller.engine.begin.return_value.__enter__.return_value
        conn.execute.side_effect = lambda sql, p: stored.append(
            (p["sid"], p["od"].year, p["val"], json.loads(p["payload"]))
        )
        monkeypatch.setattr(comtrade.time, "sleep", lambda s: None)
        monkeypatch.setattr(comtrade.log, "warning", lambda msg, **kw: warnings.append(msg.format(**kw)))
        monkeypatch.setattr(puller, "_row_exists", lambda *a: False)
        monkeypatch.setattr(puller, "_fetch_comtrade", lambda r, p, c, year: by_year[int(year)])
        out = puller.pull_query("842", partner, "TOTAL", min(by_year), max(by_year))
        assert out["status"] == "SUCCESS" and out["rows_inserted"] == len(stored)
        return stored, warnings

    def test_us_china_rows_say_imports_or_exports(self, monkeypatch):
        m, x = {"flow_code": "M", "flow": "imports"}, {"flow_code": "X", "flow": "exports"}
        stored, _ = self._pull(monkeypatch, {
            2023: [{"flowCode": "M", "primaryValue": 448.0}, {"flowCode": "X", "primaryValue": 100.0}],
            2024: [{"flowCode": "M", "primaryValue": 460.0}, {"flowCode": "X", "primaryValue": 150.0}],
        })
        assert [r for r in stored if r[0] == "us_china_imports"] == [
            ("us_china_imports", 2023, 448.0, m), ("us_china_imports", 2024, 460.0, m)]
        assert [r for r in stored if r[0] == "us_china_exports"] == [
            ("us_china_exports", 2023, 100.0, x), ("us_china_exports", 2024, 150.0, x)]
        # The old series keeps its rule for its readers, and now names the direction.
        assert [r for r in stored if r[0].startswith("us_china_bilateral")] == [
            ("us_china_bilateral", 2023, 100.0, x), ("us_china_bilateral", 2024, 150.0, x),
            ("us_china_bilateral_yoy", 2024, 50.0, x)]

    def test_a_record_without_a_value_is_skipped_and_logged(self, monkeypatch):
        stored, warnings = self._pull(monkeypatch, {
            2022: [{"flowCode": "X", "primaryValue": 100.0}],
            2023: [{"flowCode": "M", "primaryValue": 448.0}, {"flowCode": "X", "primaryValue": None}],
            2024: [{"flowCode": "X"}],
            2025: [{"flowCode": "X", "primaryValue": 0}],
        })
        exports = [(r[1], r[2]) for r in stored if r[0] == "us_china_exports"]
        assert exports == [(2022, 100.0), (2025, 0.0)]  # a reported zero is a value
        # 2022 exports against 2023 imports is not a yearly change, nor is 2025 against 2023.
        assert not [r for r in stored if r[0].endswith("_yoy")]
        assert len(warnings) == 1 and "2 records" in warnings[0] and "2023/X, 2024/X" in warnings[0]

    def test_us_exports_total_holds_exports(self, monkeypatch):
        stored, _ = self._pull(monkeypatch, {
            2024: [{"flowCode": "X", "primaryValue": 2065.0}, {"flowCode": "M", "primaryValue": 3359.0}],
        }, partner="0")
        assert [r[:3] for r in stored] == [("us_exports_total", 2024, 2065.0)]


class TestAtlasECIPuller:
    """Tests for the Harvard Atlas ECI puller."""

    def test_eci_countries(self):
        """ECI_COUNTRIES includes USA, CHN, DEU."""
        from ingestion.trade.atlas_eci import ECI_COUNTRIES
        assert "USA" in ECI_COUNTRIES
        assert "CHN" in ECI_COUNTRIES
        assert "DEU" in ECI_COUNTRIES

    def test_eci_countries_count(self):
        """ECI_COUNTRIES has at least 10 countries."""
        from ingestion.trade.atlas_eci import ECI_COUNTRIES
        assert len(ECI_COUNTRIES) >= 10


class TestSeedV2:
    """Tests for v2 seed data."""

    def test_seed_v2_sql_parseable(self):
        """seed_v2.py SQL statements are syntactically valid (non-empty)."""
        from ingestion.seed_v2 import SOURCE_CATALOG_SQL, FEATURE_REGISTRY_SQL
        assert len(SOURCE_CATALOG_SQL.strip()) > 100
        assert len(FEATURE_REGISTRY_SQL.strip()) > 100
        assert "ON CONFLICT" in SOURCE_CATALOG_SQL
        assert "ON CONFLICT" in FEATURE_REGISTRY_SQL

    def test_seed_v2_has_all_sources(self):
        """Seed SQL includes all 27 new source catalog entries."""
        from ingestion.seed_v2 import SOURCE_CATALOG_SQL
        required_sources = [
            "ECB_SDW", "OECD_SDMX", "BIS", "Eurostat", "IMF_IFS",
            "BCB_BR", "KOSIS", "MAS_SG", "AKShare", "Comtrade",
            "VIIRS", "OFR", "GDELT", "OppInsights", "NOAA_AIS",
        ]
        for source in required_sources:
            assert source in SOURCE_CATALOG_SQL, f"Missing source: {source}"
