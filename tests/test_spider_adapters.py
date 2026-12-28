"""Tests for spider source adapters."""

from __future__ import annotations

from unittest.mock import MagicMock, patch


from intelligence.spider.models import DiscoveredConnection


# ── SEC EDGAR ──

class TestSecCrossRefAdapter:
    def _make(self):
        from intelligence.spider.sources.sec_crossref import SecCrossRefAdapter
        return SecCrossRefAdapter()

    @patch("intelligence.spider.sources.sec_crossref.requests.get")
    def test_discover_returns_connections(self, mock_get):
        mock_get.return_value = MagicMock(
            status_code=200,
            json=lambda: {
                "hits": {"hits": [{
                    "_source": {
                        "form_type": "4",
                        "entity_name": "ACME Corp",
                        "display_names": ["John Smith", "Jane Doe"],
                        "file_date": "2025-01-15",
                    }
                }]}
            },
        )
        results = self._make().discover("John Smith", {})
        assert len(results) >= 1
        assert all(isinstance(r, DiscoveredConnection) for r in results)
        assert results[0].confidence_tier == 1
        assert results[0].strength == 0.85

    @patch("intelligence.spider.sources.sec_crossref.requests.get")
    def test_discover_handles_http_error(self, mock_get):
        mock_get.return_value = MagicMock(status_code=500)
        assert self._make().discover("Test Actor", {}) == []

    @patch("intelligence.spider.sources.sec_crossref.requests.get")
    def test_discover_handles_timeout(self, mock_get):
        mock_get.side_effect = Exception("Timeout")
        assert self._make().discover("Test Actor", {}) == []

    @patch("intelligence.spider.sources.sec_crossref.requests.get")
    def test_discover_empty_results(self, mock_get):
        mock_get.return_value = MagicMock(
            status_code=200, json=lambda: {"hits": {"hits": []}}
        )
        assert self._make().discover("Nobody", {}) == []

    @patch("intelligence.spider.sources.sec_crossref.requests.get")
    def test_target_hint_carries_the_identity_parsed_from_the_display_name(self, mock_get):
        mock_get.return_value = MagicMock(
            status_code=200,
            json=lambda: {
                "hits": {"hits": [{
                    "_source": {
                        "form_type": "SC 13G",
                        "entity_name": "iSHARES TRUST  (CIK 0001100663)",
                        "display_names": [
                            "CENOVUS ENERGY INC.  (CVE, CVE-PB)  (CIK 0001071297)",
                            "SMITH JOHN A  (CIK 0000999999)",
                            "Some Random Fund",
                        ],
                        "file_date": "2026-01-15",
                    }
                }]}
            },
        )
        results = self._make().discover("Test Actor", {})
        filing = {"form_type": "SC 13G", "filing_date": "2026-01-15"}
        # The raw string stays the target name: the spider folds on it.
        assert {r.target_name: r.target_hint for r in results} == {
            "CENOVUS ENERGY INC.  (CVE, CVE-PB)  (CIK 0001071297)": {
                **filing, "base_name": "CENOVUS ENERGY INC.", "is_person": False,
                "cik": "0001071297", "tickers": ["CVE", "CVE-PB"],
            },
            "SMITH JOHN A  (CIK 0000999999)": {
                **filing, "base_name": "SMITH JOHN A", "is_person": True, "cik": "0000999999",
            },
            "Some Random Fund": {
                **filing, "base_name": "Some Random Fund", "is_person": False,
            },
            "iSHARES TRUST  (CIK 0001100663)": {
                "form_type": "SC 13G", "base_name": "iSHARES TRUST", "is_person": False,
                "cik": "0001100663",
            },
        }


# ── ICIJ Offshore ──

class TestIcijOffshoreAdapter:
    def _make(self):
        from intelligence.spider.sources.icij_offshore import IcijOffshoreAdapter
        return IcijOffshoreAdapter()

    @patch("intelligence.spider.sources.icij_offshore.requests.get")
    @patch("intelligence.spider.sources.icij_offshore._ICIJ_DATA_DIR")
    def test_discover_api_fallback(self, mock_dir, mock_get):
        mock_dir.exists.return_value = False
        mock_get.return_value = MagicMock(
            status_code=200,
            json=lambda: [{"name": "Shell Corp Ltd", "country": "Panama", "type": "Entity"}],
        )
        results = self._make().discover("Test Person", {})
        assert all(isinstance(r, DiscoveredConnection) for r in results)
        if results:
            assert results[0].confidence_tier == 2

    @patch("intelligence.spider.sources.icij_offshore.requests.get")
    @patch("intelligence.spider.sources.icij_offshore._ICIJ_DATA_DIR")
    def test_discover_handles_api_error(self, mock_dir, mock_get):
        mock_dir.exists.return_value = False
        mock_get.side_effect = Exception("Connection refused")
        assert self._make().discover("Test", {}) == []


# ── OpenCorporates ──

class TestOpenCorporatesAdapter:
    def _make(self):
        from intelligence.spider.sources.opencorporates import OpenCorporatesAdapter
        return OpenCorporatesAdapter()

    @patch("intelligence.spider.sources.opencorporates.requests.get")
    def test_discover_returns_connections(self, mock_get):
        mock_get.return_value = MagicMock(
            status_code=200,
            json=lambda: {
                "results": {
                    "companies": [{
                        "company": {
                            "name": "ACME Holdings",
                            "jurisdiction_code": "us_de",
                            "opencorporates_url": "https://opencorporates.com/companies/us_de/12345",
                            "officers": [{"officer": {"name": "Bob CEO", "position": "Director"}}],
                        }
                    }]
                }
            },
        )
        results = self._make().discover("ACME", {})
        assert all(isinstance(r, DiscoveredConnection) for r in results)
        if results:
            assert results[0].confidence_tier == 2

    @patch("intelligence.spider.sources.opencorporates.requests.get")
    def test_discover_handles_error(self, mock_get):
        mock_get.side_effect = Exception("Rate limited")
        assert self._make().discover("Test", {}) == []


# ── News Co-occurrence ──

class TestNewsCooccurrenceAdapter:
    def _make(self):
        from intelligence.spider.sources.news_cooccurrence import NewsCooccurrenceAdapter
        return NewsCooccurrenceAdapter()

    @patch("intelligence.spider.sources.news_cooccurrence.requests.get")
    def test_discover_extracts_entities(self, mock_get):
        mock_get.return_value = MagicMock(
            status_code=200,
            json=lambda: {
                "articles": [{
                    "title": "Elon Musk and Tim Cook discuss AI partnership at Apple",
                    "url": "https://example.com/article1",
                }]
            },
        )
        results = self._make().discover("Elon Musk", {})
        assert all(isinstance(r, DiscoveredConnection) for r in results)
        if results:
            assert results[0].confidence_tier == 3
            assert results[0].strength == 0.4

    @patch("intelligence.spider.sources.news_cooccurrence.requests.get")
    def test_discover_handles_error(self, mock_get):
        mock_get.side_effect = Exception("API down")
        assert self._make().discover("Test", {}) == []

    @patch("intelligence.spider.sources.news_cooccurrence.requests.get")
    def test_discover_empty_articles(self, mock_get):
        mock_get.return_value = MagicMock(
            status_code=200, json=lambda: {"articles": []}
        )
        assert self._make().discover("Nobody", {}) == []


# ── Google Knowledge Graph ──

class TestGoogleKgAdapter:
    def _make(self):
        from intelligence.spider.sources.google_kg import GoogleKgAdapter
        return GoogleKgAdapter()

    @patch.dict("os.environ", {"GOOGLE_KG_API_KEY": "test-key"})
    @patch("intelligence.spider.sources.google_kg.requests.get")
    def test_discover_returns_connections(self, mock_get):
        mock_get.return_value = MagicMock(
            status_code=200,
            json=lambda: {
                "itemListElement": [{
                    "result": {
                        "name": "Tim Cook",
                        "@type": ["Person"],
                        "description": "CEO of Apple Inc.",
                        "detailedDescription": {
                            "articleBody": "Timothy Donald Cook is CEO of Apple Inc.",
                            "url": "https://en.wikipedia.org/wiki/Tim_Cook",
                        },
                    },
                    "resultScore": 100,
                }]
            },
        )
        results = self._make().discover("Tim Cook", {})
        assert all(isinstance(r, DiscoveredConnection) for r in results)

    @patch.dict("os.environ", {}, clear=True)
    def test_discover_skips_without_api_key(self):
        # Should not crash, just return empty
        import os
        os.environ.pop("GOOGLE_KG_API_KEY", None)
        results = self._make().discover("Test", {})
        assert results == []


# ── Operator Input ──

class TestOperatorInputAdapter:
    def _make(self):
        from intelligence.spider.sources.operator_input import OperatorInputAdapter
        return OperatorInputAdapter()

    @patch("intelligence.spider.sources.operator_input.sys")
    def test_discover_handles_no_db(self, mock_sys):
        """Gracefully handles DB connection failure."""
        # The adapter imports db module dynamically; if it fails, should return []
        results = self._make().discover("Test Actor", {})
        # Either returns empty (no DB) or doesn't crash
        assert isinstance(results, list)


# ── Wikidata (existing) ──

class TestWikidataAdapter:
    def _make(self):
        from intelligence.spider.sources.wikidata import WikidataAdapter
        return WikidataAdapter()

    @patch("intelligence.spider.sources.wikidata.requests.get")
    def test_discover_returns_connections(self, mock_get):
        mock_get.return_value = MagicMock(
            status_code=200,
            json=lambda: {
                "results": {"bindings": [{
                    "relatedLabel": {"value": "Apple Inc."},
                    "propLabel": {"value": "employer"},
                    "relatedDescription": {"value": "Technology company"},
                }]}
            },
        )
        results = self._make().discover("Tim Cook", {})
        assert len(results) == 1
        assert results[0].target_name == "Apple Inc."
        assert results[0].relationship == "employer"
        assert results[0].confidence_tier == 2

    @patch("intelligence.spider.sources.wikidata.requests.get")
    def test_discover_handles_error(self, mock_get):
        mock_get.side_effect = Exception("Network error")
        assert self._make().discover("Test", {}) == []

    # ── SPARQL query rendering (regression: double-brace 500s) ──

    def test_build_query_has_no_literal_double_braces(self):
        from intelligence.spider.sources.wikidata import build_query

        query = build_query("Jerome Powell")
        # The classic bug: f-string/.format escaping leaves literal {{ / }}
        # in the wire query, which WDQS rejects with HTTP 500.
        assert "{{" not in query
        assert "}}" not in query

    def test_build_query_is_well_formed_sparql(self):
        from intelligence.spider.sources.wikidata import build_query

        query = build_query("Christine Lagarde")
        # Balanced single braces and the required SPARQL skeleton.
        assert query.count("{") == query.count("}")
        assert query.count("{") >= 1
        assert query.startswith("SELECT ")
        assert "WHERE {" in query
        assert "LIMIT 50" in query
        # Predicate variable must use the direct-claim prefix (wdt:), not the
        # bare entity prefix (wd:) which is invalid in predicate position.
        assert "wdt:P108" in query
        assert "VALUES ?prop {" in query

    def test_build_query_escapes_quotes_in_actor_name(self):
        from intelligence.spider.sources.wikidata import build_query

        # A name with a double-quote must not break out of the SPARQL literal.
        query = build_query('Robert "Bob" Smith')
        assert "{{" not in query and "}}" not in query
        assert query.count("{") == query.count("}")
        assert '\\"Bob\\"' in query

    def test_discover_renders_query_to_request(self):
        from intelligence.spider.sources import wikidata as wd

        captured = {}

        def fake_get(url, params=None, headers=None, timeout=None):
            captured["query"] = params["query"]
            return MagicMock(
                status_code=200,
                json=lambda: {"results": {"bindings": []}},
            )

        with patch.object(wd.requests, "get", side_effect=fake_get):
            wd.WikidataAdapter().discover("Tim Cook", {})

        assert "{{" not in captured["query"]
        assert "}}" not in captured["query"]
        assert captured["query"].count("{") == captured["query"].count("}")
