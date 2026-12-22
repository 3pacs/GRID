"""Regression tests for ingestion error-log hygiene.

Each test pins the rule from CLAUDE.md (`log.error` is reserved for
unhandled application bugs — transient HTTP / network / parsing
failures must use `log.warning`) for the pullers most likely to drift:

* ``ingestion/altdata/defi_llama_puller.py``
* ``ingestion/altdata/uspto_puller.py``
* ``ingestion/altdata/earnings_puller.py``

Each was previously logging upstream 404/503/JSON-decode failures at
ERROR, contributing dozens of rows to ``.server-logs/errors.jsonl``
per week. We now route through ``ingestion.base.log_pull_failure``
which classifies by exception type. These tests fail if anyone
re-introduces a coarse ``log.error`` around upstream calls.
"""

from __future__ import annotations

import importlib
from unittest.mock import MagicMock, patch

import pytest
import requests

from loguru import logger


def _capture_levels(fn) -> list[tuple[str, str]]:
    """Run *fn* with a loguru sink installed; return [(level, message), ...]."""
    records: list[tuple[str, str]] = []
    sink_id = logger.add(
        lambda msg: records.append(
            (msg.record["level"].name, msg.record["message"])
        ),
        level="WARNING",
    )
    try:
        fn()
    finally:
        logger.remove(sink_id)
    return records


def _http_error(status: int) -> requests.HTTPError:
    """Build a requests.HTTPError whose .response has a real status_code."""
    resp = requests.Response()
    resp.status_code = status
    err = requests.HTTPError(f"{status} simulated", response=resp)
    return err


def _mock_engine_with_source(source_id: int = 1):
    engine = MagicMock()
    conn = MagicMock()
    engine.connect.return_value.__enter__ = MagicMock(return_value=conn)
    engine.connect.return_value.__exit__ = MagicMock(return_value=False)
    engine.begin.return_value.__enter__ = MagicMock(return_value=conn)
    engine.begin.return_value.__exit__ = MagicMock(return_value=False)
    conn.execute.return_value.fetchone.return_value = (source_id,)
    conn.execute.return_value.fetchall.return_value = []
    return engine


# ---------------------------------------------------------------------------
# DeFi Llama puller — 404s on /stablecoins and /bridges must not be ERROR
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestDefiLlamaErrorDemotion:
    def _build(self):
        from ingestion.altdata.defi_llama_puller import DefiLlamaPuller

        return DefiLlamaPuller(db_engine=_mock_engine_with_source())

    @pytest.mark.parametrize("method_name", ["pull_protocols", "pull_stablecoins", "pull_bridges"])
    def test_upstream_404_logs_warning_not_error(self, method_name):
        puller = self._build()
        with patch.object(puller, "_fetch_json", side_effect=_http_error(404)):
            records = _capture_levels(getattr(puller, method_name))

        assert records, f"{method_name} must log when upstream fails"
        levels = {lvl for lvl, _ in records}
        assert "ERROR" not in levels, (
            f"DeFi Llama {method_name} upstream 404 is transient; logging it "
            f"at ERROR re-introduces the errors.jsonl flood. Use "
            f"log_pull_failure (severity-aware) instead. Got: {records}"
        )
        assert "WARNING" in levels


# ---------------------------------------------------------------------------
# USPTO puller — 503 is upstream maintenance, must be WARNING
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestUSPTOErrorDemotion:
    def test_upstream_503_logs_warning_not_error(self):
        from ingestion.altdata.uspto_puller import USPTOPuller

        puller = USPTOPuller(db_engine=_mock_engine_with_source())

        with patch.object(puller, "_row_exists", return_value=False), \
             patch.object(puller, "_search", side_effect=_http_error(503)), \
             patch("ingestion.altdata.uspto_puller.time.sleep", return_value=None):
            records = _capture_levels(puller.pull)

        levels = {lvl for lvl, _ in records}
        assert "ERROR" not in levels, (
            "USPTO 503s are upstream-maintenance noise; logging them at "
            f"ERROR was the original bug (≈30 rows/wk). Got: {records}"
        )
        # At least one keyword failure should still log at WARNING.
        assert "WARNING" in levels


# ---------------------------------------------------------------------------
# Earnings puller — yfinance noise must not log ERROR; one bad row must not
# poison subsequent short transactions
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestEarningsErrorDemotion:
    def test_upstream_yfinance_failure_logs_warning_not_error(self):
        from ingestion.altdata.earnings_puller import EarningsPuller

        puller = EarningsPuller(db_engine=_mock_engine_with_source())

        # yfinance throws plain RuntimeError on rate-limit; we want WARNING.
        with patch.object(
            puller, "_fetch_ticker_data",
            side_effect=RuntimeError("yfinance rate limit"),
        ):
            records = _capture_levels(lambda: puller.pull_ticker("AAPL"))

        levels = {lvl for lvl, _ in records}
        assert "ERROR" not in levels, (
            f"yfinance transient failures are upstream noise. Got: {records}"
        )
        assert "WARNING" in levels

    def test_bad_row_retry_logs_warning_without_savepoints(self):
        from ingestion.altdata.earnings_puller import EarningsPuller

        engine = _mock_engine_with_source()
        conn = engine.connect.return_value
        conn.begin_nested.side_effect = AssertionError("earnings must not use savepoints")
        puller = EarningsPuller(db_engine=engine)
        puller._get_existing_dates = MagicMock(return_value=set())
        points = []
        puller._collect_series_point(points, "AAPL", "eps_actual",
                                     __import__("datetime").date(2026, 5, 1), 1.23)
        outcomes = []
        with patch.object(puller, "_insert_raw", side_effect=ValueError("bad row")):
            records = _capture_levels(lambda: outcomes.append(
                puller._store_batch("AAPL", points, {"connection_failures": 0})
            ))
        assert outcomes[0][0:2] == (0, 1)
        assert "WARNING" in {level for level, _ in records}
        assert "ERROR" not in {level for level, _ in records}
        assert conn.begin.call_count == 2  # rolled-back batch, isolated row retry
        assert conn.begin.return_value.rollback.call_count == 2
        conn.begin.return_value.commit.assert_not_called()
        assert conn.close.call_count == 2
        engine.begin.assert_not_called()
        conn.begin_nested.assert_not_called()


@pytest.mark.unit
class TestInstitutionalFlowsLogHygiene:
    def test_yfinance_internal_logger_is_suppressed(self):
        import inspect
        from ingestion.altdata import institutional_flows

        source = inspect.getsource(institutional_flows)

        assert 'logging.getLogger("yfinance").setLevel(logging.CRITICAL)' in source


@pytest.mark.unit
class TestWorldBankErrorDemotion:
    def test_upstream_400_logs_warning_not_error(self):
        from ingestion.international.world_bank_puller import WorldBankPuller

        puller = WorldBankPuller(db_engine=_mock_engine_with_source())

        with patch.object(puller, "_fetch_indicator", side_effect=_http_error(400)), \
             patch.object(puller, "_record_failure") as mock_record_failure, \
             patch("ingestion.international.world_bank_puller.time.sleep", return_value=None):
            records = _capture_levels(
                lambda: puller.pull_indicator("PH", "FI.RES.TOTL.CD")
            )

        levels = {lvl for lvl, _ in records}
        assert "ERROR" not in levels, (
            "World Bank 400s can be upstream/no-data noise; logging them at "
            f"ERROR re-introduces Sentry/errors.jsonl noise. Got: {records}"
        )
        assert "WARNING" in levels
        mock_record_failure.assert_called_once()


# ---------------------------------------------------------------------------
# FRED-backed altdata pullers — a retired series id answers 400, which is a
# configuration problem (the id map is stale), never an application bug.
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestFredDeadSeriesDemotion:
    """A FRED 400 must warn, name the id, and say how to fix it."""

    def test_buyback_execution_400_logs_warning_naming_the_id(self):
        from ingestion.altdata.buyback_execution import BuybackExecutionPuller

        puller = BuybackExecutionPuller(
            api_key="fake-key", db_engine=_mock_engine_with_source()
        )

        with patch.object(
            puller, "_fetch_fred_series", side_effect=_http_error(400)
        ), patch(
            "ingestion.altdata.buyback_execution.time.sleep", return_value=None
        ):
            records = _capture_levels(puller.pull)

        levels = {lvl for lvl, _ in records}
        assert "ERROR" not in levels, (
            "A FRED 400 means the series id is retired — configuration, not a "
            f"bug. Logging it at ERROR floods errors.jsonl. Got: {records}"
        )
        assert "WARNING" in levels
        messages = " ".join(msg for _, msg in records)
        assert "NCBCEBQ027S" in messages, (
            f"the warning must name the failing id; got: {records}"
        )
        assert "update the id map" in messages

    def test_credit_index_proxies_400_logs_warning_naming_the_id(self):
        from ingestion.altdata.credit_index_proxies import (
            CreditIndexProxiesPuller,
        )

        puller = CreditIndexProxiesPuller(
            api_key="fake-key", db_engine=_mock_engine_with_source()
        )

        with patch.object(
            puller, "_fetch_fred_series", side_effect=_http_error(400)
        ):
            records = _capture_levels(puller.pull)

        levels = {lvl for lvl, _ in records}
        assert "ERROR" not in levels, (
            "A FRED 400 means the series id is retired — configuration, not a "
            f"bug. Logging it at ERROR floods errors.jsonl. Got: {records}"
        )
        assert "WARNING" in levels
        messages = " ".join(msg for _, msg in records)
        assert "BAMLEMHBHYCRPIOAS" in messages
        assert "update the id map" in messages

    def test_non_http_bug_still_logs_error(self):
        """A real code bug (KeyError) must keep its ERROR severity."""
        from ingestion.altdata.credit_index_proxies import (
            CreditIndexProxiesPuller,
        )

        puller = CreditIndexProxiesPuller(
            api_key="fake-key", db_engine=_mock_engine_with_source()
        )

        with patch.object(
            puller, "_fetch_fred_series", side_effect=KeyError("boom")
        ):
            records = _capture_levels(puller.pull)

        levels = {lvl for lvl, _ in records}
        assert "ERROR" in levels, (
            f"KeyError is a code bug and must stay at ERROR. Got: {records}"
        )

    @pytest.mark.parametrize("module,cls,method,fred_id", [
        ("credit_card_spending", "CreditCardSpendingPuller", "pull", "CCLACBW027SBOG"),
        ("ecb_tltro", "ECBTltroPuller", "pull", "ECBASSETSW"),
        ("semi_book_to_bill", "SemiBookToBillPuller", "pull", "SEMIBBILL"),
        ("taiwan_exports", "TaiwanExportsPuller", "pull", "TWNEXPORTS"),
        ("freight_cass_ata", "FreightPuller", "_fetch_series", "DEADID"),
        ("h8_bank_balance", "H8BankBalancePuller", "_fetch_series", "DEADID"),
        ("mmf_composition", "MMFCompositionPuller", "_fetch_series", "DEADID"),
        ("refinery_cracks", "RefineryCracksPuller", "_fetch_series", "DEADID"),
        ("wage_tracker", "WageTrackerPuller", "_fetch_series", "DEADID"),
    ])
    @pytest.mark.parametrize("status", [400, 503])
    def test_rest_pullers_warn_name_the_id_and_hide_the_key(
        self, monkeypatch, module, cls, method, fred_id, status
    ):
        """The other nine FRED REST pullers follow the same rule.

        requests puts the full URL, api_key included, in its error text.
        """
        mod = importlib.import_module(f"ingestion.altdata.{module}")
        puller_cls = getattr(mod, cls)
        puller = puller_cls.__new__(puller_cls)
        for attr in ("api_key", "_api_key", "fred_api_key", "_fred_api_key"):
            setattr(puller, attr, "FAKEKEY12345")
        puller._last_source = "none"

        def _get(url, params=None, **_kwargs):
            resp = requests.Response()
            resp.status_code = status
            resp.reason = "simulated"
            resp.url = requests.Request("GET", url, params=params).prepare().url
            return resp

        monkeypatch.setattr(mod.requests, "get", _get)
        monkeypatch.setattr("time.sleep", lambda _seconds: None)
        args = (fred_id,) if method == "_fetch_series" else ()

        records = _capture_levels(lambda: getattr(puller, method)(*args))

        assert records and {lvl for lvl, _ in records} == {"WARNING"}, records
        messages = " ".join(msg for _, msg in records)
        assert fred_id in messages
        assert ("update the id map" in messages) is (status == 400)
        assert "FAKEKEY12345" not in messages
