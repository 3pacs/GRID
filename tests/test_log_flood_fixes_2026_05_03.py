"""
Regression tests for the 2026-05-03 errors.jsonl triage pass.

Each test pins a single behaviour change so a future refactor doesn't
silently re-open one of the patched log floods. Every fix targets a
concrete pattern observed in `.server-logs/errors.jsonl` between
2026-04-29 and 2026-05-03 and survives the next incident triage.

Run:
    python -m pytest tests/test_log_flood_fixes_2026_05_03.py -v
"""

from __future__ import annotations

import json
import logging
from unittest.mock import patch

import pytest


# ---------------------------------------------------------------------------
# Fix #5 — ingestion.tiingo_pull: detect IndexCorrupted, trip a breaker
# ---------------------------------------------------------------------------


class TestTiingoIndexCorruptedBreaker:
    """When uq_raw_series_composite is corrupted, every ticker in the
    cycle fails with the same IndexCorrupted error. A single ERROR row
    plus a process-scoped breaker is enough — operators only need to
    see "REINDEX required" once, not 30+ times.
    """

    def test_breaker_module_export(self):
        # The breaker variable must exist at the module level so
        # pull_all() can short-circuit subsequent tickers.
        import importlib
        mod = importlib.import_module("ingestion.tiingo_pull")
        assert hasattr(mod, "_INDEX_CORRUPTED_BREAKER")
        assert mod._INDEX_CORRUPTED_BREAKER in (False, True)

    def test_reindex_runbook_exists(self):
        # The error message points operators at this script — it must
        # be present and self-contained so the runbook works.
        from pathlib import Path
        runbook = (
            Path(__file__).resolve().parent.parent
            / "scripts"
            / "migrations"
            / "reindex_raw_series.sql"
        )
        assert runbook.exists()
        body = runbook.read_text()
        assert "REINDEX INDEX CONCURRENTLY uq_raw_series_composite" in body


# ---------------------------------------------------------------------------
# Fix #6 — ingestion.edgar.pull_8k_counts: trip a breaker on 403
# ---------------------------------------------------------------------------


class TestEdgar8KBreaker:
    """SEC's full-index 403s when the current quarter's index isn't yet
    generated. Without a cooldown the puller hits it twice/day.
    """

    def test_breaker_attrs_exist(self):
        EDGARPuller = pytest.importorskip(
            "ingestion.edgar"
        ).EDGARPuller  # requires the optional `edgartools` package
        # The breaker is a class attribute so all instances share it
        # for the lifetime of the process.
        assert hasattr(EDGARPuller, "_PULL_8K_BREAKER")
        assert hasattr(EDGARPuller, "_PULL_8K_BREAKER_TS")
        assert hasattr(EDGARPuller, "_PULL_8K_BREAKER_TTL_S")
        assert EDGARPuller._PULL_8K_BREAKER_TTL_S >= 3600  # at least 1h


# ---------------------------------------------------------------------------
# Fix #7 — ingestion.international.mas: cycle-scoped cooldown
# ---------------------------------------------------------------------------


class TestMASCooldown:
    """The legacy MAS datastore API (whose sickness the old 6h cooldown
    absorbed) is retired; MAS must not call it at all any more, and the
    series with no keyless source are reported once per process.
    """

    def test_legacy_datastore_api_not_used(self):
        import inspect

        from ingestion.international import mas

        assert "api/action/datastore" not in inspect.getsource(mas.MASPuller)
        assert set(mas.MAS_UNAVAILABLE_SERIES) >= {"singapore_sora", "singapore_sibor_3m"}


# ---------------------------------------------------------------------------
# Fix #3 — supply_chain.Freightos: parse JSON outside RequestException
# ---------------------------------------------------------------------------


class TestFreightosJSONParse:
    """Parsing was inside the RequestException handler, so JSONDecodeError
    (subclass of RequestException in modern requests) re-raised and burned
    3 retries before logging an ERROR.
    """

    def test_json_decode_returns_empty_not_raises(self):
        # Verify the decode path returns [] rather than raising — without
        # importing the full grid dependency stack we exercise the local
        # method via a mocked instance.
        from unittest.mock import MagicMock
        from ingestion.altdata.supply_chain import SupplyChainPuller

        instance = SupplyChainPuller.__new__(SupplyChainPuller)
        # Patch requests.get to return a non-JSON body.
        non_json_resp = MagicMock()
        non_json_resp.status_code = 200
        non_json_resp.raise_for_status = MagicMock()
        non_json_resp.json.side_effect = json.JSONDecodeError("Expecting value", "<html>", 0)

        with patch("ingestion.altdata.supply_chain.requests.get", return_value=non_json_resp):
            out = SupplyChainPuller._fetch_freightos_current.__wrapped__(instance)

        assert out == []


def test_retired_freightos_is_not_called_and_does_not_mark_the_run_partial():
    """2026-11-07: both Freightos URLs 301 to a sales page and never wrote a
    row; the supply-chain pull must not call them or report them."""
    from unittest.mock import MagicMock, patch

    from ingestion.altdata import supply_chain as sc

    assert sc._FREIGHTOS_RETIRED is True
    with patch.object(sc.SupplyChainPuller, "_resolve_source_id", return_value=1):
        puller = sc.SupplyChainPuller(MagicMock(), api_key="k")
    assert puller.fred_api_key == "k"
    with patch.object(puller, "_pull_freightos") as fbx, \
         patch.object(puller, "_pull_drewry", return_value={"source": "drewry", "status": "SUCCESS", "rows_inserted": 0}), \
         patch.object(puller, "_pull_ism_fred", return_value={"source": "fred_ism", "status": "SUCCESS", "rows_inserted": 0}):
        results = puller.pull_all("2026-10-17")
    fbx.assert_not_called()
    assert [r["source"] for r in results] == ["drewry", "fred_ism"]
