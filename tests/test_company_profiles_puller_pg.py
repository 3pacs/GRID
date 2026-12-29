"""The ``company_profiles`` upsert on PostgreSQL: what one pull does to a stored profile.

The merge happens in SQL (JSONB ``||``), so a mock engine cannot show it. These
run ``CompanyProfilesPuller.pull`` itself, with only the FMP answers replaced,
on the table ``intelligence.company_analyzer.ensure_table`` creates: that DDL is
the table's only definition (schema.sql and the migrations do not have it).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterator
from typing import Any
from unittest.mock import MagicMock

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

import ingestion.altdata.company_profiles_puller as cpp
from ingestion.altdata.small_cap_enrichment import merge_payload, shape_enrichment_row
from intelligence.company_analyzer import ensure_table

OLD = "2026-11-01T00:00:00+00:00"
BACKFILLED = ("market_cap_at", "cash_at", "cash_source", "quarterly_burn_at", "quarterly_burn_source")


@pytest.fixture
def ticker(pg_engine: Engine) -> Iterator[str]:
    ensure_table(pg_engine)
    tk = f"T{uuid.uuid4().hex[:8]}".upper()
    yield tk
    with pg_engine.begin() as conn:
        conn.execute(text("DELETE FROM company_profiles WHERE ticker = :t"), {"t": tk})


def _store(engine: Engine, ticker: str, profile: dict[str, Any]) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO company_profiles (ticker, name, sector, profile) VALUES (:t, 'Stored Bio', 'Healthcare', :p)"),
            {"t": ticker, "p": json.dumps(profile)},
        )


def _read(engine: Engine, ticker: str) -> dict[str, Any]:
    with engine.connect() as conn:
        return conn.execute(text("SELECT profile FROM company_profiles WHERE ticker = :t"), {"t": ticker}).scalar_one()


def _pull(engine: Engine, ticker: str, monkeypatch: pytest.MonkeyPatch, quote: dict[str, Any], profile: dict[str, Any]) -> dict[str, Any]:
    monkeypatch.setattr(cpp.time, "sleep", lambda s: None)
    fmp = MagicMock(api_key="k", **{"pull_quote.return_value": quote, "pull_profile.return_value": profile})
    monkeypatch.setattr(cpp, "FMPPuller", lambda engine, api_key: fmp)
    out = cpp.CompanyProfilesPuller(engine, api_key="k").pull([ticker])
    assert (out["rows_upserted"], out["errors"]) == (1, [])
    return _read(engine, ticker)


def test_a_new_cap_is_dated_now_and_older_figures_keep_their_own_date(
    pg_engine: Engine, ticker: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _store(pg_engine, ticker, {"market_cap": 4e8, "cash": 0, "quarterly_burn": 3e7, "narrative": "kept",
                               "enriched_at": OLD, "enrichment_source": "sec_xbrl"})
    got = _pull(pg_engine, ticker, monkeypatch, {"marketCap": 5e8}, {"companyName": "New Bio"})
    assert got["market_cap"] == 5e8 and got["market_cap_at"] == got["enriched_at"] > OLD
    assert (got["cash"], got["quarterly_burn"], got["narrative"]) == (0, 3e7, "kept")
    assert (got["cash_at"], got["quarterly_burn_at"]) == (OLD, OLD)
    assert (got["cash_source"], got["quarterly_burn_source"]) == ("sec_xbrl", "sec_xbrl")

    # The next pull moves ``enriched_at`` again; the dates it already has stay.
    again = _pull(pg_engine, ticker, monkeypatch, {"marketCap": 6e8}, {"companyName": "New Bio"})
    assert again["market_cap_at"] == again["enriched_at"] > got["enriched_at"]
    assert (again["cash_at"], again["quarterly_burn_at"]) == (OLD, OLD)


def test_a_pull_without_a_cap_keeps_the_stored_cap_and_its_date(
    pg_engine: Engine, ticker: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _store(pg_engine, ticker, {"market_cap": 4e8, "price": 8.0, "enriched_at": OLD})
    got = _pull(pg_engine, ticker, monkeypatch, {}, {"companyName": "New Bio"})
    assert (got["market_cap"], got["market_cap_at"], got["price"]) == (4e8, OLD, 8.0)
    assert got["enriched_at"] > OLD and got["name"] == "New Bio"


def test_the_backfill_writes_no_null_keys(pg_engine: Engine, ticker: str, monkeypatch: pytest.MonkeyPatch) -> None:
    # A row the company analyzer wrote: no ``enriched_at``, so there is no date to carry over.
    _store(pg_engine, ticker, {"narrative": "kept"})
    got = _pull(pg_engine, ticker, monkeypatch, {}, {"companyName": "New Bio"})
    assert not set(BACKFILLED) & set(got)
    assert got["narrative"] == "kept" and None not in got.values()


def test_a_first_insert_has_a_cap_date_only_with_a_cap(pg_engine: Engine, ticker: str, monkeypatch: pytest.MonkeyPatch) -> None:
    got = _pull(pg_engine, ticker, monkeypatch, {}, {"companyName": "New Bio"})
    assert "market_cap_at" not in got and None not in got.values()


def test_the_enrichment_upsert_replaces_the_runway_with_zero_or_with_unknown(pg_engine: Engine, ticker: str) -> None:
    """``small_cap_enrichment`` writes through the same SQL; its null runway is meant to replace a stored one."""
    def write(fields: dict[str, Any]) -> dict[str, Any]:
        row = shape_enrichment_row(ticker, {"enrichment_source": "sec_xbrl", **fields})
        assert row is not None
        with pg_engine.begin() as conn:
            conn.execute(text(cpp._UPSERT_SQL), {**row, "profile": json.dumps(merge_payload(row["profile"]))})
        return _read(pg_engine, ticker)

    _store(pg_engine, ticker, {"cash": 9e7, "quarterly_burn": 3e7, "cash_runway_months": 9.0, "enriched_at": OLD})
    got = write({"cash": 5e7})
    assert (got["cash"], got["quarterly_burn"], got["quarterly_burn_at"]) == (5e7, 3e7, OLD)
    assert "cash_runway_months" in got and got["cash_runway_months"] is None
    got = write({"cash": 0.0, "quarterly_burn": 3e7, "cash_runway_months": 0.0})
    assert (got["cash"], got["cash_runway_months"]) == (0.0, 0.0) and got["cash_at"] == got["enriched_at"]
