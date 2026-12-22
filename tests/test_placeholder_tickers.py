"""Placeholder tickers ("NONE", "N/A", "NAN") never become signal_sources rows.

Unlisted issuers file Form 4s with the symbol "NONE", and the insider puller
stored them: 21 CLUSTER_BUY rows on "NONE" from 2026-03-25 to 2026-11-05
pooled unrelated private-fund filers (Blackstone, Qatar Investment
Authority, Neuberger Berman ...) into one fake cluster. QuiverQuant wrote
"N/A" (insider funds) and "NAN" (64 off-exchange rows). The writers now skip
them and Sleuth ignores the historical rows.

No DB, no network: fixture XML, a fake upsert engine and a stub connection.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from unittest.mock import MagicMock

import pytest

from ingestion.altdata import insider_filings
from ingestion.altdata import quiverquant as qq
from intelligence import sleuth_intersections as si

FORM4 = """<?xml version="1.0"?>
<ownershipDocument>
  <documentType>4</documentType>
  <issuer><issuerTradingSymbol>{symbol}</issuerTradingSymbol></issuer>
  <reportingOwner>
    <reportingOwnerId><rptOwnerName>Loeb Daniel S</rptOwnerName></reportingOwnerId>
    <reportingOwnerRelationship><isTenPercentOwner>1</isTenPercentOwner></reportingOwnerRelationship>
  </reportingOwner>
  <nonDerivativeTable>
    <nonDerivativeTransaction>
      <transactionDate><value>2026-11-03</value></transactionDate>
      <transactionCoding><transactionCode>P</transactionCode></transactionCoding>
      <transactionAmounts>
        <transactionShares><value>160000</value></transactionShares>
        <transactionPricePerShare><value>25.00</value></transactionPricePerShare>
      </transactionAmounts>
      <ownershipNature>
        <directOrIndirectOwnership><value>I</value></directOrIndirectOwnership>
      </ownershipNature>
    </nonDerivativeTransaction>
  </nonDerivativeTable>
</ownershipDocument>
"""


@pytest.fixture()
def puller():
    obj = object.__new__(insider_filings.InsiderFilingsPuller)
    obj.engine = MagicMock()
    obj.source_id = 1
    return obj


@pytest.mark.parametrize("symbol", ["NONE", "none", "N/A", "NA", "NULL", "-"])
def test_form4_for_an_unlisted_issuer_yields_no_trade(puller, symbol):
    assert puller._parse_form4_xml(FORM4.format(symbol=symbol)) == []


def test_form4_for_a_listed_issuer_still_parses(puller):
    (trade,) = puller._parse_form4_xml(FORM4.format(symbol="acme"))
    assert trade["ticker"] == "ACME"


class _Engine:
    def __init__(self):
        self.table: dict = {}

    def begin(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def commit(self):
        pass

    def execute(self, statement, params):
        self.table[(params["source_type"], params["ticker"], params["signal_date"])] = (
            json.loads(params["signal_value"]))


@pytest.mark.parametrize("bad", ["N/A", "NAN", "nan", float("nan"), "None", None, ""])
def test_quiverquant_skips_placeholder_tickers(bad):
    engine = _Engine()
    records = [{"Ticker": bad, "Date": "2026-11-06", "OTC_Short_Volume": 5},
               {"Ticker": "acme", "Date": "2026-11-06", "OTC_Short_Volume": 7}]
    stored = qq._store_signals(engine, records, qq.ENDPOINTS["off_exchange"]["source_type"],
                               "off_exchange")
    assert stored == 1
    assert [k[1] for k in engine.table] == ["ACME"]


def test_sleuth_ignores_historical_placeholder_rows():
    end = date(2026, 11, 7)
    conn = MagicMock()
    conn.execute.return_value.fetchall.return_value = [
        (1, "insider", "cluster_none", "NONE", end, "CLUSTER_BUY", {}),
        (2, "quiverquant:insider", "qq", "N/A", end, "insider_buy", {}),
        (3, "insider", "CEO", "nvda", end, "BUY", {}),
    ]
    obs = si.collect_signal_observations(conn, date(2026, 10, 24), end,
                                         datetime(2026, 11, 8, tzinfo=timezone.utc))
    assert [(o.ticker, o.citation["id"]) for o in obs] == [("NVDA", 3)]


# ── the other writers: one shared check, and no real ticker refused ───────

REAL = ("ON", "ALL", "TRUE", "IT", "NAN.L", "NULLX", "NNE")


def test_the_shared_check_refuses_sentinels_only():
    from intelligence.actor_identity import is_placeholder_ticker

    assert all(is_placeholder_ticker(t) for t in (None, "", "--", "NONE", "none ", "N/A", "n.a.", "NULL", "NA"))
    assert not any(is_placeholder_ticker(t) for t in REAL)
    # NA is listed (Nano Labs). A name from SEC's own list keeps it; NONE never passes.
    assert not is_placeholder_ticker("NA", listed=True)
    assert is_placeholder_ticker("NONE", listed=True) and is_placeholder_ticker("N/A", listed=True)


def test_a_filer_name_with_none_in_the_ticker_group_is_not_corp_none():
    from intelligence.actor_identity import parse_filer_display_name, propose_canonical

    assert parse_filer_display_name("Private Credit Fund LLC  (NONE)").tickers == ()
    assert propose_canonical("Private Credit Fund LLC  (NONE)") is None
    assert parse_filer_display_name("Nano Labs Ltd  (NA)").tickers == ("NA",)
    assert propose_canonical("Allstate Corp  (ALL)").actor_id == "corp_ALL"


@pytest.fixture()
def resolver(monkeypatch):
    import grid.signals.sponsor_resolver as sr

    sr.clear_caches()
    sr._SEC_LOADED = True
    sr._ingest_sec_payload([{"cik_str": 1, "ticker": t, "title": f"{t} Company Holdings"} for t in ("IT", "ON", "ALL")]
                           + [{"cik_str": 2, "ticker": "NA", "title": "Nano Labs Ltd"}])
    monkeypatch.setattr(sr, "_sector_name_map", lambda: {})
    yield sr
    sr.clear_caches()


@pytest.mark.parametrize("answer", ["NONE", "none.", "N/A", "NA", "null", "Unknown", "It is NONE", "", None])
def test_an_llm_no_answer_is_not_a_ticker(resolver, answer):
    assert resolver._parse_llm_ticker(answer, resolver.sec_ticker_set()) is None
    assert resolver._parse_llm_ticker(answer) is None


@pytest.mark.parametrize("answer", ["ON", "ALL", "IT"])
def test_an_llm_answer_that_is_a_word_and_a_ticker_is_kept(resolver, answer):
    assert resolver._parse_llm_ticker(answer, resolver.sec_ticker_set()) == answer


def test_the_sponsor_resolver_neither_serves_nor_stores_none(resolver, monkeypatch):
    engine, writes = MagicMock(), []

    def execute(stmt, params=None):
        sql, result = str(stmt), MagicMock()
        if "INSERT INTO sponsor_ticker_map" in sql:
            writes.append(params)
        elif "FROM sponsor_ticker_map WHERE" in sql:  # stored earlier under the sentinel
            result.first.return_value = ("NONE", "company_profiles", 0.85, datetime.now(timezone.utc), "x")
        elif "FROM company_profiles" in sql:
            result.fetchall.return_value = [("NONE", "Hidden Pharma"), ("HIDX", "Seen Pharma")]
        return result

    for opened in (engine.connect, engine.begin):
        opened.return_value.__enter__.return_value.execute.side_effect = execute
    out = resolver.resolve_sponsor(engine, "Hidden Pharma Inc", "INDUSTRY", use_llm=False)
    assert out.ticker is None and writes[-1]["ticker"] is None
    assert resolver.resolve_sponsor(engine, "Seen Pharma Inc", "INDUSTRY", use_llm=False).ticker == "HIDX"
    assert resolver.resolve_sponsor(engine, "Nano Labs Ltd", "INDUSTRY", use_llm=False).ticker == "NA"


def test_congressional_rows_without_a_ticker_are_skipped():
    from ingestion.altdata.congressional import CongressionalTradingPuller

    puller = object.__new__(CongressionalTradingPuller)
    rec = {"Representative": "A Member", "Transaction": "Purchase", "Range": "$1,001 - $15,000",
           "TransactionDate": "2026-11-03"}
    rows = [{**rec, "Ticker": t} for t in ("--", "N/A", "NONE", None, "ON")]
    method = next(m for m in dir(puller) if m.startswith("_parse") and "quiver" in m.lower())
    assert [t["ticker"] for t in getattr(puller, method)(rows)] == ["ON"]


def test_stored_none_rows_are_not_copied_on(monkeypatch):
    """signal_sources / raw_series rows from before the puller fix reach neither signal_data nor the graph."""
    from intelligence import signal_extractor as se

    def run(fn, rows):
        engine, conn, stored = MagicMock(), MagicMock(), []
        engine.connect.return_value.__enter__.return_value = conn

        def execute(stmt, params=None):
            result = MagicMock()
            if "INSERT INTO signal_data" in str(stmt):
                stored.append(params["ticker"])
            result.fetchall.return_value = rows(params) if params and "lim" in params else []
            return result

        conn.execute.side_effect = execute
        fn(engine)
        return stored

    day = date(2026, 11, 3)
    assert run(se.extract_from_signal_sources, lambda p: [
        ("insider", "someone", t, day, "CLUSTER_BUY", "{}") for t in ("NONE", "N/A", "ALL")]) == ["ALL"]
    assert run(se.extract_from_raw_series, lambda p: [
        (f"INSIDER:{t}:loeb_daniel:BUY", day, 1.0) for t in ("NONE", "ON")
    ] if p["pattern"] == "INSIDER:%" else []) == ["ON"]


def test_register_signal_refuses_a_sentinel(monkeypatch):
    from intelligence import trust_scorer as ts

    monkeypatch.setattr(ts, "_ensure_tables", lambda engine: None)
    engine = MagicMock()
    assert ts.register_signal(engine, "insider", "x", "NONE", "BUY", signal_value=1.0) is None
    engine.begin.assert_not_called()
    ts.register_signal(engine, "insider", "x", "ON", "BUY", signal_value=1.0)
    engine.begin.assert_called_once()


def test_bulk_scripts_store_no_ticker_for_a_sentinel():
    from scripts import news_to_signals, parse_datasets, populate_signal_data

    assert [parse_datasets._trade_ticker({"ticker": t}) for t in ("--", "N/A", None, "ALL")] == ["", "", "", "ALL"]
    assert [populate_signal_data._real_ticker(t) for t in ("NONE", None, "ON")] == [None, None, "ON"]
    conn = MagicMock()
    for ticker in ("NONE", "ON"):
        news_to_signals._insert_signal(
            conn, signal_type="t", signal_date=date(2026, 11, 3), ticker=ticker, actor=None, direction=None,
            magnitude=1.0, description="d", data={}, confidence="derived", source_id=ticker)
    assert [c.args[1]["ticker"] for c in conn.execute.call_args_list] == [None, "ON"]
