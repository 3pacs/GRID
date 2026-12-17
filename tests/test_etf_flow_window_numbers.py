"""Slice F PR 2: the ETF-flow readers whose numbers change, before and after, on one fixed date.

Owner decisions (2026-12-03, Anik's own): Q2 one value per ETF per span (the
latest 5d for up to 5 sessions, the latest 20d for longer spans), never a sum
of overlapping rolling windows; Q3 the stored 0.3% ``dollar_flows`` amount is
unchanged, no reader mixes it with raw dollar volume, every output names its
unit; Q4 one clock (New York sessions, known by the end of UTC day ``as_of``,
no host ``date.today()`` in the readers); Q7 one vintage rule.

The fixture is synthetic (no production data): five ETFs over 30 sessions
ending Wednesday 25 November 2026, 5d and 20d rows as the writer stores them
(the 5d rows of consecutive dates overlap), plus a revision before the
cutoff, a revision after it, a FAILED row, two vintages pulled at the same
instant, and the 25th's own rows, which the writer stores the next morning
(after the cutoff).

The "before" readers are frozen below from main 351500b5 (clocks passed in
instead of read from the host, nothing else changed), so each comparison is
against the code this PR replaced. ``test_before_and_after_table`` prints the
table for the PR body (``pytest -s``).
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import textwrap
from datetime import date, datetime, timedelta, timezone
from typing import Any

import pytest
from sqlalchemy import text

from analysis.money_flow_engine import etf_flow_evidence, layer_crypto, layer_market
from api.routers import flows as flows_router
from ingestion import flow_materializer
from ingestion.market_calendar import is_market_open
from intelligence import dollar_flows
from store import etf_flow_windows as w
from tests import thirteenf_holdings_support as s
from tests import test_etf_flow_windows as _window_tests

pg_engine = _window_tests.pg_engine        # the disposable PostgreSQL fixture (GRID_TEST_DB_URL)

AS_OF = date(2026, 11, 25)                 # Wednesday before Thanksgiving
LATER = date(2026, 11, 27)                 # the day a past-date read is made from
SOURCE_ID = 7                              # INSTITUTIONAL_FLOWS in the fixture's source_catalog
BASE = {"SPY": 30e9, "QQQ": 15e9, "XLK": 2e9, "IBIT": 3e9, "GBTC": 0.3e9}
NOV20, NOV23, NOV24 = date(2026, 11, 20), date(2026, 11, 23), date(2026, 11, 24)


def _sessions(end: date, n: int) -> list[date]:
    out, day = [], end
    while len(out) < n:
        if is_market_open(day):
            out.append(day)
        day -= timedelta(days=1)
    return out[::-1]


SESSIONS = _sessions(AS_OF, 50)            # 20 of warm-up, then the 30 stored


def _dollar_volume(ticker: str, i: int) -> float:
    return BASE[ticker] * (1 + i / 100)


def _rolling(ticker: str, i: int, n: int) -> float:
    return sum(_dollar_volume(ticker, k) for k in range(i - n + 1, i + 1))


def _morning_after(d: date, minute: int = 35) -> datetime:
    """The writer's morning slot (05:35 UTC) the next calendar day; naive = UTC, as griddb."""
    return datetime.combine(d + timedelta(days=1), datetime.min.time()).replace(hour=5, minute=minute)


def _store(engine, series_id: str, obs_date: date, value: float, pulled: datetime, status: str = "SUCCESS") -> None:
    ticker = series_id.split(":")[1]
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, raw_payload, pull_status, "
            "pull_timestamp) VALUES (:sid, :src, :d, :v, :p, :st, :ts)"),
            {"sid": series_id, "src": SOURCE_ID, "d": obs_date, "v": value, "st": status, "ts": pulled,
             "p": '{"ticker": "%s", "close": 100.0, "volume": 1}' % ticker})


def seed(engine) -> None:
    for ticker in BASE:
        for i in range(20, len(SESSIONS)):
            d = SESSIONS[i]
            for metric, n in (("5d", 5), ("20d", 20)):
                _store(engine, f"ETF_FLOW:{ticker}:{metric}", d, _rolling(ticker, i, n), _morning_after(d))
    i20, i23, i24 = SESSIONS.index(NOV20), SESSIONS.index(NOV23), SESSIONS.index(NOV24)
    # Revised before the cutoff: SPY's 20th, five per cent higher, on the 23rd.
    _store(engine, "ETF_FLOW:SPY:5d", NOV20, _rolling("SPY", i20, 5) * 1.05, datetime(2026, 11, 23, 5, 35))
    # Revised after the cutoff: QQQ's 24th, ten per cent higher, on the 27th.
    _store(engine, "ETF_FLOW:QQQ:5d", NOV24, _rolling("QQQ", i24, 5) * 1.10, datetime(2026, 11, 27, 5, 35))
    # A failed pull of SPY's 24th: a zero that is never a value.
    _store(engine, "ETF_FLOW:SPY:5d", NOV24, 0.0, datetime(2026, 11, 25, 6, 0), status="FAILED")
    # XLK's 23rd stored twice at one instant: the higher id (two per cent higher) wins.
    _store(engine, "ETF_FLOW:XLK:5d", NOV23, _rolling("XLK", i23, 5) * 1.02, _morning_after(NOV23))


@pytest.fixture()
def engine(monkeypatch):
    eng = s.make_sqlite_engine()
    seed(eng)
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE etf_flows (ticker TEXT, flow_date DATE, flow_value REAL, source TEXT, "
            "confidence TEXT, UNIQUE (ticker, flow_date, source))"))
    monkeypatch.setattr(flow_materializer, "_ensure_tables", lambda _engine: None)
    return eng


def _held_5d(ticker: str, d: date) -> float:
    """What the vintage rule holds for ``ticker``'s 5d on ``d`` by the end of AS_OF."""
    i = SESSIONS.index(d)
    value = _rolling(ticker, i, 5)
    if (ticker, d) == ("SPY", NOV20):
        value *= 1.05
    if (ticker, d) == ("XLK", NOV23):
        value *= 1.02
    return value


# ── Frozen "before" readers (main 351500b5) ────────────────────────────────


def old_normalize_etf_flows(engine, days: int, *, as_of: date | None = None) -> list[dict]:
    """C: intelligence/dollar_flows.py _normalize_etf_flows (``date.today()`` default dropped)."""
    effective_as_of = as_of
    cutoff = effective_as_of - timedelta(days=days)
    flows: list[dict] = []
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT series_id, obs_date, value, raw_payload, pull_timestamp FROM raw_series "
            "WHERE series_id LIKE :pattern AND pull_status = 'SUCCESS' AND obs_date >= :cutoff "
            "AND (:as_of IS NULL OR obs_date <= :as_of) AND (:as_of_ts IS NULL OR pull_timestamp <= :as_of_ts) "
            "ORDER BY series_id ASC, obs_date DESC, pull_timestamp DESC"),
            {"pattern": "ETF_FLOW:%:5d", "cutoff": cutoff, "as_of": as_of, "as_of_ts": None}).fetchall()
    deduped = dollar_flows._dedup_raw_series_vintages(rows, as_of=as_of, as_of_ts=None, filter_pull_by_as_of=True)
    for series_id, obs_date, raw_val, _payload, _ts in deduped:
        value = float(raw_val)
        if abs(value) <= 0:
            continue
        ticker = series_id.split(":")[1]
        flows.append({
            "source_type": "etf_flow", "actor_name": f"ETF:{ticker}", "ticker": ticker,
            "amount_usd": abs(value * 0.003), "direction": "neutral", "confidence": "estimated",
            "evidence": {"series_id": series_id, "raw_value": value, "direction_basis": "unsigned_volume"},
            "flow_date": obs_date,
        })
    return flows


def old_sync_etf_flows(engine) -> int:
    """D: ingestion/flow_materializer.py sync_etf_flows (newest vintage, id tiebreak, no known-at bound)."""
    with engine.begin() as conn:
        rs_rows = conn.execute(text(
            "SELECT r.series_id, r.obs_date, r.value FROM raw_series r WHERE r.series_id LIKE :prefix "
            "AND r.series_id LIKE :suffix AND r.pull_status = 'SUCCESS' AND NOT EXISTS ("
            "  SELECT 1 FROM raw_series n WHERE n.series_id = r.series_id AND n.obs_date = r.obs_date "
            "  AND n.pull_status = 'SUCCESS' AND (n.pull_timestamp > r.pull_timestamp "
            "       OR (n.pull_timestamp = r.pull_timestamp AND n.id > r.id))"
            ") ORDER BY r.obs_date DESC, r.series_id ASC LIMIT :limit"),
            {"prefix": "ETF_FLOW:%", "suffix": "%:5d", "limit": 20000}).fetchall()
        batch = [{"ticker": str(r[0]).split(":")[1].upper(), "flow_date": r[1], "flow_value": float(r[2]),
                  "source": "proxy", "confidence": "estimated"} for r in rs_rows if float(r[2]) != 0.0]
        conn.execute(text(
            "INSERT INTO etf_flows (ticker, flow_date, flow_value, source, confidence) "
            "VALUES (:ticker, :flow_date, :flow_value, :source, :confidence) "
            "ON CONFLICT (ticker, flow_date, source) DO UPDATE SET flow_value = EXCLUDED.flow_value"), batch)
    return len(batch)


def old_market_etf_flows(engine, as_of: date, *, today: date) -> tuple[float | None, str]:
    """G: analysis/money_flow_engine/layer_market.py _build_etf_flows (value, source)."""
    lookback = as_of - timedelta(days=7)
    if as_of < today:
        with engine.connect() as conn:
            held = etf_flow_evidence.known_5d_flows(conn, as_of, lookback)
        values = [o.value for obs in held.values() for o in obs if o.value != 0.0]
        return (sum(values) if values else None), "raw_series:ETF_FLOW:*:5d"
    with engine.connect() as conn:
        row = conn.execute(text(
            "SELECT SUM(flow_value) FROM etf_flows WHERE flow_date >= :start AND flow_date <= :end"),
            {"start": lookback, "end": as_of}).fetchone()
        if row and row[0] is not None:
            return float(row[0]), "etf_flows"
        row = conn.execute(text(
            "SELECT SUM(amount_usd) FROM dollar_flows WHERE source_type = 'etf_flow' "
            "AND flow_date >= :start AND flow_date <= :end"), {"start": lookback, "end": as_of}).fetchone()
        if row and row[0] is not None:
            return float(row[0]), "dollar_flows:etf_flow"
    return None, "etf_flows|dollar_flows"


def old_btc_etf_flows(engine, as_of: date, *, today: date) -> float | None:
    """H: analysis/money_flow_engine/layer_crypto.py _build_btc_etf_flows_node (total)."""
    tickers = ("IBIT", "GBTC", "FBTC")
    per_ticker: dict[str, float] = {}
    with engine.connect() as conn:
        if as_of < today:
            held = etf_flow_evidence.known_5d_flows(conn, as_of, as_of - timedelta(days=30), tickers)
            per_ticker = {t: sum(o.value for o in obs) for t, obs in held.items()}
        else:
            for t in tickers:
                row = conn.execute(text(
                    "SELECT COALESCE(SUM(flow_value), 0) FROM etf_flows WHERE ticker = :t "
                    "AND flow_date >= :since AND flow_date <= :d"),
                    {"t": t, "since": as_of - timedelta(days=30), "d": as_of}).fetchone()
                per_ticker[t] = float(row[0])
    return sum(per_ticker.values()) if per_ticker else None


def old_sector_etf_flow_5d(engine, etf: str, *, today: date) -> float | None:
    """I: api/routers/flows.py get_sector_detail's etf_flow_5d (host ``today`` passed in)."""
    with engine.connect() as conn:
        row = conn.execute(text("SELECT SUM(flow_value) FROM etf_flows WHERE ticker = :etf AND flow_date >= :d5"),
                           {"etf": etf, "d5": today - timedelta(days=5)}).fetchone()
    return float(row[0]) if row and row[0] is not None else None


def _old_stored(engine, sql: str, params: dict) -> list[Any]:
    with engine.connect() as conn:
        return conn.execute(text(sql), params).fetchall()


def old_flows_by_ticker(engine, ticker: str, days: int, *, today: date) -> list[dict]:
    """K: dollar_flows.get_flows_by_ticker (every stored row, overlapping ETF windows included)."""
    rows = _old_stored(engine,
        "SELECT source_type, amount_usd, flow_date FROM dollar_flows WHERE UPPER(ticker) = :ticker "
        "AND source_type <> '13f' AND flow_date >= :cutoff AND flow_date <= :today ORDER BY flow_date DESC",
        {"ticker": ticker, "cutoff": today - timedelta(days=days), "today": today})
    return [{"source_type": r[0], "amount_usd": float(r[1]), "flow_date": r[2]} for r in rows]


def old_aggregate_flow_count(engine, days: int, *, as_of: date) -> int:
    """K: dollar_flows.get_aggregate_flows' flow_count (every non-13F, non-quarantined stored row)."""
    rows = _old_stored(engine,
        "SELECT source_type, direction FROM dollar_flows WHERE flow_date >= :cutoff AND flow_date <= :as_of",
        {"cutoff": as_of - timedelta(days=days), "as_of": as_of})
    return sum(1 for st, d in rows if st != "13f" and d != "quarantined")


def old_biggest_movers(engine, days: int, *, today: date) -> list[dict]:
    """K: dollar_flows.get_biggest_movers (top 10 stored rows by amount)."""
    rows = _old_stored(engine,
        "SELECT ticker, amount_usd, flow_date FROM dollar_flows WHERE source_type <> '13f' "
        "AND flow_date >= :cutoff AND flow_date <= :today ORDER BY amount_usd DESC LIMIT 10",
        {"cutoff": today - timedelta(days=days), "today": today})
    return [{"ticker": r[0], "amount_usd": float(r[1]), "flow_date": r[2]} for r in rows]


# ── Shared set-up for the readers of stored tables ─────────────────────────


@pytest.fixture()
def today_is(monkeypatch):
    def _set(day: date) -> None:
        monkeypatch.setattr(dollar_flows, "_utc_today", lambda: day)
        monkeypatch.setattr(etf_flow_evidence, "_utc_today", lambda: day)
        monkeypatch.setattr(flows_router, "_utc_today", lambda: day)
        monkeypatch.setattr(flow_materializer, "_utc_today", lambda: day)
    return _set


def _persist(engine, flows: list[dict]) -> None:
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM dollar_flows"))
    dollar_flows._persist_flows(engine, flows)


def _etf_rows(rows: list[dict]) -> list[dict]:
    return [r for r in rows if r["source_type"] == "etf_flow"]


# ── C: the stored per-date rows ────────────────────────────────────────────


def test_c_stores_one_row_per_etf_and_date_with_the_one_vintage_rule(engine):
    new = dollar_flows._normalize_etf_flows(engine, 30, as_of=AS_OF)
    old = old_normalize_etf_flows(engine, 30, as_of=AS_OF)

    assert len(new) == len(old) == 5 * 22                         # 22 dates per ETF held by the 25th
    by_key = {(f["ticker"], f["flow_date"]): f for f in new}
    assert ("SPY", AS_OF) not in by_key                            # stored the next morning
    assert by_key[("SPY", NOV20)]["evidence"]["raw_value"] == pytest.approx(_held_5d("SPY", NOV20))
    assert by_key[("QQQ", NOV24)]["evidence"]["raw_value"] == pytest.approx(_held_5d("QQQ", NOV24))
    tie = by_key[("XLK", NOV23)]
    assert tie["evidence"]["raw_value"] == pytest.approx(_held_5d("XLK", NOV23))     # the higher id
    old_tie = next(f for f in old if (f["ticker"], f["flow_date"]) == ("XLK", NOV23))
    assert old_tie["evidence"]["raw_value"] != tie["evidence"]["raw_value"]          # was the order rows came in
    for f in new:                                                  # Q3: the stored contract, unit named
        assert f["amount_usd"] == pytest.approx(f["evidence"]["raw_value"] * 0.003)
        assert f["direction"] == "neutral" and f["evidence"]["direction_basis"] == "unsigned_volume"
        assert f["evidence"]["raw_unit"] == w.UNITS["5d"]
        assert f["evidence"]["amount_unit"] == dollar_flows.etf_flow_amount_unit("5d")
        assert dollar_flows.flow_contract_violation(f) is None


def test_c_keeps_a_signed_payload_from_the_vintage_it_read(engine):
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, raw_payload, pull_status, pull_timestamp) "
            "VALUES ('ETF_FLOW:TLT:5d', 7, :d, 5.0, '{\"net_flow\": -2.0}', 'SUCCESS', :early), "
            "('ETF_FLOW:TLT:5d', 7, :d, 6.0, '{\"net_flow\": 3.0}', 'SUCCESS', :late)"),
            {"d": NOV23, "early": _morning_after(NOV23), "late": datetime(2026, 11, 26, 5, 35)})
    (tlt,) = [f for f in dollar_flows._normalize_etf_flows(engine, 30, as_of=AS_OF) if f["ticker"] == "TLT"]
    assert (tlt["evidence"]["raw_value"], tlt["direction"]) == (5.0, "outflow")       # the later vintage is not held
    (tlt,) = [f for f in dollar_flows._normalize_etf_flows(engine, 30, as_of=LATER) if f["ticker"] == "TLT"]
    assert (tlt["evidence"]["raw_value"], tlt["direction"]) == (6.0, "inflow")


def test_c_needs_an_as_of_and_checks_the_cutoff_first(engine):
    with pytest.raises(TypeError):
        dollar_flows._normalize_etf_flows(engine, 30)                                 # no host-clock default
    with pytest.raises(ValueError, match="as_of_ts"):
        dollar_flows._normalize_etf_flows(engine, 30, as_of=AS_OF, as_of_ts=datetime(2026, 11, 25, 5, 0))


# ── D: the materialized etf_flows table ────────────────────────────────────


def _table(engine) -> dict[tuple[str, date], float]:
    with engine.connect() as conn:
        return {(t, date.fromisoformat(str(d)[:10])): float(v)
                for t, d, v in conn.execute(text("SELECT ticker, flow_date, flow_value FROM etf_flows"))}


def test_d_materializes_what_the_window_holds_by_as_of(engine):
    flow_materializer.sync_etf_flows(engine, as_of=AS_OF)
    table = _table(engine)
    assert table[("QQQ", NOV24)] == pytest.approx(_held_5d("QQQ", NOV24))           # not the 27th's revision
    assert ("SPY", AS_OF) not in table
    assert table[("XLK", NOV23)] == pytest.approx(_held_5d("XLK", NOV23))


def test_d_defaults_to_todays_utc_date(engine, today_is):
    today_is(LATER)
    flow_materializer.sync_etf_flows(engine)
    assert _table(engine)[("QQQ", NOV24)] == pytest.approx(_held_5d("QQQ", NOV24) * 1.10)


# ── G, H: the flow-map nodes ───────────────────────────────────────────────


@pytest.mark.parametrize("today", [LATER, AS_OF], ids=["past_as_of", "today"])
def test_g_market_node_is_the_sum_of_each_etfs_latest_5d(engine, today_is, today):
    flow_materializer.sync_etf_flows(engine, as_of=today)          # the current view, which is not read
    today_is(today)
    node = layer_market._build_etf_flows(engine, AS_OF)
    latest = {t: _held_5d(t, NOV24) for t in BASE}
    assert node.value == pytest.approx(sum(latest.values()))
    assert node.source == etf_flow_evidence.RAW_SOURCE
    assert node.metadata["unit"] == w.UNITS["5d"] and node.metadata["metric"] == "5d"
    assert node.metadata["etf_count"] == 5
    assert set(node.metadata["latest_dates"].values()) == {"2026-11-24"}


def test_h_btc_node_is_the_sum_of_each_btc_etfs_latest_20d(engine, today_is):
    today_is(LATER)
    node = layer_crypto._build_btc_etf_flows_node(engine, AS_OF)
    i24 = SESSIONS.index(NOV24)
    assert node.metadata["per_ticker_30d"] == pytest.approx({t: _rolling(t, i24, 20) for t in ("GBTC", "IBIT")})
    assert node.value == pytest.approx(round(sum(_rolling(t, i24, 20) for t in ("GBTC", "IBIT")), 2))
    assert node.metadata["unit"] == w.UNITS["20d"] and node.source == "raw_series:ETF_FLOW:*:20d"


# ── I: the sector detail's etf_flow_5d ─────────────────────────────────────


def test_i_sector_etf_flow_5d_is_the_latest_5d(engine, today_is):
    today_is(AS_OF)
    value, obs_date, unit = flows_router._read_etf_flow_5d(engine, "XLK")
    assert value == pytest.approx(_held_5d("XLK", NOV24)) and obs_date == "2026-11-24"
    assert unit == w.UNITS["5d"]
    assert flows_router._read_etf_flow_5d(engine, "XLU") == (None, None, w.UNITS["5d"])


# ── K: the dollar_flows readers ────────────────────────────────────────────


def test_k_readers_give_one_etf_entry_per_span_with_its_unit(engine, today_is):
    _persist(engine, dollar_flows._normalize_etf_flows(engine, 90, as_of=AS_OF))
    today_is(AS_OF)

    month = dollar_flows.get_flows_by_ticker(engine, "SPY", days=30)
    (spy,) = _etf_rows(month)
    assert spy["amount_usd"] == pytest.approx(_rolling("SPY", SESSIONS.index(NOV24), 20) * 0.003)
    assert spy["amount_unit"] == dollar_flows.etf_flow_amount_unit("20d") and spy["flow_date"] == "2026-11-24"
    assert spy["evidence"]["series_id"] == "ETF_FLOW:SPY:20d" and spy["id"] is None
    (week,) = _etf_rows(dollar_flows.get_flows_by_ticker(engine, "SPY", days=7))
    assert week["amount_usd"] == pytest.approx(_held_5d("SPY", NOV24) * 0.003)
    assert week["amount_unit"] == dollar_flows.etf_flow_amount_unit("5d")

    agg = dollar_flows.get_aggregate_flows(engine, days=30)
    assert agg["flow_count"] == 0 and agg["etf_flow_count"] == 5    # ETFs are not transactions
    assert agg["total_inflow"] == agg["total_outflow"] == 0.0
    assert agg["etf_amount_unit"] == dollar_flows.etf_flow_amount_unit("20d")
    assert agg["amount_unit"] == dollar_flows.DOLLAR_FLOW_AMOUNT_UNIT
    assert agg["etf_turnover_proxy_unsigned"] == pytest.approx(
        sum(_rolling(t, SESSIONS.index(NOV24), 20) for t in BASE) * 0.003)

    assert dollar_flows.get_biggest_movers(engine, days=7) == []       # transactions only
    proxies = dollar_flows.get_etf_turnover_proxies(engine, days=7)
    assert [m["ticker"] for m in proxies] == ["SPY", "QQQ", "IBIT", "XLK", "GBTC"]
    assert all(m["amount_unit"] == dollar_flows.etf_flow_amount_unit("5d") for m in proxies)


def test_k_list_readers_refuse_a_past_as_of(engine, today_is):
    today_is(LATER)
    for reader in (dollar_flows.get_flows_by_ticker, dollar_flows.get_biggest_movers,
                   dollar_flows.get_etf_turnover_proxies):
        args = (engine, "SPY") if reader is dollar_flows.get_flows_by_ticker else (engine,)
        with pytest.raises(ValueError, match="current_view"):
            reader(*args, as_of=AS_OF)


def test_k_a_stored_non_etf_row_still_names_its_unit(engine, today_is):
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO dollar_flows (source_type, actor_name, ticker, amount_usd, direction, confidence, flow_date) "
            "VALUES ('insider', 'A', 'SPY', 5.0, 'inflow', 'derived', :d)"), {"d": NOV24})
    today_is(AS_OF)
    rows = dollar_flows.get_flows_by_ticker(engine, "SPY", days=7)
    assert [r["source_type"] for r in rows] == ["insider", "etf_flow"]
    assert rows[0]["amount_unit"] == dollar_flows.DOLLAR_FLOW_AMOUNT_UNIT


# ── One clock, one unit: what the readers' source says ─────────────────────

_READERS = {
    dollar_flows: ("_normalize_etf_flows", "_etf_span_flows", "get_flows_by_ticker", "get_flows_by_sector",
                   "get_aggregate_flows", "get_biggest_movers", "get_etf_turnover_proxies"),
    flow_materializer: ("sync_etf_flows",),
    layer_market: ("_build_etf_flows",),
    layer_crypto: ("_build_btc_etf_flows_node",),
    flows_router: ("_read_etf_flow_5d",),
}


def _calls(fn) -> set[str]:
    tree = ast.parse(textwrap.dedent(inspect.getsource(fn)))
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name):
            names.add(f"{node.func.value.id}.{node.func.attr}")
    return names


@pytest.mark.parametrize("module,name", [(m, n) for m, names in _READERS.items() for n in names],
                         ids=lambda v: getattr(v, "__name__", v))
def test_no_migrated_reader_reads_the_host_clock(module, name):
    calls = _calls(getattr(module, name))
    assert not calls & {"date.today", "datetime.now", "datetime.utcnow"}, calls


@pytest.mark.parametrize("module,name", [(m, n) for m, names in _READERS.items() for n in names],
                         ids=lambda v: getattr(v, "__name__", v))
def test_no_migrated_reader_keeps_its_own_etf_window_sql(module, name):
    source = inspect.getsource(getattr(module, name))
    assert "ETF_FLOW:%" not in source and "FROM etf_flows" not in source
    assert "SUM(amount_usd)" not in source and "SUM(flow_value)" not in source


def test_the_market_and_btc_nodes_never_mix_the_amount_contract(engine, today_is):
    """Q3: the 0.3% amounts in dollar_flows are never a node's value or added to one."""
    _persist(engine, dollar_flows._normalize_etf_flows(engine, 30, as_of=AS_OF))
    today_is(AS_OF)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM raw_series"))
    assert layer_market._build_etf_flows(engine, AS_OF).value is None
    assert layer_crypto._build_btc_etf_flows_node(engine, AS_OF).source == "estimate"


# ── The table for the PR body ──────────────────────────────────────────────


def _bn(v: float | None) -> str:
    return "None" if v is None else f"{v / 1e9:,.3f}"


def test_before_and_after_table(engine, today_is, capsys):
    """Each migrated reader at as_of 2026-11-25 (USD bn), before (main 351500b5) and after."""
    rows: list[tuple[str, str, str, str]] = []

    # C
    old_c = {(f["ticker"], f["flow_date"]): f for f in old_normalize_etf_flows(engine, 30, as_of=AS_OF)}
    new_c = {(f["ticker"], f["flow_date"]): f for f in dollar_flows._normalize_etf_flows(engine, 30, as_of=AS_OF)}
    rows.append(("C dollar_flows._normalize_etf_flows", "XLK 2026-11-23 amount_usd (two vintages, one instant)",
                 _bn(old_c[("XLK", NOV23)]["amount_usd"]), _bn(new_c[("XLK", NOV23)]["amount_usd"])))
    rows.append(("C dollar_flows._normalize_etf_flows", "rows (ETF x date, 30 days)", str(len(old_c)), str(len(new_c))))

    # D (old: run "now"; new: as_of injected)
    old_sync_etf_flows(engine)
    old_table = _table(engine)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM etf_flows"))
    flow_materializer.sync_etf_flows(engine, as_of=AS_OF)
    new_table = _table(engine)
    rows.append(("D flow_materializer.sync_etf_flows", "etf_flows QQQ 2026-11-24 (revised 11-27)",
                 _bn(old_table[("QQQ", NOV24)]), _bn(new_table[("QQQ", NOV24)])))
    rows.append(("D flow_materializer.sync_etf_flows", "etf_flows has SPY 2026-11-25 (pulled 11-26)",
                 str(("SPY", AS_OF) in old_table), str(("SPY", AS_OF) in new_table)))

    # G: past date, then today (old today read the etf_flows table, else dollar_flows' 0.3% amounts)
    today_is(LATER)
    old_g_past, _ = old_market_etf_flows(engine, AS_OF, today=LATER)
    new_g_past = layer_market._build_etf_flows(engine, AS_OF).value
    rows.append(("G layer_market etf_flows node", "as_of a past date (built 11-27)", _bn(old_g_past), _bn(new_g_past)))
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM etf_flows"))
    old_sync_etf_flows(engine)
    today_is(AS_OF)
    old_g_today, _ = old_market_etf_flows(engine, AS_OF, today=AS_OF)
    new_g_today = layer_market._build_etf_flows(engine, AS_OF).value
    rows.append(("G layer_market etf_flows node", "as_of today, etf_flows table", _bn(old_g_today), _bn(new_g_today)))
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM etf_flows"))
    _persist(engine, old_normalize_etf_flows(engine, 30, as_of=AS_OF))
    old_g_fallback, old_src = old_market_etf_flows(engine, AS_OF, today=AS_OF)
    assert old_src == "dollar_flows:etf_flow"
    rows.append(("G layer_market etf_flows node", "as_of today, etf_flows empty (old: 0.3% fallback)",
                 _bn(old_g_fallback), _bn(new_g_today)))

    # H
    today_is(LATER)
    rows.append(("H layer_crypto btc_etf_flows node", "as_of a past date (IBIT+GBTC, 30 days)",
                 _bn(old_btc_etf_flows(engine, AS_OF, today=LATER)),
                 _bn(layer_crypto._build_btc_etf_flows_node(engine, AS_OF).value)))

    # I (old table materialized "now"; host today pinned to as_of)
    old_sync_etf_flows(engine)
    today_is(AS_OF)
    rows.append(("I flows sector detail etf_flow_5d", "XLK",
                 _bn(old_sector_etf_flow_5d(engine, "XLK", today=AS_OF)),
                 _bn(flows_router._read_etf_flow_5d(engine, "XLK")[0])))

    # K (dollar_flows rows as each version's C stores them)
    _persist(engine, old_normalize_etf_flows(engine, 90, as_of=AS_OF))
    old_k_spy = _etf_rows(old_flows_by_ticker(engine, "SPY", 30, today=AS_OF))
    old_k_count = old_aggregate_flow_count(engine, 30, as_of=AS_OF)
    old_movers = old_biggest_movers(engine, 7, today=AS_OF)
    _persist(engine, dollar_flows._normalize_etf_flows(engine, 90, as_of=AS_OF))
    new_k_spy = _etf_rows(dollar_flows.get_flows_by_ticker(engine, "SPY", days=30))
    new_agg = dollar_flows.get_aggregate_flows(engine, days=30)
    new_movers = dollar_flows.get_biggest_movers(engine, days=7)
    rows.append(("K get_flows_by_ticker(SPY, 30d)", "etf_flow entries",
                 str(len(old_k_spy)), str(len(new_k_spy))))
    rows.append(("K get_flows_by_ticker(SPY, 30d)", "sum of etf_flow amount_usd",
                 _bn(sum(r["amount_usd"] for r in old_k_spy)), _bn(sum(r["amount_usd"] for r in new_k_spy))))
    rows.append(("K get_aggregate_flows(30d)", "flow_count (fixture is all ETF)", str(old_k_count),
                 str(new_agg["flow_count"])))
    rows.append(("K get_aggregate_flows(30d)", "etf_flow_count (own field, new)", "n/a", str(new_agg["etf_flow_count"])))
    rows.append(("K get_biggest_movers(7d)", "tickers in the top 10",
                 ",".join(m["ticker"] for m in old_movers), ",".join(m["ticker"] for m in new_movers) or "(none: transactions only)"))
    rows.append(("K get_biggest_movers(7d)", "sum of top-10 amount_usd",
                 _bn(sum(m["amount_usd"] for m in old_movers)), _bn(sum(m["amount_usd"] for m in new_movers))))
    new_proxies = dollar_flows.get_etf_turnover_proxies(engine, days=7)
    rows.append(("K get_etf_turnover_proxies(7d) (new)", "tickers", "n/a", ",".join(m["ticker"] for m in new_proxies)))

    # Every changed number moves the way the decisions say.
    assert float(_bn(old_g_past).replace(",", "")) > float(_bn(new_g_past).replace(",", "")) * 3
    assert len(old_k_spy) > 1 and len(new_k_spy) == 1
    assert old_k_count > new_agg["etf_flow_count"] == 5 and new_agg["flow_count"] == 0
    assert new_movers == []

    with capsys.disabled():
        print("\n| Reader | Quantity at as_of 2026-11-25 (amounts in USD bn) | Before | After |")
        print("|---|---|---|---|")
        for r in rows:
            print("| " + " | ".join(r) + " |")


# ── The span rule itself ───────────────────────────────────────────────────


@pytest.mark.parametrize("days,metric", [(1, "5d"), (7, "5d"), (30, "20d"), (90, "20d")],
                         ids=["one_day", "one_week", "one_month", "one_quarter"])
def test_a_calendar_span_counts_new_york_sessions_and_picks_its_metric(days, metric):
    got = w.sessions_in_span(AS_OF, days)
    assert got == sum(1 for back in range(days) if is_market_open(AS_OF - timedelta(days=back)))
    assert w.span_metric(got) == metric


def test_a_span_with_no_session_stands_for_the_latest_one():
    assert w.sessions_in_span(date(2026, 11, 28), 1) == 1                 # a Saturday
    assert w.span_metric(5) == "5d" and w.span_metric(6) == "20d"


@pytest.mark.parametrize("days", [0, -1, 2921, 7.0, True, "7"])
def test_a_bad_span_is_refused(days):
    with pytest.raises(ValueError, match="days"):
        w.sessions_in_span(AS_OF, days)


def test_the_span_reads_only_values_dated_inside_its_metrics_own_sessions(engine):
    """An ETF that stopped more than five sessions ago is absent from a week, not stale."""
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM raw_series WHERE series_id = 'ETF_FLOW:GBTC:5d' AND obs_date > :d"),
                     {"d": date(2026, 11, 16)})
    with engine.connect() as conn:
        week = w.read_etf_flow_span(conn, as_of=AS_OF, sessions=5)
        month = w.read_etf_flow_span(conn, as_of=AS_OF, sessions=21)
    assert "GBTC" not in week.latest and week.covers_sessions == 5 and week.metric == "5d"
    assert "GBTC" in month.latest and month.covers_sessions == 20 and month.metric == "20d"
    assert week.total() == pytest.approx(sum(_held_5d(t, NOV24) for t in ("SPY", "QQQ", "XLK", "IBIT")))
    assert week.rule == w.SPAN_RULE and week.unit == w.UNITS["5d"]


# ── PostgreSQL types (TIMESTAMPTZ receipts, BIGSERIAL ids) ─────────────────


def test_postgres_payload_and_span_follow_the_vintage_rule(pg_engine):
    utc = timezone.utc
    tie = datetime(2026, 11, 24, 5, 35, tzinfo=utc)
    with pg_engine.begin() as conn:
        for value, payload, ts in (
            (1.0, '{"net_flow": -1}', tie),
            (2.0, '{"net_flow": 1}', tie),                                          # same instant, higher id
            (9.0, '{"net_flow": -9}', datetime(2026, 11, 26, 5, 35, tzinfo=utc)),   # after the cutoff
        ):
            conn.execute(text(
                "INSERT INTO raw_series (series_id, source_id, obs_date, value, raw_payload, pull_status, "
                "pull_timestamp) VALUES ('ETF_FLOW:SPY:5d', 7, :d, :v, :p, 'SUCCESS', :ts)"),
                {"d": NOV23, "v": value, "p": payload, "ts": ts})
    with pg_engine.connect() as conn:
        span = w.read_etf_flow_span(conn, as_of=AS_OF, sessions=5)
        payloads = w.read_etf_flow_payloads(conn, span.latest.values())
    assert span.latest["SPY"].value == 2.0
    assert payloads[("ETF_FLOW:SPY:5d", NOV23)] == {"net_flow": 1}


# ── Codex HOLD 6172797771: no turnover proxy in a transaction total ─────────


def _signed_20d(engine, ticker: str, value: float, net_flow: float) -> None:
    """A signed ETF: 20d ``value`` and a 5d of a quarter of it, both with a signed payload."""
    with engine.begin() as conn:
        for metric, v in (("20d", value), ("5d", value / 4)):
            conn.execute(text(
                "INSERT INTO raw_series (series_id, source_id, obs_date, value, raw_payload, pull_status, "
                "pull_timestamp) VALUES (:sid, 7, :d, :v, :p, 'SUCCESS', :ts)"),
                {"sid": f"ETF_FLOW:{ticker}:{metric}", "d": NOV24, "v": v, "ts": _morning_after(NOV24),
                 "p": '{"ticker": "%s", "net_flow": %s}' % (ticker, net_flow)})


def _transaction(engine, source_type: str, ticker: str, amount: float, direction: str) -> None:
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO dollar_flows (source_type, actor_name, ticker, amount_usd, direction, confidence, flow_date) "
            "VALUES (:st, :a, :t, :amt, :dir, 'derived', :d)"),
            {"st": source_type, "a": f"{source_type}:{ticker}", "t": ticker, "amt": amount, "dir": direction,
             "d": NOV24})


def old_aggregate_totals(engine, days: int, *, as_of: date) -> tuple[float, float, int]:
    """K: main 351500b5 get_aggregate_flows' totals (every stored non-13F row, ETF rows included)."""
    rows = _old_stored(engine,
        "SELECT source_type, amount_usd, direction FROM dollar_flows WHERE flow_date >= :c AND flow_date <= :a",
        {"c": as_of - timedelta(days=days), "a": as_of})
    kept = [(float(a), d) for st, a, d in rows if st != "13f" and d != "quarantined"]
    return (sum(a for a, d in kept if d == "inflow"), sum(a for a, d in kept if d == "outflow"), len(kept))


def test_aggregate_control_transactions_unsigned_etf_and_signed_etf(engine, today_is, capsys):
    """Transaction totals are the non-ETF sum only; the ETF proxies, signed or
    not, appear only in their own unit-named fields."""
    _signed_20d(engine, "HYG", 4e9, 1.0)              # signed inflow ETF
    _signed_20d(engine, "TLT", 6e9, -1.0)             # signed outflow ETF
    _transaction(engine, "insider", "AAPL", 100.0, "inflow")
    _transaction(engine, "congressional", "MSFT", 40.0, "outflow")
    _transaction(engine, "darkpool", "NVDA", 7.0, "neutral")
    today_is(AS_OF)

    # Before: main's C stored the signed ETF rows with their direction, and
    # main's aggregate added them to the transaction totals.
    stored_etf = dollar_flows._normalize_etf_flows(engine, 30, as_of=AS_OF)
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM dollar_flows WHERE source_type = 'etf_flow'"))
    dollar_flows._persist_flows(engine, stored_etf + [
        {"source_type": "insider", "actor_name": "insider:AAPL", "ticker": "AAPL", "amount_usd": 100.0,
         "direction": "inflow", "flow_date": NOV24},
        {"source_type": "congressional", "actor_name": "congressional:MSFT", "ticker": "MSFT", "amount_usd": 40.0,
         "direction": "outflow", "flow_date": NOV24},
        {"source_type": "darkpool", "actor_name": "darkpool:NVDA", "ticker": "NVDA", "amount_usd": 7.0,
         "direction": "neutral", "flow_date": NOV24},
    ])
    before = old_aggregate_totals(engine, 30, as_of=AS_OF)

    agg = dollar_flows.get_aggregate_flows(engine, days=30)

    assert (agg["total_inflow"], agg["total_outflow"], agg["net_flow"]) == (100.0, 40.0, 60.0)
    assert agg["flow_count"] == 3
    assert set(agg["by_source_type"]) == {"insider", "congressional"}
    assert not any(a.startswith("ETF:") for a in agg["by_actor"])
    assert agg["etf_flow_count"] == 7                               # the five unsigned ETFs, HYG and TLT
    assert agg["etf_turnover_proxy_in"] == pytest.approx(4e9 * 0.003)
    assert agg["etf_turnover_proxy_out"] == pytest.approx(6e9 * 0.003)
    assert agg["etf_turnover_proxy_net"] == pytest.approx(-2e9 * 0.003)
    assert agg["etf_turnover_proxy_unsigned"] == pytest.approx(
        sum(_rolling(t, SESSIONS.index(NOV24), 20) for t in BASE) * 0.003)
    assert agg["etf_turnover_proxies"]["HYG"]["direction"] == "inflow"
    assert agg["etf_turnover_proxies"]["TLT"]["direction_basis"] == "net_flow"
    assert agg["etf_amount_unit"] == dollar_flows.etf_flow_amount_unit("20d") != agg["amount_unit"]
    assert before[0] > 100.0 and before[1] > 40.0                    # main folded the proxies in

    movers = dollar_flows.get_biggest_movers(engine, days=7)
    assert [m["source_type"] for m in movers] == ["insider", "congressional", "darkpool"]
    assert all(m["amount_unit"] == dollar_flows.DOLLAR_FLOW_AMOUNT_UNIT for m in movers)

    with capsys.disabled():
        print("\n| get_aggregate_flows(30d), mixed control | Before (main) | After |")
        print("|---|---|---|")
        print(f"| total_inflow (USD) | {before[0]:,.0f} | {agg['total_inflow']:,.0f} |")
        print(f"| total_outflow (USD) | {before[1]:,.0f} | {agg['total_outflow']:,.0f} |")
        print(f"| flow_count | {before[2]} | {agg['flow_count']} |")
        print(f"| etf_turnover_proxy_in / _out (USD, 0.3% of 20-session turnover) | n/a | "
              f"{agg['etf_turnover_proxy_in']:,.0f} / {agg['etf_turnover_proxy_out']:,.0f} |")


def test_the_payload_is_read_by_the_exact_row_id_of_the_value(engine, monkeypatch):
    """A row inserted at the same pull_timestamp between the value read and the
    payload read (as a concurrent writer could under READ COMMITTED) changes
    neither the payload nor the direction: the payload is read by the winning
    row's id, not by a fresh highest-id query."""
    pulled = _morning_after(NOV23)
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, raw_payload, pull_status, pull_timestamp) "
            "VALUES ('ETF_FLOW:TLT:5d', 7, :d, 5.0, '{\"net_flow\": -2.0}', 'SUCCESS', :ts)"),
            {"d": NOV23, "ts": pulled})
    real_window = dollar_flows.read_etf_flow_window

    def window_then_concurrent_insert(conn, **kwargs):
        window = real_window(conn, **kwargs)
        conn.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, raw_payload, pull_status, pull_timestamp) "
            "VALUES ('ETF_FLOW:TLT:5d', 7, :d, 5.0, '{\"net_flow\": 9.0}', 'SUCCESS', :ts)"),
            {"d": NOV23, "ts": pulled})                          # same value, same instant, higher id
        return window

    monkeypatch.setattr(dollar_flows, "read_etf_flow_window", window_then_concurrent_insert)
    (tlt,) = [f for f in dollar_flows._normalize_etf_flows(engine, 30, as_of=AS_OF) if f["ticker"] == "TLT"]
    assert (tlt["direction"], tlt["evidence"]["direction_basis"]) == ("outflow", "net_flow")

    # The concurrent row above was never committed. Commit one now: a fresh read
    # picks it (same value, same instant, higher id), and each value's payload
    # is still the payload of its own row.
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO raw_series (series_id, source_id, obs_date, value, raw_payload, pull_status, pull_timestamp) "
            "VALUES ('ETF_FLOW:TLT:5d', 7, :d, 5.0, :p, 'SUCCESS', :ts)"),
            {"d": NOV23, "ts": pulled, "p": '{"net_flow": 9.0}'})
    with engine.connect() as conn:
        first_id, second_id = [r[0] for r in conn.execute(text(
            "SELECT id FROM raw_series WHERE series_id = 'ETF_FLOW:TLT:5d' ORDER BY id"))]
        window = w.read_etf_flow_window(conn, as_of=AS_OF, sessions=5, tickers=["TLT"])
        (held,) = [v for v in window.by_ticker["TLT"] if v.obs_date == NOV23]
        assert held.observation.row_id == second_id
        assert w.read_etf_flow_payloads(conn, [held]) == {("ETF_FLOW:TLT:5d", NOV23): {"net_flow": 9.0}}
        earlier = w.EtfFlowValue("TLT", "5d", dataclasses.replace(held.observation, row_id=first_id), held.unit)
        assert w.read_etf_flow_payloads(conn, [earlier]) == {("ETF_FLOW:TLT:5d", NOV23): {"net_flow": -2.0}}
        no_id = w.EtfFlowValue("TLT", "5d", dataclasses.replace(held.observation, row_id=None), held.unit)
        assert w.read_etf_flow_payloads(conn, [no_id]) == {("ETF_FLOW:TLT:5d", NOV23): {}}
