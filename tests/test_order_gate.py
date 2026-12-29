"""Orders at every venue stop when the overall kill switch is on, and real losses reach it.

Fake brokers only: nothing here opens a network connection.
"""

from __future__ import annotations

import importlib
import json
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from oracle import risk
from tests.kill_switch_fakes import FakeStore
from trading import order_gate


@pytest.fixture()
def switch(monkeypatch):
    """The overall kill switch on a fake saved row."""
    breaker = risk.CircuitBreaker(store=FakeStore())
    monkeypatch.setattr(risk, "_GLOBAL_BREAKER", breaker)
    monkeypatch.setattr(breaker, "_alert", lambda *a, **k: None, raising=False)
    return breaker


@pytest.fixture(params=["on", "unreadable"])
def stopped(request, switch):
    if request.param == "on":
        switch.activate_kill_switch("test", by="test")
    else:
        switch._store.down = True
    return switch


def _daily(switch) -> float:
    return switch._store.row.daily_pnl


# ── the gate itself ────────────────────────────────────────────────────────


def test_gate_lets_an_order_through_when_the_switch_is_off(switch):
    assert order_gate.order_block_reason("x", notional_usd=100) is None


def test_gate_stops_new_positions_but_not_exits(stopped):
    assert "kill switch" in order_gate.order_block_reason("x", notional_usd=100)
    assert order_gate.order_block_reason("x", notional_usd=100, reduces_exposure=True) is None


def test_gate_stops_when_the_check_itself_breaks(monkeypatch):
    monkeypatch.setattr(order_gate, "get_global_circuit_breaker", MagicMock(side_effect=RuntimeError("boom")))
    assert "check failed" in order_gate.order_block_reason("x", notional_usd=1)


def test_losses_reaching_the_daily_limit_stop_the_next_order(switch):
    order_gate.report_realized_pnl("x", -4999.0)
    assert order_gate.order_block_reason("x", notional_usd=1) is None
    order_gate.report_realized_pnl("y", -2.0)
    assert order_gate.order_block_reason("x", notional_usd=1)


@pytest.mark.parametrize("result", [float("nan"), float("-inf"), -1e300])
def test_a_result_that_cannot_be_counted_turns_the_switch_on(switch, result):
    order_gate.report_realized_pnl("x", result)
    assert switch._store.row.halted


def test_an_unsaved_loss_does_not_raise_but_stops_orders(switch):
    switch._store.down = True
    order_gate.report_realized_pnl("x", -5.0)
    switch._store.down = False
    assert order_gate.order_block_reason("x", notional_usd=1)
    assert _daily(switch) == -5.0, "it is counted once the database is back"


def test_spend_counts_as_lost(switch):
    order_gate.report_spend("x", 40.0)
    assert _daily(switch) == -40.0


# ── Hyperliquid ────────────────────────────────────────────────────────────


@pytest.fixture()
def hyper(monkeypatch):
    """trading.hyperliquid on a fake SDK, long 2 ETH from $100."""
    names = ["eth_account", "hyperliquid", "hyperliquid.exchange", "hyperliquid.info", "hyperliquid.utils",
             "hyperliquid.utils.constants"]
    for name in names:
        monkeypatch.setitem(sys.modules, name, MagicMock())
    monkeypatch.delitem(sys.modules, "trading.hyperliquid", raising=False)
    module = importlib.import_module("trading.hyperliquid")
    monkeypatch.setattr(module, "time", SimpleNamespace(sleep=lambda _s: None))

    def make(testnet=False, fills=(), avg_px="90"):
        trader = module.HyperliquidTrader("key", testnet=testnet)
        trader.info, trader.exchange = MagicMock(), MagicMock()
        trader.info.all_mids.return_value = {"ETH": "100"}
        trader.info.user_fills.return_value = list(fills)
        trader.info.user_state.return_value = {
            "marginSummary": {"accountValue": "1000"},
            "assetPositions": [{"position": {"coin": "ETH", "szi": "2", "entryPx": "100"}}],
        }
        done = {"status": "ok", "response": {"data": {"statuses": [
            {"filled": {"oid": 7, "totalSz": "2", "avgPx": avg_px}}]}}}
        trader.exchange.market_open.return_value = trader.exchange.market_close.return_value = done
        return trader

    yield make
    sys.modules.pop("trading.hyperliquid", None)


def test_hyperliquid_open_is_stopped_and_close_is_not(hyper, stopped):
    trader = hyper()
    assert trader.open_position("ETH", "LONG", 50)["status"] == "blocked"
    trader.exchange.market_open.assert_not_called()
    assert trader.close_position("ETH")["status"] == "closed"
    trader.exchange.market_close.assert_called_once()


def test_hyperliquid_reports_the_venues_own_result_less_fees(hyper, switch):
    fills = [{"oid": 7, "sz": "1", "closedPnl": "-10", "fee": "0.5"},
             {"oid": 7, "sz": "1", "closedPnl": "-11", "fee": "0.5"},
             {"oid": 6, "sz": "9", "closedPnl": "500", "fee": "0"}]
    hyper(fills=fills).close_position("ETH")
    assert _daily(switch) == pytest.approx(-22.0)


def test_hyperliquid_open_that_cuts_a_position_is_reported(hyper, switch):
    trader = hyper(fills=[{"oid": 7, "sz": "2", "closedPnl": "-30", "fee": "1"}])
    assert trader.open_position("ETH", "SHORT", 50)["status"] == "filled"
    assert _daily(switch) == pytest.approx(-31.0)


@pytest.mark.parametrize("fills", [[], [{"oid": 7, "sz": "1", "closedPnl": "-1", "fee": "0"}]])
def test_hyperliquid_close_falls_back_to_its_average_price(hyper, switch, fills):
    hyper(fills=fills).close_position("ETH")
    assert _daily(switch) == pytest.approx(-20.0)


def test_hyperliquid_close_without_a_readable_price_turns_the_switch_on(hyper, switch):
    hyper(avg_px="?").close_position("ETH")
    assert switch._store.row.halted


def test_hyperliquid_testnet_results_are_not_counted(hyper, switch):
    hyper(testnet=True).close_position("ETH")
    assert _daily(switch) == 0.0


# ── Polymarket, Kalshi, pmxt ───────────────────────────────────────────────


@pytest.fixture()
def polymarket(monkeypatch):
    from trading.prediction_markets import PolymarketTrader

    for name in ("py_clob_client", "py_clob_client.clob_types", "py_clob_client.order_builder",
                 "py_clob_client.order_builder.constants"):
        monkeypatch.setitem(sys.modules, name, MagicMock())
    trader = PolymarketTrader.__new__(PolymarketTrader)
    trader._client = MagicMock()
    trader._require_client = lambda: trader._client
    trader.get_market = lambda _cid: {"outcomes": ["Yes", "No"], "outcome_prices": ["0.5", "0.5"]}
    return trader


@pytest.fixture()
def kalshi():
    from trading.prediction_markets import KalshiTrader

    trader = KalshiTrader.__new__(KalshiTrader)
    trader._http = MagicMock()
    trader._headers = lambda: {}
    return trader


@pytest.fixture()
def pmxt_trader(monkeypatch):
    from trading import prediction_pmxt as mod

    monkeypatch.setattr(mod, "pmxt", MagicMock(), raising=False)
    monkeypatch.setattr(mod, "_PMXT_AVAILABLE", True)
    trader = mod.PmxtTrader.__new__(mod.PmxtTrader)
    trader._configured = True
    trader.get_portfolio = lambda: {"balance": 0}
    trader.sdk = mod.pmxt
    return trader


def test_polymarket_buy_is_stopped_and_sell_is_not(polymarket, stopped):
    assert polymarket.buy("cid", "Yes", 10)["status"] == "blocked"
    polymarket._client.post_order.assert_not_called()
    polymarket.sell("cid", "Yes", 10)
    polymarket._client.post_order.assert_called_once()


def test_kalshi_orders_are_stopped(kalshi, stopped):
    assert kalshi.buy("T", "yes", 10, 50)["status"] == "blocked"
    assert kalshi.sell("T", 10, 50)["status"] == "blocked"
    kalshi._http.post.assert_not_called()


def test_pmxt_orders_are_stopped(pmxt_trader, stopped):
    assert pmxt_trader.buy("E", "Yes", 10)["status"] == "blocked"
    assert pmxt_trader.sell("E", "Yes", 10)["status"] == "blocked"
    pmxt_trader.sdk.create_order.assert_not_called()


def test_prediction_market_spend_is_counted_and_sells_credit_nothing(polymarket, kalshi, pmxt_trader, switch):
    polymarket.buy("cid", "Yes", 10)
    assert _daily(switch) == pytest.approx(-10.0)
    kalshi.buy("T", "yes", 10, 50)
    assert _daily(switch) == pytest.approx(-15.0)
    pmxt_trader.buy("E", "Yes", 7)
    assert _daily(switch) == pytest.approx(-22.0)
    polymarket.sell("cid", "Yes", 10)
    kalshi.sell("T", 10, 50)
    pmxt_trader.sell("E", "Yes", 7)
    assert _daily(switch) == pytest.approx(-22.0)


# ── Robinhood ──────────────────────────────────────────────────────────────


@pytest.fixture()
def robinhood():
    pytest.importorskip("cryptography")
    from tests.test_robinhood import FakeSession, _routes, _trader

    def make(live=True, price="60000"):
        session = FakeSession(_routes(price=price))
        return _trader(live=live, session=session), session

    return make


def _posts(session) -> list[dict]:
    return [json.loads(c["data"]) for c in session.calls if c["method"] == "POST"]


def test_robinhood_buy_is_stopped_and_close_is_not(robinhood, stopped):
    trader, session = robinhood()
    out = trader.open_position("BTC", "LONG", 30)
    assert (out["status"], out["guard"]) == ("blocked", "kill_switch")
    assert _posts(session) == []
    assert trader.close_position("BTC")["status"] == "submitted"
    assert [p["side"] for p in _posts(session)] == ["sell"]


def test_robinhood_loss_is_reported_without_a_wallet(robinhood, switch, monkeypatch):
    trader, _ = robinhood(price="60000")
    monkeypatch.setattr(trader.risk_store, "average_cost", lambda *a, **k: 61000.0)
    trader.close_position("BTC")
    assert -700.0 < _daily(switch) < -400.0  # 0.5 BTC sold about $1,000 under cost


def test_robinhood_dry_run_is_not_counted(robinhood, switch, monkeypatch):
    trader, _ = robinhood(live=False)
    monkeypatch.setattr(trader.risk_store, "average_cost", lambda *a, **k: 61000.0)
    trader.close_position("BTC")
    assert _daily(switch) == 0.0


# ── Solana ─────────────────────────────────────────────────────────────────


def _swap(input_mint, output_mint, in_amount=25_000_000):
    from trading.solana.jupiter_client import JupiterClient, SwapOrder
    from trading.solana.wallet import SolanaWallet

    http = MagicMock()
    http.post.return_value.json.return_value = {"signature": "sig"}
    wallet = MagicMock(spec=SolanaWallet)
    wallet.address = "WALLET"
    order = SwapOrder(request_id="r", transaction="tx", input_mint=input_mint, output_mint=output_mint,
                      in_amount=in_amount, out_amount=1, raw={})
    return http, lambda: JupiterClient(client=http).execute_swap(order, wallet, verify=MagicMock())


def test_solana_buy_is_stopped_and_sell_is_not(stopped):
    from trading.solana.jupiter_client import SOL_MINT, USDC_MINT

    http, send = _swap(USDC_MINT, SOL_MINT)
    with pytest.raises(order_gate.OrderBlocked):
        send()
    http.post.assert_not_called()
    http, send = _swap(SOL_MINT, USDC_MINT)
    send()
    http.post.assert_called_once()


def test_solana_spend_is_counted(switch):
    from trading.solana.jupiter_client import SOL_MINT, USDC_MINT

    _swap(USDC_MINT, SOL_MINT)[1]()
    assert _daily(switch) == pytest.approx(-25.0)
    _swap(SOL_MINT, USDC_MINT)[1]()
    assert _daily(switch) == pytest.approx(-25.0)


# ── paper trades ───────────────────────────────────────────────────────────


def test_paper_trade_is_stopped_before_the_database(stopped):
    from trading.paper_engine import PaperTradingEngine

    paper = PaperTradingEngine.__new__(PaperTradingEngine)
    paper.engine = MagicMock()
    assert paper.open_trade("s", "SPY", "LONG", 100.0, 0.01) == -1
    paper.engine.begin.assert_not_called()


def test_signal_executor_names_the_kill_switch_as_the_reason(stopped, monkeypatch):
    from trading import signal_executor

    monkeypatch.setattr(signal_executor, "_get_open_gross_exposure", lambda _conn: 0.0)
    conn, paper = MagicMock(), MagicMock()
    conn.execute.return_value.fetchone.return_value = None
    trade_id, reason, _ = signal_executor._reserve_and_open_trade(
        conn, paper, strategy_id="s", ticker="SPY", direction="LONG", entry_price=1.0,
        position_size=0.01, signal_strength=1.0, hypothesis_id=None,
    )
    assert (trade_id, reason) == (-1, "kill_switch")
    paper.open_trade.assert_not_called()
