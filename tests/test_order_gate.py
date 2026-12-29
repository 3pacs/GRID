"""Orders at every venue stop when the overall kill switch is on, and real losses reach it.

Fake brokers only: nothing here opens a network connection.
"""

from __future__ import annotations

import importlib
import json
import sys
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from oracle import risk
from oracle.order_book import OrderBook
from tests.kill_switch_fakes import FakeStore
from trading import order_gate
from trading.solana.jupiter_client import SOL_MINT, USDC_MINT, JupiterError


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


def _book(switch) -> OrderBook:
    return switch.order_book()


def _age(switch, minutes: int = 5) -> None:
    """Make every open order that much older."""
    for order in switch._store.row.order_book["orders"].values():
        order["at"] = (datetime.fromisoformat(order["at"]) - timedelta(minutes=minutes)).isoformat()


class HttpError(Exception):
    def __init__(self, code):
        super().__init__("secret text")
        self.status_code = code


# ── the gate itself ────────────────────────────────────────────────────────


def test_an_order_reserves_its_size_and_the_limit_counts_all_of_them(switch):
    order_gate.begin_order("a", "X", usd=30_000)
    with pytest.raises(order_gate.OrderBlocked, match="exposure"):
        order_gate.begin_order("b", "Y", usd=20_001)
    order_gate.begin_order("b", "Y", usd=20_000)
    assert _book(switch).exposure() == 50_000


def test_only_a_definite_refusal_frees_the_reservation(switch):
    assert order_gate.begin_order("a", "X", usd=100).failed(HttpError(400)) == "rejected"
    assert _book(switch).orders == {}
    for exc in (TimeoutError("secret"), HttpError(500), HttpError(429)):
        assert order_gate.begin_order("a", "X", usd=100).failed(exc) == "unknown"
        with pytest.raises(order_gate.OrderBlocked, match="not known") as blocked:
            order_gate.begin_order("b", "Y", usd=1)
        assert "secret" not in str(blocked.value)
        (order_id,) = _book(switch).orders
        switch.change_order_book(lambda b: b.settle(order_id, 0.0), reason="checked", market="a:X")
    order_gate.begin_order("b", "Y", usd=1)


def test_an_order_whose_result_was_never_written_down_stops_new_ones(switch):
    order_gate.begin_order("a", "X", usd=100)
    order_gate.begin_order("a", "Y", usd=100)  # a moment later: the first is still being sent
    _age(switch)
    with pytest.raises(order_gate.OrderBlocked, match="never recorded"):
        order_gate.begin_order("a", "Z", usd=100)


def test_new_positions_stop_and_exits_do_not(stopped):
    with pytest.raises(order_gate.OrderBlocked):
        order_gate.begin_order("a", "X", usd=100)
    assert order_gate.order_block_reason("paper")
    order_gate.begin_order("a", "X", reduce_only=True)
    order_gate.begin_order("a", "Y", sell_qty=2, held_qty=2)


def test_an_exit_while_the_state_is_away_leaves_a_stop_behind(switch):
    switch._store.down = True
    ticket = order_gate.begin_order("a", "X", sell_qty=1, held_qty=1)
    ticket.filled(1, 50.0, done=True)
    switch._store.down = False
    assert switch.is_halted and "exit" in switch.get_status()["halt_reason"]


@pytest.mark.parametrize("down", [False, True])
def test_a_sell_must_fit_in_what_the_venue_says_is_held(switch, down):
    switch._store.down = down
    for held in (None, 0.0, 1.9, float("nan")):
        with pytest.raises(order_gate.OrderBlocked):
            order_gate.begin_order("a", "X", sell_qty=2, held_qty=held)


def test_two_sells_at_once_cannot_both_use_the_same_holding(switch):
    order_gate.begin_order("a", "X", sell_qty=2, held_qty=3)
    with pytest.raises(order_gate.OrderBlocked, match="already being sold"):
        order_gate.begin_order("a", "X", sell_qty=2, held_qty=3)
    order_gate.begin_order("a", "X", sell_qty=1, held_qty=3)


@pytest.mark.parametrize("usd", [None, 0.0, -1.0, float("nan"), float("inf")])
def test_an_order_without_a_dollar_value_is_blocked(switch, usd):
    with pytest.raises(order_gate.OrderBlocked, match="no value"):
        order_gate.begin_order("a", "X", usd=usd)


def test_partial_fills_and_repeated_receipts_count_once(switch):
    buy = order_gate.begin_order("a", "X", usd=100)
    buy.filled(4, 36.0, done=False)
    buy.filled(4, 36.0, done=False)
    assert (_book(switch).exposure(), _daily(switch)) == (100.0, 0.0)
    buy.filled(10, 90.0, done=True)
    buy.filled(10, 90.0, done=True)
    assert _book(switch).holdings == {"a:X": {"qty": 10.0, "cost": 90.0}}

    sell = order_gate.begin_order("a", "X", sell_qty=10, held_qty=10)
    sell.filled(5, 40.0, done=False)
    sell.filled(5, 40.0, done=False)
    assert _daily(switch) == pytest.approx(-5.0)
    sell.filled(10, 80.0, done=True)
    assert _daily(switch) == pytest.approx(-10.0) and _book(switch).exposure() == 0


def test_a_cancelled_order_keeps_only_what_was_filled(switch):
    ticket = order_gate.begin_order("a", "X", usd=100)
    ticket.filled(1, 9.0, done=True)
    assert _book(switch).exposure() == 9.0


def test_a_sale_without_a_known_cost_stays_open_and_makes_nothing_up(switch):
    order_gate.begin_order("a", "X", sell_qty=1, held_qty=1).filled(1, 50.0, done=True)
    assert _daily(switch) == 0.0
    with pytest.raises(order_gate.OrderBlocked, match="no cost"):
        order_gate.begin_order("a", "Y", usd=1)


def test_losses_from_fills_reach_the_daily_limit(switch):
    order_gate.begin_order("a", "X", usd=6_000).filled(1, 6_000, done=True)
    order_gate.begin_order("a", "X", sell_qty=1, held_qty=1).filled(1, 500, done=True)
    with pytest.raises(order_gate.OrderBlocked, match="Daily loss"):
        order_gate.begin_order("a", "X", usd=1)


@pytest.mark.parametrize("step", [
    lambda t: t.filled(float("nan"), 1.0, done=True), lambda t: t.finished(float("inf"), qty=0, cost=0),
])
def test_a_result_that_cannot_be_counted_leaves_the_order_unresolved(switch, step):
    step(order_gate.begin_order("a", "X", usd=100))
    _age(switch)
    with pytest.raises(order_gate.OrderBlocked, match="never recorded"):
        order_gate.begin_order("a", "X", usd=1)


def test_a_step_never_raises(switch, monkeypatch):
    ticket = order_gate.begin_order("a", "X", usd=100)
    monkeypatch.setattr(order_gate, "get_global_circuit_breaker", MagicMock(side_effect=RuntimeError("boom")))
    ticket.filled(1, 1.0, done=True)
    assert ticket.failed(TimeoutError()) == "unknown"
    assert "RuntimeError" in order_gate.order_block_reason("paper")


def test_settle_command_counts_the_result(switch, capsys):
    from scripts import kill_switch

    order_gate.begin_order("a", "X", usd=100).filled(1, 100.0, done=True)
    args = ["--pnl", "-100", "--by", "anik", "--reason", "expired"]
    assert kill_switch.main(["settle", "nothing", *args]) == 2
    assert kill_switch.main(["settle", "a:X", *args]) == 0
    assert (_daily(switch), _book(switch).exposure()) == (-100.0, 0.0)


# ── Hyperliquid ────────────────────────────────────────────────────────────


def _hl_fill(tid, sz, pnl, start, side="A", oid=7):
    return {"tid": tid, "time": tid, "oid": oid, "sz": sz, "closedPnl": pnl, "fee": "0.5", "side": side,
            "startPosition": start}


@pytest.fixture()
def hyper(monkeypatch):
    """trading.hyperliquid on a fake SDK, holding ``size`` ETH from $100."""
    for name in ("eth_account", "hyperliquid", "hyperliquid.exchange", "hyperliquid.info", "hyperliquid.utils",
                 "hyperliquid.utils.constants"):
        monkeypatch.setitem(sys.modules, name, MagicMock())
    monkeypatch.delitem(sys.modules, "trading.hyperliquid", raising=False)
    module = importlib.import_module("trading.hyperliquid")
    monkeypatch.setattr(module, "time", SimpleNamespace(sleep=lambda _s: None))

    def make(testnet=False, size="2", after=None, fills=()):
        trader = module.HyperliquidTrader("key", testnet=testnet)
        trader.info, trader.exchange = MagicMock(), MagicMock()
        trader.info.all_mids.return_value = {"ETH": "100"}
        trader.info.user_fills.return_value = list(fills)

        def state(szi):
            rows = [{"position": {"coin": "ETH", "szi": szi, "entryPx": "100"}}] if float(szi) else []
            return {"marginSummary": {"accountValue": "1000"}, "assetPositions": rows}

        trader.info.user_state.side_effect = lambda _a: state(
            after if after is not None and trader.exchange.method_calls else size)
        done = {"status": "ok", "response": {"data": {"statuses": [{"filled": {"oid": 7, "totalSz": "2"}}]}}}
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


def test_hyperliquid_counts_the_venues_own_result_less_fees(hyper, switch):
    fills = [_hl_fill(1, "1", "-10", "2"), _hl_fill(2, "1", "-11", "1"), _hl_fill(3, "9", "500", "0", oid=6)]
    hyper(fills=fills, after="0").close_position("ETH")
    assert _daily(switch) == pytest.approx(-22.0) and _book(switch).exposure() == 0


def test_hyperliquid_open_records_the_position_it_leaves(hyper, switch):
    trader = hyper(size="0", after="0.5", fills=[_hl_fill(1, "0.5", "0", "0", side="B")])
    assert trader.open_position("ETH", "LONG", 50)["status"] == "filled"
    assert _book(switch).holdings == {"hyperliquid:ETH": {"qty": 0.5, "cost": 50.0}}


@pytest.mark.parametrize("fills", [[], [_hl_fill(1, "1", "-1", "2")]])
def test_hyperliquid_missing_fills_stay_unresolved_until_they_show_up(hyper, switch, fills):
    trader = hyper(fills=fills, after="0")
    trader.close_position("ETH")
    assert _daily(switch) == 0.0
    assert trader.open_position("ETH", "LONG", 50)["status"] == "blocked"
    trader.exchange.market_open.assert_not_called()
    trader.info.user_fills.return_value = [_hl_fill(1, "1", "-1", "2"), _hl_fill(2, "1", "-1", "1")]
    trader.exchange.market_open.return_value = {"status": "ok", "response": {"data": {"statuses": [{"error": "x"}]}}}
    trader.open_position("ETH", "LONG", 50)
    trader.exchange.market_open.assert_called_once()
    assert _daily(switch) == pytest.approx(-3.0)


def test_hyperliquid_refused_and_timed_out_orders(hyper, switch):
    trader = hyper(size="0")
    trader.exchange.market_open.return_value = {"status": "ok", "response": {"data": {"statuses": [{"error": "margin"}]}}}
    assert trader.open_position("ETH", "LONG", 50)["status"] == "rejected"
    assert _book(switch).orders == {}
    trader.exchange.market_open.side_effect = TimeoutError()
    assert trader.open_position("ETH", "LONG", 50)["status"] == "unknown"
    assert _book(switch).unresolved()


def test_hyperliquid_testnet_risks_nothing(hyper, switch):
    trader = hyper(testnet=True)
    trader.open_position("ETH", "LONG", 50)
    trader.close_position("ETH")
    assert _daily(switch) == 0.0 and _book(switch).exposure() == 0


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
    trader._client.get_balance_allowance.return_value = {"balance": "20000000"}
    trader._client.post_order.return_value = {"success": True, "orderID": "p1"}
    trader._client.get_order.return_value = _poly("20", "MATCHED")
    return trader


def _poly(matched, status):
    return {"size_matched": matched, "original_size": "20", "price": "0.5", "status": status}


@pytest.fixture()
def kalshi():
    from trading.prediction_markets import KalshiTrader

    trader = KalshiTrader.__new__(KalshiTrader)
    trader._http = MagicMock()
    trader._headers = lambda: {}
    trader._http.get.return_value.json.return_value = {"market_positions": [{"ticker": "T", "position": 10}]}
    trader._http.post.return_value.json.return_value = {"order": _kalshi_order()}
    return trader


def _kalshi_order(status="executed", count="10.00", cost="5.00"):
    return {"order_id": "k1", "status": status, "fill_count_fp": count, "taker_fill_cost_dollars": cost,
            "maker_fill_cost_dollars": "0", "taker_fees_dollars": "0.18", "maker_fees_dollars": "0",
            "yes_price_dollars": "0.5000"}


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


def test_prediction_market_buys_are_stopped_and_covered_sells_are_not(polymarket, kalshi, pmxt_trader, stopped):
    assert polymarket.buy("cid", "Yes", 10)["status"] == "blocked"
    assert kalshi.buy("T", "yes", 10, 50)["status"] == "blocked"
    assert pmxt_trader.buy("E", "Yes", 10)["status"] == "blocked"
    assert pmxt_trader.sell("E", "Yes", 10)["status"] == "blocked", "what is held there is not known"
    polymarket._client.post_order.assert_not_called()
    kalshi._http.post.assert_not_called()
    pmxt_trader.sdk.create_order.assert_not_called()
    assert polymarket.sell("cid", "Yes", 20)["status"] == "submitted"
    assert kalshi.sell("T", 10, 50)["status"] == "submitted"


def test_selling_more_than_is_held_is_refused(polymarket, kalshi, switch):
    assert polymarket.sell("cid", "Yes", 21)["status"] == "blocked"
    assert kalshi.sell("T", 11, 50)["status"] == "blocked"
    polymarket._client.post_order.assert_not_called()
    kalshi._http.post.assert_not_called()


def test_polymarket_resting_order_is_reserved_then_taken_over(polymarket, switch):
    polymarket._client.get_order.return_value = _poly("0", "LIVE")
    assert polymarket.buy("cid", "Yes", 10)["status"] == "submitted"
    assert (_book(switch).exposure(), _daily(switch), _book(switch).holdings) == (10.0, 0.0, {})
    polymarket._client.get_order.return_value = _poly("8", "CANCELED")
    polymarket.buy("cid", "Yes", 10)
    assert _book(switch).holdings["polymarket:cid"] == {"qty": 16.0, "cost": 8.0}
    assert _daily(switch) == 0.0


def test_polymarket_refusal_and_timeout(polymarket, switch):
    polymarket._client.post_order.return_value = {"success": False, "errorMsg": "no"}
    assert polymarket.buy("cid", "Yes", 10)["status"] == "rejected"
    assert _book(switch).orders == {}
    polymarket._client.post_order.side_effect = TimeoutError()
    assert polymarket.buy("cid", "Yes", 10)["status"] == "unknown"
    assert _book(switch).unresolved()


def test_kalshi_counts_fills_and_fees_only(kalshi, switch):
    kalshi.buy("T", "yes", 10, 50)
    assert _book(switch).holdings == {"kalshi:T:yes": {"qty": 10.0, "cost": pytest.approx(5.18)}}
    assert _daily(switch) == 0.0
    kalshi._http.post.return_value.json.return_value = {"order": _kalshi_order()}
    kalshi.sell("T", 10, 40)
    assert _daily(switch) == pytest.approx(4.0 - 0.18 - 5.18)


def test_kalshi_answer_without_fills_stays_unresolved_until_looked_up(kalshi, switch):
    kalshi._http.post.return_value.json.return_value = {"order": {"order_id": "k1", "status": "executed"}}
    kalshi.buy("T", "yes", 10, 50)
    assert _book(switch).unresolved()
    kalshi._http.get.return_value.json.return_value = {"order": _kalshi_order(status="canceled", count="0", cost="0")}
    kalshi._http.post.return_value.json.return_value = {"order": _kalshi_order()}
    assert kalshi.buy("T", "yes", 10, 50)["status"] == "submitted"
    assert _book(switch).orders == {}


def test_pmxt_stays_reserved_and_a_sale_waits_for_a_person(pmxt_trader, switch):
    pmxt_trader.buy("E", "Yes", 7)
    assert (_book(switch).exposure(), _daily(switch)) == (7.0, 0.0)
    pmxt_trader.sell("E", "Yes", 7)
    assert pmxt_trader.buy("E", "Yes", 7)["status"] == "blocked"


# ── Robinhood ──────────────────────────────────────────────────────────────


@pytest.fixture()
def robinhood():
    pytest.importorskip("cryptography")
    from tests.test_robinhood import FakeSession, _routes, _trader
    from trading.robinhood import PATH_ORDERS

    def make(live=True, answer=None, listed=()):
        routes = _routes()
        if answer is not None:
            routes[("POST", PATH_ORDERS)] = lambda _q, body: {**json.loads(body), "id": "o-new", **answer}
        routes[("GET", PATH_ORDERS)] = {"results": listed}
        session = FakeSession(routes)
        return _trader(live=live, session=session), session

    return make


FILLED = {"state": "filled", "filled_asset_quantity": "0.000499", "average_price": "60060"}


def _posts(session) -> list[dict]:
    return [json.loads(c["data"]) for c in session.calls if c["method"] == "POST"]


def test_robinhood_buy_is_stopped_and_close_is_not(robinhood, stopped):
    trader, session = robinhood()
    out = trader.open_position("BTC", "LONG", 30)
    assert (out["status"], out["guard"]) == ("blocked", "kill_switch")
    assert _posts(session) == []
    assert trader.close_position("BTC")["status"] == "submitted"
    assert [p["side"] for p in _posts(session)] == ["sell"]


def test_robinhood_submitted_is_not_filled(robinhood, switch):
    listed: list[dict] = []
    trader, _ = robinhood(answer={"state": "open", "average_price": None}, listed=listed)
    trader.open_position("BTC", "LONG", 30, "buy-1")
    book = _book(switch)
    assert book.holdings == {} and 30.0 < book.exposure() < 30.2, "reserved at the limit price"

    listed.append({"client_order_id": "buy-1", "created_at": None, **FILLED})
    trader.open_position("BTC", "LONG", 30, "buy-2")
    assert _book(switch).holdings["robinhood:BTC-USD"]["cost"] == pytest.approx(0.000499 * 60060)


def test_robinhood_sale_counts_the_real_fill(robinhood, switch):
    trader, _ = robinhood(answer=FILLED)
    trader.open_position("BTC", "LONG", 30)
    trader, _ = robinhood(answer={**FILLED, "average_price": "50060"})
    trader.open_position("BTC", "SHORT", 30)
    assert _daily(switch) == pytest.approx(-4.99, rel=0.01)


def test_robinhood_timeout_is_unknown_and_its_key_is_not_sent_again(robinhood, switch):
    trader, session = robinhood()
    send = session.request

    def request(method, *a, **k):
        if method == "POST":
            raise TimeoutError
        return send(method, *a, **k)

    session.request = request
    assert trader.open_position("BTC", "LONG", 30, "k")["status"] == "unknown"
    assert _book(switch).unresolved()
    session.request = send
    assert trader.open_position("BTC", "LONG", 30, "k")["status"] == "duplicate"
    assert _posts(session) == []


def test_robinhood_dry_run_reserves_nothing(robinhood, switch):
    trader, _ = robinhood(live=False)
    trader.open_position("BTC", "LONG", 30)
    trader.close_position("BTC")
    assert _daily(switch) == 0.0 and _book(switch).exposure() == 0


# ── Solana ─────────────────────────────────────────────────────────────────


def _swap(input_mint, output_mint, in_amount=25_000_000, held=25_000_000, answer=None):
    from trading.solana.jupiter_client import JupiterClient, SwapOrder
    from trading.solana.wallet import SolanaWallet

    http = MagicMock()
    http.get.return_value.json.return_value = {"sol": {"amount": held}, "tokens": {}}
    if isinstance(answer, Exception):
        http.post.side_effect = answer
    http.post.return_value.json.return_value = answer or {
        "status": "Success", "code": 0, "signature": "sig", "inputAmountResult": str(in_amount),
        "outputAmountResult": "20000000",
    }
    wallet = MagicMock(spec=SolanaWallet)
    wallet.address = "WALLET"
    order = SwapOrder(request_id="r", transaction="tx", input_mint=input_mint, output_mint=output_mint,
                      in_amount=in_amount, out_amount=1, raw={})
    return http, lambda: JupiterClient(client=http).execute_swap(order, wallet, verify=MagicMock())


def test_solana_buy_is_stopped_and_covered_sell_is_not(stopped):
    http, send = _swap(USDC_MINT, SOL_MINT)
    with pytest.raises(order_gate.OrderBlocked):
        send()
    http.post.assert_not_called()
    http, send = _swap(SOL_MINT, USDC_MINT)
    send()
    http.post.assert_called_once()


def test_solana_swap_without_a_dollar_side_and_oversell_are_refused(switch):
    for args in ((SOL_MINT, "OTHER"), ("OTHER", USDC_MINT)):
        http, send = _swap(*args)
        with pytest.raises(order_gate.OrderBlocked):
            send()
        http.post.assert_not_called()


def test_solana_counts_what_went_in_and_came_out(switch):
    _swap(USDC_MINT, SOL_MINT)[1]()
    assert _book(switch).holdings == {f"solana:{SOL_MINT}": {"qty": 2e7, "cost": 25.0}}
    _swap(SOL_MINT, USDC_MINT, in_amount=20_000_000)[1]()
    assert _daily(switch) == pytest.approx(-5.0) and _book(switch).exposure() == 0


@pytest.mark.parametrize("answer, open_orders", [
    ({"status": "Failed", "code": -2}, 0),
    ({"status": "Failed", "code": -1006, "signature": "s"}, 1),
    ({"signature": "s"}, 1),
])
def test_solana_failed_answers(switch, answer, open_orders):
    _swap(USDC_MINT, SOL_MINT, answer=answer)[1]()
    assert len(_book(switch).orders) == open_orders and bool(_book(switch).unresolved()) == bool(open_orders)


def test_solana_timeout_is_unknown(switch):
    import httpx

    with pytest.raises(JupiterError, match="unknown"):
        _swap(USDC_MINT, SOL_MINT, answer=httpx.ReadTimeout("t"))[1]()
    assert _book(switch).unresolved()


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
