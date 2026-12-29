"""Every function that sends an order asks the overall kill switch first.

This reads the source of the whole repository. It looks for the calls,
endpoints and SQL that place orders. A function that holds one must call
``begin_order``, or ``order_block_reason`` when no money is at risk
(``trading/order_gate.py``), before it. A new order path
without that call fails here, and so does a new file that imports a broker SDK.
"""

from __future__ import annotations

import ast
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
GATES = ("order_block_reason", "begin_order")

# Method names that place an order in the SDKs GRID uses or could add.
SEND_CALLS = {
    "market_open", "market_close", "bulk_orders", "post_order", "post_orders",
    "create_and_post_order", "create_order", "create_market_order", "create_limit_order",
    "place_order", "placeOrder", "submit_order", "order_send", "limit_order", "market_order",
    "order_market_buy", "order_market_sell", "order_limit_buy", "order_limit_sell",
    "execute_swap", "send_transaction", "send_raw_transaction",
}
# Endpoints and SQL that place an order.
SEND_TEXT = re.compile(
    r"/orders?/?$|ultra/v1/execute|swap/v\d/swap|\bsendTransaction\b"
    r"|api\.hyperliquid\S*/exchange|insert\s+into\s+paper_trades\b",
    re.IGNORECASE,
)
BROKER_SDKS = {
    "alpaca", "alpaca_trade_api", "binance", "ccxt", "coinbase", "hyperliquid", "ib_insync", "ib_async",
    "ibapi", "krakenex", "pmxt", "py_clob_client", "robin_stocks", "tastytrade", "tradier",
}

# Matches that place nothing, or whose order is checked one call deeper: file::function::match, and why.
NOT_AN_ORDER = {
    "trading/prediction_markets.py::PolymarketTrader.buy::create_order":
        "py_clob_client signs here; _send sends, after begin_order",
    "trading/prediction_markets.py::PolymarketTrader.sell::create_order":
        "py_clob_client signs here; _send sends, after begin_order",
    "trading/robinhood.py::RobinhoodCryptoTrader.get_orders::PATH_ORDERS": "GET: lists orders",
    "trading/robinhood.py::RobinhoodCryptoTrader.cancel_order::PATH_ORDERS": "cancels an order",
    "trading/robinhood.py::RobinhoodCryptoTrader.reconcile_stale_orders::PATH_ORDERS": "GET: lists orders",
    "trading/robinhood.py::RobinhoodCryptoTrader._settle_earlier::PATH_ORDERS": "GET: lists orders",
    "trading/prediction_markets.py::KalshiTrader._settle_earlier::/orders/": "GET: reads one order",
    "trading/solana/jupiter_client.py::JupiterClient.get_order::_ULTRA_ORDER_URL":
        "GET: a quote with an unsigned transaction",
    "trading/solana/executor.py::PaperSolanaExecutor._execute_live::execute_swap":
        "JupiterClient.execute_swap checks right before it sends",
}
# Files that import a broker or exchange SDK. The last two only read markets.
SDK_FILES = {
    "trading/hyperliquid.py": {"hyperliquid"},
    "trading/prediction_markets.py": {"py_clob_client"},
    "trading/prediction_pmxt.py": {"pmxt"},
    "ingestion/altdata/prediction_pmxt.py": {"pmxt"},
    "physics/dealer_flow/adapters/deribit.py": {"ccxt"},
}


def _source_files() -> list[str]:
    listed = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "*.py"],
        cwd=ROOT, capture_output=True, text=True, check=True,
    ).stdout.split("\n")
    return [f for f in listed if f and "tests" not in Path(f).parts and (ROOT / f).is_file()]


def _call_name(node: ast.Call) -> str:
    return node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")


def _docstrings(tree: ast.AST) -> set[int]:
    return {
        id(node.value) for node in ast.walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)
    }


def _send_match(node: ast.AST, skip: set[int], endpoint_names: set[str]) -> str | None:
    """What makes this node an order, or ``None``."""
    if isinstance(node, ast.Call):
        name = _call_name(node)
        if name in SEND_CALLS:
            return name
        # The Hyperliquid SDK's plain ``exchange.order(...)``.
        if name == "order" and isinstance(node.func, ast.Attribute):
            receiver = ast.unparse(node.func.value).lower()
            return name if receiver.endswith(("exchange", "client", "broker")) else None
        return None
    if isinstance(node, ast.Constant):
        if isinstance(node.value, str) and id(node) not in skip:
            match = SEND_TEXT.search(node.value.strip())
            return match.group(0) if match else None
        return None
    if isinstance(node, (ast.Name, ast.Attribute)) and isinstance(node.ctx, ast.Load):
        name = node.id if isinstance(node, ast.Name) else node.attr
        return name if name in endpoint_names else None
    return None


def _endpoint_names(tree: ast.AST) -> set[str]:
    """Names assigned an order endpoint, such as ``PATH_ORDERS``."""
    names = set()
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Assign, ast.AnnAssign)) or not isinstance(node.value, (ast.Constant, ast.JoinedStr)):
            continue
        texts = [n.value.strip() for n in ast.walk(node.value) if isinstance(n, ast.Constant) and isinstance(n.value, str)]
        if any(SEND_TEXT.search(t) for t in texts):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names |= {t.id for t in targets if isinstance(t, ast.Name)}
    return names


def _own_nodes(function: ast.AST) -> list[ast.AST]:
    """The nodes of a function's body, without decorators and without nested functions."""
    found, queue = [], list(getattr(function, "body", []))
    while queue:
        node = queue.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        found.append(node)
        queue.extend(ast.iter_child_nodes(node))
    return found


def _gate_lines(nodes: list[ast.AST]) -> list[int]:
    """Lines of gate calls whose answer is used. A ticket nobody keeps cannot record what the venue said."""
    ignored = {id(n.value) for n in nodes if isinstance(n, ast.Expr)}
    return [n.lineno for n in nodes if isinstance(n, ast.Call) and _call_name(n) in GATES and id(n) not in ignored]


def ungated_sends(tree: ast.AST) -> dict[str, int]:
    """Orders sent without asking the switch first, as ``function::match`` and the line."""
    skip = _docstrings(tree)
    endpoints = _endpoint_names(tree)
    scopes: list[tuple[str, ast.AST]] = []

    def visit(node: ast.AST, prefix: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                name = f"{prefix}{child.name}"
                if not isinstance(child, ast.ClassDef):
                    scopes.append((name, child))
                visit(child, f"{name}.")
            else:
                visit(child, prefix)

    visit(tree, "")
    found: dict[str, int] = {}
    for name, scope in scopes:
        nodes = _own_nodes(scope)
        gates = _gate_lines(nodes)
        sends = [(n.lineno, match) for n in nodes if (match := _send_match(n, skip, endpoints))]
        for line, match in sorted(sends):
            # Any check above the send in the same function counts.
            if not any(gate <= line for gate in gates):
                found.setdefault(f"{name}::{match}", line)
    # Code outside any function is a script body. Strings there are only names for later.
    for node in _own_nodes(tree):
        if isinstance(node, ast.Call) and (match := _send_match(node, skip, endpoints)):
            found.setdefault(f"<module>::{match}", node.lineno)
    return found


def _broker_imports(tree: ast.AST) -> set[str]:
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            names.add((node.module or "").split(".")[0])
    return names & BROKER_SDKS


# Parsing every file is slow, so only files that hold one of these words are parsed.
_WORTH_PARSING = re.compile("|".join([*map(re.escape, sorted(SEND_CALLS | BROKER_SDKS)), r"\.order\(", r"/orders?\b",
                                      "ultra/v1", r"swap/v\d", "sendTransaction", "/exchange", "paper_trades"]),
                            re.IGNORECASE)


@pytest.fixture(scope="module")
def trees() -> dict[str, ast.AST]:
    parsed = {}
    for name in _source_files():
        source = (ROOT / name).read_text(encoding="utf-8")
        if _WORTH_PARSING.search(source):
            parsed[name] = ast.parse(source)
    return parsed


def test_every_order_path_asks_the_kill_switch_first(trees):
    found = {f"{name}::{where}": line for name, tree in trees.items() for where, line in ungated_sends(tree).items()}
    new = {where: line for where, line in found.items() if where not in NOT_AN_ORDER}
    assert not new, (
        "These functions place an order without calling trading.order_gate.begin_order right before it. "
        f"Add the check, or list the match in NOT_AN_ORDER with the reason it places nothing: {new}"
    )
    assert not set(NOT_AN_ORDER) - set(found), "NOT_AN_ORDER lists matches that are gone: remove them"


def test_broker_sdks_are_imported_only_where_the_paths_were_reviewed(trees):
    found = {name: sdks for name, tree in trees.items() if (sdks := _broker_imports(tree))}
    assert found == SDK_FILES, "A broker SDK is imported in a new place: check its orders, then list the file here"


@pytest.mark.parametrize("body", [
    "self.exchange.market_open('BTC', True, 1)",
    "self.exchange.order('BTC', True, 1, 100, {})",
    "client.post_order(signed)",
    "http.post('/portfolio/orders', json=order)",
    "http.post(f'{BASE}/v2/orders', json=order)",
    "http.post(ORDERS_URL, json=order)",
    "http.post(MADE_URL, json=order)",
    "conn.execute(text('INSERT INTO paper_trades (ticker) VALUES (:t)'))",
    # Asked, but the answer is thrown away.
    "order_block_reason('x')\n    client.post_order(signed)",
    "begin_order('x', 'm', usd=1)\n    client.post_order(signed)",
    # Asked too late.
    "client.post_order(signed)\n    blocked = order_block_reason('x')",
    # Asked in a nested function that may never run.
    "def ask():\n        return order_block_reason('x')\n    client.post_order(signed)",
])
def test_an_order_path_without_the_check_is_caught(body):
    source = f"ORDERS_URL = 'https://x.test/orders'\nMADE_URL = f'{{BASE}}/orders/'\ndef send():\n    {body}\n"
    assert _WORTH_PARSING.search(source)
    assert len(ungated_sends(ast.parse(source))) == 1


@pytest.mark.parametrize("body", [
    "blocked = order_block_reason('x')\n    if blocked:\n        return\n    client.post_order(signed)",
    "ticket = begin_order('x', 'm', usd=1)\n    client.post_order(signed)",
])
def test_an_order_path_with_the_check_passes(body):
    assert ungated_sends(ast.parse(f"def send():\n    {body}\n")) == {}
