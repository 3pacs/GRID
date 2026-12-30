"""``GET /alerts`` and ``GET /chat/capability``: static SELECT, same fields as before.

Both used to build their column list with an f-string and zip it back onto the
rows. The statement is now one literal and the field names come from the row.
"""

from __future__ import annotations

import sys
from contextlib import contextmanager
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

try:
    import api.auth  # noqa: F401 — trigger real import if possible
except Exception:
    _auth_stub = ModuleType("api.auth")
    _auth_stub.require_auth = lambda: None  # type: ignore[attr-defined]
    _auth_stub.decode_token = lambda token: None  # type: ignore[attr-defined]
    sys.modules["api.auth"] = _auth_stub

from api.routers import chat, price_alerts

ALERT_FIELDS = ["id", "ticker", "direction", "threshold", "note", "active",
                "created_at", "triggered_at", "last_price", "price_at_create"]
REQUEST_FIELDS = ["id", "owner", "request_text", "want", "reason", "status",
                  "dad_wants_ping", "created_at", "built_at"]


class _Engine:
    """Answers any SELECT with one row whose fields are the selected columns."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, Any]] = []

    @contextmanager
    def connect(self):  # noqa: ANN201
        yield self

    def execute(self, statement: Any, params: Any = None) -> Any:
        sql = " ".join(str(statement).split())
        self.statements.append((sql, params))
        columns = sql.removeprefix("SELECT ").split(" FROM ")[0].split(", ")
        row = SimpleNamespace(_mapping={c: f"{c} value" for c in columns})
        return SimpleNamespace(fetchall=lambda: [row])


def test_list_alerts_returns_the_same_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = _Engine()
    monkeypatch.setattr(price_alerts, "get_db_engine", lambda: engine)
    monkeypatch.setattr(price_alerts, "ensure_alerts_table", lambda e: None)
    monkeypatch.setattr(price_alerts, "_user_id_from_token", lambda t: "someone")
    assert price_alerts.list_alerts(token="t") == {"alerts": [{f: f"{f} value" for f in ALERT_FIELDS}]}
    sql, params = engine.statements[-1]
    assert " FROM sd_price_alerts WHERE owner = :o " in sql and params == {"o": "someone"}


def test_list_capability_requests_returns_the_same_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = _Engine()
    monkeypatch.setattr(chat, "_get_db_engine", lambda: engine)
    monkeypatch.setattr(chat, "_ensure_capability_table", lambda e: None)
    got = chat.list_capability_requests(token="t")
    assert got == {"requests": [{f: f"{f} value" for f in REQUEST_FIELDS}]}
    assert engine.statements[-1][0].endswith("FROM sd_capability_requests ORDER BY created_at DESC LIMIT 200")
