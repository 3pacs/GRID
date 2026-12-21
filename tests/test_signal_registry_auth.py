"""Every api/routers/signal_registry.py route requires a signed-in user.

The two POSTs already did; the five GETs now use the same ``require_auth``
dependency. The route sweep covers any endpoint added to the router later.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.auth import create_token
from api.routers import signal_registry as registry_router

GET_PATHS = [
    "/api/v1/signals/registry",
    "/api/v1/signals/registry/stats",
    "/api/v1/signals/registry/ticker/SPY",
    "/api/v1/oracle/factory",
    "/api/v1/oracle/factory/test-model",
]


@pytest.fixture
def client(monkeypatch) -> TestClient:
    """The real routes + require_auth, with the registry and factory stubbed."""
    monkeypatch.setenv("GRID_JWT_SECRET", "signal-registry-test-secret")
    monkeypatch.setattr(registry_router, "get_db_engine", lambda: None)

    from intelligence.signal_registry import SignalRegistry
    from oracle import model_factory

    monkeypatch.setattr(SignalRegistry, "query", lambda *a, **k: [])
    monkeypatch.setattr(SignalRegistry, "query_for_ticker", lambda *a, **k: [])
    monkeypatch.setattr(SignalRegistry, "get_signal_count", lambda *a, **k: {})

    spec = SimpleNamespace(
        name="test-model", version="1", description="", signal_sources=[], signal_filters={},
        weight_config=SimpleNamespace(
            mode="equal", trust_decay_half_life_days=1, min_weight=0.0, max_weight=1.0),
        prediction_type="direction", target_horizon_days=1, min_signals=1, active=True,
        created_by="test", parent_model=None,
    )
    monkeypatch.setattr(model_factory, "ModelFactory", lambda engine: SimpleNamespace(
        list_active_models=lambda: [spec],
        get_model_spec=lambda name: spec,
        get_signals_for_model=lambda name, as_of: [],
    ))

    app = FastAPI()
    app.include_router(registry_router.router)
    return TestClient(app)


@pytest.mark.parametrize("path", GET_PATHS)
def test_get_without_a_token_is_401(client, path) -> None:
    assert client.get(path).status_code == 401


@pytest.mark.parametrize("path", GET_PATHS)
def test_get_with_any_signed_in_user_is_200(client, path) -> None:
    token = create_token(role="contributor", username="reader", expires_hours=1)
    resp = client.get(path, headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 200, resp.text


def test_every_route_on_the_router_requires_auth(client) -> None:
    for route in registry_router.router.routes:
        for method in route.methods:
            path = route.path.format(ticker="SPY", model_name="test-model")
            resp = client.request(method, path, json={"ticker": "SPY"})
            assert resp.status_code == 401, (method, route.path)
