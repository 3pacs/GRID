"""Who may call each AstroGrid route on the main GRID API.

Every route under ``/api/v1/astrogrid`` takes ``Depends(require_auth)`` except
the ones listed in ``ASTROGRID_PUBLIC_ROUTES``. The owner decided on 2026-12-17
that ``POST /guru/ask`` and ``GET /predictions/latest`` stay public, because the
public AstroGrid site calls them without credentials, and that
``GET /postmortems``, which had no caller, takes the same dependency as its
siblings. ``GET /insights`` was public before that decision and is unchanged.

The inventory test reads the mounted app, so a new AstroGrid route cannot be
added without either the dependency or an entry (and a reason) here.
Offline: FastAPI TestClient, mocked store and insight feed.
"""

from __future__ import annotations

import os
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

os.environ.setdefault("ENVIRONMENT", "development")
os.environ.setdefault("GRID_JWT_SECRET", "test-secret-key-for-testing-only")
os.environ.setdefault("GRID_JWT_EXPIRE_HOURS", "1")

from passlib.context import CryptContext

_pwd_ctx = CryptContext(schemes=["bcrypt"], deprecated="auto")
_TEST_PASSWORD = "testpassword123"
_TEST_HASH = _pwd_ctx.hash(_TEST_PASSWORD)
os.environ.setdefault("GRID_MASTER_PASSWORD_HASH", _TEST_HASH)

from fastapi.routing import iter_route_contexts

from api.auth import create_token, require_auth
from api.main import app

client = TestClient(app)

ASTROGRID_PREFIX = "/api/v1/astrogrid"

# method, path -> why it carries no require_auth
ASTROGRID_PUBLIC_ROUTES: dict[tuple[str, str], str] = {
    ("POST", "/api/v1/astrogrid/guru/ask"): (
        "owner decision 2026-12-17: the public AstroGrid site asks without credentials"),
    ("GET", "/api/v1/astrogrid/predictions/latest"): (
        "owner decision 2026-12-17: the public AstroGrid site reads the feed without credentials"),
    ("GET", "/api/v1/astrogrid/insights"): (
        "public since it was added: the public AstroGrid site loads the evidence cards; "
        "not part of the 2026-12-17 decision, access unchanged"),
}


def _auth_header() -> dict[str, str]:
    token = create_token(expires_hours=1)
    return {"Authorization": f"Bearer {token}"}


def _astrogrid_routes() -> dict[tuple[str, str], object]:
    """Every route the mounted app serves under the AstroGrid prefix, sub-routers included.

    ``iter_route_contexts`` rather than ``app.routes``: since FastAPI 0.137 an
    included router is one opaque entry there (see ``tests/test_api.py``). The
    walk covers the whole app, so a second router mounted under the prefix is
    held to the same rule.
    """
    return {
        (method, ctx.path): ctx
        for ctx in iter_route_contexts(app.routes)
        if (ctx.path or "").startswith(ASTROGRID_PREFIX + "/") and ctx.methods
        for method in ctx.methods
    }


def _dependency_calls(dependant: object) -> set[object]:
    calls: set[object] = set()
    for dep in dependant.dependencies:
        calls.add(dep.call)
        calls |= _dependency_calls(dep)
    return calls


def _requires_auth(ctx: object) -> bool:
    # The context's dependant, not the route's own: it carries dependencies
    # added by include_router(..., dependencies=[...]) as well.
    return require_auth in _dependency_calls(ctx.dependant)


def test_only_the_listed_astrogrid_routes_are_public() -> None:
    routes = _astrogrid_routes()
    # The router is mounted and the walk sees it: without this an empty walk would pass.
    assert ("GET", "/api/v1/astrogrid/postmortems") in routes
    assert len(routes) > len(ASTROGRID_PUBLIC_ROUTES)

    without_auth = {key for key, route in routes.items() if not _requires_auth(route)}
    unlisted = sorted(without_auth - set(ASTROGRID_PUBLIC_ROUTES))
    assert not unlisted, (
        f"AstroGrid routes without Depends(require_auth): {unlisted}. Add "
        "`_token: str = Depends(require_auth)` like the sibling routes. A route is public "
        "only by the owner's decision, recorded in ASTROGRID_PUBLIC_ROUTES with its reason."
    )
    stale = sorted(set(ASTROGRID_PUBLIC_ROUTES) - without_auth)
    assert not stale, f"Listed as public but now gated or gone; update the list: {stale}"
    assert all(why for why in ASTROGRID_PUBLIC_ROUTES.values())


@patch("api.routers.astrogrid_predictions.get_astrogrid_store")
def test_postmortems_refuses_a_request_without_credentials(mock_store_factory) -> None:
    response = client.get("/api/v1/astrogrid/postmortems")
    assert response.status_code == 401
    assert "postmortems" not in response.text
    mock_store_factory.assert_not_called()  # refused before the store is read


@patch("api.routers.astrogrid_predictions.get_astrogrid_store")
def test_postmortems_refuses_an_invalid_token(mock_store_factory) -> None:
    response = client.get(
        "/api/v1/astrogrid/postmortems", headers={"Authorization": "Bearer not-a-token"})
    assert response.status_code == 401
    mock_store_factory.assert_not_called()


@patch("api.routers.astrogrid_predictions.get_astrogrid_store")
def test_postmortems_answers_a_valid_token(mock_store_factory) -> None:
    mock_store = MagicMock()
    mock_store.list_postmortems.return_value = [{"prediction_id": "pred-1"}]
    mock_store_factory.return_value = mock_store

    response = client.get(
        "/api/v1/astrogrid/postmortems", params={"limit": 5, "offset": 2}, headers=_auth_header())
    assert response.status_code == 200
    assert response.json() == {"postmortems": [{"prediction_id": "pred-1"}], "limit": 5, "offset": 2}
    mock_store.list_postmortems.assert_called_once_with(limit=5, offset=2)


@patch("oracle.astrogrid_insights.public_insights")
@patch("api.routers.astrogrid_predictions.get_db_engine")
def test_guru_ask_stays_reachable_without_credentials(mock_engine, mock_feed) -> None:
    mock_feed.return_value = {"items": []}
    response = client.post(
        "/api/v1/astrogrid/guru/ask", json={"question": "What crypto should I buy right now?"})
    assert response.status_code == 200
    data = response.json()
    assert data["prediction"] is None
    assert data["persistence_status"] == "not_attempted"


@patch("api.routers.astrogrid_predictions.get_astrogrid_store")
def test_latest_predictions_stays_reachable_without_credentials(mock_store_factory) -> None:
    mock_store = MagicMock()
    mock_store.list_predictions.return_value = [{"prediction_id": "pred-1"}]
    mock_store_factory.return_value = mock_store

    response = client.get("/api/v1/astrogrid/predictions/latest")
    assert response.status_code == 200
    assert response.json()["predictions"] == [{"prediction_id": "pred-1"}]


@pytest.mark.parametrize("key", sorted(ASTROGRID_PUBLIC_ROUTES), ids=lambda k: f"{k[0]} {k[1]}")
def test_public_routes_do_not_ask_for_a_token(key) -> None:
    assert not _requires_auth(_astrogrid_routes()[key])
