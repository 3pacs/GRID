"""Who may call ``/postmortems`` on the standalone AstroGrid app (``astrogrid_api/``).

The standalone app keeps its own copy of the AstroGrid routers and serves the
same ``GET /api/v1/astrogrid/postmortems`` route as the main GRID API. The
owner decided on 2026-12-17 that this route, which had no caller, takes
``Depends(require_auth)``; that covers this copy too. The main API's rules are
in ``tests/test_astrogrid_route_access.py``.

Nothing else about this app's access was decided. The inventory below records
which of its other AstroGrid routes answer without a token today, so that a
new one cannot appear unnoticed. It is a record of the current state, not an
approval of it.
Offline: FastAPI TestClient, mocked store.
"""

from __future__ import annotations

import os
from unittest.mock import MagicMock, patch

from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient

os.environ.setdefault("ENVIRONMENT", "development")
os.environ.setdefault("GRID_JWT_SECRET", "test-secret-key-for-testing-only")
os.environ.setdefault("GRID_JWT_EXPIRE_HOURS", "1")

from astrogrid_api.auth import create_token, require_auth
from astrogrid_api.main import app

client = TestClient(app)

ASTROGRID_PREFIX = "/api/v1/astrogrid"
POSTMORTEMS = "/api/v1/astrogrid/postmortems"

# CURRENT STATE, NOT A DECISION. These standalone-app routes carry no
# require_auth today. The 2026-12-17 decision covered /postmortems only and
# did not review this list. An entry here approves nothing: it only makes the
# test fail when the set changes, so a change is seen and looked at.
STANDALONE_UNAUTHENTICATED_TODAY: frozenset[tuple[str, str]] = frozenset({
    ("GET", "/api/v1/astrogrid/health"),
    ("GET", "/api/v1/astrogrid/ready"),
    ("GET", "/api/v1/astrogrid/overview"),
    ("GET", "/api/v1/astrogrid/snapshot"),
    ("POST", "/api/v1/astrogrid/guru/ask"),
    ("GET", "/api/v1/astrogrid/insights"),
    ("GET", "/api/v1/astrogrid/predictions/latest"),
    ("GET", "/api/v1/astrogrid/weights/current"),
    ("GET", "/api/v1/astrogrid/review/latest"),
    ("GET", "/api/v1/astrogrid/predictions/{prediction_id}"),
})


def _auth_header() -> dict[str, str]:
    token = create_token(expires_hours=1)
    return {"Authorization": f"Bearer {token}"}


def _astrogrid_routes() -> dict[tuple[str, str], object]:
    """Every route the standalone app serves under the AstroGrid prefix, sub-routers included."""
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
    return require_auth in _dependency_calls(ctx.dependant)


@patch("astrogrid_api.astrogrid_predictions.get_astrogrid_store")
def test_standalone_postmortems_refuses_a_request_without_credentials(mock_store_factory) -> None:
    response = client.get(POSTMORTEMS)
    assert response.status_code == 401
    assert "postmortems" not in response.text
    mock_store_factory.assert_not_called()  # refused before the store is read


@patch("astrogrid_api.astrogrid_predictions.get_astrogrid_store")
def test_standalone_postmortems_refuses_an_invalid_token(mock_store_factory) -> None:
    in_header = client.get(POSTMORTEMS, headers={"Authorization": "Bearer not-a-token"})
    assert in_header.status_code == 401
    # This app's require_auth also reads ?token=; a bad one there is refused the same way.
    in_query = client.get(POSTMORTEMS, params={"token": "not-a-token"})
    assert in_query.status_code == 401
    mock_store_factory.assert_not_called()


@patch("astrogrid_api.astrogrid_predictions.get_astrogrid_store")
def test_standalone_postmortems_answers_a_valid_token(mock_store_factory) -> None:
    mock_store = MagicMock()
    mock_store.list_postmortems.return_value = [{"prediction_id": "pred-1"}]
    mock_store_factory.return_value = mock_store

    response = client.get(POSTMORTEMS, params={"limit": 5, "offset": 2}, headers=_auth_header())
    assert response.status_code == 200
    assert response.json() == {"postmortems": [{"prediction_id": "pred-1"}], "limit": 5, "offset": 2}
    mock_store.list_postmortems.assert_called_once_with(limit=5, offset=2)


def test_standalone_unauthenticated_routes_are_the_recorded_ones() -> None:
    routes = _astrogrid_routes()
    # The router is mounted and the walk sees it: without this an empty walk would pass.
    assert ("GET", POSTMORTEMS) in routes
    assert _requires_auth(routes[("GET", POSTMORTEMS)])

    without_auth = {key for key, ctx in routes.items() if not _requires_auth(ctx)}
    new = sorted(without_auth - STANDALONE_UNAUTHENTICATED_TODAY)
    assert not new, (
        f"Standalone AstroGrid routes without Depends(require_auth) that were not there before: {new}. "
        "Add `_token: str = Depends(require_auth)` like the gated sibling routes. "
        "STANDALONE_UNAUTHENTICATED_TODAY records the current state; it is not a list of approved "
        "public routes, so do not add to it without the owner's decision."
    )
    gone = sorted(STANDALONE_UNAUTHENTICATED_TODAY - without_auth)
    assert not gone, f"Recorded as unauthenticated but now gated or removed; update the record: {gone}"
