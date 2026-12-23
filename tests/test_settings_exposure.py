"""Settings endpoints show no credential and write only allowlisted settings.

Policy: ``api/settings_exposure.py``. Covers ``GET /api/v1/config``,
``GET /api/v1/system/settings`` and ``POST /api/v1/system/settings``
(``PUT /api/v1/config`` was removed). Test secrets are generated at run time.
These tests never write ``.env``: they call the pure helpers or refusal paths,
which raise before the file is opened.
"""

from __future__ import annotations

import json
import os
import secrets

import pytest

os.environ.setdefault("ENVIRONMENT", "development")
os.environ.setdefault("GRID_JWT_SECRET", "test-secret-key-for-testing-only")

from fastapi import HTTPException
from fastapi.testclient import TestClient

from api import settings_exposure as exposure
from api.auth import create_token
from api.routers import config as config_router
from api.routers import system as system_router
from config import settings
from server_log.sanitizer import is_credential_setting_name

FIELDS = tuple(type(settings).model_fields)
CREDENTIAL_FIELDS = tuple(name for name in FIELDS if is_credential_setting_name(name))
HIDDEN_FIELDS = CREDENTIAL_FIELDS + tuple(sorted(exposure.PRIVATE_SETTINGS))


def _reads() -> list[dict]:
    """What both GET endpoints return right now."""
    return [
        config_router.get_config(_token="t")["config"],
        system_router.get_settings(_token="t")["settings"],
    ]


@pytest.fixture
def no_env_file(monkeypatch):
    """Fail the test if update_settings opens any file (it must refuse first)."""

    def _refuse_open(*args, **kwargs):
        raise AssertionError(f"update_settings opened a file: {args[:1]}")

    monkeypatch.setattr(system_router, "open", _refuse_open, raising=False)


# ── Classification ──────────────────────────────────────────────────────


@pytest.mark.unit
def test_every_setting_is_classified() -> None:
    """A new setting must be credential-named, private, or reviewed as visible.

    Unclassified settings are masked anyway; this test makes someone decide.
    Add a safe-to-show name to ``VISIBLE_SETTINGS`` and a sensitive one the
    credential pattern misses to ``PRIVATE_SETTINGS`` in ``api/settings_exposure.py``.
    """
    unclassified = sorted(
        name for name in FIELDS
        if not is_credential_setting_name(name)
        and name not in exposure.PRIVATE_SETTINGS
        and name not in exposure.VISIBLE_SETTINGS
    )
    assert unclassified == [], f"classify these settings in api/settings_exposure.py: {unclassified}"


@pytest.mark.unit
def test_classification_lists_are_consistent() -> None:
    declared = set(FIELDS)
    assert not exposure.VISIBLE_SETTINGS - declared, "VISIBLE_SETTINGS names an undeclared setting"
    assert not exposure.PRIVATE_SETTINGS - declared, "PRIVATE_SETTINGS names an undeclared setting"
    assert not exposure.VISIBLE_SETTINGS & exposure.PRIVATE_SETTINGS
    # Extras are only for names the credential pattern misses.
    assert not [name for name in exposure.PRIVATE_SETTINGS if is_credential_setting_name(name)]
    # A credential-named setting is never listed as visible.
    assert not [name for name in exposure.VISIBLE_SETTINGS if is_credential_setting_name(name)]
    # The API writes only settings it also shows.
    assert set(exposure.API_WRITABLE_SETTINGS) <= exposure.VISIBLE_SETTINGS


@pytest.mark.unit
def test_the_write_allowlist_is_pinned() -> None:
    """Widening what POST /api/v1/system/settings may write is a reviewed change to this line."""
    assert set(exposure.API_WRITABLE_SETTINGS) == {"LOG_LEVEL"}


@pytest.mark.unit
def test_known_credentials_are_caught_by_the_pattern() -> None:
    """The settings the old denylists named, and others they missed."""
    for name in (
        "DB_PASSWORD", "GRID_JWT_SECRET", "GRID_MASTER_PASSWORD_HASH", "OPENAI_API_KEY",
        "KALSHI_PASSWORD", "HYPERLIQUID_PRIVATE_KEY", "COMPUTE_COORDINATOR_SECRET",
        "SCHWAB_APP_SECRET", "SOLANA_PRIVATE_KEY", "DISCORD_USER_TOKEN", "MINIO_SECRET_KEY",
        "GRID_D1_WRITER_PASSWORD", "REDDIT_CLIENT_SECRET", "ROBINHOOD_PRIVATE_KEY_B64",
    ):
        assert name in CREDENTIAL_FIELDS, name
    assert "TELEGRAM_API_HASH" in exposure.PRIVATE_SETTINGS
    assert "HERMES_CODEX_EXTRA_ARGS" in exposure.PRIVATE_SETTINGS  # free text, may hold --api-key


# ── Reads ───────────────────────────────────────────────────────────────


@pytest.mark.unit
@pytest.mark.parametrize("name", HIDDEN_FIELDS)
def test_both_reads_mask_every_hidden_setting(monkeypatch, name: str) -> None:
    value = "grid-test-" + secrets.token_hex(16)
    monkeypatch.setattr(settings, name, value)
    for shown in _reads():
        assert shown[name] == exposure.MASK
        assert value not in json.dumps(shown, default=str)


@pytest.mark.unit
def test_reads_show_an_empty_hidden_setting_as_empty(monkeypatch) -> None:
    monkeypatch.setattr(settings, "OPENAI_API_KEY", "")
    for shown in _reads():
        assert shown["OPENAI_API_KEY"] == ""


@pytest.mark.unit
def test_reads_show_every_setting_by_name_and_visible_values(monkeypatch) -> None:
    monkeypatch.setattr(settings, "LOG_LEVEL", "DEBUG")
    for shown in _reads():
        assert set(shown) == set(FIELDS)
        assert shown["LOG_LEVEL"] == "DEBUG"


@pytest.mark.unit
def test_a_new_api_key_setting_is_masked_without_editing_a_list(monkeypatch) -> None:
    """A subclass with new fields stands in for adding them to config.Settings."""
    from pydantic import Field, create_model

    extended = create_model(
        "ExtendedSettings",
        __base__=type(settings),
        FOO_API_KEY=(str, Field(default="")),
        FOO_POLL_MODE=(str, Field(default="")),
    )
    key = "grid-test-" + secrets.token_hex(16)
    instance = extended.model_construct(FOO_API_KEY=key, FOO_POLL_MODE="fast", LOG_LEVEL="INFO")
    shown = exposure.redacted_settings(instance)
    assert shown["FOO_API_KEY"] == exposure.MASK
    assert shown["FOO_POLL_MODE"] == exposure.MASK  # unclassified: hidden until reviewed
    assert shown["LOG_LEVEL"] == "INFO"
    assert key not in json.dumps(shown, default=str)


@pytest.mark.unit
def test_shown_urls_keep_only_their_origin(monkeypatch) -> None:
    """User, password, path, query and fragment are dropped, not searched for keys."""
    path_token = secrets.token_hex(12)
    query_token = secrets.token_hex(12)
    user = secrets.token_hex(6)
    password = secrets.token_hex(12)
    fragment = secrets.token_hex(12)
    monkeypatch.setattr(
        settings, "OPENAI_BASE_URL",
        f"https://example.test/v1/synthetic-path-{path_token}?credential={query_token}",
    )
    monkeypatch.setattr(
        settings, "OLLAMA_BASE_URL",
        f"http://{user}:{password}@100.64.0.1:11434/api?k={query_token}#{fragment}",
    )
    monkeypatch.setattr(settings, "LLAMACPP_BASE_URL", "http://[fd7a:115c::1]:8080/v1")
    monkeypatch.setattr(settings, "GRID_ALLOWED_ORIGINS", "https://a.example.test,http://localhost:5173")
    for shown in _reads():
        assert shown["OPENAI_BASE_URL"] == "https://example.test"
        assert shown["OLLAMA_BASE_URL"] == "http://100.64.0.1:11434"
        assert shown["LLAMACPP_BASE_URL"] == "http://[fd7a:115c::1]:8080"
        assert shown["GRID_ALLOWED_ORIGINS"] == "https://a.example.test,http://localhost:5173"
        dumped = json.dumps(shown, default=str)
        for token in (path_token, query_token, user, password, fragment):
            assert token not in dumped


@pytest.mark.unit
@pytest.mark.parametrize("raw", [
    "https://example.test:99999/x",          # port out of range
    "https://exa mple.test/x",               # space in host
    "https://%65xample.test/x",              # encoded host
    "://example.test/x",                     # no scheme
    "https:///x",                            # no host
    "use https://example.test/x then",       # URL inside other text
    "https://a.example.test,not a url",      # list with a non-URL item
])
def test_a_value_that_is_not_a_clean_url_fails_closed(monkeypatch, raw: str) -> None:
    monkeypatch.setattr(settings, "OPENAI_BASE_URL", raw)
    for shown in _reads():
        assert shown["OPENAI_BASE_URL"] == exposure.MASK


@pytest.mark.unit
def test_an_ipv6_zone_id_is_not_shown(monkeypatch) -> None:
    """Fails if the IPv6 host check is removed: urlsplit keeps the zone text in the host."""
    zone = secrets.token_hex(8)
    monkeypatch.setattr(settings, "OPENAI_BASE_URL", f"https://[::1%25{zone}]/")
    for shown in _reads():
        assert shown["OPENAI_BASE_URL"] == exposure.MASK
        assert zone not in json.dumps(shown, default=str)


def _url_like(token: str) -> list[str]:
    """Values a client could read as a URL although they hold no ``://``."""
    return [
        f"//user:{token}@example.test/p",
        f"//example.test/{token}",
        f"HTTPS:{token}",
        f"https:/\\example.test/{token}",
        f"https:{token}",
        f"mailto:{token}@example.test",
        f"user:{token}@example.test:9000",
        f"example.test?key={token}",
        f"example.test#{token}",
        f"api.example.test/v1/{token}",
        f"localhost:8080/{token}",
        f"https://example.test\\@{token}/",
    ]


@pytest.mark.unit
@pytest.mark.parametrize("setting", ["OLLAMA_CHAT_MODEL", "OPENAI_BASE_URL"])
def test_url_like_values_without_scheme_slashes_fail_closed(monkeypatch, setting: str) -> None:
    token = "grid-test-" + secrets.token_hex(12)
    for raw in _url_like(token):
        monkeypatch.setattr(settings, setting, raw)
        for shown in _reads():
            assert shown[setting] == exposure.MASK, raw
            assert token not in json.dumps(shown, default=str), raw


@pytest.mark.unit
@pytest.mark.parametrize("setting", ["HERMES_BASE_URL", "DB_HOST"])
@pytest.mark.parametrize("raw", ["h/v1/grid-test-path", "h:99999", "https:x", "a b"])
def test_a_url_setting_holds_only_an_origin_or_host_port(monkeypatch, setting: str, raw: str) -> None:
    """…URL and …HOST names get the strict rule; parameters stay fixed so xdist workers agree."""
    monkeypatch.setattr(settings, setting, raw)
    for shown in _reads():
        assert shown[setting] == exposure.MASK


@pytest.mark.unit
def test_host_port_and_non_url_text_are_unchanged(monkeypatch) -> None:
    values = {
        "HERMES_BASE_URL": "localhost:8080",
        "REDPANDA_BROKER": "broker-a.example.test:19092,[fd7a:115c::1]:19092",
        "OLLAMA_CHAT_MODEL": "qwen3:8b",
        "OPENROUTER_CHAT_MODEL": "org/model-name",
        "HERMES_LEDGER_PATH": "outputs/hermes/spend_ledger.json",
        "OBSIDIAN_VAULT_PATH": "/srv/vault",
        "COMPUTE_COORDINATOR_ALLOWED_NETWORKS": "127.0.0.0/8,::1/128,100.64.0.0/10",
        "SOLANA_UNIVERSE_CRON": "0 */4 * * *",
    }
    for name, value in values.items():
        monkeypatch.setattr(settings, name, value)
    for shown in _reads():
        for name, value in values.items():
            assert shown[name] == value, name


@pytest.mark.unit
def test_non_url_values_are_unchanged(monkeypatch) -> None:
    monkeypatch.setattr(settings, "LOG_LEVEL", "WARNING")
    monkeypatch.setattr(settings, "OLLAMA_ENABLED", True)
    monkeypatch.setattr(settings, "ROBINHOOD_LIVE_TRADING", False)
    monkeypatch.setattr(settings, "MINIO_ENDPOINT", "minio.example.test:9000")
    for shown in _reads():
        assert shown["LOG_LEVEL"] == "WARNING"
        assert shown["OLLAMA_ENABLED"] is True
        assert shown["ROBINHOOD_LIVE_TRADING"] is False
        assert shown["MINIO_ENDPOINT"] == "minio.example.test:9000"


@pytest.mark.unit
def test_mask_value_walks_lists_and_dicts() -> None:
    token = secrets.token_hex(8)
    masked = exposure.mask_value({"a": [f"https://h.test/p?token={token}"], "b": 3, "c": "INFO"})
    assert masked == {"a": ["https://h.test"], "b": 3, "c": "INFO"}


# ── Writes ──────────────────────────────────────────────────────────────


@pytest.mark.unit
@pytest.mark.parametrize("name", HIDDEN_FIELDS)
def test_write_refuses_every_hidden_setting(no_env_file, name: str) -> None:
    value = secrets.token_hex(8)
    updates, refused = system_router.settings_updates({name: value})
    assert updates == {}
    assert refused == [{"key": name, "reason": "not writable through the API"}]
    with pytest.raises(HTTPException) as info:
        system_router.update_settings({name: value}, _token="t")
    assert info.value.status_code == 400


@pytest.mark.unit
def test_write_refuses_every_setting_outside_the_allowlist() -> None:
    allowed = set(exposure.API_WRITABLE_SETTINGS)
    for name in FIELDS:
        if name in allowed:
            continue
        updates, refused = system_router.settings_updates({name: "x"})
        assert updates == {} and refused and refused[0]["reason"] == "not writable through the API", name


@pytest.mark.unit
@pytest.mark.parametrize("payload", [
    {"OPENAI_BASE_URL": "https://example.test/v1"},
    {"ROBINHOOD_LIVE_TRADING": "true"},
    {"HERMES_CODEX_BIN": "/tmp/x"},
    {"LOG_LEVEL": "VERBOSE"},
    {"LOG_LEVEL": "debug"},
    {"LOG_LEVEL": "INFO", "DB_HOST": "example.test"},
])
def test_write_refuses_the_whole_request(no_env_file, payload: dict) -> None:
    with pytest.raises(HTTPException) as info:
        system_router.update_settings(payload, _token="t")
    assert info.value.status_code == 400
    assert len(info.value.detail["refused"]) == 1


@pytest.mark.unit
def test_write_accepts_an_allowlisted_setting_and_value() -> None:
    assert system_router.settings_updates({"LOG_LEVEL": "DEBUG", "settings": {}}) == (
        {"LOG_LEVEL": "DEBUG"}, [],
    )


# ── Routes ──────────────────────────────────────────────────────────────


def _client_headers(role: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {create_token(role=role, username='t', expires_hours=1)}"}


@pytest.mark.unit
def test_in_process_config_write_is_gone() -> None:
    from api.main import app

    client = TestClient(app)
    response = client.put(
        "/api/v1/config", json={"LOG_LEVEL": "DEBUG"}, headers=_client_headers("admin"),
    )
    assert response.status_code == 405


@pytest.mark.unit
def test_route_roles(no_env_file) -> None:
    from api.main import app

    client = TestClient(app)
    contributor = _client_headers("contributor")
    assert client.get("/api/v1/config", headers=contributor).status_code == 200
    assert client.get("/api/v1/system/settings", headers=contributor).status_code == 403
    assert client.post(
        "/api/v1/system/settings", json={"LOG_LEVEL": "DEBUG"}, headers=contributor,
    ).status_code == 403
    assert client.get("/api/v1/system/settings", headers=_client_headers("admin")).status_code == 200
