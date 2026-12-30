"""Which settings grid-api may show, and which it may write.

One policy for every settings endpoint (``GET /api/v1/config``,
``GET /api/v1/system/settings`` and ``POST /api/v1/system/settings``):

* A setting whose name looks like a credential (``…_KEY``, ``…_TOKEN``,
  ``…_SECRET``, ``…_PASSWORD``; see
  :func:`server_log.sanitizer.is_credential_setting_name`) is always masked.
  A new ``FOO_API_KEY`` is masked without editing any list here.
* :data:`PRIVATE_SETTINGS` names the sensitive settings that pattern misses:
  login identities, contact addresses, an app hash, a keyed RPC URL.
* :data:`VISIBLE_SETTINGS` names the settings reviewed as safe to show. Any
  other setting is masked too, so a new setting stays hidden until someone
  classifies it; ``tests/test_settings_exposure.py`` fails until they do.
* :data:`API_WRITABLE_SETTINGS` names the few settings the API may write to
  ``.env``. Everything else (URLs, paths, executables, trading and risk
  flags, sign-in settings, credentials) is changed on the host, not here.

Shown values still pass through :func:`mask_value`. A string that holds a URL
is cut to its origin (``scheme://host[:port]``): user name, password, path,
query and fragment are dropped rather than searched for credential syntax,
since a key can sit in any of them. A URL that does not parse cleanly, or a
string that mixes a URL with other text, is shown as ``***``. So is a value
that looks like a URL without ``://``: one that starts with ``//``, holds
``@``, ``?``, ``#`` or a backslash, starts with a known URL scheme and a colon
(``https:x``, ``mailto:x@h``), or names a host, then a path (``h.example:80/x``).
A setting named as a URL, endpoint, broker, host or origin list must hold an
origin or a plain ``host[:port]``; anything else in it is shown as ``***``.

Known limit, by design: the host is shown. A credential placed in the host
itself (``https://<key>.example.test``) comes back.
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlsplit

from server_log.sanitizer import is_credential_setting_name

MASK = "***"

#: Sensitive settings whose names the credential pattern does not catch.
PRIVATE_SETTINGS: frozenset[str] = frozenset({
    # Telegram app credentials and the account's phone number.
    "TELEGRAM_API_HASH", "TELEGRAM_API_ID", "TELEGRAM_PHONE",
    # People watched by the social scanners.
    "TELEGRAM_USERS", "DISCORD_USERS",
    # Login identities and contact addresses.
    "JQUANTS_EMAIL", "KALSHI_EMAIL", "REDDIT_CLIENT_ID", "REDDIT_USERNAME",
    "ALERT_SMTP_USER", "ALERT_EMAIL_TO", "ALERT_EMAIL_FROM",
    "RESEARCH_DIGEST_EMAIL_TO", "VAPID_CLAIMS_EMAIL",
    "SEC_USER_AGENT",  # SEC asks for a contact e-mail address in it
    "X402_RECEIVER_ADDRESS",  # wallet that receives payments
    "SOLANA_RPC_URL",  # hosted RPC URLs usually carry the API key
    "HERMES_CODEX_EXTRA_ARGS",  # free command-line text; could carry --api-key
})

#: Settings reviewed as safe to show to a signed-in user.
VISIBLE_SETTINGS: frozenset[str] = frozenset({
    "DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "ASTROGRID_DB_SCHEMA",
    "ASTROGRID_ENGINE_RUNS_ENABLED", "ASTROGRID_NODE_BIN", "SCHWAB_TOKEN_FILE",
    "SCHWAB_CREDENTIALS_FILE", "DATABENTO_API_KEY_FILE", "OPTIONS_EOD_STORE",
    "SCHWAB_PRIVATE_QUOTES_ENABLED", "GAMMA_WATCH_PRIVATE_VIEWS_ENABLED",
    "SCHWAB_PRIVATE_GEX_BOARD_ENABLED", "EIA_BASE_URL", "FINRA_SHORT_VOLUME_BASE_URL",
    "GRID_D1_RUN_DIR", "DUNE_QUERY_SMART_MONEY", "DUNE_QUERY_CEX_FLOW",
    "DUNE_QUERY_NARRATIVE_HEAT", "POLYGON_OPTIONS_PULL_ENABLED", "REF_CHECK_ENABLED",
    "REF_CHECK_TIMEOUT_S", "REF_CHECK_MAX_CONCURRENT", "REF_CHECK_RATE_LIMIT",
    "REF_CHECK_CACHE_TTL_S", "REF_CHECK_WAYBACK_ENABLED", "REF_CHECK_REJECT_THRESHOLD",
    "LOG_LEVEL", "ENVIRONMENT", "PULL_SCHEDULE_FRED", "PULL_SCHEDULE_YFINANCE",
    "PULL_SCHEDULE_BLS", "HYPERSPACE_BASE_URL", "HYPERSPACE_ENABLED", "HYPERSPACE_TIMEOUT_SECONDS",
    "HYPERSPACE_EMBED_MODEL", "HYPERSPACE_CHAT_MODEL", "HF_BASE_URL", "HF_TIMEOUT_SECONDS",
    "HF_CHAT_MODEL", "HF_DEEP_MODEL", "ANTHROPIC_BASE_URL", "ANTHROPIC_TIMEOUT_SECONDS",
    "ANTHROPIC_CHAT_MODEL", "ANTHROPIC_DEEP_MODEL", "OPENAI_BASE_URL", "OPENAI_TIMEOUT_SECONDS",
    "OPENAI_CHAT_MODEL", "OPENROUTER_BASE_URL", "OPENROUTER_TIMEOUT_SECONDS",
    "OPENROUTER_CHAT_MODEL", "OPENAI_EMBED_MODEL", "HERMES_ENABLED", "HERMES_BASE_URL",
    "HERMES_MODEL", "HERMES_TIMEOUT_SECONDS", "HERMES_TEMPERATURE", "HERMES_REASONING_EFFORT",
    "HERMES_DAILY_SPEND_CAP_USD", "HERMES_LEDGER_PATH", "HERMES_PRICE_INPUT_PER_MTOK",
    "HERMES_PRICE_OUTPUT_PER_MTOK", "HERMES_FALLBACK_TIER", "HERMES_BACKEND", "HERMES_CODEX_BIN",
    "HERMES_CODEX_MODEL", "HERMES_CODEX_TIMEOUT_SECONDS",
    "HERMES_HYPO_LLM_ENABLED", "HERMES_HYPO_LLM_LIMIT", "OLLAMA_BASE_URL", "OLLAMA_ENABLED",
    "OLLAMA_TIMEOUT_SECONDS", "OLLAMA_CHAT_MODEL", "OLLAMA_EMBED_MODEL", "OLLAMA_PANDA_BASE_URL",
    "OLLAMA_PANDA_ENABLED", "OLLAMA_PANDA_TIMEOUT_SECONDS", "OLLAMA_PANDA_CHAT_MODEL",
    "OLLAMA_OCR_BASE_URL", "OLLAMA_OCR_ENABLED", "OLLAMA_OCR_TIMEOUT_SECONDS",
    "OLLAMA_OCR_CHAT_MODEL", "OLLAMA_KOALA_BASE_URL", "OLLAMA_KOALA_ENABLED",
    "OLLAMA_KOALA_TIMEOUT_SECONDS", "OLLAMA_KOALA_CHAT_MODEL", "OLLAMA_KOALA_EMBED_MODEL",
    "OLLAMA_Z400_BASE_URL", "OLLAMA_Z400_ENABLED", "OLLAMA_Z400_TIMEOUT_SECONDS",
    "OLLAMA_Z400_CHAT_MODEL", "OLLAMA_Z400_EMBED_MODEL", "OLLAMA_Z4_BASE_URL", "OLLAMA_Z4_ENABLED",
    "OLLAMA_Z4_TIMEOUT_SECONDS", "OLLAMA_Z4_CHAT_MODEL", "OLLAMA_Z4_EMBED_MODEL",
    "OLLAMA_I7GEN10_BASE_URL", "OLLAMA_I7GEN10_ENABLED", "OLLAMA_I7GEN10_TIMEOUT_SECONDS",
    "OLLAMA_I7GEN10_CHAT_MODEL", "OLLAMA_I7GEN10_EMBED_MODEL", "GRID_KOKORO_URL",
    "GRID_KOKORO_VOICE", "GRID_KOKORO_TIMEOUT_SECONDS", "GRID_BRIEFING_DIR", "WHISPER_BASE_URL",
    "WHISPER_ENABLED", "LLAMACPP_BASE_URL", "LLAMACPP_ENABLED", "LLAMACPP_TIMEOUT_SECONDS",
    "LLAMACPP_CHAT_MODEL", "LLAMACPP_EMBED_MODEL", "LLAMACPP_ORACLE_BASE_URL",
    "LLAMACPP_ORACLE_ENABLED", "LLAMACPP_ORACLE_TIMEOUT_SECONDS", "LLAMACPP_ORACLE_CHAT_MODEL",
    "LLAMACPP_ORACLE_NUM_PREDICT", "LLAMACPP_ORACLE_MIN_NUM_PREDICT", "LLAMACPP_QUICK_BASE_URL",
    "LLAMACPP_QUICK_ENABLED", "LLAMACPP_QUICK_TIMEOUT_SECONDS", "LLAMACPP_QUICK_CHAT_MODEL",
    "LLAMACPP_THREADRIPPER_ENABLED", "LLAMACPP_THREADRIPPER_BASE_URL",
    "LLAMACPP_THREADRIPPER_CHAT_MODEL", "LLAMACPP_THREADRIPPER_TIMEOUT_SECONDS",
    "LLAMACPP_THREADRIPPER_NUM_PREDICT", "LLAMACPP_THREADRIPPER_CONNECT_TIMEOUT_SECONDS",
    "LLAMACPP_X99_ENABLED", "LLAMACPP_X99_BASE_URL", "LLAMACPP_X99_CHAT_MODEL",
    "LLAMACPP_X99_TIMEOUT_SECONDS", "LLAMACPP_X99_NUM_PREDICT",
    "LLAMACPP_X99_CONNECT_TIMEOUT_SECONDS", "COMPOSE_LLM_BUDGET_S", "ASK_LLM_BUDGET_S",
    "LLAMACPP_Z4_BASE_URL", "LLAMACPP_Z4_ENABLED", "LLAMACPP_Z4_TIMEOUT_SECONDS",
    "LLAMACPP_Z4_CHAT_MODEL", "LLAMACPP_Z4_NUM_PREDICT", "LLAMACPP_Z4_MIN_NUM_PREDICT",
    "LLAMACPP_Z4_REASONING_HEADROOM", "LLAMACPP_BATCH_BASE_URL", "LLAMACPP_BATCH_ENABLED",
    "LLAMACPP_BATCH_TIMEOUT_SECONDS", "LLAMACPP_BATCH_CHAT_MODEL", "EMBED_PROVIDER_CHAIN",
    "EMBED_MODEL", "LLM_CONNECT_TIMEOUT_SECONDS", "LLM_PROVIDER_COOLDOWN_SECONDS",
    "LLM_LIVENESS_INTERVAL_SECONDS", "LLAMACPP_SAME_GPU_URLS",
    "GEMINI_BASE_URL", "GEMINI_CHAT_MODEL", "GEMINI_TIMEOUT_SECONDS", "GRID_JWT_EXPIRE_HOURS",
    "GRID_ALLOWED_ORIGINS", "AGENTS_ENABLED", "AGENTS_LLM_PROVIDER", "AGENTS_LLM_MODEL",
    "AGENTS_DEBATE_ROUNDS", "AGENTS_DEFAULT_TICKER", "AGENTS_SCHEDULE_ENABLED",
    "AGENTS_SCHEDULE_CRON", "AGENTS_BACKTEST_MAX_DAYS", "AGENTS_MIN_DEBATE_ROUNDS",
    "AGENTS_MAX_DEBATE_ROUNDS", "AGENTS_DEBATE_SCALE_THRESHOLD", "AGENTS_PERSONA",
    "AI_TRADER_ENABLED", "AI_TRADER_BASE_URL", "AI_TRADER_TOP_AGENTS", "AI_TRADER_MAX_SIGNALS",
    "AI_TRADER_MARKET_FILTER", "CIRCUIT_BREAKER_THRESHOLD", "CIRCUIT_BREAKER_COOLDOWN_HOURS",
    "GRID_ENABLE_SCANNER_WEIGHTS_JOB", "GRID_ENABLE_BULK_HYPOTHESIS_JOB",
    "GRID_ENABLE_LEGACY_PAPER_TRADING_JOB", "GRID_ENABLE_TAIWAN_STRAIT_OSINT_JOB",
    "GRID_ENABLE_LME_WAREHOUSE_JOB", "GRID_ENABLE_SENTIMENT_WEIGHT_PROMOTION",
    "GRID_ENABLE_SIGNAL_OUTCOME_FORWARD_SCORING", "GRID_TRUST_USE_CORRECTED_OUTCOMES",
    "GRID_TRUST_PRUNE_NO_EDGE", "GRID_TRUST_PRUNE_LIST_PATH", "GRID_API_PRECOMPUTE_ENABLED",
    "GRID_ALLOW_PAID_LLM", "GEMMA_BASE_URL", "GEMMA_ENABLED", "GEMMA_PRIMARY",
    "GEMMA_TIMEOUT_SECONDS", "GEMMA_CHAT_MODEL", "GEMMA_EMBED_MODEL", "GEMMA_MICRO_CLASSIFIER_URL",
    "GEMMA_MICRO_NARRATOR_URL", "GEMMA_MICRO_EXTRACTOR_URL", "GEMMA_MICRO_MAPPER_URL",
    "TIMESFM_ENABLED", "TIMESFM_MODEL_NAME", "TIMESFM_BACKEND", "TIMESFM_CONTEXT_LENGTH",
    "TIMESFM_HORIZON", "AUTOBNN_ENABLED", "AUTOBNN_NUM_SAMPLES", "AUTOBNN_NUM_CHAINS",
    "AUTOBNN_SEED", "A2A_ENABLED", "A2A_BASE_URL", "X402_ENABLED", "X402_NETWORK",
    "X402_PRICE_FORECAST", "X402_PRICE_PREDICTION", "X402_PRICE_SIGNAL", "X402_PRICE_REGIME",
    "X402_PRICE_ACTOR", "X402_PRICE_OPTIONS", "BITNET_BASE_URL", "BITNET_ENABLED",
    "BITNET_TIMEOUT_SECONDS", "BITNET_CHAT_MODEL", "BITNET_EMBED_MODEL", "LLM_ROUTER_ENABLED",
    "LLM_LOCAL_PROVIDER", "LLM_REASON_PROVIDER", "LLM_ORACLE_PROVIDER", "LLM_RESEARCH_PROVIDER",
    "LLM_QUICK_TIER_PROVIDER", "LLM_TASKQUEUE_BACKGROUND_PROVIDERS", "LLM_DEFAULT_PROVIDER",
    "LLM_QUICK_PROVIDER", "LLM_DEEP_PROVIDER", "PMXT_ENABLED", "PMXT_KALSHI_PRIVATE_KEY_PATH",
    "OBSIDIAN_VAULT_PATH", "OBSIDIAN_SYNC_ENABLED", "BOOKMARKS_DB_PATH", "BOOKMARKS_OBSIDIAN_PATH",
    "BOOKMARKS_SYNC_ENABLED", "BOOKMARKS_SYNC_CRON", "HERMES_Z4_URL", "AUTORESEARCH_ENABLED",
    "AUTORESEARCH_CRON", "AUTORESEARCH_MAX_ITER", "AUTORESEARCH_LAYER",
    "HYPOTHESIS_TRIAL_LEDGER_PATH", "HYPOTHESIS_TRIAL_LEDGER_ANCHOR_PATH", "GRID_DESK_STATE_DB",
    "GRID_KILL_SWITCH_DIR",
    "GRID_SP500_MEMBERSHIP_PATH",
    "HYPERLIQUID_TESTNET", "HYPERLIQUID_MAX_POSITION_USD", "HYPERLIQUID_MAX_DRAWDOWN_PCT",
    "COMPUTE_YIELD_TO_OCMRI", "COMPUTE_COORDINATOR_AUTH_MODE",
    "COMPUTE_COORDINATOR_ALLOWED_NETWORKS", "COMPUTE_COORDINATOR_MAX_SKEW_SECONDS",
    "ROBINHOOD_LIVE_TRADING", "ROBINHOOD_MAX_POSITION_USD", "ROBINHOOD_ROTATION_CAPITAL_USD",
    "ROBINHOOD_MAX_DRAWDOWN_PCT", "ROBINHOOD_BASE_URL", "ROBINHOOD_MAX_DAILY_LOSS_PCT",
    "ROBINHOOD_MAX_ORDERS_PER_DAY", "ROBINHOOD_MAX_QUOTE_AGE_S", "ROBINHOOD_MAX_SPREAD_BPS",
    "ROBINHOOD_USE_LIMIT_ORDERS", "ROBINHOOD_LIMIT_SLIPPAGE_BPS", "ROBINHOOD_LIMIT_CANCEL_AFTER_S",
    "ROBINHOOD_ALERT_ON_DRY_RUN", "SOLANA_LIVE_TRADING", "SOLANA_MAX_POSITION_USD",
    "SOLANA_MAX_DRAWDOWN_PCT", "SOLANA_REQUIRE_MINT_RENOUNCED", "SOLANA_REQUIRE_FREEZE_RENOUNCED",
    "SOLANA_MAX_TOP10_HOLDER_PCT", "SOLANA_MAX_PRICE_IMPACT_PCT", "SOLANA_CAPITAL_PER_TRADE_USD",
    "SOLANA_MAX_DAILY_USD", "SOLANA_MAX_DAILY_TRADES", "SOLANA_MAX_PER_MINT_DAILY_USD",
    "SOLANA_MINT_BLOCKLIST", "SOLANA_UNIVERSE_LIMIT", "SOLANA_UNIVERSE_CRON",
    "SOLANA_UNIVERSE_ENRICH_ON_INSERT", "SOLANA_UNIVERSE_JUPITER_URL", "SOLANA_UNIVERSE_DEX_BATCH",
    "HELIUS_BASE_URL", "SOLANA_FAST_ENTRY_MIN_SCORE", "SOLANA_FAST_ENTRY_BASE_SIZE",
    "SOLANA_FAST_ENTRY_REQUIRE_DEPLOYER", "SOLANA_DEPLOYER_LOOKBACK_DAYS",
    "SOLANA_DEPLOYER_GRADUATION_USD", "SOLANA_ENRICH_WINDOW_SECONDS", "TELEGRAM_CHANNELS",
    "DISCORD_GUILD_IDS", "DISCORD_CHANNEL_IDS", "VAPID_PUBLIC_KEY", "ALERT_EMAIL_ENABLED",
    "OPTIONS_DIGEST_ENABLED", "ALERT_SMTP_HOST", "ALERT_SMTP_PORT", "ALERT_SMTP_USE_TLS",
    "BRIEFING_CRON_DAILY", "BRIEFING_CRON_WEEKLY", "TURBOQUANT_ENABLED", "TURBOQUANT_BITS",
    "TURBOQUANT_MODE", "PREFECT_API_URL", "PREFECT_ENABLED", "REDPANDA_BROKER", "REDPANDA_ENABLED",
    "MINIO_ENDPOINT", "MINIO_SECURE", "MINIO_REGION",
})

#: Settings ``POST /api/v1/system/settings`` may write to ``.env``, each with
#: the values it accepts (``None``: any value the ``.env`` character rule allows).
API_WRITABLE_SETTINGS: dict[str, frozenset[str] | None] = {
    "LOG_LEVEL": frozenset({"TRACE", "DEBUG", "INFO", "SUCCESS", "WARNING", "ERROR", "CRITICAL"}),
}

_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*")
_HOSTNAME = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?")
_IPV6 = re.compile(r"[0-9A-Fa-f:.]+")


def _url_origin(text: str) -> str | None:
    """``scheme://host[:port]`` of one URL, or ``None`` when it does not parse cleanly."""
    try:
        parts = urlsplit(text)
        host = parts.hostname or ""
        port = parts.port
    except ValueError:
        return None
    if not _SCHEME.fullmatch(parts.scheme) or not host:
        return None
    if ":" in host:
        if not _IPV6.fullmatch(host):
            return None
        host = f"[{host}]"
    elif not _HOSTNAME.fullmatch(host):
        return None
    return f"{parts.scheme.lower()}://{host}" + (f":{port}" if port is not None else "")


#: Schemes that make ``scheme:rest`` a URL even without ``//`` (``mailto:x@h``).
_URL_SCHEMES = frozenset({
    "http", "https", "ws", "wss", "ftp", "ftps", "sftp", "ssh", "git", "file", "mailto",
    "postgres", "postgresql", "mysql", "redis", "rediss", "amqp", "amqps", "mongodb",
    "mongodb+srv", "s3", "gs", "tcp", "udp", "grpc", "grpcs", "ldap", "ldaps", "smtp",
    "smtps", "imap", "imaps", "nats", "kafka", "data", "javascript", "tel", "sip", "urn",
})
_SCHEME_PREFIX = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*):")
#: A host followed by a path: ``h:8080/x`` (any host with a port) or
#: ``api.example.test/x`` (a dotted name ending in a letter label). Network
#: ranges (``10.0.0.0/8``) and model ids (``org/model``) do not match.
_HOST_THEN_PATH = re.compile(
    r"(?:[A-Za-z0-9.-]+:\d+|(?:[A-Za-z0-9-]+\.)+[A-Za-z][A-Za-z0-9-]*)/"
)
_HOST_PORT = re.compile(
    r"(?:[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?|\[[0-9A-Fa-f:.]+\])(?::(\d{1,5}))?"
)
#: Setting names whose value must be an origin or a plain ``host[:port]``.
_URL_SETTING_NAME = re.compile(r"(?:URL|URLS|ENDPOINT|BROKER|HOST|ORIGINS)$|_URL_")


def _looks_like_url(item: str) -> bool:
    """A value without ``://`` that a client could still read as a URL."""
    if item.startswith("//") or any(ch in item for ch in "@?#\\"):
        return True
    scheme = _SCHEME_PREFIX.match(item)
    if scheme and scheme.group(1).lower() in _URL_SCHEMES:
        return True
    return bool(_HOST_THEN_PATH.match(item))


def _plain_host_port(item: str) -> bool:
    match = _HOST_PORT.fullmatch(item)
    return bool(match) and (match.group(1) is None or int(match.group(1)) <= 65535)


def _mask_urls(text: str, *, url_setting: bool = False) -> str:
    """Cut every URL in a value to its origin; ``***`` when any part is not a clean URL.

    A comma-separated list of URLs (``GRID_ALLOWED_ORIGINS``) keeps one origin
    per item. Other text is returned unchanged unless it looks like a URL. In a
    URL-named setting (``url_setting``) every item must be an origin or a
    plain ``host[:port]``.
    """
    if not text:
        return text
    if "\\" in text:
        return MASK
    items = [item.strip() for item in text.split(",")]
    if "://" in text:
        origins = [_url_origin(item) for item in items]
        if any(origin is None for origin in origins):
            return MASK
        return ",".join(origins)  # type: ignore[arg-type]
    if url_setting:
        return text if all(_plain_host_port(item) for item in items) else MASK
    return MASK if any(_looks_like_url(item) for item in items) else text


def is_masked_setting(name: str) -> bool:
    """True when the settings endpoints must not show this setting's value."""
    upper = str(name).upper()
    return (
        is_credential_setting_name(upper)
        or upper in PRIVATE_SETTINGS
        or upper not in VISIBLE_SETTINGS
    )


def mask_value(value: Any, name: str = "") -> Any:
    """Hide credentials a shown value may carry: URLs are cut to their origin.

    ``name`` is the setting's name; a URL-named setting gets the strict check.
    """
    if isinstance(value, str):
        return _mask_urls(value, url_setting=bool(_URL_SETTING_NAME.search(name.upper())))
    if isinstance(value, (list, tuple)):
        return [mask_value(item, name) for item in value]
    if isinstance(value, dict):
        return {key: mask_value(item, name) for key, item in value.items()}
    return value


def redacted_settings(settings: Any) -> dict[str, Any]:
    """Every declared setting, with masked ones shown as ``***`` when set and ``""`` when empty."""
    shown: dict[str, Any] = {}
    for name in type(settings).model_fields:
        value = getattr(settings, name, None)
        if is_masked_setting(name):
            shown[name] = MASK if value not in (None, "", [], {}) else ""
        else:
            shown[name] = mask_value(value, name)
    return shown


def writable_values(name: str) -> frozenset[str] | None:
    """The values ``name`` accepts, ``None`` for any; ``KeyError`` when the API may not write it."""
    if is_masked_setting(name):
        raise KeyError(name)
    return API_WRITABLE_SETTINGS[name]
