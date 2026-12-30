"""
GRID configuration module.

Loads all settings from environment variables with sensible defaults.
Exposes a single ``Settings`` object that is imported everywhere in the project.
Raises a clear error at import time if FRED_API_KEY is missing in
non-development environments.
"""

from __future__ import annotations

import math
import os
import sys

from dotenv import load_dotenv
from loguru import logger as log
from pydantic import ConfigDict, Field, field_validator
from pydantic_settings import BaseSettings

# Load .env from the project root (same directory as this file)
load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))


class Settings(BaseSettings):
    """Central configuration object for the GRID system.

    All values are read from environment variables. A ``.env`` file placed next
    to ``config.py`` is loaded automatically via *python-dotenv*.

    Attributes:
        DB_HOST: PostgreSQL hostname.
        DB_PORT: PostgreSQL port.
        DB_NAME: Database name.
        DB_USER: Database user.
        DB_PASSWORD: Database password.
        DB_URL: Fully-formed database URL (constructed automatically).
        FRED_API_KEY: API key for the FRED data service.
        LOG_LEVEL: Logging verbosity (DEBUG, INFO, WARNING, ERROR, CRITICAL).
        ENVIRONMENT: Runtime environment (development, staging, production).
        PULL_SCHEDULE_FRED: Cron expression for FRED pull schedule.
        PULL_SCHEDULE_YFINANCE: Cron expression for yfinance pull schedule.
        PULL_SCHEDULE_BLS: Cron expression for BLS pull schedule.
    """

    # Database
    DB_HOST: str = "localhost"
    DB_PORT: int = 5432
    DB_NAME: str = "grid"
    DB_USER: str = "grid_user"
    DB_PASSWORD: str = ""
    ASTROGRID_DB_SCHEMA: str = "astrogrid"
    # Scheduled lens-engine producer (oracle/astrogrid_engines.py). Off by
    # default: while False the hourly celestial cycle writes no engine_run
    # rows and never starts Node. When True, the cycle runs the shipped JS
    # engines (astrogrid_shared/prophecy.js) under ASTROGRID_NODE_BIN once per
    # stored sky_snapshot, for today's date only.
    ASTROGRID_ENGINE_RUNS_ENABLED: bool = False
    ASTROGRID_NODE_BIN: str = "node"

    # API Keys — core
    FRED_API_KEY: str = ""
    BLS_API_KEY: str = ""
    TIINGO_API_KEY: str = ""

    # Schwab Trader API app "GRID" (Market Data Production, OAuth scope
    # readonly). Both keys default empty: ingestion/schwab_market.py logs a
    # warning and stays disabled when they are missing. When the env fields
    # are blank the client falls back to SCHWAB_CREDENTIALS_FILE (the local
    # helper's file, mode 0600). Tokens are never stored in .env; the token
    # file is rewritten by the client on refresh (0600). Read-only market
    # data only -- no account, position or order endpoints exist in GRID.
    SCHWAB_APP_KEY: str = ""
    SCHWAB_APP_SECRET: str = ""
    SCHWAB_TOKEN_FILE: str = "~/.config/grid/schwab/tokens.json"
    SCHWAB_CREDENTIALS_FILE: str = "~/.config/grid/schwab/credentials.env"
    # End-of-day option-chain archive from Databento OPRA history
    # (ingestion/options_eod_databento.py). The key file must be owner-only
    # (0600) and is read only when the capture runs; the key never goes in
    # .env. The store is one SQLite file; nothing reads it into the live
    # options tables.
    DATABENTO_API_KEY_FILE: str = "~/.config/databento/api-key"
    OPTIONS_EOD_STORE: str = "/data/grid_ledgers/options-eod"
    # Private admin-only quote endpoint (api/routers/schwab_private.py). Off by
    # default: while False the router answers 503 and never touches the reader,
    # credentials or the network. Turning it on is an operator decision made in a
    # reviewed change; Schwab data is private and may not be redistributed.
    SCHWAB_PRIVATE_QUOTES_ENABLED: bool = False
    # Existing GEX dashboard projections through GRID, admin-only and default-off.
    # Enable only after private audience/entitlement and live parity review.
    GAMMA_WATCH_PRIVATE_VIEWS_ENABLED: bool = False
    # Allows the separate admin-only SPX/SPY/QQQ board to read option chains.
    SCHWAB_PRIVATE_GEX_BOARD_ENABLED: bool = False

    # TradingView webhook
    TRADINGVIEW_WEBHOOK_SECRET: str = ""

    # API Keys — international / trade / physical
    KOSIS_API_KEY: str = ""
    COMTRADE_API_KEY: str = ""
    # J-Quants API V2 key (x-api-key header), issued from the J-Quants dashboard.
    JQUANTS_API_KEY: str = ""
    # DEPRECATED: J-Quants V1 email/password token auth was discontinued on
    # 2026-06-01 and the puller no longer reads these. Kept only for the
    # settings-response redaction and log scrubbing.
    JQUANTS_EMAIL: str = ""
    JQUANTS_PASSWORD: str = ""
    USDA_NASS_API_KEY: str = ""
    NOAA_TOKEN: str = ""
    EIA_API_KEY: str = ""
    # Public v2 API base (documented at https://www.eia.gov/opendata/documentation.php).
    # Not a secret -- the key itself is EIA_API_KEY above.
    EIA_BASE_URL: str = "https://api.eia.gov/v2/"

    # FINRA Daily Short Sale Volume (Reg SHO daily files) -- public CDN, no
    # key required. Documented at
    # https://www.finra.org/finra-data/browse-catalog/short-sale-volume-data/daily-short-sale-volume-files
    # (naming convention "<MarketPrefix>shvol<YYYYMMDD>.txt", e.g.
    # CNMSshvol20260917.txt). Not a secret -- just the CDN base path.
    FINRA_SHORT_VOLUME_BASE_URL: str = "https://cdn.finra.org/equity/regsho/daily/"

    # SEC requires a descriptive User-Agent with contact info on every
    # request (https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data
    # and SEC's general fair-access guidance) -- generic/default UAs get
    # throttled or blocked. Deliberately NO default value here: sec_ftd.py's
    # SECFTDPuller fails closed with a clear error if this is unset rather
    # than silently sending an unidentified request.
    SEC_USER_AGENT: str = ""
    # Forward-D1 producers (GRID #1129; docs/research/d1-forward-producers-v0.md).
    # They write the insert-only D1 stores as the restricted role grid_d1_writer
    # (SELECT, INSERT only), on the same host, port and database as DB_*. The
    # operator sets its password; empty = every D1 producer refuses to start.
    GRID_D1_WRITER_PASSWORD: str = ""
    # Directory for the producers' hash-chained run records (every run, every
    # stored row's stored_at, every receipt, every capture failure). Empty =
    # every D1 producer refuses to start.
    GRID_D1_RUN_DIR: str = ""
    # Reddit Data API, application-only OAuth (free tier). Owner registers a
    # "script" app at reddit.com/prefs/apps; see ingestion/altdata/reddit_oauth.py.
    # Empty = Reddit pullers report FAILED "not configured" and send nothing.
    REDDIT_CLIENT_ID: str = ""
    REDDIT_CLIENT_SECRET: str = ""
    REDDIT_USERNAME: str = ""
    GDELT_API_KEY: str = ""
    WORLDNEWS_API_KEY: str = ""
    NEWSAPI_KEY: str = ""                # newsapi.org headline counts (scripts/load_wave2.py)
    OPENSECRETS_API_KEY: str = ""
    # Read via getattr(settings, ...) by the Hermes retry path; the puller
    # itself reads os.environ (api_key_mode "env" / "first" in the registry).
    # Retired 2026-12-06 (ingestion/retired_feeds.py): the subscription is
    # cancelled and every QuiverQuant fetch refuses before reading this key.
    QUIVERQUANT_API_KEY: str = ""
    UK_COMPANIES_HOUSE_KEY: str = ""

    # Backup data source API keys
    COINGECKO_API_KEY: str = ""          # Free: 30 req/min, Pro: unlimited
    ALPHAVANTAGE_API_KEY: str = ""       # Free: 25 req/day
    # Retired 2026-12-06 (ingestion/retired_feeds.py). Only the hash-pinned,
    # manual price-admission probe still names it, and fails closed without it.
    TWELVEDATA_API_KEY: str = ""

    # Financial Modeling Prep (earnings, financials, transcripts)
    FMP_API_KEY: str = ""                # Free: 250 req/day

    # Etherscan (Ethereum on-chain data)
    ETHERSCAN_API_KEY: str = ""          # Free: 5 req/sec

    # CryptoQuant (exchange flows, miner flows, on-chain metrics)
    CRYPTOQUANT_API_KEY: str = ""        # Free tier available

    # Dune Analytics (SQL over decoded Ethereum/Solana/Base data)
    DUNE_API_KEY: str = ""               # Free tier available
    DUNE_QUERY_SMART_MONEY: int = 0      # saved query: top wallets by realized PnL
    DUNE_QUERY_CEX_FLOW: int = 0         # saved query: net CEX inflows/outflows
    DUNE_QUERY_NARRATIVE_HEAT: int = 0   # saved query: w/w new-holder growth

    # Polygon.io (stocks, options with Greeks, crypto, forex)
    POLYGON_API_KEY: str = ""            # Free: 5 req/min, Paid: unlimited
    # Off by default: while False, PolygonPuller.pull() returns SKIPPED before
    # any request or write, so Hermes's stale-source repair (key "polygon")
    # cannot write source 722. Unset reads as False. Turning it on is a
    # separate rollout decision (GRID#1401).
    POLYGON_OPTIONS_PULL_ENABLED: bool = False

    # NASA Earthdata (FIRMS fire data, VIIRS, satellite imagery)
    NASA_EARTHDATA_TOKEN: str = ""       # JWT token from earthdata.nasa.gov

    # Reference hallucination guard (arxiv 2604.03173)
    REF_CHECK_ENABLED: bool = True
    REF_CHECK_TIMEOUT_S: float = 5.0
    REF_CHECK_MAX_CONCURRENT: int = 10
    REF_CHECK_RATE_LIMIT: float = 10.0
    REF_CHECK_CACHE_TTL_S: int = 3600
    REF_CHECK_WAYBACK_ENABLED: bool = True
    REF_CHECK_REJECT_THRESHOLD: float = 0.4

    # Logging / Environment
    LOG_LEVEL: str = "INFO"
    ENVIRONMENT: str = "development"

    # Pull schedules (cron format)
    PULL_SCHEDULE_FRED: str = "0 18 * * 1-5"
    PULL_SCHEDULE_YFINANCE: str = "30 18 * * 1-5"
    PULL_SCHEDULE_BLS: str = "0 9 * * *"

    # Hyperspace integration
    HYPERSPACE_BASE_URL: str = "http://localhost:8080/v1"
    HYPERSPACE_ENABLED: bool = True
    HYPERSPACE_TIMEOUT_SECONDS: int = 30
    HYPERSPACE_EMBED_MODEL: str = "all-MiniLM-L6-v2"
    HYPERSPACE_CHAT_MODEL: str = "auto"

    # HuggingFace Inference API (primary cloud LLM)
    HF_API_KEY: str = ""
    HF_BASE_URL: str = "https://router.huggingface.co/together/v1"
    HF_TIMEOUT_SECONDS: int = 120
    HF_CHAT_MODEL: str = "meta-llama/Llama-3.3-70B-Instruct-Turbo"
    HF_DEEP_MODEL: str = "meta-llama/Llama-3.3-70B-Instruct-Turbo"

    # Anthropic / Claude (cloud LLM)
    ANTHROPIC_API_KEY: str = ""
    ANTHROPIC_BASE_URL: str = "https://api.anthropic.com"
    ANTHROPIC_TIMEOUT_SECONDS: int = 120
    ANTHROPIC_CHAT_MODEL: str = "claude-sonnet-4-6"
    ANTHROPIC_DEEP_MODEL: str = "claude-sonnet-4-6"

    # OpenAI integration (fallback cloud LLM)
    OPENAI_API_KEY: str = ""
    OPENAI_BASE_URL: str = "https://api.openai.com/v1"
    OPENAI_TIMEOUT_SECONDS: int = 120
    OPENAI_CHAT_MODEL: str = "gpt-4o"

    # OpenRouter (primary cloud LLM — Claude Sonnet via OpenAI-compatible API)
    OPENROUTER_API_KEY: str = ""
    OPENROUTER_BASE_URL: str = "https://openrouter.ai/api/v1"
    OPENROUTER_TIMEOUT_SECONDS: int = 120
    OPENROUTER_CHAT_MODEL: str = "anthropic/claude-sonnet-4"
    OPENAI_EMBED_MODEL: str = "text-embedding-3-small"

    # Hermes analyst bridge — hosted OpenAI reasoning model wrapped with spend
    # accounting + local fallback (intelligence/hermes/). This is the bridge to
    # the future fine-tuned grid-analyst-v1; not the hermes_operator daemon nor
    # the gridz4 llama node. HERMES_API_KEY falls back to OPENAI_API_KEY when
    # blank. Leave HERMES_TEMPERATURE/REASONING_EFFORT empty for reasoning
    # models (o-series / gpt-5) which reject a non-default temperature.
    HERMES_ENABLED: bool = True
    HERMES_API_KEY: str = ""
    HERMES_BASE_URL: str = ""                       # blank -> OPENAI_BASE_URL
    HERMES_MODEL: str = "gpt-4o"                     # switch to gpt-5.4 / o-series for batch reasoning
    HERMES_TIMEOUT_SECONDS: int = 120
    HERMES_MAX_COMPLETION_TOKENS: int = 4096
    HERMES_TEMPERATURE: str = ""                     # "" -> omit (required for reasoning models)
    HERMES_REASONING_EFFORT: str = ""               # "", "low", "medium", "high"
    HERMES_DAILY_SPEND_CAP_USD: float = 0.0         # 0 -> no cap (set before scheduler wiring)
    HERMES_LEDGER_PATH: str = "outputs/hermes/spend_ledger.json"
    HERMES_PRICE_INPUT_PER_MTOK: float = 2.50       # USD/1M input tokens (estimate for cap)
    HERMES_PRICE_OUTPUT_PER_MTOK: float = 10.00     # USD/1M output tokens (incl. reasoning)
    HERMES_FALLBACK_TIER: str = "reason"            # llm.router tier for offline fallback
    # Backend: "openai" (API key, per-token) or "codex" (Codex CLI, ChatGPT-
    # subscription auth — the only path to GPT-5.5). The codex backend shells
    # out to `codex exec`; auth is whatever `codex login` set on the host, so
    # no key lives in .env and there is no per-token USD cap (plan rate limits).
    HERMES_BACKEND: str = "openai"                  # openai | codex
    HERMES_CODEX_BIN: str = "codex"                 # Codex CLI binary (PATH or absolute)
    HERMES_CODEX_MODEL: str = ""                    # blank -> Codex default (GPT-5.5)
    HERMES_CODEX_TIMEOUT_SECONDS: int = 240
    HERMES_CODEX_EXTRA_ARGS: str = ""               # extra `codex exec` flags (shlex-split)
    # LLM second-opinion review of active hypotheses (scripts/hermes_llm_hypothesis_review.py).
    # DORMANT by default — advisory layer on top of the free deterministic 30-min scorer.
    # Use the API-key lane + HERMES_DAILY_SPEND_CAP_USD for unattended runs.
    HERMES_HYPO_LLM_ENABLED: bool = False           # gate the LLM hypothesis second-opinion
    HERMES_HYPO_LLM_LIMIT: int = 10                 # top-N highest-conviction active hypos per run

    # Ollama on grid-svr (qwen3.8:27b, gemma3:12b, qwen3-vl, nomic-embed-text)
    OLLAMA_BASE_URL: str = "http://localhost:11434"
    OLLAMA_ENABLED: bool = True
    OLLAMA_TIMEOUT_SECONDS: int = 120
    OLLAMA_CHAT_MODEL: str = "qwen3.8:27b"
    OLLAMA_EMBED_MODEL: str = "nomic-embed-text"

    # Remote Ollama nodes — added 2026-05-09. Each has its own URL +
    # default model so the LLM router can fan out across the cluster.
    #
    # Retired 2026-11-06 (fleet audit 2026-11-05 ~23:55Z): panda, ocr-node,
    # koala and z400 no longer answer from grid-svr — koala times out after
    # 5 s, z400 is not a tailnet peer, ocr-node and panda are offline. They
    # are disabled by default and absent from every automatic chain in
    # llm/router.py; the factories stay so an operator can opt one back in
    # explicitly (ENABLED=true plus an explicit provider= or chain entry).
    OLLAMA_PANDA_BASE_URL: str = ""
    OLLAMA_PANDA_ENABLED: bool = False
    OLLAMA_PANDA_TIMEOUT_SECONDS: int = 240
    # Pascal P100 (sm_60) cannot use bf16 native, mxfp8 (sm_89+), or
    # nvfp4 (sm_120). Q4_K_M is the highest-quality quant available for
    # qwen3.6 on Pascal — the coding variant only ships as bf16/mxfp8/
    # nvfp4 so we use the general 27b model for both general + coding.
    OLLAMA_PANDA_CHAT_MODEL: str = "qwen3.6:27b-q4_K_M"

    OLLAMA_OCR_BASE_URL: str = "http://ocr-node:11434"
    OLLAMA_OCR_ENABLED: bool = False  # retired 2026-11-06 — offline
    OLLAMA_OCR_TIMEOUT_SECONDS: int = 120
    # ocr-node has 2× 8GB Ampere — gemma3:12b-it-q4_K_M (~7GB) replaces
    # gemma2:9b after the 2026-05-09 cluster refresh. Vision models on
    # ocr-node (qwen2.5vl:7b, minicpm-v:8b) are not in the standard chain.
    OLLAMA_OCR_CHAT_MODEL: str = "gemma3:12b-it-q4_K_M"

    # koala — 2× GTX TITAN X Maxwell 12 GB. Card 0 hosts Ollama
    # (gemma2:9b chat + nomic-embed-text embeddings); card 1 is reserved
    # for Whisper transcription + Kokoro TTS. Maxwell sm_52 cannot run
    # flash-attn or NVFP4, but excels at small dense inference and
    # embedding generation.
    OLLAMA_KOALA_BASE_URL: str = "http://koala:11434"
    OLLAMA_KOALA_ENABLED: bool = False  # retired 2026-11-06 — 5 s timeouts
    OLLAMA_KOALA_TIMEOUT_SECONDS: int = 120
    OLLAMA_KOALA_CHAT_MODEL: str = "gemma3:12b-it-q4_K_M"
    OLLAMA_KOALA_EMBED_MODEL: str = "nomic-embed-text"

    # z400 — workstation with a 12GB GPU running Ollama. 7B Q4 model
    # (qwen2.5:7b-instruct-q4_K_M, ~5GB resident) leaves room on the
    # card for fast inference. Best fit for high-throughput narrative
    # tasks (postmortem narration, signal interpretation) where 7B is
    # enough and we want low per-request latency. Vision models
    # (minicpm-v:8b, qwen2.5vl:7b) also present but not routed through
    # the standard chain — callers override ``model=`` for vision.
    OLLAMA_Z400_BASE_URL: str = "http://z400:11434"
    OLLAMA_Z400_ENABLED: bool = False  # retired 2026-11-06 — not a tailnet peer
    OLLAMA_Z400_TIMEOUT_SECONDS: int = 120
    OLLAMA_Z400_CHAT_MODEL: str = "qwen2.5:7b-instruct-q4_K_M"
    OLLAMA_Z400_EMBED_MODEL: str = "nomic-embed-text"

    # Ollama on gridz4 (:11434) — distinct from the llama.cpp server on the
    # same box (LLAMACPP_Z4_BASE_URL, gridz4:8080). Verified 2026-09-10 from
    # grid-svr: peer active on a direct connection, serving
    # `nomic-embed-text:latest` alongside qwen3-vl/qwen3:8b.
    #
    # This is the primary embedding node. It is the only *separate* tailnet
    # machine currently answering with an embedding model — koala has been
    # offline 48 days and z400 is no longer a tailnet peer at all — so it is
    # what satisfies the operator's "use another machine on the tailnet".
    OLLAMA_Z4_BASE_URL: str = "http://gridz4:11434"
    OLLAMA_Z4_ENABLED: bool = True
    OLLAMA_Z4_TIMEOUT_SECONDS: int = 120
    OLLAMA_Z4_CHAT_MODEL: str = "qwen3:8b"
    OLLAMA_Z4_EMBED_MODEL: str = "nomic-embed-text"

    # Ollama on i7gen10 (RTX 2060 6 GB) — the second embedding node, added
    # 2026-11-06. Verified from grid-svr 2026-11-05: Ollama answers on the
    # tailnet IP below (OLLAMA_HOST is bound to it, not to localhost) with
    # qwen2.5:7b-instruct; nomic-embed-text must be pulled there before it can
    # embed (ops-s2-llm-env.sh does that). Until then embed() gets a miss from
    # it and moves on to the next node.
    OLLAMA_I7GEN10_BASE_URL: str = "http://100.98.109.92:11434"
    OLLAMA_I7GEN10_ENABLED: bool = True
    OLLAMA_I7GEN10_TIMEOUT_SECONDS: int = 120
    OLLAMA_I7GEN10_CHAT_MODEL: str = "qwen2.5:7b-instruct"
    OLLAMA_I7GEN10_EMBED_MODEL: str = "nomic-embed-text"

    # Local Kokoro TTS for the on-demand audio briefing
    # (intelligence/audio_briefing.py). Kokoro-FastAPI, OpenAI-compatible
    # ``POST /v1/audio/speech`` returning MP3. Verified 2026-10-01Z: gridz4
    # (HP Z4 G4) runs it as the docker container ``kokoro-tts-cpu``
    # (ghcr.io/remsky/kokoro-fastapi-cpu) on :8880 with 67 voices; grid-svr
    # reaches it at http://gridz4:8880. The old koala:8091 server has been
    # offline since ~2026-07-25. Empty URL = not configured: the briefing is
    # text-only and says so. Paid TTS is never a fallback for a local failure.
    GRID_KOKORO_URL: str = ""
    GRID_KOKORO_VOICE: str = "af_heart"
    # Read timeout for one synthesis. ~24s measured for a 234-word script on
    # gridz4 CPU; 60s leaves headroom while staying well inside the ~100s
    # Cloudflare origin limit once LLM script time is added.
    GRID_KOKORO_TIMEOUT_SECONDS: float = Field(60.0, gt=0, le=600)
    # Writable directory for briefing MP3 + JSON sidecars. Empty = automatic:
    # /data/grid_v4/briefings when running from an immutable release
    # (grid_release.releases/<sha>), else <checkout>/outputs/briefings.
    GRID_BRIEFING_DIR: str = ""

    @field_validator("GRID_KOKORO_TIMEOUT_SECONDS", mode="before")
    @classmethod
    def _coerce_blank_kokoro_timeout(cls, v: object) -> object:
        """Blank, non-finite or out-of-range (<=0, >600) values keep the 60s
        default instead of crashing grid-api startup over an optional
        feature; non-numeric garbage still raises so a real typo is seen."""
        if isinstance(v, str):
            if not v.strip():
                return 60.0
            try:
                num = float(v)
            except ValueError:
                return v
        elif isinstance(v, (int, float)) and not isinstance(v, bool):
            num = float(v)
        else:
            return v
        if not math.isfinite(num) or num <= 0 or num > 600:
            return 60.0
        return num

    # koala card 1 — whisper.cpp Vulkan transcription server (port 8092).
    # whisper-large-v3-turbo model, runs on GTX TITAN X via Vulkan backend.
    WHISPER_BASE_URL: str = "http://koala:8092"
    WHISPER_ENABLED: bool = True

    # Generic llama.cpp provider (``llamacpp``). Despite the grid-svr IP this
    # is NOT the 3090: 100.75.185.36:8086 is a socket proxy to gridz4:8086,
    # i.e. the same gridz4 Qwen3.8-27B box as LLAMACPP_Z4_BASE_URL (fleet
    # audit 2026-11-05). The old :8081 shim is gone — nothing listens there.
    # grid-svr's own RTX 3090 is LLAMACPP_ORACLE_BASE_URL (127.0.0.1:18081).
    # Timeout MUST be < HERMES cycle timeout (600s in scripts/hermes_operator.py)
    # so that when Hermes blacklists a slow cycle, the in-flight HTTP call
    # also unwinds and the thread exits — otherwise we leak one stuck
    # thread per timed-out cycle, each holding a parallel slot on the LLM
    # server. Diagnosed 2026-05-07: 80+ leaked threads after 14h, server
    # bombarded, every fresh cycle blocked. 300s is plenty for normal
    # generation; queue depth >300s means the LLM is overloaded and
    # backing off is the right call.
    LLAMACPP_BASE_URL: str = "http://100.75.185.36:8086"
    LLAMACPP_ENABLED: bool = True
    LLAMACPP_TIMEOUT_SECONDS: int = 300
    LLAMACPP_CHAT_MODEL: str = "Qwen3.8-27B-Q4_K_M"
    LLAMACPP_EMBED_MODEL: str = "Qwen3.8-27B-Q4_K_M"

    # grid-svr's RTX 3090 (``llamacpp_oracle``): Qwen3.8-27B Q4_K_M served by
    # grid-hermes-3090-oracle.service on 127.0.0.1:18081 (OpenAI-compatible
    # llama-server, model alias "oracle", 1 slot, n_ctx 8192 — verified
    # 2026-11-05 via /health + /v1/models + /props). Loopback only, so only
    # processes on grid-svr can reach it; elsewhere it refuses fast and the
    # router cools it down. It is the independent fallback for ORACLE (after
    # gridz4) and the second choice for REASON. Hermes shares the slot.
    LLAMACPP_ORACLE_BASE_URL: str = "http://127.0.0.1:18081"
    LLAMACPP_ORACLE_ENABLED: bool = True
    LLAMACPP_ORACLE_TIMEOUT_SECONDS: int = 300
    LLAMACPP_ORACLE_CHAT_MODEL: str = "oracle"
    # Must fit inside LLAMACPP_ORACLE_TIMEOUT_SECONDS at the server's real
    # throughput (~27 tok/s) or every full-length call orphans mid-generation
    # and holds the single llama slot, bombarding the server. 6000 tok ~= 220s.
    # min=0 drops the forced floor so short tasks finish fast. (.env overrides these)
    LLAMACPP_ORACLE_NUM_PREDICT: int = 6000
    LLAMACPP_ORACLE_MIN_NUM_PREDICT: int = 0

    # llama.cpp QUICK-tier provider (``llamacpp_quick``). Its old redbox
    # default (100.126.129.45:8080) is dead, so there is no default host any
    # more: blank URL or ENABLED=false means the factory returns None. The live
    # .env points it at gridz4:8080 explicitly. Not in any automatic chain.
    LLAMACPP_QUICK_BASE_URL: str = ""
    LLAMACPP_QUICK_ENABLED: bool = False
    LLAMACPP_QUICK_TIMEOUT_SECONDS: int = 120
    LLAMACPP_QUICK_CHAT_MODEL: str = "qwen3.8-27b"

    # threadripper RTX A2000 fast model (``llamacpp_threadripper``, W2-9):
    # primary of Tier.QUICK and LOCAL's first fallback after gridz4. Off until
    # the ops script enables it; the URL is threadripper's tailnet IP. It sits
    # behind Tailscale's relay from grid-svr, hence its own connect timeout.
    LLAMACPP_THREADRIPPER_ENABLED: bool = False
    LLAMACPP_THREADRIPPER_BASE_URL: str = "http://100.78.68.72:8088"
    LLAMACPP_THREADRIPPER_CHAT_MODEL: str = "quick"
    LLAMACPP_THREADRIPPER_TIMEOUT_SECONDS: int = 60
    LLAMACPP_THREADRIPPER_NUM_PREDICT: int = 512
    LLAMACPP_THREADRIPPER_CONNECT_TIMEOUT_SECONDS: float = 6.0

    # x99-hex Qwen3.8-27B (``llamacpp_x99``, S5): independent REASON/ORACLE
    # fallback after the gridz4 proxy. Site B — relayed from grid-svr (1.4–2 s
    # RTT, ~3 MB/s) — so longer request and connect timeouts. Off until the
    # ops script enables it.
    LLAMACPP_X99_ENABLED: bool = False
    LLAMACPP_X99_BASE_URL: str = "http://100.99.56.77:8086"
    LLAMACPP_X99_CHAT_MODEL: str = "Qwen3.8-27B-Q4_K_M"
    LLAMACPP_X99_TIMEOUT_SECONDS: int = 360
    LLAMACPP_X99_NUM_PREDICT: int = 512
    LLAMACPP_X99_CONNECT_TIMEOUT_SECONDS: float = 6.0

    # Total wall-clock budget (seconds) for one /chat/compose request's whole
    # LLM attempt (local card + any paid failover) — api/routers/chat.py's
    # _resilient_chat. Defaults to 18s, unchanged from the pre-fail-fast
    # per-candidate timeout, until a healthy-card timing baseline is measured
    # via ops-exec (scripts/smoke_dad_path.py's `compose:` substeps print
    # elapsed ms) — lower it once that data exists. Compose logs the elapsed
    # ms and answering label on every successful call so that measurement can
    # be taken from production logs. See PR #453.
    COMPOSE_LLM_BUDGET_S: float = 18.0

    # Total wall-clock budget (seconds) for the LLM part of one non-streaming
    # /chat/ask request (picking a client, the answer, and the A/B arm when paid
    # LLMs are allowed) — api/routers/chat.py's _ask_grid_impl. 90s fits a full
    # 2000-token answer at ~27 tok/s (~75s) and, after the context gather's own
    # 15s cap, still ends inside Cloudflare's 125s limit.
    ASK_LLM_BUDGET_S: float = 90.0

    # llama.cpp REASON-tier remote server (gridz4 node — Qwen3.8-27B Q4_K_M + mmproj, Tailscale-reachable)
    LLAMACPP_Z4_BASE_URL: str = "http://gridz4:8080"
    LLAMACPP_Z4_ENABLED: bool = True
    LLAMACPP_Z4_TIMEOUT_SECONDS: int = 180
    LLAMACPP_Z4_CHAT_MODEL: str = "Qwen3.8-27B-Q4_K_M"
    LLAMACPP_Z4_NUM_PREDICT: int = 512
    LLAMACPP_Z4_MIN_NUM_PREDICT: int = 0
    LLAMACPP_Z4_REASONING_HEADROOM: int = 0

    # llama.cpp BATCH-tier CPU server on grid-svr (DeepSeek-V4-Flash 158B Q4_K_M, port 8082).
    # Non-interactive heavy reasoning only — slow (~5 tok/sec) but free + powerful.
    # Opt-in: only Tier.BATCH callers reach this; never auto-added to interactive
    # tier fallbacks (would block deep_dive / audio briefing / regression eval otherwise).
    # The legacy `.env` var ``LLM_BATCH_BASE_URL`` was renamed to ``LLAMACPP_BATCH_BASE_URL``
    # to match the established LLAMACPP_* convention used by oracle/quick/z4 tiers.
    LLAMACPP_BATCH_BASE_URL: str = "http://localhost:8082"
    LLAMACPP_BATCH_ENABLED: bool = False
    LLAMACPP_BATCH_TIMEOUT_SECONDS: int = 600
    LLAMACPP_BATCH_CHAT_MODEL: str = "DeepSeekV4-Flash-158B-Q4_K_M"

    # ------------------------------------------------------------------
    # Embeddings — tailnet GPU Ollama nodes only.
    #
    # Until 2026-09-10 embeddings went to the CPU-only llama.cpp unit on
    # grid-svr :8080 (via HYPERSPACE_BASE_URL), which was never started with
    # ``--embeddings`` — every call returned HTTP 501 and the error log filled
    # with `POST /v1/embeddings … 501`. Per the operator directive of the same
    # day ("no CPU-only Qwens — use another machine on the tailnet"), that unit
    # is retired and embeddings resolve through EMBED_PROVIDER_CHAIN instead.
    #
    # Order is by verified reachability, then by GPU contention.
    #
    # Probed from grid-svr 2026-11-05 (/api/tags):
    #   ollama_z4       gridz4:11434          ACTIVE, nomic-embed-text  <- primary
    #   ollama_i7gen10  100.98.109.92:11434   ACTIVE (RTX 2060), needs the
    #                                         nomic-embed-text pull     <- second
    #   ollama          localhost             ACTIVE, nomic-embed-text  <- last resort
    # koala (5 s timeouts) and z400 (not a peer) were dropped 2026-11-06.
    #
    # grid-svr is last because its Ollama shares the RTX 3090 with the
    # ORACLE llama-server, and embedding batches there would evict the 27B
    # chat model.
    #
    # ``llm.router.embed()`` walks this list and returns None when no node
    # answers (graceful degradation — never raises). Per-node embed models are
    # declared with their nodes above (OLLAMA_Z4_EMBED_MODEL, etc.).
    EMBED_PROVIDER_CHAIN: str = "ollama_z4,ollama_i7gen10,ollama"
    EMBED_MODEL: str = "nomic-embed-text"

    # Provider health policy (llm/router.py). Every local-node HTTP call uses
    # this TCP connect timeout, so a black-holed host (koala answered nothing
    # for 5 s per call) costs at most this long. A provider whose last call was
    # refused — health probe failed, embed raised or came back empty — is then
    # skipped for LLM_PROVIDER_COOLDOWN_SECONDS before it is tried again, so a
    # dead node cannot stall every call in the chain.
    LLM_CONNECT_TIMEOUT_SECONDS: float = 2.0  # clamped to (0, 30] by the router
    LLM_PROVIDER_COOLDOWN_SECONDS: float = 120.0  # clamped to [0, 3600] by the router
    # How often grid-api checks that the local model servers really answer
    # (llm/liveness.py, shown by /api/v1/system/health). 0 switches it off;
    # other values are kept between 30 and 3600.
    LLM_LIVENESS_INTERVAL_SECONDS: float = 300.0
    # llama-server addresses that lead to one GPU: commas within a group,
    # semicolons between groups. When one hangs, the others in its group must
    # show that they answer before they are used. grid-svr:8086 is a proxy to
    # gridz4.
    LLAMACPP_SAME_GPU_URLS: str = "http://gridz4:8080,http://100.75.185.36:8086"

    # Google Gemini (paid frontier — gated by GRID_ALLOW_PAID_LLM like every
    # other paid provider). Placed ahead of openrouter in the chat fallback
    # chains per the operator's "if you can make Gemini do the work, that is
    # best". Key lives in /etc/grid/gemini.env on grid-svr; never commit it.
    GEMINI_BASE_URL: str = "https://generativelanguage.googleapis.com/v1beta"
    GEMINI_CHAT_MODEL: str = "gemini-2.5-flash"
    GEMINI_TIMEOUT_SECONDS: int = 120

    # Auth
    GRID_MASTER_PASSWORD_HASH: str = ""
    GRID_JWT_SECRET: str = ""
    GRID_JWT_EXPIRE_HOURS: int = 168
    GRID_ALLOWED_ORIGINS: str = ""  # Empty = use api/main.py env-aware defaults. NEVER "*" with credentials.

    # Prediction markets
    POLYMARKET_API_KEY: str = ""
    POLYMARKET_PRIVATE_KEY: str = ""
    KALSHI_EMAIL: str = ""
    KALSHI_PASSWORD: str = ""

    # TradingAgents integration
    AGENTS_ENABLED: bool = False
    AGENTS_LLM_PROVIDER: str = "openai"  # openai | llamacpp | hyperspace | anthropic
    AGENTS_LLM_MODEL: str = "auto"
    AGENTS_OPENAI_API_KEY: str = ""
    AGENTS_ANTHROPIC_API_KEY: str = ""
    AGENTS_DEBATE_ROUNDS: int = 1
    AGENTS_DEFAULT_TICKER: str = "SPY"
    AGENTS_SCHEDULE_ENABLED: bool = False
    AGENTS_SCHEDULE_CRON: str = "0 17 * * 1-5"  # weekdays at 5 PM
    AGENTS_BACKTEST_MAX_DAYS: int = 365
    AGENTS_MIN_DEBATE_ROUNDS: int = 1
    AGENTS_MAX_DEBATE_ROUNDS: int = 5
    AGENTS_DEBATE_SCALE_THRESHOLD: float = 0.2  # position size at which max rounds kick in
    AGENTS_PERSONA: str = "balanced"

    # AI-Trader integration (HKUDS/AI-Trader multi-agent signal marketplace)
    AI_TRADER_ENABLED: bool = False
    AI_TRADER_BASE_URL: str = ""               # e.g. http://localhost:8000
    AI_TRADER_API_KEY: str = ""                 # Bearer token for AI-Trader API
    AI_TRADER_TOP_AGENTS: int = 10              # Number of top agents to follow
    AI_TRADER_MAX_SIGNALS: int = 200            # Max signals per feed poll
    AI_TRADER_MARKET_FILTER: str = "stocks"     # stocks | crypto | forex | options | ""

    # Circuit breaker (signal executor)
    CIRCUIT_BREAKER_THRESHOLD: int = 3       # consecutive failures before halting
    CIRCUIT_BREAKER_COOLDOWN_HOURS: int = 24  # hours before probation

    # Wave 3 held-writer jobs (owner decision 2026-09-28, see
    # GRID-WAVE3-HELD-WRITERS-TRIAGE-20260927.md §6 "Held-category writers
    # still running in grid-intelligence"). These three `intelligence/
    # scheduler.py` jobs kept running unattended in the same held categories
    # Hermes already refuses to schedule (model/weight-registry writes,
    # unvalidated hypothesis discovery, paper trading on hypothesis-derived
    # strategies). Each defaults OFF; `intelligence/scheduler.py` never
    # registers the job with `schedule` unless its flag is explicitly set,
    # so it is not dispatched, not attempted, and never timed — mirroring
    # the DAILY_INTEL_INITIAL_ALLOWLIST "held" semantics in
    # scripts/hermes_operator.py. Re-enabling one is a reviewed code/config
    # change, not a runtime toggle on the server.
    #
    # - GRID_ENABLE_SCANNER_WEIGHTS_JOB gates the weekly
    #   `_options_tracker` -> `trading.options_tracker.run_improvement_cycle`
    #   job, which writes `scanner_weights` (last observed write 2026-09-25).
    # - GRID_ENABLE_BULK_HYPOTHESIS_JOB gates the nightly (02:45)
    #   `_nightly_research` -> `analysis.research_agent.run_full_research`
    #   job, which built 77,261 hypotheses a night and was failing to insert
    #   them into `hypothesis_registry`.
    # - GRID_ENABLE_LEGACY_PAPER_TRADING_JOB gates the hourly
    #   `_paper_trading_signals` -> `trading.signal_executor.execute_signals`
    #   job, which trades `hypothesis_registry`-derived strategies on
    #   contaminated `*_full` resolved features with no future-date bound.
    GRID_ENABLE_SCANNER_WEIGHTS_JOB: bool = False
    GRID_ENABLE_BULK_HYPOTHESIS_JOB: bool = False
    GRID_ENABLE_LEGACY_PAPER_TRADING_JOB: bool = False

    # Taiwan Strait OSINT job (owner decision 2026-09-29, GRID-STALE-SOURCES-
    # AUDIT-20260929.md §2D / §5 row 5). `intelligence/scheduler.py`'s daily
    # 23:30 `_taiwan_strait_osint_daily` -> `run_taiwan_strait_puller` job
    # scrapes Taiwan MND pages that now 404; until 2026-09-29 it then wrote
    # zero-count placeholder "seed" rows into raw_series as SUCCESS. The
    # puller no longer writes placeholders, and the job stays unregistered
    # (same semantics as the Wave 3 flags above) until the scraper has a
    # working MND endpoint and this flag is set in a reviewed change.
    GRID_ENABLE_TAIWAN_STRAIT_OSINT_JOB: bool = False

    # LME warehouse job (2026-09-29, GRID-DEAD-FEEDS-FIX-20260929.md). Both
    # LME URLs answer HTTP 403 with a Cloudflare managed challenge
    # ("cf-mitigated: challenge") to any non-browser client; there is no
    # free programmatic LME endpoint and GRID does not bypass bot checks.
    # The daily 09:00 `_lme_warehouse_daily` job therefore stays
    # unregistered until a legitimate endpoint exists and this flag is set
    # in a reviewed change.
    GRID_ENABLE_LME_WAREHOUSE_JOB: bool = False

    # Sentiment learned-weight promotion (source review on PR #903,
    # 2026-10-23). The daily `_sentiment_outcomes_daily` closer in
    # intelligence/scheduler.py records outcomes on sentiment_predictions
    # through `score_past_predictions(update_weights=False)`; the Bayesian
    # `_update_weights` step, which inserts a new sentiment_weights version
    # that every later compute_sentiment() consumes, is a model/weight-
    # registry write in the same held category as the Wave 3 flags above.
    # It stays off for the scheduled closer until this flag is set in a
    # reviewed change. The historical run_sentiment_cycle / grid_cron.sh
    # contract (scoring followed by promotion) is unchanged by this flag.
    GRID_ENABLE_SENTIMENT_WEIGHT_PROMOTION: bool = False

    # evaluation.signal_outcomes.score_forward: each trust cycle appends the
    # corrected (SESSION_EVALUATION_VERSION) outcome of recent signal_sources rows to
    # the additive signal_source_outcomes table. signal_sources.outcome and
    # every consumer of it are untouched. Off until an operator turns it on.
    GRID_ENABLE_SIGNAL_OUTCOME_FORWARD_SCORING: bool = False

    # S16 learning loop (docs/research/prune-rule-v1-preregistration.md).
    # GRID_TRUST_USE_CORRECTED_OUTCOMES: trust_scorer.update_trust_scores /
    # get_trusted_sources / detect_convergence read signal_source_outcomes
    # (SESSION_EVALUATION_VERSION) instead of the legacy signal_sources.outcome.
    # CORRECT = hit, WRONG = miss; NO_MOVE, INELIGIBLE and unscored count as
    # neither. Off until Anik decides to flip it.
    GRID_TRUST_USE_CORRECTED_OUTCOMES: bool = False
    # GRID_TRUST_PRUNE_NO_EDGE: units an operator-approved prune list
    # (GRID_TRUST_PRUNE_LIST_PATH, written by scripts/edge_report.py as a
    # candidate and copied into place by hand) marks NO_EDGE / ANTI_EDGE get
    # weight 0 in the convergence conviction layer, detect_convergence and
    # get_trusted_sources. Never up-weights; never automatic.
    GRID_TRUST_PRUNE_NO_EDGE: bool = False
    GRID_TRUST_PRUNE_LIST_PATH: str = ""

    # W3-2 (2026-11-06): the intelligence scheduler's 5-minute tick that
    # precomputes the slowest API read endpoints into api_precomputed_results
    # (intelligence/api_precompute.py). Those endpoints only read the table,
    # so turning this off freezes them at their last result (served with
    # its real age, labelled stale). Kill switch; on by default.
    GRID_API_PRECOMPUTE_ENABLED: bool = True

    # Paid LLM providers (openai, openrouter, anthropic, huggingface) are hard-gated
    # OFF unless this is explicitly True. Declared here because llm/router.py reads
    # it via getattr(settings, ...) and pydantic-settings only binds env vars to
    # declared fields (extra="ignore") — until 2026-09-10 the flag could never be
    # turned on for the router. Set GRID_ALLOW_PAID_LLM=true in the environment to
    # opt in; the Hermes bridge (intelligence/hermes/config.py) reads os.getenv
    # directly and already honoured it.
    GRID_ALLOW_PAID_LLM: bool = False

    @field_validator(
        "GRID_ALLOW_PAID_LLM",
        "GRID_ENABLE_SCANNER_WEIGHTS_JOB",
        "GRID_ENABLE_BULK_HYPOTHESIS_JOB",
        "GRID_ENABLE_LEGACY_PAPER_TRADING_JOB",
        "GRID_ENABLE_TAIWAN_STRAIT_OSINT_JOB",
        "GRID_ENABLE_LME_WAREHOUSE_JOB",
        "GRID_ENABLE_SENTIMENT_WEIGHT_PROMOTION",
        "GRID_ENABLE_SIGNAL_OUTCOME_FORWARD_SCORING",
        "GRID_TRUST_USE_CORRECTED_OUTCOMES",
        "GRID_TRUST_PRUNE_NO_EDGE",
        "GRID_API_PRECOMPUTE_ENABLED",
        "SCHWAB_PRIVATE_QUOTES_ENABLED",
        "GAMMA_WATCH_PRIVATE_VIEWS_ENABLED",
        "SCHWAB_PRIVATE_GEX_BOARD_ENABLED",
        mode="before",
    )
    @classmethod
    def _coerce_blank_bool_flag(cls, v: object) -> object:
        """Treat a blank/whitespace env value as False instead of raising.

        Pydantic's built-in bool coercion accepts "0"/"false"/"no"/"off"
        (and the true-ish equivalents) but rejects "" outright with a
        ValidationError -- so e.g. ``GRID_ALLOW_PAID_LLM=`` (present but
        empty, e.g. a templated .env line, or a shell var substituted in
        unset) would crash the whole app at startup instead of leaving the
        gate closed, which is exactly the fail-safe every flag on this
        validator exists to guarantee (originally #699 for
        GRID_ALLOW_PAID_LLM; extended here to the Wave 3 held-writer job
        flags, which are default-off gates of the same shape). Anything
        else (including an already-bool value, or genuine garbage like
        "maybe") is passed through unchanged for pydantic's own validator
        to handle -- so a real typo still raises instead of silently
        resolving to a boolean.
        """
        if isinstance(v, str):
            s = v.strip().lower()
            if s in ("", "0", "false", "no", "off"):
                return False
            if s in ("1", "true", "yes", "on"):
                return True
        return v

    # Gemma 4 main server is disabled until a live port-8080 Gemma service is restored.
    # The Gemma micro endpoints below remain separate and active.
    GEMMA_BASE_URL: str = "http://localhost:8080"
    GEMMA_ENABLED: bool = False
    GEMMA_PRIMARY: bool = False
    GEMMA_TIMEOUT_SECONDS: int = 180
    GEMMA_CHAT_MODEL: str = "gemma-4-31B-it-Q4_K_M"
    GEMMA_EMBED_MODEL: str = "gemma-4-31B-it-Q4_K_M"

    # Gemma 3 270M micro models (CPU — task-specific fine-tuned)
    GEMMA_MICRO_CLASSIFIER_URL: str = "http://localhost:8082"
    GEMMA_MICRO_NARRATOR_URL: str = "http://localhost:8083"
    GEMMA_MICRO_EXTRACTOR_URL: str = "http://localhost:8084"
    GEMMA_MICRO_MAPPER_URL: str = "http://localhost:8085"

    # TimesFM (Google time-series foundation model)
    TIMESFM_ENABLED: bool = True
    TIMESFM_MODEL_NAME: str = "google/timesfm-2.0-200m-pytorch"
    TIMESFM_BACKEND: str = "gpu"             # gpu | cpu | tpu
    TIMESFM_CONTEXT_LENGTH: int = 512        # max historical steps
    TIMESFM_HORIZON: int = 7                 # default forecast days

    # AutoBNN (Google — interpretable signal decomposition)
    AUTOBNN_ENABLED: bool = True
    AUTOBNN_NUM_SAMPLES: int = 200
    AUTOBNN_NUM_CHAINS: int = 2
    AUTOBNN_SEED: int = 42

    # A2A Protocol (agent-to-agent communication)
    A2A_ENABLED: bool = True
    A2A_BASE_URL: str = "https://grid.stepdad.finance"

    # x402 Agent Micropayments (AP2 + Coinbase on Base L2)
    X402_ENABLED: bool = False
    X402_NETWORK: str = "base"               # base | base-sepolia
    X402_TOKEN: str = "USDC"
    X402_RECEIVER_ADDRESS: str = ""           # GRID's USDC address on Base
    X402_PRICE_FORECAST: float = 0.01         # USD per forecast call
    X402_PRICE_PREDICTION: float = 0.02       # USD per oracle prediction
    X402_PRICE_SIGNAL: float = 0.01           # USD per signal query
    X402_PRICE_REGIME: float = 0.005          # USD per regime check
    X402_PRICE_ACTOR: float = 0.02            # USD per actor query
    X402_PRICE_OPTIONS: float = 0.02          # USD per options flow query

    # BitNet (1-bit ternary LLM — ultra-fast CPU inference, disabled by default)
    BITNET_BASE_URL: str = "http://localhost:8090"
    BITNET_ENABLED: bool = False
    BITNET_TIMEOUT_SECONDS: int = 120
    BITNET_CHAT_MODEL: str = "bitnet-b1.58-2B-4T"
    BITNET_EMBED_MODEL: str = "bitnet-b1.58-2B-4T"

    # LLM task router — providers: openai | huggingface | anthropic | ollama | llamacpp | llamacpp_quick | llamacpp_z4 | openrouter | bitnet
    LLM_ROUTER_ENABLED: bool = True
    # All three tiers lead with gridz4; the router's fallback chains then try
    # grid-svr's RTX 3090 (llamacpp_oracle) for ORACLE and REASON.
    LLM_LOCAL_PROVIDER: str = "llamacpp_z4"  # LOCAL tier — gridz4 Qwen3.8-27B
    LLM_REASON_PROVIDER: str = "llamacpp_z4"  # REASON tier — gridz4, then the 3090
    LLM_ORACLE_PROVIDER: str = "llamacpp_z4"  # ORACLE tier — gridz4, then the 3090
    LLM_RESEARCH_PROVIDER: str = "llamacpp_x99"  # RESEARCH tier — x99-hex, then gridz4, the 3090 last
    # Tier.QUICK primary (short classification/extraction). Distinct from the
    # legacy LLM_QUICK_PROVIDER below, which is LOCAL's fallback key.
    LLM_QUICK_TIER_PROVIDER: str = "llamacpp_threadripper"
    # LLM task queue: background (priority-3) tasks whose tier is REASON are
    # handed round-robin to these providers instead of LLM_REASON_PROVIDER.
    # grid-hermes pins REASON to the RTX 3090, and on 2026-11-12 its background
    # queue alone kept that single slot generating ~94% of the day while
    # gridz4 sat at 4% and x99-hex near 0. ``llamacpp`` is the gridz4 :8086
    # proxy; both nodes serve the same Qwen3.8-27B. A provider that is off or
    # not answering is skipped; if none answers the task uses its own tier as
    # before. Blank restores the old routing. Realtime and scheduled tasks
    # (priority 1-2) and LOCAL/ORACLE-tier tasks are never rerouted.
    LLM_TASKQUEUE_BACKGROUND_PROVIDERS: str = "llamacpp,llamacpp_x99"
    # Legacy keys — kept so old .env files don't break get_llm() fallback logic
    LLM_DEFAULT_PROVIDER: str = "llamacpp"
    LLM_QUICK_PROVIDER: str = "llamacpp"
    LLM_DEEP_PROVIDER: str = "llamacpp"

    # pmxt prediction market integration
    PMXT_ENABLED: bool = False
    PMXT_POLYMARKET_PRIVATE_KEY: str = ""
    PMXT_KALSHI_API_KEY: str = ""
    PMXT_KALSHI_PRIVATE_KEY_PATH: str = ""

    # Obsidian Vault (bidirectional knowledge layer)
    OBSIDIAN_VAULT_PATH: str = os.path.expanduser("~/Documents/Obsidian Vault")
    OBSIDIAN_SYNC_ENABLED: bool = True

    # Bookmark Intelligence Pipeline
    GROQ_API_KEY: str = ""
    GEMINI_API_KEY: str = ""
    BOOKMARKS_DB_PATH: str = os.path.expanduser("~/.ft-bookmarks/bookmarks.db")
    BOOKMARKS_OBSIDIAN_PATH: str = os.path.expanduser("~/Documents/Obsidian Vault")
    BOOKMARKS_SYNC_ENABLED: bool = True
    BOOKMARKS_SYNC_CRON: str = "23 7 * * *"  # daily 7:23 AM
    HERMES_Z4_URL: str = "http://gridz4:8080"  # gridz4 llama.cpp node, GTX 1080/P1000

    # Autoresearch (self-improvement loop)
    # Dead flag until now — nothing in the codebase read it, so it never
    # gated anything (verified 2026-09-19: grep found only this
    # declaration). Default OFF so a deployment never activates research
    # on its own; enable with env AUTORESEARCH_ENABLED=true under explicit
    # operator authorisation. See scripts/hermes_fixers.py::
    # maybe_run_autoresearch and scripts/hermes_operator.py's cycle-6 gate.
    AUTORESEARCH_ENABLED: bool = False
    AUTORESEARCH_CRON: str = "0 2 * * 1-5"   # weekdays 2 AM
    AUTORESEARCH_MAX_ITER: int = 5
    AUTORESEARCH_LAYER: str = "REGIME"

    # Stops and losses the overall kill switch could not save in the database
    # wait here (oracle/breaker_pending.py). Keep it outside the releases and
    # writable by the user that runs the GRID services: every process looks here.
    GRID_KILL_SWITCH_DIR: str = "/data/grid/run/kill-switch"

    # S11 trial ledger for scored discovered_hypotheses (intelligence.
    # hypothesis_trials). An existing analysis.ledger_steered_exploration
    # ledger file and its anchor (keep the anchor on a separate append-only
    # location). Blank -> the batch scorer writes no verdicts.
    HYPOTHESIS_TRIAL_LEDGER_PATH: str = ""
    HYPOTHESIS_TRIAL_LEDGER_ANCHOR_PATH: str = ""

    # Market-state record's sectors group (market-state/6, #1417,
    # intelligence/regime/desk_sectors.py): the desk-state SQLite file whose
    # desk_state table holds the desk-sector-state/1 rows. Opened read-only.
    # Blank, or a file that is not there -> the group reads unavailable and
    # the record is still written. Set it in the server's env file only.
    GRID_DESK_STATE_DB: str = ""

    # S&P 500 member list, refreshed copy (ingestion/sp500_membership.py): an
    # absolute path OUTSIDE the release tree, so a deploy does not replace it.
    # scripts/build_sp500_membership.py --runtime keeps it (daily timer);
    # breadth in the market-state record reads it when it is sound and not
    # behind config/sp500_membership.json. Blank, absent or refused -> the
    # committed file is read. Set it in the server's env file only.
    GRID_SP500_MEMBERSHIP_PATH: str = ""

    # Hyperliquid perp trading
    HYPERLIQUID_PRIVATE_KEY: str = ""
    HYPERLIQUID_TESTNET: bool = True
    HYPERLIQUID_MAX_POSITION_USD: float = 100.0
    HYPERLIQUID_MAX_DRAWDOWN_PCT: float = 0.20

    # Compute coordinator tenant order (scripts/compute_coordinator.py).
    # Inverted 2026-09-10 on the operator's call: OCMRI is the lowest-priority
    # tenant "for now", capped at 0 while Boogerbots runs 1-30, so GRID and
    # Boogerbots work outranks it and no yield declaration is required.
    # Set true to restore the old order, where OCMRI sat above the Boogerbots
    # band and every Boogerbots job had to declare that it yielded.
    COMPUTE_YIELD_TO_OCMRI: bool = False

    # Compute coordinator sign-in (utils/coordinator_auth.py; design, threat
    # model and rollout in docs/security/compute-coordinator-auth.md).
    # off = no checks (behaviour before the design); report = check, count and
    # log every request but refuse none; enforce = refuse unsigned, mis-signed,
    # out-of-role and off-network requests. Any other value counts as enforce.
    COMPUTE_COORDINATOR_AUTH_MODE: str = "off"
    # Coordinator host only: path to the JSON keyring (owner grid, mode 0600).
    # Re-read whenever the file changes, so rotating a secret needs no restart.
    COMPUTE_COORDINATOR_KEYRING: str = ""
    # Source addresses the coordinator accepts once sign-in is on: loopback and
    # the tailnet. Plain LAN addresses are refused.
    COMPUTE_COORDINATOR_ALLOWED_NETWORKS: str = (
        "127.0.0.0/8,::1/128,100.64.0.0/10,fd7a:115c:a1e0::/48"
    )
    COMPUTE_COORDINATOR_MAX_SKEW_SECONDS: int = 60
    # Every caller (worker, producer, assimilator, operator tools): this
    # process's key id and secret. Empty = send unsigned, as before.
    COMPUTE_COORDINATOR_KEY_ID: str = ""
    COMPUTE_COORDINATOR_SECRET: str = ""

    # Robinhood crypto trading — official key-signed Crypto Trading API
    # (trading/robinhood.py). Dry-run until ROBINHOOD_LIVE_TRADING=true.
    # Generate the keypair with `python -m trading.robinhood keygen`; the
    # public half goes into the Robinhood API-credential form.
    ROBINHOOD_API_KEY: str = ""
    ROBINHOOD_PRIVATE_KEY_B64: str = ""      # base64 Ed25519 seed; server .env only
    ROBINHOOD_LIVE_TRADING: bool = False     # Must be True to send orders
    ROBINHOOD_MAX_POSITION_USD: float = 100.0
    # Total wallet capital scripts/live_rotation_trader.py sizes rotation
    # weights against (both venues — Hyperliquid and Robinhood). Default
    # 100.0 matches the previous hardcoded TOTAL_CAPITAL constant, so this
    # is a no-op until an operator raises it.
    ROBINHOOD_ROTATION_CAPITAL_USD: float = 100.0
    ROBINHOOD_MAX_DRAWDOWN_PCT: float = 0.20
    ROBINHOOD_BASE_URL: str = "https://trading.robinhood.com"

    # Robinhood brakes (fix/robinhood-live-guards-20260924): every limit here
    # reads/writes the persisted state in trading_risk_state / trading_order_log
    # (trading/robinhood_risk_store.py) so it survives restarts, unlike the old
    # in-memory drawdown high-water mark.
    #   * Daily loss cap blocks new BUYS once today's loss from start-of-day
    #     equity reaches this fraction; sells/closes stay allowed so a position
    #     can still be de-risked.
    ROBINHOOD_MAX_DAILY_LOSS_PCT: float = 0.05
    #   * Order-rate cap: max new positions opened per UTC day.
    ROBINHOOD_MAX_ORDERS_PER_DAY: int = 6
    #   * Reject a quote older than this many seconds, measured from
    #     Robinhood's own `timestamp` field. A quote WITHOUT a venue timestamp
    #     is rejected (fail closed) -- GRID's local fetch time is never used
    #     as a stand-in. A one-sided quote (bid or ask missing/0) is rejected
    #     by the spread guard rather than scored as a 0bps spread.
    ROBINHOOD_MAX_QUOTE_AGE_S: float = 30.0
    #   * Reject an order whose (ask-bid)/mid spread exceeds this many basis
    #     points. MEASURED, not assumed: a read-only quote pull through the
    #     deployed connector (DRY_RUN) on 2026-09-24 14:23Z found Robinhood's
    #     own spread-inclusive executable gap ((ask-bid)/mid, i.e.
    #     ask_inclusive_of_buy_spread vs bid_inclusive_of_sell_spread) running
    #     ~188-190bps as NORMAL pricing: BTC 188.7bps, ETH 189.7bps,
    #     SOL 187.8bps. That matches Robinhood's own published crypto fee of
    #     ~95bps per side (2 x 95 = 190). A round trip (buy then immediately
    #     sell) costs ~1.9% before any other fee. An earlier default of 50bps
    #     was an unverified assumption ("BTC/ETH typically trade inside
    #     5-10bps") that does not hold for Robinhood's retail crypto product
    #     and would have blocked every single order. 250bps leaves headroom
    #     above the ~190bps normal range so the guard still catches genuinely
    #     abnormal widening (a flash move, an illiquid pair) rather than
    #     normal Robinhood pricing.
    ROBINHOOD_MAX_SPREAD_BPS: float = 250.0
    #   * Marketable limit orders instead of market orders when True (see
    #     trading/robinhood.py — Robinhood's Crypto Trading API supports
    #     type=limit with time_in_force="gtc", its only documented value).
    #     False keeps market orders behind the same stale-quote/spread guards.
    ROBINHOOD_USE_LIMIT_ORDERS: bool = True
    #   * Slippage added past the touch price so a marketable limit still
    #     crosses the spread and fills like a market order: buy at
    #     ask*(1+slip), sell at bid*(1-slip).
    ROBINHOOD_LIMIT_SLIPPAGE_BPS: float = 25.0
    #   * Robinhood crypto limit orders only support time_in_force="gtc" (no
    #     IOC/FOK), so a marketable limit that doesn't fill immediately would
    #     otherwise rest indefinitely. RobinhoodCryptoTrader.reconcile_stale_orders()
    #     cancels our own open orders older than this many seconds — wire it
    #     into a periodic job before ROBINHOOD_LIVE_TRADING is ever set True.
    ROBINHOOD_LIMIT_CANCEL_AFTER_S: float = 15.0
    #   * Email (alerts/email.py, gated by ALERT_EMAIL_ENABLED) fires on every
    #     LIVE order and every guard trip unconditionally. A dry-run order that
    #     passed every guard only alerts when this is also True — off by
    #     default so a normal dry-run cycle doesn't spam the inbox.
    ROBINHOOD_ALERT_ON_DRY_RUN: bool = False

    # Solana trading (AutoHedge-derived 4-agent pipeline)
    JUPITER_API_KEY: str = ""              # Unlocks Jupiter rate limits
    SOLANA_PRIVATE_KEY: str = ""           # Base58 wallet key; required for live
    SOLANA_RPC_URL: str = "https://api.mainnet-beta.solana.com"
    SOLANA_LIVE_TRADING: bool = False      # Must be True to enable live swaps
    SOLANA_MAX_POSITION_USD: float = 50.0
    SOLANA_MAX_DRAWDOWN_PCT: float = 0.20

    # Solana safety rails — thresholds for trading/solana/safety.py
    SOLANA_REQUIRE_MINT_RENOUNCED: bool = True   # Block mints with live mint auth
    SOLANA_REQUIRE_FREEZE_RENOUNCED: bool = True # Block mints with live freeze auth
    SOLANA_MAX_TOP10_HOLDER_PCT: float = 25.0    # Top-10 holders can't own > 25%
    SOLANA_MAX_PRICE_IMPACT_PCT: float = 5.0     # Max slippage on sim sell
    SOLANA_CAPITAL_PER_TRADE_USD: float = 50.0   # Upper bound per trade
    SOLANA_MAX_DAILY_USD: float = 200.0          # Daily notional cap
    SOLANA_MAX_DAILY_TRADES: int = 20            # Daily trade count cap
    SOLANA_MAX_PER_MINT_DAILY_USD: float = 75.0  # Per-mint daily cap

    # Hard blocklist — comma-separated Solana mint addresses the
    # operator has a beneficial interest in. GRID will never trade any
    # token listed here, regardless of signal. Use this for CTO coins
    # you market, bags you promote, or anything with a conflict of
    # interest. Enforced by SolanaSafetyChecker as a hard block.
    SOLANA_MINT_BLOCKLIST: str = ""

    # Top-volume universe snapshotter (ingestion/solana/top_volume.py)
    SOLANA_UNIVERSE_LIMIT: int = 250
    SOLANA_UNIVERSE_CRON: str = "0 */4 * * *"          # every 4 hours
    SOLANA_UNIVERSE_ENRICH_ON_INSERT: bool = True
    SOLANA_UNIVERSE_JUPITER_URL: str = "https://lite-api.jup.ag/tokens/v2/tag?query=verified"  # token.jup.ag retired
    SOLANA_UNIVERSE_DEX_BATCH: int = 30

    # Solana real-time ingest + cross-reference
    HELIUS_API_KEY: str = ""                       # Helius Enhanced Transactions + webhooks
    HELIUS_BASE_URL: str = "https://api.helius.xyz"
    SOLANA_FAST_ENTRY_MIN_SCORE: float = 0.40      # Gate for FastEntryPath
    SOLANA_FAST_ENTRY_BASE_SIZE: float = 0.60      # Portfolio fraction at composite=1
    SOLANA_FAST_ENTRY_REQUIRE_DEPLOYER: bool = False
    SOLANA_DEPLOYER_LOOKBACK_DAYS: int = 180
    SOLANA_DEPLOYER_GRADUATION_USD: float = 100_000.0
    SOLANA_ENRICH_WINDOW_SECONDS: int = 60

    # Telegram scanner (Solana memecoin monitoring)
    TELEGRAM_API_ID: str = ""              # From my.telegram.org
    TELEGRAM_API_HASH: str = ""            # From my.telegram.org
    TELEGRAM_PHONE: str = ""               # Phone with country code (+1...)
    TELEGRAM_CHANNELS: str = ""            # Comma-separated channel usernames
    TELEGRAM_USERS: str = ""               # JSON array for multi-user mode

    # Discord scanner (Solana memecoin monitoring)
    DISCORD_USER_TOKEN: str = ""           # Discord user token (not bot)
    DISCORD_GUILD_IDS: str = ""            # Comma-separated guild IDs
    DISCORD_CHANNEL_IDS: str = ""          # Comma-separated channel IDs
    DISCORD_USERS: str = ""                # JSON array for multi-user mode

    # Push notifications (VAPID for Web Push)
    VAPID_PRIVATE_KEY: str = ""
    VAPID_PUBLIC_KEY: str = ""
    VAPID_CLAIMS_EMAIL: str = "mailto:stepdadfinance@gmail.com"

    # Email alerts
    ALERT_EMAIL_ENABLED: bool = True
    # "GRID Options — N calls" (alerts/hundredx_digest.py). Paused 2026-11-14: from 2026-11-09 the
    # option chains it scores changed character (zero-volume rows 7 % -> 65 %, the IV-skew vote on
    # 50 of 50 calls since, 4 of 8 before), and it quoted "BUY @ ask" with the market closed. While
    # False the digest neither records a call nor sends one. Turn it back on only after the chain
    # feed is diagnosed and the rows written since 2026-11-09 are rebuilt.
    OPTIONS_DIGEST_ENABLED: bool = False
    # Research newsletter only. Supply a JSON array of two approved addresses
    # at deployment; an empty/invalid audience fails closed without falling
    # back to ALERT_EMAIL_TO. Other alert categories retain their own routing.
    RESEARCH_DIGEST_EMAIL_TO: tuple[str, ...] = ()
    ALERT_EMAIL_TO: str = "stepdadfinance@gmail.com"
    # 2026-09-10: GRID sends as the Hermes mailbox (ROADMAP Phase 15). A bare
    # "@grid-svr" sender through local Postfix is what Gmail dropped silently.
    # Auth (ALERT_SMTP_USER/PASSWORD, host smtp.<provider>, 587, TLS) lives in .env.
    ALERT_EMAIL_FROM: str = "hermes@stepdad.finance"
    ALERT_SMTP_HOST: str = "localhost"
    ALERT_SMTP_PORT: int = 25
    ALERT_SMTP_USER: str = ""
    ALERT_SMTP_PASSWORD: str = ""
    ALERT_SMTP_USE_TLS: bool = False

    # Market briefing schedules
    BRIEFING_CRON_DAILY: str = "0 6 * * 1-5"  # weekdays 6 AM
    BRIEFING_CRON_WEEKLY: str = "0 7 * * 1"   # Monday 7 AM

    # KV Cache Quantization (TurboQuant — arXiv:2504.19874)
    TURBOQUANT_ENABLED: bool = True
    TURBOQUANT_BITS: int = 3
    TURBOQUANT_MODE: str = "mse"

    # Prefect workflow orchestration
    PREFECT_API_URL: str = "http://localhost:4200/api"
    PREFECT_ENABLED: bool = True

    # Redpanda / Kafka event stream
    REDPANDA_BROKER: str = "localhost:19092"
    REDPANDA_ENABLED: bool = True

    # MinIO / S3 blob store. Credentials come from .env (or /etc/agent-hub/minio.env
    # for the hub) — never defaults; empty keys leave the blob store disabled.
    MINIO_ENDPOINT: str = "localhost:9000"
    MINIO_ACCESS_KEY: str = ""
    MINIO_SECRET_KEY: str = ""
    MINIO_SECURE: bool = False
    MINIO_REGION: str = "us-east-1"

    @property
    def DB_URL(self) -> str:
        """Construct the full PostgreSQL connection URL."""
        return (
            f"postgresql://{self.DB_USER}:{self.DB_PASSWORD}"
            f"@{self.DB_HOST}:{self.DB_PORT}/{self.DB_NAME}"
        )

    @field_validator("FRED_API_KEY")
    @classmethod
    def _check_fred_key(cls, v: str) -> str:
        """Allow empty key only in development; raise otherwise."""
        env = os.getenv("ENVIRONMENT", "development")
        if env != "development" and not v:
            raise ValueError(
                "FRED_API_KEY must be set in non-development environments. "
                "Set the FRED_API_KEY environment variable or add it to .env."
            )
        return v

    @field_validator("DB_PASSWORD")
    @classmethod
    def _check_db_password(cls, v: str) -> str:
        """Reject an empty password, and reject the literal 'changeme'
        default outside development.

        The empty-password check is deliberately UNCONDITIONAL — it does not
        gate on ENVIRONMENT. If `.env` was never sourced, ENVIRONMENT itself
        silently falls back to "development" too, so a check gated on
        `env != "development"` would never fire in exactly the scenario it
        exists to catch (see the 2026-09-13 incident: an unsourced .env
        produced DB_NAME="grid" — not the real "griddb" — with an empty
        DB_PASSWORD, and was stopped only by Postgres itself refusing
        passwordless auth, not by this application).
        """
        if not v:
            raise ValueError(
                "DB_PASSWORD is empty. This usually means .env was not "
                "sourced (or DB_PASSWORD is missing from it) — check "
                "before assuming defaults like DB_HOST/DB_NAME are safe. "
                "Set DB_PASSWORD in .env."
            )
        env = os.getenv("ENVIRONMENT", "development")
        if env != "development" and v == "changeme":
            raise ValueError(
                "DB_PASSWORD must be set in non-development environments. "
                "Set DB_PASSWORD in .env."
            )
        return v

    @field_validator("GRID_JWT_SECRET")
    @classmethod
    def _check_jwt_secret(cls, v: str) -> str:
        """Require a real JWT secret in production."""
        env = os.getenv("ENVIRONMENT", "development")
        if env == "production" and (not v or v == "dev-secret-change-me"):
            raise ValueError(
                "GRID_JWT_SECRET must be set in production. Generate one with: "
                "python -c \"import secrets; print(secrets.token_urlsafe(64))\""
            )
        return v

    def audit_api_keys(self) -> dict[str, bool]:
        """Check which optional API keys are configured.

        Returns a dict of key_name -> is_set for operator awareness.
        """
        keys = {
            "FRED_API_KEY": self.FRED_API_KEY,
            "KOSIS_API_KEY": self.KOSIS_API_KEY,
            "COMTRADE_API_KEY": self.COMTRADE_API_KEY,
            "JQUANTS_API_KEY": self.JQUANTS_API_KEY,
            "USDA_NASS_API_KEY": self.USDA_NASS_API_KEY,
            "NOAA_TOKEN": self.NOAA_TOKEN,
            "EIA_API_KEY": self.EIA_API_KEY,
            "GDELT_API_KEY": self.GDELT_API_KEY,
            "WORLDNEWS_API_KEY": self.WORLDNEWS_API_KEY,
            "SCHWAB_APP_KEY": self.SCHWAB_APP_KEY,
        }
        return {k: bool(v) for k, v in keys.items()}

    model_config = ConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


# ---------------------------------------------------------------------------
# Singleton settings instance used throughout the project
# ---------------------------------------------------------------------------
settings = Settings()

# Configure loguru
#
# Credentials are scrubbed from log output. Pullers log exception text, and a requests HTTPError carries the full
# request URL, query-string API key included. Two layers:
#   - a patcher scrubs each record's message and string extras before any sink sees it; it lives on the logger
#     core, so it also covers sinks that scripts add after log.remove();
#   - scrubbed_stderr, the console sink, scrubs the fully rendered line, which is the only place the formatted
#     traceback of log.exception()/log.opt(exception=...) exists as text. Scripts that replace the console sink
#     must add scrubbed_stderr, not sys.stderr (tests/test_log_secret_scrubbing.py enforces it). A plain file sink
#     still gets scrubbed messages and extras but an unscrubbed traceback; the git sink scrubs its own entries.
try:
    from server_log.sanitizer import Sanitizer, secret_values_from_settings

    _log_scrubber: Sanitizer | None = Sanitizer(
        secret_values_from_settings(settings), generic=False, min_secret_len=8,
    )
except Exception:
    _log_scrubber = None


# Second layer: pattern redaction (URL query strings and userinfo, auth
# headers/schemes, JWTs, hex path keys such as the FIRMS MAP_KEY, quoted and
# JSON key=value forms). The sanitizer above knows today's configured secret
# values; this catches keys it doesn't (old/rotated keys, provider tokens
# fetched at runtime). Imported once at load: a per-record import breaks
# logging wherever builtins.__import__ is patched. Fails closed: without
# utils/ (config.py copied standalone) a minimal fallback still masks query
# strings and key=value pairs, and says so once.
try:
    from utils.redaction import redact_secrets as _redact_secrets
except ImportError:
    import re as _re

    _FALLBACK_QUERY_RE = _re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://[^\s?#'\"<>]+)\?[^\s#'\"<>]*")
    _FALLBACK_ASSIGN_RE = _re.compile(
        r"(?i)\b([a-z0-9_-]*(?:key|token|secret|password|passwd|auth)[a-z0-9_-]*['\"]?\s*[=:]\s*['\"]?)"
        r"[^\s,&'\"}]+"
    )

    def _redact_secrets(text: str | None) -> str | None:  # type: ignore[misc]
        if text is None:
            return None
        text = _FALLBACK_QUERY_RE.sub(lambda m: m.group(1) + "?[REDACTED]", str(text))
        return _FALLBACK_ASSIGN_RE.sub(lambda m: m.group(1) + "[REDACTED]", text)

    sys.stderr.write(
        "WARNING: utils.redaction unavailable; config.py is using its fallback "
        "log redactor (URL query strings and key=value only)\n"
    )


def _scrub_log_text(text: str) -> str:
    if _log_scrubber is not None:
        try:
            text = _log_scrubber.scrub(text)
        except Exception:
            pass  # never let scrubbing drop a log line
    try:
        return _redact_secrets(text)
    except Exception:
        return text  # never let scrubbing drop a log line


def _scrub_log_record(record: dict) -> None:
    record["message"] = _scrub_log_text(record["message"])
    for key, value in record["extra"].items():
        if isinstance(value, str):
            record["extra"][key] = _scrub_log_text(value)


def scrubbed_stderr(message: str) -> None:
    """Console sink: writes the scrubbed rendered line to stderr."""
    # sys.stderr looked up per call, so redirected/captured stderr keeps working
    sys.stderr.write(_scrub_log_text(str(message)))


# loguru's diagnose mode prints the value of every local variable under each traceback line. Those bare values
# (an API key, an OAuth access token fetched at runtime) carry no key= prefix for the patterns to find, so it is
# off unless GRID_LOG_DIAGNOSE=1 is set for a debugging session.
LOG_DIAGNOSE = os.getenv("GRID_LOG_DIAGNOSE", "").lower() in ("1", "true", "yes")

log.remove()  # Remove default handler
log.configure(patcher=_scrub_log_record)
log.add(
    scrubbed_stderr,
    level=settings.LOG_LEVEL,
    diagnose=LOG_DIAGNOSE,
    colorize=sys.stderr.isatty(),
    format=(
        "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
        "<level>{level: <8}</level> | "
        "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> — "
        "<level>{message}</level>"
    ),
)
if _log_scrubber is None:
    log.warning("log secret scrubbing not installed: sanitizer could not be built")

# Local error sink. Writes ERROR+ records to .server-logs/errors.jsonl, which
# stays on this machine (server_log/git_sink.py). The sink was lost in
# the 709bab4 refactor — without it, .server-logs/errors.jsonl goes
# stale and the triage dashboards read empty data. Gate behind an env
# var in case a script or test wants to disable it entirely.
if os.getenv("GRID_GIT_SINK_DISABLED", "").lower() not in ("1", "true", "yes"):
    try:
        from server_log.git_sink import GitSink

        _git_sink = GitSink()
        log.add(_git_sink.write, level="ERROR", diagnose=LOG_DIAGNOSE)
        log.info("GitSink attached — errors land in .server-logs/errors.jsonl")
    except Exception as _gs_exc:
        # Never let logging setup crash the app
        log.warning("GitSink could not be attached: {e}", e=str(_gs_exc))

log.info(
    "GRID config loaded — environment={env}, db={db}",
    env=settings.ENVIRONMENT,
    db=f"{settings.DB_HOST}:{settings.DB_PORT}/{settings.DB_NAME}",
)


if __name__ == "__main__":
    print(f"DB_URL:              {settings.DB_URL}")
    print(f"FRED_API_KEY:        {'***' if settings.FRED_API_KEY else '(not set)'}")
    print(f"BLS_API_KEY:         {'***' if settings.BLS_API_KEY else '(not set)'}")
    print(f"ENVIRONMENT:         {settings.ENVIRONMENT}")
    print(f"LOG_LEVEL:           {settings.LOG_LEVEL}")
    print(f"PULL_SCHEDULE_FRED:  {settings.PULL_SCHEDULE_FRED}")
