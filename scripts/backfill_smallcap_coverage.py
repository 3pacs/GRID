#!/usr/bin/env python3
"""Backfill news coverage for small/mid-cap gem-watchlist tickers.

Why this exists
---------------
Gem-hunter cross-class checks (e.g. insider_cluster_check) require multiple
data classes (news, prices, congress, signals) over a 14-day window before a
candidate passes. Mid/small-caps like FLUT, GEHC, GLND, BHRB clear the
insider-cluster score gate (0.83-0.99) but get rejected because the broad
pullers (Polygon /news with no ticker filter, Twelve Data macro pulls)
under-cover them. This script targets them directly.

Prices are no longer fetched here (owner decision 2026-12-06: Twelve Data is
cancelled, ``ingestion/retired_feeds.py``). Every watchlist ticker is a
gem-alert ticker, so it is on the routine Tiingo list
(``TiingoPuller.gem_tickers``) and ``scripts/close_backfill_universe.py gem``
(run daily by ``grid-td-universe-backfill.service``) copies its completed
closes into ``ticker_metrics_daily``. ``--prices-only`` now does nothing.

What it does
------------
For each ticker on the watchlist:
  1. News: GET Polygon /v2/reference/news?ticker=<TICKER>&limit=50&order=desc
     over the last ``--days`` window. Upsert into ``news_articles`` with
     normalized sentiment, dedup on sha256(url)[:32]. Re-uses the same
     parsing logic as ``ingestion/altdata/polygon_news.py``.

Idempotent (ON CONFLICT DO NOTHING on news).

Usage
-----
    python3 scripts/backfill_smallcap_coverage.py \\
        --tickers FLUT,GEHC,GLND,BHRB,OPCH,SPGI,PSUS

    # Single ticker, custom window
    python3 scripts/backfill_smallcap_coverage.py --tickers FLUT --days 90

    # Watchlist file (one ticker per line, # comments OK)
    python3 scripts/backfill_smallcap_coverage.py --watchlist /etc/grid/gem-watchlist.txt
"""

from __future__ import annotations

import argparse
import hashlib
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from loguru import logger as log
from sqlalchemy import text

# Ensure grid root is on sys.path
_GRID_DIR = str(Path(__file__).resolve().parent.parent)
os.chdir(_GRID_DIR)
if _GRID_DIR not in sys.path:
    sys.path.insert(0, _GRID_DIR)

from config import settings  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402

_POLYGON_API_KEY = os.getenv("POLYGON_API_KEY", "")
_POLYGON_NEWS_URL = "https://api.polygon.io/v2/reference/news"
_REQUEST_TIMEOUT = 30
_RATE_LIMIT_DELAY = 0.3  # courtesy delay between requests
PRICES_RETIRED_NOTE = (
    "prices are not fetched here: Twelve Data retired 2026-12-06 (owner); gem/watchlist closes come from "
    "Tiingo via scripts/close_backfill_universe.py gem"
)


def _polygon_get_with_retry(url: str, params: dict, max_retries: int = 4) -> dict | None:
    """GET against Polygon with exponential backoff on 429."""
    backoff = 2.0
    for attempt in range(max_retries):
        try:
            resp = requests.get(url, params=params, timeout=_REQUEST_TIMEOUT)
            if resp.status_code == 429:
                log.info(
                    "Polygon 429 (attempt {a}); sleeping {s:.1f}s",
                    a=attempt + 1,
                    s=backoff,
                )
                time.sleep(backoff)
                backoff *= 2
                continue
            resp.raise_for_status()
            return resp.json()
        except requests.HTTPError as exc:
            log.warning("Polygon HTTP error: {e}", e=str(exc))
            return None
        except Exception as exc:
            log.warning("Polygon error: {e}", e=str(exc))
            return None
    log.warning("Polygon: exhausted retries")
    return None


# --- Polygon news helpers (mirrors ingestion/altdata/polygon_news.py) ---

def _aggregate_insight_sentiment(insights: list[dict]) -> tuple[str, float]:
    """Collapse Polygon per-ticker insights into article-level sentiment."""
    if not insights:
        return "NEUTRAL", 0.5
    counts = {"positive": 0, "negative": 0, "neutral": 0}
    for ins in insights:
        s = (ins.get("sentiment") or "").lower()
        if s in counts:
            counts[s] += 1
    total = sum(counts.values())
    if total == 0:
        return "NEUTRAL", 0.5
    if counts["positive"] > counts["negative"] and counts["positive"] > counts["neutral"]:
        winner, label = counts["positive"], "BULLISH"
    elif counts["negative"] > counts["positive"] and counts["negative"] > counts["neutral"]:
        winner, label = counts["negative"], "BEARISH"
    else:
        winner, label = max(counts["neutral"], 1), "NEUTRAL"
    confidence = min(0.95, 0.5 + (winner / total) * 0.45)
    return label, confidence


def _filter_tickers(raw: list[Any]) -> list[str]:
    out: list[str] = []
    for t in raw or []:
        if not isinstance(t, str):
            continue
        t = t.strip().upper()
        base = t.split(".")[0]
        if 1 <= len(base) <= 5 and base.isalpha():
            out.append(t)
    return out[:20]


def _fetch_polygon_news(ticker: str, days: int) -> list[dict]:
    """Fetch up to 50 newest Polygon articles for one ticker within window."""
    if not _POLYGON_API_KEY:
        log.warning("POLYGON_API_KEY missing; skipping news for {t}", t=ticker)
        return []
    published_gte = (
        datetime.now(timezone.utc) - timedelta(days=days)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")
    params = {
        "ticker": ticker,
        "limit": 50,
        "order": "desc",
        "sort": "published_utc",
        "published_utc.gte": published_gte,
        "apiKey": _POLYGON_API_KEY,
    }
    payload = _polygon_get_with_retry(_POLYGON_NEWS_URL, params)
    if payload is None:
        return []
    return payload.get("results", []) or []


def _upsert_news(conn, art: dict, target_ticker: str) -> bool:
    url = (art.get("article_url") or "").strip()
    title = (art.get("title") or "").strip()
    if not url or not title:
        return False
    dedup_hash = hashlib.sha256(url.encode("utf-8")).hexdigest()[:32]

    # Parse published_at
    published_at = None
    ts_str = art.get("published_utc")
    if ts_str:
        try:
            published_at = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
        except (TypeError, ValueError):
            published_at = None
    if published_at is None:
        published_at = datetime.now(timezone.utc)

    tickers = _filter_tickers(art.get("tickers") or [])
    # Guarantee our target ticker is in the array (Polygon should already
    # include it for ticker-filtered queries, but belt + suspenders so the
    # backfill is provably attributable to this ticker).
    if target_ticker.upper() not in tickers:
        tickers.append(target_ticker.upper())

    sentiment, confidence = _aggregate_insight_sentiment(art.get("insights") or [])
    summary = (art.get("description") or "")[:2000]
    publisher = ((art.get("publisher") or {}).get("name") or "").strip()
    if publisher:
        summary = f"[{publisher}] {summary}".strip()

    res = conn.execute(
        text(
            "INSERT INTO news_articles "
            "(dedup_hash, title, source, url, published_at, summary, "
            "tickers, sentiment, confidence) "
            "VALUES (:h, :t, :s, :u, :p, :sum, :tk, :se, :c) "
            "ON CONFLICT (dedup_hash) DO NOTHING"
        ),
        {
            "h": dedup_hash,
            "t": title[:500],
            "s": "polygon_backfill",
            "u": url[:1000],
            "p": published_at,
            "sum": summary,
            "tk": tickers,
            "se": sentiment,
            "c": confidence,
        },
    )
    return res.rowcount == 1


# --- Driver ---

def _load_watchlist(path: str) -> list[str]:
    out: list[str] = []
    p = Path(path)
    if not p.exists():
        log.warning("Watchlist file not found: {p}", p=path)
        return out
    for line in p.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        out.append(line.upper())
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--tickers",
        type=str,
        default="",
        help="Comma-separated tickers (e.g. FLUT,GEHC,GLND,BHRB)",
    )
    ap.add_argument(
        "--watchlist",
        type=str,
        default="",
        help="File with one ticker per line (overrides --tickers if both given combines unique)",
    )
    ap.add_argument(
        "--days",
        type=int,
        default=60,
        help="Look-back window in days (default 60)",
    )
    ap.add_argument(
        "--news-only",
        action="store_true",
        help="Kept for old callers; news is all this script does now",
    )
    ap.add_argument(
        "--prices-only",
        action="store_true",
        help="Kept for old callers; does nothing (prices come from close_backfill_universe.py gem)",
    )
    args = ap.parse_args()

    tickers: list[str] = []
    if args.tickers:
        tickers += [t.strip().upper() for t in args.tickers.split(",") if t.strip()]
    if args.watchlist:
        tickers += _load_watchlist(args.watchlist)
    # Dedupe, preserve order
    seen = set()
    tickers = [t for t in tickers if not (t in seen or seen.add(t))]

    if not tickers:
        log.error("No tickers specified — use --tickers or --watchlist")
        return 2

    log.info(
        "Backfill starting — {n} tickers, {d}-day window, news={ne}; {note}",
        n=len(tickers),
        d=args.days,
        ne=not args.prices_only,
        note=PRICES_RETIRED_NOTE,
    )
    if args.prices_only:
        return 0

    engine = create_engine(settings.DB_URL)

    stats: dict[str, dict[str, int]] = {}
    for ticker in tickers:
        s = {"news_inserted": 0, "news_seen": 0}

        if not args.prices_only:
            articles = _fetch_polygon_news(ticker, args.days)
            s["news_seen"] = len(articles)
            if articles:
                with engine.begin() as conn:
                    for art in articles:
                        if _upsert_news(conn, art, ticker):
                            s["news_inserted"] += 1
            time.sleep(_RATE_LIMIT_DELAY)

        stats[ticker] = s
        log.info(
            "  {t}: +{ni} news (of {ns} seen)",
            t=ticker,
            ni=s["news_inserted"],
            ns=s["news_seen"],
        )

    total_news = sum(v["news_inserted"] for v in stats.values())
    log.info(
        "DONE — {n} tickers, +{ni} news rows",
        n=len(tickers),
        ni=total_news,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
