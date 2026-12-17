#!/usr/bin/env python3
"""Backfill Surfacer's high-volume universe from paid data sources.

This is the paid-source lane for Surfacer enrichment:
- Tiingo: adjusted OHLCV, fundamentals, and ticker news.
- HuggingFace: financial-news/sentiment datasets for offline text priors.

Twelve Data and QuiverQuant were cancelled on 2026-12-06 (Anik; see
``ingestion/retired_feeds.py``): their legs are gone, and ``--skip-twelve`` /
``--skip-quiver`` are accepted only so old command lines still parse.

The script avoids printing secrets and loads repo-local ``.env`` values before
importing pullers that read API keys at module import time.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from loguru import logger as log
from sqlalchemy import text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from db import get_engine


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pull paid-source data for Surfacer tickers.")
    parser.add_argument("--limit", type=int, default=250, help="Top-volume tickers to enrich.")
    parser.add_argument("--start-date", default="2020-01-01", help="Earliest Tiingo date.")
    parser.add_argument("--news-days", type=int, default=30, help="Tiingo news lookback.")
    parser.add_argument("--news-limit", type=int, default=50, help="Max Tiingo articles per ticker.")
    parser.add_argument("--sleep", type=float, default=0.2, help="Delay between ticker API calls.")
    parser.add_argument("--skip-tiingo", action="store_true")
    parser.add_argument("--skip-twelve", action="store_true", help="No-op: Twelve Data retired 2026-12-06")
    parser.add_argument("--skip-quiver", action="store_true", help="No-op: QuiverQuant retired 2026-12-06")
    parser.add_argument("--skip-hf", action="store_true")
    parser.add_argument(
        "--hf-subsets",
        default="twitter_financial_sentiment,twitter_financial_sentiment_val",
        help="Comma-separated HuggingFace financial-news subsets to stream.",
    )
    parser.add_argument("--hf-start-date", default=None, help="Optional HF start date.")
    return parser.parse_args(argv)


def _load_env_file() -> None:
    env_path = ROOT / ".env"
    if not env_path.exists():
        return
    for raw in env_path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


def _top_tickers(engine: Any, limit: int) -> list[str]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT ticker
                FROM surfacer_top_volume_universe
                WHERE ticker IS NOT NULL AND ticker <> ''
                ORDER BY volume_rank ASC NULLS LAST, dollar_volume DESC NULLS LAST
                LIMIT :limit
                """
            ),
            {"limit": limit},
        ).fetchall()
    tickers = [str(r[0]).upper().strip() for r in rows if r[0]]
    if tickers:
        return tickers

    csv_path = ROOT / "data" / "tiingo_universe_tiered.csv"
    if not csv_path.exists():
        return []
    import csv

    out: list[str] = []
    with csv_path.open() as fh:
        for row in csv.DictReader(fh):
            ticker = (row.get("ticker") or row.get("symbol") or "").upper().strip()
            if ticker:
                out.append(ticker)
            if len(out) >= limit:
                break
    return out


def _latest_obs(engine: Any, source_id: int, series_id: str) -> date | None:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT MAX(obs_date)
                FROM raw_series
                WHERE source_id=:src AND series_id=:sid AND pull_status='SUCCESS'
                """
            ),
            {"src": source_id, "sid": series_id},
        ).fetchone()
    return row[0] if row and row[0] else None


def run_tiingo(engine: Any, tickers: list[str], args: argparse.Namespace) -> dict[str, int]:
    from ingestion.tiingo_fundamentals_pull import TiingoFundamentalsPuller
    from ingestion.tiingo_news_pull import TiingoNewsPuller
    from ingestion.tiingo_pull import TiingoPuller

    prices = TiingoPuller(engine)
    fundamentals = TiingoFundamentalsPuller(engine)
    news = TiingoNewsPuller(engine)

    counts = {"price_rows": 0, "fundamental_rows": 0, "news_rows": 0}
    today = date.today()
    base_start = date.fromisoformat(args.start_date)
    news_start = (today - timedelta(days=args.news_days)).isoformat()

    for i, ticker in enumerate(tickers, 1):
        log.info("Tiingo {i}/{n}: {ticker}", i=i, n=len(tickers), ticker=ticker)

        latest_price = _latest_obs(engine, prices.source_id, f"YF:{ticker}:close")
        price_start = max(base_start, latest_price + timedelta(days=1)) if latest_price else base_start
        if price_start <= today:
            res = prices.pull_ticker(ticker, start_date=price_start)
            counts["price_rows"] += int(res.get("rows_inserted", 0) or 0)

        latest_fund = _latest_obs(engine, fundamentals.source_id, f"TIINGO_FUND:{ticker}:market_cap")
        fund_start = max(base_start, latest_fund + timedelta(days=1)) if latest_fund else base_start
        if fund_start <= today:
            res = fundamentals.pull_ticker(ticker, start_date=fund_start)
            counts["fundamental_rows"] += int(res.get("rows_inserted", 0) or 0)

        latest_news = _latest_obs(engine, news.source_id, f"TIINGO_NEWS:{ticker}:daily_count")
        if latest_news != today:
            res = news.pull_ticker_news(ticker, start_date=news_start, limit=args.news_limit)
            counts["news_rows"] += int(res.get("rows_inserted", 0) or 0)

        time.sleep(args.sleep)

    return counts


def run_hf(engine: Any, args: argparse.Namespace) -> dict[str, Any]:
    from ingestion.altdata.hf_financial_news import HFFinancialNewsPuller

    subsets = [s.strip() for s in args.hf_subsets.split(",") if s.strip()]
    if not subsets:
        return {"subsets": 0, "rows": 0}
    puller = HFFinancialNewsPuller(engine)
    results = puller.pull_all(subsets=subsets, start_date=args.hf_start_date)
    return {
        "subsets": len(results),
        "ok": sum(1 for r in results if r.get("status") == "SUCCESS"),
        "rows": sum(int(r.get("rows_inserted", 0) or 0) for r in results),
    }


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    _load_env_file()
    engine = get_engine()
    tickers = _top_tickers(engine, args.limit)
    if not tickers:
        log.error("No Surfacer tickers found")
        return 1

    summary: dict[str, Any] = {"tickers": len(tickers)}
    if not args.skip_tiingo:
        summary["tiingo"] = run_tiingo(engine, tickers, args)
    if not args.skip_hf:
        summary["huggingface"] = run_hf(engine, args)

    log.info("Paid source backfill complete: {summary}", summary=summary)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
