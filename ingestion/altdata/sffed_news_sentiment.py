"""San Francisco Fed Daily News Sentiment Index.

A daily measure of the tone of economic and financial news in US newspapers,
from 1980 on, published about once a week. It measures newspapers, not what the
public posts.

Page: https://www.frbsf.org/research-and-insights/data-and-indicators/daily-news-sentiment-index/
File: the CSV behind that page's full-history chart (``date,Daily news sentiment``,
``MM/DD/YYYY``, two decimals).

Source: Federal Reserve Bank of San Francisco. Its site allows reproduction that is
credited and not distributed for private gain, so every row carries the credit.

Point in time: the file holds only the current version of each day, and one file
brings up to a week of days at once. Rows are therefore known from their
``pull_timestamp``, never from ``obs_date``; history loaded on the first run is not
evidence of what was known back then. A revised value is added as a new vintage.

Series: ``sffed.news_sentiment``
"""

from __future__ import annotations

import csv
import io
import math
from datetime import date, datetime, timedelta, timezone
from typing import Any

import requests
from loguru import logger as log
from sqlalchemy import text

from ingestion.base import BasePuller, retry_on_failure

SERIES_ID = "sffed.news_sentiment"
_CSV_URL = "https://www.frbsf.org/wp-content/uploads/news-sentiment-chart-1.csv"
_HEADER = ["date", "daily news sentiment"]
_CREDIT = "Federal Reserve Bank of San Francisco, Daily News Sentiment Index"
_REQUEST_TIMEOUT = 60
# Published weekly. A file whose newest day is older than this has been abandoned
# or moved, which must not read as "nothing new".
_FROZEN_AFTER_DAYS = 30


def parse_csv(body: str, today: date) -> dict[date, float]:
    """``{day: value}`` from the chart file; ValueError on anything unexpected.

    A day with no value is skipped. Any other bad row rejects the whole file: a
    changed format must fail, not load half-read numbers.
    """
    rows = csv.reader(io.StringIO(body.lstrip("\ufeff")))
    header = [c.strip().lower() for c in next(rows, [])]
    if header != _HEADER:
        raise ValueError(f"unexpected header {header!r}")
    out: dict[date, float] = {}
    for line, row in enumerate(rows, start=2):
        if not any(c.strip() for c in row):
            continue
        if len(row) != 2:
            raise ValueError(f"line {line}: {len(row)} columns")
        day = datetime.strptime(row[0].strip(), "%m/%d/%Y").date()
        if not row[1].strip():
            continue
        value = float(row[1])
        if not math.isfinite(value):
            raise ValueError(f"line {line}: value is not finite")
        if day > today:
            raise ValueError(f"line {line}: {day} is in the future")
        if out.setdefault(day, value) != value:
            raise ValueError(f"line {line}: two values for {day}")
    if not out:
        raise ValueError("no observations in file")
    return out


class SFFedNewsSentimentPuller(BasePuller):
    """Stores new and revised days of the San Francisco Fed news index."""

    SOURCE_NAME: str = "SF_Fed_News_Sentiment"
    SOURCE_CONFIG: dict[str, Any] = {
        "base_url": "https://www.frbsf.org/research-and-insights/data-and-indicators/daily-news-sentiment-index/",
        "cost_tier": "FREE",
        "latency_class": "WEEKLY",
        "pit_available": False,
        "revision_behavior": "FREQUENT",
        "trust_score": "HIGH",
        "priority_rank": 30,
    }

    def validate_row(
        self,
        series_id: str,
        obs_date: date,
        value: float | None,
        family: str | None = None,
        previous_value: float | None = None,
    ) -> list[str]:
        """Base checks, minus one "older than 5 years" warning per historical row."""
        if obs_date < date.today() - timedelta(days=5 * 365):
            return []
        return super().validate_row(series_id, obs_date, value, family, previous_value)

    @retry_on_failure(
        max_attempts=3,
        backoff=3.0,
        retryable_exceptions=(ConnectionError, TimeoutError, OSError, requests.RequestException),
    )
    def _fetch(self) -> str:
        resp = requests.get(_CSV_URL, headers={"User-Agent": "GRID-Ingestion/1.0"}, timeout=_REQUEST_TIMEOUT)
        resp.raise_for_status()
        return resp.content.decode("utf-8")

    def pull_all(self) -> list[dict[str, Any]]:
        """Fetch the full file and insert days that are new or whose value changed.

        The fetch happens while this transaction holds the file lock, so runs
        that overlap take turns: a run that waited fetches after the other one
        committed, and an older copy can never be stored over a newer one.
        """
        inserted = 0
        with self.engine.begin() as conn:
            self._file_advisory_lock(conn, SERIES_ID)
            try:
                body = self._fetch()
                retrieved_at = datetime.now(timezone.utc)
                values = parse_csv(body, retrieved_at.date())
                newest = max(values)
                if (retrieved_at.date() - newest).days > _FROZEN_AFTER_DAYS:
                    raise ValueError(f"file is frozen: newest day is {newest}")
            except (requests.RequestException, OSError, ValueError) as exc:
                log.warning("SF Fed news sentiment: {e}", e=str(exc))
                return [{"feature": SERIES_ID, "status": "FAILED", "rows_inserted": 0, "error": str(exc)}]

            # The database clock now, not the transaction's start: the row must not
            # look known during the lock wait or the download.
            received_at = conn.execute(text("SELECT clock_timestamp()")).scalar()
            payload = {"source": _CREDIT, "source_url": _CSV_URL, "retrieved_at": retrieved_at.isoformat()}
            stored = self._latest_stored_values(SERIES_ID, conn)
            for day, value in sorted(values.items()):
                if stored.get(day) == value:
                    continue
                result = self._insert_raw(
                    conn, SERIES_ID, day, value,
                    raw_payload={**payload, "revised_from": stored[day]} if day in stored else payload,
                    return_result=True, received_at=received_at,
                )
                if result.rowcount != 1:
                    raise RuntimeError(f"insert of {day} reported {result.rowcount} rows")
                inserted += 1
        log.info("SF Fed news sentiment: {n} rows inserted, newest day {d}", n=inserted, d=newest)
        return [{
            "feature": SERIES_ID,
            "status": "SUCCESS" if inserted else "UNCHANGED",
            "rows_inserted": inserted,
            "latest_date": newest.isoformat(),
        }]
