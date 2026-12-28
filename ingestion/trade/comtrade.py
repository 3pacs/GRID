"""
GRID UN Comtrade v2 bilateral trade flow ingestion module.

Pulls international trade data from the UN Comtrade API v2. Covers bilateral
flows by HS code, with YoY change derivation. Free tier: 500 calls/day.

Every request asks for imports (M) and exports (X), and Comtrade answers one
record per direction. Each stored row says which one its value is, in
``raw_payload`` (``flow_code`` / ``flow``). Rows stored before 2026-12-22 have no
payload: their direction is unknown, and a 0 among them can be a record that
carried no value.
"""

from __future__ import annotations

import json
import math
import time
from datetime import date
from typing import Any

import requests
from loguru import logger as log
from sqlalchemy import text
from sqlalchemy.engine import Engine
from ingestion.base import BasePuller
from tenacity import retry, stop_after_attempt, wait_exponential

# Comtrade query definitions. ``flow`` stores that direction only. ``by_flow``
# stores each direction under its own series as well; ``label`` keeps its old
# rule there (the last record with a value), because readers still use it.
COMTRADE_QUERIES: list[dict[str, Any]] = [
    {"reporterCode": "842", "partnerCode": "0", "cmdCode": "TOTAL", "label": "us_exports_total", "flow": "X"},
    {"reporterCode": "842", "partnerCode": "156", "cmdCode": "TOTAL", "label": "us_china_bilateral",
     "by_flow": {"M": "us_china_imports", "X": "us_china_exports"}},
    {"reporterCode": "0", "partnerCode": "0", "cmdCode": "8542", "label": "global_semi_trade"},
    {"reporterCode": "0", "partnerCode": "0", "cmdCode": "2601", "label": "global_iron_trade"},
    {"reporterCode": "0", "partnerCode": "0", "cmdCode": "2709", "label": "global_crude_trade"},
    {"reporterCode": "0", "partnerCode": "0", "cmdCode": "1001", "label": "global_wheat_trade"},
]

_COMTRADE_BASE_URL = "https://comtradeapi.un.org/public/v1/preview/C/A/HS"
_RATE_LIMIT_DELAY: float = 2.0
_FLOW_NAMES = {"M": "imports", "X": "exports"}


def _trade_value(record: dict[str, Any]) -> float | None:
    """The record's trade value, or None when it carries none. A reported 0 is a value."""
    for key in ("primaryValue", "tradeValue"):
        raw = record.get(key)
        if raw is None or raw == "":
            continue
        value = float(raw)
        if math.isfinite(value):
            return value
    return None


class ComtradePuller(BasePuller):
    """Pulls bilateral trade data from UN Comtrade v2 API."""

    SOURCE_NAME = "Comtrade"
    SOURCE_CONFIG = {"base_url": "https://comtradeapi.un.org", "cost_tier": "FREE", "latency_class": "MONTHLY", "pit_available": True, "revision_behavior": "RARE", "trust_score": "HIGH", "priority_rank": 30}

    def __init__(self, db_engine: Engine, api_key: str | None = None) -> None:
        self.api_key = api_key
        super().__init__(db_engine)
        log.info("ComtradePuller initialised — source_id={sid}", sid=self.source_id)

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=2, min=2, max=10))
    def _fetch_comtrade(self, reporter: str, partner: str, cmd_code: str, period: str) -> list[dict]:
        """Fetch trade data from Comtrade API."""
        params: dict[str, str] = {
            "reporterCode": reporter,
            "partnerCode": partner,
            "cmdCode": cmd_code,
            "period": period,
            "flowCode": "M,X",
        }
        if self.api_key:
            params["subscription-key"] = self.api_key

        resp = requests.get(_COMTRADE_BASE_URL, params=params, timeout=60)
        resp.raise_for_status()
        data = resp.json()
        return data.get("data", [])

    def _store(self, conn: Any, series_id: str, year: int, value: float, flow: str | None) -> int:
        """Insert one annual value with its direction; 0 when it was stored within the hour."""
        obs_dt = date(year, 1, 1)
        if self._row_exists(series_id, obs_dt, conn):
            return 0
        conn.execute(
            text(
                "INSERT INTO raw_series "
                "(series_id, source_id, obs_date, value, raw_payload, pull_status) "
                "VALUES (:sid, :src, :od, :val, :payload, 'SUCCESS')"
            ),
            {
                "sid": series_id, "src": self.source_id, "od": obs_dt, "val": value,
                "payload": json.dumps({"flow_code": flow, "flow": _FLOW_NAMES.get(flow or "")}),
            },
        )
        return 1

    def pull_query(
        self,
        reporter: str,
        partner: str,
        cmd_code: str,
        period_start: int = 1990,
        period_end: int | None = None,
    ) -> dict[str, Any]:
        """Pull a single Comtrade query and compute YoY change."""
        if period_end is None:
            period_end = date.today().year

        series_id = f"COMTRADE:{reporter}:{partner}:{cmd_code}"
        query = next(
            (q for q in COMTRADE_QUERIES
             if q["reporterCode"] == reporter and q["partnerCode"] == partner and q["cmdCode"] == cmd_code),
            {"label": series_id},
        )
        label, only_flow = query["label"], query.get("flow")
        by_flow: dict[str, str] = query.get("by_flow", {})

        log.info("Pulling Comtrade {lbl}", lbl=label)
        result: dict[str, Any] = {
            "series_id": label,
            "rows_inserted": 0,
            "status": "SUCCESS",
            "errors": [],
        }

        try:
            # Pull year by year to stay within free tier limits
            # series -> year -> (value, direction)
            series: dict[str, dict[int, tuple[float, str | None]]] = {label: {}}
            without_value: list[str] = []
            for year in range(period_start, period_end + 1):
                try:
                    records = self._fetch_comtrade(reporter, partner, cmd_code, str(year))
                    for rec in records:
                        flow = rec.get("flowCode")
                        period = int(rec.get("period", year))
                        trade_value = _trade_value(rec)
                        if trade_value is None:
                            without_value.append(f"{period}/{flow}")
                            continue
                        if only_flow is None or flow == only_flow:
                            series[label][period] = (trade_value, flow)
                        if flow in by_flow:
                            series.setdefault(by_flow[flow], {})[period] = (trade_value, flow)
                except Exception as year_exc:
                    log.debug("Comtrade year {y} failed: {err}", y=year, err=str(year_exc))

                time.sleep(_RATE_LIMIT_DELAY)

            if without_value:
                log.warning(
                    "Comtrade {lbl}: {n} records carried no value and were not stored (year/flow: {r})",
                    lbl=label, n=len(without_value), r=", ".join(without_value[:20]),
                )

            inserted = 0
            with self.engine.begin() as conn:
                for sid, values in series.items():
                    for year, (value, flow) in sorted(values.items()):
                        inserted += self._store(conn, sid, year, value, flow)

                # YoY change: only between consecutive years of the same direction
                values = series[label]
                for year, (value, flow) in sorted(values.items()):
                    prev_val, prev_flow = values.get(year - 1, (0.0, None))
                    if prev_val != 0 and prev_flow == flow:
                        yoy = (value - prev_val) / prev_val * 100
                        inserted += self._store(conn, f"{label}_yoy", year, yoy, flow)

            result["rows_inserted"] = inserted
            log.info("Comtrade {lbl}: inserted {n} rows", lbl=label, n=inserted)

        except Exception as exc:
            log.error("Comtrade pull failed for {lbl}: {err}", lbl=label, err=str(exc))
            result["status"] = "FAILED"
            result["errors"].append(str(exc))

        return result

    def pull_all(self, start_year: int = 1990) -> dict[str, Any]:
        """Pull all Comtrade queries."""
        log.info("Starting Comtrade bulk pull from {sy}", sy=start_year)
        results: list[dict[str, Any]] = []

        for query in COMTRADE_QUERIES:
            res = self.pull_query(
                query["reporterCode"],
                query["partnerCode"],
                query["cmdCode"],
                period_start=start_year,
            )
            results.append(res)

        total_rows = sum(r["rows_inserted"] for r in results)
        succeeded = sum(1 for r in results if r["status"] == "SUCCESS")
        log.info(
            "Comtrade bulk pull complete — {ok}/{total} succeeded, {rows} rows",
            ok=succeeded, total=len(results), rows=total_rows,
        )
        return {
            "source": "Comtrade",
            "total_rows": total_rows,
            "succeeded": succeeded,
            "total": len(results),
        }
