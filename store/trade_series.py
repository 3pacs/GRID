"""Read-only: the stored trade series whose source and direction are known.

``raw_series`` can hold several rows for one series and date: a later pull, or
another writer. For the Comtrade series an old row may also be the wrong
direction. Until 2026-12-22 the puller stored imports or exports, whichever came
last, and didn't say which (``ingestion/trade/comtrade.py``). So a Comtrade row
counts here only when its ``raw_payload`` names the direction the series is for.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date

from sqlalchemy import text
from sqlalchemy.engine import Engine


@dataclass(frozen=True)
class TradeSeries:
    source: str  # source_catalog.name of the puller that writes it
    flow: str | None  # Comtrade's flow code: M imports, X exports. None: the source has one direction


TRADE_SERIES: dict[str, TradeSeries] = {
    "korea_exports_total": TradeSeries("KOSIS", None),
    "us_china_exports": TradeSeries("Comtrade", "X"),
    "us_china_imports": TradeSeries("Comtrade", "M"),
    "us_exports_total": TradeSeries("Comtrade", "X"),
}


def is_trade_value(value: float) -> bool:
    """A measured amount: finite and not negative. Zero is a measurement."""
    return math.isfinite(value) and value >= 0


def load_trade_history(engine: Engine, series_id: str, since: date) -> list[tuple[date, float]]:
    """``(obs_date, value)`` from ``since`` on, oldest first: the newest successful pull of each date.

    Values are returned as stored. A caller checks them with ``is_trade_value``, so a
    bad newest value is seen as bad and never quietly replaced by an older good one.
    """
    series = TRADE_SERIES[series_id]
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT DISTINCT ON (r.obs_date) r.obs_date, r.value FROM raw_series r "
                "WHERE r.series_id = :sid AND r.pull_status = 'SUCCESS' AND r.obs_date >= :since "
                "AND r.source_id = (SELECT id FROM source_catalog WHERE name = :source) "
                "AND (CAST(:flow AS TEXT) IS NULL OR r.raw_payload->>'flow_code' = :flow) "
                "ORDER BY r.obs_date, r.pull_timestamp DESC, r.id DESC"
            ),
            {"sid": series_id, "since": since, "source": series.source, "flow": series.flow},
        ).fetchall()
    return [(row[0], float(row[1])) for row in rows]
