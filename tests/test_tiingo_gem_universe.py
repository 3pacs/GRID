"""The gem-alert tickers get a routine Tiingo close.

Twelve Data kept the gem cohort's ``ticker_metrics_daily`` closes current until
the owner cut it on 2026-12-06 (ingestion/retired_feeds.py). On grid-svr that
day 10 of the 78 gem tickers had no Tiingo close for
``scripts/close_backfill_universe.py gem`` to copy, so the gem tickers join the
routine Tiingo list.

Local fakes only: no network, no database.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import ingestion.tiingo_pull as tp
from ingestion.tiingo_pull import TiingoPuller

ROOT = Path(__file__).resolve().parents[1]


class _Engine:
    def __init__(self, rows: list[tuple] | None = None, error: Exception | None = None) -> None:
        self.rows, self.error = rows or [], error
        self.calls: list[tuple[str, dict]] = []

    def connect(self) -> "_Engine":
        if self.error:
            raise self.error
        return self

    def __enter__(self) -> "_Engine":
        return self

    def __exit__(self, *exc: Any) -> bool:
        return False

    def execute(self, sql: Any, params: dict | None = None) -> Any:
        self.calls.append((" ".join(str(sql).split()), dict(params or {})))
        return type("R", (), {"fetchall": lambda _self: list(self.rows)})()


def _norm(sql: str) -> str:
    return " ".join(sql.split())


def test_reads_gem_alerts_with_a_bound_cap():
    engine = _Engine([("ADT",), ("FCN",)])
    assert TiingoPuller.gem_tickers(engine) == ["ADT", "FCN"]
    statement, params = engine.calls[0]
    assert "FROM gem_alerts" in statement and "LIMIT :cap" in statement
    assert params == {"cap": tp.GEM_ALERT_MAX_TICKERS}


def test_the_selection_is_the_gem_cohort_the_close_backfill_fills():
    from scripts import close_backfill_universe as cbu

    gem_sql = _norm(str(cbu._GEM_WORK_SQL))
    for clause in (
        "SELECT backtest_ticker AS t FROM gem_alerts WHERE backtest_ticker IS NOT NULL",
        "SELECT subject_id AS t FROM gem_alerts WHERE subject_kind = 'ticker' AND subject_id IS NOT NULL",
        "WHERE g.t NOT IN ('MACRO', 'NONE', '') AND g.t !~ '[[:space:]]'",
    ):
        assert clause in gem_sql and clause in _norm(tp.GEM_ALERT_TICKERS_SQL), clause


def test_non_equities_and_placeholders_are_left_out():
    # MACRO and NONE are dropped by the SQL itself; the rest here by the equity rules.
    tickers = TiingoPuller.gem_tickers(_Engine([("ADT",), ("BTC-USD",), ("ATD.TO",), (None,), ("",)]))
    assert tickers == ["ADT"]


def test_an_unreachable_database_yields_nothing_and_does_not_raise():
    assert TiingoPuller.gem_tickers(_Engine(error=RuntimeError("db down"))) == []


def test_default_tickers_include_the_gem_universe(monkeypatch):
    for name in ("oracle_tickers", "hypothesis_tickers", "insider_buyer_tickers",
                 "supply_chain_tickers", "freshness_universe_tickers"):
        monkeypatch.setattr(TiingoPuller, name, staticmethod(lambda *_a, **_k: []))
    monkeypatch.setattr(TiingoPuller, "gem_tickers", staticmethod(lambda _e: ["PSUS", "PATK"]))
    tickers = TiingoPuller.default_tickers(object())
    assert {"PSUS", "PATK"} <= set(tickers)
    assert "PSUS" not in TiingoPuller.default_tickers(None)      # no database, static lists only
