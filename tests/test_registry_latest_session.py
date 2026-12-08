"""A model counts one row of a session-bounded momentum factor per ticker.

``publish_all_alpha_signals`` republishes each ticker's rank about every 10
minutes and every copy stays valid for 24 h; without this a ticker's vote
weight would scale with how often it was republished (strength is
|sum(w*z)| / sqrt(sum(w^2)), so n copies give sqrt(n) times one), and an older
session's copies could outvote the newer session's direction.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

from oracle.model_factory import SESSION_BOUNDED_FACTOR_SOURCES, latest_session_only

T0 = datetime(2026, 11, 30, 14, 0, tzinfo=UTC)
SRC = "alpha_research:dual_horizon_equity"
VRE = "alpha_research:vol_regime_equity"
VPD = "alpha_research:vol_price_divergence"


def _row(source: str, ticker: str | None, session: str | None, rid: int, minutes: int = 0,
         as_json: bool = False, direction: str = "BULLISH") -> dict:
    """A registry row as ``get_signals_for_model`` reads it (metadata as #1541 writes it)."""
    meta: dict = {"signal_name": source.split(":")[-1], "rank": 0.9}
    if session is not None:
        meta["universe"] = "us_equity_completed_sessions"
        meta["session_date"] = session
    return {"id": rid, "source_module": source, "ticker": ticker, "direction": direction,
            "valid_from": T0 + timedelta(minutes=minutes),
            "metadata": json.dumps(meta) if as_json else meta}


def test_only_the_two_equity_momentum_factors_are_bounded() -> None:
    assert SESSION_BOUNDED_FACTOR_SOURCES == {SRC, VRE}


def test_one_row_per_ticker_newest_session_then_newest_publish() -> None:
    rows = [
        _row(SRC, "QQQ", "2026-11-30", 1, minutes=50), _row(SRC, "QQQ", "2026-11-30", 2, minutes=40),
        _row(SRC, "QQQ", "2026-11-27", 3, minutes=55, as_json=True), _row(SRC, "QQQ", "2026-11-27", 4),
        _row(SRC, "SPY", "2026-11-27", 5, minutes=30), _row(SRC, "SPY", "2026-11-27", 6, minutes=35),
    ]

    kept = [r["id"] for r in latest_session_only(rows)]

    assert kept == [1, 6]


def test_republish_count_does_not_change_a_tickers_weight() -> None:
    """40 SPY copies since its overnight receipt against 3 QQQ copies of the newer session."""
    rows = [_row(SRC, "SPY", "2026-11-27", i, minutes=-i) for i in range(40)]
    rows += [_row(SRC, "QQQ", "2026-11-30", 100 + i, minutes=-i) for i in range(3)]
    rows += [_row(SRC, "QQQ", "2026-11-27", 200 + i, minutes=-60 - i) for i in range(86)]

    kept = latest_session_only(rows)

    assert sorted(r["id"] for r in kept) == [0, 100]


def test_older_session_copies_do_not_outvote_the_newer_session() -> None:
    """60 BULLISH copies of D-2 still valid at the morning pass, 20 BEARISH copies of D-1."""
    rows = [_row(SRC, "QQQ", "2026-12-03", i, minutes=-600 - i, direction="BULLISH") for i in range(60)]
    rows += [_row(SRC, "QQQ", "2026-12-04", 100 + i, minutes=-i, direction="BEARISH") for i in range(20)]

    kept = latest_session_only(rows)

    assert [(r["id"], r["direction"]) for r in kept] == [(100, "BEARISH")]


def test_rows_of_other_sources_are_untouched() -> None:
    rows = [
        _row(VPD, "QQQ", "2026-11-30", 1),  # dated by #1541 but not bounded: copies kept
        _row(VPD, "QQQ", "2026-11-30", 2),
        _row(VPD, "QQQ", None, 3),
        _row("alpha_research:vix_exposure", None, None, 4),
        _row(SRC, "SPY", None, 5),  # no dated row for SPY yet: kept
        {"id": 6, "source_module": "x", "ticker": "QQQ", "metadata": "not json"},
        {"id": 7, "source_module": "x", "ticker": "QQQ", "metadata": None},
        {"id": 8, "source_module": SRC, "ticker": "IWM", "metadata": "not json"},
    ]

    assert [r["id"] for r in latest_session_only(rows)] == [1, 2, 3, 4, 5, 6, 7, 8]


def test_changeover_counts_one_vote() -> None:
    """Rows published before #1541 (no session_date) stay valid up to 24 h."""
    legacy = [_row(SRC, "QQQ", None, 10 + i, minutes=-30 - i) for i in range(50)]
    rows = legacy + [_row(SRC, "QQQ", "2026-11-30", 1, minutes=5)]

    assert [r["id"] for r in latest_session_only(rows)] == [1]


def test_sources_and_tickers_are_kept_apart() -> None:
    rows = [
        _row(SRC, "QQQ", "2026-11-30", 1),
        _row(VRE, "QQQ", "2026-11-27", 2),
        _row(SRC, "SPY", "2026-11-27", 3),
    ]

    assert [r["id"] for r in latest_session_only(rows)] == [1, 2, 3]
