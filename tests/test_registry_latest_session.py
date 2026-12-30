"""A model counts one row of a session-bounded equity factor per ticker.

``publish_all_alpha_signals`` republishes each ticker's rank about every 10
minutes and every copy stays valid for 24 h; without this a ticker's vote
weight would scale with how often it was republished (strength is
|sum(w*z)| / sqrt(sum(w^2)), so n copies give sqrt(n) times one), and an older
session's copies could outvote the newer session's direction.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone

import pytest

from oracle.model_factory import SESSION_BOUNDED_FACTOR_SOURCES, latest_session_only

T0 = datetime(2026, 11, 30, 14, 0, tzinfo=UTC)
SRC = "alpha_research:dual_horizon_equity"
VRE = "alpha_research:vol_regime_equity"
VPD = "alpha_research:vol_price_divergence"
OTHER = "alpha_research:unbounded_factor"  # a factor source outside the bounded set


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


def test_the_three_equity_factors_are_bounded() -> None:
    assert SESSION_BOUNDED_FACTOR_SOURCES == {SRC, VRE, VPD}


def test_vol_price_divergence_counts_one_row_per_ticker() -> None:
    """Since 2026-12-22 (count signals once) its copies no longer count toward the minimum."""
    rows = [_row(VPD, "QQQ", "2026-11-30", 1, minutes=-1), _row(VPD, "QQQ", "2026-11-30", 2),
            _row(VPD, "QQQ", "2026-11-27", 3, minutes=30)]

    assert [r["id"] for r in latest_session_only(rows)] == [2]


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
    rows = [_row(SRC, "QQQ", "2026-11-26", i, minutes=-600 - i, direction="BULLISH") for i in range(60)]
    rows += [_row(SRC, "QQQ", "2026-11-27", 100 + i, minutes=-i, direction="BEARISH") for i in range(20)]

    kept = latest_session_only(rows)

    assert [(r["id"], r["direction"]) for r in kept] == [(100, "BEARISH")]


def test_rows_of_other_sources_are_untouched() -> None:
    rows = [
        _row(OTHER, "QQQ", "2026-11-30", 1),  # dated but not bounded: left to one_row_per_signal
        _row(OTHER, "QQQ", "2026-11-30", 2),
        _row(OTHER, "QQQ", None, 3),
        _row("alpha_research:vix_exposure", None, None, 4),
        _row(SRC, "SPY", None, 5),  # no dated row for SPY yet: kept
        {"id": 6, "source_module": "x", "ticker": "QQQ", "metadata": "not json"},
        {"id": 7, "source_module": "x", "ticker": "QQQ", "metadata": None},
        {"id": 8, "source_module": SRC, "ticker": "DIA", "metadata": None},  # undated: kept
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


# --- An unreadable session_date never votes and never displaces a valid one ---------

#: Values ``publish_all_alpha_signals`` never writes (it writes ``date.isoformat()``).
#: Each would sort above or beside a real ``YYYY-MM-DD`` as a string.
MALFORMED = [
    "zzzz",                   # sorts above every digit string
    "9999-99-99",             # canonical shape, not a calendar day
    "2026-02-30",
    "2026-11-30T00:00:00",    # a datetime, not the session date
    "2026-11-30 ",
    " 2026-11-30",
    "20261130",               # date.fromisoformat accepts it on 3.11+; not the publisher's form
    "2026-W48-1",
    "",
    "2026-12-25",             # after its own publish day (T0 is 2026-11-30)
    20261130,
    ["2026-11-30"],
]


@pytest.mark.parametrize("bad", MALFORMED, ids=repr)
@pytest.mark.parametrize("bad_first", [True, False], ids=["bad_first", "bad_last"])
def test_a_malformed_session_cannot_displace_the_valid_vote(bad, bad_first: bool) -> None:
    """Codex 12-08: a malformed string displaced a valid dated row for the same key."""
    good = _row(SRC, "QQQ", "2026-11-27", 1, minutes=-60, direction="BEARISH")
    bad_row = _row(SRC, "QQQ", "2026-11-27", 2, minutes=30, direction="BULLISH")
    bad_row["metadata"]["session_date"] = bad
    rows = [bad_row, good] if bad_first else [good, bad_row]

    assert [(r["id"], r["direction"]) for r in latest_session_only(rows)] == [(1, "BEARISH")]


@pytest.mark.parametrize("bad", MALFORMED, ids=repr)
def test_a_malformed_session_does_not_vote_on_its_own(bad) -> None:
    bad_rows = []
    for i in range(3):
        row = _row(VRE, "SPY", None, 10 + i, as_json=True)
        meta = json.loads(row["metadata"])
        meta["session_date"] = bad
        row["metadata"] = json.dumps(meta)
        bad_rows.append(row)

    assert latest_session_only(bad_rows) == []


@pytest.mark.parametrize("metadata", ["not json", "[1, 2]", "\"2026-11-30\"", 7, ["x"]], ids=repr)
def test_unreadable_metadata_on_a_bounded_source_does_not_vote(metadata) -> None:
    rows = [{"id": 1, "source_module": SRC, "ticker": "IWM", "metadata": metadata,
             "valid_from": T0},
            _row(SRC, "IWM", "2026-11-27", 2, minutes=-90)]

    assert [r["id"] for r in latest_session_only(rows)] == [2]


def test_legacy_undated_rows_keep_their_migration_treatment_beside_malformed_ones() -> None:
    """No valid dated row yet: undated rows vote as before; the malformed one does not."""
    rows = [_row(SRC, "QQQ", None, 1, minutes=-10), _row(SRC, "QQQ", None, 2, minutes=-20)]
    bad = _row(SRC, "QQQ", "2026-11-27", 3, minutes=5)
    bad["metadata"]["session_date"] = "zzzz"
    null = _row(SRC, "QQQ", None, 4, minutes=-30)
    null["metadata"]["session_date"] = None   # an explicit null reads as undated

    assert [r["id"] for r in latest_session_only(rows + [bad, null])] == [1, 2, 4]
    # Once a valid dated row arrives, it alone votes.
    rows.append(_row(SRC, "QQQ", "2026-11-27", 5, minutes=-200))
    assert [r["id"] for r in latest_session_only(rows + [bad, null])] == [5]


def test_the_publish_day_bound_reads_valid_from_in_utc() -> None:
    """A session on its publish day is valid; one day later is not (any valid_from zone)."""
    east = timezone(timedelta(hours=-5))
    same_day = _row(SRC, "QQQ", "2026-11-30", 1)
    same_day["valid_from"] = datetime(2026, 11, 30, 19, 30, tzinfo=east)  # 12-01 00:30Z
    next_day = _row(SRC, "SPY", "2026-12-01", 2)
    next_day["valid_from"] = datetime(2026, 11, 30, 19, 30, tzinfo=east)
    too_late = _row(SRC, "IWM", "2026-12-01", 3)  # valid_from 11-30 14:00Z

    assert [r["id"] for r in latest_session_only([same_day, next_day, too_late])] == [1, 2]


def test_other_sources_keep_malformed_dates_untouched() -> None:
    rows = [_row(OTHER, "QQQ", "2026-11-30", 1), _row(OTHER, "QQQ", "zzzz", 2)]

    assert [r["id"] for r in latest_session_only(rows)] == [1, 2]
