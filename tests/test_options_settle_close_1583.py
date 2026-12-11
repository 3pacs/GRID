"""Options recommendations settle on the settled close, by the New York date (#1583).

* ``market_date`` is the New York date, whatever the server's time zone.
* ``score_expired_recommendations`` settles on the expiry session's settled
  close under the live grading rule (``evaluation/realized_outcomes.py``) and
  writes ``settle_basis = settled_close``. With no settled close it waits until
  the grace period is over, then falls back to the old chain and records which
  leg priced it. A failed settled-close read never falls back.
* The portfolio reader's ``open`` is the complement of what the scorer
  settles: open through the expiry date, awaiting settlement after it.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import text

from api.routers.watchlist_core import _read_portfolio_options_pnl
from tests.test_realized_outcomes import MON, TUE, _close, _engine, _ny
from trading import options_tracker as ot

GENERATED = datetime(2026, 10, 20, 14, 0, tzinfo=UTC)
AFTER_TUE = datetime(2026, 11, 4, 12, tzinfo=UTC)            # the next New York morning


def _db():
    eng = _engine()
    with eng.begin() as c:
        c.execute(text(
            "CREATE TABLE options_recommendations (id INTEGER PRIMARY KEY, ticker TEXT, direction TEXT, "
            "strike NUMERIC, expiry DATE, entry_price NUMERIC, target_price NUMERIC, stop_loss NUMERIC, "
            "generated_at TIMESTAMP, outcome TEXT, actual_return NUMERIC, closed_at TIMESTAMP, "
            "settle_basis TEXT)"))
    return eng


def _rec(c, rec_id: int, ticker: str, expiry: date, *, direction: str = "CALL", strike: float = 100.0,
         entry: float = 2.0) -> None:
    c.execute(text(
        "INSERT INTO options_recommendations (id, ticker, direction, strike, expiry, entry_price, generated_at) "
        "VALUES (:i, :t, :d, :k, :x, :e, :g)"),
        {"i": rec_id, "t": ticker, "d": direction, "k": strike, "x": expiry, "e": entry, "g": GENERATED.replace(tzinfo=None)})  # SQLite: naive UTC


def _stored(eng) -> dict[int, tuple]:
    with eng.connect() as c:
        return {r[0]: (r[1], None if r[2] is None else round(float(r[2]), 6), r[3]) for r in c.execute(text(
            "SELECT id, outcome, actual_return, settle_basis FROM options_recommendations ORDER BY id"))}


# ── market_date ────────────────────────────────────────────────────────────

@pytest.mark.parametrize(("now", "expected"), [
    (datetime(2026, 12, 12, 4, 30, tzinfo=UTC), date(2026, 12, 11)),    # 23:30 New York, already the 12th in UTC
    (datetime(2026, 12, 12, 5, 30, tzinfo=UTC), date(2026, 12, 12)),
    (datetime(2026, 12, 12, 4, 30), date(2026, 12, 11)),                # naive = UTC
    (datetime(2026, 7, 1, 3, 59, tzinfo=UTC), date(2026, 6, 30)),       # daylight time
])
def test_market_date_is_the_new_york_date(now: datetime, expected: date) -> None:
    assert ot.market_date(now) == expected


# ── the writer ─────────────────────────────────────────────────────────────

def test_settles_on_the_settled_close_and_records_the_basis(monkeypatch: pytest.MonkeyPatch) -> None:
    eng = _db()
    with eng.begin() as c:
        _rec(c, 1, "SPY", TUE)                                   # CALL 100 @ 2.00
        _rec(c, 2, "QQQ", TUE, direction="PUT")                  # PUT 100 @ 2.00
        _close(c, "SPY", TUE, 103.0, _ny(TUE, 19))
        _close(c, "QQQ", TUE, 99.0, _ny(TUE, 19))
        # The day's last capture differs from the close; it must not be read.
        _close(c, "SPY", TUE, 120.0, _ny(TUE, 15, 54))           # before the session settled
    monkeypatch.setattr(ot, "_get_price_at_date", lambda *a: pytest.fail("fallback read"))
    summary = ot.score_expired_recommendations(eng, now=AFTER_TUE)
    assert summary["scored"] == 2 and summary["settle_basis"] == {ot.SETTLE_BASIS_CLOSE: 2}
    assert _stored(eng) == {1: ("WIN", 0.5, "settled_close"), 2: ("LOSS", -0.5, "settled_close")}


def test_no_close_waits_through_the_grace_then_falls_back_labelled(monkeypatch: pytest.MonkeyPatch) -> None:
    eng = _db()
    with eng.begin() as c:
        _rec(c, 1, "IWM", TUE)
    reads: list[str] = []

    def fallback(engine, ticker, d):
        reads.append(ticker)
        return 104.0, ot.SETTLE_BASIS_CAPTURE

    monkeypatch.setattr(ot, "_get_price_at_date", fallback)
    waiting = ot.score_expired_recommendations(eng, now=AFTER_TUE)
    assert waiting["awaiting_close"] == 1 and waiting["scored"] == 0 and reads == []
    assert _stored(eng)[1] == (None, None, None)

    later = AFTER_TUE + timedelta(days=ot.SETTLE_CLOSE_GRACE_DAYS + 1)
    done = ot.score_expired_recommendations(eng, now=later)
    assert done["scored"] == 1 and done["settle_basis"] == {ot.SETTLE_BASIS_CAPTURE: 1}
    assert reads == ["IWM"]
    assert _stored(eng)[1] == ("WIN", 1.0, "options_capture")


def test_a_failed_settled_read_never_falls_back(monkeypatch: pytest.MonkeyPatch) -> None:
    eng = _db()
    with eng.begin() as c:
        _rec(c, 1, "SPY", TUE)

    def boom(*a):
        raise RuntimeError("split store down")

    monkeypatch.setattr(ot, "_settled_close_at_expiry", boom)
    monkeypatch.setattr(ot, "_get_price_at_date", lambda *a: pytest.fail("fallback read"))
    summary = ot.score_expired_recommendations(eng, now=AFTER_TUE + timedelta(days=30))
    assert summary["settle_read_failed"] == 1 and summary["scored"] == 0
    assert _stored(eng)[1] == (None, None, None)


def test_the_expiry_date_itself_is_not_settled_by_the_new_york_date() -> None:
    eng = _db()
    with eng.begin() as c:
        _rec(c, 1, "SPY", TUE)
        _close(c, "SPY", TUE, 103.0, _ny(TUE, 19))
    # 21:00 New York on TUE is already the next day in UTC: still TUE in New York.
    evening = _ny(TUE, 21).astimezone(UTC)
    assert evening.date() > TUE
    assert ot.score_expired_recommendations(eng, now=evening)["scored"] == 0
    assert ot.score_expired_recommendations(eng, now=AFTER_TUE)["scored"] == 1


def test_a_weekend_expiry_settles_on_the_friday_close() -> None:
    eng = _db()
    sat = date(2026, 10, 31)
    fri = date(2026, 10, 30)
    with eng.begin() as c:
        _rec(c, 1, "SPY", sat)
        _close(c, "SPY", fri, 101.0, _ny(fri, 19))
    ot.score_expired_recommendations(eng, now=datetime(2026, 11, 2, 12, tzinfo=UTC))
    assert _stored(eng)[1] == ("LOSS", -0.5, "settled_close")


def test_settled_close_reads_nothing_after_the_session() -> None:
    eng = _db()
    with eng.begin() as c:
        _close(c, "SPY", TUE + timedelta(days=1), 150.0, _ny(TUE + timedelta(days=1), 19))
    price, waiting = ot._settled_close_at_expiry(eng, "SPY", TUE, GENERATED, AFTER_TUE + timedelta(days=9))
    assert price is None and waiting is False


def test_fallback_legs_carry_their_basis(monkeypatch: pytest.MonkeyPatch) -> None:
    import types

    class _Conn:
        def __init__(self, answers):
            self.answers = answers

        def execute(self, *a, **k):
            ans = self.answers.pop(0)
            return types.SimpleNamespace(fetchone=lambda: ans)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return None

    def engine(answers):
        return types.SimpleNamespace(connect=lambda: _Conn(list(answers)))

    monkeypatch.setattr(ot, "_fetch_yfinance_price", lambda t, d: 7.0)
    assert ot._get_price_at_date(engine([(5.0,)]), "X", TUE) == (5.0, "options_capture")
    assert ot._get_price_at_date(engine([None, (6.0,)]), "X", TUE) == (6.0, "raw_close_window")
    assert ot._get_price_at_date(engine([None, None]), "X", TUE) == (7.0, "yfinance_download")
    monkeypatch.setattr(ot, "_fetch_yfinance_price", lambda t, d: None)
    assert ot._get_price_at_date(engine([None, None]), "X", TUE) is None


def test_bases_match_the_migration_and_schema() -> None:
    import pathlib

    from migrations.versions import opt_rec_settle_basis_20261211 as mig

    assert set(ot.SETTLE_BASES) == set(mig.SETTLE_BASES)
    repo = pathlib.Path(__file__).resolve().parent.parent
    schema = (repo / "schema.sql").read_text(encoding="utf-8")
    for basis in ot.SETTLE_BASES:
        assert f"'{basis}'" in schema
        assert f"'{basis}'" in pathlib.Path(mig.__file__).read_text(encoding="utf-8")


# ── the portfolio reader ───────────────────────────────────────────────────

def test_open_and_awaiting_are_complementary_by_the_new_york_date() -> None:
    eng = _db()
    with eng.begin() as c:
        _rec(c, 1, "SPY", MON)                         # expired yesterday (New York): awaiting
        _rec(c, 2, "SPY", TUE)                         # expires today: open
        _rec(c, 3, "SPY", TUE + timedelta(days=7))     # open
        c.execute(text("INSERT INTO options_recommendations (id, ticker, expiry, outcome, actual_return) "
                       "VALUES (4, 'SPY', :x, 'WIN', 0.004), (5, 'SPY', :x, 'EXPIRED', -0.001)"),
                  {"x": MON})
    evening = _ny(TUE, 21).astimezone(UTC)             # already the next day in UTC
    out = _read_portfolio_options_pnl(eng, now=evening)
    assert out["market_date"] == TUE.isoformat()
    assert (out["open"], out["awaiting_settlement"]) == (2, 1)
    unscored = out["total_recommendations"] - out["wins"] - out["losses"]
    assert out["open"] + out["awaiting_settlement"] == unscored
    # Full precision: a total under 0.5% is not rounded to 0.00 of a fraction.
    assert out["total_return"] == pytest.approx(0.003)
