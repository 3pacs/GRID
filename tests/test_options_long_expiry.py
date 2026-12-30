"""Which longer expiry is kept from the closing response, and when none is (ingestion/options_long_expiry.py)."""

from __future__ import annotations

import inspect
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from ingestion import options, options_long_expiry as ole, options_schwab
from scripts import run_options_closing as roc
from tests.test_options_schwab_provider import _body, _client

DAY = date(2026, 11, 5)
NEAR = tuple(date(2026, 11, d) for d in (6, 9, 10, 11, 12, 13, 16, 17, 18, 19, 20, 27))      # the nearest twelve


@pytest.fixture(autouse=True)
def _clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(options, "_utc_now", lambda: datetime(2026, 11, 5, 20, 54, tzinfo=timezone.utc))


def ts(day: date) -> int:
    return options._expiry_ts(day)


@pytest.mark.parametrize("offsets,kept", [((1, 34), None), ((1, 35), 35), ((34, 36, 41), 36), ((), None)])
def test_the_nearest_expiry_at_least_35_days_out(offsets: tuple[int, ...], kept: int | None) -> None:
    chosen = ole.choose_expiry([ts(DAY + timedelta(days=o)) for o in offsets], DAY)
    assert chosen == (None if kept is None else ts(DAY + timedelta(days=kept)))


def test_the_first_window_always_reaches_a_friday_that_far_out() -> None:
    last = options_schwab.WINDOWS_DAYS[0][1]
    for start in range(7):
        days = [DAY + timedelta(days=start + o) for o in range(ole.MIN_DAYS, last + 1)]
        assert sum(d.weekday() == 4 for d in days) == 1


def test_the_minimum_is_past_every_21_session_window() -> None:
    from ingestion.market_calendar import LIVE_XNYS, SessionManifest

    days = SessionManifest((LIVE_XNYS,)).days
    assert max((b - a).days for a, b in zip(days, days[21:])) < ole.MIN_DAYS


def downloaded(expiries: tuple[date, ...], **body: Any) -> Any:
    client, market, _sleeps = _client(_body("SPY", expiries, **body))
    assert client.downloaded_expirations("SPY") == []
    client.get_options("SPY")
    return client, market


def test_the_download_lists_what_the_capture_drops_and_requests_nothing() -> None:
    client, market = downloaded((*NEAR, date(2026, 12, 11)))
    assert client.downloaded_expirations("SPY")[-1] == ts(date(2026, 12, 11))
    assert client.downloaded_expirations("QQQ") == []
    assert len(market.calls) == 1


class _Engine:
    """Answers the header read-back; a second transaction, the write's, fails the test."""

    opened = 0

    def __init__(self, **header: Any) -> None:
        at = datetime(2026, 11, 5, 20, 54, tzinfo=timezone.utc)
        self.header = {"ticker": "SPY", "snap_date": DAY, "capture_ordinal": 9, "capture_started_at": at,
                       "capture_completed_at": at, "spot_price": 70.2, "provider_regular_market_at": at,
                       "spot_provider": "schwab", "clock_metadata": {"provider": "schwab"},
                       "capture_source": "options_closing", "backfilled": False, **header}

    def connect(self) -> Any:
        return self

    __enter__ = connect

    def __exit__(self, *_args: object) -> None:
        return None

    def begin(self) -> Any:
        self.opened += 1
        if self.opened > 1:
            pytest.fail("nothing may be written")
        return self

    def execute(self, *_args: Any) -> Any:
        return self

    mappings = connect

    def first(self) -> Any:
        return self.header


RESULT = {"ticker": "SPY", "status": "SUCCESS", "capture_batch_id": "main"}


@pytest.mark.parametrize("expiries,header,result,ordinal,reason", [
    (NEAR, {}, {}, 1, "no_expiry_that_far_in_the_response"),
    ((*NEAR[:5], date(2026, 12, 11)), {}, {}, 1, "already_in_the_closing_batch"),
    ((*NEAR, date(2026, 12, 11)), {}, {}, 9, "ordinal_would_be_the_latest"),
    ((*NEAR, date(2026, 12, 11)), {"capture_source": "options_dedicated"}, {}, 1, "closing_batch_not_found"),
    ((*NEAR, date(2026, 12, 11)), {"backfilled": True}, {}, 1, "closing_batch_not_found"),
    ((*NEAR, date(2026, 12, 11)), {"ticker": "QQQ"}, {"ticker": "QQQ"}, 1, "closing_batch_not_found"),
    ((*NEAR, date(2026, 12, 11)), {"provider_regular_market_at": None}, {}, 1, "closing_batch_not_found"),
    ((*NEAR, date(2026, 12, 11)), {"spot_provider": "yahoo"}, {}, 1, "closing_batch_not_found"),
    ((*NEAR, date(2026, 12, 11)), {}, {"status": "SKIPPED"}, 1, "closing_capture_not_stored"),
])
def test_when_nothing_is_stored(expiries: Any, header: Any, result: Any, ordinal: int, reason: str) -> None:
    client = _client(_body("SPY", expiries), _body("SPY", ()))[0]         # under 12 expiries it asks for its second page
    client.get_options("SPY")
    out = ole.keep_long_expiry(_Engine(**header), client, {**RESULT, **result}, ordinal, time.monotonic() + 20)
    assert (out["status"], out["reason"]) == ("NOT_STORED", reason)


def test_an_expiry_with_one_side_missing_is_not_stored() -> None:
    body = _body("SPY", (*NEAR, date(2026, 12, 11)))
    body["putExpDateMap"] = {k: v for k, v in body["putExpDateMap"].items() if not k.startswith("2026-12-11")}
    client = _client(body)[0]
    client.get_options("SPY")
    assert ole.keep_long_expiry(_Engine(), client, RESULT, 1, time.monotonic() + 20)["reason"] == "one_side_missing"


def test_a_failure_is_reported_and_does_not_escape(monkeypatch: pytest.MonkeyPatch) -> None:
    class Puller:
        engine = None
        _yahoo = type("C", (), {"schwab": None})()

    assert roc.reserve_long_expiry(Puller()) == {}                      # no database: no ordinal, the capture goes on
    monkeypatch.setattr(ole, "keep_long_expiry", lambda *_a: (_ for _ in ()).throw(ValueError("x")))
    assert roc.keep_long_expiries(Puller(), [RESULT], {"SPY": 1}, began=0.0) == {"SPY": {"status": "FAILED", "reason": "ValueError"}}
    assert roc.keep_long_expiries(Puller(), [RESULT], {}, began=0.0) == {
        "SPY": {"status": "NOT_STORED", "reason": "no_ordinal_reserved"}}
    assert roc.keep_long_expiries(Puller(), [{**RESULT, "status": "SKIPPED"}], {"SPY": 1}, began=0.0) == {}


def test_the_write_starts_only_with_time_left_and_well_before_the_unit_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    class Untouched:
        def begin(self) -> Any:
            pytest.fail("the database may not be asked")

    late = ole.keep_long_expiry(Untouched(), None, RESULT, 1, time.monotonic() + ole.STATEMENT_SECONDS)
    assert late["reason"] == "no_time_left"

    seen: list[float] = []
    monkeypatch.setattr(ole, "keep_long_expiry", lambda *a: seen.append(a[-1]) or {})
    monkeypatch.setattr(roc.time, "monotonic", lambda: 1000.0)
    puller = type("P", (), {"engine": None, "_yahoo": type("C", (), {"schwab": None})()})()
    roc.keep_long_expiries(puller, [RESULT], {"SPY": 1}, began=990.0)        # an ordinary run
    roc.keep_long_expiries(puller, [RESULT], {"SPY": 1}, began=770.0)        # 230 s in, after a waited hold
    assert seen == [1020.0, 1010.0]
    template = (Path(roc.__file__).resolve().parents[1] / "deploy/systemd/grid-options-closing.service.template").read_text()
    assert "TimeoutStartSec=5min" in template and roc.LONG_EXPIRY_LAST_SECOND + ole.STATEMENT_SECONDS <= 5 * 60 - 45


def test_the_names_match_the_closing_runner_and_the_writer_policy_count() -> None:
    assert ole.PARENT_SOURCE == roc.CLOSING_CAPTURE_SOURCE and ole.TICKERS == roc.CLOSING_TICKERS
    assert "'" + ole.CAPTURE_SOURCE + "'" in inspect.getsource(options.automatic_options_capture_guard)
