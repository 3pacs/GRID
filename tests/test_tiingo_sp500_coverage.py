"""Every S&P 500 member gets Tiingo closes (GRID #1311).

On 2026-12-11, 443 of the 503 members on ``config/sp500_membership.json``
had a stored TIINGO ``YF:<T>:adj_close`` row (88.1 %), below the 95 % member
coverage ``features/true_breadth.py`` needs. Current members now join the
routine Tiingo list; current and departed members get a one-time history
backfill over their member windows (``scripts/tiingo_vs1_v3_backfill.py
--sp500-members``).

Local fakes only: no network (``requests.get`` is replaced), no database.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pytest
import requests

import ingestion.tiingo_pull as tp
from ingestion.altdata.finra_dix import Membership
from ingestion.tiingo_pull import (
    SP500_WARMUP_DAYS,
    MemberWindow,
    TiingoPuller,
    sp500_member_windows,
    sp500_tiingo_symbol,
)
from scripts import tiingo_vs1_v3_backfill as bf

ROOT = Path(__file__).resolve().parents[1]
TODAY = date(2026, 12, 22)

DOC: dict[str, Any] = {
    "version": "sp500-membership/1",
    "base_date": "2016-12-30",
    "covers_to": "2026-08-18",
    "base_members": ["AAPL", "BRK.B", "OLDCO", "BACK"],
    "changes": [
        {"date": "2018-03-19", "add": ["NEWCO"], "remove": ["OLDCO"]},
        {"date": "2019-06-03", "add": [], "remove": ["BACK"]},
        {"date": "2021-01-04", "add": ["BACK", "BRK-B"], "remove": []},   # re-added; BRK-B == BRK.B
        {"date": "2022-02-01", "add": ["AAPL"], "remove": ["AAPL"]},       # same-day remove + add
    ],
}


def _write_doc(tmp_path: Path, doc: dict[str, Any] = DOC) -> Path:
    path = tmp_path / "sp500_membership.json"
    path.write_text(json.dumps(doc))
    return path


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def _refuse(*_a: Any, **_k: Any) -> None:
        raise AssertionError("live HTTP attempted")

    monkeypatch.setattr(requests, "get", _refuse)


# ── the ticker set ───────────────────────────────────────────────────────


def test_windows_cover_exactly_current_and_historical_members_of_the_real_file() -> None:
    doc = json.loads((ROOT / "config" / "sp500_membership.json").read_text())
    ever = set(doc["base_members"])
    for ch in doc["changes"]:
        ever |= set(ch["add"]) | set(ch["remove"])
    current = Membership(doc).on(TODAY)

    windows = sp500_member_windows()
    tickers = [w.ticker for w in windows]
    assert len(tickers) == len(set(tickers))                                  # one entry per ticker
    assert set(tickers) == {sp500_tiingo_symbol(t) for t in ever}
    assert {w.ticker for w in windows if w.current} == {sp500_tiingo_symbol(t) for t in current}
    assert {w.ticker for w in windows if not w.current} == {
        sp500_tiingo_symbol(t) for t in ever - current}
    assert {"BRK-B", "BF-B"} <= set(tickers)
    assert not any("." in t for t in tickers)


def test_routine_list_is_the_current_members() -> None:
    doc = json.loads((ROOT / "config" / "sp500_membership.json").read_text())
    current = {sp500_tiingo_symbol(t) for t in Membership(doc).on(TODAY)}
    assert set(TiingoPuller.sp500_tickers()) == current
    assert all(tp.is_tiingo_equity(t) for t in current)


def test_member_windows_from_a_dated_file(tmp_path: Path) -> None:
    got = {w.ticker: w for w in sp500_member_windows(_write_doc(tmp_path))}
    assert sorted(got) == ["AAPL", "BACK", "BRK-B", "NEWCO", "OLDCO"]
    assert got["OLDCO"] == MemberWindow("OLDCO", date(2016, 12, 30), date(2018, 3, 19), 1)
    assert got["NEWCO"] == MemberWindow("NEWCO", date(2018, 3, 19), None, 1)
    assert got["BACK"] == MemberWindow("BACK", date(2016, 12, 30), None, 2)       # re-added
    assert got["BRK-B"] == MemberWindow("BRK-B", date(2016, 12, 30), None, 1)    # BRK.B and BRK-B are one
    assert got["AAPL"] == MemberWindow("AAPL", date(2016, 12, 30), None, 1)      # never left


@pytest.mark.parametrize("member, symbol", [
    ("BRK.B", "BRK-B"), ("BF.B", "BF-B"), (" brk.b ", "BRK-B"), ("BRK-B", "BRK-B"), ("AAPL", "AAPL"),
])
def test_class_shares_take_tiingos_dash(member: str, symbol: str) -> None:
    assert sp500_tiingo_symbol(member) == symbol
    assert tp.is_tiingo_equity(symbol)


def test_class_share_series_matches_the_stored_spelling() -> None:
    from normalization.entity_map import NEW_MAPPINGS_V2

    assert NEW_MAPPINGS_V2["YF:BRK-B:adj_close"] == "brk-b_full"


# ── fetch windows ────────────────────────────────────────────────────────


def test_fetch_window_warmup_removal_and_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tp, "tiingo_cutoff", lambda _sid: None)
    departed = MemberWindow("OLDCO", date(2016, 12, 30), date(2018, 3, 19))
    start, end = departed.fetch_window(TODAY)
    assert (date(2016, 12, 30) - start).days == SP500_WARMUP_DAYS
    assert end == date(2018, 3, 19)                       # nothing after the departure
    current = MemberWindow("NEWCO", date(2018, 3, 19), None)
    assert current.fetch_window(TODAY)[1] == TODAY
    assert departed.fetch_window(TODAY, floor=date(2017, 1, 1))[0] == date(2017, 1, 1)


def test_fetch_window_stops_at_the_sidecars_last_session(monkeypatch: pytest.MonkeyPatch) -> None:
    cutoffs = {"YF:GONE:close": date(2025, 7, 18), "YF:FX:close": date.min}
    monkeypatch.setattr(tp, "tiingo_cutoff", lambda sid: cutoffs.get(sid))
    assert MemberWindow("GONE", date(2016, 12, 30), date(2025, 7, 23)).fetch_window(TODAY)[1] == date(2025, 7, 18)
    start, end = MemberWindow("FX", date(2016, 12, 30), None).fetch_window(TODAY)
    assert end < start                                      # no trusted session at all


# ── routine list, degradation ────────────────────────────────────────────


def test_default_tickers_add_current_members_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tp, "SP500_MEMBERSHIP_PATH", _write_doc(tmp_path))
    tickers = TiingoPuller.default_tickers(None)
    assert {"BRK-B", "NEWCO", "BACK"} <= set(tickers)
    assert "OLDCO" not in tickers                          # departed: backfill only
    assert "BRK.B" not in tickers
    assert len(tickers) == len(set(tickers))


@pytest.mark.parametrize("content", [None, "not json", json.dumps({"base_date": "2016-12-30"}),
                                     json.dumps({**DOC, "base_members": ["AAPL", 7]})])
def test_missing_or_malformed_membership_degrades_to_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, content: str | None,
) -> None:
    path = tmp_path / "sp500_membership.json"
    if content is not None:
        path.write_text(content)
    monkeypatch.setattr(tp, "SP500_MEMBERSHIP_PATH", path)
    assert TiingoPuller.sp500_tickers() == []
    assert "AAPL" in TiingoPuller.default_tickers(None)    # the rest of the list is unaffected


def test_missing_api_key_still_refuses_to_build_a_puller(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tp, "_TIINGO_API_KEY", "")
    with pytest.raises(ValueError, match="TIINGO_API_KEY"):
        TiingoPuller(object())


# ── mocked API: what one member fetch sends and stores ───────────────────


class _Resp:
    def __init__(self, status: int, body: Any = None) -> None:
        self.status_code, self._body, self.headers = status, body, {}

    def json(self) -> Any:
        return self._body

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.exceptions.HTTPError(str(self.status_code))


def _bare_puller(inserted: list[list[dict[str, Any]]]) -> TiingoPuller:
    puller = TiingoPuller.__new__(TiingoPuller)
    puller.source_id = 524

    def _insert(rows: list[dict[str, Any]]) -> int:
        inserted.append(rows)
        return len(rows)

    puller._insert_rows = _insert  # type: ignore[method-assign]
    return puller


def test_class_share_fetch_uses_the_dash_and_the_member_window(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, dict]] = []

    def _get(url: str, headers: dict, params: dict, timeout: int) -> _Resp:
        calls.append((url, params))
        return _Resp(200, [{"date": "2017-01-03T00:00:00.000Z", "open": 1.0, "high": 2.0, "low": 0.5,
                            "close": 1.5, "volume": 10, "adjClose": 1.4, "splitFactor": 1.0}])

    monkeypatch.setattr(requests, "get", _get)
    inserted: list[list[dict[str, Any]]] = []
    puller = _bare_puller(inserted)
    res = puller.pull_ticker("BRK-B", start_date=date(2016, 3, 5), end_date=date(2018, 3, 19))
    assert res["status"] == "SUCCESS"
    url, params = calls[0]
    assert url.endswith("/tiingo/daily/BRK-B/prices")
    assert (params["startDate"], params["endDate"]) == ("2016-03-05", "2018-03-19")
    sids = {r["sid"] for r in inserted[0]}
    assert "YF:BRK-B:adj_close" in sids and "YF:BRK-B:close" in sids
    assert {r["od"] for r in inserted[0]} == {date(2017, 1, 3)}


def test_a_departed_member_tiingo_lacks_is_skipped_with_a_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(requests, "get", lambda *_a, **_k: _Resp(404))
    monkeypatch.setattr(tp, "tiingo_cutoff", lambda _sid: None)
    warnings: list[str] = []
    monkeypatch.setattr(bf.log, "warning", lambda msg, **kw: warnings.append(msg.format(**kw)))
    inserted: list[list[dict[str, Any]]] = []
    plan = bf.plan_sp500([MemberWindow("OLDCO", date(2016, 12, 30), date(2018, 3, 19))],
                         today=TODAY, summary=None)
    bf.run_sp500(_bare_puller(inserted), plan, should_continue=lambda: True, min_interval_s=0)
    assert plan[0]["status"] == "PARTIAL" and inserted == []
    assert any("OLDCO" in w and "departed member" in w for w in warnings)
    report = bf.sp500_report(plan, mode="departed", dry_run=False, today=TODAY)
    assert report["no_tiingo_data"] == ["OLDCO"] and report["failed"] == []


# ── backfill plan and run ────────────────────────────────────────────────


class _FakePuller:
    def __init__(self, status: dict[str, str] | None = None) -> None:
        self.calls: list[tuple[str, date, date]] = []
        self.status = status or {}

    def pull_ticker(self, ticker: str, start_date: date, end_date: date, limiter: Any = None) -> dict:
        self.calls.append((ticker, start_date, end_date))
        return {"ticker": ticker, "status": self.status.get(ticker, "SUCCESS"),
                "rows_inserted": 6, "errors": []}


WINDOWS = [
    MemberWindow("AAPL", date(2016, 12, 30), None),
    MemberWindow("BRK-B", date(2016, 12, 30), None),
    MemberWindow("OLDCO", date(2016, 12, 30), date(2018, 3, 19)),
]


@pytest.fixture
def _no_sidecar(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tp, "tiingo_cutoff", lambda _sid: None)


@pytest.mark.usefixtures("_no_sidecar")
def test_each_ticker_is_fetched_once_over_its_window() -> None:
    plan = bf.plan_sp500(WINDOWS, today=TODAY, summary=None)
    puller = _FakePuller()
    bf.run_sp500(puller, plan, should_continue=lambda: True, min_interval_s=0)
    assert [c[0] for c in puller.calls] == ["AAPL", "BRK-B", "OLDCO"]
    assert puller.calls[2] == ("OLDCO", date(2016, 3, 5), date(2018, 3, 19))
    assert puller.calls[0][2] == TODAY


@pytest.mark.usefixtures("_no_sidecar")
def test_a_rerun_after_a_complete_backfill_fetches_nothing() -> None:
    def stored(t: str) -> tuple[str, str, int]:
        w = next(w for w in WINDOWS if w.ticker == t)
        start, end = w.fetch_window(TODAY)
        return start.isoformat(), end.isoformat(), 2000

    plan = bf.plan_sp500(WINDOWS, today=TODAY, summary=stored)
    puller = _FakePuller()
    bf.run_sp500(puller, plan, should_continue=lambda: True, min_interval_s=0)
    assert puller.calls == []
    assert {e["action"] for e in plan} == {"skip_covered"}
    refetch = bf.plan_sp500(WINDOWS, today=TODAY, summary=stored, refetch=True)
    assert {e["action"] for e in refetch} == {"fetch"}


@pytest.mark.usefixtures("_no_sidecar")
def test_routine_only_history_is_not_covered() -> None:
    # A current member with closes only since the routine 2020 start still needs 2016-2019.
    plan = bf.plan_sp500(WINDOWS[:1], today=TODAY, summary=lambda _t: ("2020-01-02", "2026-12-21", 1750))
    assert plan[0]["action"] == "fetch"
    assert plan[0]["est_bytes"] == plan[0]["est_sessions"] * bf.BYTES_PER_ROW


@pytest.mark.usefixtures("_no_sidecar")
def test_a_stop_leaves_the_rest_unattempted() -> None:
    plan = bf.plan_sp500(WINDOWS, today=TODAY, summary=None)
    answers = iter([True, False])
    puller = _FakePuller()
    bf.run_sp500(puller, plan, should_continue=lambda: next(answers, False), min_interval_s=0)
    assert [c[0] for c in puller.calls] == ["AAPL"]
    report = bf.sp500_report(plan, mode="all", dry_run=False, today=TODAY)
    assert report["unattempted"] == ["BRK-B", "OLDCO"]


def test_select_windows_modes() -> None:
    assert [w.ticker for w in bf.select_windows(WINDOWS, "current")] == ["AAPL", "BRK-B"]
    assert [w.ticker for w in bf.select_windows(WINDOWS, "departed")] == ["OLDCO"]
    assert len(bf.select_windows(WINDOWS, "all")) == 3
    with pytest.raises(ValueError):
        bf.select_windows(WINDOWS, "some")


def test_weekdays_between() -> None:
    assert bf.weekdays_between(date(2026, 12, 21), date(2026, 12, 27)) == 5    # Mon..Sun
    assert bf.weekdays_between(date(2026, 12, 26), date(2026, 12, 27)) == 0    # weekend
    assert bf.weekdays_between(date(2026, 12, 22), date(2026, 12, 21)) == 0


# ── entry point ──────────────────────────────────────────────────────────


def _main(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *extra: str, hold: bool = False) -> tuple[int, dict]:
    monkeypatch.setattr(tp, "SP500_MEMBERSHIP_PATH", _write_doc(tmp_path))
    monkeypatch.setattr(tp, "tiingo_cutoff", lambda _sid: None)
    monkeypatch.setattr(bf, "get_engine", lambda: object())
    monkeypatch.setattr(bf, "tiingo_source_id", lambda _e: 524)
    monkeypatch.setattr(bf, "obs_date_summary", lambda _e, _s, _t: (None, None, 0))
    monkeypatch.setattr(bf, "in_capture_hold", lambda _now: hold)
    out = tmp_path / "report.json"
    code = bf.main(["--sp500-members", "all", "--report-out", str(out), *extra])
    return code, (json.loads(out.read_text()) if out.exists() else {})


def test_dry_run_needs_no_key_and_makes_no_call(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(tp, "_TIINGO_API_KEY", "")
    code, report = _main(monkeypatch, tmp_path, "--dry-run")
    assert code == 0 and report["dry_run"] is True
    assert (report["tickers"], report["current_members"], report["departed_members"]) == (5, 4, 1)
    assert report["to_fetch"] == 5 and report["est_bytes_upper_bound"] > 0
    assert "status" not in report["results"][0]


def test_real_run_without_a_key_stops_cleanly(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(tp, "_TIINGO_API_KEY", "")
    code, report = _main(monkeypatch, tmp_path)
    assert code == bf.EXIT_NO_KEY and report == {}


def test_real_run_refuses_the_capture_hold(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(tp, "_TIINGO_API_KEY", "set-for-test")
    monkeypatch.setattr(bf, "_make_puller", lambda _e: pytest.fail("puller built inside the hold"))
    code, report = _main(monkeypatch, tmp_path, hold=True)
    assert code == bf.EXIT_CAPTURE_HOLD and report == {}


def test_real_run_writes_the_report(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    puller = _FakePuller({"OLDCO": "PARTIAL"})
    puller.source_id = 524  # type: ignore[attr-defined]
    monkeypatch.setattr(bf, "_make_puller", lambda _e: puller)
    code, report = _main(monkeypatch, tmp_path)
    assert code == 0
    assert sorted(c[0] for c in puller.calls) == ["AAPL", "BACK", "BRK-B", "NEWCO", "OLDCO"]
    assert report["no_tiingo_data"] == ["OLDCO"] and report["succeeded"] == 4
    assert report["rows_inserted"] == 30


def test_capture_hold_is_the_routine_pulls_hold() -> None:
    assert bf.in_capture_hold(datetime(2026, 12, 22, 0, 0, tzinfo=timezone.utc))          # 19:00 EST
    assert not bf.in_capture_hold(datetime(2026, 12, 22, 2, 0, tzinfo=timezone.utc))      # 21:00 EST


@pytest.mark.parametrize("argv", [["--dry-run"], ["--refetch"],
                                  ["--sp500-members", "all", "--tickers-file", "x.json"]])
def test_flag_combinations_are_refused(argv: list[str], tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        bf.main([*argv, "--report-out", str(tmp_path / "r.json")])


def test_a_forward_test_keeps_its_names_until_its_verdict_day(tmp_path: Path) -> None:
    (tmp_path / "forward-1.json").write_text(json.dumps({"verdict_on": "2027-06-15", "etfs": ["SPY"], "stocks": ["GONE", "BRK-B"]}))
    (tmp_path / "forward-2.json").write_text("not json")
    assert TiingoPuller.forward_test_tickers(date(2027, 6, 15), tmp_path) == ["BRK-B", "GONE", "SPY"]
    assert TiingoPuller.forward_test_tickers(date(2027, 6, 16), tmp_path) == []
    assert TiingoPuller.forward_test_tickers(date(2027, 6, 15), tmp_path / "none") == []


def test_the_routine_list_holds_the_forward_tests_names(monkeypatch: pytest.MonkeyPatch) -> None:
    assert len(TiingoPuller.forward_test_tickers(date(2027, 1, 4))) == 505
    monkeypatch.setattr(TiingoPuller, "forward_test_tickers", staticmethod(lambda: ["LEFTIDX"]))
    assert "LEFTIDX" in TiingoPuller.default_tickers()
