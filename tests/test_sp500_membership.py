"""Which S&P 500 member file a live reader opens, and the daily refresh that keeps the runtime one.

``ingestion/sp500_membership.py`` (the choice), ``scripts/build_sp500_membership.py --runtime`` (the refresh),
the breadth readers that use the choice, and the unit templates that schedule the refresh. Every member list here is
made up, and nothing is downloaded: the refresh is given its source as text, and ``urlopen`` fails any test that
reaches it.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import urllib.error
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import text as sql_text

from features import true_breadth as TB
from ingestion import sp500_membership as MF
from ingestion.altdata import finra_dix
from intelligence.regime import market_state as M
from scripts import build_sp500_membership as B
from tests.test_market_state import (
    AS_OF,
    BACKFILL,
    CAL,
    _ins,
    _seed,
    engine,  # noqa: F401  (fixture)
)

ROOT = Path(__file__).resolve().parents[1]
SYSTEMD = ROOT / "deploy" / "systemd"
TODAY = date(2026, 3, 10)
NOW = datetime(2026, 3, 10, 21, 5, tzinfo=timezone.utc)          # 17:05 in New York, the same day
CORE = sorted(f"X{i:03d}" for i in range(500))
COMMITTED = {"version": MF.VERSION, "source": "s", "generated_at": "t", "base_date": "2026-01-02",
             "base_members": sorted([*CORE, "AAA", "BBB"]),
             "changes": [{"date": "2026-02-02", "add": ["CCC"], "remove": ["AAA"]}],
             "covers_to": "2026-02-02", "last_count": 502,
             "checked_through": "2026-03-06", "checked": {"at": "t", "source": "s"}}
#: The source's rows: the stored history, then one change the committed file does not have yet.
ROWS = [("2026-01-02", {*CORE, "AAA", "BBB"}), ("2026-02-02", {*CORE, "BBB", "CCC"}),
        ("2026-03-09", {*CORE, "CCC", "DDD"})]
NEWS = {"date": "2026-03-09", "add": ["DDD"], "remove": ["BBB"]}


@pytest.fixture(autouse=True)
def _no_network(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("a test reached the network")

    monkeypatch.setattr(B.urllib.request, "urlopen", refuse)


def _csv(rows=ROWS) -> str:
    return "date,tickers\n" + "".join(f'{d},"{",".join(sorted(m))}"\n' for d, m in rows)


def _write(path: Path, doc: dict) -> Path:
    path.write_text(json.dumps(doc, indent=1) + "\n")
    return path


@pytest.fixture
def files(tmp_path):
    """(committed file, runtime path) in two directories, as a release tree and a state directory are."""
    (tmp_path / "release").mkdir()
    (tmp_path / "state").mkdir()
    return _write(tmp_path / "release" / "sp500_membership.json", COMMITTED), tmp_path / "state" / "members.json"


def _runtime_doc(**over) -> dict:
    return {**COMMITTED, "changes": [*COMMITTED["changes"], NEWS], "covers_to": "2026-03-09", "last_count": 502,
            "checked_through": "2026-03-09", **over}


def _select(files, **kw) -> MF.MemberFile:
    committed, runtime = files
    return MF.select(runtime, committed_path=committed, today=TODAY, **kw)


# ── the choice ───────────────────────────────────────────────────────────────

def test_without_a_runtime_path_the_committed_file_is_read(files):
    committed, _ = files
    for blank in (None, "", "   "):
        got = MF.select(blank, committed_path=committed, today=TODAY)
        assert (got.origin, got.name, got.runtime_status, got.runtime_reason) == (
            "committed", "config/sp500_membership.json", "not_configured", None)
        assert got.raw == committed.read_bytes() and got.doc == COMMITTED
        assert got.sha256 == got.committed_sha256 == hashlib.sha256(got.raw).hexdigest()
        assert got.runtime_sha256 is None


def test_an_absent_runtime_file_falls_back_and_says_so(files):
    got = _select(files)
    assert (got.origin, got.runtime_status) == ("committed", "absent") and "not there" in got.runtime_reason


def test_a_sound_newer_runtime_file_is_read(files):
    _, runtime = files
    _write(runtime, _runtime_doc())
    got = _select(files)
    assert (got.origin, got.name, got.runtime_status, got.runtime_reason) == ("runtime", "members.json", "used", None)
    assert got.raw == runtime.read_bytes() and got.doc["checked_through"] == "2026-03-09"
    assert got.sha256 == got.runtime_sha256 == hashlib.sha256(runtime.read_bytes()).hexdigest()
    assert got.committed_sha256 == hashlib.sha256(files[0].read_bytes()).hexdigest() != got.sha256
    assert got.receipt() == {
        "file": "members.json", "origin": "runtime", "sha256": got.sha256, "committed_sha256": got.committed_sha256,
        "runtime": {"setting": "GRID_SP500_MEMBERSHIP_PATH", "status": "used", "reason": None, "sha256": got.sha256}}


def test_a_runtime_file_that_only_moved_the_check_day_is_read(files):
    _write(files[1], {**COMMITTED, "checked_through": "2026-03-10"})
    assert _select(files).origin == "runtime"
    _write(files[1], COMMITTED)                                  # equal to the committed file: not older, so read
    assert _select(files).origin == "runtime"


def test_an_older_runtime_file_loses_to_the_committed_one(files):
    _write(files[1], {**COMMITTED, "checked_through": "2026-03-05"})
    got = _select(files)
    assert (got.origin, got.runtime_status) == ("committed", "older") and "before the committed" in got.runtime_reason
    assert got.runtime_sha256 == hashlib.sha256(files[1].read_bytes()).hexdigest() and got.doc == COMMITTED


def test_more_changes_do_not_make_an_older_check_day_newer(files):
    # A change dated 03-02 that a later check of the committed file (03-06) did not find: the committed file stands.
    early = {"date": "2026-03-02", "add": ["DDD"], "remove": ["BBB"]}
    _write(files[1], _runtime_doc(changes=[*COMMITTED["changes"], early], covers_to="2026-03-02",
                                  checked_through="2026-03-02"))
    assert _select(files).runtime_status == "older"


@pytest.mark.parametrize("change", [
    lambda d: {**d, "base_members": sorted([*CORE, "AAA", "ZZZ"]),                      # another start set
               "changes": [d["changes"][0], {**NEWS, "remove": ["ZZZ"]}]},
    lambda d: {**d, "base_date": "2026-01-05"},
    lambda d: {**d, "changes": [{"date": "2026-02-03", "add": ["CCC"], "remove": ["AAA"]}, NEWS]},   # a re-dated past
    lambda d: {**d, "changes": [{"date": "2026-02-02", "add": ["CCC"], "remove": ["BBB"]},
                                {"date": "2026-03-09", "add": ["DDD"], "remove": ["AAA"]}]},         # another past
    lambda d: {**d, "changes": [], "covers_to": "2026-03-09", "last_count": 502},         # the committed change gone
], ids=["start-set", "base-date", "re-dated", "other-names", "dropped-change"])
def test_a_runtime_file_that_does_not_extend_the_committed_history_is_not_read(files, change):
    _write(files[1], change(_runtime_doc()))
    got = _select(files)
    assert (got.origin, got.runtime_status) == ("committed", "not_an_extension")
    assert got.doc == COMMITTED and got.runtime_sha256 is not None


def test_a_committed_file_that_moved_ahead_wins_until_the_next_refresh(files):
    committed, runtime = files
    _write(runtime, {**COMMITTED, "checked_through": "2026-03-09"})
    assert _select(files).origin == "runtime"
    _write(committed, _runtime_doc(checked_through="2026-03-10"))            # a merge appended the change itself
    got = _select(files)
    assert (got.origin, got.runtime_status) == ("committed", "not_an_extension")


@pytest.mark.parametrize(("change", "why"), [
    (lambda d: {**d, "version": "sp500-membership/2"}, "version"),
    (lambda d: {**d, "base_date": "2026-1-2"}, "base_date"),
    (lambda d: {**d, "base_members": ["AAA"]}, "1 members after base_date"),
    (lambda d: {**d, "base_members": [*d["base_members"], "AAA"]}, "repeats a ticker"),
    (lambda d: {**d, "base_members": [*d["base_members"][:-1], "bad ticker"]}, "not a list of tickers"),
    (lambda d: {**d, "base_members": [*d["base_members"][:-1], 7]}, "not a list of tickers"),
    (lambda d: {**d, "changes": "none"}, "changes is not a list"),
    (lambda d: {**d, "changes": [NEWS, *d["changes"]]}, "not after the one before"),
    (lambda d: {**d, "changes": [*d["changes"], {**NEWS, "date": "2026-02-02"}]}, "not after the one before"),
    (lambda d: {**d, "changes": [*d["changes"][:1], {**NEWS, "remove": ["QQQ"]}]}, "does not apply"),
    (lambda d: {**d, "changes": [*d["changes"][:1], {**NEWS, "add": ["CCC"]}]}, "does not apply"),
    (lambda d: {**d, "changes": [*d["changes"][:1], {**NEWS, "add": [], "remove": []}]}, "changes nothing"),
    (lambda d: {**d, "changes": [*d["changes"][:1], {"date": "2026-03-09", "add": ["DDD"]}]}, "remove"),
    (lambda d: {**d, "changes": [*d["changes"][:1], {**NEWS, "remove": CORE[:20]}]}, "members after change"),
    (lambda d: {**d, "covers_to": "2026-03-01"}, "covers_to is before the last change"),
    (lambda d: {**d, "covers_to": "2026-03-11"}, "covers_to is after today"),
    (lambda d: {**d, "last_count": 503}, "last_count"),
    (lambda d: {**d, "checked_through": "2026-03-11"}, "checked_through is after today"),
    (lambda d: {**d, "checked_through": 20260309}, "checked_through is not a YYYY-MM-DD day"),
    (lambda d: {**d, "checked_through": "2026-02-30"}, "checked_through is not a YYYY-MM-DD day"),
    (lambda d: [d], "not a JSON object"),
])
def test_a_runtime_file_that_fails_its_checks_is_not_read(files, change, why):
    _write(files[1], change(_runtime_doc()))
    got = _select(files)
    assert (got.origin, got.runtime_status) == ("committed", "refused")
    assert got.runtime_reason.startswith("the runtime file failed its checks: ") and why in got.runtime_reason
    assert got.doc == COMMITTED


@pytest.mark.parametrize("raw", [b"", b"{", b"\xff\xfe", b"[" * 100_000], ids=["empty", "cut", "not-text", "nested"])
def test_a_runtime_file_that_is_not_json_is_not_read_and_never_raises(files, raw):
    files[1].write_bytes(raw)
    got = _select(files)
    assert (got.origin, got.runtime_status) == ("committed", "refused") and got.doc == COMMITTED


def test_a_sound_runtime_file_over_the_size_limit_is_refused_unread(files, monkeypatch):
    # A file that passes every other check, so only the limit can refuse it.
    size = _write(files[1], _runtime_doc()).stat().st_size
    monkeypatch.setattr(MF, "MAX_BYTES", size)
    assert _select(files).origin == "runtime"                                  # at the limit: read
    monkeypatch.setattr(MF, "MAX_BYTES", size - 1)
    got = _select(files)
    assert (got.origin, got.runtime_status) == ("committed", "refused") and got.doc == COMMITTED
    assert got.runtime_reason == f"the runtime file is larger than {size - 1} bytes"
    assert got.runtime_sha256 is None                                          # refused before its bytes were read


def test_an_oversized_or_unreadable_runtime_file_is_not_read(files, monkeypatch):
    files[1].write_bytes(b" " * (MF.MAX_BYTES + 1))
    assert _select(files).runtime_status == "refused"
    files[1].unlink()
    files[1].mkdir()                                              # a directory where the file should be
    assert _select(files).runtime_status == "absent"
    files[1].rmdir()
    _write(files[1], _runtime_doc())

    def denied(self):
        raise PermissionError(13, "denied", str(self))

    monkeypatch.setattr(Path, "read_bytes", lambda self: denied(self) if self == files[1] else Path.open(self, "rb").read())
    got = _select(files)
    assert (got.origin, got.runtime_status) == ("committed", "unreadable")
    assert got.runtime_reason == "the runtime file could not be read: PermissionError"      # no path in the reason


def test_a_committed_file_that_cannot_be_read_still_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        MF.select(None, committed_path=tmp_path / "absent.json", today=TODAY)


def test_the_shipped_committed_file_passes_the_runtime_checks():
    doc = json.loads(MF.COMMITTED_PATH.read_text())
    MF.check_doc(doc, date.fromisoformat(doc["checked_through"]))
    assert MF.extends(doc, doc) and MF.last_known_day(doc) == date.fromisoformat(doc["checked_through"])
    assert MF.COMMITTED_PATH == finra_dix.MEMBERSHIP_PATH and B.COUNT_RANGE == MF.COUNT_RANGE


def test_the_setting_is_blank_by_default_and_read_stripped(monkeypatch):
    import sys
    from types import SimpleNamespace

    from config import Settings

    assert Settings.model_fields["GRID_SP500_MEMBERSHIP_PATH"].default == ""
    assert "GRID_SP500_MEMBERSHIP_PATH=\n" in (ROOT / ".env.example").read_text()
    monkeypatch.setitem(sys.modules, "config", SimpleNamespace(settings=SimpleNamespace(
        GRID_SP500_MEMBERSHIP_PATH=" /somewhere/members.json ")))
    assert MF.configured_runtime_path() == Path("/somewhere/members.json")
    monkeypatch.setitem(sys.modules, "config", SimpleNamespace(settings=SimpleNamespace(GRID_SP500_MEMBERSHIP_PATH="")))
    assert MF.configured_runtime_path() is None
    monkeypatch.setitem(sys.modules, "config", SimpleNamespace())           # settings cannot be read
    assert MF.configured_runtime_path() is None


# ── the refresh ──────────────────────────────────────────────────────────────

REVISION = {"revision": 1392937500, "revision_at": "2026-03-10T03:13:00Z"}


def _page(members) -> str:
    """A page shaped like the real one: text, the constituents table (a header row, one row per member with the
    symbol in a template and the other cells on their own lines), then more text."""
    rows = "".join(f"|-\n|| {{{{NyseSymbol|{m}}}}}\n|| [[{m} Inc.]]\n|| Industrials \n|| 1957-03-04 \n"
                   for m in sorted(members))
    return ("{{Short description|List}}\nIntro text with a {{template|X999}}.\n\n== S&P 500 component stocks ==\n"
            '{| class="wikitable sortable" id="constituents"\n|-\n![[Ticker symbol|Symbol]]\n! Security !! Sector\n'
            + rows + "|}\n\n==See also==\n* [[Other list]]\n")


def _never():
    raise AssertionError("fetched the current list when the run had already failed")


def _refresh(files, text=None, now=NOW, fetch=None, rows=ROWS, current=None, fetch_current=None):
    """One refresh. The history is ``text`` or ``rows`` as CSV; the current list is ``current`` (default: the
    members of the history's last row, so the two agree)."""
    committed, runtime = files
    listed = rows[-1][1] if current is None else current
    return B.refresh_runtime(fetch or (lambda: _csv(rows) if text is None else text),
                             fetch_current or (lambda: (_page(listed), dict(REVISION))),
                             runtime_path=runtime, committed_path=committed, now=now)


def test_the_shipped_committed_file_lists_capri_under_one_ticker():
    """Michael Kors Holdings took the ticker CPRI on 2019-01-02 and left the index on 2020-05-12. The source listed
    the company under both tickers to 2018-09-18, so breadth counted it twice. It is one member, spelled ``CPRI``
    (the spelling its stored closes use for the whole span)."""
    doc = json.loads(MF.COMMITTED_PATH.read_text())
    named = set(doc["base_members"]) | {t for ch in doc["changes"] for t in (*ch["add"], *ch["remove"])}
    assert "KORS" not in named and "CPRI" in doc["base_members"]
    members = finra_dix.Membership(doc)
    assert "CPRI" in members.on(date(2016, 12, 30)) and "CPRI" in members.on(date(2020, 5, 11))
    assert "CPRI" not in members.on(date(2020, 5, 12))
    assert len(members.on(date(2018, 9, 18))) == len(members.on(date(2018, 9, 19))) == 505


def test_the_first_run_makes_the_runtime_file_from_the_committed_one(files):
    committed, runtime = files
    before = committed.read_bytes()
    code, out = _refresh(files)
    assert code == 0 and out["outcome"] == "written" and out["exit"] == 0
    assert out["started_from"] == {"origin": "committed", "runtime_status": "absent",
                                   "runtime_reason": "the runtime file is not there"}
    assert out["check_day"] == "2026-03-10" and out["changes_appended"] == 1 and out["file"] == "members.json"
    assert (out["covers_to"], out["checked_through"], out["last_count"]) == ("2026-03-09", "2026-03-10", 502)
    doc = json.loads(runtime.read_text())
    assert doc["changes"] == [*COMMITTED["changes"], NEWS] and doc["checked_through"] == "2026-03-10"
    history_sha = hashlib.sha256(_csv().encode()).hexdigest()
    listed = {"source": B.CURRENT_LIST_PAGE, "revision": 1392937500, "revision_at": "2026-03-10T03:13:00Z",
              "sha256": hashlib.sha256(_page(ROWS[-1][1]).encode()).hexdigest(), "members": 502}
    assert doc["checked"] == {"at": "2026-03-10T21:05:00+00:00", "source": B.URL, "source_sha256": history_sha,
                              "source_last_row": "2026-03-09", "current_list": listed}
    assert out["history"] == {"source": B.URL, "sha256": history_sha, "last_row": "2026-03-09", "members": 502}
    assert out["current_list"] == listed
    assert doc["appended"] == [{"after": "2026-02-02", "to": "2026-03-09", "source": B.URL,
                                "at": "2026-03-10T21:05:00+00:00"}]
    assert out["sha256"] == hashlib.sha256(runtime.read_bytes()).hexdigest()
    assert committed.read_bytes() == before                                   # the committed file is never written
    assert stat.S_IMODE(runtime.stat().st_mode) == 0o644
    assert sorted(p.name for p in runtime.parent.iterdir()) == ["members.json"]          # no temporary file left
    chosen = _select(files)
    assert chosen.origin == "runtime" and chosen.sha256 == out["sha256"]       # and a reader now takes it


def test_a_second_run_the_same_day_writes_nothing(files):
    _refresh(files)
    runtime = files[1]
    before, mtime = runtime.read_bytes(), runtime.stat().st_mtime_ns
    code, out = _refresh(files, now=NOW + timedelta(minutes=90))
    assert code == 0 and out["outcome"] == "already_current" and out["changes_appended"] == 0
    assert out["started_from"]["origin"] == "runtime" and out["sha256"] == hashlib.sha256(before).hexdigest()
    assert runtime.read_bytes() == before and runtime.stat().st_mtime_ns == mtime


def test_the_next_day_moves_the_check_day_and_keeps_everything_else(files):
    _refresh(files)
    first = json.loads(files[1].read_text())
    code, out = _refresh(files, now=NOW + timedelta(days=1))
    assert code == 0 and out["outcome"] == "written" and out["changes_appended"] == 0
    second = json.loads(files[1].read_text())
    assert second["checked_through"] == "2026-03-11" and second["checked"]["at"] == "2026-03-11T21:05:00+00:00"
    assert {k: v for k, v in second.items() if k not in ("checked_through", "checked")} == {
        k: v for k, v in first.items() if k not in ("checked_through", "checked")}


def test_the_check_day_is_the_new_york_day_of_the_run(files):
    late = datetime(2026, 3, 11, 2, 0, tzinfo=timezone.utc)                    # 22:00 on 03-10 in New York
    code, out = _refresh(files, now=late)
    assert code == 0 and out["check_day"] == "2026-03-10" and out["checked_through"] == "2026-03-10"


@pytest.mark.parametrize("error", [
    urllib.error.URLError("no route"), urllib.error.HTTPError(B.URL, 404, "Not Found", None, None),
    TimeoutError("timed out"), ConnectionResetError("reset"), B.http.client.IncompleteRead(b"x"),
], ids=["url", "http-404", "timeout", "reset", "cut-short"])
def test_an_unreachable_source_leaves_the_file_untouched_and_exits_3(files, error):
    _refresh(files)
    before, mtime = files[1].read_bytes(), files[1].stat().st_mtime_ns

    def fetch():
        raise error

    code, out = _refresh(files, fetch=fetch, fetch_current=_never, now=NOW + timedelta(days=1))
    assert code == 3 and out["outcome"] == "source_unreachable" and out["exit"] == 3 and out["which"] == "history"
    assert type(error).__name__ in out["reason"] and "sha256" not in out
    assert files[1].read_bytes() == before and files[1].stat().st_mtime_ns == mtime
    assert _select(files).doc["checked_through"] == "2026-03-10"               # readers keep yesterday's file


def test_an_unreachable_source_on_the_first_run_creates_nothing(files):
    def fetch():
        raise urllib.error.URLError("no route")

    code, out = _refresh(files, fetch=fetch, fetch_current=_never)
    assert code == 3 and out["outcome"] == "source_unreachable"
    assert not files[1].exists() and list(files[1].parent.iterdir()) == []
    assert _select(files).origin == "committed"


@pytest.mark.parametrize(("text", "why"), [
    ("", "no rows"),
    ("<html>rate limited</html>", "no rows"),
    ("day,names\n2026-01-02,AAA\n", "not a table"),
    (_csv([*ROWS[:2], ("2026-03-09", {*CORE, "CCC", "ZZZ"})]), "members on 2026-03-09 differ"),
    (_csv(ROWS[:2]), "does not reach 2026-03-09"),
    (_csv([*ROWS, ("2026-03-12", ROWS[-1][1])]), "not a past date"),
    (_csv([*ROWS[:2], ("2026-03-09", set(CORE[:300]))]), "300 members"),
], ids=["empty", "html", "other-columns", "other-members", "short", "future", "thin"])
def test_a_refused_history_leaves_the_file_untouched_and_exits_4(files, text, why):
    _refresh(files)
    before, mtime = files[1].read_bytes(), files[1].stat().st_mtime_ns
    code, out = _refresh(files, text=text, fetch_current=_never, now=NOW + timedelta(days=1))
    assert code == 4 and out["outcome"] == "source_refused" and out["which"] == "history" and why in out["reason"]
    assert files[1].read_bytes() == before and files[1].stat().st_mtime_ns == mtime


# ── a day is confirmed only by a fresh current list that agrees ──────────────

def test_an_unchanged_history_alone_never_moves_the_check_day(files):
    # The stale-source case: the history is reachable and ends where the file ends, day after day, while the index
    # has in fact changed. Only the current list can say so; the checked day must stay where it was.
    _refresh(files)                                                            # confirmed 03-10
    before, mtime = files[1].read_bytes(), files[1].stat().st_mtime_ns
    changed = (ROWS[-1][1] - {"DDD"}) | {"NEW"}                                # a member swapped since
    for days, listed in ((1, changed), (2, changed), (3, ROWS[-1][1] - {"DDD"}), (4, ROWS[-1][1] | {"NEW"})):
        code, out = _refresh(files, current=listed, now=NOW + timedelta(days=days))
        assert code == 5 and out["outcome"] == "unconfirmed" and out["exit"] == 5
        assert out["only_in_history"] == sorted(ROWS[-1][1] - listed)
        assert out["only_in_current_list"] == sorted(listed - ROWS[-1][1])
        assert out["history"]["last_row"] == "2026-03-09" and out["current_list"]["members"] == len(listed)
        assert files[1].read_bytes() == before and files[1].stat().st_mtime_ns == mtime
    stored = json.loads(before)
    assert stored["checked_through"] == "2026-03-10" and "NEW" not in json.dumps(stored)      # no change invented
    late = TB.members_on_snapshot(finra_dix.Membership(stored))(date(2026, 3, 11))
    assert isinstance(late, TB.UnknownMembership) and late.reason == "after membership checked_through 2026-03-10"


def test_an_unchanged_history_with_a_matching_current_list_moves_the_check_day(files):
    _refresh(files)
    code, out = _refresh(files, now=NOW + timedelta(days=1))
    assert code == 0 and out["outcome"] == "written" and out["changes_appended"] == 0
    doc = json.loads(files[1].read_text())
    assert doc["checked_through"] == "2026-03-11" and doc["checked"]["current_list"]["members"] == 502
    assert doc["checked"]["source_last_row"] == "2026-03-09"


def test_a_new_dated_change_is_appended_only_with_the_current_list_behind_it(files):
    committed, runtime = files
    untouched = committed.read_bytes()
    _refresh(files, rows=ROWS[:2])                                             # the file as committed, confirmed
    start = runtime.read_bytes()
    # The history now lists the 03-09 change. A current list still showing the old members does not confirm it,
    # and neither does one that has moved on again: nothing is appended and the day stays.
    for listed in (ROWS[1][1], (ROWS[-1][1] - {"CCC"}) | {"NEW"}):
        code, out = _refresh(files, current=listed, now=NOW + timedelta(days=1))
        assert code == 5 and out["outcome"] == "unconfirmed" and runtime.read_bytes() == start
    # With the current list equal to the history's new end, the change and the new day arrive in one replace.
    code, out = _refresh(files, now=NOW + timedelta(days=1))
    assert code == 0 and out["outcome"] == "written" and out["changes_appended"] == 1
    doc = json.loads(runtime.read_text())
    assert doc["changes"][-1] == NEWS and (doc["covers_to"], doc["checked_through"]) == ("2026-03-09", "2026-03-11")
    assert doc["appended"][-1]["to"] == "2026-03-09" and committed.read_bytes() == untouched


@pytest.mark.parametrize("error", [urllib.error.URLError("no route"), TimeoutError("timed out"),
                                   urllib.error.HTTPError("u", 429, "Too Many Requests", None, None)],
                         ids=["url", "timeout", "http-429"])
def test_a_current_list_that_cannot_be_reached_keeps_the_file_and_says_why(files, error):
    _refresh(files)
    before, mtime = files[1].read_bytes(), files[1].stat().st_mtime_ns

    def fetch_current():
        raise error

    code, out = _refresh(files, fetch_current=fetch_current, now=NOW + timedelta(days=1))
    assert code == 3 and out["outcome"] == "source_unreachable" and out["which"] == "current_list"
    assert type(error).__name__ in out["reason"] and out["history"]["last_row"] == "2026-03-09"
    assert files[1].read_bytes() == before and files[1].stat().st_mtime_ns == mtime
    code, out = _refresh(files, now=NOW + timedelta(days=2))                   # it comes back: the day moves again
    assert code == 0 and out["checked_through"] == "2026-03-12"


@pytest.mark.parametrize(("page", "why"), [
    ("#REDIRECT [[Another page]]", "no constituents table"),
    (_page(ROWS[-1][1]).replace("|| {{NyseSymbol|X007}}", "|| X007"), "does not start with one symbol"),
    (_page(ROWS[-1][1]).replace("|| {{NyseSymbol|X007}}", "|| {{NyseSymbol|X007}} || [[X007 Inc.]]"),
     "does not start with one symbol"),
    (_page(ROWS[-1][1]).replace("{{NyseSymbol|X007}}", "{{NyseSymbol|X008}}"), "repeats a symbol"),
    (_page(ROWS[-1][1]).replace("{{NyseSymbol|X007}}", "{{NyseSymbol|x007}}"), "not a ticker"),
    (_page(CORE[:300]), "has 300 members"),
    (_page(ROWS[-1][1]).replace("\n|}", "\n"), "no constituents table"),
], ids=["redirect", "bare-symbol", "one-line-row", "repeat", "lower-case", "thin", "unclosed"])
def test_a_current_list_that_cannot_be_read_whole_is_refused(files, page, why):
    _refresh(files)
    before = files[1].read_bytes()
    code, out = _refresh(files, fetch_current=lambda: (page, dict(REVISION)), now=NOW + timedelta(days=1))
    assert code == 4 and out["outcome"] == "source_refused" and out["which"] == "current_list" and why in out["reason"]
    assert files[1].read_bytes() == before


def test_a_day_a_hand_run_already_confirmed_gains_the_corroboration(files):
    committed, runtime = files
    _write(committed, {**COMMITTED, "checked_through": "2026-03-10", "checked": {"at": "by hand", "source": "s"}})
    code, out = _refresh(files, rows=ROWS[:2])
    assert code == 0 and out["outcome"] == "written" and out["checked_through"] == "2026-03-10"
    note = json.loads(runtime.read_text())["checked"]
    assert note["at"] == "2026-03-10T21:05:00+00:00" and note["current_list"]["revision"] == 1392937500
    before = runtime.read_bytes()
    code, out = _refresh(files, rows=ROWS[:2], now=NOW + timedelta(minutes=90))
    assert code == 0 and out["outcome"] == "already_current" and runtime.read_bytes() == before


def test_a_change_appended_later_the_same_day_carries_that_run_s_reads(files):
    runtime = files[1]
    code, out = _refresh(files, rows=ROWS[:2])                                 # 21:05: the history ends on 02-02
    first = json.loads(runtime.read_text())
    assert code == 0 and first["checked_through"] == "2026-03-10" and first["covers_to"] == "2026-02-02"
    assert first["checked"]["source_sha256"] == hashlib.sha256(_csv(ROWS[:2]).encode()).hexdigest()
    # 22:35 the same day: the history now lists the 03-09 change and a newer revision of the list agrees with it.
    later = {"revision": 1392940000, "revision_at": "2026-03-10T22:10:00Z"}
    code, out = _refresh(files, now=NOW + timedelta(minutes=90),
                         fetch_current=lambda: (_page(ROWS[-1][1]), dict(later)))
    assert code == 0 and out["outcome"] == "written" and out["changes_appended"] == 1
    second = json.loads(runtime.read_text())
    assert second["changes"][-1] == NEWS and (second["covers_to"], second["checked_through"]) == ("2026-03-09", "2026-03-10")
    assert second["checked"] == {
        "at": "2026-03-10T22:35:00+00:00", "source": B.URL,
        "source_sha256": hashlib.sha256(_csv().encode()).hexdigest(), "source_last_row": "2026-03-09",
        "current_list": {"source": B.CURRENT_LIST_PAGE, "revision": 1392940000, "revision_at": "2026-03-10T22:10:00Z",
                         "sha256": hashlib.sha256(_page(ROWS[-1][1]).encode()).hexdigest(), "members": 502}}
    assert second["checked"] != first["checked"] and out["sha256"] == hashlib.sha256(runtime.read_bytes()).hexdigest()
    # A third run with nothing new, whatever revision it reads, writes nothing and keeps the second run's note.
    before, mtime = runtime.read_bytes(), runtime.stat().st_mtime_ns
    code, out = _refresh(files, now=NOW + timedelta(minutes=120),
                         fetch_current=lambda: (_page(ROWS[-1][1]) + "\n<!-- edited -->", {"revision": 9, "revision_at": "t"}))
    assert code == 0 and out["outcome"] == "already_current"
    assert runtime.read_bytes() == before and runtime.stat().st_mtime_ns == mtime


def test_the_current_list_is_read_as_the_page_writes_it():
    members = B.current_members(_page({*CORE, "BRK.B", "BF.B"}).replace(
        "{{NyseSymbol|BRK.B}}", "{{NyseSymbol|BRK.B}} <!-- DO NOT CHANGE THIS TICKER TO BRK-B -->").replace(
        "{{NyseSymbol|X001}}", "{{NasdaqSymbol|X001}}").replace("{{NyseSymbol|X002}}", "{{BZX link|X002}}"))
    assert members == {*CORE, "BRK.B", "BF.B"} and "X999" not in members       # a template outside the table


def test_the_current_list_download_returns_the_revision_with_the_text(monkeypatch):
    page = _page(ROWS[-1][1])
    reply = {"query": {"pages": [{"title": "List of S&P 500 companies", "revisions": [
        {"revid": 42, "parentid": 41, "timestamp": "2026-03-10T03:13:00Z", "slots": {"main": {"content": page}}}]}]}}
    seen = []

    class _Resp:
        def __init__(self, body): self.body = body
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self, n=-1): return self.body[:n]

    def urlopen(request, timeout):
        seen.append((request.full_url, request.get_header("User-agent"), timeout))
        return _Resp(body)

    monkeypatch.setattr(B.urllib.request, "urlopen", urlopen)
    body = json.dumps(reply).encode()
    assert B.download_current_list() == (page, {"revision": 42, "revision_at": "2026-03-10T03:13:00Z"})
    assert seen == [(B.CURRENT_LIST_API, "grid-sp500-membership/1", 120)]
    assert B.CURRENT_LIST_API.startswith("https://en.wikipedia.org/w/api.php?") and "@" not in B.USER_AGENT
    for bad in (b"<html>", b"{}", json.dumps({"query": {"pages": [{"missing": True}]}}).encode(),
                json.dumps({"query": {"pages": [{"revisions": [{"revid": 1, "timestamp": "t", "slots": {"main": {}}}]}]}}).encode(),
                json.dumps({"query": {"pages": [{"revisions": [{"revid": 1, "timestamp": "t",
                                                               "slots": {"main": {"content": 7}}}]}]}}).encode()):
        body = bad
        with pytest.raises(ValueError, match="not a page revision"):
            B.download_current_list()
    monkeypatch.setattr(B, "MAX_CURRENT_LIST_BYTES", 10)
    body = json.dumps(reply).encode()
    with pytest.raises(ValueError, match="larger than 10 bytes"):
        B.download_current_list()


def test_a_hand_run_still_confirms_from_the_history_alone_and_says_so():
    # The default mode (the committed file, a person, a reviewed merge) is unchanged: no current list, and its
    # ``checked`` note names the history source only, which is how a reader tells the two kinds of check apart.
    got = B.confirmed(B.appended(COMMITTED, ROWS, "t"), ROWS, "2026-03-10", "t")
    assert got["checked"] == {"at": "t", "source": B.URL}
    both = B.confirmed(B.appended(COMMITTED, ROWS, "t"), ROWS, "2026-03-10", "t", B.URL, {"current_list": {"revision": 1}})
    assert both["checked"] == {"at": "t", "source": B.URL, "current_list": {"revision": 1}}


def test_a_download_that_is_too_large_or_not_text_is_refused(files, monkeypatch):
    class _Resp:
        def __init__(self, body): self.body = body
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self, n=-1): return self.body[:n]

    monkeypatch.setattr(B, "MAX_SOURCE_BYTES", 10)
    monkeypatch.setattr(B.urllib.request, "urlopen", lambda *a, **k: _Resp(b"x" * 50))
    code, out = _refresh(files, fetch=B.download, fetch_current=_never)
    assert code == 4 and "larger than 10 bytes" in out["reason"] and not files[1].exists()
    monkeypatch.setattr(B.urllib.request, "urlopen", lambda *a, **k: _Resp(b"\xff\xfe"))
    code, out = _refresh(files, fetch=B.download, fetch_current=_never)
    assert code == 4 and out["outcome"] == "source_refused" and not files[1].exists()


def test_the_check_day_never_moves_back(files):
    _refresh(files, now=NOW + timedelta(days=2))                               # checked 03-12
    before, mtime = files[1].read_bytes(), files[1].stat().st_mtime_ns
    code, out = _refresh(files, now=NOW)                                       # a clock two days behind
    # On 03-10 the stored 03-12 check is in the future, so a reader refuses the file and the refresh starts from the
    # committed one. Its result would be checked 03-10: before the stored day, so nothing is written.
    assert out["started_from"]["runtime_status"] == "refused"
    assert "checked_through is after today" in out["started_from"]["runtime_reason"]
    assert code == 4 and out["outcome"] == "source_refused" and out["which"] == "result"
    assert "checked_through would move back from 2026-03-12 to 2026-03-10" in out["reason"]
    assert files[1].read_bytes() == before and files[1].stat().st_mtime_ns == mtime
    # A broken file that still holds a later day is kept the same way; one with no day to protect is replaced.
    files[1].write_text(json.dumps({"checked_through": "2026-03-12", "version": "other"}))
    code, out = _refresh(files, now=NOW)
    assert code == 4 and "would move back" in out["reason"]
    assert json.loads(files[1].read_text()) == {"checked_through": "2026-03-12", "version": "other"}
    # With a sound clock the day only rises: the same day is kept, a later day moves it on.
    code, out = _refresh(files, now=NOW + timedelta(days=2))
    assert code == 0 and out["outcome"] == "written" and out["checked_through"] == "2026-03-12"
    code, out = _refresh(files, now=NOW + timedelta(days=3))
    assert code == 0 and out["checked_through"] == "2026-03-13"
    with pytest.raises(ValueError, match="stored checked_through"):
        B.confirmed(json.loads(files[1].read_text()), ROWS, "2026-03-10", "t")


def test_stored_check_day_reads_only_a_real_day(tmp_path):
    path = tmp_path / "m.json"
    assert B.stored_check_day(path) is None
    for raw, want in (('{"checked_through": "2026-03-12"}', "2026-03-12"), ('{"checked_through": "2026-3-12"}', None),
                      ('{"checked_through": 20260312}', None), ("[1]", None), ("{not json", None), ("{}", None)):
        path.write_text(raw)
        assert B.stored_check_day(path) == want, raw


def test_a_newer_committed_file_is_taken_up_by_the_next_refresh(files):
    committed, runtime = files
    _refresh(files)
    assert _select(files).origin == "runtime"
    # A merge rewrites the committed history (another name left on 02-02): the runtime file no longer extends it.
    rewritten = {**COMMITTED, "base_members": sorted([*CORE, "AAA", "BBB"]),
                 "changes": [{"date": "2026-02-02", "add": ["CCC"], "remove": ["BBB"]}]}
    _write(committed, rewritten)
    assert _select(files).runtime_status == "not_an_extension"
    rows = [ROWS[0], ("2026-02-02", {*CORE, "AAA", "CCC"})]
    code, out = _refresh(files, rows=rows, now=NOW + timedelta(days=1))
    assert code == 0 and out["outcome"] == "written" and out["started_from"]["origin"] == "committed"
    doc = json.loads(runtime.read_text())
    assert doc["changes"] == rewritten["changes"] and doc["checked_through"] == "2026-03-11"
    assert _select(files).origin == "committed"                                # TODAY is 03-10: 03-11 is the future
    assert MF.select(runtime, committed_path=committed, today=TODAY + timedelta(days=1)).origin == "runtime"


def test_a_corrupt_runtime_file_is_replaced_from_the_committed_one(files):
    files[1].write_text("{not json")
    code, out = _refresh(files)
    assert code == 0 and out["outcome"] == "written" and out["started_from"]["runtime_status"] == "refused"
    assert _select(files).origin == "runtime"


@pytest.mark.parametrize("make", [
    lambda tmp: None, lambda tmp: "", lambda tmp: "relative/members.json",
    lambda tmp: tmp / "state" / "missing-dir" / "members.json",
], ids=["none", "blank", "relative", "no-directory"])
def test_a_refresh_without_a_usable_path_exits_2_and_fetches_nothing(files, tmp_path, make):
    def fetch():
        raise AssertionError("fetched without a place to write")

    code, out = B.refresh_runtime(fetch, _never, runtime_path=make(tmp_path), committed_path=files[0], now=NOW)
    assert code == 2 and out["outcome"] == "not_configured" and "GRID_SP500_MEMBERSHIP_PATH" in out["reason"]
    assert list((tmp_path / "state").iterdir()) == []


def test_a_relative_path_is_refused_where_its_directory_exists(files, tmp_path, monkeypatch):
    # From this working directory "state/members.json" could be written, so only the absolute-path rule refuses it.
    monkeypatch.chdir(tmp_path)
    assert Path("state").is_dir()
    code, out = B.refresh_runtime(_never, _never, runtime_path="state/members.json", committed_path=files[0], now=NOW)
    assert code == 2 and out["outcome"] == "not_configured" and "must be an absolute path" in out["reason"]
    assert list((tmp_path / "state").iterdir()) == []


@pytest.mark.parametrize(("spoil", "why"), [
    (lambda d: {**d, "last_count": d["last_count"] + 1}, "last_count is not the final member count"),
    # Sound on its own (the same members at the end), but the change the committed file holds is re-dated.
    (lambda d: {**d, "changes": [{**d["changes"][0], "date": "2026-02-03"}, *d["changes"][1:]]},
     "the result does not extend the file it started from"),
], ids=["check-doc", "extends"])
def test_a_result_that_fails_its_own_checks_is_not_written(files, monkeypatch, spoil, why):
    _refresh(files)
    before, mtime = files[1].read_bytes(), files[1].stat().st_mtime_ns
    confirmed = B.confirmed
    monkeypatch.setattr(B, "confirmed", lambda *a, **k: spoil(confirmed(*a, **k)))
    code, out = _refresh(files, now=NOW + timedelta(days=1))
    assert code == 4 and out["outcome"] == "source_refused" and out["which"] == "result" and why in out["reason"]
    assert files[1].read_bytes() == before and files[1].stat().st_mtime_ns == mtime


def test_a_path_inside_the_release_tree_is_refused(files):
    def fetch():
        raise AssertionError("fetched for a path a deploy would replace")

    for inside in (B.ROOT / "config" / "sp500_membership.json", B.ROOT / "config" / "sp500_runtime.json"):
        before = inside.read_bytes() if inside.exists() else None
        code, out = B.refresh_runtime(fetch, _never, runtime_path=inside, committed_path=files[0], now=NOW)
        assert code == 2 and "inside the release tree" in out["reason"]
        assert (inside.read_bytes() if inside.exists() else None) == before


def test_no_release_tree_or_checkout_may_hold_the_runtime_file(tmp_path, monkeypatch):
    # The layout a deploy keeps: a releases directory with the running tree and an earlier one, a source checkout,
    # and a state directory beside them.
    releases = tmp_path / "grid_release.releases"
    running, earlier = releases / "bbb", releases / "aaa"
    checkout, bare, state = tmp_path / "grid_repo", tmp_path / "old_tree", tmp_path / "state"
    for tree in (running, earlier, bare):
        (tree / "scripts").mkdir(parents=True)
        (tree / "config").mkdir()
        (tree / "scripts" / "build_sp500_membership.py").write_text("")
        _write(tree / "config" / "sp500_membership.json", COMMITTED)
    (checkout / ".git").mkdir(parents=True)
    (checkout / "data").mkdir()
    state.mkdir()
    link = tmp_path / "grid_release"
    link.symlink_to(running)
    monkeypatch.setattr(B, "ROOT", running)

    def fetch():
        raise AssertionError("fetched for a path a deploy would replace or remove")

    refused = {
        running / "config" / "members.json": "inside the release tree",
        link / "config" / "members.json": "inside the release tree",               # through the live symlink
        earlier / "config" / "members.json": "in the directory that holds the release trees",
        releases / "members.json": "in the directory that holds the release trees",
        checkout / "data" / "members.json": "inside a checkout or another release tree",
        bare / "config" / "members.json": "inside a checkout or another release tree",   # a tree without .git
    }
    for path, why in refused.items():
        assert why in B.tree_holding(path), path
        code, out = B.refresh_runtime(fetch, _never, runtime_path=path, committed_path=running / "config" / "sp500_membership.json", now=NOW)
        assert code == 2 and out["outcome"] == "not_configured" and why in out["reason"], path
        assert not path.exists()
    assert B.tree_holding(state / "members.json") is None
    code, out = B.refresh_runtime(lambda: _csv(), lambda: (_page(ROWS[-1][1]), dict(REVISION)),
                                  runtime_path=state / "members.json",
                                  committed_path=running / "config" / "sp500_membership.json", now=NOW)
    assert code == 0 and out["outcome"] == "written"


def test_a_write_that_fails_leaves_the_file_untouched_and_exits_2(files, monkeypatch):
    _refresh(files)
    before = files[1].read_bytes()

    def full(src, dst):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(B.os, "replace", full)
    code, out = _refresh(files, now=NOW + timedelta(days=1))
    assert code == 2 and out["outcome"] == "write_failed" and out["reason"] == "OSError"
    assert files[1].read_bytes() == before
    assert sorted(p.name for p in files[1].parent.iterdir()) == ["members.json"]          # the temporary file is gone


def test_the_runtime_flag_takes_no_local_file_no_rebuild_and_no_other_target(files, monkeypatch, capsys):
    monkeypatch.setattr(B, "refresh_runtime", lambda *a, **k: pytest.fail("ran with a refused flag"))
    for extra in (["--csv", "x.csv"], ["--rebuild"], ["--out", "x.json"], ["--since", "2020-01-01"]):
        assert B.main(["--runtime", *extra]) == 2
        assert "--runtime takes no" in capsys.readouterr().err


def test_main_prints_one_json_line_and_returns_the_exit_status(files, monkeypatch, capsys):
    committed, runtime = files
    monkeypatch.setattr(MF, "configured_runtime_path", lambda: runtime)
    monkeypatch.setattr(MF, "COMMITTED_PATH", committed)
    monkeypatch.setattr(B, "utc_now", lambda: NOW)
    monkeypatch.setattr(B, "download", _csv)
    monkeypatch.setattr(B, "download_current_list", lambda: (_page(ROWS[-1][1]), dict(REVISION)))
    assert B.main(["--runtime"]) == 0
    printed = capsys.readouterr()
    assert json.loads(printed.out)["outcome"] == "written" and printed.err == ""
    before = runtime.read_bytes()

    def unreachable():
        raise urllib.error.URLError("no route")

    monkeypatch.setattr(B, "download", unreachable)
    monkeypatch.setattr(B, "utc_now", lambda: NOW + timedelta(days=1))
    assert B.main(["--runtime"]) == 3
    printed = capsys.readouterr()
    assert json.loads(printed.out)["outcome"] == "source_unreachable"
    assert "the runtime file is unchanged" in printed.err and runtime.read_bytes() == before
    monkeypatch.setattr(B, "download", _csv)
    monkeypatch.setattr(B, "download_current_list", lambda: (_page(ROWS[1][1]), dict(REVISION)))
    assert B.main(["--runtime"]) == 5
    printed = capsys.readouterr()
    assert json.loads(printed.out)["outcome"] == "unconfirmed" and "unconfirmed" in printed.err
    assert runtime.read_bytes() == before


def test_the_default_refresh_uses_the_setting_and_both_downloads(files, monkeypatch):
    committed, runtime = files
    seen = []
    reply = json.dumps({"query": {"pages": [{"revisions": [
        {"revid": 7, "timestamp": "2026-03-10T03:13:00Z", "slots": {"main": {"content": _page(ROWS[-1][1])}}}]}]}})

    class _Resp:
        def __init__(self, body): self.body = body
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self, n=-1): return self.body.encode()

    def urlopen(request, timeout):
        seen.append((request.full_url, timeout))
        return _Resp(_csv() if request.full_url == B.URL else reply)

    monkeypatch.setattr(B.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(MF, "configured_runtime_path", lambda: runtime)
    code, out = B.refresh_runtime(committed_path=committed, now=NOW)
    assert code == 0 and out["outcome"] == "written" and seen == [(B.URL, 120), (B.CURRENT_LIST_API, 120)]
    assert json.loads(runtime.read_text())["checked"]["current_list"]["revision"] == 7
    monkeypatch.setattr(MF, "configured_runtime_path", lambda: None)
    code, out = B.refresh_runtime(committed_path=committed, now=NOW)
    assert code == 2 and out["reason"].startswith("GRID_SP500_MEMBERSHIP_PATH is blank") and len(seen) == 2
    code, out = B.refresh_runtime(runtime_path=runtime, committed_path=committed.parent / "absent.json", now=NOW)
    assert code == 2 and out["outcome"] == "committed_unreadable" and len(seen) == 2


# ── the readers ──────────────────────────────────────────────────────────────

def test_breadth_members_follow_the_runtime_file_and_fall_back(files, monkeypatch):
    committed, runtime = files
    monkeypatch.setattr(MF, "COMMITTED_PATH", committed)
    monkeypatch.setattr(MF, "new_york_today", lambda: TODAY)
    monkeypatch.setattr(MF, "configured_runtime_path", lambda: runtime)
    after_check = date(2026, 3, 9)
    unknown = TB.sp500_members_on()(after_check)                               # no runtime file yet: committed, 03-06
    assert isinstance(unknown, TB.UnknownMembership) and unknown.reason == "after membership checked_through 2026-03-06"
    _refresh(files)
    members_on = TB.sp500_members_on()
    assert "DDD" in members_on(after_check) and "BBB" not in members_on(after_check)
    assert "BBB" in members_on(date(2026, 3, 6))
    late = members_on(date(2026, 3, 11))
    assert isinstance(late, TB.UnknownMembership) and late.reason == "after membership checked_through 2026-03-10"
    runtime.write_text("{not json")                                            # the file breaks: the committed one again
    assert isinstance(TB.sp500_members_on()(after_check), TB.UnknownMembership)
    assert TB.sp500_members_on(committed)(date(2026, 3, 6)) == frozenset({*CORE, "BBB", "CCC"})   # a given path: as is


def test_the_other_readers_still_open_the_committed_file():
    from ingestion import tiingo_pull

    assert finra_dix.MEMBERSHIP_PATH == tiingo_pull.SP500_MEMBERSHIP_PATH == MF.COMMITTED_PATH
    edge_stream = sorted((ROOT / "alpha_research" / "edge_stream").glob("*.py"))
    assert ROOT / "alpha_research" / "edge_stream" / "universe.py" in edge_stream
    for module in ("ingestion/altdata/finra_dix.py", "ingestion/tiingo_pull.py", "scripts/tiingo_vs1_v3_backfill.py",
                   *(str(p.relative_to(ROOT)) for p in edge_stream)):
        text = (ROOT / module).read_text()
        assert "GRID_SP500_MEMBERSHIP_PATH" not in text and "sp500_membership import" not in text, module
        assert "import sp500_membership" not in text, module
    sealed = sorted((ROOT / "alpha_research" / "edge_stream" / "sealed").rglob("*.py"))
    assert sealed and not any("GRID_SP500_MEMBERSHIP_PATH" in p.read_text() or "ingestion.sp500_membership" in p.read_text()
                              for p in sealed)


# ── the unit templates ───────────────────────────────────────────────────────

def _unit(name: str) -> tuple[str, dict[str, list[str]]]:
    text = (SYSTEMD / name).read_text()
    values: dict[str, list[str]] = {}
    for line in text.splitlines():
        if line and not line.startswith(("#", "[")) and "=" in line:
            key, value = line.split("=", 1)
            values.setdefault(key, []).append(value)
    return text, values


def test_the_service_template_runs_only_the_runtime_refresh():
    text, unit = _unit("grid-sp500-membership.service.template")
    assert text.startswith("# TEMPLATE — NOT INSTALLED") and "deploy-sync: managed" not in text
    (start,) = unit["ExecStart"]
    assert start.endswith("/data/grid_v4/grid_release/scripts/build_sp500_membership.py --runtime")
    assert "flock -n /tmp/grid-sp500-membership.lock" in start
    assert not any(flag in start for flag in ("--rebuild", "--csv", "--out", "--since"))
    assert unit["Type"] == ["oneshot"] and unit["User"] == ["grid"]
    assert unit["WorkingDirectory"] == ["/data/grid_v4/grid_release"]
    assert not any("GRID_SP500_MEMBERSHIP_PATH" in v for values in unit.values() for v in values)   # it is in the env file
    for step in ("sudo install -d -o grid -g grid -m 0755 <dir>", "GRID_SP500_MEMBERSHIP_PATH=<dir>/sp500_membership.json",
                 "sudo systemctl enable --now grid-sp500-membership.timer",
                 "sudo systemctl disable --now grid-sp500-membership.timer"):
        assert step in text


def test_the_timer_runs_after_the_close_and_before_both_records():
    text, timer = _unit("grid-sp500-membership.timer.template")
    assert text.startswith("# TEMPLATE — NOT INSTALLED") and "deploy-sync: managed" not in text
    assert timer["OnCalendar"] == ["*-*-* 21:05:00 UTC", "*-*-* 22:35:00 UTC"]
    assert timer["Unit"] == ["grid-sp500-membership.service"] and timer["Persistent"] == ["true"]
    assert "RandomizedDelaySec" not in timer                                    # 21:05 must stay ahead of 21:15
    _, provisional = _unit("grid-market-state-provisional.timer.template")
    _, nightly = _unit("grid-market-state.timer.template")
    assert provisional["OnCalendar"] == ["Mon..Fri *-*-* 21:15:00 UTC"]
    assert nightly["OnCalendar"] == ["Mon..Fri *-*-* 23:15:00 UTC"]
    from analysis.factory_session_calendar import PINS, FactoryCalendar

    cal = FactoryCalendar(pins=PINS)
    for day in ("2026-01-15", "2026-07-15", "2026-11-27"):                      # winter, summer, an early close
        closes = cal.for_day(day).closes
        first = datetime.fromisoformat(f"{day}T21:05:00+00:00")
        assert closes <= first and first.astimezone(B.ZoneInfo("America/New_York")).date().isoformat() == day
        late = datetime.fromisoformat(f"{day}T22:35:00+00:00")
        assert late.astimezone(B.ZoneInfo("America/New_York")).date().isoformat() == day


def test_the_docs_name_the_setting_the_units_and_the_exit_codes():
    record = (ROOT / "docs" / "reference" / "MARKET_STATE_RECORD.md").read_text()
    services = (ROOT / "docs" / "SERVER-SERVICES.md").read_text()
    for text in (record, services):
        assert "GRID_SP500_MEMBERSHIP_PATH" in text and "grid-sp500-membership" in text
        assert "build_sp500_membership.py --runtime" in text
    for word in ("source_unreachable", "source_refused", "unconfirmed", "not_an_extension", "membership.origin",
                 "unconfirmed_estimate", "current list"):
        assert word in record
    assert "| 5 |" in record and "unconfirmed" in services
    assert os.path.exists(ROOT / "deploy" / "systemd" / "grid-sp500-membership.timer.template")


# ── the market-state record's receipt ────────────────────────────────────────

def _shift(doc: dict) -> dict:
    """The fixture a year earlier, so its days sit inside the market-state test's window (as_of 2025-06-10)."""
    text = json.dumps(doc)
    for late, early in (("2026-01-02", "2025-01-02"), ("2026-02-02", "2025-02-03"), ("2026-03-06", "2025-06-06"),
                        ("2026-03-09", "2025-06-09"), ("2026-03-10", "2025-06-10")):
        text = text.replace(late, early)
    return json.loads(text)


def test_the_record_names_the_member_file_it_read(files, engine, monkeypatch):  # noqa: F811
    committed, runtime = files
    _write(committed, _shift(COMMITTED))
    monkeypatch.setattr(MF, "COMMITTED_PATH", committed)
    monkeypatch.setattr(MF, "new_york_today", lambda: AS_OF)
    monkeypatch.setattr(MF, "configured_runtime_path", lambda: runtime)
    eng = engine
    _seed(eng)
    # One member's closes, so the panel has rows and each session reports its member count.
    with eng.begin() as c:
        c.execute(sql_text("INSERT INTO source_catalog (id, name) VALUES (4, 'TIINGO')"))
    sessions = [d for d in M.xnys_sessions()[2] if d <= AS_OF][-60:]
    _ins(eng, [{"s": M.member_series_id("X000"), "src": 4, "d": d, "ts": BACKFILL, "v": 100.0 + i}
               for i, d in enumerate(sessions)])

    def _record(eng) -> dict:
        return M.compute_market_state(eng, AS_OF, calendar=CAL).to_dict()

    # 1. No runtime file yet: the committed file, checked through 06-06, so the record's own session has no members.
    r = _record(eng)["source_lineage"]["member_panel"]
    assert r["status"] == "read"
    m = r["membership"]
    assert (m["origin"], m["file"]) == ("committed", "config/sp500_membership.json")
    assert m["sha256"] == m["committed_sha256"] == hashlib.sha256(committed.read_bytes()).hexdigest()
    assert m["runtime"] == {"setting": "GRID_SP500_MEMBERSHIP_PATH", "status": "absent",
                            "reason": "the runtime file is not there", "sha256": None}
    assert m["checked_through"] == "2025-06-06" and m["view"] == "current"
    assert r["latest_session"]["members"] == 0
    assert r["latest_session"]["reason"] == "after membership checked_through 2025-06-06"
    assert m["checked"] == {"at": "t", "source": "s"}                          # a hand run's note: no current_list
    # The receipt, and only the receipt, also says what the carried members would give on that session.
    guess = r["unconfirmed_estimate"]
    assert guess["assumes"] == "no index change after 2025-06-06, the member file's last known day; not confirmed"
    assert guess["sessions_past_last_known_day"] == 2
    assert guess["session"]["session"] == "2025-06-10" and guess["session"]["members"] == 502
    assert guess["session"]["pct_above_50ma"] is None and "coverage 0.00" in guess["session"]["reason"]

    # 2. The refreshed runtime file: named in the receipt with its own hash, and the session now has its members.
    _write(runtime, _shift(_runtime_doc(checked_through="2026-03-10")))
    r = _record(eng)["source_lineage"]["member_panel"]
    m = r["membership"]
    assert (m["origin"], m["file"]) == ("runtime", "members.json")
    assert m["sha256"] == hashlib.sha256(runtime.read_bytes()).hexdigest() != m["committed_sha256"]
    assert m["runtime"]["status"] == "used" and m["runtime"]["sha256"] == m["sha256"]
    assert (m["covers_to"], m["checked_through"]) == ("2025-06-09", "2025-06-10")
    assert r["latest_session"]["members"] == 502 and "coverage 0.000" in r["latest_session"]["reason"]
    assert r["unconfirmed_estimate"] is None                                   # every session is inside the known days

    # 3. The runtime file breaks: the committed file again, the reason and the broken file's hash in the receipt.
    runtime.write_text("{not json")
    state = _record(eng)
    m = state["source_lineage"]["member_panel"]["membership"]
    assert (m["origin"], m["runtime"]["status"]) == ("committed", "refused")
    assert m["runtime"]["sha256"] == hashlib.sha256(b"{not json").hexdigest()
    assert m["checked_through"] == "2025-06-06" and state["variables"]["vix"]["status"] == "ok"

    # 4. A path a caller passes is read as it is, and says so.
    m = M.compute_market_state(eng, AS_OF, calendar=CAL, membership_path=committed).to_dict()[
        "source_lineage"]["member_panel"]["membership"]
    assert (m["origin"], m["file"]) == ("explicit", "sp500_membership.json") and "runtime" not in m


def test_an_estimate_with_a_value_never_reaches_the_breadth_variable(files, engine, monkeypatch):  # noqa: F811
    committed, _ = files
    _write(committed, _shift(COMMITTED))                                       # known through 2025-06-06
    monkeypatch.setattr(MF, "COMMITTED_PATH", committed)
    monkeypatch.setattr(MF, "new_york_today", lambda: AS_OF)
    monkeypatch.setattr(MF, "configured_runtime_path", lambda: None)
    with engine.begin() as c:
        c.execute(sql_text("INSERT INTO source_catalog (id, name) VALUES (4, 'TIINGO')"))
    # Every member has closes, each pulled the evening of its own session: rising to 06-06, then far below the
    # average on the two sessions after it. So the carried members do give 06-10 a value, and it is the opposite of
    # the last known session's. (A backfilled close counts as known only later, and would leave 06-10 with none.)
    sessions = [d for d in M.xnys_sessions()[2] if d <= AS_OF][-60:]
    known = date(2025, 6, 6)
    assert [d.isoformat() for d in sessions[-3:]] == ["2025-06-06", "2025-06-09", "2025-06-10"]
    _ins(engine, [{"s": M.member_series_id(t), "src": 4, "d": d, "ts": datetime(d.year, d.month, d.day, 21, 30),
                   "v": 100.0 + 0.5 * i if d <= known else 101.0}
                  for t in [*CORE, "BBB", "CCC"] for i, d in enumerate(sessions)])
    state = M.compute_market_state(engine, AS_OF, calendar=CAL).to_dict()
    panel = state["source_lineage"]["member_panel"]
    guess = panel["unconfirmed_estimate"]["session"]
    assert (guess["session"], guess["members"], guess["pct_above_50ma"]) == ("2025-06-10", 502, 0.0)
    # Outside the estimate the same session has no members and no value, and the last known session is reported.
    latest, reported = panel["latest_session"], panel["reported_session"]
    assert (latest["session"], latest["members"], latest["pct_above_50ma"]) == ("2025-06-10", 0, None)
    assert latest["reason"] == "after membership checked_through 2025-06-06"
    assert (reported["session"], reported["pct_above_50ma"]) == ("2025-06-06", 1.0)
    # The variable holds the last known session's value, and none of the estimate's sessions are in its history.
    variable = state["variables"]["breadth"]
    assert (variable["obs_date"], variable["value"]) == ("2025-06-06", 1.0)
    before = [d for d in sessions[49:] if d < known]                           # sessions with a 50-session average
    assert variable["n"] == len(before)
