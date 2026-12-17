"""D1 point-in-time liquid universe (G3, GRID#1129): identity by CIK at the event date, the 60 sessions before
acceptance, raw dollar volume, the $20M floor, and outputs that carry no price. Synthetic stores only: no real price
is read here."""
from __future__ import annotations

import hashlib
import json
import subprocess
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from analysis import d1_universe as D
from analysis import smallcap_universe as U

ET = ZoneInfo("America/New_York")
HEADER = U.PRICE_HEADER.decode()
START, VINTAGE = "2011-01-03", "2025-12-31"
CAL = D.Calendar()


def perma(n: int) -> str:
    return f"US{n:012d}"


def sessions(first: str, last: str) -> list[str]:
    return [d for d in CAL.days if first <= d <= last]


def bars(days: list[str], close: float | str = 50.0, volume: int | dict = 500_000) -> bytes:
    lines = [HEADER]
    for d in days:
        v = volume.get(d, 500_000) if isinstance(volume, dict) else volume
        c = close
        lines.append(f"{d}T00:00:00.000Z,{c},{c or 1},{c or 1},{c or 1},{v},{c or 1},{c or 1},{c or 1},{c or 1},{v},0.0,1.0")
    return ("\n".join(lines) + "\n").encode()


def at_et(day: str, hh: int, mm: int = 0) -> str:
    a = datetime.fromisoformat(day).replace(hour=hh, minute=mm, tzinfo=ET).astimezone(timezone.utc)
    return a.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def sm(cik: int) -> dict:
    return {"t": "sm", "cik": cik, "entity_id": f"sm_{cik:010d}", "name": f"CO {cik}"}


def si(cik: int, ticker: str, start: str, end: str | None = None, primary: bool = True) -> dict:
    return {"t": "si", "entity_id": f"sm_{cik:010d}", "id_scheme": "ticker", "id_value": ticker,
            "valid_from": start, "valid_to": end, "is_primary": primary}


def event(acc: str, ciks: list[int], when: str, items: list[str] = ("2.02",), form: str = "8-K") -> dict:
    return {"accession": acc, "ciks": [f"{c:010d}" for c in ciks], "acceptance_utc": when, "items": list(items),
            "filing_date": when[:10], "form": form}


ALL = sessions(START, VINTAGE)
EARLY = sessions(START, "2014-12-31")
LATE = sessions("2017-01-03", VINTAGE)

#: perma number -> (Tiingo ticker, bars)
FILES = {
    1: ("aaa", bars(ALL, 50.0, 500_000)),          # 25M a day: member
    2: ("bbb", bars(ALL, 10.0, 100_000)),          # 1M a day: below the floor
    6: ("eee", bars(EARLY, 40.0, 1_000_000)),      # EEE's first holder, ended 2014
    7: ("eee", bars(LATE, 30.0, 1_000_000)),       # EEE reused from 2017 by another company
    8: ("ggg", bars(ALL, 40.0, 1_000_000)),        # FFF until 2015, then renamed GGG (Tiingo lists the latest)
    9: ("hhh", bars(ALL, 40.0, 1_000_000)),
    10: ("iii", bars(ALL, 40.0, 1_000_000)),       # two files under one ticker, both trading
    11: ("iii", bars(ALL, 40.0, 1_000_000)),
    12: ("jjj", bars(sessions("2020-05-01", VINTAGE), 40.0, 1_000_000)),  # listed shortly before its event
}
IDENT = [
    sm(100), si(100, "AAA", "2010-01-01"),
    sm(200), si(200, "BBB", "2010-01-01"),
    sm(400), si(400, "CCC", "2021-01-01"),
    sm(500), si(500, "DDD", "2010-01-01"),
    sm(600), si(600, "EEE", "2010-01-01", "2014-12-31"),
    sm(700), si(700, "EEE", "2017-01-01"),
    sm(800), si(800, "FFF", "2010-01-01", "2015-12-31"), si(800, "GGG", "2016-01-01"),
    sm(900), si(900, "HHH", "2010-01-01", primary=False),
    sm(901), si(901, "HHH", "2010-01-01"),
    sm(1000), si(1000, "III", "2010-01-01"),
    sm(1100), si(1100, "JJJ", "2020-01-01"),
]
EVENTS = [
    event("0000000100-15-000001", [100], at_et("2015-06-10", 16, 30)),
    event("0000000200-15-000001", [200], at_et("2015-06-10", 16, 30), items=["1.01"]),
    event("0000000300-15-000001", [300], at_et("2015-06-10", 16, 30)),
    event("0000000400-15-000001", [400], at_et("2015-06-10", 16, 30)),
    event("0000000500-15-000001", [500], at_et("2015-06-10", 16, 30)),
    event("0000000600-13-000001", [600], at_et("2013-03-05", 9, 0)),
    event("0000000700-20-000001", [700], at_et("2020-03-05", 9, 0)),
    event("0000000800-13-000001", [800], at_et("2013-03-05", 9, 0)),
    event("0000000900-15-000001", [900], at_et("2015-06-10", 16, 30)),
    event("0000000901-15-000001", [901], at_et("2015-06-10", 16, 30)),
    event("0000001000-15-000001", [1000], at_et("2015-06-10", 16, 30)),
    event("0000001100-20-000001", [1100], at_et("2020-06-10", 16, 30)),
    event("0000000100-16-000001", [100, 200], at_et("2016-06-10", 16, 30)),    # two companies: refused
    event("0000000100-16-000002", [100, 300], at_et("2016-06-10", 16, 30)),    # one resolves
    event("0000000100-16-000003", [100], at_et("2016-06-10", 16, 30), items=["8.01"]),       # not a D1 family
    event("0000000100-11-000001", [100], at_et("2011-12-30", 18, 0)),          # accepted before the windows
    event("0000000100-26-000001", [100], at_et("2026-01-02", 9, 0)),           # accepted after them
]


def world(tmp_path: Path, files: dict = FILES, ident: list = IDENT, events: list = EVENTS) -> dict:
    rows = [{"permaTicker": perma(n), "ticker": t, "name": f"Company {n} Inc", "isActive": True, "isADR": False}
            for n, (t, _) in files.items()]
    tmp_path.mkdir(parents=True, exist_ok=True)
    meta = tmp_path / "meta.json"
    meta.write_text(json.dumps(rows))
    store = tmp_path / "store"
    (store / "prices").mkdir(parents=True)
    for n, (_, raw) in files.items():
        (store / "prices" / f"{perma(n)}.csv").write_bytes(raw)
    U.bind_existing(meta, store, start=START, vintage=VINTAGE)
    U.build(meta, store)
    ev = tmp_path / "acceptance_8k.jsonl"
    ev.write_text("".join(json.dumps(e) + "\n" for e in events))
    ids = tmp_path / "security_master.jsonl"
    ids.write_text("".join(json.dumps(r) + "\n" for r in ident))
    return {"events": ev, "identifiers": ids, "meta": meta, "data_dir": store, "out": tmp_path / "out"}


def run(w: dict) -> tuple[dict, dict[str, dict]]:
    summary = D.build(w["events"], w["identifiers"], w["meta"], w["data_dir"], w["out"])
    rows = [json.loads(ln) for ln in (w["out"] / "universe.jsonl").read_text().splitlines()]
    return summary, {r["accession"]: r for r in rows}


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    return run(world(tmp_path_factory.mktemp("u")))


def test_each_rule_gives_its_status(built):
    _, rows = built
    want = {
        "0000000100-15-000001": ("MEMBER", perma(1)),
        "0000000200-15-000001": ("BELOW_FLOOR", perma(2)),
        "0000000300-15-000001": ("NO_SECURITY_MASTER", None),
        "0000000400-15-000001": ("NO_TICKER_AT_A", None),
        "0000000500-15-000001": ("NO_PRICE_FILE_AT_A", None),
        "0000000600-13-000001": ("MEMBER", perma(6)),
        "0000000700-20-000001": ("MEMBER", perma(7)),
        "0000000800-13-000001": ("MEMBER", perma(8)),
        "0000000900-15-000001": ("FILE_NOT_OWNED", None),
        "0000000901-15-000001": ("MEMBER", perma(9)),
        "0000001000-15-000001": ("AMBIGUOUS_PRICE_FILE", None),
        "0000001100-20-000001": ("INSUFFICIENT_HISTORY", perma(12)),
        "0000000100-16-000001": ("AMBIGUOUS_CO_REGISTRANTS", None),
        "0000000100-16-000002": ("MEMBER", perma(1)),
    }
    assert {a: (r["status"], r["perma"]) for a, r in rows.items()} == want


def test_values_and_membership(built):
    _, rows = built
    assert rows["0000000100-15-000001"]["median_dollar_volume"] == 25_000_000.0
    assert rows["0000000200-15-000001"]["median_dollar_volume"] == 1_000_000.0
    assert rows["0000000200-15-000001"]["member"] is False and rows["0000000100-15-000001"]["member"] is True
    assert rows["0000000100-16-000002"]["resolved_ciks"] == ["100"]
    assert rows["0000000100-16-000002"]["reasons"] == {"100": "RESOLVED", "300": "NO_SECURITY_MASTER"}
    assert all(r["median_dollar_volume"] is None for r in rows.values() if r["status"] not in ("MEMBER", "BELOW_FLOOR"))


def test_only_d1_families_inside_the_windows_are_events(built):
    summary, rows = built
    assert "0000000100-16-000003" not in rows  # Item 8.01 alone
    assert "0000000100-11-000001" not in rows and "0000000100-26-000001" not in rows
    assert rows["0000000200-15-000001"]["family"] == "D1-F2" and rows["0000000100-15-000001"]["family"] == "D1-F1"
    assert {r["window"] for a, r in rows.items() if a.split("-")[1] in ("13", "15", "16")} == {"development"}
    assert rows["0000000700-20-000001"]["window"] == "holdout"
    assert summary["events"] == len(rows) == 14 and summary["members"] == 6
    assert sum(summary["by_status"].values()) == 14


def test_outputs_carry_no_price_volume_or_return(built, tmp_path):
    summary, rows = built
    keys = {"accession", "acceptance_utc", "family", "window", "session_before", "window_first", "ciks", "reasons",
            "perma", "resolved_ciks", "median_dollar_volume", "member", "status"}
    assert all(set(r) == keys for r in rows.values())
    text = json.dumps(summary)
    for word in ("close", "return", "outcome"):
        assert f'"{word}' not in text


def test_the_session_before_acceptance_uses_actual_closes():
    def s(day, hh, mm=0):
        return CAL.days[CAL.session_before(datetime.fromisoformat(day).replace(hour=hh, minute=mm, tzinfo=ET))]
    assert s("2015-06-10", 15, 59) == "2015-06-09"  # before the close: the previous session
    assert s("2015-06-10", 16, 0) == "2015-06-09"   # at the close: not strictly after it
    assert s("2015-06-10", 16, 1) == "2015-06-10"
    assert s("2019-07-03", 13, 30) == "2019-07-03"  # an early close at 13:00
    assert s("2019-07-03", 12, 59) == "2019-07-02"
    assert s("2015-06-13", 12, 0) == "2015-06-12"   # a Saturday
    w = CAL.window(CAL.days.index("2015-06-09"))
    assert len(w) == 60 and w[-1] == "2015-06-09" and w == sessions(w[0], "2015-06-09")


def test_no_bar_after_the_session_before_acceptance_enters(tmp_path):
    """A volume spike on the acceptance day itself and after it changes nothing."""
    spike = {d: 50_000_000 for d in sessions("2015-06-10", VINTAGE)}
    files = {**FILES, 1: ("aaa", bars(ALL, 50.0, spike))}
    _, rows = run(world(tmp_path, files=files))
    assert rows["0000000100-15-000001"]["median_dollar_volume"] == 25_000_000.0
    assert rows["0000000100-15-000001"]["session_before"] == "2015-06-10"  # accepted 16:30, after that close


def test_missing_is_not_zero_zero_volume_is_and_the_floor_is_inclusive(tmp_path):
    every_other = [d for i, d in enumerate(ALL) if i % 2 == 0]
    half_quiet = {d: (0 if i % 2 else 1_000_000) for i, d in enumerate(ALL)}
    files = {**FILES, 1: ("aaa", bars(every_other, 80.0, 500_000)),   # half the sessions have no bar
             2: ("bbb", bars(ALL, 40.0, 500_000)),                     # exactly 20M
             9: ("hhh", bars(ALL, 40.0, half_quiet))}                  # 40M and 0 on alternate days: bars present
    _, rows = run(world(tmp_path, files=files))
    assert rows["0000000100-15-000001"]["status"] == "MISSING_BAR"
    assert rows["0000000100-15-000001"]["median_dollar_volume"] is None
    assert rows["0000000200-15-000001"]["status"] == "MEMBER"
    r9 = rows["0000000901-15-000001"]
    assert r9["median_dollar_volume"] == 20_000_000.0 and r9["member"] is True  # mean of the middle two (0, 40M)


def test_raw_close_and_raw_volume_not_the_adjusted_columns(tmp_path):
    """Adjusted columns are back-adjusted with later corporate actions (contract section 7.7)."""
    raw = bars(ALL, 50.0, 500_000).decode().splitlines()
    out = [raw[0]]
    for ln in raw[1:]:
        f = ln.split(",")
        f[6:10] = ["5.0"] * 4   # adjusted prices a tenth of the raw ones
        f[10] = "5000000"       # adjusted volume ten times the raw one
        out.append(",".join(f))
    files = {**FILES, 1: ("aaa", ("\n".join(out) + "\n").encode())}
    _, rows = run(world(tmp_path, files=files))
    assert rows["0000000100-15-000001"]["median_dollar_volume"] == 25_000_000.0


@pytest.mark.parametrize("close", ["", "-50.0"])
def test_a_bar_with_volume_and_no_close_or_a_negative_one_refuses_the_event(tmp_path, close):
    raw = bars(ALL, 50.0, 500_000).decode().splitlines()
    i = next(n for n, ln in enumerate(raw) if ln.startswith("2015-05-01"))
    f = raw[i].split(",")
    f[1] = close
    raw[i] = ",".join(f)
    files = {**FILES, 1: ("aaa", ("\n".join(raw) + "\n").encode())}
    _, rows = run(world(tmp_path, files=files))
    assert rows["0000000100-15-000001"]["status"] == "BAD_BAR"
    assert rows["0000000100-16-000002"]["status"] == "MEMBER"  # a window without that day is fine


def test_build_is_written_once_outside_the_repository(tmp_path, monkeypatch):
    w = world(tmp_path)
    part = w["out"].with_name("." + w["out"].name + ".part")
    part.mkdir()
    with pytest.raises(D.UniverseBuildError, match="written once"):
        D.build(w["events"], w["identifiers"], w["meta"], w["data_dir"], w["out"])
    part.rmdir()

    def fail(*_a, **_k):
        raise OSError("disk full")
    monkeypatch.setattr(D.os, "replace", fail)
    with pytest.raises(OSError):
        D.build(w["events"], w["identifiers"], w["meta"], w["data_dir"], w["out"])
    monkeypatch.undo()
    assert not part.exists() and not w["out"].exists()  # a failed build leaves no .part behind
    summary, _ = run(w)
    assert w["out"].stat().st_mode & 0o777 == 0o555
    assert {f.stat().st_mode & 0o777 for f in w["out"].iterdir()} == {0o444}
    assert set(summary["rule"]) >= {"identity", "dollar_volume", "session_before"}
    assert summary["universe_jsonl_sha256"] == D._sha(w["out"] / "universe.jsonl")
    assert summary["inputs"]["events_sha256"] == D._sha(w["events"])
    assert summary["calendar"].startswith("pinned XNYS: 9b8f0079")
    with pytest.raises(D.UniverseBuildError, match="written once"):
        D.build(w["events"], w["identifiers"], w["meta"], w["data_dir"], w["out"])
    inside = Path(D.__file__).resolve().parents[1] / "d1-universe-test-out"
    with pytest.raises(D.UniverseBuildError, match="inside the repository"):
        D.build(w["events"], w["identifiers"], w["meta"], w["data_dir"], inside)
    assert not inside.exists()
    link = tmp_path / "repo-link"
    link.symlink_to(Path(D.__file__).resolve().parents[1])
    with pytest.raises(D.UniverseBuildError, match="inside the repository"):
        D.build(w["events"], w["identifiers"], w["meta"], w["data_dir"], link / "d1-universe-test-out")
    assert not (link / "d1-universe-test-out").exists()
    assert D.main(["build", "--events", str(w["events"]), "--identifiers", str(w["identifiers"]), "--meta",
                   str(w["meta"]), "--data-dir", str(w["data_dir"]), "--out", str(w["out"])]) == 1


def test_inputs_it_cannot_read_are_refused(tmp_path):
    w = world(tmp_path, events=[*EVENTS, EVENTS[0]])
    with pytest.raises(D.UniverseBuildError, match=f"line {len(EVENTS) + 1}: accession .* repeated"):
        D.build(w["events"], w["identifiers"], w["meta"], w["data_dir"], w["out"])
    w2 = world(tmp_path / "b", ident=[*IDENT, {**sm(100), "entity_id": "sm_other"}])
    with pytest.raises(D.UniverseBuildError, match="two entities"):
        D.build(w2["events"], w2["identifiers"], w2["meta"], w2["data_dir"], w2["out"])
    w3 = world(tmp_path / "c", ident=[*IDENT, si(100, "ZZZ", "2010-01-01", primary="yes")])
    with pytest.raises(D.UniverseBuildError, match="bool is_primary"):
        D.build(w3["events"], w3["identifiers"], w3["meta"], w3["data_dir"], w3["out"])
    w4 = world(tmp_path / "d", ident=[*IDENT, si(100, "ZZZ", "2010-1-1")])
    with pytest.raises(D.UniverseBuildError, match="ISO valid_from"):
        D.build(w4["events"], w4["identifiers"], w4["meta"], w4["data_dir"], w4["out"])
    w5 = world(tmp_path / "e")
    meta = json.loads(w5["meta"].read_text())
    meta[0]["isADR"] = True
    w5["meta"].write_text(json.dumps(meta))
    with pytest.raises(D.UniverseBuildError, match="not an included company"):
        D.build(w5["events"], w5["identifiers"], w5["meta"], w5["data_dir"], w5["out"])
    assert not any(w[k].exists() for w in (w, w2, w3, w4, w5) for k in ("out",))


def test_windows_go_by_the_new_york_acceptance_date(tmp_path):
    """22:00 ET on 2018-12-31 is 2019-01-01 in UTC: still development. 21:00 ET on 2025-12-31 is still holdout."""
    evs = [event("0000000100-18-000009", [100], at_et("2018-12-31", 22, 0)),
           event("0000000100-25-000009", [100], at_et("2025-12-31", 21, 0)),
           event("0000000100-11-000009", [100], at_et("2011-12-31", 21, 0))]  # 2012-01-01 UTC, 2011 in New York
    _, rows = run(world(tmp_path, events=evs))
    assert {a: (r["window"], r["status"]) for a, r in rows.items()} == {
        "0000000100-18-000009": ("development", "MEMBER"), "0000000100-25-000009": ("holdout", "MEMBER")}


def _one(tmp_path, files: dict, ident: list, events: list) -> dict[str, dict]:
    return run(world(tmp_path, files={**FILES, **files}, ident=[*IDENT, *ident], events=events))[1]


def test_a_ticker_renamed_into_by_another_company_is_not_the_old_holder_s_file(tmp_path):
    """X held KKK until mid-2014 and has no price file; Y renamed from LLL to KKK in 2018 (Tiingo lists Y as kkk)."""
    rows = _one(tmp_path, {13: ("kkk", bars(ALL, 40.0, 1_000_000))},
                [sm(1200), si(1200, "KKK", "2010-01-01", "2014-06-30"),
                 sm(1300), si(1300, "LLL", "2010-01-01", "2017-12-31"), si(1300, "KKK", "2018-01-01")],
                [event("0000001200-13-000001", [1200], at_et("2013-03-05", 9, 0)),
                 event("0000001300-15-000001", [1300], at_et("2015-06-10", 16, 30)),
                 event("0000001300-20-000001", [1300], at_et("2020-06-10", 16, 30))])
    assert {a: (r["status"], r["perma"]) for a, r in rows.items()} == {
        "0000001200-13-000001": ("FILE_NOT_OWNED", None),
        "0000001300-15-000001": ("MEMBER", perma(13)),
        "0000001300-20-000001": ("MEMBER", perma(13))}


def test_the_owner_on_the_file_s_last_day(tmp_path):
    """Two non-primary holders: no owner. A row ending on the file's last day owns it; one ended earlier does not."""
    rows = _one(tmp_path, {14: ("mmm", bars(ALL, 40.0, 1_000_000)),
                           15: ("nnn", bars(sessions(START, "2015-06-30"), 40.0, 1_000_000))},
                [sm(1400), si(1400, "MMM", "2010-01-01", primary=False),
                 sm(1401), si(1401, "MMM", "2010-01-01", primary=False),
                 sm(1500), si(1500, "NNN", "2010-01-01", "2015-06-30"),
                 sm(1501), si(1501, "NNN", "2010-01-01", "2012-12-31")],
                [event("0000001400-15-000001", [1400], at_et("2015-06-10", 16, 30)),
                 event("0000001500-15-000001", [1500], at_et("2015-03-10", 16, 30)),
                 event("0000001501-12-000001", [1501], at_et("2012-06-12", 16, 30))])
    assert {a: r["status"] for a, r in rows.items()} == {
        "0000001400-15-000001": "FILE_NOT_OWNED", "0000001500-15-000001": "MEMBER",
        "0000001501-12-000001": "FILE_NOT_OWNED"}


def test_ticker_validity_is_read_on_the_acceptance_date_bounds_included(tmp_path):
    """Accepted Monday 2015-06-08 09:00 ET; the session before is Friday 06-05."""
    when = at_et("2015-06-08", 9, 0)
    rows = _one(tmp_path, {16: ("ooo", bars(ALL)), 17: ("ppp", bars(ALL)), 18: ("qqq", bars(sessions(START, "2015-06-08"))),
                 19: ("rrr", bars(ALL))},
                [sm(1600), si(1600, "OOO", "2015-06-08"),                 # starts on the acceptance date
                 sm(1601), si(1601, "PPP", "2010-01-01", "2015-06-07"),   # ended the day before
                 sm(1602), si(1602, "QQQ", "2010-01-01", "2015-06-08"),   # ends on the acceptance date
                 sm(1603), si(1603, "RRR", "2015-06-09")],                # starts the day after
                [event(f"000000{c}-15-000001", [c], when) for c in (1600, 1601, 1602, 1603)])
    assert {a: r["status"] for a, r in rows.items()} == {
        "0000001600-15-000001": "MEMBER", "0000001601-15-000001": "NO_TICKER_AT_A",
        "0000001602-15-000001": "MEMBER", "0000001603-15-000001": "NO_TICKER_AT_A"}
    assert rows["0000001600-15-000001"]["session_before"] == "2015-06-05"


def test_item_2_02_makes_an_event_f1_whatever_else_it_carries(tmp_path):
    rows = _one(tmp_path, {}, [], [event("0000000100-15-000009", [100], at_et("2015-06-10", 16, 30), items=["1.01", "2.02"])])
    assert rows["0000000100-15-000009"]["family"] == "D1-F1"


def test_history_must_reach_the_window_s_first_session(tmp_path):
    when = at_et("2020-06-10", 16, 30)
    w = CAL.window(CAL.session_before(datetime.fromisoformat(when.replace("Z", "+00:00"))))
    rows = _one(tmp_path, {20: ("sss", bars(sessions(w[0], VINTAGE))), 21: ("ttt", bars(sessions(w[1], VINTAGE)))},
                [sm(2000), si(2000, "SSS", "2010-01-01"), sm(2100), si(2100, "TTT", "2010-01-01")],
                [event("0000002000-20-000001", [2000], when), event("0000002100-20-000001", [2100], when)])
    assert rows["0000002000-20-000001"]["status"] == "MEMBER"
    assert rows["0000002100-20-000001"]["status"] == "INSUFFICIENT_HISTORY"


def test_a_zero_volume_bar_with_no_close_is_an_observed_zero_not_a_bad_bar(tmp_path):
    raw = bars(ALL, 50.0, 500_000).decode().splitlines()
    i = next(n for n, ln in enumerate(raw) if ln.startswith("2015-05-01"))
    f = raw[i].split(",")
    f[1], f[5], f[10] = "", "0", "0"
    raw[i] = ",".join(f)
    rows = _one(tmp_path, {1: ("aaa", ("\n".join(raw) + "\n").encode())}, [], [EVENTS[0]])
    assert rows["0000000100-15-000001"]["status"] == "MEMBER"


def test_an_ambiguous_co_registrant_refuses_the_event(tmp_path):
    rows = _one(tmp_path, {}, [], [event("0000000100-16-000009", [100, 1000], at_et("2016-06-10", 16, 30))])
    assert rows["0000000100-16-000009"]["status"] == "AMBIGUOUS_CO_REGISTRANTS"
    assert rows["0000000100-16-000009"]["reasons"] == {"100": "RESOLVED", "1000": "AMBIGUOUS_PRICE_FILE"}


def test_amendments_are_not_events_and_skipped_rows_are_counted(tmp_path):
    evs = [EVENTS[0], event("0000000100-15-000010", [100], at_et("2015-06-11", 10, 0), form="8-K/A"),
           event("0000000100-15-000011", [100], at_et("2015-06-11", 10, 0), items=["8.01"]),
           event("0000000100-11-000011", [100], at_et("2011-06-01", 10, 0))]
    summary, rows = run(world(tmp_path, events=evs))
    assert list(rows) == ["0000000100-15-000001"]
    assert summary["rows_skipped"] == {"form_8k_a": 1, "no_d1_family": 1, "outside_windows": 1}
    assert summary["by_acceptance_year_status"] == {"2015": {"MEMBER": 1}}
    assert set(summary["code"]["dependencies_sha256"]) == set(D.DEPENDENCIES)


def test_the_calendar_is_refused_when_it_does_not_match_its_pin(tmp_path):
    name = D.CALENDAR[0][0]
    raw = (D.MANIFEST_ROOT / name).read_bytes()
    (tmp_path / name).write_bytes(raw.replace(b"20:00:00", b"21:00:00", 1))
    with pytest.raises(D.UniverseBuildError, match="pin"):
        D.Calendar(tmp_path)
    (tmp_path / name).write_bytes(raw)
    assert D.Calendar(tmp_path).days == CAL.days


def test_owner_of_a_file(tmp_path):
    rows = [sm(1), si(1, "XX", "2010-01-01", primary=False), sm(2), si(2, "XX", "2010-01-01"),
            sm(3), si(3, "YY", "2010-01-01"), sm(4), si(4, "YY", "2010-01-01"),
            sm(5), si(5, "ZZ", "2010-01-01", "2014-12-31"),
            sm(9), si(9, "SS", "2010-01-01", "2014-06-30"), sm(10), si(10, "SS", "2010-01-01", primary=False),
            sm(11), si(11, "TT", "2010-01-01", "2014-06-30", primary=False),
            sm(12), si(12, "UU", "2014-07-01")]
    for order in (rows, rows[::-1]):
        p = tmp_path / "ids.jsonl"
        p.write_text("".join(json.dumps(r) + "\n" for r in order))
        o = D.Identity(p).owner_of
        assert o("XX", "2015-01-02") == "sm_0000000002"  # the one primary holder
        assert o("YY", "2015-01-02") is None             # two primary holders: no owner
        assert o("ZZ", "2014-12-31") == "sm_0000000005"  # held on the last day, the bound included
        assert o("ZZ", "2015-01-02") is None             # ended before the last day: no grace
        assert o("SS", "2014-06-30") == "sm_0000000009"  # a primary row beats a non-primary one
        assert o("SS", "2015-01-02") == "sm_0000000010"  # the primary row has ended
        assert o("TT", "2014-06-30") == "sm_0000000011"  # a lone non-primary holder owns it
        assert o("UU", "2014-06-30") is None             # held only after the last day
        assert o("QQ", "2014-12-31") is None


def test_an_old_holder_does_not_take_a_later_company_s_file(tmp_path):
    """The reviews' cases: a ticker taken over by a company with no rows for it, a ticker held long before, a row
    ending shortly before the file's last day (a take-private debt registrant), and a short stray row."""
    rows = _one(tmp_path, {23: ("kk2", bars(ALL)), 24: ("vvv", bars(sessions("2012-01-03", VINTAGE))),
                           25: ("rr2", bars(sessions("2017-01-03", VINTAGE))),
                           30: ("dbt", bars(sessions("2013-06-03", "2015-06-30"))),
                           31: ("ren", bars(sessions("2012-01-03", "2015-06-30"))),
                           32: ("own", bars(ALL)), 33: ("sty", bars(sessions(START, "2015-06-30")))},
                [sm(2300), si(2300, "KK2", "2010-01-01", "2014-06-30"), sm(2301), si(2301, "LL2", "2010-01-01"),
                 sm(2400), si(2400, "VVV", "2005-01-01", "2008-12-31"), si(2400, "VV2", "2009-01-01"),
                 sm(2500), si(2500, "RR2", "2010-01-01", "2014-06-30"), si(2500, "RR3", "2014-07-01"),
                 sm(3000), si(3000, "DBT", "2010-01-01", "2015-03-31"),
                 sm(3100), si(3100, "REN", "2010-01-01", "2014-12-31"),
                 sm(3200), si(3200, "OWN", "2010-01-01"), si(3200, "STY", "2015-06-01", "2015-06-07")],
                [event("0000002300-13-000001", [2300], at_et("2013-03-05", 9, 0)),
                 event("0000002400-15-000001", [2400], at_et("2015-06-10", 16, 30)),
                 event("0000002500-20-000001", [2500], at_et("2020-06-10", 16, 30)),
                 event("0000003000-14-000001", [3000], at_et("2014-06-10", 16, 30)),
                 event("0000003100-14-000001", [3100], at_et("2014-06-10", 16, 30)),
                 event("0000003200-15-000001", [3200], at_et("2015-06-05", 16, 30)),   # during the stray row
                 event("0000003200-15-000002", [3200], at_et("2015-05-29", 16, 30))])  # before it
    assert {a: (r["status"], r["perma"]) for a, r in rows.items()} == {
        "0000002300-13-000001": ("FILE_NOT_OWNED", None), "0000002400-15-000001": ("FILE_NOT_OWNED", None),
        "0000002500-20-000001": ("FILE_NOT_OWNED", None), "0000003000-14-000001": ("FILE_NOT_OWNED", None),
        "0000003100-14-000001": ("FILE_NOT_OWNED", None),
        "0000003200-15-000001": ("CONFLICTING_PRICE_FILES", None), "0000003200-15-000002": ("MEMBER", perma(32))}


def test_two_share_classes_are_counted_apart_from_other_ambiguity(tmp_path):
    rows = _one(tmp_path, {26: ("cla", bars(ALL)), 27: ("clb", bars(ALL))},
                [sm(2600), si(2600, "CLA", "2010-01-01"), si(2600, "CLB", "2010-01-01", primary=False)],
                [event("0000002600-15-000001", [2600], at_et("2015-06-10", 16, 30)),
                 event("0000002600-15-000002", [2600, 100], at_et("2015-06-10", 16, 30))])
    assert rows["0000002600-15-000001"]["status"] == "MULTIPLE_SHARE_CLASSES"
    assert rows["0000002600-15-000002"]["status"] == "AMBIGUOUS_CO_REGISTRANTS"


def test_the_furthest_rule_reached_when_no_co_registrant_resolves(tmp_path):
    rows = _one(tmp_path, {}, [], [event("0000000300-16-000001", [300, 400], at_et("2016-06-10", 16, 30)),
                                   event("0000000300-16-000002", [300, 500, 1000], at_et("2016-06-10", 16, 30))])
    assert rows["0000000300-16-000001"]["status"] == "NO_TICKER_AT_A"
    assert rows["0000000300-16-000002"]["status"] == "AMBIGUOUS_PRICE_FILE"


def test_a_co_registrant_that_does_not_own_a_file_does_not_block_the_event(tmp_path):
    rows = _one(tmp_path, {}, [], [event("0000000901-16-000001", [900, 901], at_et("2016-06-10", 16, 30))])
    assert rows["0000000901-16-000001"]["status"] == "MEMBER"
    assert rows["0000000901-16-000001"]["reasons"] == {"900": "FILE_NOT_OWNED", "901": "RESOLVED"}


def test_a_file_that_starts_after_the_session_before_acceptance_is_not_a_candidate(tmp_path):
    rows = _one(tmp_path, {28: ("www", bars(sessions("2020-06-11", VINTAGE)))}, [sm(2800), si(2800, "WWW", "2020-01-01")],
                [event("0000002800-20-000001", [2800], at_et("2020-06-10", 16, 30))])
    assert rows["0000002800-20-000001"]["status"] == "NO_PRICE_FILE_AT_A"


def test_ticker_validity_is_read_on_the_new_york_date(tmp_path):
    """21:00 ET on 06-08 is 06-09 in UTC; the ticker is held from 06-09."""
    rows = _one(tmp_path, {29: ("xyz", bars(ALL))}, [sm(2900), si(2900, "XYZ", "2015-06-09")],
                [event("0000002900-15-000001", [2900], at_et("2015-06-08", 21, 0))])
    assert rows["0000002900-15-000001"]["status"] == "NO_TICKER_AT_A"


def test_a_zero_close_with_volume_is_a_bad_bar(tmp_path):
    raw = bars(ALL, 50.0, 500_000).decode().splitlines()
    i = next(n for n, ln in enumerate(raw) if ln.startswith("2015-05-01"))
    f = raw[i].split(",")
    f[1] = "0.0"
    raw[i] = ",".join(f)
    rows = _one(tmp_path, {1: ("aaa", ("\n".join(raw) + "\n").encode())}, [], [EVENTS[0]])
    assert rows["0000000100-15-000001"]["status"] == "BAD_BAR"


def test_a_file_whose_traded_life_ended_before_the_window_is_not_a_candidate(tmp_path):
    rows = _one(tmp_path, {22: ("uuu", bars(sessions(START, "2014-06-30")))}, [sm(2200), si(2200, "UUU", "2010-01-01")],
                [event("0000002200-15-000001", [2200], at_et("2015-06-10", 16, 30))])
    assert rows["0000002200-15-000001"]["status"] == "NO_PRICE_FILE_AT_A"


def test_item_1_02_alone_is_f2_and_tiingo_tickers_are_folded(tmp_path):
    rows = _one(tmp_path, {34: ("brk-b", bars(ALL))}, [sm(3400), si(3400, "BRK.B", "2010-01-01")],
                [event("0000000100-15-000012", [100], at_et("2015-06-10", 16, 30), items=["1.02"]),
                 event("0000000100-15-000013", [100], at_et("2015-06-10", 16, 30), items=["2.01"]),
                 event("0000000100-15-000014", [100], at_et("2015-06-10", 16, 30), items=["1.01", "7.01"]),
                 event("0000003400-15-000001", [3400], at_et("2015-06-10", 16, 30))])
    assert {rows[a]["family"] for a in ("0000000100-15-000012", "0000000100-15-000013", "0000000100-15-000014")} == {"D1-F2"}
    assert (rows["0000003400-15-000001"]["status"], rows["0000003400-15-000001"]["perma"]) == ("MEMBER", perma(34))


def test_a_stray_row_that_cuts_the_cik_s_own_file_short_refuses_the_event(tmp_path):
    """X held XRL until a stray filing named NRW (the identifier builder ends XRL the day before). X's own file is
    unowned on its last day, and X owns NRW, another company's file whose owner has no ticker rows."""
    rows = _one(tmp_path, {35: ("xrl", bars(ALL)), 36: ("nrw", bars(ALL))},
                [sm(3500), si(3500, "XRL", "2010-01-01", "2025-06-30"), si(3500, "NRW", "2025-07-01")],
                [event("0000003500-24-000001", [3500], at_et("2024-06-10", 16, 30)),
                 event("0000003500-24-000002", [3500, 100], at_et("2024-06-10", 16, 30))])
    assert rows["0000003500-24-000001"]["status"] == "CONFLICTING_PRICE_FILES"
    assert rows["0000003500-24-000001"]["perma"] is None
    assert rows["0000003500-24-000002"]["status"] == "AMBIGUOUS_CO_REGISTRANTS"


def test_ordinary_ticker_reuse_is_not_a_conflict(tmp_path):
    """R1: a listed company later renames into the old holder's ticker. R2: a company renames away, then a listed
    company takes its old ticker. R3: an acquirer adopts its target's ticker. B: the later company's rows start on
    the acceptance date itself (held at A, not on the session before). Q: the other file's only owner is a stray
    row of a company holding no ticker at A: refused."""
    files = {37: ("old1", bars(sessions(START, "2016-12-30"))), 38: ("old1", bars(ALL)),
             39: ("newn", bars(ALL)), 40: ("oldn", bars(ALL)),
             41: ("tgt", bars(sessions(START, "2016-06-30"))), 42: ("tgt", bars(ALL)),
             43: ("bnd", bars(sessions(START, "2015-12-31"))), 44: ("bnd", bars(ALL)),
             45: ("qrl", bars(ALL)), 46: ("qnw", bars(ALL))}
    ident = [sm(3800), si(3800, "OLD1", "2010-01-01", "2016-12-31"),
             sm(3801), si(3801, "ZZ1", "2010-01-01", "2017-06-30"), si(3801, "OLD1", "2017-07-01"),
             sm(3900), si(3900, "OLDN", "2010-01-01", "2015-12-31"), si(3900, "NEWN", "2016-01-01"),
             sm(3901), si(3901, "ZQ", "2010-01-01", "2017-12-31"), si(3901, "OLDN", "2018-01-01"),
             sm(4000), si(4000, "ACQ", "2010-01-01", "2016-06-30"), si(4000, "TGT", "2016-07-01"),
             sm(4001), si(4001, "TGT", "2010-01-01", "2016-06-30"),
             sm(4200), si(4200, "BND", "2010-01-01", "2015-12-31"),
             sm(4201), si(4201, "ZB1", "2015-06-08", "2016-12-31"), si(4201, "BND", "2017-01-01"),
             sm(4500), si(4500, "QRL", "2010-01-01", "2025-06-30"), si(4500, "QNW", "2025-07-01"),
             sm(4501), si(4501, "QRL", "2025-12-01")]
    evs = [event("0000003800-15-000001", [3800], at_et("2015-06-10", 16, 30)),
           event("0000003900-15-000001", [3900], at_et("2015-06-10", 16, 30)),
           event("0000004001-16-000001", [4001], at_et("2016-03-01", 16, 30), items=["1.01"]),
           event("0000004200-15-000001", [4200], at_et("2015-06-08", 9, 0)),
           event("0000004500-24-000001", [4500], at_et("2024-06-10", 16, 30))]
    rows = _one(tmp_path, files, ident, evs)
    assert {a: (r["status"], r["perma"]) for a, r in rows.items()} == {
        "0000003800-15-000001": ("MEMBER", perma(37)), "0000003900-15-000001": ("MEMBER", perma(39)),
        "0000004001-16-000001": ("MEMBER", perma(41)), "0000004200-15-000001": ("MEMBER", perma(43)),
        "0000004500-24-000001": ("CONFLICTING_PRICE_FILES", None)}


def test_the_conflict_guard_reads_tickers_held_on_or_after_the_session_before(tmp_path):
    """A: X held XA, then XB until a stray naming NR2; its own file is labelled xb and unowned. An event while X held
    XA is still refused. C: X's row ends on the Sunday before a Monday 09:00 acceptance, a stray starts that Monday.
    S: two share classes owned plus an unexplained file: the conflict is reported first."""
    files = {47: ("xb", bars(ALL)), 48: ("nr2", bars(ALL)), 49: ("yrl", bars(ALL)), 50: ("ynw", bars(ALL)),
             51: ("sca", bars(ALL)), 52: ("scb", bars(ALL)), 53: ("scc", bars(ALL))}
    ident = [sm(4600), si(4600, "XA", "2010-01-01", "2016-12-31"), si(4600, "XB", "2017-01-01", "2025-06-30"),
             si(4600, "NR2", "2025-07-01"),
             sm(4700), si(4700, "YRL", "2010-01-01", "2015-06-07"), si(4700, "YNW", "2015-06-08"),
             sm(4800), si(4800, "SCA", "2010-01-01"), si(4800, "SCB", "2010-01-01", primary=False),
             si(4800, "SCC", "2010-01-01", "2020-12-31")]
    evs = [event("0000004600-15-000001", [4600], at_et("2015-06-10", 16, 30)),
           event("0000004600-20-000001", [4600], at_et("2020-06-10", 16, 30)),
           event("0000004700-15-000001", [4700], at_et("2015-06-08", 9, 0)),
           event("0000004700-15-000002", [4700], at_et("2015-06-05", 9, 0)),
           event("0000004800-15-000001", [4800], at_et("2015-06-10", 16, 30))]
    rows = _one(tmp_path, files, ident, evs)
    assert {a: r["status"] for a, r in rows.items()} == {a["accession"]: "CONFLICTING_PRICE_FILES" for a in evs}


def test_year_counts_go_by_the_new_york_acceptance_year(tmp_path):
    summary, _ = run(world(tmp_path, events=[event("0000000100-18-000009", [100], at_et("2018-12-31", 22, 0))]))
    assert summary["by_acceptance_year_status"] == {"2018": {"MEMBER": 1}}


def test_a_stray_row_starting_on_the_acceptance_date_is_checked(tmp_path):
    """Accepted Monday 09:00 (the session before is Friday). A stray naming STZ starts that Monday and ends a week
    later; the STZ file is a company's with no ticker rows. Held on A's date, so the event is refused."""
    rows = _one(tmp_path, {54: ("own2", bars(ALL)), 55: ("stz", bars(ALL))},
                [sm(4900), si(4900, "OWN2", "2010-01-01"), si(4900, "STZ", "2015-06-08", "2015-06-14")],
                [event("0000004900-15-000001", [4900], at_et("2015-06-08", 9, 0)),
                 event("0000004900-15-000002", [4900], at_et("2015-06-05", 9, 0))])
    assert rows["0000004900-15-000001"]["status"] == "CONFLICTING_PRICE_FILES"
    assert (rows["0000004900-15-000002"]["status"], rows["0000004900-15-000002"]["perma"]) == ("MEMBER", perma(54))


def test_widening_is_triggered_by_the_owned_files_and_starts_at_the_session_before(tmp_path):
    """V: probe A plus ordinary reuse of X's old ticker by a listed company. The widening is triggered because no
    owned file is under a checked ticker; a reused candidate under one must not suppress it. W: X's row ends on the
    session before (Friday); its next row starts after it; a stray makes X own NR6. The widened set starts on the
    session before, so the unowned file under the ticker ending that Friday is seen."""
    files = {56: ("xb5", bars(ALL)), 57: ("nr5", bars(ALL)), 58: ("xa5", bars(ALL)),
             59: ("w1", bars(ALL)), 60: ("nr6", bars(ALL))}
    ident = [sm(5000), si(5000, "XA5", "2010-01-01", "2016-12-31"), si(5000, "XB5", "2017-01-01", "2025-06-30"),
             si(5000, "NR5", "2025-07-01"),
             sm(5001), si(5001, "ZZ5", "2010-01-01", "2017-06-30"), si(5001, "XA5", "2017-07-01"),
             sm(5100), si(5100, "W1", "2010-01-01", "2015-06-05"), si(5100, "W2", "2015-06-06", "2025-06-30"),
             si(5100, "NR6", "2025-07-01")]
    rows = _one(tmp_path, files, ident,
                [event("0000005000-15-000001", [5000], at_et("2015-06-10", 16, 30)),
                 event("0000005100-15-000001", [5100], at_et("2015-06-08", 9, 0))])
    assert {a: r["status"] for a, r in rows.items()} == {
        "0000005000-15-000001": "CONFLICTING_PRICE_FILES", "0000005100-15-000001": "CONFLICTING_PRICE_FILES"}


def test_every_boundary_from_both_sides(tmp_path):
    """The floor just under $20M; the first window day (New York date 2012-01-01) and the day before; the
    development cutoff (2018-12-31 vs 2019-01-02); the last window day and the day after."""
    files = {**FILES, 2: ("bbb", bars(ALL, 40.0, 499_999))}  # 19,999,960 a day
    evs = [event("0000000200-15-000001", [200], at_et("2015-06-10", 16, 30), items=["1.01"]),
           event("0000000100-12-000001", [100], at_et("2012-01-01", 10, 0)),
           event("0000000100-12-000002", [100], at_et("2012-01-03", 16, 30)),
           event("0000000100-11-000002", [100], at_et("2011-12-31", 23, 59)),
           event("0000000100-18-000002", [100], at_et("2018-12-31", 16, 30)),
           event("0000000100-19-000002", [100], at_et("2019-01-02", 16, 30)),
           event("0000000100-25-000002", [100], at_et("2025-12-31", 16, 30)),
           event("0000000100-26-000002", [100], at_et("2026-01-01", 0, 1))]
    summary, rows = run(world(tmp_path, files=files, events=evs))
    assert summary["rule"]["floor_usd"] == 20_000_000.0
    assert (rows["0000000200-15-000001"]["status"], rows["0000000200-15-000001"]["median_dollar_volume"]) == (
        "BELOW_FLOOR", 19_999_960.0)
    assert {a: (r["window"], r["status"]) for a, r in rows.items() if a != "0000000200-15-000001"} == {
        "0000000100-12-000001": ("development", "MEMBER"), "0000000100-12-000002": ("development", "MEMBER"),
        "0000000100-18-000002": ("development", "MEMBER"), "0000000100-19-000002": ("holdout", "MEMBER"),
        "0000000100-25-000002": ("holdout", "MEMBER")}
    assert summary["rows_skipped"] == {"outside_windows": 2}


def test_only_8k_and_8k_a_forms_are_accepted(tmp_path):
    w = world(tmp_path, events=[EVENTS[0], {**event("0000000100-15-000099", [100], at_et("2015-06-11", 10, 0)), "form": "10-K"}])
    with pytest.raises(D.UniverseBuildError, match="is not 8-K or 8-K/A"):
        D.build(w["events"], w["identifiers"], w["meta"], w["data_dir"], w["out"])
    assert not w["out"].exists()


def test_sweep_gaps(tmp_path):
    """Gaps an automatic mutant sweep found: the window's first session in the output; a close under $1; a
    non-UTC acceptance; identifier rows of another scheme; the first/last-day reader; identifier line numbers."""
    files = {**FILES, 2: ("bbb", bars(ALL, 0.5, 50_000_000))}  # $0.50 x 50M shares = $25M a day
    _, rows = run(world(tmp_path, files=files))
    r = rows["0000000100-15-000001"]
    w = CAL.window(CAL.days.index(r["session_before"]))
    assert (r["window_first"], r["session_before"]) == (w[0], w[-1]) and len(w) == 60
    assert (rows["0000000200-15-000001"]["status"], rows["0000000200-15-000001"]["median_dollar_volume"]) == (
        "MEMBER", 25_000_000.0)

    w2 = world(tmp_path / "b", events=[{**EVENTS[0], "acceptance_utc": "2015-06-10T16:30:00-04:00"}])
    with pytest.raises(D.UniverseBuildError, match="not a UTC instant"):
        D.build(w2["events"], w2["identifiers"], w2["meta"], w2["data_dir"], w2["out"])

    cik_row = {"t": "si", "entity_id": "sm_0000000100", "id_scheme": "cik", "id_value": "BBB",
               "valid_from": "2010-01-01", "valid_to": None, "is_primary": True}
    _, rows3 = run(world(tmp_path / "c", ident=[*IDENT, cik_row]))
    assert rows3["0000000200-15-000001"]["status"] == "BELOW_FLOOR"  # BBB stays 200's alone

    header = U.PRICE_HEADER
    one = header + b"\n2015-06-10T00:00:00.000Z,1,1,1,1,1,1,1,1,1,1,0.0,1.0\n"
    assert D._first_last_day(one) == ("2015-06-10", "2015-06-10")
    with pytest.raises(D.UniverseBuildError, match="at least one row"):
        D._first_last_day(header + b"\n")
    with pytest.raises(D.UniverseBuildError, match="at least one row"):
        D._first_last_day(b"date,close\n2015-06-10T00:00:00.000Z,1\n")

    p = tmp_path / "ids.jsonl"
    p.write_text(json.dumps(sm(1)) + "\n" + json.dumps(si(1, "AA", "2010-1-1")) + "\n")
    with pytest.raises(D.UniverseBuildError, match="^line 2:"):
        D.Identity(p)


def test_the_resolved_file_is_the_owned_one_and_candidates_start_on_the_session_before(tmp_path):
    """R1 with the other company's file on the lower perma: the event keeps its own file and value. A second share
    class first trading on the session before acceptance is a candidate (MULTIPLE_SHARE_CLASSES), and so is an
    unexplained stray-ticker file first trading that day (CONFLICTING_PRICE_FILES)."""
    s_day = "2015-06-10"  # accepted 16:30 that day: the session before is the same day
    files = {63: ("old6", bars(ALL, 10.0, 100_000)), 64: ("old6", bars(sessions(START, "2016-12-30"))),
             65: ("sc1", bars(ALL)), 66: ("sc2", bars(sessions(s_day, VINTAGE))),
             67: ("own7", bars(ALL)), 68: ("sty7", bars(sessions(s_day, "2016-06-30")))}
    ident = [sm(5200), si(5200, "OLD6", "2010-01-01", "2016-12-31"),
             sm(5201), si(5201, "ZZ6", "2010-01-01", "2017-06-30"), si(5201, "OLD6", "2017-07-01"),
             sm(5300), si(5300, "SC1", "2010-01-01"), si(5300, "SC2", "2010-01-01", primary=False),
             sm(5400), si(5400, "OWN7", "2010-01-01"), si(5400, "STY7", "2015-06-01", "2015-06-30")]
    rows = _one(tmp_path, files, ident,
                [event(f"000000{c}-15-000001", [c], at_et(s_day, 16, 30)) for c in (5200, 5300, 5400)])
    assert {a: (r["status"], r["perma"], r["median_dollar_volume"]) for a, r in rows.items()} == {
        "0000005200-15-000001": ("MEMBER", perma(64), 25_000_000.0),
        "0000005300-15-000001": ("MULTIPLE_SHARE_CLASSES", None, None),
        "0000005400-15-000001": ("CONFLICTING_PRICE_FILES", None, None)}


def test_the_median_keeps_cents_and_the_floor_is_exact(tmp_path):
    files = {**FILES, 1: ("aaa", bars(ALL, 20.01, 999_999)),   # 20,009,979.99 a day
             2: ("bbb", bars(ALL, 0.5, 39_999_999))}           # 19,999,999.50 a day
    _, rows = run(world(tmp_path, files=files))
    assert (rows["0000000100-15-000001"]["status"], rows["0000000100-15-000001"]["median_dollar_volume"]) == (
        "MEMBER", 20_009_979.99)
    assert (rows["0000000200-15-000001"]["status"], rows["0000000200-15-000001"]["median_dollar_volume"]) == (
        "BELOW_FLOOR", 19_999_999.5)


ITEMS_8K = ["1.01", "1.02", "1.03", "1.04", "1.05", "2.01", "2.02", "2.03", "2.04", "2.05", "2.06", "3.01", "3.02",
            "3.03", "4.01", "4.02", "5.01", "5.02", "5.03", "5.04", "5.05", "5.06", "5.07", "5.08", "6.01", "6.02",
            "6.03", "6.04", "6.05", "7.01", "8.01", "9.01"]


def test_the_families_are_exactly_the_contract_items():
    want = {"2.02": "D1-F1", "1.01": "D1-F2", "2.01": "D1-F2", "1.02": "D1-F2"}
    assert {i: D.family_of([i]) for i in ITEMS_8K} == {i: want.get(i) for i in ITEMS_8K}
    for other in ITEMS_8K:
        assert D.family_of([other, "2.02"]) == "D1-F1"
        assert D.family_of([other, "1.01"]) == ("D1-F1" if other == "2.02" else "D1-F2")
    assert D.family_of([]) is None and D.family_of(None) is None


def test_the_acceptance_second_counts():
    """16:00:05 ET is after the 16:00:00 close: the session before is that day, not the one before it."""
    events = [event("0000000100-15-000077", [100], "2015-06-10T20:00:05.000Z"),
              event("0000000100-15-000078", [100], "2015-06-10T20:00:00.000Z")]
    got = {e.accession: CAL.days[CAL.session_before(e.acceptance)] for e in _events(events)}
    assert got == {"0000000100-15-000077": "2015-06-10", "0000000100-15-000078": "2015-06-09"}


def _events(evs: list[dict]) -> list:
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        f = Path(d) / "e.jsonl"
        f.write_text("".join(json.dumps(e) + "\n" for e in evs))
        return D.load_events(f)[0]


def test_candidates_and_owners_when_acceptance_falls_after_the_session_before(tmp_path):
    """Accepted Monday 09:00; the session before is Friday 2015-06-05. A second share class whose file ends on that
    Friday is still a candidate. Z's rows end that Friday and X takes Z's ticker on Saturday: Z's file is
    unexplained, because Z holds no ticker on the acceptance date."""
    files = {69: ("own8", bars(ALL)), 70: ("sc8", bars(sessions(START, "2015-06-05"))),
             71: ("tt8", bars(ALL)), 72: ("tt8", bars(sessions(START, "2015-06-05")))}
    ident = [sm(5500), si(5500, "OWN8", "2010-01-01"), si(5500, "SC8", "2010-01-01", primary=False),
             sm(5600), si(5600, "XO8", "2010-01-01", "2015-06-05"), si(5600, "TT8", "2015-06-06"),
             sm(5601), si(5601, "TT8", "2010-01-01", "2015-06-05")]
    rows = _one(tmp_path, files, ident, [event(f"000000{c}-15-000001", [c], at_et("2015-06-08", 9, 0))
                                         for c in (5500, 5600)])
    assert {a: r["status"] for a, r in rows.items()} == {
        "0000005500-15-000001": "MULTIPLE_SHARE_CLASSES", "0000005600-15-000001": "CONFLICTING_PRICE_FILES"}


def test_the_summary_counts_and_the_file_on_disk(tmp_path):
    w = world(tmp_path)
    summary, rows = run(w)
    assert json.loads((w["out"] / "summary.json").read_text()) == summary
    assert summary["inputs"]["panel_price_files"] == len(FILES)
    cells = Counter((r["family"] + "/" + r["window"], r["status"]) for r in rows.values())
    assert {(c, st): n for c, sts in summary["by_family_window_status"].items() for st, n in sts.items()} == dict(cells)
    assert summary["by_status"] == dict(Counter(r["status"] for r in rows.values()))
    assert summary["members"] == sum(r["member"] for r in rows.values())
    assert summary["universe_jsonl_sha256"] == hashlib.sha256((w["out"] / "universe.jsonl").read_bytes()).hexdigest()
    assert sorted(p.name for p in w["out"].iterdir()) == ["summary.json", "universe.jsonl"]
    repo = Path(D.__file__).resolve().parents[1]
    sha = lambda p: hashlib.sha256(Path(p).read_bytes()).hexdigest()  # noqa: E731
    assert summary["code"] == {
        "module_sha256": sha(D.__file__), "dependencies_sha256": {d: sha(repo / d) for d in D.DEPENDENCIES},
        "revision": subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True,
                                   check=True).stdout.strip()}
    _, _, export = U.current_panel(w["data_dir"])
    assert {k: summary["inputs"][k] for k in ("events_sha256", "identifiers_sha256", "meta_sha256", "panel_generation")} == {
        "events_sha256": sha(w["events"]), "identifiers_sha256": sha(w["identifiers"]), "meta_sha256": sha(w["meta"]),
        "panel_generation": export["generation"]}
    assert (summary["rule"]["window_sessions"], summary["rule"]["first_day"], summary["rule"]["last_day"]) == (
        60, "2012-01-01", "2025-12-31")
    assert {a: r["ciks"] for a, r in rows.items() if len(r["ciks"]) > 1} == {
        "0000000100-16-000001": ["100", "200"], "0000000100-16-000002": ["100", "300"]}
    assert summary["inputs"]["store_pull"] == {k: v for k, v in U.fetch_state(w["data_dir"]).items() if k != "schema"}
    assert summary["by_family_window_status"] == {
        "D1-F1/development": {"AMBIGUOUS_CO_REGISTRANTS": 1, "AMBIGUOUS_PRICE_FILE": 1, "FILE_NOT_OWNED": 1, "MEMBER": 5,
                              "NO_PRICE_FILE_AT_A": 1, "NO_SECURITY_MASTER": 1, "NO_TICKER_AT_A": 1},
        "D1-F2/development": {"BELOW_FLOOR": 1},
        "D1-F1/holdout": {"INSUFFICIENT_HISTORY": 1, "MEMBER": 1}}


def test_a_file_that_first_trades_on_the_acceptance_day_is_not_a_candidate(tmp_path):
    """An IPO-day 8-K at 08:00: the session before is the day before the listing, so there is no price file."""
    rows = _one(tmp_path, {73: ("ipo9", bars(sessions("2015-06-10", VINTAGE)))},
                [sm(5700), si(5700, "IPO9", "2015-06-01")],
                [event("0000005700-15-000001", [5700], at_et("2015-06-10", 8, 0))])
    assert rows["0000005700-15-000001"]["status"] == "NO_PRICE_FILE_AT_A"


def test_the_widened_set_includes_open_ended_rows(tmp_path):
    """X's own file is under its open-ended ticker T9, which a second company also holds as primary, so it has no
    owner. A stray NR9 row makes X the owner of NR9's file. The widened set must keep the open-ended T9 row, so the
    unowned T9 file trading on the session before refuses the event rather than resolving to NR9's file."""
    rows = _one(tmp_path, {90: ("t9", bars(ALL, 50.0, 500_000)), 91: ("nr9", bars(ALL, 10.0, 100_000))},
                [sm(9000), si(9000, "XA9", "2010-01-01", "2016-12-31"), si(9000, "T9", "2017-01-01"),
                 si(9000, "NR9", "2025-07-01"), sm(9001), si(9001, "ZQ9", "2010-01-01"), si(9001, "T9", "2024-01-01")],
                [event("0000009000-15-000001", [9000], at_et("2015-06-10", 16, 30))])
    assert rows["0000009000-15-000001"]["status"] == "CONFLICTING_PRICE_FILES"


def test_schema_calendar_and_a_row_skipped_for_two_reasons(tmp_path):
    """A non-D1 8-K outside the windows is counted once, as no_d1_family (the family is read first)."""
    events = [*EVENTS, event("0000000100-11-000777", [100], at_et("2011-06-10", 16, 30), items=["8.01"])]
    base, _ = run(world(tmp_path / "a"))
    summary, _ = run(world(tmp_path / "b", events=events))
    assert summary["schema"] == "d1-universe/1"
    assert summary["calendar"] == D.Calendar().version and D.CALENDAR[0][1] in summary["calendar"]
    assert summary["rows_skipped"] == {**base["rows_skipped"], "no_d1_family": base["rows_skipped"]["no_d1_family"] + 1}


def test_the_command_line_prints_counts_only(tmp_path, capsys):
    w = world(tmp_path)
    args = ["build", "--events", str(w["events"]), "--identifiers", str(w["identifiers"]), "--meta", str(w["meta"]),
            "--data-dir", str(w["data_dir"]), "--out", str(w["out"])]
    assert D.main(args) == 0
    printed = json.loads(capsys.readouterr().out)
    summary = json.loads((w["out"] / "summary.json").read_text())
    assert printed == {k: summary[k] for k in ("events", "members", "by_status")}
    assert D.main(args) == 1  # the output exists now
    assert capsys.readouterr().err.startswith("ERROR: ")


def test_non_primary_rows_are_checked_tickers_too(tmp_path):
    """The identifier builder marks every claimant but the winner of a contested ticker non-primary. Such rows still
    name tickers the entity held, so an unowned file under one of them refuses the event: held on the session before
    (P2), in the widened set (P3), or on the acceptance date only (P4)."""
    p2 = _one(tmp_path / "p2", {82: ("tx", bars(ALL, 50.0, 500_000)), 83: ("px", bars(sessions(START, "2016-01-29"), 10.0, 100_000))},
              [sm(8200), si(8200, "TX", "2010-01-01", "2013-12-31"),
               si(8200, "TX", "2014-01-01", "2015-06-07", primary=False), si(8200, "PX", "2015-06-08", "2016-07-11"),
               sm(8201), si(8201, "YY2", "2010-01-01"), si(8201, "TX", "2014-01-01", "2016-06-30")],
              [event("0000008200-15-000001", [8200], at_et("2015-06-08", 9, 0))])
    p3 = _one(tmp_path / "p3", {84: ("t3", bars(ALL, 50.0, 500_000)), 85: ("nr3", bars(ALL, 10.0, 100_000))},
              [sm(8400), si(8400, "XA3", "2010-01-01", "2016-12-31"),
               si(8400, "T3", "2017-01-01", "2024-12-31", primary=False), si(8400, "NR3", "2025-01-01"),
               sm(8401), si(8401, "YY3", "2010-01-01"), si(8401, "T3", "2016-01-01", "2024-12-31")],
              [event("0000008400-15-000001", [8400], at_et("2015-06-10", 16, 30))])
    p4 = _one(tmp_path / "p4", {86: ("own4", bars(ALL)), 87: ("stz4", bars(ALL))},
              [sm(8600), si(8600, "OWN4", "2010-01-01"), si(8600, "STZ4", "2015-06-08", "2015-06-14", primary=False),
               sm(8601), si(8601, "YY4", "2010-01-01"), si(8601, "STZ4", "2015-06-01", "2015-06-30")],
              [event("0000008600-15-000001", [8600], at_et("2015-06-08", 9, 0))])
    assert [r["status"] for rows in (p2, p3, p4) for r in rows.values()] == ["CONFLICTING_PRICE_FILES"] * 3


def test_the_dependency_list():
    assert D.DEPENDENCIES == ("analysis/smallcap_universe.py", "analysis/cross_section_factory.py",
                              "intelligence/people_events_pipeline/rules.py")


_DAYS = {"thu": "2015-06-04", "fri": "2015-06-05", "sat": "2015-06-06", "mon": "2015-06-08", "tue": "2015-06-09"}
_MON_0900 = at_et("2015-06-08", 9, 0)  # the session before is Friday 2015-06-05


def test_the_narrow_checked_set_over_every_row_shape(tmp_path):
    """X owns its file under an open OWN row. A second row of X names SZ, whose file belongs to a company with no
    rows. Every start and end around the session before (Friday) and the acceptance date (Monday), open or closed,
    primary or not, with SZ's file trading throughout or ending on Friday. When X's row holds the file's last day the
    file is X's, checked or not (MULTIPLE_SHARE_CLASSES). Otherwise a row held on either day is checked and the file
    is unexplained (CONFLICTING_PRICE_FILES), and a row held on neither is not checked (MEMBER)."""
    keys = list(_DAYS)
    shapes = [(a, b) for i, a in enumerate(keys) for b in [*keys[i:], None]]
    files, ident, events, want = {}, [], [], {}
    for n, ((start, end), primary, ends_friday) in enumerate(
            (sh, p, f) for sh in shapes for p in (True, False) for f in (False, True)):
        cik, own, sz = 30000 + n, f"OW{n}", f"SZ{n}"
        sz_days = sessions(START, _DAYS["fri"]) if ends_friday else ALL
        files[1000 + 2 * n] = (own.lower(), bars(ALL))
        files[1001 + 2 * n] = (sz.lower(), bars(sz_days, 10.0, 100_000))
        ident += [sm(cik), si(cik, own, "2010-01-01"),
                  si(cik, sz, _DAYS[start], _DAYS[end] if end else None, primary=primary)]
        acc = f"{cik:010d}-15-000001"
        events.append(event(acc, [cik], _MON_0900))
        holds = lambda d: _DAYS[start] <= d and (end is None or d <= _DAYS[end])  # noqa: E731
        last = sz_days[-1]
        if holds(last):
            want[acc] = "MULTIPLE_SHARE_CLASSES"
        elif holds(_DAYS["fri"]) or holds(_DAYS["mon"]):
            want[acc] = "CONFLICTING_PRICE_FILES"
        else:
            want[acc] = "MEMBER"
    rows = _one(tmp_path, files, ident, events)
    assert {a: r["status"] for a, r in rows.items()} == want
    assert set(want.values()) == {"MEMBER", "MULTIPLE_SHARE_CLASSES", "CONFLICTING_PRICE_FILES"}


def test_the_widened_checked_set_over_every_row_shape(tmp_path):
    """X holds XA (no file) at acceptance and owns another company's $1M file through a later stray NR row, so the
    set is widened. A row of X under T, whose $25M file is owned by Y (who holds no ticker at acceptance) or by
    no one, is checked when it is open or ends on or after the session before (CONFLICTING_PRICE_FILES), and not
    when it ended earlier (BELOW_FLOOR on NR's file). Starts before, between and after the two days; primary or not."""
    shapes = [("2012-01-01", "2014-12-31"), ("2012-01-01", _DAYS["thu"]), ("2012-01-01", _DAYS["fri"]),
              (_DAYS["sat"], "2015-06-07"), (_DAYS["mon"], _DAYS["mon"]), (_DAYS["tue"], "2015-12-31"),
              ("2017-01-01", "2020-01-01"), ("2020-01-02", None), (_DAYS["sat"], None)]
    files, ident, events, want = {}, [], [], {}
    for n, ((start, end), primary) in enumerate((sh, p) for sh in shapes for p in (True, False)):
        cik, t, nr = 31000 + n, f"TW{n}", f"NR{n}"
        files[2000 + 2 * n] = (t.lower(), bars(ALL))
        files[2001 + 2 * n] = (nr.lower(), bars(ALL, 10.0, 100_000))
        ident += [sm(cik), si(cik, f"XA{n}", "2010-01-01", "2016-12-31"), si(cik, nr, "2025-07-01"),
                  si(cik, t, start, end, primary=primary), sm(cik + 500), si(cik + 500, t, "2019-01-02")]
        acc = f"{cik:010d}-15-000001"
        events.append(event(acc, [cik], _MON_0900))
        want[acc] = "CONFLICTING_PRICE_FILES" if end is None or end >= _DAYS["fri"] else "BELOW_FLOOR"
    rows = _one(tmp_path, files, ident, events)
    assert {a: r["status"] for a, r in rows.items()} == want
    assert {r["perma"] for r in rows.values() if r["status"] == "BELOW_FLOOR"} <= {perma(2001 + 2 * n) for n in range(len(shapes) * 2)}


def test_the_fifteenth_reviews_probes(tmp_path):
    """The seven shapes of the fifteenth review, as written there; each refuses the event."""
    cases = {
        "S1": ({205: ("own23", bars(ALL)), 206: ("stz23", bars(ALL, 10.0, 100_000))},
               [sm(20300), si(20300, "OWN23", "2010-01-01"), si(20300, "STZ23", "2015-06-05", "2015-06-07")], 20300, _MON_0900),
        "S2": ({207: ("own24", bars(ALL)), 208: ("stz24", bars(ALL, 10.0, 100_000))},
               [sm(20400), si(20400, "OWN24", "2010-01-01"), si(20400, "STZ24", "2015-06-01", "2015-06-05")], 20400, _MON_0900),
        "S3": ({209: ("own25", bars(ALL)), 210: ("stz25", bars(ALL, 10.0, 100_000))},
               [sm(20500), si(20500, "OWN25", "2010-01-01"), si(20500, "STZ25", "2015-06-08", "2015-06-08")], 20500, _MON_0900),
        "K1": ({201: ("own21", bars(ALL)), 202: ("stz21", bars(sessions(START, "2015-06-05"), 10.0, 100_000))},
               [sm(20100), si(20100, "OWN21", "2010-01-01"), si(20100, "STZ21", "2015-06-08")], 20100, _MON_0900),
        "K2": ({203: ("own22", bars(ALL)), 204: ("stz22", bars(sessions(START, "2015-06-05"), 10.0, 100_000))},
               [sm(20200), si(20200, "OWN22", "2010-01-01"), si(20200, "STZ22", "2015-06-08", primary=False),
                sm(20201), si(20201, "STZ22", "2015-06-08")], 20200, _MON_0900),
        "W3": ({221: ("t28", bars(ALL)), 222: ("lw28", bars(sessions(START, "2019-06-28"), 10.0, 100_000))},
               [sm(22100), si(22100, "XA28", "2010-01-01", "2016-12-31"), si(22100, "LW28", "2017-01-01", "2020-01-01"),
                si(22100, "T28", "2020-01-02", primary=False), sm(22101), si(22101, "T28", "2019-01-02")],
               22100, at_et("2015-06-10", 16, 30)),
        "GF": ({231: ("g31", bars(ALL)), 232: ("nr31", bars(ALL, 10.0, 100_000))},
               [sm(23100), si(23100, "XA31", "2010-01-01", "2016-12-31"), si(23100, "G31", "2015-04-03", "2015-04-05"),
                si(23100, "NR31", "2025-07-01")], 23100, at_et("2015-04-06", 9, 0)),
    }
    files = {k: v for f, _, _, _ in cases.values() for k, v in f.items()}
    ident = [r for _, i, _, _ in cases.values() for r in i]
    events = [event(f"{c:010d}-15-000001", [c], when) for _, _, c, when in cases.values()]
    rows = _one(tmp_path, files, ident, events)
    assert {a: r["status"] for a, r in rows.items()} == {e["accession"]: "CONFLICTING_PRICE_FILES" for e in events}


_SPAN = {"early": "2012-01-01", **_DAYS, "late": "2015-12-31"}


def _row_shapes() -> list[tuple[str, str | None]]:
    keys = list(_SPAN)
    return [(a, b) for i, a in enumerate(keys) for b in [*keys[i:], None]]


def _holds(start: str, end: str | None, day: str) -> bool:
    return _SPAN[start] <= day and (end is None or day <= _SPAN[end])


def test_the_other_owners_listing_over_every_row_shape(tmp_path):
    """X owns its file under OWN and holds SZ on Friday and Monday, so SZ is checked. SZ's file is Y's (Y's SZ row
    holds the file's last day, 2016-12-30). Y has one more row: under SZ itself or another ticker, every start and
    end from 2012 through Thursday, Friday (the session before), Saturday, Monday (acceptance), Tuesday and late
    2015, open or closed, primary or not. The file is explained, and the event resolves to X's own file, only when
    one of Y's rows holds the acceptance date; otherwise it is refused."""
    files, ident, events, want = {}, [], [], {}
    cases = [(sh, p, same) for sh in _row_shapes() for p in (True, False) for same in (True, False)]
    for n, ((start, end), primary, same) in enumerate(cases):
        x, y, own, sz = 32000 + n, 33000 + n, f"OX{n}", f"SY{n}"
        files[3000 + 2 * n] = (own.lower(), bars(ALL))
        files[3001 + 2 * n] = (sz.lower(), bars(sessions(START, "2016-12-30"), 10.0, 100_000))
        varied = si(y, sz if same else f"LY{n}", _SPAN[start], _SPAN[end] if end else None, primary=primary)
        ident += [sm(x), si(x, own, "2010-01-01"), si(x, sz, _DAYS["fri"], _DAYS["mon"], primary=False), sm(y), varied]
        if not (same and end is None):  # Y's SZ row on the file's last day, unless the varied row is that row
            ident.append(si(y, sz, "2016-12-01", "2016-12-31"))
        acc = f"{x:010d}-15-000001"
        events.append(event(acc, [x], _MON_0900))
        want[acc] = "MEMBER" if _holds(start, end, _DAYS["mon"]) else "CONFLICTING_PRICE_FILES"
    rows = _one(tmp_path, files, ident, events)
    assert {a: r["status"] for a, r in rows.items()} == want
    assert {r["perma"] for r in rows.values() if r["status"] == "MEMBER"} <= {perma(3000 + 2 * n) for n in range(len(cases))}


def test_the_ticker_gate_over_every_row_shape(tmp_path):
    """The event's CIK must hold some ticker on the acceptance date, whatever the row's primary flag; a row under a
    second ticker that ended earlier does not count. NO_TICKER_AT_A exactly when no row holds the acceptance date."""
    files, ident, events, want = {}, [], [], {}
    cases = [(sh, p, two) for sh in _row_shapes() for p in (True, False) for two in (False, True)]
    for n, ((start, end), primary, two) in enumerate(cases):
        x, t = 34000 + n, f"GT{n}"
        files[4000 + n] = (t.lower(), bars(ALL))
        ident += [sm(x), si(x, t, _SPAN[start], _SPAN[end] if end else None, primary=primary)]
        if two:
            ident.append(si(x, f"GO{n}", "2010-01-01", "2011-12-31", primary=not primary))
        acc = f"{x:010d}-15-000001"
        events.append(event(acc, [x], _MON_0900))
        want[acc] = _holds(start, end, _DAYS["mon"])
    rows = _one(tmp_path, files, ident, events)
    assert {a: r["status"] != "NO_TICKER_AT_A" for a, r in rows.items()} == want
    assert set(want.values()) == {True, False}
