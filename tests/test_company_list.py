"""The S&P 500 company list on permanent ids (GRID#1210): the reused tickers, renames, share classes, sectors by date,
earnings nights, and refusals. Synthetic files only: no provider answer and no price is read here."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from analysis import company_list as L

FILL = [f"Z{chr(65 + i // 26)}{chr(65 + i % 26)}Q" for i in range(495)]   # members that keep the count in range
END = "2026-11-19"

# symbol, company, first day in, first day out (None: still in)
STAYS = [
    ("FB", "Facebook", "2013-12-23", "2022-06-09"), ("META", "Meta Platforms", "2022-06-09", None),
    ("BK", "Bank of New York Mellon", "2009-12-01", "2026-05-21"), ("BNY", "BNY", "2026-05-21", None),
    ("MMC", "Marsh McLennan", "2009-12-01", "2026-01-14"), ("MRSH", "Marsh McLennan", "2026-01-14", None),
    ("PARA", "Paramount Global", "2022-02-17", "2025-08-08"), ("GENZ", "Genzyme", "2009-12-01", "2011-04-04"),
    ("BBT", "BB&T Corporation", "2009-12-01", "2019-12-09"), ("TFC", "Truist Financial", "2019-12-09", None),
    ("LSI", "LSI Corporation", "2009-12-01", "2014-05-08"),
]
RENAMES = [("2022-06-09", "FB", "META"), ("2026-05-21", "BK", "BNY"), ("2026-01-14", "MMC", "MRSH"),
           ("2019-12-09", "BBT", "TFC")]
# cik, ticker, valid from, valid to
HELD = [(1, "FB", "2012-05-18", "2022-06-08"), (1, "META", "2022-06-09", None), (2, "BK", "2006-01-03", "2026-05-20"),
        (2, "BNY", "2026-05-21", None), (3, "MMC", "2006-01-03", "2026-01-13"), (3, "MRSH", "2026-01-14", None),
        (4, "PARA", "2022-02-17", "2025-08-07"), (5, "GENZ", "2006-01-03", "2012-05-01"),
        (6, "BBT", "2006-01-03", "2019-12-08"), (6, "TFC", "2019-12-09", None), (7, "LSI", "2006-01-03", "2014-06-01"),
        *((90 + i, t, "2026-06-01", None) for i, t in enumerate(["FB", "BK", "MMC", "PARA", "GENZ", "BBT"])),
        (99, "LSI", "2016-08-15", "2023-07-20")]
# id, Tiingo's ticker, name, first bar, last bar. 9xx: the company that has the ticker now, trading before it took it.
FILES = [(1, "META", "Meta Platforms Inc", "2012-05-18", END), (2, "BNY", "Bank Of New York Mellon Corp", "2009-01-02", END),
         (3, "MRSH", "Marsh & McLennan Companies", "2009-01-02", END), (4, "PARA", "Paramount Global", "2009-01-02", "2025-08-06"),
         (5, "GENZ", "Genzyme Corp", "2009-01-02", "2011-04-08"), (6, "TFC", "Truist Financial Corp", "2009-01-02", END),
         (7, "LSI", "LSI Corp", "2009-01-02", "2014-05-06"),
         (901, "FB", "Other FB", "2010-02-01", END), (902, "BK", "Other BK", "2010-02-01", END),
         (903, "MMC", "Other MMC", "2010-02-01", END), (904, "PARA", "Other PARA", "2010-02-01", END),
         (905, "GENZ", "Other GENZ", "2011-05-01", END), (906, "BBT", "Other BBT", "2010-02-01", END),
         (907, "LSI", "Life Storage Inc", "2009-01-02", "2023-07-19")]


def perma(n: int) -> str:
    return f"US{n:012d}"


def world(tmp: Path, stays=STAYS, renames=RENAMES, held=HELD, files=FILES, extra_changes=(), history_end=END) -> dict[str, Path]:
    """The four input files. Every filler member has its own holder and file."""
    days = sorted({"2009-12-01", history_end} | {d for s in stays for d in s[2:] if d})
    with (tmp / "history.csv").open("w") as fh:
        fh.write("date,tickers\n")
        for d in days:
            now = FILL + [s for s, _, a, b in stays if a <= d and (b is None or d < b)]
            fh.write(f'{d},"{",".join(now)}"\n')
    with (tmp / "changes.csv").open("w") as fh:
        fh.write("date,action,ticker,company,reason,related,note,source\n")
        for s, name, a, _ in stays:
            fh.write(f'{a},add,{s},"{name}",replacement,,,\n')
        for d, old, new in renames:
            fh.write(f"{d},remove,{old},,rename,{new},,\n{d},add,{new},,rename,{old},,\n")
        fh.writelines(extra_changes)
    every = [*held, *((1000 + i, t, "2006-01-03", None) for i, t in enumerate(FILL))]
    with (tmp / "ids.jsonl").open("w") as fh:
        for cik in sorted({h[0] for h in every}):
            fh.write(json.dumps({"t": "sm", "cik": cik, "entity_id": f"sm_{cik}"}) + "\n")
        for cik, t, a, b in every:
            fh.write(json.dumps({"t": "si", "entity_id": f"sm_{cik}", "id_scheme": "ticker", "id_value": t,
                                 "valid_from": a, "valid_to": b, "is_primary": True}) + "\n")
    with (tmp / "files.jsonl").open("w") as fh:
        for n, t, name, a, b in [*files, *((1000 + i, t, t, "2009-01-02", END) for i, t in enumerate(FILL))]:
            fh.write(json.dumps({"perma": perma(n), "ticker": t, "name": name, "first": a, "last": b}) + "\n")
    return {"history": tmp / "history.csv", "changes": tmp / "changes.csv", "identifiers": tmp / "ids.jsonl",
            "files": tmp / "files.jsonl"}


def built(tmp: Path, sectors=None, acceptance=None, covers=("2010-01-01", "2025-12-31"), **kw) -> L.CompanyList:
    paths = world(tmp, **kw)
    if sectors is not None:
        (tmp / "sectors.in").write_text("".join(json.dumps(s) + "\n" for s in sectors))
        paths["sectors"] = tmp / "sectors.in"
    if acceptance is not None:
        (tmp / "acc.in").write_text("".join(json.dumps(s) + "\n" for s in acceptance))
        paths["acceptance"] = [L.Acceptance(tmp / "acc.in", *covers)]
    L.build(**paths, out=tmp / "list")
    return L.CompanyList(tmp / "list")


def on(cl: L.CompanyList, symbol: str, day: str) -> dict:
    return next(r for r in cl.members(day) if r["symbol"] == symbol)


@pytest.mark.parametrize(("symbol", "days", "n"), [
    ("FB", ("2013-12-23", "2018-03-01", "2022-06-08"), 1), ("BK", ("2010-01-04", "2020-06-01", "2026-05-20"), 2),
    ("MMC", ("2010-01-04", "2020-06-01", "2026-01-13"), 3), ("PARA", ("2022-02-17", "2023-06-01", "2025-08-06"), 4),
    ("GENZ", ("2010-01-04", "2011-04-01"), 5), ("BBT", ("2010-06-01", "2019-12-06"), 6),
    ("LSI", ("2010-01-04", "2013-06-03", "2014-05-06"), 7)])
def test_the_seven_reused_tickers_name_the_member_and_not_the_later_holder(tmp_path, symbol, days, n):
    cl = built(tmp_path)
    for day in days:
        got = on(cl, symbol, day)
        assert (got["status"], got["perma"], got["cik"]) == ("RESOLVED", perma(n), n), day
        assert got["basis"] == "SEC+INDEX"
        assert got["price_file"] == f"prices/{perma(n)}.csv"


def test_a_day_has_every_member_once_and_a_rename_keeps_the_id(tmp_path):
    cl = built(tmp_path)
    before, after = cl.members("2022-06-08"), cl.members("2022-06-09")
    assert len(before) == len({r["symbol"] for r in before}) == 495 + 5
    assert {r["symbol"] for r in after} ^ {r["symbol"] for r in before} == {"FB", "META"}
    assert on(cl, "META", "2022-06-09")["perma"] == perma(1)
    assert len({r["perma"] for r in before}) == len(before)


def test_one_route_alone_resolves_and_says_so(tmp_path):
    """No SEC holder for GENZ: the log and the name tie it. A wrong name does not."""
    held = [h for h in HELD if h[1] != "GENZ"]
    assert on(built(tmp_path, held=held), "GENZ", "2010-01-04")["basis"] == "INDEX_NAME"
    other = tmp_path / "b"
    other.mkdir()
    files = [(n, t, "Someone Else", a, b) if n == 5 else (n, t, name, a, b) for n, t, name, a, b in FILES]
    got = on(built(other, held=held, files=files), "GENZ", "2010-01-04")
    assert (got["status"], got["perma"]) == ("NO_ID", None)


def test_a_company_that_took_the_final_ticker_after_the_member_left_it_is_not_used(tmp_path):
    """The member left the index as LSI, was renamed later, and a company trading all along took LSI: no guess."""
    files = [(7, "NEWN", "LSI Corp", "2009-01-02", END), (907, "LSI", "LSI Corp", "2009-01-02", END),
             *(f for f in FILES if f[1] != "LSI")]
    held = [(7, "LSI", "2006-01-03", "2015-01-01"), (99, "LSI", "2015-02-01", None),
            *(h for h in HELD if h[1] != "LSI")]
    got = on(built(tmp_path, held=held, files=files), "LSI", "2010-01-04")
    assert (got["status"], got["perma"]) == ("NO_ID", None)


def test_a_new_registrant_keeps_the_file_of_the_old_one(tmp_path):
    """A holding-company change: the filer that held FB is not the filer that owns the META file today."""
    held = [(1, "FB", "2012-05-18", "2022-06-08"), (11, "META", "2022-06-09", None),
            *(h for h in HELD if h[1] not in ("FB", "META"))]
    cl = built(tmp_path, held=held)
    assert {k: on(cl, "FB", "2018-03-01")[k] for k in ("perma", "basis", "cik")} == {
        "perma": perma(1), "basis": "INDEX", "cik": 1}
    assert on(cl, "META", "2023-01-03")["cik"] == 11


CLASSES = [*STAYS, ("UA.C", "Under Armour (Class C)", "2016-04-08", "2016-12-07"), ("UA", "Under Armour (Class A)", "2014-05-01", None),
           ("UAA", "Under Armour (Class A)", "2016-12-07", None)]
CLASS_CHANGES = ("2016-12-07,remove,UA.C,,rename,UA,,\n", "2016-12-07,add,UAA,,rename,UA,,\n")
CLASS_HELD = [*HELD, (20, "UA", "2006-01-03", None), (20, "UAA", "2016-12-07", None), (20, "UAC", "2016-04-08", "2016-12-06")]


def test_two_share_classes_that_swap_tickers_keep_their_own_files(tmp_path):
    files = [*FILES, (21, "UAA", "Under Armour A", "2009-01-02", END), (22, "UA", "Under Armour C", "2016-03-24", END)]
    cl = built(tmp_path, stays=CLASSES, extra_changes=CLASS_CHANGES, held=CLASS_HELD, files=files)
    assert [on(cl, "UA", d)["perma"] for d in ("2015-06-01", "2016-06-01", "2017-06-01")] == [perma(21), perma(21), perma(22)]
    assert on(cl, "UA.C", "2016-06-01")["perma"] == perma(22)
    assert on(cl, "UAA", "2017-06-01")["perma"] == perma(21)


def test_two_members_never_share_a_file(tmp_path):
    """No class C file in the store: the class C member is refused, not given the class A file."""
    files = [*FILES, (21, "UAA", "Under Armour A", "2009-01-02", END)]
    cl = built(tmp_path, stays=CLASSES, extra_changes=CLASS_CHANGES, held=CLASS_HELD, files=files)
    assert on(cl, "UAA", "2017-06-01")["perma"] == perma(21)
    assert on(cl, "UA", "2017-06-01")["status"] == "SHARED_FILE"
    assert (on(cl, "UA", "2016-06-01")["perma"], on(cl, "UA.C", "2016-06-01")["status"]) == (perma(21), "SHARED_FILE")
    for day in ("2015-06-01", "2016-06-01", "2017-06-01"):
        ids = [r["perma"] for r in cl.members(day) if r["perma"]]
        assert len(ids) == len(set(ids))


def test_a_ticker_handed_to_an_acquirer_is_not_read_back(tmp_path):
    """JCI: Tyco took Johnson Controls' ticker on 2016-09-06 while JCI stayed a member throughout."""
    stays = [*STAYS, ("JCI", "Johnson Controls", "2009-12-01", None), ("TYC", "Tyco International", "2009-12-01", "2016-09-06")]
    change = ("2016-09-06,remove,TYC,Tyco International,rename,JCI,,\n",)
    held = [*HELD, (30, "JCI", "2006-01-03", "2016-09-05"), (31, "TYC", "2006-01-03", "2016-09-05"), (31, "JCI", "2016-09-06", None)]
    tyco = (31, "JCI", "Johnson Controls International", "2009-01-02", END)
    cl = built(tmp_path, stays=stays, extra_changes=change, held=held, files=[*FILES, tyco])
    assert on(cl, "TYC", "2015-06-01")["perma"] == on(cl, "JCI", "2017-06-01")["perma"] == perma(31)
    assert on(cl, "JCI", "2015-06-01")["perma"] is None
    two = tmp_path / "b"
    two.mkdir()
    cl = built(two, stays=stays, extra_changes=change, held=held,
               files=[*FILES, tyco, (30, "JCI", "Johnson Controls Inc", "2009-01-02", "2016-09-02")])
    assert on(cl, "JCI", "2015-06-01")["perma"] == perma(30)


def test_the_two_routes_disagreeing_is_refused(tmp_path):
    held = [(6, "BBT", "2006-01-03", "2019-12-08"), (6, "OLDX", "2006-01-03", None), (66, "TFC", "2019-12-09", None),
            *(h for h in HELD if h[0] != 6)]
    files = [*FILES, (66, "OLDX", "Old X", "2009-01-02", END)]
    assert on(built(tmp_path, held=held, files=files), "BBT", "2015-06-01")["status"] == "CONFLICT"


def test_no_file_that_day_is_said(tmp_path):
    """GENZ is nowhere in the store; the store's LSI file starts in 2012, and its FB file stopped early."""
    files = [(n, t, name, "2012-01-03" if n == 7 else a, b) for n, t, name, a, b in FILES if n != 5]
    cl = built(tmp_path, files=files)
    got = on(cl, "GENZ", "2010-01-04")
    assert (got["status"], got["perma"], got["cik"], got["price_file"]) == ("NO_ID", None, 5, None)
    got = on(cl, "LSI", "2010-01-04")
    assert (got["status"], got["perma"], got["price_file"]) == ("OUTSIDE_FILE_INTERVAL", perma(7), None)
    assert on(cl, "LSI", "2012-01-03")["status"] == "RESOLVED"
    assert on(cl, "LSI", "2014-05-07")["status"] == "OUTSIDE_FILE_INTERVAL"   # a member a day after its last trade


def test_one_company_with_two_ids_takes_the_one_that_trades_on(tmp_path):
    files = [*FILES, (76, "TFC", "Truist Financial plc", "2009-01-02", "2024-09-27")]
    cl = built(tmp_path, files=files)
    assert {on(cl, s, d)["perma"] for s, d in (("BBT", "2015-06-01"), ("TFC", "2024-09-27"), ("TFC", "2025-01-02"))} == {perma(6)}
    third = tmp_path / "c"
    third.mkdir()   # the same name and ticker, but another entity held it on the second file's last day: no proof
    held = [(6, "TFC", "2019-12-09", "2024-09-20"), (67, "TFC", "2024-09-21", "2024-09-30"), (6, "TFC", "2024-10-01", None),
            *(h for h in HELD if h[1] != "TFC")]
    assert on(built(third, files=files, held=held), "BBT", "2015-06-01")["status"] == "SEVERAL_FILES"
    other = tmp_path / "b"
    other.mkdir()
    files[-1] = (76, "TFC", "Some Other Name", "2009-01-02", "2024-09-27")
    assert on(built(other, files=files), "BBT", "2015-06-01")["status"] == "SEVERAL_FILES"


def test_a_last_trade_days_after_the_ticker_row_ends_keeps_the_owner(tmp_path):
    """CHK: the first filing as EXE came four days before the last trade as CHK."""
    held = [(7, "LSI", "2006-01-03", "2024-09-30"), (7, "NEWN", "2024-10-01", None), *(h for h in HELD if h[1] != "LSI")]
    files = [(7, "LSI", "LSI Corp", "2009-01-02", "2024-10-04"), *(f for f in FILES if f[1] != "LSI")]
    got = on(built(tmp_path, held=held, files=files), "LSI", "2010-01-04")
    assert (got["perma"], got["basis"]) == (perma(7), "SEC+INDEX")


def label(day: str, symbol: str, sector: str, rev: int = 1) -> dict:
    return {"day": day, "symbol": symbol, "sector": sector, "revision": rev}


def test_a_sector_is_the_label_seen_by_that_day_and_follows_the_company(tmp_path):
    cl = built(tmp_path, sectors=[
        label("2018-09-01", "FB", "Information Technology"), label("2018-10-01", "FB", "Communication Services"),
        label("2022-06-20", "META", "Communication Services"), label("2018-09-01", "NOTIN", "Energy")])
    got = {d: on(cl, "FB", d) for d in ("2018-08-31", "2018-09-30", "2018-10-01", "2019-06-03")}
    assert [(g["sector"], g["sector_status"]) for g in got.values()] == [
        (None, "NONE_YET"), ("Information Technology", "OK"), ("Communication Services", "OK"), ("Communication Services", "STALE")]
    assert on(cl, "META", "2022-06-10")["sector"] == "Communication Services"   # carried over the rename, and stale
    assert on(cl, "META", "2022-06-10")["sector_seen"] == "2018-10-01"
    assert cl.summary["sector_labels_unused"] == 1


def filing(acc: str, cik: int, at: str, items=("2.02",), form="8-K") -> dict:
    return {"accession": acc, "ciks": [f"{cik:010d}"], "acceptance_utc": at, "items": list(items), "form": form}


def test_earnings_nights_back_to_2010(tmp_path):
    cl = built(tmp_path, acceptance=[
        filing("a", 6, "2010-01-22T11:00:00Z"),        # Friday 06:00 New York: the night after Thursday
        filing("b", 6, "2010-04-23T20:30:00Z"),        # Friday 16:30: the night runs to Monday
        filing("c", 6, "2020-07-16T15:00:00Z"),        # 11:00, in the session
        filing("d", 6, "2020-07-16T09:00:00Z", items=("5.02",)), filing("e", 6, "2020-07-16T09:00:00Z", form="8-K/A"),
        filing("f", 4242, "2020-07-16T09:00:00Z")])
    got = cl.earnings("BBT", "2010-01-04")
    rows = got["filings"]
    assert [(r["accession"], r["session_before"], r["session_after"], r["when"]) for r in rows] == [
        ("a", "2010-01-21", "2010-01-22", "overnight"), ("b", "2010-04-23", "2010-04-26", "overnight"),
        ("c", "2020-07-15", "2020-07-16", "intraday")]
    assert {(r["symbol"], r["cik"]) for r in rows[:2]} == {("BBT", 6)} and rows[2]["symbol"] == "TFC"
    assert cl.earnings("TFC", "2021-01-04") == got
    assert got["not_covered"] == [{"symbol": "TFC", "cik": 6, "from": "2026-01-01", "until": "2026-11-20"}]


def test_member_earnings_leave_out_filings_made_outside_the_index_and_say_what_no_source_covers(tmp_path):
    """LSI left on 2014-05-08. A later filing is the filer's, not a member's; an uncovered filer is unknown, not quiet."""
    rows = [filing("in", 7, "2014-04-23T20:30:00Z"), filing("eve", 7, "2014-05-07T21:00:00Z"), filing("out", 7, "2014-07-23T20:30:00Z")]
    cl = built(tmp_path, acceptance=rows)
    assert [f["accession"] for f in cl.earnings("LSI", "2014-01-02")["filings"]] == ["in"]   # the night before the exit is out
    assert [(f["accession"], f["member"]) for f in cl.company_filings("LSI", "2014-01-02")] == [
        ("in", "LSI"), ("eve", None), ("out", None)]
    paths = world(tmp_path)
    acc = [L.Acceptance(tmp_path / "acc.in", "2012-01-01", "2013-12-31"),
           L.Acceptance(tmp_path / "acc.in", "2010-01-01", "2011-12-31", frozenset({6}))]
    L.build(**paths, out=tmp_path / "two", acceptance=acc)
    two = L.CompanyList(tmp_path / "two")
    assert [(g["from"], g["until"]) for g in two.earnings("LSI", "2014-01-02")["not_covered"]] == [
        ("2010-01-01", "2012-01-01"), ("2014-01-01", "2014-05-08")]
    assert [g["from"] for g in two.earnings("BBT", "2014-01-02")["not_covered"]] == ["2014-01-01", "2019-12-09"]


def test_outside_the_list_and_touched_files_are_refused(tmp_path):
    cl = built(tmp_path)
    for day in ("2009-12-31", "2026-11-20"):
        with pytest.raises(L.CompanyListError):
            cl.members(day)
    with (tmp_path / "list" / "members.jsonl").open("a") as fh:
        fh.write("\n")
    with pytest.raises(L.CompanyListError, match="hash"):
        L.CompanyList(tmp_path / "list")


MERGER = {
    "stays": [("DOW", "Dow Chemical", "2009-12-01", "2017-09-01"), ("DWDP", "DowDuPont", "2017-09-01", "2019-06-03"),
              ("DD", "DuPont de Nemours", "2019-06-03", None)],
    "renames": [("2017-09-01", "DOW", "DWDP"), ("2019-06-03", "DWDP", "DD")],
    "held": [(40, "DOW", "2006-01-03", "2017-08-31"), (41, "DD", "2006-01-03", "2017-08-31"), (42, "DWDP", "2017-09-11", "2019-06-03"),
             (42, "DD", "2019-06-04", None)],
    "files": [(42, "DD", "DuPont de Nemours Inc", "2009-01-02", END)]}
# AAA leaves in 2011. Another company enters as AAA in 2014 and is renamed BBB in 2015.
REUSE = {
    "stays": [("AAA", "First Co", "2009-12-01", "2011-03-01"), ("AAA", "Second Co", "2014-02-03", "2015-06-01"), ("BBB", "Second Co", "2015-06-01", None)],
    "renames": [("2015-06-01", "AAA", "BBB")],
    "held": [(70, "AAA", "2006-01-03", "2011-03-10"), (71, "AAA", "2012-01-03", "2015-05-31"), (71, "BBB", "2015-06-01", None)],
    "files": [(71, "BBB", "Second Co", "2009-01-02", END)]}


def plus(*parts: dict) -> dict:
    base = {"stays": STAYS, "renames": RENAMES, "held": HELD, "files": FILES}
    return {k: [*v, *(x for p in parts for x in p.get(k, []))] for k, v in base.items()}


ALPHABET = {
    "stays": [("GOOG", "Google", "2009-12-01", None), ("GOOGL", "Google (Class A)", "2014-04-03", None)],
    "renames": [("2014-04-03", "GOOG", "GOOGL")],
    "held": [(80, "GOOG", "2006-01-03", "2015-10-07"), (81, "GOOG", "2015-10-08", None), (81, "GOOGL", "2017-02-01", None)],
    "files": [(81, "GOOGL", "Alphabet Inc - Class A", "2009-01-02", END)]}


def test_every_row_equals_the_answer_asked_day_by_day(tmp_path):
    """Asking each day alone, shared files settled, gives the compressed rows: reuse, a merger, two share classes, a filing
    gap, a company-name row that is no rename, a missing SEC holder, and files that start late or stop early."""
    parts = plus(MERGER, REUSE, ALPHABET, {"stays": CLASSES[len(STAYS):], "held": CLASS_HELD[len(HELD):],
                                 "files": [(21, "UAA", "Under Armour A", "2009-01-02", END)]})
    parts["held"] = [h for h in parts["held"] if h[1] != "GENZ"]
    parts["files"] = [(n, t, name, *((None, None) if n == 5 else ("2012-01-03", b) if n == 7 else (a, b))) for n, t, name, a, b in parts["files"]]
    named = ("2010-06-01,add,GENZ,Genzyme General,replacement,,,\n", "2010-09-01,add,GENZ,Genzyme,replacement,,,\n")
    paths = world(tmp_path, **parts, extra_changes=(*CLASS_CHANGES, *named))
    res = L.Resolver(L.Index(paths["history"], paths["changes"]), L.D1.Identity(paths["identifiers"]), L.load_files(paths["files"]))
    res.index.spans = [s for s in res.index.spans if s.symbol not in FILL]
    rows = L.member_rows(res, "2010-01-01", "2026-11-20")
    seen, day = set(), "2010-01-01"
    while day < "2026-11-20":
        after = L._shift(day, 1)
        alone = L._unshare([{"symbol": s.symbol, "from": day, "until": after, "stay": s.start, **L.asdict(res.answer(s.symbol, day))}
                            for s in res.index.spans if s.start <= day and (s.end is None or day < s.end)])
        assert [{**r, "from": day, "until": after} for r in rows if r["from"] <= day < r["until"]] == alone, day
        seen |= {r["status"] for r in alone}
        day = after
    assert seen >= {"RESOLVED", "UNSURE_HISTORY", "SHARED_FILE", "NO_ID", "NO_PRICE_FILE", "OUTSIDE_FILE_INTERVAL"}


def test_a_later_company_under_the_same_ticker_gives_the_earlier_one_nothing(tmp_path):
    """Neither the later rename, nor its file, filer, sector or earnings, whichever way the log is read."""
    cl = built(tmp_path, **plus(REUSE), sectors=[label("2010-02-01", "AAA", "Energy"), label("2015-07-01", "BBB", "Health Care")],
               acceptance=[filing("one", 70, "2010-04-22T20:30:00Z"), filing("two", 71, "2015-04-22T20:30:00Z")])
    first, second = on(cl, "AAA", "2010-06-01"), on(cl, "AAA", "2014-06-02")
    assert (first["status"], first["perma"], first["cik"], first["sector"]) == ("NO_ID", None, 70, "Energy")
    assert (second["perma"], second["cik"], second["sector_status"]) == (perma(71), 71, "NONE_YET")
    assert [[f["accession"] for f in cl.earnings("AAA", d)["filings"]] for d in ("2010-06-01", "2014-06-02")] == [["one"], ["two"]]
    ix = L.Index(tmp_path / "history.csv", tmp_path / "changes.csv")
    assert ix.walk("AAA", "2010-06-01") == [("AAA", "2010-06-01", "2011-03-01", False)]
    assert [t for t, *_ in ix.came_from("BBB", "2016-01-04")] == ["BBB", "AAA"]
    assert ix.came_from("AAA", "2014-06-02") == [("AAA", "2014-02-03", "2014-06-02")]


def test_an_unmatched_company_does_not_pass_its_sector_to_the_next_user_of_the_ticker(tmp_path):
    cl = built(tmp_path, **plus({**REUSE, "files": []}), sectors=[label("2010-02-01", "AAA", "Energy")])
    assert on(cl, "AAA", "2010-06-01")["sector"] == "Energy"
    assert (on(cl, "AAA", "2014-06-02")["perma"], on(cl, "AAA", "2014-06-02")["sector_status"]) == (None, "NONE_YET")


def test_a_rename_that_joins_no_two_stays_is_not_followed_and_is_listed(tmp_path):
    """FB left the index in 2020 and was renamed in 2022, outside it."""
    stays = [("FB", "Facebook", "2013-12-23", "2020-01-02") if s[0] == "FB" else s for s in STAYS if s[0] != "META"]
    cl = built(tmp_path, stays=stays)
    assert cl.summary["renames_not_joining_stays"] == [["2022-06-09", "FB", "META"]]
    assert on(cl, "FB", "2018-03-01")["basis"] == "SEC"


def test_the_list_ends_with_the_member_history_even_when_price_files_go_on(tmp_path):
    cl = built(tmp_path, history_end="2026-08-03")
    assert (cl.summary["until"], cl.summary["prices_last"]) == ("2026-08-04", END)
    with pytest.raises(L.CompanyListError):
        cl.members("2026-08-04")
    assert (cl.last_known()["as_of"], cl.last_known()["membership"]) == ("2026-08-03", "LAST_KNOWN")


def test_the_calendar_runs_past_its_first_part():
    cal = L._Calendar()
    i = cal.days.index("2026-07-01")
    assert cal.days[i - 1] == "2026-06-30" and cal.days[-1] == "2027-12-31"
    assert len(cal.days) == len(set(cal.days)) == len(cal.opens) == len(cal.closes)


def test_a_listed_company_without_a_file_keeps_its_id_and_has_no_file(tmp_path):
    """Tiingo lists LSI Corp with no prices, and another company trades as LSI all along."""
    files = [(n, t, name, None, None) if n in (5, 7) else (n, t, name, a, b) for n, t, name, a, b in FILES]
    cl = built(tmp_path, files=files)
    for symbol, n in (("LSI", 7), ("GENZ", 5)):
        got = on(cl, symbol, "2010-01-04")
        assert (got["status"], got["perma"], got["price_file"], got["cik"]) == ("NO_PRICE_FILE", perma(n), None, n)


def test_a_mistyped_filing_does_not_unseat_the_member(tmp_path):
    """For a week another filer's form named BBT; the log and the file's owner say who BBT was."""
    held = [(6, "BBT", "2006-01-03", "2013-08-06"), (6, "BBT", "2013-08-16", "2019-12-08"), (6, "TFC", "2019-12-09", None),
            (66, "BBT", "2013-08-07", "2013-08-15"), (66, "OLDX", "2006-01-03", None), *(h for h in HELD if h[0] != 6)]
    files = [*FILES, (66, "OLDX", "Old X", "2009-01-02", END)]
    got = on(built(tmp_path, held=held, files=files), "BBT", "2013-08-09")
    assert (got["perma"], got["basis"], got["cik"]) == (perma(6), "INDEX_OVER_SEC", 6)
    assert got["sec_cik"] == 66


def test_explain_shows_both_routes(tmp_path, capsys):
    p = world(tmp_path)
    args = [x for k in ("history", "changes", "identifiers", "files") for x in (f"--{k}", str(p[k]))]
    assert L.main(["explain", *args, "FB:2015-01-05"]) == 0
    got = json.loads(capsys.readouterr().out)
    assert (got["answer"]["perma"], [w["ticker"] for w in got["log"]], got["sec_files"]) == (perma(1), ["FB", "META"], [perma(1)])


def test_a_file_from_the_other_side_of_a_merger_is_refused(tmp_path):
    """DOW became DWDP under a new parent, which then took DuPont's DD: the DD file starts with DuPont's prices."""
    stays = [*STAYS, ("DOW", "Dow Chemical", "2009-12-01", "2017-09-01"), ("DWDP", "DowDuPont", "2017-09-01", "2019-06-03"),
             ("DD", "DuPont de Nemours", "2019-06-03", None)]
    held = [*HELD, (40, "DOW", "2006-01-03", "2017-08-31"), (41, "DD", "2006-01-03", "2016-12-31"),
            (42, "DWDP", "2017-09-01", "2019-06-02"), (42, "DD", "2019-06-03", None)]
    cl = built(tmp_path, stays=stays, held=held, renames=[*RENAMES, ("2017-09-01", "DOW", "DWDP"), ("2019-06-03", "DWDP", "DD")],
               files=[*FILES, (42, "DD", "DuPont de Nemours Inc", "2009-01-02", END)])
    assert on(cl, "DOW", "2017-06-01")["status"] == "UNSURE_HISTORY"   # after DuPont's last row under DD
    got = on(cl, "DOW", "2015-01-05")
    assert (got["status"], got["perma"], got["price_file"], got["cik"]) == ("UNSURE_HISTORY", None, None, 40)
    assert on(cl, "DWDP", "2018-01-03")["perma"] == on(cl, "DD", "2020-01-03")["perma"] == perma(42)


def test_an_owner_that_was_another_listed_company_that_day_is_refused(tmp_path):
    """AMB bought ProLogis and took its ticker: the PLD file may be either before that day. That AMB
    held PLD years before the member did proves nothing."""
    stays = [*STAYS, ("PLD", "Prologis", "2009-12-01", None)]
    held = [*HELD, (51, "PLD", "2006-01-03", "2007-01-03"), (50, "PLD", "2007-01-04", "2011-06-02"), (51, "AMB", "2006-01-03", "2010-02-01"), (51, "PLD", "2011-06-03", None)]
    cl = built(tmp_path, stays=stays, held=held, files=[*FILES, (51, "PLD", "Prologis Inc", "2009-01-02", END)])
    assert {on(cl, "PLD", d)["status"] for d in ("2010-01-04", "2011-01-04")} == {"UNSURE_HISTORY"}   # AMB's rows have a gap
    assert (on(cl, "PLD", "2011-06-03")["perma"], on(cl, "PLD", "2011-06-03")["cik"]) == (perma(51), 51)


def test_a_ticker_passed_straight_to_the_new_parent_keeps_the_history(tmp_path):
    """Watson became Actavis (ACT), whose new parent kept ACT and then took Allergan's AGN."""
    stays = [*STAYS, ("WPI", "Watson", "2009-12-01", "2013-01-24"), ("ACT", "Actavis", "2013-01-24", "2015-06-15"),
             ("AGN", "Allergan plc", "2015-06-15", "2020-05-12")]
    held = [*HELD, (60, "WPI", "2006-01-03", "2013-01-23"), (60, "ACT", "2013-03-04", "2013-09-30"), (61, "ACT", "2013-10-01", "2015-06-14"),
            (61, "AGN", "2015-06-15", "2020-05-11"), (62, "AGN", "2006-01-03", "2015-03-17")]
    cl = built(tmp_path, stays=stays, held=held, renames=[*RENAMES, ("2013-01-24", "WPI", "ACT"), ("2015-06-15", "ACT", "AGN")],
               files=[*FILES, (61, "AGN", "Allergan plc", "2009-01-02", "2020-05-08")])
    assert [(on(cl, s, d)["perma"], on(cl, s, d)["cik"]) for s, d in (
        ("WPI", "2010-01-04"), ("ACT", "2013-02-01"), ("ACT", "2013-06-03"), ("ACT", "2014-01-03"))] == [
        (perma(61), 60), (perma(61), 60), (perma(61), 60), (perma(61), 61)]


def test_a_name_matches_whatever_its_spaces_and_hyphens():
    assert L.company_key("Twenty-First Century Fox, Inc.") == L.company_key("TwentyFirst Century Fox Inc")


def test_the_class_a_file_never_goes_to_class_c(tmp_path):
    """SEC data has no GOOGL until 2017. The log leads GOOGL to the class A file, so GOOG may not have it in between."""
    cl = built(tmp_path, **plus(ALPHABET))
    for day, cik in (("2014-06-02", 80), ("2016-06-01", 81), ("2018-06-01", 81)):
        got = on(cl, "GOOGL", day)
        assert (got["status"], got["perma"], got["cik"]) == ("RESOLVED", perma(81), cik), day
        assert on(cl, "GOOG", day)["perma"] is None
    assert on(cl, "GOOG", "2012-06-01")["perma"] == perma(81)


def test_a_file_the_log_led_another_member_to_is_not_given_on_sec_data_alone():
    row = {"from": "2015-01-01", "until": "2016-01-01", "perma": None, "basis": None, "direct": False, "refused": None}
    got = L._unshare([{**row, "symbol": "C", "status": "RESOLVED", "perma": "X", "basis": "SEC"},
                      {**row, "symbol": "A", "status": "UNSURE_HISTORY", "refused": "X", "until": "2015-07-01"}])
    assert [(r["symbol"], r["from"], r["status"], r["perma"]) for r in got] == [
        ("A", "2015-01-01", "UNSURE_HISTORY", None), ("C", "2015-01-01", "SHARED_FILE", None), ("C", "2015-07-01", "RESOLVED", "X")]


def test_a_new_parent_whose_first_filing_comes_days_after_the_rename_is_the_filer(tmp_path):
    """WRK became SW under a new parent on 2024-07-08; the first filing under SW came the next day."""
    cl = built(tmp_path, **plus({
        "stays": [("WRK", "WestRock", "2015-07-02", "2024-07-08"), ("SW", "Smurfit Westrock", "2024-07-08", None)],
        "renames": [("2024-07-08", "WRK", "SW")], "held": [(82, "WRK", "2015-07-02", "2024-07-08"), (83, "SW", "2024-07-09", None)],
        "files": [(83, "SW", "Smurfit Westrock plc", "2015-06-24", END)]}))
    assert on(cl, "SW", "2024-07-08")["cik"] == 83


def test_the_earlier_user_of_a_ticker_taken_in_a_merger_is_not_a_second_candidate(tmp_path):
    """Healthpeak (HCP, PEAK) took the ticker DOC from Physicians Realty, whose own file ended the day before."""
    cl = built(tmp_path, **plus({
        "stays": [("HCP", "HCP", "2009-12-01", "2019-11-05"), ("PEAK", "Healthpeak", "2019-11-05", "2024-03-04"), ("DOC", "Healthpeak", "2024-03-04", None)],
        "renames": [("2019-11-05", "HCP", "PEAK"), ("2024-03-04", "PEAK", "DOC")],
        "held": [(84, "HCP", "2006-01-03", "2019-11-11"), (84, "PEAK", "2019-11-12", "2024-03-03"), (84, "DOC", "2024-03-04", None),
                 (85, "DOC", "2013-07-19", "2024-03-01")],
        "files": [(84, "DOC", "Healthpeak Properties Inc", "2009-01-02", END), (85, "DOC", "Physicians Realty Trust", "2013-07-19", "2024-03-01")]}))
    assert {on(cl, t, d)["perma"] for t, d in (("HCP", "2015-06-01"), ("PEAK", "2019-11-06"), ("PEAK", "2022-06-01"), ("DOC", "2025-01-02"))} == {perma(84)}
