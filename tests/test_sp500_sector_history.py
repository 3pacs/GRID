"""The monthly S&P 500 sector labels (GRID#1210): page versions, refusals and dates. No request is made here."""
from __future__ import annotations

import json

import pytest

from ingestion import sp500_sector_history as H


def page(rows: list[tuple[str, str]], head: str = "GICS Sector", first: str = "Symbol") -> str:
    body = "".join(f'<tr><td><a href="#">{s}</a></td><td>Co</td><td>{g}<sup>[1]</sup></td><td>Sub</td></tr>' for s, g in rows)
    return ('<table><tr><td>notice</td></tr></table><table class="wikitable"><tbody>'
            f"<tr><th>{first}\n</th><th>Security</th><th>{head}</th><th>GICS Sub-Industry</th></tr>{body}</tbody></table>")


def rows(n: int = 500, sector: str = "Energy") -> list[tuple[str, str]]:
    return [(f"T{i}", sector) for i in range(n)]


def test_reads_the_member_table_and_folds_spellings():
    html = page([("BRK.B", "Financials"), ("T", "Telecommunications Services"), *rows()], "GICS<br>Sector", "Ticker symbol")
    got, left = H.member_sectors(html)
    assert (got["BRK.B"], got["T"], got["T7"], left) == ("Financials", "Telecommunication Services", "Energy", [])


@pytest.mark.parametrize(("html", "why"), [
    (page(rows(100)), "100 members"), (page([*rows(), *[(f"X{i}", "Nonsense") for i in range(6)]]), "without a GICS"),
    (page([*rows(), ("T1", "Materials")]), "two sectors"), ("<p>blanked</p>", "no table")])
def test_a_broken_version_is_refused_whole(html, why):
    with pytest.raises(H.SectorHistoryError, match=why):
        H.member_sectors(html)


def server(versions: dict[int, tuple[str, str]], asked: list):
    """``{revision: (time, html)}`` behind the two API calls the module makes."""
    def get(params: dict) -> dict:
        asked.append(params)
        if params["action"] == "parse":
            return {"parse": {"text": versions[params["oldid"]][1]}}
        old = sorted((t, r) for r, (t, _) in versions.items() if t <= params["rvstart"])[::-1][:params["rvlimit"]]
        return {"query": {"pages": [{"revisions": [{"revid": r, "timestamp": t} for t, r in old]}]}}
    return get


def test_each_month_keeps_the_version_that_stood_then_and_skips_a_vandalised_one(tmp_path):
    asked: list = []
    get = server({1: ("2010-01-20T00:00:00Z", page(rows())), 2: ("2010-02-27T00:00:00Z", page(rows(sector="Materials"))),
                  3: ("2010-02-28T00:00:00Z", "<p>vandal</p>"), 4: ("2010-03-01T00:00:01Z", page(rows(sector="Utilities")))}, asked)
    days = H.months("2010-01", "2010-03")
    got = H.fetch(tmp_path, days, get)
    assert (got["kept"], got["missing"]) == (2, {"2010-01-01": "no version"})
    H.extract(tmp_path)
    out = [json.loads(x) for x in (tmp_path / "sectors.jsonl").read_text().splitlines()]
    assert {(o["day"], o["sector"], o["revision"]) for o in out} == {("2010-02-01", "Energy", 1), ("2010-03-01", "Materials", 2)}
    asked.clear()
    H.fetch(tmp_path, days, get)
    assert len(asked) == 1   # only the missing month is asked again


def test_a_changed_page_file_is_refused(tmp_path):
    H.fetch(tmp_path, ["2010-02-01"], server({1: ("2010-01-20T00:00:00Z", page(rows()))}, []))
    (tmp_path / "raw/2010-02-01.html.gz").write_bytes(H.gzip.compress(page(rows(499)).encode()))
    with pytest.raises(H.SectorHistoryError, match="sha256"):
        H.extract(tmp_path)


def test_months():
    assert H.months("2009-11", "2010-02") == ["2009-11-01", "2009-12-01", "2010-01-01", "2010-02-01"]
    with pytest.raises(H.SectorHistoryError):
        H.months("2010-02", "2010-01")
