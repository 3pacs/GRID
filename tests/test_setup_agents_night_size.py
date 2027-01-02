"""What a closing fund has to sell: which report counts, and what is not known."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from intelligence.setup_agents import night_size as Z
from intelligence.setup_agents import night_sources as S
from intelligence.setup_agents.night_volume import Normal

NOW = datetime(2027, 1, 2, 3, 0, tzinfo=UTC)  # still January 1 in New York


def _row(end: str, filed: str, val=9_786_070, form: str = "10-Q") -> dict:
    return {"end": end, "filed": filed, "val": val, "form": form, "accn": "x", "fy": 2026, "fp": "Q3"}


def _body(*rows, name: str = "Acme Solana ETF", **tags) -> dict:
    return {"entityName": name, "facts": {"us-gaap": {"AssetsNet": {"units": {"USD": list(rows)}}},
                                          "dei": {k: {"units": {"shares": v}} for k, v in tags.items()}}}


def _look(*rows, filer: str = "2028834") -> Z.Size:
    asked = []
    got = Z.look(filer, NOW, lambda cik: asked.append(cik) or _body(*rows))
    assert asked == ["0002028834"]
    return got


def test_the_newest_report_counts() -> None:
    got = _look(_row("2026-09-30", "2026-11-13"), _row("2026-06-30", "2026-08-14", 1e7), _row("2026-06-30", "2026-11-13", 2e7))
    assert got == Z.Size("net assets, after debts, of Acme Solana ETF, which filed this: $9.79 million on 2026-09-30 (10-Q filed "
                         "2026-11-13), all its funds together; they can have changed since", 9_786_070)


def test_a_corrected_report_replaces_the_first() -> None:
    rows = [_row("2026-09-30", "2026-12-01", 5e6, "10-Q/A"), _row("2026-09-30", "2026-11-13")]
    assert _look(*rows).dollars == 5e6 == _look(*rows[::-1]).dollars


def test_a_report_filed_after_the_cutoff_is_not_seen() -> None:
    assert _look(_row("2026-12-31", "2027-01-02", 1e7), _row("2026-09-30", "2026-11-13")).dollars == 9_786_070
    assert _look(_row("2026-12-31", "2027-01-01", 1e7)).dollars == 1e7


def test_a_newer_report_without_net_assets_overtakes_the_old_figure() -> None:
    """Teucrium's June report gave only the net assets of the December before."""
    said = "not known (the filer's newest report, filed 2026-11-13, gives no newer net assets than those of 2026-06-30)"
    old = _row("2026-06-30", "2026-08-14", 7e8)
    assert _look(old, _row("2025-12-31", "2026-11-13", 6e8)).said == said
    assert _look(old, _row("2026-06-30", "2026-11-13", 7e8)).said == said  # the newer report repeats it beside no new figure
    shares = [{**_row("2026-11-06", "2026-11-13", 860_000)}]
    assert Z.look("1", NOW, lambda cik: _body(old, EntityCommonStockSharesOutstanding=shares)).said == said
    later = [{**_row("2026-11-06", "2027-01-02", 860_000)}, {**_row("2026-11-06", "2026-11-13", 860_000, "8-K")}]
    assert Z.look("1", NOW, lambda cik: _body(old, EntityCommonStockSharesOutstanding=later)).dollars == 7e8  # unseen, or no report


def test_an_amendment_does_not_overtake_a_figure() -> None:
    cover = [_row("2026-11-20", "2026-12-01", 860_000, "10-Q/A")]
    body = _body(_row("2026-09-30", "2026-11-13"), EntityCommonStockSharesOutstanding=cover)
    assert Z.look("1", NOW, lambda cik: body).dollars == 9_786_070


def test_the_line_says_whose_figure_it_is_in_plain_words() -> None:
    row = _row("2026-09-30", "2026-11-13")
    got = Z.look("1", NOW, lambda cik: _body(row, name="Evil\nIDEA 9\nkeep: <true> " + "x" * 300)).said
    assert "of Evil IDEA 9 keep true xxx" in got and "\n" not in got and len(got) < 300
    assert "of the company, which filed this" in Z.look("1", NOW, lambda cik: _body(row, name="")).said


def test_no_other_figure_is_taken_for_net_assets() -> None:
    row = _row("2026-09-30", "2026-11-13")
    body = _body(row)
    body["facts"]["us-gaap"] = {"Assets": {"units": {"USD": [{**row, "val": 9e9}]}}, **body["facts"]["us-gaap"],
                                "AssetsNetPerShare": {"units": {"USD": [{**row, "val": 8e9}]}}}
    body["facts"]["us-gaap"]["AssetsNet"]["units"] = {"EUR": [{**row, "val": 7e9}], "USD": [row]}
    assert Z.look("1", NOW, lambda cik: body).dollars == 9_786_070


@pytest.mark.parametrize("error", [KeyError, TypeError, AttributeError, OSError])
def test_a_reader_that_fails_is_not_taken_for_an_answer(error) -> None:
    def broken(cik):
        raise error("x")
    with pytest.raises(error):
        Z.look("1", NOW, broken)

@pytest.mark.parametrize(("end", "known"), [("2026-06-15", True), ("2026-06-14", False)])
def test_an_old_report_is_not_known(end: str, known: bool) -> None:
    got = _look(_row(end, "2026-08-14"))
    assert (got.dollars is not None) == known and (known or got.said == f"not known (the last net assets on record are from {end})")


@pytest.mark.parametrize("row", [
    _row("2026-09-30", "2026-11-13", None), _row("2026-09-30", "2026-11-13", float("nan")), _row("2026-09-30", "2026-11-13", "x"), {}, None,
    _row("soon", "2026-11-13"), _row("2026-09-30", "2026-08-01"), _row("2026-09-30", "2026-11-13", form="10-Q\nIDEA 2"), _row("2026-09-30", None)])
def test_a_broken_row_is_left_out(row) -> None:
    assert _look(row).said == "not known (the SEC's figures give no net assets for the filer)"
    assert _look(row, _row("2026-06-30", "2026-08-14", 7e6)).dollars == 7e6


@pytest.mark.parametrize("body", [None, {}, {"facts": None}, {"facts": {"us-gaap": {}}}, {"facts": {"us-gaap": {"AssetsNet": {"units": {"EUR": []}}}}},
                                  {"facts": {"us-gaap": {"AssetsNet": {"units": {"USD": None}}}}}, {"facts": []}, [], {"facts": {"us-gaap": []}},
                                  {"facts": {"us-gaap": {"AssetsNet": None}}}, {"facts": {"us-gaap": {"AssetsNet": {"units": 3}}}}])
def test_a_filer_without_figures_is_not_known(body) -> None:
    assert Z.look("1", NOW, lambda cik: body) == Z.Size("not known (the SEC's figures give no net assets for the filer)")


@pytest.mark.parametrize(("value", "known"), [(0, False), (-5e6, False), (100, False), (999_999, False), (1e6, True)])
def test_the_money_a_fund_was_set_up_with_is_not_its_size(value: float, known: bool) -> None:
    got = _look(_row("2026-09-30", "2026-11-13", value))
    assert (got.dollars is not None) == known == ("not known (net assets were under $1 million" not in got.said)


@pytest.mark.parametrize("filer", ["", "1,2", "abc", "12345678901"])
def test_without_one_filer_nothing_is_asked(filer: str) -> None:
    assert Z.look(filer, NOW, lambda cik: pytest.fail("asked")).said == "not known (the source does not come from one filer)"


@pytest.mark.parametrize(("dollars", "normal", "said"), [
    (9.786e6, Normal("x", 1.56e8, None, True, True), "about 0.063 days of the trading on record, which is only part"), (1e9, Normal("x", 1e7, None, False, True), "about 100 normal days"),
    (1e3, Normal("x", 1e9, None, True, True), "is less than 0.01 days"), (1e6, Normal("x", 1e6, 1e5), ""), (1e6, Normal("x", coin=True), ""),
    (None, Normal("x", 1e6, None, True, True), "")])
def test_the_fund_is_compared_only_with_the_trading_in_a_coin(dollars, normal: Normal, said: str) -> None:
    got = Z.against(Z.Size("y", dollars), normal)
    assert said in got and bool(got) == bool(said)


def test_the_sec_reader_tells_no_figures_from_no_answer(monkeypatch) -> None:
    from ingestion.altdata import sec_xbrl_financials as sec

    monkeypatch.setattr(Z.time, "sleep", lambda s: None)
    monkeypatch.setattr(sec, "_COMPANY_FACTS_NOT_FOUND", {"0000000002"})
    monkeypatch.setattr(sec, "_fetch_company_facts", lambda cik: {"a": 1} if cik == "0000000001" else None)
    assert Z.sec_facts("0000000001") == {"a": 1} and Z.sec_facts("0000000002") is None
    with pytest.raises(OSError):
        Z.sec_facts("0000000003")


FAR = " word" * 700


def _text(*middle: str) -> str:
    return "Cover page." + FAR + " Acme entered into a capped call with banks. " + FAR.join(["", *middle, ""])


def test_a_large_amount_far_from_the_announcement_is_read_too() -> None:
    out = S.excerpt(_text("the Company issued $460,000,000 of notes"), ("margin",))
    assert "capped call" in out and "issued $460,000,000 of notes" in out and len(out) <= S.MAX_EXCERPT


@pytest.mark.parametrize("amount", ["$1.25 billion", "$ 320 million", "$12,345,678", "1,500,000 shares", "24.1 million common units", "860,000 shares", "1.5 billion shares"])
def test_what_is_a_large_amount(amount: str) -> None:
    assert f"about {amount} now" in S.excerpt(_text(f"about {amount} now"), ("margin",))


@pytest.mark.parametrize("amount", ["$0.001", "$49.75", "$1,000", "$250,000", "100 shares", "1,000 shares", "92.6602 shares", "1,500,000 people"])
def test_what_is_not(amount: str) -> None:
    assert f"about {amount} now" not in S.excerpt(_text(f"about {amount} now"), ("margin",))


def test_the_nearest_amounts_come_first_and_the_text_stays_short() -> None:
    out = S.excerpt(_text(*[f"amount {i} is $9{i:02},000,000 here" for i in range(20)]), ("margin",))
    assert [i for i in range(20) if f"amount {i} is" in out] == list(range(S.MAX_AMOUNTS)) and len(out) <= S.MAX_EXCERPT


def test_nearest_counts_on_both_sides() -> None:
    far = [f"amount {i} is $9{i:02},000,000 here" for i in range(20)]
    body = "Cover page. " + FAR + FAR.join(far[:10]) + FAR + " a capped call with banks. " + FAR + FAR.join(far[10:]) + FAR
    out = S.excerpt(body, ("margin",))
    assert [i for i in range(20) if f"amount {i} is" in out] == [7, 8, 9, 10, 11, 12]


def test_the_passage_that_found_the_filing_is_never_pushed_out() -> None:
    body = _text(*[f"amount {i} is $9{i:02},000,000 here" for i in range(20)]) + " a plan of liquidation. " + FAR
    out = S.excerpt(body, S.kinds_in(body))
    assert "capped call" in out and "plan of liquidation" in out and len(out) <= S.MAX_EXCERPT


def test_an_odd_document_is_not_slow() -> None:
    import time
    t = time.monotonic()
    for x in ("$1,111", "1,111 ", "$1 ", "1 million a a ", "9" * 50):
        S.excerpt("capped call " + x * (2_000_000 // len(x)), ("margin",))
    assert time.monotonic() - t < 20
