"""Normal trading for the night research run: what counts, what is only part of the market, and what is not known."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import pytest

from intelligence.setup_agents import night_volume as V
from store import observations

NOW = datetime(2027, 1, 2, 3, 0, tzinfo=UTC)
LAST = date(2026, 12, 31)


class Store:
    """Stored series by (id, source), each a list of (day, value) or (day, value, stored at). Keeps what was asked."""

    def __init__(self, monkeypatch, totals=()) -> None:
        self.data, self.asked, self.totals, self.ids = {}, [], list(totals), None
        monkeypatch.setattr(observations, "read_window_known_at", self.read)

    def put(self, sid: str, source: str, values, last: date = LAST, hour: int = 25) -> None:
        days = [last - timedelta(days=len(values) - 1 - i) for i in range(len(values))]
        self.data[sid, source] = [(d, v, datetime(d.year, d.month, d.day, tzinfo=UTC) + timedelta(hours=hour))
                                  for d, v in zip(days, values, strict=True)]

    def read(self, conn, sid, *, as_of, lag, source, start, as_of_ts, id_tiebreak):
        assert conn is self and lag is None and as_of_ts == NOW and as_of == NOW.date() and id_tiebreak and source
        self.asked.append((sid, source))
        return [observations.Observation(sid, d, v, at, source, row_id=i) for i, (d, v, at) in
                enumerate(self.data.get((sid, source), [])) if start <= d <= as_of and at <= as_of_ts]

    def execute(self, sql, params):
        assert "pull_status = 'SUCCESS'" in str(sql)
        self.ids = params["ids"]
        days = [d for d, _, _ in self.data["finra:short_volume:ACME", "FINRA_SHORT_VOLUME"]]
        return SimpleNamespace(fetchall=lambda: [(days[i], self.totals[i]) for i in reversed(self.ids)])  # in no set order


def _stock(store: Store, close, volume, source: str = "TIINGO", ticker: str = "ACME", **kw) -> None:
    store.put(f"YF:{ticker}:close", source, close, **kw)
    store.put(f"YF:{ticker}:volume", source, volume, **kw)


def _look(store: Store, instrument: str = "ACME", ticker: bool = True, coin: bool = False) -> V.Normal:
    return V.look(store, instrument, ticker=ticker, coin=coin, cutoff=NOW)


def test_the_middle_of_the_last_twenty_sessions_counts(monkeypatch) -> None:
    store = Store(monkeypatch)
    _stock(store, [50.0] * 30, [9e9] * 10 + [2e6] * 19 + [5e8])  # old days and one wild day do not move it
    got = _look(store)
    assert (got.dollars, got.shares, got.partial) == (1e8, 2e6, False)
    assert got.said == ("about $100 million a day, or 2 million shares at the last close (close times volume, from Tiingo prices; "
                        "the middle of 20 sessions to 2026-12-31)")


def test_a_split_in_the_window_does_not_bend_the_number(monkeypatch) -> None:
    store = Store(monkeypatch)
    _stock(store, [1000.0] * 15 + [100.0] * 5, [1e6] * 15 + [1e7] * 5)
    got = _look(store)
    assert got.dollars == 1e9 and got.shares is None and got.said.startswith("about $1 billion a day (close times")
    _stock(store, [50.0] * 29 + [0.6], [1e6] * 30)  # one wrong last price
    assert _look(store).dollars == 5e7 and _look(store).shares is None


def test_yahoo_stands_in_when_tiingo_is_old_and_the_two_are_never_mixed(monkeypatch) -> None:
    store = Store(monkeypatch)
    _stock(store, [50.0] * 30, [1e6] * 30, last=LAST - timedelta(days=12))
    _stock(store, [50.0] * 30, [3e6] * 30, source="yfinance")
    assert _look(store).shares == 3e6 and "from Yahoo prices, not checked as final;" in _look(store).said
    store = Store(monkeypatch)
    store.put("YF:ACME:close", "TIINGO", [50.0] * 30)
    store.put("YF:ACME:volume", "yfinance", [1e6] * 30)
    assert _look(store).said == "not known (no volume on record for the last weeks)"


@pytest.mark.parametrize(("n", "age", "said"), [
    (30, 12, "not known (the last volume on record is from 2026-12-19)"), (9, 0, "not known (only 9 days of volume on record)"),
    (0, 0, "not known (no volume on record for the last weeks)")])
def test_old_or_thin_data_is_not_known(monkeypatch, n: int, age: int, said: str) -> None:
    store = Store(monkeypatch)
    _stock(store, [50.0] * n, [1e6] * n, last=LAST - timedelta(days=age))
    assert _look(store) == V.Normal(said)


def test_a_day_stored_before_its_close_does_not_count(monkeypatch) -> None:
    store = Store(monkeypatch)
    _stock(store, [50.0] * 30, [1e6] * 30, hour=20)
    assert "not known" in _look(store).said


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -1.0])
def test_a_broken_value_is_left_out(monkeypatch, bad: float) -> None:
    store = Store(monkeypatch)
    _stock(store, [50.0] * 20, [1e6] * 10 + [bad] * 10)
    assert "not known" in _look(store).said or _look(store).shares == 1e6
    _stock(store, [50.0] * 10 + [0.0] * 10, [1e6] * 20)  # a price of zero is no price
    assert _look(store).said.startswith("not known (the last volume on record is from 2026-12-21)")


def test_another_company_under_the_same_letters_is_left_out(monkeypatch) -> None:
    store = Store(monkeypatch)
    _stock(store, [50.0] * 30, [1e6] * 30)
    monkeypatch.setattr(V, "is_foreign_tiingo_row", lambda sid, source, day: source == "TIINGO" and day > date(2026, 12, 5))
    assert "not known" in _look(store).said


def _finra(monkeypatch, totals) -> Store:
    store = Store(monkeypatch, totals=totals)
    store.put("finra:short_volume:ACME", "FINRA_SHORT_VOLUME", [1e5] * len(store.totals))
    return store


def test_off_exchange_trades_are_called_a_part_of_the_market(monkeypatch) -> None:
    store = _finra(monkeypatch, ["8e9"] * 9 + ["300000.4"] * 15)
    got = _look(store)
    assert got.dollars is None and got.shares == 300000.4 and got.partial and got.said == (
        "about 300,000 shares a day off the exchanges alone, from FINRA; the whole market trades more, how much is not known (the middle of "
        "20 sessions to 2026-12-31)")
    assert store.ids == list(range(24))


def test_the_last_day_is_the_last_day_with_a_total(monkeypatch) -> None:
    """Codex: twenty new rows of which only the oldest ten have a total were given as "to" the newest row's day."""
    bad = [None, "NaN", "Infinity", "-5", "n/a", ""]
    assert _look(_finra(monkeypatch, ["3e5"] * 14 + bad)).said == "not known (no volume on record for the last weeks)"  # 8 days old
    got = _look(_finra(monkeypatch, [*["3e5"] * 7, *bad, *["3e5"] * 7, None, "x"]))
    assert got.shares == 3e5 and got.said.endswith("(the middle of 14 sessions to 2026-12-29)")
    assert _look(_finra(monkeypatch, [None] * 11 + ["3e5"] * 9)).said == "not known (no volume on record for the last weeks)"
    # The fall after a reverse split is looked for on the last days that have a total.
    assert "reverse split" in _look(_finra(monkeypatch, ["2e7"] * 12 + ["1e6", None, None, "x"])).said


def test_a_class_of_shares_is_looked_up_as_the_feed_writes_it(monkeypatch) -> None:
    store = Store(monkeypatch)
    _stock(store, [500.0] * 20, [1e6] * 20, ticker="BRK-B")
    assert _look(store, "BRK.B").dollars == 5e8


def test_a_coin_is_never_read_from_a_share_with_the_same_letters(monkeypatch) -> None:
    store = Store(monkeypatch)
    _stock(store, [120.0] * 30, [8e5] * 30, ticker="SUI")
    store.put("hyperliquid.SUI.open_interest_usd", "hyperliquid", [1.3e7], last=NOW.date(), hour=1)
    got = _look(store, "SUI", coin=True)
    assert got == V.Normal("not known (no volume on record for the last weeks); positions open on Hyperliquid: $13 million on 2027-01-02", coin=True)
    assert not any(sid.startswith("YF:") for sid, _ in store.asked)
    assert _look(store, "SUI") == V.Normal("not known (this could be a coin or a share with the same letters)")


@pytest.mark.parametrize("name", ["Solana", "solana", "Solana (SOL)", "Solana tokens", "SOLANA"])
def test_a_coin_by_name_is_found(monkeypatch, name: str) -> None:
    store = Store(monkeypatch)
    store.put("binance.SOLUSDT.close", "binance", [200.0] * 30)
    store.put("binance.SOLUSDT.volume", "binance", [4e6] * 30)
    store.put("hyperliquid.SOL.open_interest_usd", "hyperliquid", [2.8e8], last=date(2026, 12, 25))  # too old to show
    got = _look(store, name, ticker=name == "SOLANA")
    assert got.dollars == 8e8 and got.shares is None and got.partial and "Hyperliquid" not in got.said
    assert got.said.startswith("about $800 million a day on Binance alone (close times volume); the whole market trades more")


def test_a_name_without_a_ticker_is_not_known(monkeypatch) -> None:
    store = Store(monkeypatch)
    assert _look(store, "Teucrium Commodity Trust", ticker=False).said == "not known (the source gives no ticker)" and not store.asked


@pytest.mark.parametrize(("totals", "known"), [
    ([2e7] * 16 + [1e6] * 4, False), ([2e7] * 16 + [1e6] * 3 + [9e6], False),
    ([2e7] * 19 + [1e6], False), ([2e7] * 16 + [5e6] * 4, False), ([2e7] * 19 + [9e6], True), ([1e6] * 16 + [2e7] * 4, True)])
def test_a_count_that_collapses_is_not_known(monkeypatch, totals: list, known: bool) -> None:
    """After a reverse split the old counts are too high. A half day or a jump leaves a count that is not too high."""
    got = _look(_finra(monkeypatch, map(str, totals)))
    assert (got.shares is not None) == known == ("FINRA" in got.said)


@pytest.mark.parametrize(("instrument", "words", "said"), [
    ("LTC", "the Sponsor will sell all of the LTC held by the Trust", "could be a coin"),
    ("ABC", "the Trust will sell its ABC tokens", "could be a coin"), ("ACME", "ACME, a bitcoin miner", "about $50 million"),
    ("DASH", "DASH is sold", "could be a coin"),
    *[("DASH", w, "about $50 million") for w in (
        "DoorDash (NASDAQ: DASH) shares pledged", "(NYSE American: DASH)", "(Nasdaq Global Select Market: DASH)", "(NasdaqGS: DASH)",
        'on the Nasdaq under the symbol "DASH"', "on the New York Stock Exchange under the ticker symbol DASH", "(OTCQB: DASH)")],
    *[("LTC", w, "could be a coin") for w in (
        "Shares of the Trust will cease trading on NYSE Arca and the Sponsor will sell all of the LTC held by the Trust",
        "its shares leave Cboe BZX and it will sell all LTC tokens", "the Nasdaq-listed trust will liquidate its LTC",
        "the trust, listed on NYSE Arca under the symbol GLTC, will sell its LTC", "Trust (NYSE Arca: GLTC) sells LTC",
        "Trust (NYSE Arca: GLTC, LTC)", "Trust (NYSE Arca: LTCN) sells LTC", "after the Nasdaq-100 fell, LTC", "the Nasdaq-listed trust sells: LTC",
        "the Trust pays all of us: LTC and cash")],
    *[("CCO", w, "may be abroad") for w in (
        "Cameco (TSX: CCO) joins", "Cameco (TSX: CCO) (NYSE: CCJ)", "(NYSE: CCJ, TSX: CCO)", "(TSX: CCO) removed from the Nasdaq-100",
        "(Toronto Stock Exchange: CCO)", "(TSX Venture Exchange: CCO)", "(London Stock Exchange: CCO)", "(Nasdaq Stockholm: CCO)",
        "(Nasdaq First North: CCO)", "(TSX-V: CCO)", "(Cboe Canada: CCO)", "(SIX: CCO)", "(tsx: CCO)", "(EPA:CCO)", "S&P/TSX Composite additions: CCO",
        "(Paris: CCO)", "(Borsa Italiana: CCO)", "Toronto-listed Cameco (CCO)", "Cameco (CCO), which is listed in Toronto", "CCO.TO joins",
        "Cameco, London listed, (CCO)", "(CCO.L)", "Listed on the Frankfurt exchange, CCO", "(NYSE: CCJ) and (Toronto: CCO)",
        "(TORONTO: CCO)", "(OTCQB: CCOFF) (FRANKFURT: CCO)", "(TORONTO STOCK EXCHANGE: CCO)", "TORONTO-LISTED CAMECO (CCO)",
        "Cameco (CCO) trades in Toronto", "Cameco shares trade on the Toronto exchange as CCO", "(Canada: CCO)", "(Deutsche B\u00f6rse: CCO)",
        "(CCO:CA)", "Additions in Paris: CCO", "listed on Borsa Italiana, Cameco (CCO)", "the London and Dublin exchanges (CCO)", "Acme (CCO) joins; its Toronto-listed rival Foo does not",
        "on the NYSE under the symbol CCJ and on the TSX under the symbol CCO")],
    *[("SHOP", w, "about $50 million") for w in (
        "(TSX: SHOP, NASDAQ: SHOP)", "(TSX and NYSE: SHOP)", "(NYSE and TSX: SHOP)", "(NYSE/TSX: SHOP)", "(New York Stock Exchange: SHOP)",
        "(TSX: SHOP.TO) (NYSE: SHOP)", "SHOP joins", "Index funds aim to buy SHOP", "Additions: SHOP", "Symbol: SHOP", "TICKER: SHOP",
        "(SIX: ASHOP) SHOP joins", "(Toronto: SHOP) (Nasdaq: SHOP)", "Toronto-listed Shopify (NYSE: SHOP)", "SHOP. To be added",
        "a dinner in Paris for SHOP", "SHOP.A shares", "(TORONTO: SHOP) (NASDAQ: SHOP)", "(ticker symbol: SHOP)", "(Common Stock: SHOP)",
        "(the Company, Class A: SHOP)", "(SHOP: a retailer)",
        "(NYSE Texas: SHOP)", "(NYSE and NYSE Texas: SHOP)", "(Nasdaq and Nasdaq Texas: SHOP)", "(Cboe BZX Exchange, Inc.: SHOP)",
        "(The Nasdaq Stock Market LLC: SHOP)", "(OTCMKTS: SHOP)", "(OTC Pink Marketplace: SHOP)", "(Pink Sheets: SHOP)", "(U.S.: SHOP)",
        "(Trading Symbols: SHOP, SHOPW)", "(tickers: SHOP)", "(common units: SHOP)", "(additions: SHOP; deletions: FOO)")]])
def test_letters_that_may_mean_something_else_are_not_known(monkeypatch, instrument: str, words: str, said: str) -> None:
    store = Store(monkeypatch)
    _stock(store, [50.0] * 30, [1e6] * 30, ticker=instrument)
    assert said in V.look(store, instrument, ticker=True, coin=False, cutoff=NOW, words=words).said


@pytest.mark.parametrize(("instrument", "kind", "words", "known"), [
    ("STX", "buyback", "Seagate buys back STX", True), ("DASH", "index_change", "DoorDash (DASH) joins the S&P 500", True),
    ("COIN", "index_change", "Coinbase, a cryptocurrency exchange, joins", True), ("STX", "liquidation", "Seagate", False),
    ("COIN", "margin", "a cryptocurrency exchange", False),
    ("LTC", "index_change", "the Crypto Index Fund will liquidate its LTC after the index removed it", False),
    ("LTC", "buyback", "the Foundation will buy back LTC tokens", False)])
def test_a_share_that_joins_an_index_is_not_taken_for_a_coin(monkeypatch, instrument: str, kind: str, words: str, known: bool) -> None:
    store = Store(monkeypatch)
    _stock(store, [50.0] * 30, [1e6] * 30, ticker=instrument)
    got = V.look(store, instrument, ticker=True, coin=False, cutoff=NOW, kind=kind, words=words)
    assert (got.dollars == 5e7) == known == ("a coin or a share" not in got.said)


def test_a_company_is_not_taken_for_its_coin(monkeypatch) -> None:
    assert _look(Store(monkeypatch), "Ripple", ticker=False).said == "not known (the source gives no ticker)"


def test_a_closing_fund_is_shown_as_its_own_shares(monkeypatch) -> None:
    store = Store(monkeypatch)
    _stock(store, [50.0] * 30, [1e6] * 30)
    got = V.look(store, "ACME", ticker=True, coin=False, cutoff=NOW, kind="liquidation")
    assert got.said.endswith("; if ACME is the closing fund itself, this is not trading in what it must sell") and got.dollars is None
    assert V.look(Store(monkeypatch), "ACME", ticker=True, coin=False, cutoff=NOW, kind="liquidation").said.endswith("last weeks)")


def test_days_count_only_when_whole_and_recent(monkeypatch) -> None:
    store = Store(monkeypatch)
    for part in ("close", "volume"):
        store.put(f"binance.SOLUSDT.{part}", "binance", [1e3] * 30, hour=23)  # stored before the day ended
    store.put("hyperliquid.SOL.open_interest_usd", "hyperliquid", [2.8e8], last=date(2026, 12, 30), hour=1)
    assert _look(store, "Solana", ticker=False) == V.Normal("not known (no volume on record for the last weeks)", coin=True)
    _stock(store, [50.0] * 30, [1e6] * 30, last=date(2026, 12, 26))
    assert "not known (the last volume on record is from 2026-12-26)" == _look(store).said
    _stock(store, [50.0] * 30, [1e6] * 30, last=date(2026, 12, 27))
    assert _look(store).shares == 1e6
    _stock(store, [50.0] * 9, [1e6] * 9)
    for part in ("close", "volume"):  # a year ago does not help a thin record
        store.data[f"YF:ACME:{part}", "TIINGO"][:0] = [(LAST - timedelta(days=n), 50.0, NOW - timedelta(days=1)) for n in range(390, 360, -1)]
    assert "only 9 days" in _look(store).said


@pytest.mark.parametrize(("size", "days"), [
    ("$1 billion", "about 2"), ("approximately US$250,000,000", "about 0.5"), ("$ 50 million", "about 0.1"), ("$250M", "about 0.5"),
    ("$1.5B", "about 3"), ("$2.5bn", "about 5"), ("$250-million", "about 0.5"), ("$250 mln", "about 0.5"), ("$5,000K", "about 0.01"),
    ("$1.2 trillion", "about 2,400"), ("$75 billion", "about 150"), ("$1,000", "less than 0.01"), ("$250 million of its common stock", "about 0.5"),
    ("5 million shares", "about 0.5"), ("2,500,000 common shares", "about 0.25"), ("25M shares of common stock", "about 2.5"), ("~$250 million", "about 0.5"),
    ("5 million shares of Class A common stock", "about 0.5"), ("$250 million of the Company\u2019s common stock.", "about 0.5"),
    *[(s, "") for s in (
        None, "", "C$250 million", "CAD $250 million", "€250 million", "250 million", "5%", "$250 million to $400 million", "two million shares",
        "$250 million principal amount", "$250 million of notes", "5% of its shares", "1,200 bitcoin", "$0", "up to $250 million",
        "at least $250 million", "more than 5 million shares", "$100 million per year", "$5 million a day", "$25.00 per share",
        "$250 million of preferred stock", "$250X", ".5 million shares", "$.5 billion", "$1,5 billion", "$2,5bn", "$12,34,567",
        "5 million American Depositary Shares")]])
def test_the_size_is_set_against_normal_trading_only_when_it_is_plain(size: str | None, days: str) -> None:
    assert V.against(size, "buyback", V.Normal("x", 5e8, 1e7)) == (days and f"the stated size is {days} normal days of trading")


@pytest.mark.parametrize(("kind", "given"), [("buyback", True), ("index_change", True), ("redemption", False),
                                             ("convertible", False), ("liquidation", False), ("spin_off", False)])
def test_only_an_amount_of_the_thing_that_trades_is_compared(kind: str, given: bool) -> None:
    assert bool(V.against("$500 million", kind, V.Normal("x", 1e8, 1e6))) == given


def test_dollars_of_a_margin_call_are_not_stock_that_trades() -> None:
    normal = V.Normal("x", 1e8, 1e6)
    assert V.against("$300 million", "margin", normal) == "" and "about 3 normal" in V.against("3 million shares", "margin", normal)


def test_part_of_the_market_is_named_and_unknown_gives_nothing() -> None:
    part = V.Normal("x", None, 1e6, True)
    assert V.against("12.4 million shares", "buyback", part) == (
        "the stated size is about 12 days of that part of the trading, and fewer of the whole market's")
    assert "is less than 0.01 days of that part" in V.against("5,000 shares", "buyback", part)
    assert V.against("$5 million", "buyback", part) == "" == V.against("$5 million", "buyback", V.Normal("x"))


@pytest.mark.parametrize(("x", "said"), [(3_268_925, "3.27 million"), (2.05e10, "20.5 billion"), (61_432.4, "61,400"), (0, "0"),
                                         (999_999_999, "1 billion"), (1.234e13, "12300 billion")])
def test_numbers_are_short(x: float, said: str) -> None:
    assert V.short(x) == said
