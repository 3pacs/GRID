"""How much an instrument normally trades in a day, from prices GRID already stores, for the night research run.

A forced trade matters only against normal trading, so code measures it before Opus judges:

* **stocks and funds** -- close times volume of the last 20 sessions (``YF:<ticker>``, Tiingo first, then Yahoo). The
  middle day counts, so one wild day does not.
* **stocks those feeds do not carry** -- FINRA's daily count of trades made off the exchanges. That is only part of the
  market, and the line says so.
* **coins** -- volume on Binance where it is stored, also only part of the market, and the positions open on Hyperliquid.

Every number is an estimate for research: close times volume is not the money that changed hands, and a stored price may
not be final. What is missing, old or could be two different things is "not known", with the reason. Only what GRID had
received by the cutoff counts.
"""

from __future__ import annotations

import math
import re
import statistics
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import text

from ingestion.altdata.hyperliquid_puller import HL_COINS
from store import observations
from tiingo_symbol_contract import is_foreign_tiingo_row

SESSIONS = 20
MIN_SESSIONS = 10
LOOKBACK_DAYS = 45
#: The newest day may be this old: a long weekend and a feed that is a day late.
MAX_AGE_DAYS = 6
#: How a filing names a coin. A bare symbol is not here: BTC, ETH, SUI and others are also the tickers of shares.
COIN_NAMES = {"bitcoin": "BTC", "ether": "ETH", "ethereum": "ETH", "solana": "SOL", "dogecoin": "DOGE",
              "avalanche": "AVAX", "chainlink": "LINK", "arbitrum": "ARB", "aptos": "APT", "celestia": "TIA",
              "injective": "INJ"}
#: More coins whose letters are, or could be, the ticker of a share: LTC is also LTC Properties.
COIN_SYMBOLS = frozenset(HL_COINS) | frozenset("""ADA ALGO ATOM BAT BCH BNB BONK DASH DOT ENA ETC FIL GRT HBAR HYPE ICP LDO LTC
MANA MATIC NEAR PEPE POL SHIB STX TAO TON TRX UNI USDC USDT WLD XLM XMR XTZ ZEC""".split())
_COIN_WORDS = re.compile(r"(?i)\b(?:coins?|tokens?|crypto\w*|blockchain|digital assets?)\b")
_PLACE = (r"(?i:Toronto|TSX Venture|Canadian|London|Dublin|Paris|Amsterdam|Brussels|Lisbon|Madrid|Milan|Borsa Italiana|Frankfurt|"
          r"Swiss|Zurich|Vienna|Warsaw|Stockholm|Oslo|Copenhagen|Helsinki|Johannesburg|Tel Aviv|Tokyo|Korea|Seoul|Taiwan|"
          r"Shanghai|Shenzhen|Hong Kong|Singapore|Bombay|Mumbai|Australian|Sydney|Mexican|Sao Paulo)")
#: Markets abroad by name. A name that is not here is still seen when it stands right before the ticker: "(SIX: ROG)".
_ABROAD = re.compile(
    r"\b(?:(?i:Nasdaq) (?:Stockholm|Helsinki|Copenhagen|Iceland|Nordic|Baltic|Dubai|First North)|(?i:Cboe) (?:Canada|Europe|Australia)|(?i:TSXV?)|"
    r"CSE|LSE|AIM|ASX|HKEX|SEHK|NSE|BSE|SGX|JSE|KRX|TSE|Euronext|Xetra|"
    rf"{_PLACE}(?i:(?: Stock| Securities)? Exchanges?|[ -]listed)|(?i:(?:listed|trad(?:es?|ed|ing)) (?:on|in) (?:the )?){_PLACE})\b")
#: The ending that price feeds give a ticker abroad: "CCO.TO", "CCO:CA".
_ABROAD_AFTER = re.compile(r"(?::CA|\.(?:TO|V|NE|CN|L|IR|PA|AS|BR|LS|MC|MI|DE|F|SW|VI|WA|ST|OL|CO|HE|JO|TA|T|KS|KQ|TW|SS|SZ|HK|SI|BO|NS|AX|MX|SA))\b")
_US = r"(?i:\b(?:NYSE|New York Stock Exchange|Nasdaq|Cboe|AMEX|BATS|OTC|Pink Sheets|(?-i:US|U\.S\.))(?:[ -]?(?:American|Arca|Texas|MKTS?|Marketplace|BZX|GS|GM|CM|QB|QX|Pink|Global|Select|Capital|Stock|Markets?|Exchange))*(?:,? (?:Inc\.?|LLC))?)"
_QUOTE = r"\s?[\"'\u201c\u2018]?$"
#: A US exchange that is attached to the ticker after it: "NYSE: ", "NYSE and TSX: ", "on the NYSE under the symbol ".
_US_BEFORE = re.compile(rf"{_US}(?:\s?(?:,|/|&|and)\s?(?:the )?[A-Z]{{2,5}})*\s?:{_QUOTE}|{_US},? (?:under|with) the (?:ticker )?(?:symbol|ticker):?{_QUOTE}")
#: Any other market before the ticker, known here or not: "TSX: ", "Paris: ", "(Deutsche B\u00f6rse: ".
_OTHER_BEFORE = re.compile(rf"(?:\b(?:(?!SYMBOL|TICKER)[A-Z]{{2,6}}|{_PLACE})|\((?!(?i:[^():]*\b(?:symbols?|tickers?|common stock|shares|units|class|additions?|deletions?)\b))[^():]{{2,40}})\s?:{_QUOTE}")
#: A day, or the last three, this far below the middle day is what a reverse split does to a count of shares.
DROP = 2.5
FEEDS = {"TIINGO": "Tiingo prices", "yfinance": "Yahoo prices, not checked as final"}


@dataclass(frozen=True)
class Normal:
    """Normal trading in a day. ``said`` is for people and Opus; the numbers are None when they are not known."""

    said: str
    dollars: float | None = None
    shares: float | None = None
    #: The numbers cover only part of the market, so normal trading is larger.
    partial: bool = False
    coin: bool = False


def look(conn: Any, instrument: str, *, ticker: bool, coin: bool, cutoff: datetime, words: str = "", kind: str = "") -> Normal:
    """Normal trading in ``instrument``: a ``ticker`` of a share, a symbol that is surely a ``coin``, or a name.

    ``words`` is what the source says around it, and ``kind`` the kind of forced trade.
    """
    name = re.sub(r"\s+(?:\((?:btc|eth|sol|doge|xrp)\)|tokens?|coins?)$", "", instrument.strip().casefold())
    if coin or name in COIN_NAMES:
        return _coin(conn, instrument if coin else COIN_NAMES[name], cutoff)
    if not ticker:
        return Normal("not known (the source gives no ticker)")
    listed = _listed(instrument, words)
    if listed == "abroad":
        return Normal("not known (the source names a market that may be abroad, and no US exchange right before the ticker)")
    signs = (instrument in COIN_SYMBOLS) + bool(_COIN_WORDS.search(words))
    # What is bought back or joins an index is nearly always a share (DoorDash is DASH), so there it takes both signs.
    if listed != "us" and signs > (kind in ("buyback", "index_change")):
        return Normal("not known (this could be a coin or a share with the same letters)")
    got = _stock(conn, instrument.replace(".", "-"), cutoff)
    if kind == "liquidation" and not got.said.startswith("not known"):
        got = Normal(f"{got.said}; if {instrument} is the closing fund itself, this is not trading in what it must sell")
    return got


def _listed(instrument: str, words: str) -> str:
    """Where the source says this ticker trades: "us", "abroad" when it may be, or nothing when it does not say.

    Only an exchange attached to the ticker makes it American: a company can have another ticker at home, and a closing
    trust names the exchange its own shares leave.
    """
    found = list(re.finditer(re.escape(instrument) + r"(?!\w)", words))
    before = [words[max(0, m.start() - 80):m.start()] for m in found]
    if any(_US_BEFORE.search(b) for b in before):
        return "us"
    abroad = _ABROAD.search(words) or any(_OTHER_BEFORE.search(b) for b in before) or any(_ABROAD_AFTER.match(words, m.end()) for m in found)
    return "abroad" if abroad else ""


def _days(conn: Any, series_id: str, source: str, cutoff: datetime, whole_from: timedelta) -> dict[date, observations.Observation]:
    """Full days only: a day's value counts if it was stored at least ``whole_from`` after that day began."""
    today = cutoff.astimezone(UTC).date()
    out = {}
    for o in observations.read_window_known_at(conn, series_id, as_of=today, lag=None, source=source, as_of_ts=cutoff,
                                               start=today - timedelta(days=LOOKBACK_DAYS), id_tiebreak=True):
        if is_foreign_tiingo_row(series_id, source, o.obs_date):  # another company's prices under the same letters
            continue
        stored = o.pull_timestamp if o.pull_timestamp.tzinfo else o.pull_timestamp.replace(tzinfo=UTC)
        if stored >= datetime.combine(o.obs_date, time(), UTC) + whole_from and math.isfinite(o.value) and o.value >= 0:
            out[o.obs_date] = o
    return out


def _problem(days: Iterable[date], cutoff: datetime) -> str:
    """Why these days cannot stand for normal trading, or nothing."""
    days = sorted(days)
    if not days:
        return "no volume on record for the last weeks"
    if (cutoff.astimezone(UTC).date() - days[-1]).days > MAX_AGE_DAYS:
        return f"the last volume on record is from {days[-1]}"
    return f"only {len(days)} days of volume on record" if len(days) < MIN_SESSIONS else ""


def _traded(conn: Any, prefix: str, sep: str, source: str, cutoff: datetime, whole_from: timedelta) -> tuple[Any, ...] | str:
    """Middle dollars a day, units at the last close, the last day and how many days; or why not.

    The units are None when the last close is far from the others: after a split, or a wrong price.
    """
    volume = _days(conn, f"{prefix}{sep}volume", source, cutoff, whole_from)
    close = _days(conn, f"{prefix}{sep}close", source, cutoff, whole_from)
    days = sorted(d for d in volume if d in close and close[d].value > 0)[-SESSIONS:]
    if problem := _problem(days, cutoff):
        return problem
    # Price times volume is the same before and after a split; a count of shares is not, so it comes from the dollars.
    dollars = statistics.median(volume[d].value * close[d].value for d in days)
    last, usual = close[days[-1]].value, statistics.median(close[d].value for d in days)
    return dollars, dollars / last if usual / 3 < last < usual * 3 else None, days[-1], len(days)


def _stock(conn: Any, ticker: str, cutoff: datetime) -> Normal:
    after_close = timedelta(hours=21)
    why = ""
    for source, feed in FEEDS.items():
        got = _traded(conn, f"YF:{ticker}", ":", source, cutoff, after_close)
        if not isinstance(got, str):
            dollars, shares, last, n = got
            units = f", or {short(shares)} shares at the last close" if shares else ""
            return Normal(f"about ${short(dollars)} a day{units} (close times volume, from {feed}; the middle of {n} sessions "
                          f"to {last})", dollars, shares)
        why = got if not why or "no volume" in why else why
    short_sales = _days(conn, f"finra:short_volume:{ticker}", "FINRA_SHORT_VOLUME", cutoff, after_close)
    by_day = _finra_totals(conn, [o.row_id for o in short_sales.values()]) if short_sales else {}
    days = sorted(by_day)[-SESSIONS:]
    if _problem(days, cutoff):
        return Normal(f"not known ({why})")
    totals = [by_day[d] for d in days]
    shares = statistics.median(totals)
    if min(totals[-1], statistics.median(totals[-3:])) < shares / DROP:
        return Normal("not known (the count of shares fell sharply in the last days, as after a reverse split)")
    return Normal(f"about {short(shares)} shares a day off the exchanges alone, from FINRA; the whole market trades more, how much is "
                  f"not known (the middle of {len(days)} sessions to {days[-1]})", None, shares, True)


def _finra_totals(conn: Any, row_ids: list[int | None]) -> dict[date, float]:
    """For each day with a usable number, all shares in FINRA's file, not only the short sales: that number is stored beside the value of the same rows."""
    rows = conn.execute(
        text("SELECT obs_date, raw_payload ->> 'total_volume' FROM raw_series WHERE id = ANY(:ids) AND pull_status = 'SUCCESS'"),
        {"ids": [i for i in row_ids if i is not None]}).fetchall()
    out = {}
    for day, total in rows:
        try:
            value = float(total)
        except (TypeError, ValueError):
            continue
        if math.isfinite(value) and value >= 0:
            out[day] = value
    return out


def _coin(conn: Any, coin: str, cutoff: datetime) -> Normal:
    got = _traded(conn, f"binance.{coin}USDT", ".", "binance", cutoff, timedelta(days=1))
    dollars = None
    if isinstance(got, str):
        said = f"not known ({got})"
    else:
        dollars, _, last, n = got
        said = (f"about ${short(dollars)} a day on Binance alone (close times volume); the whole market trades more, how much is not known "
                f"(the middle of {n} days to {last})")
    held = _days(conn, f"hyperliquid.{coin}.open_interest_usd", "hyperliquid", cutoff, timedelta())
    if held and (cutoff.astimezone(UTC).date() - max(held)).days <= 2:
        said += f"; positions open on Hyperliquid: ${short(held[max(held)].value)} on {max(held)}"
    return Normal(said, dollars, None, dollars is not None, True)


def short(x: float) -> str:
    """Two or three figures are enough: 3.27 million."""
    x = float(f"{x:.3g}")
    for size, word in ((1e9, " billion"), (1e6, " million")):
        if x >= size:
            return f"{x / size:g}{word}"
    return f"{x:,.0f}"


_SCALES = {"": 0, "k": 3, "thousand": 3, "m": 6, "mm": 6, "mn": 6, "mln": 6, "million": 6, "b": 9, "bn": 9, "billion": 9,
           "tn": 12, "trillion": 12}
_AMOUNT = r"(?P<n>(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)(?:[\s-]?(?P<scale>thousand|million|billion|trillion|mln|mm|mn|bn|tn|[kmb]))?"
_ABOUT = r"(?:(?:about|approximately|approx\.?|around|roughly|(?:an )?aggregate of|(?:a )?total of)\s+|~\s?)?"
_STOCK = r"(?:(?:its|our|the company's|outstanding|class a|common|ordinary)\s+)*(?:stock|shares)"
#: The whole size must read like one of these. "Up to", "a year", "per share", another currency or a debt does not.
_PLAIN = [re.compile(x, re.I) for x in (
    rf"{_ABOUT}(?P<dollars>(?:US)?\$)\s?{_AMOUNT}(?:\s+(?:(?:of|in|worth of)\s+)?{_STOCK})?",
    rf"{_ABOUT}{_AMOUNT}\s+{_STOCK}(?:\s+of\s+{_STOCK})?")]
#: Where the size is an amount of the very thing that trades. A debt, a closing fund's assets and a spun-off business are not.
SIZED_KINDS = frozenset({"buyback", "index_change", "margin"})


def against(size: str | None, kind: str, normal: Normal) -> str:
    """The stated size in normal days of trading, or nothing when it is not one plain amount of that instrument."""
    size = re.sub(r"\s+", " ", size or "").replace("\u2019", "'").strip().rstrip(".")
    f = next((m for p in _PLAIN if (m := p.fullmatch(size))), None)
    if f is None or kind not in SIZED_KINDS:
        return ""
    if kind == "margin" and "dollars" in f.groupdict():  # a loan, or the price of an option: not stock that trades
        return ""
    amount = float(Decimal(f["n"].replace(",", "")).scaleb(_SCALES[(f["scale"] or "").casefold()]))
    usual = normal.dollars if "dollars" in f.groupdict() else normal.shares
    if not usual or not amount:
        return ""
    days = amount / usual
    if normal.partial:
        return f"the stated size is {days_of(days)} days of that part of the trading, and fewer of the whole market's"
    return f"the stated size is {days_of(days)} normal days of trading"


def days_of(days: float) -> str:
    return f"about {days:,.0f}" if days >= 10 else f"about {days:.2g}" if days >= 0.01 else "less than 0.01"
