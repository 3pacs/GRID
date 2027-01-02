"""How much an instrument normally trades in a day, from prices GRID already stores, for the night research run.

A forced trade matters only against normal trading, so code measures it before Opus judges:

* **stocks and funds** -- close times volume of the last 20 sessions (``YF:<ticker>``, Tiingo first, then Yahoo). The
  middle day counts, so one wild day does not.
* **stocks those feeds do not carry** -- FINRA's daily count of trades made off the exchanges. That is only part of the
  market, so it is given as "at least".
* **coins** -- volume on Binance where it is stored, and the positions open on Hyperliquid.

What is missing, old or could be two different things is "not known", with the reason. Nothing is estimated. Only what
GRID had received by the cutoff counts.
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
#: Markets abroad by name. A name that is not here is still seen when it stands right before the ticker: "(SIX: ROG)".
_ABROAD = re.compile(
    r"\b(?:(?i:Nasdaq) (?:Stockholm|Helsinki|Copenhagen|Iceland|Nordic|Baltic|Dubai|First North)|(?i:Cboe) (?:Canada|Europe|Australia)|(?i:TSXV?)|"
    r"CSE|LSE|AIM|ASX|HKEX|SEHK|NSE|BSE|SGX|JSE|KRX|TSE|Euronext|Xetra|(?:Toronto|London|Canadian|Australian|Tokyo|Korea|Hong Kong|"
    r"Singapore|Johannesburg|Frankfurt|Swiss|Bombay|TSX Venture)(?: Stock| Securities)? Exchange)\b")
_US = r"(?i:\b(?:NYSE|New York Stock Exchange|Nasdaq|Cboe|AMEX|BATS|OTC|(?-i:US))(?:[ -]?(?:American|Arca|MKT|BZX|GS|GM|CM|QB|QX|Pink|Global|Select|Capital|Stock|Markets?|Exchange))*)"
_QUOTE = r"\s?[\"'\u201c\u2018]?$"
#: A US exchange that is attached to the ticker after it: "NYSE: ", "NYSE and TSX: ", "on the NYSE under the symbol ".
_US_BEFORE = re.compile(rf"{_US}(?:\s?(?:,|/|&|and)\s?(?:the )?[A-Z]{{2,5}})*\s?:{_QUOTE}|{_US},? (?:under|with) the (?:ticker )?(?:symbol|ticker):?{_QUOTE}")
_OTHER_BEFORE = re.compile(rf"\b(?!SYMBOL|TICKER)[A-Z]{{2,6}}\s?:{_QUOTE}")
#: A day, or the last three, this far below the middle day is what a reverse split does to a count of shares.
DROP = 2.5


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
        return Normal("not known (the source gives the ticker on an exchange abroad)")
    signs = (instrument in COIN_SYMBOLS) + bool(_COIN_WORDS.search(words))
    # What is bought back or joins an index is nearly always a share (DoorDash is DASH), so there it takes both signs.
    if listed != "us" and signs > (kind in ("buyback", "index_change")):
        return Normal("not known (this could be a coin or a share with the same letters)")
    got = _stock(conn, instrument.replace(".", "-"), cutoff)
    if kind == "liquidation" and not got.said.startswith("not known"):
        got = Normal(f"{got.said}; if {instrument} is the closing fund itself, this is not trading in what it must sell")
    return got


def _listed(instrument: str, words: str) -> str:
    """Where the source says this ticker trades: "us", "abroad", or nothing when it does not say.

    Only an exchange attached to the ticker makes it American: a company can have another ticker at home, and a closing
    trust names the exchange its own shares leave.
    """
    before = [words[max(0, m.start() - 80):m.start()] for m in re.finditer(re.escape(instrument) + r"(?!\w)", words)]
    if any(_US_BEFORE.search(b) for b in before):
        return "us"
    return "abroad" if _ABROAD.search(words) or any(_OTHER_BEFORE.search(b) for b in before) else ""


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
    for source in ("TIINGO", "yfinance"):
        got = _traded(conn, f"YF:{ticker}", ":", source, cutoff, after_close)
        if not isinstance(got, str):
            dollars, shares, last, n = got
            units = f", {short(shares)} shares" if shares else ""
            return Normal(f"about ${short(dollars)} a day{units} (the middle of {n} sessions to {last})",
                          dollars, shares)
        why = got if not why or "no volume" in why else why
    short_sales = _days(conn, f"finra:short_volume:{ticker}", "FINRA_SHORT_VOLUME", cutoff, after_close)
    days = sorted(short_sales)[-SESSIONS:]
    if _problem(days, cutoff):
        return Normal(f"not known ({why})")
    totals = _finra_totals(conn, [short_sales[d].row_id for d in days])
    if len(totals) < MIN_SESSIONS:
        return Normal(f"not known ({why})")
    shares = statistics.median(totals)
    if min(totals[-1], statistics.median(totals[-3:])) < shares / DROP:
        return Normal("not known (the count of shares fell sharply in the last days, as after a reverse split)")
    return Normal(f"at least {short(shares)} shares a day (only trades made off the exchanges are on record; the middle of "
                  f"{len(totals)} sessions to {days[-1]})", None, shares, True)


def _finra_totals(conn: Any, row_ids: list[int | None]) -> list[float]:
    """By day, all shares in FINRA's file, not only the short sales: that number is stored beside the value of the same rows."""
    rows = conn.execute(
        text("SELECT raw_payload ->> 'total_volume' FROM raw_series WHERE id = ANY(:ids) AND pull_status = 'SUCCESS' "
             "ORDER BY obs_date"),
        {"ids": [i for i in row_ids if i is not None]}).fetchall()
    return [v for r in rows if r[0] is not None and math.isfinite(v := float(r[0])) and v >= 0]


def _coin(conn: Any, coin: str, cutoff: datetime) -> Normal:
    got = _traded(conn, f"binance.{coin}USDT", ".", "binance", cutoff, timedelta(days=1))
    dollars = None
    if isinstance(got, str):
        said = f"not known ({got})"
    else:
        dollars, _, last, n = got
        said = f"at least ${short(dollars)} a day (Binance alone; other exchanges trade more; the middle of {n} days to {last})"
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
    return f"the stated size is {'at most' if normal.partial or days < 0.01 else 'about'} {days_of(days)} normal days of trading"


def days_of(days: float) -> str:
    return f"{days:,.0f}" if days >= 10 else f"{days:.2g}" if days >= 0.01 else "0.01"
