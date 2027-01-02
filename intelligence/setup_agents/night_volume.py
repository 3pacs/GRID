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
COIN_NAMES = {"bitcoin": "BTC", "ether": "ETH", "ethereum": "ETH", "solana": "SOL", "dogecoin": "DOGE", "ripple": "XRP",
              "avalanche": "AVAX", "chainlink": "LINK", "arbitrum": "ARB", "aptos": "APT", "celestia": "TIA",
              "injective": "INJ"}


@dataclass(frozen=True)
class Normal:
    """Normal trading in a day. ``said`` is for people and Opus; the numbers are None when they are not known."""

    said: str
    dollars: float | None = None
    shares: float | None = None
    #: The numbers cover only part of the market, so normal trading is larger.
    partial: bool = False


def look(conn: Any, instrument: str, *, ticker: bool, coin: bool, cutoff: datetime) -> Normal:
    """Normal trading in ``instrument``: a ``ticker`` of a share, a symbol that is surely a ``coin``, or a name."""
    name = re.sub(r"\s+(?:\((?:btc|eth|sol|doge|xrp)\)|tokens?|coins?)$", "", instrument.strip().casefold())
    if coin or name in COIN_NAMES:
        return _coin(conn, instrument if coin else COIN_NAMES[name], cutoff)
    if not ticker:
        return Normal("not known (the source gives no ticker)")
    if instrument in HL_COINS:
        return Normal("not known (this could be a coin or a share with the same letters)")
    return _stock(conn, instrument.replace(".", "-"), cutoff)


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
    """Middle dollars a day, units at the last close, the last day and how many days; or why not."""
    volume = _days(conn, f"{prefix}{sep}volume", source, cutoff, whole_from)
    close = _days(conn, f"{prefix}{sep}close", source, cutoff, whole_from)
    days = sorted(d for d in volume if d in close and close[d].value > 0)[-SESSIONS:]
    if problem := _problem(days, cutoff):
        return problem
    # Price times volume is the same before and after a split; a count of shares is not, so it comes from the dollars.
    dollars = statistics.median(volume[d].value * close[d].value for d in days)
    return dollars, dollars / close[days[-1]].value, days[-1], len(days)


def _stock(conn: Any, ticker: str, cutoff: datetime) -> Normal:
    after_close = timedelta(hours=21)
    why = ""
    for source in ("TIINGO", "yfinance"):
        got = _traded(conn, f"YF:{ticker}", ":", source, cutoff, after_close)
        if not isinstance(got, str):
            dollars, shares, last, n = got
            return Normal(f"about ${short(dollars)} a day, {short(shares)} shares (the middle of {n} sessions to {last})",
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
    return Normal(f"at least {short(shares)} shares a day (only trades made off the exchanges are on record; the middle of "
                  f"{len(totals)} sessions to {days[-1]})", None, shares, True)


def _finra_totals(conn: Any, row_ids: list[int | None]) -> list[float]:
    """All shares in FINRA's file, not only the short sales: that number is stored beside the value of the same rows."""
    rows = conn.execute(
        text("SELECT raw_payload ->> 'total_volume' FROM raw_series WHERE id = ANY(:ids) AND pull_status = 'SUCCESS'"),
        {"ids": [i for i in row_ids if i is not None]}).fetchall()
    return [v for r in rows if r[0] is not None and math.isfinite(v := float(r[0])) and v >= 0]


def _coin(conn: Any, coin: str, cutoff: datetime) -> Normal:
    got = _traded(conn, f"binance.{coin}USDT", ".", "binance", cutoff, timedelta(days=1))
    dollars = coins = None
    if isinstance(got, str):
        said = f"not known ({got})"
    else:
        dollars, coins, last, n = got
        said = (f"at least ${short(dollars)} a day, {short(coins)} coins (Binance alone; other exchanges trade more; the middle "
                f"of {n} days to {last})")
    held = _days(conn, f"hyperliquid.{coin}.open_interest_usd", "hyperliquid", cutoff, timedelta())
    if held and (cutoff.astimezone(UTC).date() - max(held)).days <= 2:
        said += f"; positions open on Hyperliquid: ${short(held[max(held)].value)} on {max(held)}"
    return Normal(said, dollars, coins, dollars is not None)


def short(x: float) -> str:
    """Two or three figures are enough: 3.27 million."""
    x = float(f"{x:.3g}")
    for size, word in ((1e9, " billion"), (1e6, " million")):
        if x >= size:
            return f"{x / size:g}{word}"
    return f"{x:,.0f}"


_FIGURE = re.compile(r"(?P<dollar>(?<![A-Za-z])(?:US)?\$\s?)?(?P<n>\d[\d,]*(?:\.\d+)?)(?:\s*(?P<scale>thousand|million|billion))?"
                     r"(?P<shares>\s+(?:[a-z]+\s+){0,2}shares\b)?", re.I)


def against(size: str | None, normal: Normal) -> str:
    """The stated size in normal days of trading. Nothing unless the size is one plain amount of dollars or shares.

    The amount of a debt is not an amount of shares that trades, so it is not compared.
    """
    found = list(_FIGURE.finditer(size or ""))
    if len(found) != 1 or re.search(
            r"(?i)[€£¥%]|per ?cent|principal|\b(?:notes?|bonds?|debentures?|loans?|credit)\b", size or ""):
        return ""
    f = found[0]
    amount = float(Decimal(f["n"].replace(",", "")) * {"thousand": 10**3, "million": 10**6, "billion": 10**9}.get(
        (f["scale"] or "").casefold(), 1))
    usual = normal.dollars if f["dollar"] else normal.shares if f["shares"] else None
    if not usual or not amount:
        return ""
    return f"the stated size is {'at most ' if normal.partial else 'about '}{amount / usual:.2g} normal days of trading"
