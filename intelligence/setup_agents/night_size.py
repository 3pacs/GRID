"""How much a closing fund has to sell, for the night research run.

The filing that says a fund will close does not say what it holds. The fund's last report does, and the SEC gives the
figures of every report for free. Only net assets are read: one number, in dollars, that nearly every fund reports. It is
what is left after debts, so a fund that borrowed has more to sell. It is as old as the report, so the line says the day it
was true and the day it was filed. What is missing, old or overtaken by a newer report is "not known".
"""

from __future__ import annotations

import math
import re
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from .night_volume import Normal, days_of, short

ET = ZoneInfo("America/New_York")
#: A fund reports every quarter, up to 45 days after its end, and the last quarter of its year up to 90 days after.
MAX_AGE_DAYS = 200
#: Before it starts, a fund reports the few dollars that it was set up with.
MIN_DOLLARS = 1e6
#: The SEC allows ten requests a second.
GAP_S = 0.2

Facts = Callable[[str], dict[str, Any] | None]


@dataclass(frozen=True)
class Size:
    """``said`` is for people and Opus. ``dollars`` is None when it is not known."""

    said: str
    dollars: float | None = None


def sec_facts(cik: str) -> dict[str, Any] | None:
    """All figures a company has reported; None when it has none. Raises when the SEC could not be read."""
    from ingestion.altdata import sec_xbrl_financials as sec

    time.sleep(GAP_S)
    got = sec._fetch_company_facts(cik)
    if got is None and cik not in sec._COMPANY_FACTS_NOT_FOUND:
        raise OSError("the SEC's figures could not be read")
    return got


def look(filer: str, cutoff: datetime, facts: Facts) -> Size:
    """The net assets of the company with the SEC number ``filer``, as last reported by ``cutoff``.

    The filer is not always the fund that closes, so the line names whose figure it is.
    """
    if not re.fullmatch(r"\d{1,10}", filer):
        return Size("not known (the source does not come from one filer)")
    body = facts(filer.zfill(10))
    today = cutoff.astimezone(ET).date()
    found, newest = [], date.min
    for tag, unit, r in _rows(body):
        try:
            at, filed, value, form = date.fromisoformat(r["end"]), date.fromisoformat(r["filed"]), float(r["val"]), str(r["form"])
        except (KeyError, TypeError, ValueError):
            continue
        if at <= filed <= today and math.isfinite(value) and re.fullmatch(r"10-[KQ][\w/]{0,4}", form):
            if not form.endswith("/A"):  # an amendment may hold a cover page and nothing else
                newest = max(newest, filed)
            if (tag, unit) == ("AssetsNet", "USD"):
                found.append((at, filed, value, form))
    if not found:
        return Size("not known (the SEC's figures give no net assets for the filer)")
    at, filed, value, form = max(found, key=lambda x: x[:2])
    # A report may repeat an old figure beside no new one, so what counts is when this period was first reported.
    if newest > min(x[1] for x in found if x[0] == at):
        return Size(f"not known (the filer's newest report, filed {newest}, gives no newer net assets than those of {at})")
    if (today - at).days > MAX_AGE_DAYS:
        return Size(f"not known (the last net assets on record are from {at})")
    if value < MIN_DOLLARS:
        return Size(f"not known (net assets were under $1 million on {at})")
    return Size(f"net assets, after debts, of {_name(body)}, which filed this: ${short(value)} on {at} ({form} filed {filed}), all its "
                "funds together; they can have changed since", value)


def _rows(body: Any) -> Iterator[tuple[str, str, Any]]:
    """Every figure in the SEC's answer, whatever shape the rest of it has."""
    def inside(x: Any) -> Iterable[tuple[str, Any]]:
        return x.items() if isinstance(x, dict) else ()

    for _, tags in inside(body.get("facts") if isinstance(body, dict) else None):
        for tag, got in inside(tags):
            for unit, rows in inside(got.get("units") if isinstance(got, dict) else None):
                for r in rows if isinstance(rows, list) else ():
                    yield tag, unit, r


def _name(body: dict[str, Any]) -> str:
    """The filer's name in the SEC's list, as plain words: it is outside text."""
    return " ".join(re.sub(r"[^\w .,&'-]", " ", str(body.get("entityName") or ""))[:80].split()) or "the company"


def against(size: Size, normal: Normal) -> str:
    """The fund in normal days of trading, for a coin. Trading in a closing fund's own shares says nothing about a sale."""
    if not (normal.coin and normal.dollars and size.dollars):
        return ""
    part = "days of the trading on record, which is only part of the market" if normal.partial else "normal days of trading"
    return f"if all of it is in this coin, that is {days_of(size.dollars / normal.dollars)} {part}"
