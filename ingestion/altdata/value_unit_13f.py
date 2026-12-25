"""Which unit one 13F filing reports ``<value>`` in: dollars or thousands.

The form asks for thousands of dollars in a filing made before 2023-01-03 and
for dollars since. The date alone is not enough. Some managers still report
thousands, a few old filings already report dollars, and nothing on the cover
page says which. The filing itself does: value divided by shares is the price
of the holding, and almost no holding is worth under $1 or over $1,000. So most
lines below 1 means thousands, and most lines at 1 or above means dollars.

A filing too small to outvote its date is left without a unit. The caller then
stores the shares and no value, because a guess here is wrong by 1,000 times.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable

# Fraction of lines under 1 a share. Between the two the lines do not agree.
_MOSTLY_BELOW_ONE = 0.65
_MOSTLY_ABOVE_ONE = 0.35
# Lines needed before the prices overrule the filing date.
_MIN_LINES_TO_OVERRULE = 10


@dataclass(frozen=True)
class ValueUnit:
    """The unit of one filing's values and what it rests on.

    Attributes:
        multiplier: Whole USD per reported unit (1 or 1000), ``None`` when the
            filing does not settle it.
        basis: ``date_and_prices`` (they agree), ``date`` (no price evidence),
            ``prices`` (they overrule the date, or no date was given) or
            ``unsettled``.
        priced_lines: Share lines with both a share count and a value.
        below_one: Fraction of those under 1 a share, ``None`` without any.
    """

    multiplier: int | None
    basis: str
    priced_lines: int
    below_one: float | None


def _is_share_line(line: dict[str, Any]) -> bool:
    """Not an option and not a bond, whose principal is not a share count."""
    return not line.get("put_call") and str(line.get("share_type") or "SH").strip().upper() in ("SH", "SHARES")


def settle_value_unit(lines: Iterable[dict[str, Any]], by_date: int | None) -> ValueUnit:
    """The unit of a filing whose ``lines`` carry ``shares`` and the ``value`` as reported.

    ``by_date`` is the multiplier the filing date gives
    (``institutional_flows._13f_value_multiplier``), or ``None`` without one.
    """
    prices = [
        line["value"] / line["shares"]
        for line in lines
        if _is_share_line(line) and (line.get("shares") or 0) > 0 and (line.get("value") or 0) > 0
    ]
    count = len(prices)
    if not count:
        return ValueUnit(by_date, "date" if by_date else "unsettled", 0, None)
    below = sum(1 for price in prices if price < 1) / count

    by_prices = 1000 if below >= _MOSTLY_BELOW_ONE else 1 if below <= _MOSTLY_ABOVE_ONE else None
    if by_prices is None:
        # Cheap stocks and warrants can do this to a filing in dollars. In
        # thousands it would take a book half full of $1,000 stocks.
        return ValueUnit(1, "date_and_prices", count, below) if by_date == 1 else ValueUnit(None, "unsettled", count, below)
    if by_prices == by_date:
        return ValueUnit(by_date, "date_and_prices", count, below)
    if count >= _MIN_LINES_TO_OVERRULE:
        return ValueUnit(by_prices, "prices", count, below)
    return ValueUnit(None, "unsettled", count, below)


def in_dollars(lines: Iterable[dict[str, Any]], unit: ValueUnit) -> list[dict[str, Any]]:
    """Copies of ``lines`` with ``value`` in whole USD, or ``None`` when the unit is unsettled."""
    return [
        {**line, "value": None if unit.multiplier is None or line.get("value") is None
         else line["value"] * unit.multiplier}
        for line in lines
    ]
