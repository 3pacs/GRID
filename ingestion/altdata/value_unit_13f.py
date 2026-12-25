"""Which unit one 13F filing reports ``<value>`` in: dollars or thousands.

The form asks for thousands of dollars in a filing made before 2023-01-03 and
for dollars since, whatever quarter it covers. Not every manager follows that,
and nothing on the cover page says which unit was used. So the date gives the
expected unit, and the filing's own value per share is a check on it: a book of
ordinary stocks states most lines at 1 or above in dollars, and below 1 in
thousands.

The check can only object. Value per share is not a price from somewhere else:
0.04 is a 4 cent stock in dollars and a $40 stock in thousands, however many
lines say it. When it contradicts the date, the unit is unsettled. The caller
then keeps the shares and stores no dollars, because a guess is wrong by 1,000
times. Settling such a filing takes evidence from outside it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable

# Fraction of lines under 1 a share. Between the two the lines say nothing.
_MOSTLY_BELOW_ONE = 0.65
_MOSTLY_ABOVE_ONE = 0.35


@dataclass(frozen=True)
class ValueUnit:
    """The unit of one filing's values and what it rests on.

    Attributes:
        multiplier: Whole USD per reported unit (1 or 1000), ``None`` when
            unsettled.
        basis: ``date_and_ratios`` (value per share is what the date's unit
            would give), ``date_only`` (it says nothing either way),
            ``contradicted`` (it speaks against the date) or ``no_date``.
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
    (``institutional_flows._13f_value_multiplier``), or ``None`` without a date.
    """
    ratios = [
        line["value"] / line["shares"]
        for line in lines
        if _is_share_line(line) and (line.get("shares") or 0) > 0 and (line.get("value") or 0) > 0
    ]
    below = sum(1 for ratio in ratios if ratio < 1) / len(ratios) if ratios else None
    if by_date not in (1, 1000):
        return ValueUnit(None, "no_date", len(ratios), below)
    if below is None or _MOSTLY_ABOVE_ONE < below < _MOSTLY_BELOW_ONE:
        return ValueUnit(by_date, "date_only", len(ratios), below)
    if (below >= _MOSTLY_BELOW_ONE) == (by_date == 1000):
        return ValueUnit(by_date, "date_and_ratios", len(ratios), below)
    return ValueUnit(None, "contradicted", len(ratios), below)


def in_dollars(lines: Iterable[dict[str, Any]], unit: ValueUnit) -> list[dict[str, Any]]:
    """Copies of ``lines`` with ``value`` in whole USD.

    With an unsettled unit ``value`` is ``None`` and the number the filing
    states is kept as ``reported_value``.
    """
    if unit.multiplier is None:
        return [{**line, "value": None, "reported_value": line.get("value")} for line in lines]
    return [
        {**line, "value": None if line.get("value") is None else line["value"] * unit.multiplier}
        for line in lines
    ]
