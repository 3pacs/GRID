"""The unit of a 13F filing's values comes from its date and its own prices."""

from __future__ import annotations

import pytest

from ingestion.altdata.value_unit_13f import in_dollars, settle_value_unit


def _lines(*prices: float, **extra) -> list[dict]:
    return [{"shares": 1_000, "value": 1_000 * p, **extra} for p in prices]


CHEAP, NORMAL = [0.03] * 12, [30.0] * 12


@pytest.mark.parametrize(("lines", "by_date", "multiplier", "basis"), [
    (_lines(*NORMAL), 1, 1, "date_and_prices"),
    (_lines(*CHEAP), 1000, 1000, "date_and_prices"),
    (_lines(*CHEAP), 1, 1000, "prices"),                      # still reports thousands
    (_lines(*NORMAL), 1000, 1, "prices"),                     # already reported dollars
    (_lines(*CHEAP[:9]), 1, None, "unsettled"),               # too few to overrule the date
    (_lines(600.0), 1000, None, "unsettled"),                 # one $600,000 stock, or dollars
    (_lines(600.0), 1, 1, "date_and_prices"),
    (_lines(*CHEAP[:6], *NORMAL[:6]), 1, 1, "date_and_prices"),    # warrants and penny stocks
    (_lines(*CHEAP[:6], *NORMAL[:6]), 1000, None, "unsettled"),
    (_lines(*CHEAP), None, 1000, "prices"),
    (_lines(*NORMAL), None, 1, "prices"),
    (_lines(*NORMAL[:3]), None, None, "unsettled"),
    ([], 1000, 1000, "date"),
    ([], None, None, "unsettled"),
    ([{"shares": None, "value": 5}, {"shares": 5, "value": None}, {"shares": 0, "value": 5}], 1, 1, "date"),
])
def test_the_unit(lines, by_date, multiplier, basis):
    unit = settle_value_unit(lines, by_date)
    assert (unit.multiplier, unit.basis) == (multiplier, basis)


@pytest.mark.parametrize("extra", [{"put_call": "Put"}, {"share_type": "PRN"}, {"share_type": "Principal"}])
def test_options_and_bonds_say_nothing_about_the_unit(extra):
    unit = settle_value_unit([*_lines(*CHEAP, *CHEAP, **extra), *_lines(*NORMAL)], 1)
    assert (unit.multiplier, unit.priced_lines) == (1, 12)


def test_in_dollars_copies_and_never_guesses():
    lines = [{"shares": 10, "value": 3}, {"shares": 10, "value": None}]
    assert [x["value"] for x in in_dollars(lines, settle_value_unit(lines, 1000))] == [3_000, None]
    assert [x["value"] for x in in_dollars(lines, settle_value_unit(lines, 1))] == [None, None]
    assert lines[0]["value"] == 3
