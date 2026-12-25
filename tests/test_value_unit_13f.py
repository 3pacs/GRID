"""The unit of a 13F filing's values comes from its date; its value per share can only object."""

from __future__ import annotations

import pytest

from ingestion.altdata.value_unit_13f import in_dollars, settle_value_unit


def _lines(*prices: float, **extra) -> list[dict]:
    return [{"shares": 1_000, "value": 1_000 * p, **extra} for p in prices]


CHEAP, NORMAL = [0.03] * 12, [30.0] * 12


@pytest.mark.parametrize(("lines", "by_date", "multiplier", "basis"), [
    (_lines(*NORMAL), 1, 1, "date_and_ratios"),
    (_lines(*CHEAP), 1000, 1000, "date_and_ratios"),
    (_lines(*CHEAP), 1, None, "contradicted"),                # thousands against its date, or penny stocks
    (_lines(*CHEAP * 100), 1, None, "contradicted"),          # more lines don't make it certain
    (_lines(*NORMAL), 1000, None, "contradicted"),            # dollars against its date, or $30,000 stocks
    (_lines(600.0), 1000, None, "contradicted"),
    (_lines(*CHEAP[:6], *NORMAL[:6]), 1, 1, "date_only"),
    (_lines(*CHEAP[:6], *NORMAL[:6]), 1000, 1000, "date_only"),
    (_lines(*CHEAP), None, None, "no_date"),
    (_lines(*NORMAL), None, None, "no_date"),
    ([], 1000, 1000, "date_only"),
    ([], None, None, "no_date"),
    ([{"shares": None, "value": 5}, {"shares": 5, "value": None}, {"shares": 0, "value": 5}], 1, 1, "date_only"),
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
    assert in_dollars(lines, settle_value_unit(lines, 1000)) == [
        {"shares": 10, "value": 3_000}, {"shares": 10, "value": None}]
    assert in_dollars(lines, settle_value_unit(lines, 1)) == [
        {"shares": 10, "value": None, "reported_value": 3}, {"shares": 10, "value": None, "reported_value": None}]
    assert lines[0] == {"shares": 10, "value": 3}
