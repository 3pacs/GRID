"""Which stored ``institutional_holdings`` rows are holdings, and which are made up.

``scripts/populate_institutional_holdings.py`` used to give six index managers
one share count and one value for every ticker on a list (BlackRock: 50,000,000
shares worth $5,000,000,000 of each). Those rows are still stored. No filing
says any of it, so a reader must not take them for positions.

They carry ``source = 'sec_13f_curated'`` and a value of exactly $100 a share.
No other row that script ever wrote has that ratio, and the live 13F writer
stores another source, so the pair picks out exactly those rows, whatever name
or CIK they were later relabelled to. Nothing here changes a stored row.
"""

from __future__ import annotations

from datetime import date

PLACEHOLDER_SOURCE = "sec_13f_curated"
PLACEHOLDER_REPORT_DATE = date(2024, 12, 31)
#: The six invented position values, one per manager. For readers of a table
#: that was derived from the rows and kept only the value.
PLACEHOLDER_VALUES_USD: tuple[int, ...] = (
    100_000_000, 2_000_000_000, 2_500_000_000, 3_000_000_000, 5_000_000_000, 6_000_000_000,
)

#: ``FROM`` item with every column of ``institutional_holdings`` and no placeholder row.
REPORTED_HOLDINGS = (
    "(SELECT h.* FROM institutional_holdings h WHERE NOT ("
    "COALESCE(h.source, '') = '" + PLACEHOLDER_SOURCE + "' "
    "AND COALESCE(h.value_usd = 100 * h.shares_held, FALSE))) reported_holdings"
)
