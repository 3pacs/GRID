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

PLACEHOLDER_SOURCE = "sec_13f_curated"

_IS_PLACEHOLDER = (
    "(COALESCE(h.source, '') = '" + PLACEHOLDER_SOURCE + "' "
    "AND COALESCE(h.value_usd = 100 * h.shares_held, FALSE))"
)

#: ``FROM`` item with every column of ``institutional_holdings`` and no placeholder row.
REPORTED_HOLDINGS = (
    "(SELECT h.* FROM institutional_holdings h WHERE NOT " + _IS_PLACEHOLDER + ") reported_holdings"
)
#: The placeholder rows alone, to recognise what was derived from them. Delete
#: the derived rows first if these are ever deleted.
PLACEHOLDER_HOLDINGS = (
    "(SELECT h.* FROM institutional_holdings h WHERE " + _IS_PLACEHOLDER + ") placeholder_holdings"
)

#: True for a ``reported_holdings`` row in a quarter whose filing could not be read
#: again (``institutional_holdings_checks``). A row from a later filing is not covered.
#: False is not a proof: it says only that no such mark exists.
IS_UNVERIFIED = (
    "EXISTS (SELECT 1 FROM institutional_holdings_checks c "
    "WHERE c.cik = reported_holdings.cik AND c.report_date = reported_holdings.report_date "
    "AND c.status = 'unverified' AND reported_holdings.source = 'sec_13f_live' "
    "AND (reported_holdings.filed_date IS NULL OR c.filed_date IS NULL "
    "OR reported_holdings.filed_date <= c.filed_date))"
)
