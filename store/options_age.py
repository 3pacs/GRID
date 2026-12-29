"""How old an options row may be and still describe "now".

Days captured from Schwab are hidden from every served or stored reader
(``store/options_provenance.py``), so the newest row a reader may see can be
weeks old. A reader that shows or scores "the latest" row binds the day from
below with :func:`options_floor`::

    visible_sql("SELECT put_call_ratio FROM " + VISIBLE_DAILY_SIGNALS + " ods "
                "WHERE ticker = :t AND signal_date >= :floor "
                "ORDER BY signal_date DESC LIMIT 1"), {"t": t, "floor": options_floor()}

An older row then reads as no row, and the reader's existing "no options data"
path answers. ``tests/test_options_reader_age_guard.py`` fails on a new reader
with no age limit.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

#: Calendar days. Covers a long weekend plus one late capture, the same limit
#: ``intelligence/sentiment_scorer.py`` and ``analysis/flow_thesis_data.py``
#: put on the put/call ratio.
OPTIONS_MAX_AGE_DAYS = 5


def _utc_today() -> date:
    return datetime.now(timezone.utc).date()


def options_floor(as_of: date | None = None) -> date:
    """The oldest ``signal_date`` that may stand for ``as_of`` (default: today, UTC)."""
    if as_of is None:
        as_of = _utc_today()
    elif isinstance(as_of, datetime):
        as_of = as_of.date()
    return as_of - timedelta(days=OPTIONS_MAX_AGE_DAYS)
