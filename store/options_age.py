"""How old an options row may be and still describe "now".

Days captured from Schwab are hidden from every served or stored reader
(``store/options_provenance.py``), so the newest row a reader may see can be
weeks old. A reader that shows or scores "the latest" row binds the day on
both sides with :func:`options_window`::

    visible_sql("SELECT put_call_ratio FROM " + VISIBLE_DAILY_SIGNALS + " ods "
                "WHERE ticker = :t AND signal_date BETWEEN :floor AND :as_of "
                "ORDER BY signal_date DESC LIMIT 1"), {"t": t, **options_window()}

For the latest row of every ticker, read ``RECENT_DAILY_SIGNALS`` with the same
parameters. The bounds apply before the newest row is picked, so a row dated
after ``as_of`` never hides a valid earlier one. An older row then reads as no
row, and the reader's existing "no options data" path answers.
``tests/test_options_reader_age_guard.py`` fails on a new reader with only one
bound or none.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any

from store.options_iv import CALL_WING, PUT_WING, WING_SPREAD
from store.options_provenance import VISIBLE_DAILY_SIGNALS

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


def options_window(as_of: date | None = None) -> dict[str, date]:
    """Bind parameters ``floor`` and ``as_of``: the days that may stand for ``as_of`` (default: today, UTC)."""
    if as_of is None:
        as_of = _utc_today()
    elif isinstance(as_of, datetime):
        as_of = as_of.date()
    return {"floor": options_floor(as_of), "as_of": as_of}


#: Each ticker's newest visible row from ``:floor`` to ``:as_of`` (bind
#: ``options_window``). PostgreSQL only (``DISTINCT ON``). It takes the viewer
#: flag through ``visible_sql`` like the fragment it is built from.
RECENT_DAILY_SIGNALS = (
    "(SELECT DISTINCT ON (age_r.ticker) age_r.* FROM " + VISIBLE_DAILY_SIGNALS + " age_r"
    " WHERE age_r.signal_date BETWEEN :floor AND :as_of"
    " ORDER BY age_r.ticker, age_r.signal_date DESC)"
)


def options_day_status(day: Any, as_of: date | None = None) -> str:
    """Whether a stored options day may stand for ``as_of``: ok | stale | future | invalid | missing."""
    if day is None or day == "":
        return "missing"
    if isinstance(day, str):
        try:
            day = date.fromisoformat(day)
        except ValueError:
            return "invalid"
    if isinstance(day, datetime):
        day = day.date()
    if not isinstance(day, date):
        return "invalid"
    window = options_window(as_of)
    return "future" if day > window["as_of"] else "stale" if day < window["floor"] else "ok"


#: Endings of the per-ticker features built from an options chain
#: (``ingestion/options.py``, ``scripts/bulk_historical_pull.py``), such as
#: ``spy_pcr``. Schwab days never reach ``resolved_series``, so these stop
#: ageing out by themselves too.
OPTION_FEATURE_SUFFIXES = tuple("_" + name for name in (
    "pcr", "max_pain", "total_oi", "opt_vol", "oi_conc", "term_slope",
    "iv_atm", "iv_skew", "iv_25d_put", "iv_25d_call", PUT_WING, CALL_WING, WING_SPREAD,
))


def is_aged_out_option_feature(name: str, day: Any, as_of: date | None = None) -> bool:
    """True for an options feature whose day may not stand for ``as_of``. Other features are never aged here."""
    return name.lower().endswith(OPTION_FEATURE_SUFFIXES) and options_day_status(day, as_of) != "ok"
