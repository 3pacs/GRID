"""Paid data feeds GRID has cut: one declaration that every caller and reader consults.

Owner decision 2026-12-06 (Anik): "cut quiver, turn off both pullers, make sure
to cancel the services". The subscriptions are cancelled at the providers, so
nothing in GRID may call either API again, and nothing may read the silence that
follows as a fault.

* **QuiverQuant**: the ``quiverquant`` and ``congressional`` SmartScheduler
  entries are held (``hold_reason`` in ``ingestion/smart_scheduler.py``), the
  grid-scheduler copy of the congressional puller honours that hold, and the
  QuiverQuant fetch paths refuse to make a request. Its rows in
  ``signal_sources`` stay where they are; readers report the feed as
  **retired**, not stale.
* **Twelve Data**: the owner dropped it on 2026-11-23; the last two callers (the
  gem backfill and the hourly gem-watchlist price leg) stop calling it here.
  Closes come from Tiingo through ``scripts/close_backfill_universe.py``.

This module has no imports beyond the standard library so that alerts, API
routes and pullers can all read it without pulling each other in.

To bring a feed back: remove it from :data:`RETIRED_FEEDS`, lift the registry
holds named in ``registry_names`` and restore the callers in a reviewed change.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any


@dataclass(frozen=True)
class RetiredFeed:
    """One cut feed: when, why, and every name it is known by."""

    key: str
    vendor: str
    retired_on: date
    reason: str
    # signal_sources.source_type values that only this feed wrote.
    signal_source_types: frozenset[str]
    # source_catalog.name rows the feed stamped (compared case-insensitively).
    catalog_names: frozenset[str]
    # SmartScheduler PULLER_REGISTRY entries held for it.
    registry_names: frozenset[str]
    # Where the data comes from now, if anywhere.
    replacement: str

    def status(self) -> dict[str, Any]:
        """The JSON shape readers return in place of a stale or empty section."""
        return {
            "status": "retired",
            "feed": self.key,
            "vendor": self.vendor,
            "retired_on": self.retired_on.isoformat(),
            "reason": self.reason,
            "replacement": self.replacement,
            "history": "kept; no new rows arrive",
        }


QUIVERQUANT_REASON = "cancelled 2026-12-06 (Anik); research family closed after the 11-15 FAIL"

QUIVERQUANT = RetiredFeed(
    key="quiverquant",
    vendor="QuiverQuant",
    retired_on=date(2026, 12, 6),
    reason=QUIVERQUANT_REASON,
    signal_source_types=frozenset({
        "quiverquant:offexchange",
        "quiverquant:insider",
        "quiverquant:lobbying",
        "quiverquant:house",
        "quiverquant:senate",
        "quiverquant:gov_contracts",
        "quiverquant:wsb",
        "quiverquant:political_beta",
        "quiverquant:flights",
        "quiverquant:twitter",
        # The congressional puller's rows came from QuiverQuant's congresstrading
        # endpoint; the puller is held with it.
        "congressional",
    }),
    catalog_names=frozenset({"quiverquant", "quiverquant_bulk", "CONGRESS_TRADING"}),
    registry_names=frozenset({"quiverquant", "congressional"}),
    replacement=(
        "insider trades: SEC Form 4 (insider); lobbying: Senate LDA; contracts: USAspending; "
        "off-exchange volume: FINRA. Congressional trades have no free replacement"
    ),
)

TWELVEDATA = RetiredFeed(
    key="twelvedata",
    vendor="Twelve Data",
    retired_on=date(2026, 12, 6),
    reason=(
        "dropped 2026-11-23 (owner: \"drop the twelve stuff\"); last callers cut 2026-12-06 "
        "with the subscription cancelled"
    ),
    signal_source_types=frozenset(),
    catalog_names=frozenset({"TWELVEDATA", "TWELVEDATA_STATS", "TWELVEDATA_SPLITS", "TWELVEDATA_DIVIDENDS"}),
    registry_names=frozenset(),
    replacement="Tiingo closes copied into ticker_metrics_daily by scripts/close_backfill_universe.py",
)

RETIRED_FEEDS: tuple[RetiredFeed, ...] = (QUIVERQUANT, TWELVEDATA)


def is_retired(key: str) -> bool:
    """True when the feed ``key`` (``"quiverquant"``, ``"twelvedata"``) is cut."""
    return any(feed.key == key for feed in RETIRED_FEEDS)


def feed_for_source_type(source_type: str | None) -> RetiredFeed | None:
    """The retired feed that wrote ``signal_sources.source_type``, if any."""
    if not source_type:
        return None
    return next((f for f in RETIRED_FEEDS if source_type in f.signal_source_types), None)


def retired_catalog_names() -> frozenset[str]:
    """Every retired feed's source_catalog names, lowercased."""
    return frozenset(name.lower() for feed in RETIRED_FEEDS for name in feed.catalog_names)
