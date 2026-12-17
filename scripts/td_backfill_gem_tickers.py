#!/usr/bin/env python3
"""Entry point kept for ``grid-td-backfill.service``: fill the gem cohort's missing
closes from GRID's own stored prices. No Twelve Data call.

Owner decision 2026-12-06 (Anik): "cut quiver, turn off both pullers, make sure
to cancel the services" -- Twelve Data's subscription is cancelled
(``ingestion/retired_feeds.py``). This file used to call Twelve Data's
``time_series`` for gem-alert tickers with no recent close. It now runs
``scripts/close_backfill_universe.py gem``, which writes only a missing close,
from completed Tiingo closes of the ticker's own instrument (see that module);
the gem tickers are on the routine Tiingo list (``TiingoPuller.gem_tickers``).

``grid-td-universe-backfill.service`` (``scripts/td_backfill_universe.py``)
runs the gem cohort too, so ``grid-td-backfill.timer`` is retired; this file
stays only so the unit, until the operator disables it, makes no paid call.

What this stops doing, on purpose:

* it no longer fetches Twelve Data or reads ``TWELVEDATA_API_KEY``;
* it no longer stamps ``source_catalog`` ``TWELVEDATA*`` rows as pulled
  (those rows are retired, so the stale-source alert skips them);
* it no longer refreshes a close it wrote earlier (the stored-close fill never
  replaces an existing close, whoever wrote it).

``DRY_RUN=1`` works as in the module it calls.
"""
from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from scripts import close_backfill_universe  # noqa: E402


def main() -> int:
    return close_backfill_universe.main(["gem"])


if __name__ == "__main__":
    sys.exit(main())
