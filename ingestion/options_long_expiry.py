"""One longer SPY expiry kept from the closing capture's own Schwab response (#1132).

Why. A closing capture keeps the nearest ``MAX_EXPIRATIONS`` (12) expiries. SPY lists one almost every session, so the
twelfth ended 23 to 35 days out on the eleven closing captures of 2026-12-14 to 12-29. A 30-day volatility, or a window
of 21 sessions, needs an expiry beyond its end. A chain that was not kept that day cannot be asked for later.

No request. The one ``/chains`` call already asks for today to +41 days (``options_schwab.WINDOWS_DAYS``), and expiries
past the twelfth were dropped after the download. This reads the client's download again. When the response lists no
expiry ``MIN_DAYS`` or more out, nothing is stored and the outcome says so; nothing further is asked of Schwab.

A batch of its own, never the day's latest. Added to the closing batch, the expiry would change what every reader of
that batch adds up: put/call ratio, open interest, term slope, and the gamma sums the GEX-levels v1 paper log reads the
next morning. So it is registered as a separate batch under ``CAPTURE_SOURCE`` with

* an ordinal reserved before the closing capture's own, so the ``options_snapshots`` view and every "highest ordinal"
  reader keep the closing batch, and no daily signal is written;
* the closing batch's own clocks, spot and provider, because it is the same response. ``registered_at`` stays the
  database's own time. The equal ``capture_completed_at`` also keeps a reader that sorts by completion and then ordinal
  (3pacs/gex ``oi_changes.py``) on the closing batch;
* ``companion_of`` in its clock metadata, naming the closing batch.

It is written in its own transaction after the closing batch has committed. A failure here leaves that batch as it is.
Schwab data is the owner's alone; the provider label puts this batch under ``store/options_provenance.py`` like any other.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timezone
from typing import Any
from uuid import uuid4

from sqlalchemy import text

from config import log
from ingestion import options
from store.options_provenance import VISIBLE_CAPTURE_BATCHES, provider_is_schwab, visible_sql

CAPTURE_SOURCE = "options_closing_long_expiry"
# 21 sessions end 29 to 33 calendar days out, so 35 is past both that and the 30-day tenor. The response reaches 41
# days: a week that always holds one Friday, the weekday SPY's longer weekly expiries fall on.
MIN_DAYS = 35

_CLOSING_BATCH_SQL = (
    "SELECT b.ticker, b.snap_date, b.capture_ordinal, b.capture_started_at, b.capture_completed_at, b.spot_price,"
    " b.provider_regular_market_at, b.spot_provider, b.clock_metadata FROM " + VISIBLE_CAPTURE_BATCHES
    + " b WHERE b.capture_batch_id = :batch"
)


def reserve_ordinal(engine: Any) -> int:
    """A capture ordinal lower than that of any capture started after this call (the puller's own source of ordinals)."""
    with engine.begin() as conn:
        return int(conn.execute(text("SELECT txid_current()")).fetchone()[0])


def choose_expiry(expirations: Sequence[int], day: date) -> int | None:
    """The nearest expiry at least ``MIN_DAYS`` after ``day``, or None."""
    return min((e for e in expirations if (_expiry_day(e) - day).days >= MIN_DAYS), default=None)


def _expiry_day(expiry_ts: int) -> date:
    return datetime.fromtimestamp(expiry_ts, timezone.utc).date()


def keep_long_expiry(engine: Any, client: Any, result: Mapping[str, Any], ordinal: int) -> dict[str, Any]:
    """Store the longer expiry of the response behind ``result``, a closing capture that has committed.

    ``client`` is the Schwab client that downloaded it. ``status`` in the answer is ``STORED``, or ``NOT_STORED`` with a
    ``reason``. Raises on a database error; the transaction then wrote nothing.
    """
    ticker = str(result["ticker"])
    if result.get("status") != "SUCCESS" or not result.get("capture_batch_id"):
        return _not_stored("closing_capture_not_stored")
    with engine.connect() as conn:
        # The writer reads back the header it has just committed, so it is not filtered for a viewer.
        main = conn.execute(visible_sql(_CLOSING_BATCH_SQL, True), {"batch": result["capture_batch_id"]}).mappings().first()
    if main is None or main["ticker"] != ticker or not provider_is_schwab(main["spot_provider"]):
        return _not_stored("closing_batch_not_found")
    if ordinal >= main["capture_ordinal"]:
        return _not_stored("ordinal_would_be_the_latest")
    expirations = client.downloaded_expirations(ticker)
    expiry_ts = choose_expiry(expirations, main["snap_date"])
    if expiry_ts is None:
        return _not_stored("no_expiry_that_far_in_the_response")
    expiry = _expiry_day(expiry_ts).isoformat()
    if expiry_ts in expirations[:options.MAX_EXPIRATIONS]:
        return _not_stored("already_in_the_closing_batch", expiry)
    page = client.get_options(ticker, expiry_ts)
    if not page or not page["calls"] or not page["puts"]:
        return _not_stored("one_side_missing", expiry)

    batch_id, day = str(uuid4()), main["snap_date"].isoformat()
    clocks = {"ordinal": ordinal, "started_at": main["capture_started_at"], "completed_at": main["capture_completed_at"]}
    rows = [options.snapshot_row(contract, ticker=ticker, snap_date=day, expiry=expiry, opt_type=side, batch_id=batch_id,
                                 market_at=main["provider_regular_market_at"])
            for side, contracts in (("call", page["calls"]), ("put", page["puts"])) for contract in contracts]
    header = {**clocks, "batch_id": batch_id, "ticker": ticker, "snap_date": day, "row_count": len(rows),
              "spot": main["spot_price"], "source": CAPTURE_SOURCE, "spot_market_at": main["provider_regular_market_at"],
              "spot_provider": main["spot_provider"],
              "clock_metadata": json.dumps({**(main["clock_metadata"] or {}), "companion_of": result["capture_batch_id"]})}
    with engine.begin() as conn:
        conn.execute(text("SET LOCAL lock_timeout = '5s'"))
        conn.execute(text("SET LOCAL statement_timeout = '30s'"))
        conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:ticker), hashtext(:snap_date))"),
                     {"ticker": ticker, "snap_date": day})
        conn.execute(text(options.BATCH_INSERT_SQL), header)
        written = sum(conn.execute(text(options.CONTRACT_INSERT_SQL), {**row, **clocks}).rowcount for row in rows)
        if written != len(rows):
            raise ValueError("longer expiry insert count mismatch")
    return {"status": "STORED", "expiry": expiry, "days": (_expiry_day(expiry_ts) - main["snap_date"]).days,
            "rows": len(rows), "capture_batch_id": batch_id, "companion_of": result["capture_batch_id"]}


def _not_stored(reason: str, expiry: str | None = None) -> dict[str, Any]:
    log.info("options-closing: no longer expiry stored ({why})", why=reason)
    return {"status": "NOT_STORED", "reason": reason, **({"expiry": expiry} if expiry else {})}
