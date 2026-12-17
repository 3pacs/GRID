"""M2's reads of SPY and sector-fund bars from ``d1_price_bars``, under the reviewer's custody ruling.

The ruling (GRID #1773, comment 7820736898) lets an M2 study read D1's fund bars under five conditions. They are
recorded as ``shared.d1_custody`` in every M2 registration that uses them. This module is the only M2 path to those
bars, and it asserts each condition before it reads:

1. **The 12 funds only, by ticker** (``price_capture.FUNDS``). Any other id is refused before a query is sent. No
   permanent id, snapshot, filing or D1 log is ever read here.
2. **Through ``ingestion/d1_forward/reader.py``, imported unedited**, on an engine whose transactions are
   ``READ ONLY``, under a role that is neither ``grid_d1_writer`` nor a superuser. The bar used is the **first stored
   version**: ``rows[0]`` (lowest ``row_id``) of a ``VISIBLE`` key, never ``Read.one``. A key that is not ``VISIBLE``
   is ``UNAVAILABLE_PRICE``. A key with a later stored version is flagged ``REVISED_BAR_REPORTED``, and the later
   version is never used.
3. **From W0 onward only, never before 2026-01-01.** A request that starts earlier is refused.
4. **No D1 producer change.** This module only reads.
5. **Capture gaps are ``UNAVAILABLE_PRICE``**, counted by the caller toward its 10 % HOLD. M2 never asks D1 to re-run
   or backfill.

Returns are close-to-close total returns with ``evals/e2v3/d1_outcome.total_return``'s arithmetic. A split or cash
dividend counts only if its ex-date is after the entry session and on or before the exit session, and a counted
dividend is reinvested at its ex-date close.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import text

from evals.e2v3.d1_outcome import Bar, total_return
from ingestion.d1_forward import qualified_versions as QV
from ingestion.d1_forward import reader as D1R
from ingestion.d1_forward.price_capture import FUNDS

CUSTODY_RULING = "https://github.com/3pacs/GRID/pull/1773#issuecomment-7820736898"
CUSTODY_FLOOR = date(2026, 1, 1)
D1_WRITER_ROLE = "grid_d1_writer"
UNAVAILABLE_PRICE = "UNAVAILABLE_PRICE"
REVISED_BAR_REPORTED = "REVISED_BAR_REPORTED"
#: The reader's own VISIBLE status, taken through the reader (``analysis.d1_visibility`` is reserved for the forward
#: producers and the reader; this module never imports it).
VISIBLE = D1R.V.VISIBLE

_ROLE = text("SELECT current_user AS cu, session_user AS su, "
             "(SELECT rolsuper FROM pg_roles WHERE rolname = current_user) AS cu_super, "
             "(SELECT rolsuper FROM pg_roles WHERE rolname = session_user) AS su_super, "
             "current_setting('transaction_read_only') AS ro, "
             # a member that inherits the writer's privileges (INHERIT, or the writer itself) is the writer for
             # custody; CASE keeps pg_has_role from raising where the role does not exist
             "CASE WHEN EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid_d1_writer') "
             "THEN pg_has_role(current_user, 'grid_d1_writer', 'USAGE') ELSE false END AS cu_writer, "
             "CASE WHEN EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grid_d1_writer') "
             "THEN pg_has_role(session_user, 'grid_d1_writer', 'USAGE') ELSE false END AS su_writer")


class CustodyError(RuntimeError):
    """A request or an engine the custody ruling does not allow. Raised before any bar is read."""


@dataclass(frozen=True)
class FundBar:
    """One fund x session at the cutoff: the first stored bar, or why there is none."""

    ticker: str
    session: date
    state: str                     # "VISIBLE" or UNAVAILABLE_PRICE
    bar: Bar | None = None
    revised: bool = False          # a later stored version exists (reported, never used)
    status: str = ""               # the reader's status for an unavailable key


def check_request(ids: Iterable[str], first: date, w0: date) -> tuple[str, ...]:
    """Conditions 1 and 3: fund tickers only, nothing before max(W0, 2026-01-01). Returns the sorted tickers."""
    ids = tuple(ids)
    if not ids:
        raise CustodyError("no fund requested")
    bad = sorted({i for i in ids if not isinstance(i, str) or i not in FUNDS})
    if bad:
        raise CustodyError(f"custody condition 1: only the 12 funds by ticker may be read, not {bad}")
    floor = max(w0, CUSTODY_FLOOR)
    if first < floor:
        raise CustodyError(f"custody condition 3: a request may not start before {floor} (asked {first})")
    return tuple(sorted(set(ids)))


def readonly_engine(engine: Any) -> Any:
    """Condition 2: the same pool, every transaction ``READ ONLY`` (PostgreSQL)."""
    return engine.execution_options(postgresql_readonly=True)


def check_connection(conn: Any) -> dict[str, Any]:
    """Condition 2 on a live connection: read-only transaction; neither the D1 writer, nor a role that inherits its
    privileges (``pg_has_role(..., 'USAGE')`` for the current or the session user), nor a superuser."""
    row = conn.execute(_ROLE).mappings().one()
    if row["ro"] != "on":
        raise CustodyError("custody condition 2: the transaction is not READ ONLY")
    if D1_WRITER_ROLE in {row["cu"], row["su"]}:
        raise CustodyError(f"custody condition 2: the reading role may not be {D1_WRITER_ROLE}")
    if row["cu_super"] or row["su_super"]:
        raise CustodyError("custody condition 2: the reading role may not be a superuser")
    if row["cu_writer"] or row["su_writer"]:
        raise CustodyError(f"custody condition 2: the reading role inherits {D1_WRITER_ROLE}'s privileges")
    return {"current_user": row["cu"], "session_user": row["su"], "read_only": True}


def accepted_producers() -> list[str]:
    """D1's qualified producer versions (refuses when the qualified code differs from its record)."""
    return QV.producer_versions(QV.load())


def _bar(row: Mapping[str, Any]) -> Bar:
    def dec(v: Any) -> Decimal | None:
        return None if v is None else Decimal(str(v))
    return Bar(open_price=dec(row.get("open")), close=dec(row["close"]),
               div_cash=dec(row.get("div_cash")) or Decimal(0), split_factor=dec(row.get("split_factor")) or Decimal(1))


def first_stored(ticker: str, session: date, read: Any) -> FundBar:
    """Condition 2's version rule for one reader ``Read``: ``rows[0]`` of a ``VISIBLE`` key, never ``Read.one``."""
    if read is None or read.status != VISIBLE or not read.rows:
        return FundBar(ticker, session, UNAVAILABLE_PRICE, status=getattr(read, "status", D1R.MISSING))
    first = min(read.rows, key=lambda r: r["row_id"])
    revised = len(read.stored) > 1 or len(read.rows) > 1
    return FundBar(ticker, session, "VISIBLE", _bar(first), revised=revised, status=read.status)


def read_fund_bars(engine: Any, ids: Iterable[str], sessions: Sequence[date], *, at: datetime, w0: date,
                   accepted: Sequence[str] | None = None, reader: Any = None) -> dict[str, dict[date, FundBar]]:
    """Every requested fund x session at cutoff ``at``, under all five conditions.

    ``reader`` defaults to ``ingestion.d1_forward.reader.read_bars`` (a test passes a fake with the same signature)."""
    days = sorted(set(sessions))
    if not days:
        raise CustodyError("no session requested")
    tickers = check_request(ids, days[0], w0)
    if at.utcoffset() is None:
        raise ValueError("at must be timezone-aware")
    ro = readonly_engine(engine)
    with ro.connect() as conn:
        check_connection(conn)
    accepted = list(accepted) if accepted is not None else accepted_producers()
    read_bars = reader or D1R.read_bars
    got = read_bars(ro, tickers, days[0], days[-1], days, at, accepted)
    out: dict[str, dict[date, FundBar]] = {}
    for t in tickers:
        per = got.get(t, {})
        out[t] = {d: first_stored(t, d, per.get(d)) for d in days}
    return out


def close_to_close_return(bars: Mapping[date, FundBar], entry: date, exit_: date,
                          held: Sequence[date]) -> Decimal | None:
    """Total return from ``entry``'s close to ``exit_``'s close over the held sessions, or None when a bar is
    unavailable (the caller counts ``UNAVAILABLE_PRICE``). Dividends and splits dated on the entry session do not
    count; those after it and on or before the exit do."""
    if exit_ <= entry:
        raise ValueError("exit must be after entry")
    span = [d for d in held if entry <= d <= exit_]
    if not span or span[0] != entry or span[-1] != exit_:
        raise ValueError("entry and exit must be held sessions")
    fb = [bars.get(d) for d in span]
    if any(b is None or b.bar is None for b in fb):
        return None
    first = fb[0].bar
    synthetic = {span[0]: Bar(open_price=first.close, close=first.close)}
    synthetic.update({d: b.bar for d, b in zip(span[1:], fb[1:], strict=True)})
    return total_return(synthetic, span)
