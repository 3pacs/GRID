"""D1 price-input snapshot under the G15 price-only exception (draft; #1129, contract §5.1, §9 G15).

``docs/research/d0-g15-price-exception-v0.md`` §2.2 fixes how a judged historical D1 look reads its
price inputs: from one Tiingo end-of-day retrieval, keyed by Tiingo's permanent id, with each event's
request **ending at its own day 0**. So no price after an event's own day 0 is in **that event's request**
(no entry open, no +5 or +20 session close of that event). The rule is per request, not per snapshot: a
later event of the same issuer, or a placebo shifted later, legitimately holds an earlier event's outcome
closes inside its own volatility window, because they are in the past for it. Every outcome is computed only
from a separately identified outcome read under the outcome contract, never from the input snapshot.

This module is pure. It reads no database, provider, clock or outcome and runs no look. It gives:

* :func:`input_request`: the one request an event's inputs may use: the 61-close volatility window
  ending at P-1 (``d1_ranking.VOL_RETURNS`` + 1 closes) through day 0, by permanent id. Day 0 must be the
  first or second session after P-1, the only two cases §5.1 produces (an acceptance in the five minutes
  before a close skips one session);
* :func:`payload_errors`: why a retrieved payload may not be used as that event's input (a date after
  day 0 or before the window, a duplicate or non-session date, a missing or non-finite ``adjClose``,
  a payload for another permanent id);
* :func:`canonical_payload`: the rows a stored snapshot keeps: only :data:`PAYLOAD_FIELDS`, in date
  order. Tiingo's other fields (open, high, low, volume, the adjusted open/high/low/volume) are discarded
  before storage, so every stored byte is hashed;
* :func:`snapshot_digest`: the version identity of a snapshot: sha256 over its requests and canonical
  payloads, keyed by (permanent id, ticker, start, end), so a caller cannot compare two companies under
  one ticker key;
* :func:`day0_ratio`: C0 / P-1 from ``adjClose``, refused unless :func:`payload_errors` is empty.

What the permanent id does not do: Tiingo's prices endpoint does not echo the id it served, so the id
check in :func:`payload_errors` guards the caller's own bookkeeping (which request a payload was filed
under), not a vendor mis-mapping. Whether requesting by permanent id avoids an episode like SGML's
(exception doc §3.2) is not measured.

Nothing here closes G15 or admits anything. The exception is a draft until the contract's reviewer
qualifies it.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import date
from typing import Any, Iterable, Mapping

from analysis import d1_ranking as R
from analysis import d1_selection as S

SNAPSHOT_VERSION = "d1-g15-input-snapshot-v0"
VOL_CLOSES = R.VOL_RETURNS + 1
#: The only price fields an input snapshot keeps (exception §2.3: adjClose ratios; the rest identify actions).
PAYLOAD_FIELDS = ("date", "close", "adjClose", "divCash", "splitFactor")


@dataclass(frozen=True)
class InputRequest:
    """One event's price-input request: the window that ends at P-1, then day 0, and nothing later."""

    perma_ticker: str
    ticker: str
    start: date
    p_prev: date
    day0: date

    @property
    def end(self) -> date:
        return self.day0

    def params(self) -> dict[str, str]:
        """Query parameters for ``/tiingo/daily/<perma_ticker>/prices``: endDate is day 0, never later."""
        return {"startDate": self.start.isoformat(), "endDate": self.day0.isoformat(), "format": "json"}


def input_request(perma_ticker: str, ticker: str, p_prev: date, day0: date,
                  calendar: S.Calendar | None = None) -> InputRequest:
    """The request for an event whose reference close is ``p_prev`` and whose day 0 is ``day0``."""
    if not (isinstance(perma_ticker, str) and perma_ticker.strip()):
        raise ValueError("an input request needs Tiingo's permanent id (a ticker alone can name two companies)")
    if not isinstance(p_prev, date) or not isinstance(day0, date) or not p_prev < day0:
        raise ValueError("P-1 must be a session strictly before day 0")
    cal = calendar or S.RegularCalendar()
    if not cal.is_open(p_prev) or not cal.is_open(day0):
        raise ValueError("P-1 and day 0 must both be regular sessions")
    first = S.next_session(p_prev, cal)
    if day0 not in (first, S.next_session(first, cal)):
        raise ValueError(f"day 0 {day0} must be the first or second session after P-1 {p_prev} (contract §5.1)")
    window = S._sessions_ending(p_prev, VOL_CLOSES, cal)
    return InputRequest(perma_ticker.strip(), ticker, window[0], p_prev, day0)


def _row_date(row: Mapping[str, Any]) -> date | None:
    raw = row.get("date")
    if not isinstance(raw, str) or len(raw) < 10 or (len(raw) > 10 and raw[10] != "T"):
        return None
    try:
        return date.fromisoformat(raw[:10])
    except ValueError:
        return None


def _finite_positive(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and x > 0


def payload_errors(req: InputRequest, payload: Iterable[Mapping[str, Any]], perma_ticker: str | None,
                   calendar: S.Calendar | None = None) -> list[str]:
    """Why ``payload`` (as served for ``perma_ticker``) may not be ``req``'s input. Empty means usable."""
    cal = calendar or S.RegularCalendar()
    errs: list[str] = []
    if perma_ticker != req.perma_ticker:
        errs.append(f"payload is for permanent id {perma_ticker!r}, the request is for {req.perma_ticker!r}")
    seen: set[date] = set()
    for n, row in enumerate(payload):
        d = _row_date(row) if isinstance(row, Mapping) else None
        if d is None:
            errs.append(f"row {n}: no ISO date")
            continue
        if d > req.day0:
            errs.append(f"row {n}: {d} is after day 0 {req.day0} (an outcome-period price in the input snapshot)")
        elif d < req.start:
            errs.append(f"row {n}: {d} is before the window start {req.start}")
        if d in seen:
            errs.append(f"row {n}: duplicate date {d}")
        seen.add(d)
        if not cal.is_open(d):
            errs.append(f"row {n}: {d} is not a regular session")
        if not _finite_positive(row.get("adjClose")):
            errs.append(f"row {n}: adjClose is missing, non-finite or not positive")
    for key in (req.p_prev, req.day0):
        if key not in seen:
            errs.append(f"payload has no row for {key}")
    return errs


def canonical_payload(payload: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """What a stored snapshot keeps: :data:`PAYLOAD_FIELDS` only, in date order; everything else is discarded."""
    rows = [{f: row.get(f) for f in PAYLOAD_FIELDS} for row in payload]
    return sorted(rows, key=lambda r: str(r["date"]))


def canonical_rows(payload: Iterable[Mapping[str, Any]]) -> list[list[Any]]:
    """The fields a snapshot keeps, in date order (the bytes the version identity hashes)."""
    return [[row[f] for f in PAYLOAD_FIELDS] for row in canonical_payload(payload)]


def snapshot_digest(entries: Iterable[tuple[InputRequest, Iterable[Mapping[str, Any]]]]) -> str:
    """sha256 identifying a snapshot: every request with its canonical payload, keyed by permanent id."""
    body = sorted(
        ({"perma_ticker": r.perma_ticker, "ticker": r.ticker, "start": r.start.isoformat(),
          "p_prev": r.p_prev.isoformat(), "day0": r.day0.isoformat(), "rows": canonical_rows(p)}
         for r, p in entries),
        key=lambda e: (e["perma_ticker"], e["ticker"], e["start"], e["day0"]),
    )
    data = json.dumps({"version": SNAPSHOT_VERSION, "entries": body}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def day0_ratio(req: InputRequest, payload: Iterable[Mapping[str, Any]], perma_ticker: str | None,
               calendar: S.Calendar | None = None) -> float:
    """C0 / P-1 from adjClose, the only way the exception lets these prices be used (as a ratio).

    Refused (ValueError) unless :func:`payload_errors` is empty, so a duplicate, out-of-window or
    post-day-0 row can never feed the ratio.
    """
    payload = list(payload)
    errs = payload_errors(req, payload, perma_ticker, calendar)
    if errs:
        raise ValueError(f"payload refused for {req.perma_ticker} day 0 {req.day0}: {errs[0]} ({len(errs)} errors)")
    by_day = {_row_date(r): r for r in payload}
    return float(by_day[req.day0]["adjClose"]) / float(by_day[req.p_prev]["adjClose"])
