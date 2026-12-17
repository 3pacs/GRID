"""D1 price inputs under the G15 price-only exception (draft; #1129, contract §5.1, §9 G15).

``docs/research/d0-g15-price-exception-v0.md`` §2.2 fixes how a judged historical D1 look reads its
price inputs. The version is one sealed, content-addressed store: the Tiingo small-cap store's panel
generation :data:`GENERATION` (Tiingo end-of-day prices, one request per company by permanent id,
start 2009-01-02, vintage 2026-11-19; manifest input ``tiingo.eod_incl_delisted``), whose
``panel-manifest.json`` has sha256 :data:`PANEL_MANIFEST_SHA256`. Each event's inputs are read from its
company's file in that generation, **fenced to the event's own request**: the 61 closes of the
volatility window ending at P-1, then every session after P-1 through day 0 (day 0 alone, or the session
§5.1 skips and day 0; :func:`required_sessions`), and nothing later. So no price after an event's own day 0
is in that event's input rows (no entry open, no +5 or +20 session close of that event). The rule is per
request, not per store: a later event of the same issuer, or a placebo shifted later, legitimately holds
an earlier event's outcome closes inside its own volatility window, because they are in the past for it.
Every outcome is computed only from a separately identified outcome read under the outcome contract,
never from these input rows.

This module is pure. It reads no database, provider, clock, file or outcome and runs no look. It gives:

* :func:`input_request`: the one request an event's inputs may use: the 61-close volatility window
  ending at P-1 (``d1_ranking.VOL_RETURNS`` + 1 closes) through day 0, by permanent id, so the rows are the
  window and every session after P-1 through day 0 (one or two), nothing later. Day 0 must be the
  first or second session after P-1, the only two cases §5.1 produces (an acceptance in the five minutes
  before a close skips one session). :meth:`InputRequest.params` is the same request against Tiingo's
  prices endpoint, for the required re-read (exception §2.7);
* :func:`generation_file_errors`: why bytes are not a file of the named generation (the manifest must hash
  to :data:`PANEL_MANIFEST_SHA256` and list the file with its size and sha256);
* :func:`file_input_rows`: an event's input rows from the text of its generation price file: only lines
  dated inside the request are parsed; every other dated line is skipped on its first ten characters,
  unparsed, and a line with no readable date is kept so that it is refused;
* :func:`payload_errors`: why rows may not be used as that event's input (a date after day 0 or before
  the window, a duplicate or non-session date, a missing or non-finite price or action field, rows for
  another permanent id, a session of :func:`required_sessions` with no row);
* :func:`required_sessions`: the sessions an event's rows must cover: the window, then every session after
  P-1 through day 0 (the session §5.1 skips, when day 0 is the second session after P-1, is required too);
* :func:`canonical_payload`: the rows an input record keeps: only :data:`PAYLOAD_FIELDS`, in date order,
  dates as ``YYYY-MM-DD``;
* :func:`snapshot_digest`: the identity of a look's input rows: sha256 over the generation and every
  request with its canonical rows, keyed by (permanent id, ticker, start, end), so a caller cannot compare
  two companies under one ticker key;
* :func:`day0_ratio`: C0 / P-1 from ``adjClose``, refused unless :func:`payload_errors` is empty.

What the permanent id does not do: neither the generation's file name nor Tiingo's prices endpoint is a
second witness of the company served, so the id check in :func:`payload_errors` guards the caller's own
bookkeeping (which request rows were filed under), not a vendor mis-mapping. Whether requesting by
permanent id avoids an episode like SGML's (exception doc §3.2) is not measured.

Nothing here closes G15 or admits anything. The exception is a draft until the independent reviewer
qualifies it (contract §10.7).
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
#: The named price version: the sealed panel generation of the Tiingo small-cap store (vintage 2026-11-19).
GENERATION = "g-55610e7331c3126c"
#: sha256 of that generation's ``panel-manifest.json`` (every price file's size and sha256).
PANEL_MANIFEST_SHA256 = "6bc80fe543b30dc42cb82d1d885f3767b799af1d2caec8022dd50319ee6625ea"
#: The exact header of every price file in the generation (Tiingo's CSV columns).
FILE_HEADER = "date,close,high,low,open,volume,adjClose,adjHigh,adjLow,adjOpen,adjVolume,divCash,splitFactor"
_FILE_COLUMNS = {name: i for i, name in enumerate(FILE_HEADER.split(","))}
#: The only time part a served date may carry (Tiingo's JSON dates); anything else is refused.
_DATE_SUFFIXES = ("", "T00:00:00.000Z", "T00:00:00Z")
VOL_CLOSES = R.VOL_RETURNS + 1
#: The only price fields an input snapshot keeps (exception §2.3: adjClose ratios; the rest identify actions).
PAYLOAD_FIELDS = ("date", "close", "adjClose", "divCash", "splitFactor")


@dataclass(frozen=True)
class InputRequest:
    """One event's price-input request: the window that ends at P-1, then every session through day 0, nothing later."""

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
    if not isinstance(raw, str) or len(raw) < 10 or raw[10:] not in _DATE_SUFFIXES:
        return None
    head = raw[:10]
    if not (head.isascii() and head[4] == "-" and head[7] == "-" and (head[:4] + head[5:7] + head[8:]).isdigit()):
        return None
    try:
        return date.fromisoformat(head)
    except ValueError:
        return None


def _num(text: str) -> float | None:
    """A CSV field as a float; blank or unreadable is None (refused later by :func:`payload_errors`)."""
    try:
        return float(text)
    except ValueError:
        return None


def file_input_rows(req: InputRequest, text: str) -> list[dict[str, Any]]:
    """``req``'s input rows from the text of its company's price file in :data:`GENERATION`.

    Lines are split on ``\\n`` only (the files' own line ending), so no other character can start a line.
    Only lines whose first ten characters are a date inside ``req.start .. req.day0`` are parsed; every
    other dated line, before the window or after day 0, is skipped unparsed, so no later price enters the
    rows. A line whose first ten characters are not a ``YYYY-MM-DD`` date cannot be placed, so it is kept as
    a row with that text as its date and ``None`` fields, and :func:`payload_errors` refuses the request.
    The same holds for a window line that cannot be read. The header must be :data:`FILE_HEADER` exactly
    (ValueError otherwise). Checking the file against the generation's manifest is
    :func:`generation_file_errors`'s job, before this is called.
    """
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()                            # the file's final newline
    if not lines or lines[0] != FILE_HEADER:
        raise ValueError("not a price file of the named generation (unexpected header)")
    lo, hi = req.start.isoformat(), req.day0.isoformat()
    rows: list[dict[str, Any]] = []
    for line in lines[1:]:
        head = line[:10]
        if _row_date({"date": head}) is None:
            rows.append({"date": head, **{f: None for f in PAYLOAD_FIELDS[1:]}})
            continue
        if not (lo <= head <= hi):
            continue
        fields = line.split(",")
        if len(fields) != len(_FILE_COLUMNS):
            rows.append({"date": line[:10], **{f: None for f in PAYLOAD_FIELDS[1:]}})
            continue
        row: dict[str, Any] = {"date": fields[0]}
        for f in PAYLOAD_FIELDS[1:]:
            row[f] = _num(fields[_FILE_COLUMNS[f]])
        rows.append(row)
    return rows


def _finite(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def _finite_positive(x: Any) -> bool:
    return _finite(x) and x > 0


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
        for field in ("adjClose", "close", "splitFactor"):
            if not _finite_positive(row.get(field)):
                errs.append(f"row {n}: {field} is missing, non-finite or not positive")
        if not (_finite(row.get("divCash")) and row.get("divCash") >= 0):
            errs.append(f"row {n}: divCash is missing, non-finite or negative")
    for key in required_sessions(req, cal):
        if key not in seen:
            errs.append(f"payload has no row for {key}")
    return errs


def required_sessions(req: InputRequest, calendar: S.Calendar | None = None) -> list[date]:
    """The sessions ``req``'s rows must cover: the volatility window ending at P-1, then every session after
    P-1 through day 0 (day 0 alone, or the skipped session and day 0, §5.1). All are at or before O.

    The skipped session's close is not used by the ranking, but its row is kept so that its ``divCash`` and
    ``splitFactor`` count toward the ex-dates between P-1 and day 0 (exception §2.7), and so that a look's
    input rows, and :func:`snapshot_digest`, do not depend on whether a caller kept it.
    """
    cal = calendar or S.RegularCalendar()
    keys = list(S._sessions_ending(req.p_prev, VOL_CLOSES, cal))
    d = S.next_session(req.p_prev, cal)
    while d <= req.day0:
        keys.append(d)
        d = S.next_session(d, cal)
    return keys


def generation_file_errors(manifest_bytes: bytes, rel_path: str, file_bytes: bytes) -> list[str]:
    """Why ``file_bytes`` is not the file ``rel_path`` of the named generation. Empty means it is.

    ``manifest_bytes`` must hash to :data:`PANEL_MANIFEST_SHA256` and list ``rel_path`` (``prices/<id>.csv``)
    with exactly this size and sha256. Run before :func:`file_input_rows`, so rows only come from sealed bytes.
    """
    if hashlib.sha256(manifest_bytes).hexdigest() != PANEL_MANIFEST_SHA256:
        return ["the manifest is not the named generation's (sha256 differs from PANEL_MANIFEST_SHA256)"]
    try:
        entry = json.loads(manifest_bytes)["files"][rel_path]
    except (ValueError, KeyError, TypeError):
        return [f"the named generation's manifest does not list {rel_path}"]
    errs = []
    if entry.get("bytes") != len(file_bytes):
        errs.append(f"{rel_path}: size differs from the manifest")
    if entry.get("sha256") != hashlib.sha256(file_bytes).hexdigest():
        errs.append(f"{rel_path}: sha256 differs from the manifest")
    return errs


def canonical_payload(payload: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """What an input record keeps: :data:`PAYLOAD_FIELDS` only, in date order, dates as ``YYYY-MM-DD``.

    A date :func:`_row_date` cannot read is kept as served (such rows are refused by :func:`payload_errors`).
    """
    rows = []
    for row in payload:
        kept = {f: row.get(f) for f in PAYLOAD_FIELDS}
        d = _row_date(row)
        if d is not None:
            kept["date"] = d.isoformat()
        rows.append(kept)
    return sorted(rows, key=lambda r: str(r["date"]))


def canonical_rows(payload: Iterable[Mapping[str, Any]]) -> list[list[Any]]:
    """The fields a snapshot keeps, in date order (the bytes the version identity hashes)."""
    return [[row[f] for f in PAYLOAD_FIELDS] for row in canonical_payload(payload)]


def snapshot_digest(entries: Iterable[tuple[InputRequest, Iterable[Mapping[str, Any]]]]) -> str:
    """sha256 identifying a look's input rows: the generation, then every request with its canonical rows."""
    body = sorted(
        ({"perma_ticker": r.perma_ticker, "ticker": r.ticker, "start": r.start.isoformat(),
          "p_prev": r.p_prev.isoformat(), "day0": r.day0.isoformat(), "rows": canonical_rows(p)}
         for r, p in entries),
        key=lambda e: (e["perma_ticker"], e["ticker"], e["start"], e["day0"]),
    )
    data = json.dumps({"version": SNAPSHOT_VERSION, "generation": GENERATION, "entries": body},
                      sort_keys=True, separators=(",", ":"))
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
