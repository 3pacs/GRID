"""The market-state record's ``sectors`` group (market-state/6, #1417): the desk's sector layer, read as an input.

The desk-state job (3pacs/gex ``desk-state/desk_state.py``, schema ``desk-sector-state/1``, #1209) writes one
insert-only row per session close into the ``desk_state`` table of its own SQLite file, the morning after the close.
Owner's decision on #1417 (2026-12-22): the record reads that row as an input, with the row's ``computed_at`` as its
knowledge time. GRID gets no point-in-time source for the sector constituents here.

What is kept (#1417 decision 2): the sector curves, phases and leadership, plus the equal-weight market curve the
sectors are measured against, and the row's provenance. What is dropped, because GRID's record already has it and is
the authority: the Fed balance-sheet phase, the VIX third and spike state and the release calendar. The overnight
rule's gate is a trading rule's output, not market state, and the plain-text ``read`` repeats the dropped parts; both
are dropped too. :data:`EXCLUDED` lists each with its reason, and every group carries that list.

Knowledge time. A row counts for a record only when its ``computed_at`` is before the record's cutoff: strictly
before the end of ``as_of``'s UTC day for the decision record, at or before ``known_by`` for the provisional record
(the same convention as the KXFED rows). A row stamped before its own session's close is refused. ``computed_at`` is
the writer's own clock at insert, outside the hashed body: it is the writer's word, not proof of when the row became
visible, so the record lists this read among its unqualified paths.

Age. The writer computes session S's row the morning after S, so a record for S normally has the previous session's
row. Only the row for S or for the session before S is used (max age 1 session). Anything else, including a late
row (computed after the cutoff) and an older row, makes the group ``unavailable`` with the reason: an older row is
never shown as current. Rows backfilled on 2026-11-15 carry that day's clock, so no record before then has the group.

The SQLite file is named by ``GRID_DESK_STATE_DB`` (``config.py``) and opened read-only (``mode=ro``). No file
configured, a missing file or a failed read leaves the group unavailable; the record still builds. Every statement is
a literal with bound values.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import sqlite3
import urllib.parse
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

UTC = timezone.utc

DESK_SCHEMA = "desk-sector-state/1"
SECTORS_RULE = "desk-sectors/1"
ENV_VAR = "GRID_DESK_STATE_DB"
MAX_AGE_SESSIONS = 1
READ_LIMIT = 10                    # newest rows looked at: enough to name the newest usable one in the reason

# Parts of a desk-sector-state/1 body the group keeps, by part: leaf -> kind.
MARKET_LEAVES = {"members": "count", "trend_pct": "num", "bend_pct": "num", "phase": "text"}
SECTOR_LEAVES = {"group": "text", "members": "count", "trend_pct": "num", "bend_pct": "num", "phase": "text",
                 "relative_trend_pct": "num", "leading": "bool"}
INPUT_LEAVES = {"members_sha256": "text", "labels_sha256": "text", "sector_assignment": "text",
                "unlabelled_members": "count", "curve": "text"}
KEPT_PARTS = ("market", "sectors", "leaders", "laggards", "sectors_rising", "for_session", "inputs")
EXCLUDED: dict[str, str] = {
    "fed_balance_sheet": "duplicates WALCL; the record's liquidity group is the authority (#1417 decision 2)",
    "vix": "duplicates CBOE:VIX; the record's volatility group is the authority (#1417 decision 2)",
    "events": "duplicates the record's events group (the same config/econ_release_dates.json)",
    "overnight_rule": "a trading rule's gate (#1215), not market state",
    "read": "plain-text summary that repeats the excluded parts",
    "market_level_record": "the writer's note that GRID's record is the authority for market-level variables",
}

_ROWS_SQL = ("SELECT data_through, kind, schema, record_json, record_sha256, computed_at FROM desk_state "
             "WHERE data_through <= ? ORDER BY data_through DESC LIMIT ?")
_RANGE_SQL = ("SELECT data_through, kind, schema, record_json, record_sha256, computed_at FROM desk_state "
              "WHERE data_through >= ? AND data_through <= ? ORDER BY data_through")
_NUM_BOUND = 1e9


@dataclass(frozen=True)
class DeskRow:
    """One ``desk_state`` row that passed every check: schema, hash, body shape and an aware ``computed_at``."""

    data_through: date
    kind: str
    computed_at: datetime          # aware UTC
    record_sha256: str
    body: dict[str, Any]


def configured_path() -> str | None:
    """``GRID_DESK_STATE_DB`` from settings, or None when it is blank or settings cannot be read."""
    try:
        from config import settings
    except Exception:  # noqa: BLE001 - the group reads unavailable; the record never fails on configuration
        return None
    value = str(getattr(settings, ENV_VAR, "") or "").strip()
    return value or None


def open_read_only(path: str | Path) -> sqlite3.Connection:
    """The SQLite file opened read-only through a URI (``mode=ro``); FileNotFoundError when it is not a file."""
    p = Path(path)
    if not p.is_file():
        raise FileNotFoundError("desk-state file not found")
    return sqlite3.connect(f"file:{urllib.parse.quote(str(p.resolve()))}?mode=ro", uri=True, timeout=5)


def _clock(raw: Any) -> datetime | None:
    """An aware UTC instant from the writer's ``computed_at`` text; None when absent, unreadable or naive."""
    if not isinstance(raw, str):
        return None
    try:
        ts = datetime.fromisoformat(raw)
    except ValueError:
        return None
    return ts.astimezone(UTC) if ts.utcoffset() is not None else None


def _day(raw: Any) -> date | None:
    if not isinstance(raw, str) or len(raw) != 10:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return None


def _leaf_bad(v: Any, kind: str) -> bool:
    if v is None:
        return False
    if kind == "num":
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return True
        try:
            f = float(v)
        except OverflowError:
            return True
        return not math.isfinite(f) or abs(f) > _NUM_BOUND
    if kind == "count":
        return isinstance(v, bool) or not isinstance(v, int) or not 0 <= v <= _NUM_BOUND
    if kind == "bool":
        return not isinstance(v, bool)
    return not isinstance(v, str)


def _part_problem(part: Any, leaves: dict[str, str], name: str) -> str | None:
    if part is None:
        return None
    if not isinstance(part, dict):
        return f"{name} is not an object"
    for leaf, kind in leaves.items():
        if _leaf_bad(part.get(leaf), kind):
            return f"{name}.{leaf} is not {'a finite number' if kind == 'num' else 'a count' if kind == 'count' else 'true or false' if kind == 'bool' else 'text'}"
    return None


def body_problem(body: Any, row_kind: str, day: str) -> str | None:
    """Why a hash-valid body cannot be folded, or None. Only the kept parts are checked; dropped parts are never read."""
    if not isinstance(body, dict):
        return f"body is a JSON {type(body).__name__}, not an object"
    for f, want in (("schema", DESK_SCHEMA), ("kind", row_kind), ("data_through", day)):
        if body.get(f) != want:
            return f"body's {f} {body.get(f)!r} is not the row's {want!r}"
    sectors = body.get("sectors")
    if not isinstance(sectors, dict) or not sectors or not all(isinstance(k, str) for k in sectors):
        return "sectors is not a non-empty object keyed by sector name"
    for name, sc in sectors.items():
        bad = _part_problem(sc, SECTOR_LEAVES, f"sectors[{name!r}]")
        if bad or sc is None:
            return bad or f"sectors[{name!r}] is not an object"
    for part, leaves in (("market", MARKET_LEAVES), ("inputs", INPUT_LEAVES)):
        bad = _part_problem(body.get(part), leaves, part)
        if bad:
            return bad
    for f in ("leaders", "laggards"):
        v = body.get(f)
        if v is not None and not (isinstance(v, list) and all(isinstance(x, str) and x in sectors for x in v)):
            return f"{f} is not a list of the row's sector names"
    if _leaf_bad(body.get("sectors_rising"), "count"):
        return "sectors_rising is not a count"
    if body.get("for_session") is not None and _day(body.get("for_session")) is None:
        return "for_session is not a YYYY-MM-DD date"
    return None


def parse_row(raw: tuple) -> tuple[DeskRow | None, str | None]:
    """A ``desk_state`` row as (DeskRow, None), or (None, why it is not used)."""
    day_raw, kind, schema, body_raw, sha, computed_raw = raw
    day = _day(day_raw)
    label = f"row for {day_raw}"
    if day is None:
        return None, f"{label}: data_through is not a YYYY-MM-DD date"
    if schema != DESK_SCHEMA:
        return None, f"{label}: schema {schema!r}, not {DESK_SCHEMA}"
    computed = _clock(computed_raw)
    if computed is None:
        return None, f"{label}: computed_at {computed_raw!r} is not an instant with an offset"
    if not isinstance(body_raw, str) or hashlib.sha256(body_raw.encode()).hexdigest() != sha:
        return None, f"{label}: stored hash does not match its body"
    try:
        body = json.loads(body_raw)
    except ValueError:
        return None, f"{label}: body is not JSON"
    bad = body_problem(body, str(kind), day.isoformat())
    if bad:
        return None, f"{label}: {bad}"
    return DeskRow(day, str(kind), computed, str(sha), body), None


def fold(row: DeskRow) -> dict[str, Any]:
    """The kept parts of a row, copied as written (an allow-list: anything not in :data:`KEPT_PARTS` is left out)."""
    b = row.body
    out: dict[str, Any] = {
        "market": {k: (b.get("market") or {}).get(k) for k in MARKET_LEAVES} if b.get("market") is not None else None,
        "sectors": {n: {k: sc.get(k) for k in SECTOR_LEAVES} for n, sc in sorted(b["sectors"].items())},
        "leaders": list(b.get("leaders") or []),
        "laggards": list(b.get("laggards") or []),
        "sectors_rising": b.get("sectors_rising"),
        "for_session": b.get("for_session"),
        "inputs": {k: (b.get("inputs") or {}).get(k) for k in INPUT_LEAVES} if b.get("inputs") is not None else None,
    }
    return copy.deepcopy(out)


def _row_ref(row: DeskRow) -> dict[str, Any]:
    return {"data_through": row.data_through.isoformat(), "kind": row.kind,
            "computed_at": row.computed_at.isoformat(), "record_sha256": row.record_sha256}


def _base(cutoff: datetime, inclusive: bool) -> dict[str, Any]:
    return {"rule": SECTORS_RULE, "source": f"desk_state ({DESK_SCHEMA}), read-only", "config": ENV_VAR,
            "knowledge_time": "the row's computed_at (the writer's clock at insert; not proof of visibility)",
            "cutoff": {"at": cutoff.isoformat(), "inclusive": inclusive},
            "max_age_sessions": MAX_AGE_SESSIONS, "excluded": dict(EXCLUDED)}


def unavailable(cutoff: datetime, inclusive: bool, reason: str, **extra: Any) -> dict[str, Any]:
    return {**_base(cutoff, inclusive), "status": "unavailable", "reason": reason, **extra}


def sectors_group(path: str | None, as_of: date, cutoff: datetime, *, inclusive: bool,
                  previous_session: date | None, session_close: Callable[[date], datetime | None]) -> dict[str, Any]:
    """The ``sectors`` group for the record of ``as_of`` with its availability cutoff.

    ``inclusive``: a row at exactly ``cutoff`` counts (the provisional record's ``known_by``); otherwise it must be
    strictly before (the decision record's end of ``as_of``). ``previous_session``: the XNYS session before
    ``as_of``. ``session_close``: a session's close from the pinned calendar, None outside it.
    """
    if not path:
        return unavailable(cutoff, inclusive, f"{ENV_VAR} is not configured")
    try:
        con = open_read_only(path)
    except FileNotFoundError:
        return unavailable(cutoff, inclusive, "the configured desk-state file does not exist")
    except Exception as exc:  # noqa: BLE001
        return unavailable(cutoff, inclusive, f"desk-state file could not be opened ({type(exc).__name__})")
    try:
        rows = con.execute(_ROWS_SQL, (as_of.isoformat(), READ_LIMIT)).fetchall()
    except Exception as exc:  # noqa: BLE001 - a missing table or a locked file: unavailable, never a crash
        return unavailable(cutoff, inclusive, f"desk_state could not be read ({type(exc).__name__})")
    finally:
        con.close()
    wanted = {d for d in (as_of, previous_session) if d is not None}
    problems: list[str] = []
    for raw in rows:
        row, why = parse_row(raw)
        if row is None:
            problems.append(f"{why}; not used")
            continue
        known = row.computed_at <= cutoff if inclusive else row.computed_at < cutoff
        if not known:
            if row.data_through in wanted:
                problems.append(f"row for {row.data_through} was computed at {row.computed_at.isoformat()}, after the "
                                f"cutoff; not used")
            continue
        close = session_close(row.data_through)
        if close is None:
            problems.append(f"row for {row.data_through}: not a session of the pinned XNYS calendar; not used")
            continue
        if row.computed_at < close:
            problems.append(f"row for {row.data_through} was computed at {row.computed_at.isoformat()}, before that "
                            f"session's close {close.isoformat()}; not used")
            continue
        if row.data_through not in wanted:
            expected = previous_session.isoformat() if previous_session else as_of.isoformat()
            return unavailable(cutoff, inclusive,
                               f"no desk row for {expected} or {as_of.isoformat()} was known by the cutoff; the newest "
                               f"known row, for {row.data_through.isoformat()}, is older than {MAX_AGE_SESSIONS} "
                               f"session and is not shown as current",
                               newest_known_row=_row_ref(row), problems=problems)
        age = 0 if row.data_through == as_of else 1
        return {**_base(cutoff, inclusive), "status": "ok", **_row_ref(row), "age_sessions": age,
                "problems": problems, **fold(row)}
    return unavailable(cutoff, inclusive,
                       f"no desk row for a session on or before {as_of.isoformat()} was known by the cutoff",
                       newest_known_row=None, problems=problems)


# ── Parity: the folded group beside the standalone rows ──────────────────────

COMPARED = ("data_through", "kind", "computed_at", "record_sha256", *KEPT_PARTS)


def parity(records: Iterable[tuple[date, dict[str, Any]]], path: str) -> dict[str, Any]:
    """Compare every stored record's ``sectors`` group with the standalone ``desk_state`` row it names.

    ``records``: (session, stored record) pairs, e.g. from ``intelligence.regime.spells.load_records``. A session is
    compared when its group is ``ok``: the standalone row for the group's ``data_through`` is read again, checked and
    folded, and every compared field must be equal. Sessions without the group, or with it unavailable, are counted
    by reason. ``standalone_rows_in_range`` counts the rows between the first and last compared ``data_through``.
    """
    groups: list[tuple[date, dict[str, Any]]] = []
    absent: Counter[str] = Counter()
    for session, rec in records:
        g = (rec or {}).get("sectors")
        if not isinstance(g, dict):
            absent["no sectors group (record written before market-state/6)"] += 1
        elif g.get("status") != "ok":
            absent[str(g.get("reason") or g.get("status"))] += 1
        else:
            groups.append((session, g))
    out: dict[str, Any] = {"schema": "market-state-sectors-parity/1", "compared": len(groups), "agree": 0,
                           "disagree": [], "not_compared": dict(sorted(absent.items())), "standalone_rows_in_range": 0}
    if not groups:
        return out
    days = sorted(str(g.get("data_through")) for _, g in groups)
    con = open_read_only(path)
    try:
        rows = con.execute(_RANGE_SQL, (days[0], days[-1])).fetchall()
    finally:
        con.close()
    out["standalone_rows_in_range"] = len(rows)
    by_day = {str(r[0]): r for r in rows}
    for session, g in groups:
        raw = by_day.get(str(g.get("data_through")))
        if raw is None:
            out["disagree"].append({"session": session.isoformat(), "data_through": g.get("data_through"),
                                    "why": "no standalone row for that close"})
            continue
        row, why = parse_row(raw)
        if row is None:
            out["disagree"].append({"session": session.isoformat(), "data_through": g.get("data_through"), "why": why})
            continue
        want = {**_row_ref(row), **fold(row)}
        fields = [f for f in COMPARED if g.get(f) != want.get(f)]
        if fields:
            out["disagree"].append({"session": session.isoformat(), "data_through": g.get("data_through"),
                                    "fields": fields})
        else:
            out["agree"] += 1
    return out
