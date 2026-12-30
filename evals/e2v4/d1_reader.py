"""The reader of the forward D1 decision log: the adapter e2-v3 left to a later version (D0 contract §10.9).

It opens one file, the log, read-only and only after its hash chain is verified (``source_log``). Everything else is
passed in by the caller: the window-open receipt, the capture run records, the 8-Ks the store holds, the exchange
calendar's held sessions and the outcome bars. It writes nothing.

**Which events a look reads** (rules 2, 3, 7 and 9), :func:`cell_events`:

* the family's window only: day 0 on or after W₀;
* every class whose held day +h is on or before ``matured_through``, the last session matured by rule 7's capture
  clock (:func:`matured_through`);
* a decision counts as made only when an append receipt proves its line was on disk before its entry open
  (:func:`load`); without one it is input-excluded as late;
* and every 8-K of the family that the store holds and the log does not. A decision that was not logged between D and
  the entry open was not made in time, so the event is input-excluded as late (rule 3). That covers an 8-K stored after
  D, a session whose universe run or writer did not run, and a record the log's reader refused.

**The look trigger** (rule 7), :func:`trigger`: 200 matured top-quintile events, 60 distinct event weeks among them
and power of at least 0.5, counting only horizons whose bars are all stored. It is told which bars are stored and
never sees a price.

**The look**, :func:`look`: e2-v3's ``cell`` over those events, with ``d1.controls.v1`` beside it. The runner opens it
only through ``analysis/d1_look_gate.py``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from evals.e2.adapters import build_view
from evals.e2v3 import STREAM
from evals.e2v3 import d1_outcome as O
from evals.e2v3 import d1_rule as R
from evals.e2v3 import d1_stream as T
from evals.e2v4 import VERSION
from evals.e2v4 import d1_controls as C
from evals.e2v4.source_log import ChainError, digest, sha256_hex, verify

WINDOW_SCHEMA = "d1-window-open/1"
#: ``Bars[id][session]``: the bar rule 8 uses, or no entry when it is not stored. An id is a Tiingo permanent id or a
#: fund's ticker.
Bars = Mapping[str, Mapping[date, O.Bar]]
SPY = "SPY"
LATE = "late"


# ---------------------------------------------------------------------------------------------- the window


def breakpoints_sha256(family: str, breakpoints: Sequence[str]) -> str:
    """The hash a read decision names its family's sealed breakpoints by."""
    return digest({"family": family, "breakpoints": list(breakpoints)})


@dataclass(frozen=True)
class Window:
    """One family's open window, from its committed window-open receipt (rule 2)."""

    family: str
    w0: date
    breakpoints: tuple[Decimal, ...]
    breakpoints_sha256: str

    @classmethod
    def from_receipt(cls, receipt: Mapping[str, Any]) -> Window:
        """Refuses (``ValueError``) a receipt that does not state an opened window: the family, W₀ after the seal,
        four strictly increasing breakpoints under their hash, revision 10's body and the owner's own approval."""
        if receipt.get("schema") != WINDOW_SCHEMA:
            raise ValueError(f"window-open receipt: schema is not {WINDOW_SCHEMA}")
        family = receipt.get("family")
        if family not in T.FAMILIES:
            raise ValueError(f"window-open receipt: family must be one of {T.FAMILIES}")
        if receipt.get("prereg_sha256") != prereg_sha256():
            raise ValueError("window-open receipt: prereg_sha256 is not the signed contract body's")
        approval = receipt.get("owner_approval")
        if not isinstance(approval, str) or not approval.strip():
            raise ValueError("window-open receipt: owner_approval must quote the owner's yes to open this window")
        w0 = date.fromisoformat(str(receipt.get("w0")))
        if w0 <= date.fromisoformat(str(receipt.get("sealed_session"))):
            raise ValueError("window-open receipt: W0 must be after the sealing session (rule 2)")
        raw = receipt.get("breakpoints")
        if not isinstance(raw, list) or len(raw) != 4 or not all(isinstance(b, str) for b in raw):
            raise ValueError("window-open receipt: breakpoints must be four decimal strings")
        try:
            values = tuple(Decimal(b) for b in raw)
        except InvalidOperation:
            raise ValueError("window-open receipt: a breakpoint is not a decimal") from None
        if not all(b.is_finite() for b in values) or not values[0] < values[1] < values[2] < values[3]:
            raise ValueError("window-open receipt: breakpoints must be finite and strictly increasing")
        sha = breakpoints_sha256(family, raw)
        if receipt.get("breakpoints_sha256") != sha:
            raise ValueError("window-open receipt: breakpoints_sha256 does not hash the breakpoints")
        return cls(family, w0, values, sha)

    def quintile(self, strength: Decimal) -> int:
        """1 + the breakpoints at or below ``strength`` (§5.1's ties)."""
        return 1 + sum(1 for b in self.breakpoints if b <= strength)


def prereg_sha256() -> str:
    return R.rules()["streams"][STREAM]["prereg_sha256"]


# ---------------------------------------------------------------------------------------------- the log


@dataclass(frozen=True)
class Log:
    decisions: tuple[T.Decision, ...]
    activity: dict
    head_sha256: str | None
    issuers_rekeyed: int


def one_cluster_per_security(decisions: Iterable[T.Decision]) -> tuple[list[T.Decision], int]:
    """Every read decision of a security carries the first issuer CIK logged for it; and how many were changed."""
    first: dict[str, str] = {}
    out, changed = [], 0
    for d in decisions:
        if d.cls == T.READ and first.setdefault(d.perma, d.issuer_cik) != d.issuer_cik:
            d, changed = replace(d, issuer_cik=first[d.perma]), changed + 1
        out.append(d)
    return out, changed


def _late(d: T.Decision) -> T.Decision:
    return T.Decision(d.prediction_id, d.accession, d.family, d.horizon, d.day0, d.entry_date, d.exit_date,
                      d.decided_at, d.run_at, T.EXCLUDED, exclusion_kind=LATE)


def _on_disk(pairs: Sequence[tuple[bytes, dict]], receipts: Iterable[Mapping[str, Any]], now: datetime
             ) -> dict[str, datetime]:
    """When each prediction's line was proven on disk. A receipt names the last line then in the log, so it proves
    every line up to it. A receipt for a line this log does not hold proves nothing."""
    proven: dict[str, datetime] = {}
    for r in receipts:
        at = datetime.fromisoformat(r["completed_db"]).astimezone(UTC)
        if at <= now:
            proven[r["through_sha256"]] = min(at, proven.get(r["through_sha256"], at))
    out: dict[str, datetime] = {}
    best: datetime | None = None
    for line, record in reversed(pairs):
        at = proven.get(sha256_hex(line))
        best = at if best is None else best if at is None else min(at, best)
        if best is not None and record.get("prediction_id"):
            out[record["prediction_id"]] = best  # the first line of a repeated id is the one read, and is set last
    return out


def load(path: Path, now: datetime, receipts: Iterable[Mapping[str, Any]]) -> Log:
    """The log's decisions written at or before ``now``. ``receipts`` are the writer's ``append_receipt`` records
    (``through_sha256``, ``completed_db``). A decision with no receipt before its entry open is input-excluded as
    late, whatever its class. Raises :class:`ChainError` on a broken chain or a wrong header, and for a log that does
    not exist: no log is not an empty log."""
    if not Path(path).is_file():
        raise ChainError(f"{Path(path).name}: no decision log")
    pairs = verify(path, prereg_sha256=prereg_sha256())
    head = pairs[0][1] if pairs else {}
    if (head.get("kind"), head.get("format"), head.get("stream")) != ("header", T.FORMAT, STREAM):
        raise ChainError(f"{Path(path).name}: first record is not an {T.FORMAT} header for {STREAM}")
    view = build_view(STREAM, path, pairs, now)
    got = T.read(view.records)
    at = _on_disk(pairs, receipts, now)
    kept = [d if d.prediction_id in at and at[d.prediction_id] < T.entry_open(d.entry_date) else _late(d)
            for d in got.decisions]
    late = sum(new is not old for new, old in zip(kept, got.decisions, strict=True))
    decisions, rekeyed = one_cluster_per_security(kept)
    return Log(tuple(decisions), {**got.activity(), "records_after_now": view.total_records - len(view.records),
                                  "not_proven_on_disk_before_entry": late},
               view.head_sha256, rekeyed)


# ---------------------------------------------------------------------------------------------- maturity


def capture_ends(captures: Iterable[Mapping[str, Any]], now: datetime) -> list[tuple[datetime, datetime]]:
    """The start and end of every capture that can mature a session (:func:`matured_through`), oldest end first."""
    ran = [tuple(datetime.fromisoformat(c[k]).astimezone(UTC) for k in ("ended_db", "started_db")) for c in captures
           if c.get("mode") == "daily" and c.get("scheduled") is True and c.get("status") in ("OK", "PARTIAL")]
    return [(start, end) for end, start in sorted(ran) if end <= now]


def matured_through(captures: Iterable[Mapping[str, Any]], held: Sequence[date], now: datetime) -> date | None:
    """The last held session a horizon may end on and be matured (rule 7): one after whose 20:00 New York time a
    scheduled ``daily`` price capture started and ran (``OK`` or ``PARTIAL``) and ended by ``now``. ``captures`` are the
    capture's ``run_end`` records. A failed run, or one started by hand, matures nothing."""
    ran = [start for start, _ in capture_ends(captures, now)]
    if not ran:
        return None
    last = max(ran)
    return max((day for day in held if T.deadline(day) < last), default=None)


# ---------------------------------------------------------------------------------------------- a cell's events


@dataclass(frozen=True)
class StoredEvent:
    """An 8-K of a D1 family that the filing store holds by the look (its accession, family and day 0)."""

    accession: str
    family: str
    day0: date


def cell_events(decisions: Iterable[T.Decision], window: Window, horizon: int, *, stored: Iterable[StoredEvent],
                matured: date, held: Sequence[date]) -> tuple[list[T.Decision], dict]:
    """The events one cell's look reads (module docstring), and what was added or left out.

    Refuses a read decision that does not carry the window's sealed breakpoints, or whose quintile they do not give:
    the log then holds a bucket the contract never set."""
    mine = [d for d in decisions if d.cell == (window.family, horizon)]
    inside = [d for d in mine if d.day0 >= window.w0]
    for d in inside:
        if d.cls == T.READ and (d.breakpoints_sha256 != window.breakpoints_sha256
                                or d.quintile != window.quintile(d.strength)):
            raise ValueError(f"{d.prediction_id}: its quintile is not the one the window's sealed breakpoints give")
    logged = {d.accession for d in mine}
    through = [day for day in held if day <= matured]
    absent = []
    for e in sorted(set(stored), key=lambda e: e.accession):
        if e.family != window.family or e.day0 < window.w0 or e.accession in logged or e.day0 not in through:
            continue
        span = [day for day in through if day > e.day0][:horizon]
        if len(span) == horizon:
            d = T.deadline(e.day0)
            absent.append(T.Decision(T.prediction_id(e.accession, horizon), e.accession, e.family, horizon, e.day0,
                                     span[0], span[-1], d, d, T.EXCLUDED, exclusion_kind=LATE))
    events = R.look_events(inside, window.family, horizon, matured, held) + absent
    return events, {"before_window": len(mine) - len(inside), "not_in_log_counted_late": len(absent)}


def cohort_sha256(events: Iterable[T.Decision]) -> str:
    """The hash that freezes a cell's events: each one's id, class, kind and bucket."""
    return digest(sorted([d.prediction_id, d.cls, d.exclusion_kind, d.side, d.quintile, d.perma, d.issuer_cik]
                         for d in events))


# ---------------------------------------------------------------------------------------------- the trigger


def _sessions_of(d: T.Decision, held: Sequence[date]) -> list[date]:
    return O.held_span(d.day0, d.horizon, held)


def bars_needed(events: Sequence[T.Decision], *, matured: date, held: Sequence[date],
                placebo: bool) -> dict[str, set[date]]:
    """Every bar key a look over ``events`` reads: the stock's, its sector fund's and SPY's, with the placebo's
    shifted spans when ``placebo``."""
    through = [day for day in held if day <= matured]
    reads = [d for d in events if d.cls == T.READ]
    if placebo:
        reads = reads + [d for s in C.SHIFTS
                         for d in C.placebo_events(events, s, matured_through=matured, held=held)[0]]
    out: dict[str, set[date]] = {}
    for d in reads:
        for ident in (d.perma, d.sector_etf, SPY):
            out.setdefault(ident, set()).update(_sessions_of(d, through))
    return out


def trigger(events: Sequence[T.Decision], window: Window, horizon: int, *, matured: date, held: Sequence[date],
            stored_bars: Mapping[str, set[date]]) -> dict:
    """Rule 7's counts for one cell at the session ``matured`` was reached. ``stored_bars`` names the stored bars'
    keys only. ``state`` is ``MET``, ``WAITING`` or, once ``matured`` is past 156 weeks after W₀,
    ``STOP_UNDERPOWERED`` whatever the counts are by then."""
    spec = C.rules()["look_trigger"]
    through = [day for day in held if day <= matured]

    def complete(d: T.Decision) -> bool:
        need = set(_sessions_of(d, through))
        return all(need <= stored_bars.get(i, set()) for i in (d.perma, d.sector_etf, SPY))

    ready = [d for d in events if d.cls == T.READ and complete(d)]
    top = [d for d in ready if d.quintile == int(R.rule()["top_quintile"])]
    weeks = {R.event_week(d.day0) for d in top}
    power = powered(len(top), len(ready), horizon)
    met = {"top_quintile_events": len(top) >= spec["top_quintile_events"],
           "top_quintile_event_weeks": len(weeks) >= spec["top_quintile_event_weeks"], "power": power}
    limit = window.w0 + timedelta(weeks=int(spec["limit_weeks"]))
    state = "STOP_UNDERPOWERED" if matured > limit else "MET" if all(met.values()) else "WAITING"
    return {"family": window.family, "horizon": horizon, "matured_through": matured.isoformat(), "state": state,
            "matured_read_events": len(ready), "matured_top_quintile_events": len(top),
            "top_quintile_event_weeks": len(weeks), "met": met,
            "read_events_waiting_for_a_bar": sum(d.cls == T.READ for d in events) - len(ready),
            "limit_date": limit.isoformat()}


def powered(n_top: int, n_all: int, horizon: int) -> bool:
    """Rule 7: effect >= z * sigma * sqrt(design effect * (1/n_T - 1/n_A)), in exact decimals (both sides squared)."""
    if n_top < 1:
        return False
    spec = C.rules()["look_trigger"]
    sigma, effect = Decimal(spec["sigma"][str(horizon)]), Decimal(spec["effect"][str(horizon)])
    z, deff = Decimal(spec["z"]), Decimal(spec["design_effect"])
    return effect ** 2 * n_top * n_all >= (z * sigma) ** 2 * deff * (n_all - n_top)


# ---------------------------------------------------------------------------------------------- the look


def _outcome(d: T.Decision, bars: Bars, held: Sequence[date], stopped: Callable[[T.Decision], str | None]) -> O.Outcome:
    stock, etf, spy = (bars.get(i, {}) for i in (d.perma, d.sector_etf, SPY))
    got = O.outcome(d, held, stock, etf, spy)
    if got.cause == O.MISSING_BAR and any(day not in stock for day in _sessions_of(d, held)):
        cause = stopped(d)
        if cause is not None:
            return O.outcome(d, held, stock, etf, spy, stopped=cause)
    return got


def look(events: Sequence[T.Decision], logged: Sequence[T.Decision], *, matured: date, held: Sequence[date],
         bars: Bars, stopped: Callable[[T.Decision], str | None]) -> dict:
    """One cell's look: e2-v3's result with ``d1.controls.v1`` beside it. ``stopped`` gives the cause a stored filing
    states for a company that stopped trading, or ``None``; it is asked only about a stock with a bar missing."""
    through = [day for day in held if day <= matured]

    def outcomes(ds: Iterable[T.Decision]) -> dict[str, O.Outcome]:
        return {d.prediction_id: _outcome(d, bars, through, stopped) for d in ds if d.cls == T.READ}

    main = outcomes(events)
    cell = R.cell(events, main, matured_through=matured, held=held)
    arms = {s: outcomes(C.placebo_events(events, s, matured_through=matured, held=held)[0]) for s in C.SHIFTS}
    beside = C.controls(events, main, arms, logged=logged, matured_through=matured, held=held)
    return {"e2_version": VERSION, "cell": cell, "controls": beside,
            "controls_note": "e2-v3's known_gaps are answered here by d1.controls.v1; neither control is judged"}
