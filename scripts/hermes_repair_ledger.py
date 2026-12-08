"""One per-source repair ledger for every Hermes repair path (slice B, PR 1).

Three paths repair a failing or stale source by running its puller once
(``scripts.hermes_fixers._retry_source``, through ``ingestion.puller_run``):

- ``hermes_fixers.diagnose_and_fix_pulls`` (failed pulls, every cycle);
- the stale refresh in ``hermes_operator`` (step 2b, every cycle);
- the ``REPULL:<source>`` command the self-diagnostics LLM can issue.

Before this module each path read and wrote its own subset of about a dozen
module dicts and an in-memory cooldown table, in its own order and with its
own spelling of the source's key. REPULL ignored the long and deterministic
skips and never counted its failures; the stale refresh did not honour
``repair_hold_reason`` (GRID #1492's class); a budget stop counted as a
failure on one path only; the in-flight guard keyed sources differently
from everything else.

Now every path asks the same two questions of the same object:

- ``admit(source, now)`` -> ``Admit`` or ``Refuse(reason)``: may a repair
  start? One rule, in one order: held (``hold_reason`` or
  ``repair_hold_reason``), recovered since the failure, too slow for a
  repair, deterministic or long skip, ordinary cooldown, already in flight.
- ``record(source, outcome, now)``: what the attempt turned out to be. One
  rule per outcome kind (``Outcome``), the same on every path:
  ``recovered`` (a completed check: a fresh pull or no new data),
  ``failed`` (counted toward the long skip), ``budget_stopped`` (cooldown
  only), ``deterministic`` (code defect or unusable key: a skip),
  ``no_handler`` (a skip, no cooldown attempt), ``overran`` (the per-source
  cap) and ``blacklisted`` (an operator's COOLDOWN_SOURCE).

``claim``/``release``/``owns`` are the in-flight half of admission: the one
atomic check-and-set ``_retry_source`` makes before it starts a pull, so two
workers can never pull one source at once whichever path started them.

Live state is a fold: each source's ``SourceState`` is what folding its
events one at a time leaves (``fold``). The four kinds that are stored
(``repair_failed``, ``long_skip``, ``recovered``, ``cleared``; table
``hermes_repair_events``, unchanged) fold through
``hermes_repair_store.apply_event``, the same function a restart replays
them with, so the running process and a restarted one cannot disagree. The
ordinary cooldown, deterministic skips and in-flight claims fold too but
are not stored, exactly as before (persistence is unchanged: no new table,
column or migration).

Adapters: ``hermes_repair_store.RepairEventStore`` (PostgreSQL) in
production and ``hermes_repair_store.MemoryEventStore`` (one process) in
tests. With neither available the ledger keeps everything in memory and
says so once.

One key per source everywhere (``source_key``): case, surrounding space,
and spaces or hyphens as underscores, so "Asset Registries" and
"asset_registries" are one ledger entry, one cooldown, one in-flight claim
and one repair backlog.
"""
from __future__ import annotations

import copy
import re
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from loguru import logger as log

from scripts.hermes_health import (
    SOURCE_COOLDOWN_MINUTES,
    SOURCE_MAX_CONSECUTIVE_FAILS,
    TIMEOUT_BLACKLIST_HOURS,
)
from scripts import hermes_repair_store as _store
from scripts.hermes_repair_store import LOOKBACK_DAYS, RepairEvent, Rules, SourceHistory, apply_event
from utils.redaction import redact_secrets

# A deterministic failure (code or wiring defect, unusable key, no handler)
# is not retried for this long. A deploy restarts the daemon, which forgets
# these skips (they are not stored), so a fix is retried on the first pass.
DETERMINISTIC_FAILURE_COOLDOWN_SECONDS = 12 * 3600.0
# A source whose repair fails this many times in a row with the same
# (digit-normalized) reason is treated as dead/retired, not transient: it
# gets a long skip that doubles per repeat (Baltic_Exchange "5 of 5 items
# failed" was retried 30-56x/day under the ordinary 30-min/6h backoff).
REPEATED_FAILURE_THRESHOLD = 3
REPEATED_FAILURE_COOLDOWN_SECONDS = 24 * 3600.0
REPEATED_FAILURE_MAX_COOLDOWN_SECONDS = 7 * 24 * 3600.0
# What an overrun of the per-source cap is counted as. No digits and no
# source name, so every overrun of one source is "the same failure".
REPAIR_OVERRAN_REASON = "repair exceeded the per-source cap"
# The ordinary cooldown escalates to this many minutes after
# SOURCE_MAX_CONSECUTIVE_FAILS failed attempts in a row.
ESCALATED_COOLDOWN_MINUTES = 360
# Re-emit a throttled store warning at most this often.
WARNING_INTERVAL_SECONDS = 3600.0

# Refusal reasons, in the order admit() checks them.
HELD = "held"
RECOVERED_SINCE = "recovered_since"
TOO_SLOW = "too_slow"
SKIP = "skip"
COOLDOWN = "cooldown"
IN_FLIGHT = "in_flight"
REFUSALS = (HELD, RECOVERED_SINCE, TOO_SLOW, SKIP, COOLDOWN, IN_FLIGHT)

# Outcome kinds record() accepts.
RECOVERED = "recovered"
FAILED = "failed"
BUDGET_STOPPED = "budget_stopped"
DETERMINISTIC = "deterministic"
NO_HANDLER = "no_handler"
OVERRAN = "overran"
BLACKLISTED = "blacklisted"
OUTCOMES = (RECOVERED, FAILED, BUDGET_STOPPED, DETERMINISTIC, NO_HANDLER, OVERRAN, BLACKLISTED)


def source_key(name: Any) -> str:
    """The one key for a source, on every path and in every table."""
    return str(name or "").strip().lower().replace(" ", "_").replace("-", "_")


def fingerprint(reason: Any) -> str:
    """The reason the repeated-failure rule compares: redacted, digits as N.

    Redacted first: stored rows carry no secret, and a restart must compare
    the next failure with the same text ("5 of 5 items" == "4 of 4 items").
    """
    return re.sub(r"\d+", "N", redact_secrets(str(reason or "")))[:200]


def repair_rules() -> Rules:
    """The repeated-failure rule's numbers (live and replayed alike)."""
    return Rules(REPEATED_FAILURE_THRESHOLD, REPEATED_FAILURE_COOLDOWN_SECONDS,
                 REPEATED_FAILURE_MAX_COOLDOWN_SECONDS)


def held_source_names() -> dict[str, str]:
    """Keys of registry entries Hermes must not repair -> the reason.

    A held puller (``hold_reason``) never runs again, so its last failures
    cannot be repaired and must not be retried, diagnosed or key-checked
    (TIINGO_FUNDAMENTALS stayed on the failed list for a day after its
    2026-11-08 retirement). An entry with ``repair_hold_reason`` still runs on
    its schedule, and that run is its only repair: etf_flows, whose repair
    retries re-ran the whole 13F pass as unlogged, overlapping writers
    (GRID #1492). Every alias of the entry is held.
    """
    try:
        from ingestion.smart_scheduler import (
            PULLER_REGISTRY, SMART_PULL_LOG_PREFIX, catalog_name_for,
        )
    except Exception:
        return {}
    held: dict[str, str] = {}
    for entry in PULLER_REGISTRY:
        reason = entry.get("hold_reason") or entry.get("repair_hold_reason")
        if not reason:
            continue
        name = entry["name"]
        for alias in (name, catalog_name_for(name), SMART_PULL_LOG_PREFIX + name):
            held[source_key(alias)] = reason
    return held


def _utc(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _thread_is_alive(ident: int | None) -> bool:
    """True if a live thread with this identity still exists: a claim whose
    thread is gone does not block repairs of its source forever."""
    if ident is None:
        return False
    return any(t.ident == ident and t.is_alive() for t in threading.enumerate())


@dataclass(frozen=True)
class Admit:
    """A repair may start. ``consecutive_fails`` sets the repair window."""

    consecutive_fails: int = 0


@dataclass(frozen=True)
class Refuse:
    """A repair must not start, and why (``reason`` is one of REFUSALS)."""

    reason: str
    detail: str = ""
    age_s: float | None = None   # in flight: how long the running repair has run


@dataclass(frozen=True)
class Outcome:
    """What one repair attempt turned out to be (``kind`` is one of OUTCOMES).

    ``counted`` matters for ``overran`` only: an overrun counts toward the
    long skip only when the source had the whole per-source cap.
    """

    kind: str
    reason: str = ""
    counted: bool = True


@dataclass
class LocalEvent:
    """An event folded into the ledger but not stored (persistence unchanged)."""

    kind: str                     # "attempt", "skip", "blacklist"
    at: datetime
    success: bool = False
    reason: str | None = None
    until: datetime | None = None


@dataclass
class InFlight:
    token: int
    thread: int | None
    started: datetime


@dataclass
class SourceState:
    """One source's repair state: what folding its events has left."""

    name: str
    history: SourceHistory = None  # type: ignore[assignment]
    last_attempt: datetime | None = None
    consecutive_fails: int = 0
    last_error: str | None = None
    blacklisted_until: datetime | None = None
    last_started: datetime | None = None
    in_flight: InFlight | None = None

    def __post_init__(self) -> None:
        if self.history is None:
            self.history = SourceHistory(source_name=self.name)


def fold(state: SourceState, event: RepairEvent | LocalEvent, *, rules: Rules) -> SourceState:
    """Fold one event into one source's state. The only place state changes."""
    if isinstance(event, RepairEvent):
        state.history = apply_event(state.history, event, rules=rules)
        if event.event == "cleared":
            # An operator clear drops the ordinary cooldown too: retry now.
            state.last_attempt = state.last_error = state.blacklisted_until = None
            state.consecutive_fails = 0
        return state
    if event.kind == "attempt":
        state.last_attempt = event.at
        if event.success:
            state.consecutive_fails = 0
            state.last_error = None
            state.blacklisted_until = None
        else:
            state.consecutive_fails += 1
            state.last_error = event.reason
    elif event.kind == "skip":
        state.history.skip_until = event.until
        state.history.skip_reason = (event.reason or "")[:300]
    elif event.kind == "blacklist":
        state.blacklisted_until = event.until
        state.last_attempt = event.at
    else:
        raise ValueError(f"unknown ledger event {event.kind!r}")
    return state


def cooldown_reason(state: SourceState, now: datetime) -> str | None:
    """Why the ordinary cooldown refuses a repair now, or None."""
    if state.blacklisted_until is not None and now < state.blacklisted_until:
        return f"blacklisted until {state.blacklisted_until.isoformat()}"
    if state.last_attempt is None:
        return None
    fails = state.consecutive_fails
    minutes = SOURCE_COOLDOWN_MINUTES if fails < SOURCE_MAX_CONSECUTIVE_FAILS else ESCALATED_COOLDOWN_MINUTES
    if (now - state.last_attempt).total_seconds() / 60 < minutes:
        return f"in cooldown ({fails} consecutive fails)"
    return None


def _open_postgres_store(engine: Any) -> Any:
    return _store.RepairEventStore(engine)


class RepairLedger:
    """Every repair path's admission and outcome, one source at a time.

    ``holds()`` -> {key: reason} and ``slow(source, engine)`` -> reason or
    None are the two policies admission reads from outside (the scheduler
    registry and pull_log). ``open_store(engine)`` opens the event store
    adapter on the first ``sync``.
    """

    def __init__(
        self,
        *,
        open_store: Callable[[Any], Any] | None = None,
        holds: Callable[[], dict[str, str]] | None = held_source_names,
        slow: Callable[[str, Any], str | None] | None = None,
        rules: Rules | None = None,
    ) -> None:
        self.open_store = open_store or _open_postgres_store
        self.holds = holds or (lambda: {})
        self.slow = slow
        self.rules = rules or repair_rules()
        self.engine: Any = None
        self.store: Any = None
        self._store_engine: Any = None
        self._restored = False
        self._clear_ids: set[int] = set()
        self._states: dict[str, SourceState] = {}
        self._lock = threading.RLock()
        self._tokens = 0
        self._warned: dict[str, datetime] = {}

    # ── admission ─────────────────────────────────────────────────────────

    def admit(self, source: str, now: datetime, *, failed_at: Any = None) -> Admit | Refuse:
        """May a repair of ``source`` start at ``now``? One rule, one order.

        ``failed_at``: the failure being repaired, when the caller knows it
        (the failed-pull query does; a stale source or an LLM command has
        none). A repair that completed a check after it refuses the repair.
        """
        key = source_key(source)
        held = self.holds().get(key)
        if held:
            return Refuse(HELD, held)
        with self._lock:
            st = self._states.get(key)
            recovered_at = st.history.recovered_at if st is not None else None
        failed = _utc(failed_at)
        if failed is not None and recovered_at is not None and recovered_at > failed:
            return Refuse(RECOVERED_SINCE, f"a repair completed a check at {recovered_at.isoformat()}")
        if self.slow is not None and self.engine is not None:
            slow = self.slow(source, self.engine)
            if slow:
                return Refuse(TOO_SLOW, slow)
        with self._lock:
            st = self._states.get(key)
            if st is None:
                return Admit(0)
            hist = st.history
            if hist.skip_until is not None and hist.skip_until > now:
                return Refuse(SKIP, hist.skip_reason or "")
            cooling = cooldown_reason(st, now)
            if cooling:
                return Refuse(COOLDOWN, cooling)
            claim = st.in_flight
            if claim is not None and _thread_is_alive(claim.thread):
                age = (now - claim.started).total_seconds()
                return Refuse(IN_FLIGHT, f"repair already in flight (age {age:.0f}s)", round(age, 1))
            return Admit(st.consecutive_fails)

    def claim(self, source: str, now: datetime, *, thread: int | None = None) -> int | Refuse:
        """Take ``source``'s in-flight slot, atomically; a token or Refuse(in_flight).

        The repair that holds the token is the only one that may publish for
        the source; ``release`` with the same token frees it. A claim whose
        thread has died is taken over.
        """
        key = source_key(source)
        with self._lock:
            st = self._state(key, source)
            current = st.in_flight
            if current is not None and _thread_is_alive(current.thread):
                age = (now - current.started).total_seconds()
                return Refuse(IN_FLIGHT, f"repair already in flight (age {age:.0f}s)", round(age, 1))
            self._tokens += 1
            st.in_flight = InFlight(self._tokens, threading.get_ident() if thread is None else thread, now)
            st.last_started = now
            return self._tokens

    def owns(self, source: str, token: int) -> bool:
        with self._lock:
            st = self._states.get(source_key(source))
            return st is not None and st.in_flight is not None and st.in_flight.token == token

    def release(self, source: str, token: int) -> None:
        with self._lock:
            st = self._states.get(source_key(source))
            if st is not None and st.in_flight is not None and st.in_flight.token == token:
                st.in_flight = None

    # ── outcomes ──────────────────────────────────────────────────────────

    def record(self, source: str, outcome: Outcome, now: datetime) -> bool:
        """Record what an attempt turned out to be. True when it tripped a long skip.

        Stored events are written in one transaction holding the source's
        store lock, after any operator clear for the source this process has
        not applied yet, so a failure after a clear starts a new count.
        """
        if outcome.kind not in OUTCOMES:
            raise ValueError(f"unknown repair outcome {outcome.kind!r}")
        key = source_key(source)
        tripped = {"value": False}

        def transition() -> list[dict[str, Any]]:
            with self._lock:
                st = self._state(key, source)
                rows: list[dict[str, Any]] = []
                kind, reason = outcome.kind, outcome.reason
                if kind == RECOVERED:
                    fold(st, LocalEvent("attempt", now, success=True), rules=self.rules)
                    rows.append(self._fold_stored(st, key, source, now, "recovered", occurred_at=now))
                elif kind == FAILED:
                    fold(st, LocalEvent("attempt", now, reason=reason), rules=self.rules)
                    rows += self._count_failure(st, key, source, reason, now, tripped)
                elif kind == BUDGET_STOPPED:
                    fold(st, LocalEvent("attempt", now, reason=reason or "budget"), rules=self.rules)
                elif kind == DETERMINISTIC:
                    fold(st, LocalEvent("attempt", now, reason=reason), rules=self.rules)
                    self._skip(st, source, reason, now, DETERMINISTIC_FAILURE_COOLDOWN_SECONDS)
                elif kind == NO_HANDLER:
                    self._skip(st, source, f"no retry handler: {reason}", now,
                               DETERMINISTIC_FAILURE_COOLDOWN_SECONDS)
                elif kind == OVERRAN:
                    fold(st, LocalEvent("attempt", now, reason=reason or REPAIR_OVERRAN_REASON),
                         rules=self.rules)
                    if outcome.counted:
                        rows += self._count_failure(st, key, source, REPAIR_OVERRAN_REASON, now, tripped)
                elif kind == BLACKLISTED:
                    fold(st, LocalEvent("blacklist", now,
                                        until=now + timedelta(hours=TIMEOUT_BLACKLIST_HOURS)),
                         rules=self.rules)
                    log.warning("Source {s} blacklisted for {h}h", s=source, h=TIMEOUT_BLACKLIST_HOURS)
                return rows

        self._persist(key, source, transition)
        return tripped["value"]

    def _fold_stored(self, st: SourceState, key: str, name: str, now: datetime, event: str,
                     **fields: Any) -> dict[str, Any]:
        """Fold one event that will be stored, and return its row."""
        ev = RepairEvent(0, now, key, name, event, fields.get("fingerprint"), fields.get("reason"),
                         fields.get("skip_until"), fields.get("strikes"), fields.get("occurred_at"), 0)
        fold(st, ev, rules=self.rules)
        return dict(event=event, **fields)

    def _count_failure(self, st: SourceState, key: str, name: str, reason: str, now: datetime,
                       tripped: dict[str, bool]) -> list[dict[str, Any]]:
        fp = fingerprint(reason)
        text = redact_secrets(str(reason or ""))
        before = st.history.repeated[2] if st.history.repeated else 0
        rows = [self._fold_stored(st, key, name, now, "repair_failed", fingerprint=fp, reason=text)]
        strikes = st.history.repeated[2] if st.history.repeated else 0
        if strikes > before:
            # One transaction: a crash cannot store the tripping failure without its skip.
            hist = st.history
            rows.append(self._fold_stored(st, key, name, now, "long_skip", fingerprint=fp,
                                          reason=hist.skip_reason, skip_until=hist.skip_until,
                                          strikes=strikes))
            tripped["value"] = True
            log.warning(
                "Repair for {s} fails deterministically ({r}) — not retrying for {h:.0f}h",
                s=name, r=(hist.skip_reason or "")[:200],
                h=(hist.skip_until - now).total_seconds() / 3600,
            )
        return rows

    def _skip(self, st: SourceState, name: str, reason: str, now: datetime, seconds: float) -> None:
        fold(st, LocalEvent("skip", now, reason=reason, until=now + timedelta(seconds=seconds)),
             rules=self.rules)
        log.warning(
            "Repair for {s} fails deterministically ({r}) — not retrying for {h:.0f}h",
            s=name, r=reason[:200], h=seconds / 3600,
        )

    # ── the event store ───────────────────────────────────────────────────

    def _persist(self, key: str, name: str, transition: Callable[[], list[dict[str, Any]]]) -> None:
        """Run ``transition`` (fold, return rows to store) in the stored order.

        Best effort: if the store cannot be used the transition still runs in
        memory and a throttled warning says the event is not stored.
        """
        store = self.store
        if store is None:
            transition()
            return
        applied = False
        try:
            with store.locked(key) as conn:
                since = datetime.now(timezone.utc) - timedelta(days=LOOKBACK_DAYS)
                for ev in store.read_clears_for(conn, key, since):
                    self._apply_clear(ev)
                rows = transition()
                applied = True
                written = store.insert(conn, [dict(r, source_key=key, source_name=name) for r in rows]) \
                    if rows else []
        except Exception as exc:
            self._warn("repair_store_write",
                       "Repair event not stored ({kind}); Hermes keeps it in memory only until restart",
                       kind=type(exc).__name__)
            if not applied:
                transition()
            return
        with self._lock:
            st = self._state(key, name)
            for _event_id, seq in written:
                if seq > st.history.last_seq:
                    st.history.last_seq = seq

    def _apply_clear(self, ev: RepairEvent) -> bool:
        """Apply an operator clear where the stored order puts it.

        A clear numbered at or below the newest event this process knows for
        the source was followed by that event: a replay would apply the clear
        first and the later event on top of it, so here it is superseded and
        changes nothing. Marking the clear seen and applying it are one step
        under one lock. Returns True when it cleared.
        """
        with self._lock:
            self._clear_ids.add(ev.id)
            st = self._state(ev.source_key, ev.source_name)
            superseded = ev.seq <= st.history.last_seq
            if not superseded:
                fold(st, ev, rules=self.rules)
        if superseded:
            log.info("Operator clear of {s} (seq {n}) is not after its last repair event; "
                     "superseded, as a restart would read it", s=ev.source_name, n=ev.seq)
            return False
        log.warning("Repair hold on {s} cleared by an operator: {r}", s=ev.source_name, r=ev.reason or "")
        return True

    def sync(self, engine: Any, now: datetime | None = None) -> None:
        """Bind ``engine``, restore stored history once, then apply new clears.

        Called at the start of every repair pass. Without the table or on a
        failed read the ledger stays in memory, with one throttled warning,
        and looks again on the next pass.
        """
        now = now or datetime.now(timezone.utc)
        self.engine = engine
        try:
            if self._restored:
                if self._store_engine is not engine:
                    self.store, self._store_engine = self.open_store(engine), engine
                # The whole replay window, every pass: a clear can commit late
                # with any earlier time, so no time floor is safe.
                for ev in self.store.read_clears_since(now - timedelta(days=LOOKBACK_DAYS)):
                    if ev.id in self._clear_ids:
                        continue
                    with self.store.locked(ev.source_key):
                        self._apply_clear(ev)
                return
            store = self.open_store(engine)
            if not store.available():
                self._warn("repair_store_absent",
                           "hermes_repair_events is not present: repair counts, long skips and "
                           "recoveries are kept in memory only and a restart forgets them")
                return
            restored = _store.replay(store.read_since(now - timedelta(days=LOOKBACK_DAYS)), now,
                                     rules=self.rules)
        except Exception as exc:
            self._warn("repair_store_read",
                       "Repair history not read ({kind}); repair bookkeeping is in memory only for now",
                       kind=type(exc).__name__)
            return
        counts = {"skips": 0, "recovered": 0}
        with self._lock:
            # Never over an entry this process has already written.
            for key, hist in restored.sources.items():
                st = self._state(key, hist.source_name)
                mine = st.history
                if hist.repeated is not None and mine.repeated is None:
                    mine.repeated = list(hist.repeated)
                if hist.skip_until is not None and mine.skip_until is None:
                    mine.skip_until, mine.skip_reason = hist.skip_until, (hist.skip_reason or "")[:300]
                    counts["skips"] += 1
                if hist.recovered_at is not None and mine.recovered_at is None:
                    mine.recovered_at = hist.recovered_at
                    counts["recovered"] += 1
                if hist.last_seq and not mine.last_seq:
                    mine.last_seq = hist.last_seq
            self.store, self._store_engine, self._restored = store, engine, True
            self._clear_ids |= set(restored.clear_ids)
        log.info(
            "Repair history restored from hermes_repair_events: {s} source(s), {k} long skip(s) "
            "in force, {r} recovery time(s)",
            s=len(restored.sources), k=counts["skips"], r=counts["recovered"],
        )

    # ── reads ─────────────────────────────────────────────────────────────

    def view(self, source: str) -> SourceState | None:
        """A copy of ``source``'s state, for reports and tests."""
        with self._lock:
            st = self._states.get(source_key(source))
            return copy.deepcopy(st) if st is not None else None

    def sources(self) -> list[str]:
        """Every source key the ledger holds state for."""
        with self._lock:
            return sorted(self._states)

    def last_started(self, source: str) -> datetime | None:
        with self._lock:
            st = self._states.get(source_key(source))
            return st.last_started if st is not None else None

    def cooling_sources(self, now: datetime) -> list[str]:
        """Sources whose ordinary cooldown or blacklist refuses a repair now."""
        with self._lock:
            return sorted(k for k, st in self._states.items() if cooldown_reason(st, now))

    def blacklisted_sources(self, now: datetime) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {"source": k, "blacklisted_until": st.blacklisted_until.isoformat(),
                 "last_error": st.last_error}
                for k, st in sorted(self._states.items())
                if st.blacklisted_until is not None and now < st.blacklisted_until
            ]

    # ── internals ─────────────────────────────────────────────────────────

    def _state(self, key: str, name: str) -> SourceState:
        st = self._states.get(key)
        if st is None:
            st = self._states[key] = SourceState(name=name)
        return st

    def _warn(self, key: str, template: str, **kwargs: Any) -> None:
        now = datetime.now(timezone.utc)
        with self._lock:
            last = self._warned.get(key)
            emit = last is None or (now - last).total_seconds() >= WARNING_INTERVAL_SECONDS
            if emit:
                self._warned[key] = now
        (log.warning if emit else log.debug)(template, **kwargs)


def _production_slow(source: str, engine: Any) -> str | None:
    from scripts.hermes_fixers import _slow_repair_reason

    return _slow_repair_reason(source, engine)


# The process's ledger: every repair path reads ``LEDGER`` at call time, so a
# test installs its own (in-memory store, its own policies) by replacing it.
LEDGER = RepairLedger(slow=_production_slow)
