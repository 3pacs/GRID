"""Module factory, factory 4 (3pacs/GRID#1158): the options-positioning adapter.

The class reads SPY options positioning at a decision time T, point in time, through the live GEX
Levels page's own book function, so research and the page share one definition:

* **The shared function.** ``levels.horizon_book`` and its level rule ``levels.position_levels``
  (POSITION_RULE ``nearest-position/1``) come from gex ``src/gex-watch/levels.py``, vendored byte for
  byte under ``analysis/gex_vendor/`` with ``volume_quality.py`` (its one import). :data:`VENDORED` pins
  the gex commit, git blob and sha256 of each file; :func:`load_levels` refuses a copy whose bytes
  differ and executes exactly the bytes it hashed. A copy cannot drift silently: a test re-hashes the
  files, and a parity test compares them with a gex checkout when one is present (``GEX_REPO``).
  To move to a newer gex ``levels.py``: copy both files from one gex commit and update the pins.
* **0DTE book (gexhist, the full dev window).** The staged ``edge2/gexhist.db`` (gex edge4 fetcher,
  Databento OPRA.PILLAR): per session D, the open interest of the SPY options expiring on D (OPRA
  ``statistics`` stat_type 9, the OCC number for D's open, effective at the prior session's close) at
  $1 strikes within 8% of D's open, and the consolidated bid/ask in force at 5-minute marks. Each
  contract's IV is inverted from the mark's mid; ``horizon_book`` then computes Black-Scholes gamma
  from that IV, exactly as the page does for a row without a provider gamma.
* **All-expiry OI (the OCC archive, its trailing year only).** A frozen copy of gex-oi-capture's
  ``oi.db`` (Databento OCC open interest, every SPY expiry): position levels over every unexpired
  expiry (the page's ALL horizon). OI only, no gamma: the archive holds no quotes.

Point in time (fixed here, never in a run file):

* SPY spot at T is the close of the bar stamped T-1 (as every factory feature).
* **Quotes:** a mark labelled ``m`` holds the last quote received during minute ``m`` (the fetcher
  keeps records whose receive minute is <= m), so it is taken as known only at m + 1 minute. A
  decision at T uses the latest mark with m + 1 <= T - 1, i.e. m <= T - :data:`QUOTE_LAG_MINUTES`
  (09:55 for a 10:00 decision). Its IV is inverted at the spot of the bar stamped ``m``.
* **Open interest:** OCC publishes D's open interest at about 06:30 ET on D (the archive's
  ``published_at`` is 06:30 ET on every day it holds) and the archive's capture window closes at
  07:30 ET. OI for D counts only for decisions after :data:`OI_KNOWN_ET` (07:30 ET) on D, or after
  its archive ``published_at`` when that is later. gexhist carries no publication clock; on the 246
  sessions both sources hold, every one of gexhist's 48,098 0DTE OI values equals the archive's
  06:30 ET value, which is the evidence for applying the same clock to gexhist.
* Nothing from a later session ever enters (each session is read on its own).
* **Settlement clock.** The pinned ``levels.py`` settles every expiry at 16:00 ET (``expiry_utc``), and the IV here
  is inverted to 16:00. On an early-close session the session's own expiry settles at the close (13:00 ET), so that
  clock would give 0DTE gamma three hours too many. With the pinned factory calendar (:class:`OptionsInputs`'
  ``calendar``; the factory's run passes it) a session whose close is not 16:00 ET keeps its open-interest levels
  for decisions before its close and gives no modeled gamma (``early_close_clock``), and a decision at or after its
  close gives nothing. A day the calendar holds no session for gives nothing at all (``calendar_closed_day``), whatever
  rows a store has for it. The strict profile without a calendar keeps the open-interest levels and gives no modeled
  gamma (``calendar_unverified``): it has no evidence of the close. The compatibility profile without a calendar is
  unchecked on this point; coverage says so and its gamma is not qualified by it. Newer gex ``levels.py`` settles at the session's close; moving to it means vendoring its new
  imports too, and is a separate change.

Contract identity and quote age (the two things the staged store cannot show):

* **The staged store is keyed by side and whole-dollar strike only.** Root and expiry are implied by its builder
  (SPY, expiring on the session day); it holds no symbol, no multiplier, and no time for any quote. Read through
  :class:`GexHist` its keys and values are what they always were, and :meth:`OptionsInputs.coverage` reports
  identity, multiplier and quote age as ``UNKNOWN`` instead of passing them silently. A fractional strike in such a
  store is refused: it cannot be keyed without landing on its whole-dollar neighbour.
* **What its mark ``m`` means.** The builder (gex ``agentic-20261105/edge4/fetch_gexhist.py``) keeps, per contract,
  the last OPRA ``cbbo-1m`` record whose receive stamp falls in a minute <= ``m``, and carries that record forward to
  every later mark until a newer one arrives. So a mark is "the newest interval record stamped at or before minute
  m", of any age. Whether a record stamped in minute ``m`` describes the book at ``m:00`` (an interval-end stamp) or
  at the end of minute ``m`` is the provider's stamping rule, which neither this code nor the builder shows:
  UNKNOWN here. The provider's public schema page describes an interval-end stamp, which would put mark ``m`` at
  ``m:00``; that reading is not tested. Pin it by taking one contract-minute in both the interval schema and the
  event schema and comparing the stamps. Until then a reconstruction is compared with a stored mark only as
  labelled, and never refreshes a mark with an event after the mark's own instant.
* **An exact store** (the same file layout plus ``instruments`` and ``quotes``; see :meth:`GexHist._exact_day`)
  carries a dated definition per instrument and an event and receive time per quote. :class:`Contract` is its
  key: root, expiry, side and strike in thousandths. Reading mark ``m`` from it takes the instant ``m:00`` as the
  mark and ``m`` + 1 minute as the receive cutoff (the clock above), which is at or before the stored mark's own
  instant under either reading of it. Rows are never ordered by where they sit in the file: two rows that cannot
  be ordered by their own fields and disagree are a conflict, reported as one, not settled by storage order.
* **Two profiles.** The reads above are the compatibility profile: they keep every value they gave before, and
  where a store lacks a field they apply a default and say UNKNOWN in coverage (a multiplier of 100 with no
  adjusted flag enters the book, a quote row with no ``carried`` mark is read as an update, open interest with no
  publication time gets the default clock). A caller that needs those to be shown, not defaulted, uses the strict
  profile (:meth:`GexHist.strict`, bound to one file by a :class:`StrictPolicy`): a session then gives values only
  when the store holds an affirmative standard flag for every contract it counts, a publication time for every
  open-interest row, and the provenance of its quote rows; otherwise the session has no open interest, no mark and
  no feature value, with the reasons named. Beyond the session, strict gives a decision's modeled gamma only when
  every contract with open interest in the book has a usable IV at its mark (:func:`strict_gamma_block`): the
  book sums every such contract, at any distance from spot, into the walls, the flip and the net gamma, and
  models one without an IV as zero. With one missing strict gives none, and no lower share is accepted. The
  open-interest levels do not depend on quotes and are given either way. Strict is a check of what the inputs
  show. It says nothing about who holds the contracts: the dealer sign stays assumed, and no session is called
  qualified here. Neither the strict reader nor any input bytes are qualified by the synthetic tests that hold
  these rules.

Measurement status (#1158 wall-hardening checklist, not done): #1132 (measurement) and #1108
(canonical snapshots) are open, so walls and the signed dealer gamma are diagnostics:
``measurement-unqualified``. Unsigned OI concentration (position levels) is kept apart from the
modeled gamma walls and from the assumed dealer sign (see ``basis`` on each feature spec).

Formula (named; nothing converted): :data:`FORMULA`. GRID's daily-context ``physics/dealer_gamma.py``
measures a different product (gamma x OI x 100 x S, dollars per $1 move, prior-close spot, dte > 0
only); the factory does not use it and does not convert either into the other.
"""

from __future__ import annotations

import hashlib
import importlib.util
import math
import re
import sqlite3
import statistics
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import NamedTuple
from zoneinfo import ZoneInfo

import numpy as np
from scipy.special import ndtr

NY = ZoneInfo("America/New_York")
DEV_FIRST = "2022-11-14"
GEX_REPO = "3pacs/gex"
GEX_COMMIT = "3c8d8451d79df130bdf0b8ce3a847cc09ab0e97d"
VENDOR_DIR = Path(__file__).resolve().with_name("gex_vendor")
VENDORED = {
    "volume_quality.py": {"gex_path": "src/gex-watch/volume_quality.py",
                          "blob": "2b462c74bdb16d1605009d47ddb8a8dcfce7420b",
                          "sha256": "9d69be921749d04197ffcf7043be46da261e8b9543cc670603bf1bafc145335b"},
    "levels.py": {"gex_path": "src/gex-watch/levels.py",
                  "blob": "924021bf00c2182edd24e45404befbaee4f55476",
                  "sha256": "f68a6c3615edaa2db9fe7052529cc45e22dd04abcc5b4c8fa00474de4ec63d82"},
}
FORMULA = {
    "id": "gex-live-0dte/levels.horizon_book",
    "unit": "$M per 1% SPY move: gamma x OI x 100 x S^2 x 0.01 / 1e6, per contract",
    "gamma": "Black-Scholes from each contract's IV (levels.bs_gamma: r 0.04, q 0.012, time to 16:00 ET floored at "
             "5 minutes); IV inverted here from the 5-minute mark's mid with the same r and q",
    "sign": "assumed: dealers long every call (+), short every put (-); an assumption, not observed inventory",
    "not_used": "GRID physics/dealer_gamma.py (daily context: gamma x OI x 100 x S, $ per $1 move, prior-close spot, "
                "dte > 0, r 0.05) is a different product. Not converted, not compared: gex_per_1pct = "
                "grid_per_dollar x S x 0.01 holds only for identical contracts, spot, IV, clock, rates and "
                "ownership, and the two universes do not even overlap (0DTE here, dte > 0 there).",
}
DATA_FILE = "edge2/gexhist.db"  # in the staged dev manifest (factory 1's data)
QUOTE_LAG_MINUTES = 2  # mark m is known at m + 1; m + 1 <= T - 1
MARK_FIRST, MARK_LAST, MARK_STEP = 9 * 60 + 35, 16 * 60, 5
REGULAR_CLOSE_ET = "16:00"  # the pinned book's settlement clock for every expiry
OI_KNOWN_ET = (7, 30)  # the archive's capture window end; OCC publishes at 06:30 ET
MIN_OI_STRIKES = 20  # edge4: OI > 0 on >= 20 strikes above and below the open, else no book
MIN_IV_STRIKES = 10  # gamma features need a valid IV on >= 10 strikes each side of spot within the window
IV_LO, IV_HI, IV_ITERS = 1e-4, 5.0, 80  # edge4 bisection bounds
IV_COVERAGE_PCT = 1.0  # coverage diagnostic: share of OI within this % of spot whose contract has an IV
OI_ARCHIVE_ROOT = "SPY"
STANDARD_MULTIPLIER = 100  # an exact store's contract enters the book only with this deliverable; never assumed
# Exact store: a quote whose last genuine update is older than this before its mark is ``stale``. An exploratory
# value (one mark step), passed to GexHist and overridable; nothing here claims it is the right bound for any use.
EXPLORATORY_STALE_SECONDS = 300
QUOTE_OPTIONAL = ("seq", "bid_size", "ask_size", "venue", "flags", "carried")  # exact store: optional quote columns
AGE_BANDS_SECONDS = (1, 10, 60, 300)  # ok quotes are counted by the age of their last genuine update, in these bands
UNKNOWN_OI_TIME = ("UNKNOWN: the store holds no publication time for its open interest; the default clock is applied "
                   "and is not proof the values were available then")
STRICT_POLICY_SCHEMA = "factory-options-strict-policy/1"
# Strict profile: exclusions that are settled facts about another contract, so the book without it is still whole.
# Every other exclusion leaves a contract with open interest unaccounted for, and the session gives no value.
STRICT_SETTLED_EXCLUSIONS = frozenset(("other_root", "other_expiry"))
STRICT_STAGED = ("instrument_definitions_absent", "standardness_flag_absent", "oi_publication_time_absent",
                 "quote_event_provenance_absent")  # what the staged layout cannot show, by name
UNKNOWN_STANDARD = ("UNKNOWN: the store carries no adjusted-contract flag; a multiplier of 100 alone does not show a "
                    "standard contract")
UNKNOWN_IDENTITY = "UNKNOWN: root and expiry are implied by the store's builder, not stored; whole-dollar strikes only"
UNKNOWN_MULTIPLIER = "UNKNOWN: the store holds no multiplier and cannot tell a standard contract from an adjusted one"
UNKNOWN_QUOTE_AGE = ("UNKNOWN: the store keeps no quote event or receive time; a mark may be a carried-forward quote "
                     "of any age")
_TS = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)")

_levels_cache: dict = {}


class OptionsDataError(ValueError):
    pass


def git_blob(data: bytes) -> str:
    """The git blob id of ``data`` (what ``git rev-parse <commit>:<path>`` prints)."""
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def _exec(name: str, data: bytes, path: Path, inject: dict):
    spec = importlib.util.spec_from_loader(f"analysis.gex_vendor.{name}", loader=None, origin=str(path))
    mod = importlib.util.module_from_spec(spec)
    mod.__file__ = str(path)
    saved = {k: sys.modules.get(k) for k in inject}
    sys.modules.update(inject)
    try:
        exec(compile(data, str(path), "exec"), mod.__dict__)  # noqa: S102 - pinned, hash-checked bytes
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
    return mod


def load_levels(vendor_dir: Path = VENDOR_DIR):
    """The vendored gex ``levels`` module, after checking every pinned file's sha256 and git blob.

    ``levels.py`` does ``import volume_quality``; the pinned copy is supplied for that import only."""
    key = str(vendor_dir)
    if key in _levels_cache:
        return _levels_cache[key]
    data = {}
    for name, pin in VENDORED.items():
        raw = (vendor_dir / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != pin["sha256"] or git_blob(raw) != pin["blob"]:
            raise OptionsDataError(f"vendored {name} does not match gex {GEX_COMMIT[:8]}:{pin['gex_path']}")
        data[name] = raw
    vq = _exec("volume_quality", data["volume_quality.py"], vendor_dir / "volume_quality.py", {})
    levels = _exec("levels", data["levels.py"], vendor_dir / "levels.py", {"volume_quality": vq})
    _levels_cache[key] = levels
    return levels


def pin_record() -> dict:
    return {"repo": GEX_REPO, "commit": GEX_COMMIT,
            "files": {name: dict(pin) for name, pin in VENDORED.items()},
            "function": "levels.horizon_book (dte0 / all horizons) and its levels.position_levels"}


def _minutes(hm: str) -> int:
    h, m = hm.split(":")
    return int(h) * 60 + int(m)


def _hm(minutes: int) -> str:
    return "{:02d}:{:02d}".format(*divmod(minutes, 60))


def mark_for(t: str) -> str | None:
    """The 5-minute mark a decision at ``t`` may read: the latest label m with m <= t - QUOTE_LAG_MINUTES."""
    limit = _minutes(t) - QUOTE_LAG_MINUTES
    if limit < MARK_FIRST:
        return None
    return _hm(MARK_FIRST + (min(limit, MARK_LAST) - MARK_FIRST) // MARK_STEP * MARK_STEP)


def et(day: str, hm: str) -> datetime:
    return datetime.fromisoformat(f"{day}T{hm}").replace(tzinfo=NY)


def oi_known_at(day: str, published_at: str | None = None) -> datetime:
    """When D's open interest may be used: 07:30 ET on D, or its archive publication time when later."""
    known = et(day, _hm(OI_KNOWN_ET[0] * 60 + OI_KNOWN_ET[1]))
    if published_at:
        pub = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
        known = max(known, pub)
    return known


def _bs_price(S, K, T, iv, is_call, r, q):
    sq = np.sqrt(T)
    d1 = (np.log(S / K) + (r - q + 0.5 * iv * iv) * T) / (iv * sq)
    d2 = d1 - iv * sq
    call = S * np.exp(-q * T) * ndtr(d1) - K * np.exp(-r * T) * ndtr(d2)
    put = K * np.exp(-r * T) * ndtr(-d2) - S * np.exp(-q * T) * ndtr(-d1)
    return np.where(is_call, call, put)


def implied_vols(S, K, T, mid, is_call, r, q):
    """Bisection Black-Scholes IV per contract (edge4 bounds); NaN where the mid has no IV in [IV_LO, IV_HI]."""
    K, mid, is_call = np.asarray(K, float), np.asarray(mid, float), np.asarray(is_call, bool)
    if len(K) == 0:
        return np.array([])
    lo, hi = np.full(len(K), IV_LO), np.full(len(K), IV_HI)
    ok = (mid > _bs_price(S, K, T, lo, is_call, r, q)) & (mid < _bs_price(S, K, T, hi, is_call, r, q)) & \
        np.isfinite(mid)
    for _ in range(IV_ITERS):
        m = 0.5 * (lo + hi)
        up = _bs_price(S, K, T, m, is_call, r, q) < mid
        lo, hi = np.where(up, m, lo), np.where(up, hi, m)
    return np.where(ok, 0.5 * (lo + hi), np.nan)


class Contract(NamedTuple):
    """An exact instrument: OSI root, expiry (ISO day), side (``C`` or ``P``), strike in thousandths of a dollar."""
    root: str
    expiry: str
    cp: str
    strike_milli: int

    @property
    def key(self) -> tuple:
        """Its book key (side, strike in dollars). A whole-dollar strike is a whole number, as in the staged store;
        500 and 500.50 are two keys."""
        dollars, rest = divmod(self.strike_milli, 1000)
        return (self.cp, dollars if rest == 0 else self.strike_milli / 1000.0)


def _ns(value) -> int | None:
    """A store timestamp as whole nanoseconds since the epoch, or None when it is missing or unreadable. Takes a
    positive integer nanosecond count or an ISO-8601 instant with an explicit offset; nothing is guessed."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value if value > 0 else None
    m = _TS.fullmatch(value.strip()) if isinstance(value, str) else None
    if m is None:
        return None
    try:
        base = datetime.fromisoformat(m.group(1) + ("+00:00" if m.group(3) == "Z" else m.group(3)))
    except ValueError:
        return None
    return int(base.timestamp()) * 10 ** 9 + int((m.group(2) or "0").ljust(9, "0"))


def _whole(strike) -> int:
    """A staged store's strike as its whole-dollar key; a fractional one is refused, never truncated."""
    value = float(strike)
    if value != int(value):
        raise OptionsDataError(f"strike {strike} in a store keyed by whole-dollar strikes: it has no exact key there")
    return int(value)


class StrictPolicy(NamedTuple):
    """What the strict profile may take as shown for ONE store file, named by its sha256 (the reader hashes the
    file and refuses a policy written for another). ``unmarked_quote_rows_are_updates`` says that every quote row
    without a ``carried`` mark is a genuine quote update, never a carried snapshot; it may be true only with
    ``format_contract``, the words of the format contract that warrant it (for instance: the rows are a
    provider's event-driven quote records, one per book change). Without it an unmarked row's provenance is
    unknown under strict and gives no quote."""
    store_sha256: str
    unmarked_quote_rows_are_updates: bool = False
    format_contract: str = ""

    @classmethod
    def from_dict(cls, value: dict) -> StrictPolicy:
        """A policy from a manifest ``{"schema": STRICT_POLICY_SCHEMA, "store_sha256": ..., ...}``; anything
        unknown, missing or of the wrong type is refused."""
        keys = {"schema", "store_sha256", "unmarked_quote_rows_are_updates", "format_contract"}
        if not isinstance(value, dict) or set(value) - keys or value.get("schema") != STRICT_POLICY_SCHEMA:
            raise OptionsDataError(f"a strict policy is a {STRICT_POLICY_SCHEMA} manifest with keys {sorted(keys)}")
        policy = cls(value.get("store_sha256"), value.get("unmarked_quote_rows_are_updates", False),
                     value.get("format_contract", ""))
        policy.check()
        return policy

    def check(self) -> None:
        sha = self.store_sha256
        if not (isinstance(sha, str) and len(sha) == 64 and all(c in "0123456789abcdef" for c in sha)):
            raise OptionsDataError("a strict policy names its store by sha256 (64 hex)")
        if not isinstance(self.unmarked_quote_rows_are_updates, bool) or not isinstance(self.format_contract, str):
            raise OptionsDataError("unmarked_quote_rows_are_updates is true or false; format_contract is text")
        if self.unmarked_quote_rows_are_updates and len(self.format_contract.strip()) < 40:
            raise OptionsDataError("unmarked_quote_rows_are_updates needs the format contract that warrants it, "
                                   "in words")


@dataclass
class OptionDay:
    """One session's 0DTE inputs: OI {(cp, strike): oi}, its known_at, and marks {hm: {(cp, strike): (bid, ask)}}.
    From an exact store also: ``contracts`` {(cp, strike): :class:`Contract`}, ``excluded`` {reason: instruments
    kept out of the book}, ``quote_status`` {hm: {status: contracts}}, ``quote_detail`` {hm: {(cp, strike):
    :class:`QuoteDetail`}} and ``age_bands`` {hm: {band: ok quotes}}. A mark holds only quotes whose status is
    ``ok``. ``oi_time`` says whether ``known_at`` rests on stored publication times or on the default clock.
    ``unqualified`` is set only by the strict profile: the reasons the session gives no value; ``oi`` and ``marks``
    are then empty and ``known_at`` is None."""
    day: str
    oi: dict
    known_at: datetime | None
    marks: dict = field(default_factory=dict)
    contracts: dict = field(default_factory=dict)
    excluded: dict = field(default_factory=dict)
    quote_status: dict = field(default_factory=dict)
    quote_detail: dict = field(default_factory=dict)
    age_bands: dict = field(default_factory=dict)
    oi_time: str = UNKNOWN_OI_TIME
    unqualified: tuple = ()


def _connect(path: Path) -> sqlite3.Connection:
    """Read-only, on a frozen hash-checked copy (``immutable``: no lock or side file is created)."""
    return sqlite3.connect(f"file:{path}?mode=ro&immutable=1", uri=True)


class GexHist:
    """The staged gexhist store, read-only, one session at a time; only the marks a run's decisions may read."""

    def __init__(self, path: Path, decision_times: tuple[str, ...], root: str = OI_ARCHIVE_ROOT,
                 stale_seconds: float = EXPLORATORY_STALE_SECONDS, policy: StrictPolicy | None = None):
        self.path, self.root, self.stale_seconds = Path(path), root, stale_seconds
        self.policy, self.profile = policy, "compatibility" if policy is None else "strict"
        if policy is not None:
            if not isinstance(policy, StrictPolicy):
                raise OptionsDataError("the strict profile takes a StrictPolicy")
            policy.check()
            if file_sha256(self.path) != policy.store_sha256:
                raise OptionsDataError(f"{self.path}: the strict policy was written for another file (sha256 differs)")
        self.decision_times = tuple(decision_times)
        self.wanted = sorted({m for m in (mark_for(t) for t in decision_times) if m is not None})
        con = _connect(self.path)
        try:
            lo, hi, n = con.execute("select min(day), max(day), count(*) from sessions").fetchone()
            self.exact = con.execute("select 1 from sqlite_master where type = 'table' and name = 'instruments'"
                                     ).fetchone() is not None
            self.columns = {name: {row[1] for row in con.execute(f"pragma table_info({name})")}
                            for name in ("instruments", "oi", "quotes")} if self.exact else {}
        finally:
            con.close()
        self.identity, self.multiplier, self.quote_age = (
            ("stored per instrument: root, expiry, side, strike in thousandths",
             f"stored per instrument: only a multiplier of {STANDARD_MULTIPLIER} enters the book",
             f"stored per quote: event and receive time; stale beyond {self.stale_seconds:g} s (exploratory)")
            if self.exact else (UNKNOWN_IDENTITY, UNKNOWN_MULTIPLIER, UNKNOWN_QUOTE_AGE))
        self.standardness = ("stored per instrument: an adjusted or unflagged contract stays out of the book"
                             if "adjusted" in self.columns.get("instruments", ()) else UNKNOWN_STANDARD)
        self.oi_time = ("stored per open-interest row: its publication time; a row without one stays out of the book"
                        if "published" in self.columns.get("oi", ()) else UNKNOWN_OI_TIME)
        have = self.columns.get("quotes", ())
        self.quote_fields = {c: "stored" if c in have else "UNKNOWN: not in the store" for c in QUOTE_OPTIONAL}
        # Strict profile: what this store cannot show for any session. Empty under the compatibility profile.
        self.unmarked_is_update = policy is None or policy.unmarked_quote_rows_are_updates
        self.strict_missing: tuple = ()
        if policy is not None:
            self.strict_missing = STRICT_STAGED if not self.exact else tuple(why for why, absent in (
                ("standardness_flag_absent", "adjusted" not in self.columns["instruments"]),
                ("oi_publication_time_absent", "published" not in self.columns["oi"]),
                ("quote_event_provenance_absent", "carried" not in have and not self.unmarked_is_update)) if absent)
        if lo is None or lo < DEV_FIRST:
            raise OptionsDataError(f"{self.path} holds sessions before dev ({lo}): holdout refused")
        self.first, self.last, self.sessions = lo, hi, n

    @classmethod
    def strict(cls, path: Path, decision_times: tuple[str, ...], policy: StrictPolicy, root: str = OI_ARCHIVE_ROOT,
               stale_seconds: float = EXPLORATORY_STALE_SECONDS) -> GexHist:
        """The strict profile of the reader: nothing a store does not hold is defaulted. ``policy`` is required
        and bound to this file by its sha256. A session gives open interest, marks and feature values only when

        * the store carries instrument definitions with an ``adjusted`` flag, and every instrument with open
          interest that day is either affirmatively standard (multiplier 100 and ``adjusted`` 0) or settled as
          another root or another expiry: any other exclusion (adjusted, unflagged, ambiguous, malformed,
          undefined) leaves the session without a value, since a contract with open interest is unaccounted for;
        * every open-interest row carries its publication time, and that time is before the decision (the gate
          the options class already applies to ``known_at``);
        * its quote rows carry a ``carried`` mark, or the policy states, with the format contract that warrants
          it, that an unmarked row is an update. A single unmarked row without that warrant gives its contract
          the quote status ``unknown_provenance``.

        Otherwise :meth:`day` returns an :class:`OptionDay` with no open interest, no mark, no clock and the
        reasons in ``unqualified``; the options class then returns no 0DTE feature for it. The staged layout
        holds none of this, so no session of it gives a value under strict. A session that passes gives its
        open-interest levels; its modeled gamma at a decision is given only when :func:`strict_gamma_block`
        finds nothing missing at that decision's mark. The compatibility profile (the plain constructor) is
        unchanged by any of this. Passing the synthetic tests of these rules qualifies neither this reader nor
        any input bytes."""
        if policy is None:
            raise OptionsDataError("the strict profile needs its policy: it is never a default")
        return cls(path, decision_times, root, stale_seconds, policy)

    def days(self) -> list[str]:
        con = _connect(self.path)
        try:
            return [d for (d,) in con.execute("select day from sessions order by day")]
        finally:
            con.close()

    def day(self, day: str) -> OptionDay | None:
        con = _connect(self.path)
        try:
            if con.execute("select 1 from sessions where day = ?", (day,)).fetchone() is None:
                return None
            if self.strict_missing:
                return OptionDay(day, {}, None, {}, oi_time=self.oi_time, unqualified=self.strict_missing)
            if self.exact:
                return self._exact_day(con, day)
            oi = {(cp, _whole(k)): int(v) for cp, k, v in
                  con.execute("select cp, strike, oi from oi where day = ?", (day,))}
            marks: dict = {}
            if self.wanted:
                qs = ",".join("?" * len(self.wanted))
                for cp, k, hm, bid, ask in con.execute(
                        f"select cp, strike, hm, bid, ask from q5 where day = ? and hm in ({qs})",  # noqa: S608
                        (day, *self.wanted)):
                    marks.setdefault(hm, {})[(cp, _whole(k))] = (bid, ask)
        finally:
            con.close()
        return OptionDay(day, oi, oi_known_at(day), marks)

    def _exact_day(self, con: sqlite3.Connection, day: str) -> OptionDay:
        """One session from an exact store. Tables beside ``sessions`` (columns marked optional may be absent; what
        an absent column would have shown is reported as UNKNOWN, never guessed):

        * ``instruments(instrument_id, root, expiry, cp, strike_milli, multiplier, effective, received
          [, adjusted])``: dated definitions. An instrument's definition is the newest one that was both effective
          and received by the default open-interest clock (:func:`oi_known_at` with no publication time); one
          that arrives later is not used that day. Two usable definitions with the same effective time that
          differ are a conflict: no documented order settles it, so the instrument is ``ambiguous_definition``.
          ``adjusted`` is 0 for a standard contract and 1 for an adjusted one.
        * ``oi(day, instrument_id, oi [, published])``: ``published`` is when that value became available. It is
          checked apart from the definition: with the column, a row without a readable time stays out, and the
          session's ``known_at`` is the latest publication in the book (never before the default clock). Without
          the column the default clock is applied and ``oi_time`` says it is UNKNOWN.
        * ``quotes(day, instrument_id, ts_event, ts_recv, bid, ask [, seq, bid_size, ask_size, venue, flags,
          carried])``: one row per quote event, with the provider's event time and the capture's receive time.
          ``seq`` is the replay source's own order of events (used only to order rows that share an event time);
          ``carried`` is 1 on a row that only repeats the book in force (a snapshot), which is not an update.
          Sizes, ``venue`` and ``flags`` are kept with the quote and not interpreted. A store without ``carried``
          cannot tell a snapshot from an update: every row is then read as an update, and coverage says so.

        The book holds the instruments of this store's root that expire on ``day``, with a multiplier of
        :data:`STANDARD_MULTIPLIER` and, when the store flags it, not adjusted; every other instrument with open
        interest is counted in ``excluded`` under one reason and never assumed standard. Two instruments that
        claim one contract are both left out (``ambiguous_identity``), as is an instrument whose open-interest rows
        for the day differ (``ambiguous_open_interest``); identical stored copies of a row are one row. A
        contract's quote at a mark is worked out by :func:`quote_at`; only ``ok`` enters the mark."""
        clock = oi_known_at(day)
        cutoff = int(clock.timestamp()) * 10 ** 9
        adjusted_col = "adjusted" in self.columns["instruments"]
        usable: dict = {}
        for iid, root, expiry, cp, milli, mult, eff, rec, adj in con.execute(
                "select instrument_id, root, expiry, cp, strike_milli, multiplier, effective, received, "
                f"{'adjusted' if adjusted_col else 'null'} from instruments"):
            eff_ns, rec_ns = _ns(eff), _ns(rec)
            if eff_ns is not None and rec_ns is not None and eff_ns <= cutoff and rec_ns <= cutoff:
                usable.setdefault(iid, []).append((eff_ns, (root, expiry, cp, milli, mult, adj)))
        published_col = "published" in self.columns["oi"]
        book, excluded, latest = {}, {}, cutoff
        for iid, value, pub in con.execute(
                f"select instrument_id, oi, {'published' if published_col else 'null'} from oi where day = ?",
                (day,)):
            newest = max((e for e, _d in usable.get(iid, ())), default=None)
            found = {d for e, d in usable.get(iid, ()) if e == newest}
            d = next(iter(found)) if len(found) == 1 else None
            pub_ns = _ns(pub)
            if not found:
                why = "no_definition_by_cutoff"
            elif d is None:
                why = "ambiguous_definition"
            elif d[0] != self.root:
                why = "other_root"
            elif d[1] != day:
                why = "other_expiry"
            elif d[4] is None:
                why = "multiplier_unknown"
            elif d[4] != STANDARD_MULTIPLIER:
                why = "adjusted_multiplier"
            elif adjusted_col and d[5] == 1:
                why = "adjusted_contract"
            elif adjusted_col and d[5] != 0:
                why = "standardness_unknown"
            elif d[2] not in ("C", "P") or isinstance(d[3], bool) or not isinstance(d[3], int) or d[3] <= 0:
                why = "malformed_definition"
            elif isinstance(value, bool) or not isinstance(value, int) or value < 0:
                why = "malformed_open_interest"
            elif published_col and pub_ns is None:
                why = "oi_time_unknown"
            else:
                book.setdefault(Contract(d[0], d[1], d[2], d[3]), set()).add((iid, value, pub_ns))
                continue
            excluded[why] = excluded.get(why, 0) + 1
        oi, contracts, ids = {}, {}, {}
        for _c, claims in sorted(book.items()):
            if len(claims) > 1:        # identical stored copies are one claim; anything else is left unsettled
                why = "ambiguous_identity" if len({i for i, _v, _p in claims}) > 1 else "ambiguous_open_interest"
                excluded[why] = excluded.get(why, 0) + len(claims)
        unsettled = tuple(sorted(set(excluded) - STRICT_SETTLED_EXCLUSIONS))
        if self.policy is not None and unsettled:   # strict: a contract with open interest is unaccounted for
            return OptionDay(day, {}, None, {}, excluded=excluded, oi_time=self.oi_time, unqualified=unsettled)
        for c, claims in sorted(book.items()):
            if len(claims) > 1:
                continue
            iid, value, pub_ns = next(iter(claims))
            oi[c.key], contracts[c.key], ids[iid] = value, c, c.key
            latest = max(latest, pub_ns or cutoff)
        seconds, rest = divmod(latest, 10 ** 9)            # rounded up to the microsecond, never down
        known_at = (datetime.fromtimestamp(seconds, NY) + timedelta(microseconds=-(-rest // 1000))
                    if latest > cutoff else clock)
        cols = ", ".join(c if c in self.columns["quotes"] else "null" for c in QUOTE_OPTIONAL)
        per: dict = {key: [] for key in oi}
        for iid, ev, rc, bid, ask, *rest in con.execute(
                f"select instrument_id, ts_event, ts_recv, bid, ask, {cols} from quotes where day = ?",
                (day,)):
            if iid in ids:
                per[ids[iid]].append(QuoteRow(_ns(ev), _ns(rc), bid, ask, *rest))
        marks, status, detail, bands = {}, {}, {}, {}
        for m in self.wanted:
            at = int(et(day, m).timestamp()) * 10 ** 9
            marks[m], status[m], detail[m], bands[m] = {}, {}, {}, {}
            for key, rows in per.items():
                why, quote = quote_at(rows, at, at + 60 * 10 ** 9, self.stale_seconds, self.unmarked_is_update)
                status[m][why] = status[m].get(why, 0) + 1
                if why == "ok":
                    marks[m][key], detail[m][key] = (quote.bid, quote.ask), quote
                    band = age_band(at - quote.updated)
                    bands[m][band] = bands[m].get(band, 0) + 1
        return OptionDay(day, oi, known_at, marks, contracts, excluded, status, detail, bands, self.oi_time)


class QuoteRow(NamedTuple):
    """One stored quote event. Times in nanoseconds (None when unreadable); the last six fields are None when the
    store does not carry them."""
    ts_event: int | None
    ts_recv: int | None
    bid: float | None
    ask: float | None
    seq: int | None = None
    bid_size: float | None = None
    ask_size: float | None = None
    venue: object = None
    flags: object = None
    carried: object = None


class QuoteDetail(NamedTuple):
    """The quote a mark holds: its prices, the time of its last genuine update and when that update was received,
    the time since which the stored rows show this bid and ask unchanged (at or before the update; in a store that
    begins mid-session the price may be older than its first row), and the update's sizes, venue and flags."""
    bid: float
    ask: float
    updated: int
    received: int
    price_since: int
    bid_size: float | None
    ask_size: float | None
    venue: object
    flags: object


def age_band(age_ns: int) -> str:
    """The :data:`AGE_BANDS_SECONDS` band of an age in nanoseconds."""
    for seconds in AGE_BANDS_SECONDS:
        if age_ns <= seconds * 10 ** 9:
            return f"<={seconds}s"
    return f">{AGE_BANDS_SECONDS[-1]}s"


def _finite(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def strict_census(gex: GexHist, sessions: dict | None = None, levels=None, calendar=None) -> dict:
    """Coverage only, in two parts that are never merged. Counts and reason names; no open interest, quote or
    feature value.

    * ``session_schema``: the sessions whose stored fields pass the strict profile, and the reasons for the others
      (a session may have several). A session passing here says nothing about any of its marks.
    * ``decisions``: one per session and decision time of ``gex``. A decision counts under
      ``gamma_book_qualifies`` only when the options class, run under strict on that session's bars, gave its
      modeled gamma: so only with ``sessions`` ({day: an object with ``close(hm)`` and ``bars``}). Without the
      bars a decision whose mark holds no usable quote is ``no_quote_at_mark`` and every other is
      ``not_judged_without_bars``; neither is ever counted as qualifying. ``calendar``: the pinned factory calendar;
      without it no decision qualifies (``calendar_unverified``)."""
    if gex.policy is None:
        raise OptionsDataError("the census is of the strict profile: open the store with GexHist.strict")
    days = gex.days()
    reasons: dict[str, int] = {}
    passed = 0
    marks = {"decisions": len(days) * len(gex.decision_times), "session_schema_fails": 0, "gamma_book_qualifies": 0,
             "not_judged_without_bars": 0, "gamma_book_fails_by_reason": {}}
    fails = marks["gamma_book_fails_by_reason"]
    for day in days:
        oday = gex.day(day)
        for why in oday.unqualified:
            reasons[why] = reasons.get(why, 0) + 1
        if oday.unqualified:
            marks["session_schema_fails"] += len(gex.decision_times)
            continue
        passed += 1
        if sessions is not None and day in sessions:
            opt = OptionsInputs(gex, levels=levels, calendar=calendar)
            for t in gex.decision_times:
                opt.features_at(day, sessions[day], t, et(day, t), DTE0_FEATURES)
            marks["gamma_book_qualifies"] += opt.counts["gamma"]
            for why, n in opt.strict_gamma_absent.items():
                fails[why] = fails.get(why, 0) + n
            continue
        for t in gex.decision_times:
            if oday.marks.get(mark_for(t)):
                marks["not_judged_without_bars"] += 1
            else:
                fails["no_quote_at_mark"] = fails.get("no_quote_at_mark", 0) + 1
    marks["gamma_book_fails_by_reason"] = dict(sorted(fails.items()))
    return {"profile": gex.profile, "layout": "exact" if gex.exact else "staged", "sessions": len(days),
            "session_schema": {"passes": passed, "fails": len(days) - passed,
                               "fails_by_reason": dict(sorted(reasons.items())),
                               "store_cannot_show": list(gex.strict_missing)},
            "decisions": marks,
            "says": "which sessions hold the fields strict asks for and, apart from that, which decisions have a "
                    "complete gamma book; nothing about dealer positioning or its sign; not a qualification of "
                    "the reader or of any input"}


def quote_at(rows, at: int, recv_cutoff: int, stale_seconds: float = EXPLORATORY_STALE_SECONDS,
             unmarked_is_update: bool = True) -> tuple[str, QuoteDetail | None]:
    """One contract's quote at the instant ``at`` as known by ``recv_cutoff`` (nanoseconds), from its
    :class:`QuoteRow` events in ANY order: ``(status, QuoteDetail)``, the detail None unless the status is ``ok``.
    The result does not depend on the order of ``rows``. Pure.

    Events are ordered by their own fields only: by event time, and within one event time by ``seq`` when every
    row at that time carries one. Rows those fields cannot order are the same event only when they are identical
    in every field (a stored duplicate); when they differ no rule here picks one. The event in view is the newest
    one at or before ``at`` that had been received by the cutoff.

    * ``ok``.
    * ``no_update``: nothing at or before the instant, or a carried snapshot whose prices no stored update set.
      Unknown; never imputed from a later row or another mark.
    * ``late_delivery``: events exist but none was received by the cutoff. A late event is never used; the newest
      one received in time is the view a reader had.
    * ``unknown_time``: a row that could be the event in view has no usable event or receive time, or was received
      before it happened.
    * ``ambiguous_update``: the event in view, or the update a carried snapshot rests on, is one of several rows
      that cannot be ordered and differ.
    * ``invalid_book``: a bid or ask that is missing or not a finite number, a bid below zero, an ask not above
      zero, or a crossed book.
    * ``stale``: the last genuine update is more than ``stale_seconds`` before the instant.

    * ``unknown_provenance``: only with ``unmarked_is_update`` false (the strict profile without a policy that
      warrants it): the event in view, or the update a snapshot rests on, carries no ``carried`` mark, so whether it
      is an update is not known.

    A genuine update is any event not marked ``carried`` (0 or absent; any other mark is read as carried). A row
    that repeats the price in force is still an update, since its size or venue may have changed: it renews the
    quote's age, and only ``price_since`` looks through it. A carried snapshot renews nothing: the quote keeps the
    time of the update that set it."""
    def is_update(row):                                   # True: an update; False: carried; None: not known
        if row.carried is None:
            return True if unmarked_is_update else None
        return row.carried == 0

    rows = [r if isinstance(r, QuoteRow) else QuoteRow(*r) for r in rows]
    if any(r.ts_event is None for r in rows):
        return "unknown_time", None                       # a row that cannot be placed could be the event in view
    upto = [r for r in rows if r.ts_event <= at]
    if not upto:
        return "no_update", None
    seen = [r for r in upto if r.ts_recv is not None and r.ts_event <= r.ts_recv <= recv_cutoff]
    newest = max((r.ts_event for r in seen), default=None)
    for r in upto:                                        # an unreadable receive time at or after the event in view
        if (r.ts_recv is None or r.ts_recv < r.ts_event) and (newest is None or r.ts_event >= newest):
            return "unknown_time", None
    if not seen:
        return "late_delivery", None
    events = _events(seen)                                # newest first; each a set of rows no field can order
    if len(events[0]) != 1:
        return "ambiguous_update", None
    last = next(iter(events[0]))
    if not _finite(last.bid) or not _finite(last.ask) or last.bid < 0 or last.ask <= 0 or last.ask < last.bid:
        return "invalid_book", None
    price, price_since = (last.bid, last.ask), last.ts_event
    for event in events[1:]:
        if any((r.bid, r.ask) != price for r in event):
            break                                         # the price in force was set after this event
        price_since = min(r.ts_event for r in event)
    update = last
    for event in events[1:]:
        if is_update(update) is not False:
            break
        if len(event) != 1:
            return "ambiguous_update", None
        update = next(iter(event))
        if (update.bid, update.ask) != price:
            return "no_update", None                      # the snapshot repeats a book no stored update set
    if is_update(update) is None:
        return "unknown_provenance", None
    if is_update(update) is False:
        return "no_update", None
    if at - update.ts_event > stale_seconds * 10 ** 9:
        return "stale", None
    return "ok", QuoteDetail(last.bid, last.ask, update.ts_event, update.ts_recv, price_since,
                             update.bid_size, update.ask_size, update.venue, update.flags)


def _events(seen: list[QuoteRow]) -> list[set]:
    """``seen`` as events, newest first: rows grouped by event time, and within one time by ``seq`` only when
    every row at that time has an integer one. Each event is the set of its distinct rows: one row for an event
    stored once or as identical copies, several when rows that nothing orders differ. Never by position."""
    by_time: dict = {}
    for r in seen:
        by_time.setdefault(r.ts_event, []).append(r)
    events = []
    for when in sorted(by_time, reverse=True):
        group = by_time[when]
        if all(isinstance(r.seq, int) and not isinstance(r.seq, bool) for r in group):
            for seq in sorted({r.seq for r in group}, reverse=True):
                events.append({r for r in group if r.seq == seq})
        else:
            events.append(set(group))
    return events


class OIArchive:
    """A frozen copy of gex-oi-capture's OCC open-interest archive (``oi.db``), read-only: per session, OI per
    strike and side summed over every expiry on or after it (the page's ALL horizon), with its publication."""

    def __init__(self, path: Path, root: str = OI_ARCHIVE_ROOT):
        self.path, self.root = Path(path), root
        con = _connect(self.path)
        try:
            rows = con.execute("select day, published_at from fetch_log where root = ? and status = 'ok' "
                               "order by day", (root,)).fetchall()
        finally:
            con.close()
        if not rows:
            raise OptionsDataError(f"{self.path} holds no ok {root} days")
        if rows[0][0] < DEV_FIRST:
            raise OptionsDataError(f"{self.path} holds days before dev ({rows[0][0]}): holdout refused")
        self.published = dict(rows)
        self.first, self.last, self.sessions = rows[0][0], rows[-1][0], len(rows)

    def day(self, day: str) -> dict | None:
        if day not in self.published:
            return None
        con = _connect(self.path)
        try:
            per = {(k / 1000.0, "call" if cp == "C" else "put"): float(v) for k, cp, v in con.execute(
                "select strike_milli, cp, sum(oi) from oi where day = ? and root = ? and expiry >= ? "
                "group by strike_milli, cp", (day, self.root, day))}
        finally:
            con.close()
        return {"known_at": oi_known_at(day, self.published[day]), "published_at": self.published[day], "oi": per}


def dte0_rows(oday: OptionDay, levels, mark: str | None, spot_at_mark: float | None) -> tuple[list[dict], int]:
    """``horizon_book`` rows for the session's own expiry: every contract with OI > 0 (its OI always counts
    toward the position levels), with an IV from ``mark``'s mid where one exists, else ``iv`` None (zero
    modeled gamma; counted, never filled). Returns (rows, contracts with an IV). Pure."""
    keys = sorted(k for k, v in oday.oi.items() if v and v > 0)
    quotes = (oday.marks.get(mark) or {}) if mark else {}
    iv = {}
    if quotes and spot_at_mark:
        seen = []
        for k in keys:
            ba = quotes.get(k)
            if not ba or ba[0] is None or ba[1] is None:
                continue
            bid, ask = float(ba[0]), float(ba[1])
            if ask <= 0 or bid < 0 or ask < bid:
                continue
            seen.append((k, 0.5 * (bid + ask)))
        if seen:
            known = et(oday.day, mark) + timedelta(minutes=1)
            T = max((et(oday.day, "16:00") - known).total_seconds() / (365.0 * 86400.0), levels.T_FLOOR)
            vols = implied_vols(spot_at_mark, [float(k[1]) for k, _ in seen], T, [m for _, m in seen],
                                [k[0] == "C" for k, _ in seen], levels.RATE, levels.DIVY)
            iv = {k: float(v) for (k, _), v in zip(seen, vols) if np.isfinite(v)}
    rows = [{"expiry": oday.day, "strike": float(k[1]), "side": "call" if k[0] == "C" else "put",
             "oi": float(oday.oi[k]), "gamma": None, "iv": iv.get(k), "volume": None, "volume_src": None,
             "src": "gexhist"} for k in keys]
    return rows, len(iv)


def archive_rows(arch: dict, day: str) -> list[dict]:
    """``horizon_book`` rows from the archive's per-strike sums (one row per strike and side, carrying the session's
    own expiry so it is unexpired at every decision). ``position_levels`` reads only per-strike OI sums, so this
    equals the contract rows; gamma is not computable (no quotes) and is never read from this book. Pure."""
    return [{"expiry": day, "strike": k, "side": side, "oi": oi, "gamma": None, "iv": None, "volume": None,
             "volume_src": None, "src": "occ_archive"} for (k, side), oi in sorted(arch["oi"].items()) if oi > 0]


def _levels_features(book: dict, spot: float, suffix: str = "") -> dict:
    pl = book["position_levels"]
    r1 = pl["ceilings"][0]["strike"] if pl["ceilings"] else None
    s1 = pl["floors"][0]["strike"] if pl["floors"] else None
    out = {f"OIR1{suffix}": None if r1 is None else (r1 - spot) / spot,
           f"OIS1{suffix}": None if s1 is None else (spot - s1) / spot}
    if not suffix:
        out["OIMID"] = (spot - s1) / (r1 - s1) if r1 is not None and s1 is not None and r1 > s1 else None
    return out


def gamma_ok(rows: list[dict], spot: float, window_pct: float) -> bool:
    """Gamma features need a valid IV on >= MIN_IV_STRIKES strikes on each side of spot within the window."""
    win = spot * window_pct / 100.0
    above = {r["strike"] for r in rows if r["iv"] and spot < r["strike"] <= spot + win}
    below = {r["strike"] for r in rows if r["iv"] and spot - win <= r["strike"] < spot}
    return len(above) >= MIN_IV_STRIKES and len(below) >= MIN_IV_STRIKES


def _usable_iv(iv) -> bool:
    return isinstance(iv, (int, float)) and not isinstance(iv, bool) and math.isfinite(iv) and iv > 0


def strict_book_gaps(rows: list[dict]) -> list[dict]:
    """The rows with open interest that have no finite IV above zero, at any strike. Pure."""
    return [r for r in rows if r["oi"] > 0 and not _usable_iv(r["iv"])]


def strict_gamma_block(rows: list[dict], spot: float, window_pct: float) -> str | None:
    """Strict profile: why a decision's rows give no modeled gamma, or None when they may. Pure.

    The pinned book sums every unexpired row with open interest into its per-strike table, and the walls, the flip
    and the net gamma are taken over that whole table: the position window is the filter of the open-interest
    levels and of the ten-strike count, not the domain of the gamma. The book models a row without an IV as zero
    gamma. The compatibility read accepts that once ten strikes each side carry an IV (:func:`gamma_ok`), so its
    net gamma can come out with a large contract missing, near spot or far from it. Strict asks for the whole
    book instead:

    * ``no_quote_at_mark``: no row has a usable IV (no mark, or no quote at it that passed).
    * ``too_few_iv_strikes``: :func:`gamma_ok` fails, as it would in the compatibility read. Kept as the minimum
      near spot; it is not what makes a book whole.
    * ``book_iv_incomplete``: a row with open interest has no usable IV, whatever its strike and whatever the
      reason its quote gave none (unknown provenance, stale, late, ambiguous, an invalid book, an IV that does not
      solve, no quote). One is enough; no share of the book below all of it is accepted.

    The rows are those of :func:`dte0_rows`: one expiry, the session's own, each with open interest above zero. A
    decision is taken before that expiry's 16:00 settlement, so the book consumes every one of them; at or after
    it the book has no row and no value at all. The book is not narrowed to the window here: that would change
    what the features mean."""
    if not any(_usable_iv(r["iv"]) for r in rows):
        return "no_quote_at_mark"
    if not gamma_ok(rows, spot, window_pct):
        return "too_few_iv_strikes"
    if strict_book_gaps(rows):
        return "book_iv_incomplete"
    return None


def wall_features(book: dict, spot: float) -> dict:
    """Walls and the modeled dealer gamma from a 0DTE book, as scale-free distances and shares. Pure."""
    per = book["per_strike"]
    gross = sum(v["abs_gex_m"] for v in per)
    flip = book["gamma_flip"]
    return {
        "CWALL": (book["call_wall"] - spot) / spot,
        "PWALL": (spot - book["put_wall"]) / spot,
        "HWALL": (book["hedge_wall"] - spot) / spot,
        "FLIP": None if flip is None else (spot - flip) / spot,
        "NGEX": sum(v["net_gex_m"] for v in per) / gross if gross > 0 else None,
    }


DTE0_FEATURES = ("OIR1", "OIS1", "OIMID", "CWALL", "PWALL", "HWALL", "FLIP", "NGEX")
GAMMA_FEATURES = ("CWALL", "PWALL", "HWALL", "FLIP", "NGEX")
ARCHIVE_FEATURES = ("OIR1A", "OIS1A")
COUNTS = ("decisions", "no_session", "thin_oi", "oi_not_known", "no_mark", "book", "gamma", "archive_decisions",
          "archive_no_day", "archive_not_known", "archive_book")


class OptionsInputs:
    """The options class's inputs for :func:`analysis.module_factory.build_rows`: the vendored level book, the
    gexhist store and (optionally) the OCC archive. Reads one session at a time; keeps coverage counts."""

    def __init__(self, gexhist: GexHist | None, archive: OIArchive | None = None, levels=None, calendar=None):
        self.levels = levels or load_levels()
        self.gexhist, self.archive = gexhist, archive
        self.calendar = calendar                       # the pinned factory calendar, for each session's close
        self.early_close_gamma_absent = 0              # decisions on an early-close session: no modeled gamma
        self.early_close_after_close = 0               # ... at or after its close: nothing at all
        self.early_close_sessions: set[str] = set()
        self.calendar_closed_day = 0                   # decisions on a day the calendar holds no session for: nothing
        self.calendar_closed_days: set[str] = set()
        self.calendar_unverified = 0                   # strict without a calendar: no modeled gamma
        self._day = self._arch_day = (None, None)
        self.counts = dict.fromkeys(COUNTS, 0)
        self.marks_used: dict[str, str | None] = {}
        self.iv_coverage: list[float] = []
        self.iv_contracts: list[int] = []
        self.sessions_with_book: set[str] = set()
        self.sessions_with_archive: set[str] = set()
        self.contracts_excluded: dict[str, int] = {}   # exact store: instruments kept out of the book, by reason
        self.quotes_by_status: dict[str, int] = {}     # exact store: contract quotes at the marks read, by status
        self.ok_quotes_by_age: dict[str, int] = {}     # exact store: ok quotes by the age of their last genuine update
        self.sessions_oi_time_unknown = 0              # sessions read whose open interest has no stored publication time
        self.strict_decisions_without_value = 0        # strict profile: decisions on a session it does not read
        self.strict_reasons: dict[str, int] = {}       # ... by reason (a session may have several)
        self.strict_gamma_absent: dict[str, int] = {}  # strict profile: decisions of a passing session without
        self.strict_book_gaps = 0                      # modeled gamma, by reason; and contracts of those books without an IV

    def _session(self, day: str) -> OptionDay | None:
        if self._day[0] != day:
            self._day = (day, self.gexhist.day(day) if self.gexhist is not None else None)
            for why, n in (self._day[1].excluded if self._day[1] is not None else {}).items():
                self.contracts_excluded[why] = self.contracts_excluded.get(why, 0) + n
            if self._day[1] is not None and self._day[1].oi_time.startswith("UNKNOWN"):
                self.sessions_oi_time_unknown += 1
        return self._day[1]

    def _close(self, day: str) -> datetime | None:
        """The session's close from the pinned calendar; None without a calendar or for a day it holds no session for
        (the caller tells the two apart by ``self.calendar``)."""
        if self.calendar is None:
            return None
        s = self.calendar.for_day(day)
        return None if s is None else s.closes

    def _archive(self, day: str) -> dict | None:
        if self._arch_day[0] != day:
            self._arch_day = (day, self.archive.day(day) if self.archive is not None else None)
        return self._arch_day[1]

    def features_at(self, day: str, session, t: str, decided: datetime, wanted: tuple[str, ...]) -> dict:
        """Every wanted options feature for the decision at ``t`` (``decided``) on ``day``. ``session``: the SPY
        :class:`analysis.module_factory.Session`. Reads spot from bars stamped at or before T-1, quotes from the
        mark :func:`mark_for` allows and OI only with known_at < ``decided``; a missing input gives None."""
        out = dict.fromkeys(wanted)
        bar = _hm(_minutes(t) - 1)
        spot = session.close(bar)
        if any(f in DTE0_FEATURES for f in wanted):
            out.update({k: v for k, v in self._dte0(day, session, t, decided, spot).items() if k in wanted})
        if any(f in ARCHIVE_FEATURES for f in wanted):
            out.update({k: v for k, v in self._all(day, decided, spot).items() if k in wanted})
        return out

    def _dte0(self, day, session, t, decided, spot) -> dict:
        c = self.counts
        c["decisions"] += 1
        oday = self._session(day)
        strict = self.gexhist is not None and self.gexhist.policy is not None

        def absent(why):              # strict profile only: why this decision has no modeled gamma value
            if strict:
                self.strict_gamma_absent[why] = self.strict_gamma_absent.get(why, 0) + 1

        if oday is None or not spot:
            c["no_session"] += 1
            absent("no_session")
            return {}
        if oday.unqualified:          # strict profile only: no open interest, no mark, so no feature value
            self.strict_decisions_without_value += 1
            for why in oday.unqualified:
                self.strict_reasons[why] = self.strict_reasons.get(why, 0) + 1
            return {}
        if oday.known_at >= decided:
            c["oi_not_known"] += 1
            absent("oi_not_known")
            return {}
        close = self._close(day)
        if self.calendar is not None and close is None:  # rows stored for a day with no session are not a book
            self.calendar_closed_day += 1
            self.calendar_closed_days.add(day)
            absent("calendar_closed_day")
            return {}
        early = close is not None and close.astimezone(NY).strftime("%H:%M") != REGULAR_CLOSE_ET
        if early and decided >= close:  # the session's own expiry has settled: no book
            self.early_close_after_close += 1
            absent("early_close_after_close")
            return {}
        open_px = session.bars.get("09:30", (None,))[0]
        strikes = {k for (_cp, k), v in oday.oi.items() if v and v > 0}
        if not open_px or sum(k > open_px for k in strikes) < MIN_OI_STRIKES or \
                sum(k < open_px for k in strikes) < MIN_OI_STRIKES:
            c["thin_oi"] += 1
            absent("thin_oi")
            return {}
        mark = mark_for(t)
        self.marks_used[t] = mark
        if not oday.marks.get(mark):
            c["no_mark"] += 1
        for why, n in (oday.quote_status.get(mark) or {}).items():
            self.quotes_by_status[why] = self.quotes_by_status.get(why, 0) + n
        for band, n in (oday.age_bands.get(mark) or {}).items():
            self.ok_quotes_by_age[band] = self.ok_quotes_by_age.get(band, 0) + n
        rows, n_iv = dte0_rows(oday, self.levels, mark, session.close(mark) if mark else None)
        book = self.levels.horizon_book(rows, spot, decided, "dte0", day)
        if not book:
            absent("no_book")
            return {}
        c["book"] += 1
        self.sessions_with_book.add(day)
        self.iv_contracts.append(n_iv)
        near = [r for r in rows if abs(r["strike"] - spot) <= spot * IV_COVERAGE_PCT / 100.0]
        total = sum(r["oi"] for r in near)
        if total > 0:
            self.iv_coverage.append(sum(r["oi"] for r in near if r["iv"]) / total)
        out = _levels_features(book, spot)
        if early:                     # the pinned book's 16:00 clock is not this session's settlement
            self.early_close_gamma_absent += 1
            self.early_close_sessions.add(day)
            absent("early_close_clock")
            return out                # the open-interest levels stand: they read no clock before the close
        if strict and close is None:  # no calendar: nothing shows this session closes at 16:00
            self.calendar_unverified += 1
            absent("calendar_unverified")
            return out
        if strict:                    # before the walls: the whole book must carry an IV, or no modeled gamma
            why = strict_gamma_block(rows, spot, self.levels.POSITION_WINDOW_PCT)
            if why is not None:
                absent(why)
                self.strict_book_gaps += len(strict_book_gaps(rows))
                return out            # the open-interest levels stand: they read no quote
        if gamma_ok(rows, spot, self.levels.POSITION_WINDOW_PCT):
            c["gamma"] += 1
            out.update(wall_features(book, spot))
        return out

    def _all(self, day, decided, spot) -> dict:
        c = self.counts
        c["archive_decisions"] += 1
        arch = self._archive(day)
        if arch is None or not spot:
            c["archive_no_day"] += 1
            return {}
        if arch["known_at"] >= decided:
            c["archive_not_known"] += 1
            return {}
        book = self.levels.horizon_book(archive_rows(arch, day), spot, decided, "all", None)
        if not book:
            return {}
        c["archive_book"] += 1
        self.sessions_with_archive.add(day)
        return _levels_features(book, spot, suffix="A")

    def coverage(self) -> dict:
        def q(xs, p):
            return round(float(np.quantile(xs, p)), 4) if xs else None
        return {
            "levels_function": pin_record(),
            "level_rule": {"rule": self.levels.POSITION_RULE, "oi_frac": self.levels.POSITION_OI_FRAC,
                           "window_pct": self.levels.POSITION_WINDOW_PCT},
            "formula": FORMULA,
            "gexhist": None if self.gexhist is None else {
                "file": DATA_FILE, "first": self.gexhist.first, "last": self.gexhist.last,
                "sessions": self.gexhist.sessions, "marks_read": self.gexhist.wanted,
                "identity": self.gexhist.identity, "multiplier": self.gexhist.multiplier,
                "quote_age": self.gexhist.quote_age, "standardness": self.gexhist.standardness,
                "oi_time": self.gexhist.oi_time, "sessions_read_oi_time_unknown": self.sessions_oi_time_unknown,
                **({"contracts_excluded": dict(sorted(self.contracts_excluded.items())),
                    "quotes_by_status": dict(sorted(self.quotes_by_status.items())),
                    "quote_fields": self.gexhist.quote_fields,
                    "stale_seconds_exploratory": self.gexhist.stale_seconds,
                    "ok_quotes_by_age_of_last_update": {b: self.ok_quotes_by_age.get(b, 0) for b in
                                                        [f"<={s}s" for s in AGE_BANDS_SECONDS]
                                                        + [f">{AGE_BANDS_SECONDS[-1]}s"]}}
                   if self.gexhist.exact else {}),
                **({"profile": "strict", "strict_policy": self.gexhist.policy._asdict(),
                    "store_cannot_show": list(self.gexhist.strict_missing),
                    "decisions_without_value": self.strict_decisions_without_value,
                    "decisions_without_value_by_reason": dict(sorted(self.strict_reasons.items())),
                    "modeled_gamma": {
                        "rule": "every contract with open interest in the book, at any strike, has a finite IV above "
                                "zero at the mark; no lower share is accepted",
                        "decisions_with": self.counts["gamma"],
                        "decisions_without_by_reason": dict(sorted(self.strict_gamma_absent.items())),
                        "book_contracts_without_iv": self.strict_book_gaps},
                    "strict_says": "what the inputs show; the dealer sign stays assumed; passing synthetic tests "
                                   "qualifies neither this reader nor any input"}
                   if self.gexhist.policy is not None else {})},
            "oi_archive": None if self.archive is None else {
                "root": self.archive.root, "first": self.archive.first, "last": self.archive.last,
                "sessions": self.archive.sessions},
            "pit": {
                "spot": "close of the bar stamped T-1",
                "quotes": f"mark m known at m+1 minute; a decision at T reads the latest mark m <= T-{QUOTE_LAG_MINUTES} "
                          "minutes; IV inverted at the spot of the bar stamped m",
                "open_interest": "D's OCC open interest only after 07:30 ET on D (published 06:30 ET; the archive's "
                                 "capture window end), or its archive published_at when later",
            },
            "settlement_clock": {
                "rule": "0DTE modeled gamma only on a session that closes at 16:00 ET in the pinned calendar; an early "
                        "close keeps its open-interest levels before the close and gives no gamma; a day with no "
                        "session in the calendar gives nothing; strict without a calendar gives no gamma",
                "calendar": self.calendar is not None,
                "says": "checked against the pinned calendar" if self.calendar is not None else
                        "UNCHECKED: no calendar given, so no session's close is known; gamma given here is not "
                        "qualified on its settlement clock",
                "decisions_without_gamma": self.early_close_gamma_absent,
                "decisions_after_close": self.early_close_after_close,
                "decisions_on_closed_days": self.calendar_closed_day,
                "closed_days": sorted(self.calendar_closed_days),
                "decisions_calendar_unverified": self.calendar_unverified,
                "sessions": sorted(self.early_close_sessions)},
            "counts": dict(self.counts),
            "marks_used": dict(sorted(self.marks_used.items())),
            "sessions_with_dte0_book": len(self.sessions_with_book),
            "first_dte0_book": min(self.sessions_with_book, default=None),
            "last_dte0_book": max(self.sessions_with_book, default=None),
            "sessions_with_archive_book": len(self.sessions_with_archive),
            "first_archive_book": min(self.sessions_with_archive, default=None),
            "last_archive_book": max(self.sessions_with_archive, default=None),
            "contracts_with_iv_median": statistics.median(self.iv_contracts) if self.iv_contracts else None,
            f"oi_share_with_iv_within_{IV_COVERAGE_PCT:g}pct": {"p10": q(self.iv_coverage, 0.1),
                                                                "median": q(self.iv_coverage, 0.5)},
            "thresholds": {"min_oi_strikes_each_side_of_open": MIN_OI_STRIKES,
                           "min_iv_strikes_each_side_for_gamma": MIN_IV_STRIKES},
        }


def gex_file_parity(repo: Path) -> dict:
    """{vendored file: True when a gex checkout's file at ``repo`` has the pinned bytes}."""
    return {name: hashlib.sha256((Path(repo) / pin["gex_path"]).read_bytes()).hexdigest() == pin["sha256"]
            for name, pin in VENDORED.items()}

