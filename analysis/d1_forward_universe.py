"""Forward D1: one event's universe-and-identity class at D (GRID #1129; contract §10.9 rules 3, 4, 5, 6 and 9).

This is the pure part of the universe-and-identity run (``ingestion/d1_forward/universe_run.py``). It reads no
database, network, file or clock. Its inputs are what the run's strict replays at C = D proved available, and the
run passes them in. Review notes: ``docs/research/d1-forward-producers-v0.md`` §4.

It reuses the reviewed G3 builder (``analysis/d1_universe.py``, hash-pinned by the G3 receipts and not edited):
``Identity``, ``PriceFile``, ``_resolve_cik``, ``window_values`` and the floor. It also reuses the venue rule
(``analysis/d1_listing_venue.py``): ``proof_not_listed``, ``venue_status`` and ``cover_candidates``.

**Order** (rule 9, with the producers' ruling (a)). Each event gets exactly one class:

0. **The event's own 8-K** (ruling (a), ``d1_forward_rules.filing_gate``). If its strict replay at D is not exactly
   one version, the event takes that exclusion: late, unknown availability or revised.
1. **(b), outside.** For every filer CIK, ``proof_not_listed`` holds at A, reading only venue filings that are
   available by D. Not an exclusion.
2. **The identity inputs.**
   - The ``security_master`` snapshot and the company list must each replay as exactly one version at D. If either
     does not, the event takes that snapshot's exclusion.
   - Otherwise the identity run links the filers as G3 does. With no link, an ambiguous link, or filers linking
     different securities, the event is **(a)** (rule 9, rule 5 forward).
3. **History and the floor.**
   - A company with a first stored bar after the window's first session has a short history: missing input.
   - A window bar not available by D excludes the event by that bar's kind: late, unknown, revised, or missing.
     So does a bar with volume and no positive close (missing input).
   - Otherwise the median of the 60 dollar volumes below ``FLOOR_USD`` is **outside, below the floor**. Not an
     exclusion.
4. **Not eligible.** The day-0 move is measured on rule 5's adjusted closes, from P−1 through day 0, on bars
   available by D. A move of exactly zero (rounded to 10 places) is not eligible, and not an exclusion. If the move
   cannot be measured because a bar is not available, the event is excluded by that bar's kind. A zero or missing
   C₀ or P−₁ is missing input (§5.1).
5. **Read**, when every linked filer is listed through the price request (``venue_status``) and the sector maps
   (ruling (d)).
6. **Otherwise input-excluded**, in rule 9's order of kinds: (a) for a venue the rule does not show listed, then a
   missing or unmapped SIC.

**Ruling (d), the sector of an event with several linking filers.** Every filer that links to the event's
security must have a SIC code in the 8-K header, and every one must map to the same ETF.
- A linking filer with no code makes the event a missing SIC, even when another linking filer's code maps.
- An unmapped code, or codes that map to different ETFs, make it an unmapped SIC.
- Filers that do not link are not read.

Both cases are ``EXCLUDED_INPUT``, counted as a missing or unmapped SIC (rule 4). Why: rule 4 reads the sector
"for the filer whose security the identity run links". When two filers link the same security, neither one's code
is more the security's than the other's. Taking whichever code maps would let a missing header field pass silently.

The strength, direction and bucket of a read event are the selection's and the E2 rule's, not this module's.
"""

from __future__ import annotations

import itertools
import statistics
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import Decimal

from analysis import d1_listing_venue as LV
from analysis import d1_selection as S
from analysis import d1_universe as G3

UNIVERSE_RULES_VERSION = "d1-forward-universe-v1"

#: Rule 4's table, read top to bottom; the first match wins. Each row: inclusive SIC ranges, ETF.
SECTOR_TABLE: tuple[tuple[tuple[tuple[int, int], ...], str], ...] = (
    (((2830, 2836), (3840, 3851), (5122, 5122), (6324, 6324), (8000, 8099), (8731, 8731)), "XLV"),
    (((2840, 2844), (5331, 5331), (5400, 5499), (5912, 5912)), "XLP"),
    (((3570, 3579), (3661, 3679), (3820, 3839), (7370, 7379)), "XLK"),
    (((1520, 1522), (1531, 1531), (3021, 3021), (3630, 3639), (3651, 3651), (3710, 3716)), "XLY"),
    (((2700, 2799), (4800, 4899), (7311, 7311), (7800, 7899)), "XLC"),
    (((1200, 1399), (2900, 2999), (4610, 4619), (4922, 4923), (5171, 5172)), "XLE"),
    (((3812, 3812), (4950, 4959)), "XLI"),
    (((4900, 4999),), "XLU"),
    (((6500, 6553), (6798, 6798)), "XLRE"),
    (((6000, 6799),), "XLF"),
    (((100, 999), (2000, 2199), (5100, 5199)), "XLP"),
    (((1000, 1099), (1400, 1499), (2400, 2499), (2600, 2699), (2800, 2899), (3000, 3099), (3200, 3399)), "XLB"),
    (((3600, 3699), (3800, 3899)), "XLK"),
    (((2200, 2399), (2500, 2599), (3100, 3199), (3900, 3999), (5200, 5999), (7000, 7299), (7500, 7599),
      (7900, 7999), (8200, 8299)), "XLY"),
    (((1500, 1799), (3400, 3569), (3580, 3599), (3700, 3799), (4000, 4799), (5000, 5099), (7300, 7369),
      (7380, 7499), (7600, 7699), (8100, 8199), (8300, 8999)), "XLI"),
)
#: Rule 4's unmapped codes, as the contract lists them. A test checks the table leaves exactly these.
UNMAPPED = ((0, 99), (1100, 1199), (1800, 1999), (6800, 6999), (7700, 7799), (9000, 9999))

# Classes
READ = "READ"
OUTSIDE_NOT_LISTED = "OUTSIDE_NOT_LISTED"
OUTSIDE_BELOW_FLOOR = "OUTSIDE_BELOW_FLOOR"
NOT_ELIGIBLE = "NOT_ELIGIBLE"
EXCLUDED = "EXCLUDED"
CLASSES = (READ, OUTSIDE_NOT_LISTED, OUTSIDE_BELOW_FLOOR, NOT_ELIGIBLE, EXCLUDED)
# Kinds of input exclusion (rule 9's order), and the selection status each carries.
KIND_A, KIND_LATE, KIND_UNKNOWN, KIND_REVISED, KIND_MISSING, KIND_SIC = ("a", "late", "unknown", "revised",
                                                                          "missing", "sic")
KINDS = (KIND_A, KIND_LATE, KIND_UNKNOWN, KIND_REVISED, KIND_MISSING, KIND_SIC)
STATUS_OF_KIND = {KIND_A: S.EXCLUDED_INPUT, KIND_LATE: S.EXCLUDED_LATE_INPUT, KIND_UNKNOWN:
                  S.EXCLUDED_UNKNOWN_AVAILABILITY, KIND_REVISED: S.EXCLUDED_REVISED_INPUT,
                  KIND_MISSING: S.EXCLUDED_INPUT, KIND_SIC: S.EXCLUDED_INPUT}
KIND_OF_STATUS = {S.EXCLUDED_LATE_INPUT: KIND_LATE, S.EXCLUDED_UNKNOWN_AVAILABILITY: KIND_UNKNOWN,
                  S.EXCLUDED_REVISED_INPUT: KIND_REVISED}
MOVE_PLACES = 10


def sic_etf(code: str | None) -> str | None:
    """Rule 4: the ETF a four-digit SIC code maps to, or None (no code, or an unmapped one)."""
    if code is None or not (len(code) == 4 and code.isdigit()):
        return None
    n = int(code)
    for ranges, etf in SECTOR_TABLE:
        if any(lo <= n <= hi for lo, hi in ranges):
            return etf
    return None


def event_sector(filer_sic: Mapping[str, str | None], linking: Iterable[str]) -> tuple[str | None, str]:
    """Ruling (d): ``(etf, "")`` when every linking filer's code is present and all map to one ETF; else
    ``(None, reason)``, with reason ``MISSING_SIC`` or ``UNMAPPED_SIC``. ``linking`` are ten-digit CIKs."""
    ciks = sorted(set(linking))
    if not ciks:
        return None, "MISSING_SIC"
    codes = [filer_sic.get(c) for c in ciks]
    if any(c is None for c in codes):
        return None, "MISSING_SIC"
    etfs = {sic_etf(c) for c in codes}
    if None in etfs or len(etfs) != 1:
        return None, "UNMAPPED_SIC"
    return etfs.pop(), ""


# ------------------------------------------------------------------------------------------------ inputs


@dataclass(frozen=True)
class Bar:
    """One raw bar available by D (exactly one version at D)."""

    close: Decimal
    volume: Decimal
    div_cash: Decimal
    split_factor: Decimal


@dataclass(frozen=True)
class Event:
    accession: str
    ciks: tuple[int, ...]
    acceptance: datetime  # aware, UTC
    family: str
    filer_sic: Mapping[str, str | None]  # ten-digit CIK -> code, from the available version
    gate: str | None  # ruling (a): the exclusion the 8-K's own replay gives, or None


@dataclass
class Inputs:
    """Everything the run proved available at D, for one session's events.

    ``snapshot_gate``: the exclusion status of the ``security_master`` snapshot or of the company list when either
    does not replay as exactly one version (``"missing"`` when one has no row; None when both replay as one). ``bars[perma][day]`` is a :class:`Bar` when that
    key replays as exactly one version, else the exclusion status of its replay (``"missing"`` for a key with no
    row). ``first_bar[perma]`` and ``last_bar[perma]`` are the first and last sessions with a bar available by D.
    ``venue[cik]`` is the venue evidence available by D."""

    ident: G3.Identity | None
    files: list[G3.PriceFile]
    bars: Mapping[str, Mapping[date, Bar | str]]
    venue: Mapping[int, list[LV.Evidence]]
    snapshot_gate: str | None = None
    by_ticker: dict[str, list[G3.PriceFile]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for pf in self.files:
            if pf.ticker:
                self.by_ticker.setdefault(pf.ticker, []).append(pf)


@dataclass(frozen=True)
class Decision:
    accession: str
    family: str
    cls: str
    status: str  # READ, a class name, or the selection exclusion status
    kind: str | None  # the exclusion kind (KINDS), for EXCLUDED
    reason: str
    perma: str | None = None
    linked_ciks: tuple[str, ...] = ()
    sector: str | None = None
    median_dollar_volume: float | None = None
    day0: str | None = None

    def record(self) -> dict:
        return {"accession": self.accession, "family": self.family, "class": self.cls, "status": self.status,
                "exclusion_kind": self.kind, "reason": self.reason, "perma": self.perma, "linked_ciks": list(self.linked_ciks),
                "sector": self.sector, "median_dollar_volume": self.median_dollar_volume, "day0": self.day0}


def _excluded(e: Event, kind: str, reason: str, day0: date, **kw: object) -> Decision:
    return Decision(e.accession, e.family, EXCLUDED, STATUS_OF_KIND[kind], kind, reason, day0=day0.isoformat(),
                    **kw)  # type: ignore[arg-type]


def _kind(state: Bar | str | None) -> str:
    """The exclusion kind of a bar state that is not an available bar."""
    if state is None or state == KIND_MISSING:
        return KIND_MISSING
    return KIND_OF_STATUS.get(str(state), KIND_UNKNOWN)


def _cik10(c: int) -> str:
    return f"{int(c):010d}"


def _window_start(s: date, cal: S.Calendar) -> datetime:
    """Midnight New York time at the start of the first of the 61 closes ending at ``s``: the start of the price
    request the venue rule reads through (the 60-session volatility window's first bar)."""
    first = S._sessions_ending(s, S.VOL_CLOSES, cal)[0]
    return datetime.combine(first, time(0), tzinfo=S.ET)


def day0_move(bars: Mapping[date, Bar | str], sessions: Sequence[date]) -> Decimal | str:
    """Rule 5's day-0 move C₀ / P₋₁ − 1 on adjusted closes, from ``sessions`` (P₋₁ first, day 0 last): the product
    of one plus each later session's daily return (close_u + div_u) / (close_{u−1} / split_u) − 1, less one. A
    kind (late, unknown, revised, missing) when a bar is not available; ``"missing"`` also for a zero or negative
    raw close, which §5.1 treats as a missing price."""
    got = []
    for d in sessions:
        b = bars.get(d)
        if not isinstance(b, Bar):
            return _kind(b)
        if b.close <= 0:
            return KIND_MISSING
        got.append(b)
    growth = Decimal(1)
    for prev, cur in itertools.pairwise(got):
        split = cur.split_factor if cur.split_factor != 0 else Decimal(1)
        growth *= (cur.close + cur.div_cash) / (prev.close / split)
    return growth - 1


def decide(e: Event, inp: Inputs, cal: S.Calendar) -> Decision:
    """One event's class at D (module docstring)."""
    day0 = S.day0_for(e.acceptance, cal)
    if e.gate is not None:
        return _excluded(e, _kind(e.gate), "OWN_8K_" + e.gate, day0)
    proofs = [LV.proof_not_listed(inp.venue.get(c, []), e.acceptance) for c in e.ciks]
    if proofs and all(proofs):
        return Decision(e.accession, e.family, OUTSIDE_NOT_LISTED, OUTSIDE_NOT_LISTED, None,
                        "NOT_LISTED_AT_A: " + " / ".join(sorted(set(proofs))), day0=day0.isoformat())
    if inp.snapshot_gate is not None:
        return _excluded(e, _kind(inp.snapshot_gate), "SNAPSHOT_" + inp.snapshot_gate, day0)
    if inp.ident is None:
        return _excluded(e, KIND_A, "NO_SECURITY_MASTER_SNAPSHOT", day0)
    # Identity, as G3 links it (analysis/d1_universe.build_rows), on the snapshot stored by D.
    s = S.prev_close_date(e.acceptance, cal)
    window = [d.isoformat() for d in S._sessions_ending(s, G3.WINDOW_SESSIONS, cal)]
    day_a = e.acceptance.astimezone(S.ET).date().isoformat()
    reasons, chosen = {}, {}
    for cik in e.ciks:
        why, pf = G3._resolve_cik(cik, day_a, s.isoformat(), inp.ident, inp.by_ticker)
        reasons[cik] = why
        if pf is not None:
            chosen[cik] = pf
    permas = {pf.perma for pf in chosen.values()}
    if not permas:
        return _excluded(e, KIND_A, max(reasons.values(), key=G3._REACH.index), day0)
    if len(permas) > 1 or any(v in G3._AMBIGUOUS for v in reasons.values()):
        return _excluded(e, KIND_A, "AMBIGUOUS_CO_REGISTRANTS", day0)
    pf = next(iter(chosen.values()))
    linked = tuple(sorted(_cik10(c) for c in chosen))
    kw = {"perma": pf.perma, "linked_ciks": linked}
    if pf.first > window[0]:
        return _excluded(e, KIND_MISSING, "INSUFFICIENT_HISTORY", day0, **kw)
    bars = inp.bars.get(pf.perma, {})
    dollars: dict[str, float | None] = {}
    for d in window:
        b = bars.get(date.fromisoformat(d))
        if not isinstance(b, Bar):
            return _excluded(e, _kind(b), "WINDOW_BAR_" + _kind(b).upper(), day0, **kw)
        if b.volume == 0:
            dollars[d] = 0.0
        else:
            dollars[d] = float(b.close) * float(b.volume) if b.close > 0 else None
    vals = G3.window_values(dollars, window)
    if isinstance(vals, str):  # BAD_BAR: volume and no positive close
        return _excluded(e, KIND_MISSING, vals, day0, **kw)
    med = round(statistics.median(vals), 2)
    kw["median_dollar_volume"] = med
    if med < G3.FLOOR_USD:
        return Decision(e.accession, e.family, OUTSIDE_BELOW_FLOOR, OUTSIDE_BELOW_FLOOR, None, "BELOW_FLOOR",
                        day0=day0.isoformat(), **kw)  # type: ignore[arg-type]
    move = day0_move(bars, [d for d in S._sessions_ending(day0, 40, cal) if d >= s])
    if isinstance(move, str):
        return _excluded(e, move, "DAY0_MOVE_" + move.upper(), day0, **kw)
    if round(move, MOVE_PLACES) == 0:
        return Decision(e.accession, e.family, NOT_ELIGIBLE, NOT_ELIGIBLE, None, "ZERO_DAY0_MOVE",
                        day0=day0.isoformat(), **kw)  # type: ignore[arg-type]
    w = _window_start(s, cal)
    through = [LV.venue_status(inp.venue.get(c, []), w, e.acceptance) for c in sorted(chosen)]
    if not (through and all(d.status == LV.LISTED for d in through)):
        worst = LV.UNKNOWN if not through or any(d.status == LV.UNKNOWN for d in through) else LV.NOT_LISTED
        return _excluded(e, KIND_A, f"VENUE_{worst}", day0, **kw)
    sector, why = event_sector(e.filer_sic, linked)
    if sector is None:
        return _excluded(e, KIND_SIC, why, day0, **kw)
    return Decision(e.accession, e.family, READ, READ, None, "MEMBER_LISTED", sector=sector, day0=day0.isoformat(),
                    **kw)  # type: ignore[arg-type]


# ------------------------------------------------------------------------------------------------ venue evidence


def venue_evidence(rows: Iterable[Mapping]) -> list[LV.Evidence]:
    """One company's venue evidence from its stored filings available by D: each row is ``form``,
    ``acceptance_utc`` (aware), ``accession`` and ``cover_12b`` (the collector's reading). Covers are read only as
    ``cover_candidates`` selects them (the first 8-K and the first 10-K or 10-KT cover of each stretch). A filing
    with no reading (an amendment the rule never reads) is skipped."""
    rows = [r for r in rows if r.get("cover_12b")]
    plan = [{"form": r["form"], "accepted": r["acceptance_utc"], "filing_date":
             r["acceptance_utc"].astimezone(S.ET).date().isoformat(), "accession": r["accession"]} for r in rows]
    covers = {c["accession"] for c in LV.cover_candidates(plan)}
    listing = set(LV.REG_FORMS + LV.REM_FORMS + LV.BREAK_FORMS)
    out = []
    for r in rows:
        if r["form"] in listing or r["accession"] in covers:
            c = r["cover_12b"]
            if c.get("rule") != LV.RULE_VERSION:  # another rule's reading is not this rule's: the state is unknown
                out.append(LV.Evidence(r["acceptance_utc"], "BREAK", reason=f"reading of rule {c.get('rule')!r}",
                                       form=r["form"], accession=r["accession"]))
                continue
            out.append(LV.Evidence(r["acceptance_utc"], c["kind"], frozenset(c.get("exchanges") or ()),
                                   c.get("reason") or "", r["form"], r["accession"]))
    return sorted(out, key=lambda ev: ev.accepted)
