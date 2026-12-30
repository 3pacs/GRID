"""Research cards and abstentions for D1 8-K events (GRID #1131, slice 1; research only, no trade advice).

#1131 asks for an inspectable research queue: a bounded shortlist of cards, or an explicit abstention, under
stable ids and before any outcome. This slice builds one record for **every** 8-K event the evidence envelope
lists at a cutoff C (``analysis/d1_event_envelopes.py``). It is a ``CARD`` when the event was read at its
deadline D, and an ``ABSTENTION`` with its reasons otherwise. Nothing is selected for having worked, because
nothing here reads an outcome.

It is pure over envelope histories (:func:`card_of`). The command reads those histories with the envelope
module's own read (the qualified forward reader and the universe run's decision log, both as of C) and prints
JSON lines. It adds no store, table or producer, and it writes nothing.

**One record per event, under a stable id.** ``card_id`` is ``d1-card:<accession>``, the same at every cutoff.
``version_id`` is the sha256 of the record's canonical body. The body holds what was known, never the cutoff
itself: two reads that know the same things give the same version, and a later read that knows more gives a new
version of the same card. The cutoff and the time from storage to it sit in the record's ``read`` section,
outside the hash.

**A card**, rather than an abstention, needs all of these at C:

* exactly one visible version of the filing (no revised input), stored and proven visible by C;
* an 8-K (not an 8-K/A) in family D1-F1 or D1-F2;
* a security link from the session's decision log whose decision class is ``READ``, meaning the identity run at
  D found every input proven by D, the security listed and above the floor, and a non-zero day-0 move.

Otherwise the record is an abstention, and every reason that applies is listed, in a fixed order.
``NOT_DECIDED_BY_CUTOFF`` is listed only for an event the universe run could decide: an event already out on its
form or family is never decided, so it does not count there too. When an event has more than one security link,
the last-known one is shown; if they do not all say the same (ids, basis and decision), the record abstains with
``SECURITY_LINKS_DISAGREE``.

**What a record carries** (#1131's first acceptance item; contract §5.1 and §5.6):

| Field | This slice |
|---|---|
| instrument | the linked Tiingo permanent id, with the link's id, basis and ``known_at`` |
| horizons | +5 and +20 sessions, entry at the open of day +1, exit at the close (§5.1) |
| mechanism | the family and its 8-K Items (the F2 item set is recorded, §5.1) and a one-line statement; the **chain** of four steps (filing visible, D1 family, security at D, day-0 move at D), each with what it requires, the records it rests on, ``CONFIRMED``, ``BROKEN`` or ``PENDING`` at the cutoff, and ``because`` (the abstention reasons that broke it); the **counterexamples** known by the cutoff (a revised filing, disagreeing links or dates, a move that does not reproduce, an 8-K/A taken to amend it); no second-order path (D0 §5.1 has none in v1); and ``causal_claim`` false: a link is never causal evidence (#1130 item 3) |
| observations | every visible filing version: version id, URL, content hash, and its clocks |
| inferred links | every link, with its kind, **class** (observed, reference, ownership, financing or inferred; #1130 item 2), ids, basis, ``known_at``, what it is effective for, and when it held: from ``known_at`` until a later link of its kind replaced it, or open at the cutoff. ``AMENDED_BY`` accumulates (two 8-K/As may each be taken to amend one 8-K), so one closes only at a later link naming the same amendment |
| catalyst | the filing itself: acceptance (the SEC-public proxy, §2.1) and day 0 |
| already moved | C₀/P₋₁ − 1 on adjusted closes (§5.6), read **at D** through the qualified reader with the identity run's own rule (``d1_forward_universe.day0_move``), with each bar's content hash; see below |
| priced in | ``UNKNOWN``: no point-in-time consensus or option-implied move exists for D1 (§5.1's default) |
| competing explanations | the family's standard alternatives, each ``NOT_CHECKED``: listed so a reviewer sees what was not ruled out |
| invalidation | concrete evidence conditions, each ``TRIGGERED``, ``NOT_TRIGGERED`` or ``NOT_CHECKED``; no price stop, because no direction is claimed |
| freshness / coverage | the replay status, the listing basis, the counts, and microsecond latencies from first public to retrieved to stored to link (and, in ``read``, to the cutoff) |
| ranking | not ranked: §10.9 rule 5's breakpoints are sealed only at window open |
| outcome | ``PENDING``: an outcome has its own clock (§2.2), and the burn-in reads none |
| research only | always; the recommendation is ``null`` with basis ``RESEARCH_ONLY_NO_TRADE_RECOMMENDATION`` |

**Already moved (slice 2).** For an event that would be a card, the command reads the bars of P₋₁'s session through
day 0 with ``reader.read_bars`` **at the event's deadline D**, the instant the identity run read them, and
recomputes the day-0 move with the identity run's function. It is an input at D, never an outcome: no bar after day
0 is requested. The read refuses any session in the D1 holdout (2019–2025). If the move does not reproduce (a bar
late, unproven, revised or missing at D; a zero move; or a day 0 that differs from the decision's), the record
abstains with ``MOVE_NOT_REPRODUCED``: a setup the decision said was read, contradicted by the card's own read.
Abstentions are not priced. :func:`card_of` without a move read (``moved=None``) shows it as ``NOT_READ``.

**Command** (read-only; one ``run`` line, then one ``{"kind": "record", "record": ...}`` line per event)::

    python -m analysis.d1_research_cards --from YYYY-MM-DD --to YYYY-MM-DD [--at ISO-INSTANT] [--run-dir DIR] [--record]

Arguments as for ``python -m analysis.d1_event_envelopes``. ``--record`` also appends every new card version to the
durable card record (``analysis/d1_card_record.py``) under the run directory, and the run line reports what was
written; without it nothing is written. A record that cannot be written exits 1 after printing the records.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import uuid
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from analysis import d1_edgar_headers as HD
from analysis import d1_event_envelopes as DE
from analysis import d1_forward_rules as FR
from analysis import d1_forward_universe as FU
from analysis import d1_selection as S
from analysis import evidence_envelope as E
from ingestion.d1_forward import reader as RD

CARD_SCHEMA = "d1-research-card/1"
RULES_VERSION = "d1-research-cards-v5"  # v2: clock 1 from EVENT_TIME; v3: disagreeing dates give none; v4: below
#: v4 (#1130 items 2 and 3): each link's class and validity, the mechanism chain with what each step requires and
#: its state, the counterexamples known by the cutoff, and an 8-K/A naming this event in its invalidation.
#: v5 (#1761 review): only a settled AMENDED_BY (one candidate, same period) triggers the amendment invalidation;
#: an AMENDED_BY link closes only at a later one naming the same amendment; a non-reproduced move rests on its bars;
#: each broken chain step says which abstention reasons broke it.
EVENT_TIMES_DISAGREE = "EVENT_TIME_LINKS_DISAGREE"
CARD = "CARD"
ABSTENTION = "ABSTENTION"
FAMILIES = ("D1-F1", "D1-F2")
READ = FU.READ  # the identity run's class for an event read at D

TRIGGERED, NOT_TRIGGERED, NOT_CHECKED = "TRIGGERED", "NOT_TRIGGERED", "NOT_CHECKED"
CONFIRMED, BROKEN, PENDING = "CONFIRMED", "BROKEN", "PENDING"  # a mechanism step's state at the cutoff
OPEN_AT_CUTOFF = "OPEN_AT_CUTOFF"
NO_SECOND_ORDER = ("NOT_IN_V1: D0 5.1 leaves customer-supplier, ownership and financing links out of D1 v1, so no "
                   "second-order path through another company is traced")
NOT_CAUSAL = ("A_LINK_IS_NOT_CAUSAL_EVIDENCE: the chain lists what must hold for the registered rule to apply; it "
              "does not claim the filing caused any move")

HORIZONS = (
    {"label": "+5", "entry": "OPEN_OF_DAY_PLUS_1", "exit": "CLOSE_OF_DAY_PLUS_5", "basis": "D0_5_1"},
    {"label": "+20", "entry": "OPEN_OF_DAY_PLUS_1", "exit": "CLOSE_OF_DAY_PLUS_20", "basis": "D0_5_1"},
)
MECHANISM = {
    "D1-F1": "An earnings release (8-K Item 2.02) is first SEC-public at acceptance; the registered rule follows "
             "the day-0 move's sign over the horizons (continuation, §5.1).",
    "D1-F2": "A material agreement, completed deal or terminated agreement (8-K Items 1.01 / 2.01 / 1.02) is first "
             "SEC-public at acceptance; the registered rule follows the day-0 move's sign over the horizons "
             "(continuation, §5.1).",
}
COMPETING = {
    "D1-F1": ("a market-wide move on day 0", "a sector move on day 0 (the SIC sector ETF)",
              "other issuer news on day 0, before or after acceptance",
              "the release was public before EDGAR acceptance (a wire or the company site)"),
    "D1-F2": ("a market-wide move on day 0", "a sector move on day 0 (the SIC sector ETF)",
              "other issuer news on day 0, before or after acceptance",
              "the agreement was reported before EDGAR acceptance (deal news, a press release)"),
}

# Abstention reasons, in the order they are listed.
NO_VISIBLE_VERSION = "NO_VISIBLE_VERSION"
REVISED_INPUT = "REVISED_INPUT"
NOT_AN_8K = "NOT_AN_8K"
NOT_A_D1_FAMILY = "NOT_A_D1_FAMILY"
NOT_DECIDED_BY_CUTOFF = "NOT_DECIDED_BY_CUTOFF"
NO_SECURITY_AT_D = "NO_SECURITY_AT_D"
NOT_READ_AT_D = "NOT_READ_AT_D"
SECURITY_LINKS_DISAGREE = "SECURITY_LINKS_DISAGREE"
MOVE_NOT_REPRODUCED = "MOVE_NOT_REPRODUCED"
REASONS = (NO_VISIBLE_VERSION, REVISED_INPUT, NOT_AN_8K, NOT_A_D1_FAMILY, NOT_DECIDED_BY_CUTOFF,
           SECURITY_LINKS_DISAGREE, NO_SECURITY_AT_D, NOT_READ_AT_D, MOVE_NOT_REPRODUCED)

HOLDOUT_LAST = date(2025, 12, 31)  # the D1 holdout is 2019-2025: no session on or before this day is ever read
MOVE_BASIS = "C0_OVER_P_MINUS_1_ADJUSTED_AT_D (D0 5.6; d1_forward_universe.day0_move)"
NOT_READ = "NOT_READ"


class CardError(ValueError):
    """A record that cannot be built honestly (a link or clock after the cutoff, a history of another source)."""


def card_id(event_id: str) -> str:
    source, _, key = event_id.partition(":")
    if source != DE.SOURCE or not key:
        raise CardError(f"{event_id!r} is not an 8-K event id")
    return f"d1-card:{key}"


def _us(a: datetime | None, b: datetime | None) -> int | None:
    """Microseconds from ``a`` to ``b`` (an integer, so the record has no float), or None."""
    if a is None or b is None:
        return None
    return (b - a) // timedelta(microseconds=1)


def _security(h: E.EventHistory) -> E.Link | None:
    """The last-known security link (the latest ``known_at``, then the link id), whatever order the links came
    in. :func:`abstention_reasons` refuses a card when the links do not all say the same thing."""
    links = h.links_of(E.SECURITY)
    return max(links, key=lambda x: (x.known_at, x.link_id)) if links else None


def _says(x: E.Link) -> str:
    """What a security link says about the event: its ids, basis and decision (not its run or line hashes)."""
    return json.dumps(E.canonical({"ids": list(x.ids), "basis": x.body["basis"], "decision": x.body["decision"]}),
                      sort_keys=True)


def abstention_reasons(h: E.EventHistory) -> list[dict]:
    """Every reason the event is not a card at the history's cutoff (empty: it is a card), in :data:`REASONS`
    order. Each reason carries the detail it rests on."""
    out: list[dict] = []
    if h.current is None:
        out.append({"reason": NO_VISIBLE_VERSION, "status": h.status, "exclusion": h.exclusion,
                    "detail": h.reason or None})
    elif h.revised:
        out.append({"reason": REVISED_INPUT, "versions": len(h.versions), "exclusion": h.exclusion})
    if h.current is not None:
        et = h.current.content["event_type"]
        if et["form"] != "8-K":
            out.append({"reason": NOT_AN_8K, "form": et["form"]})
        if et["d1_family"] not in FAMILIES:
            out.append({"reason": NOT_A_D1_FAMILY, "family": et["d1_family"], "items": et["items"]})
    sec = _security(h)
    structural = any(r["reason"] in (NOT_AN_8K, NOT_A_D1_FAMILY) for r in out)
    if sec is None:
        # The universe run decides only 8-Ks in a D1 family, so an event already out on its form or family is
        # never decided: listing NOT_DECIDED_BY_CUTOFF for it too would inflate that count (note 4 on #1746).
        if not structural:
            out.append({"reason": NOT_DECIDED_BY_CUTOFF})
    else:
        says = {_says(x) for x in h.links_of(E.SECURITY)}
        if len(says) > 1:
            out.append({"reason": SECURITY_LINKS_DISAGREE, "links": len(h.links_of(E.SECURITY)),
                        "distinct": len(says)})
        d = sec.body["decision"]
        if not sec.ids:
            out.append({"reason": NO_SECURITY_AT_D, "class": d.get("class"), "decision_reason": d.get("reason")})
        elif d.get("class") != READ:
            out.append({"reason": NOT_READ_AT_D, "class": d.get("class"), "status": d.get("status"),
                        "exclusion_kind": d.get("exclusion_kind"), "decision_reason": d.get("reason")})
    return out


def _amendment_line(h: E.EventHistory, form: str | None) -> dict:
    """"The filing is an amendment, or an 8-K/A amends it" (#1761 note 1). ``TRIGGERED`` only for the filing being
    an 8-K/A, or for an ``AMENDED_BY`` link whose inference is settled (one candidate of the same filer and
    period). An ambiguous or unverified inference is not a fact: it stays ``NOT_CHECKED``, with its bases shown.
    With a settled and an unsettled one together, the line is ``TRIGGERED`` and ``amended_by`` lists only the
    settled amendment(s); the unsettled ones still appear among the card's counterexamples, each with its basis."""
    cond = "the filing is an amendment, or an 8-K/A amends it"
    if form == "8-K/A":
        return {"condition": cond, "state": TRIGGERED, "basis": "THE_FILING_IS_AN_8K_A"}
    back = h.links_of(E.AMENDED_BY)
    settled = sorted(i for x in back if x.body["basis"] == HD.AMENDS_ONE for i in x.ids)
    if settled:
        return {"condition": cond, "state": TRIGGERED, "amended_by": settled,
                "basis": (f"an 8-K/A of the same filer and period is recorded and it is the only candidate "
                          f"({HD.AMENDS_ONE}; inferred: an 8-K/A does not name the filing it amends)")}
    if back:
        return {"condition": cond, "state": NOT_CHECKED, "amended_by": sorted(i for x in back for i in x.ids),
                "basis": ("an 8-K/A of the same filer may amend it, not settled: "
                          + ", ".join(sorted({x.body["basis"] for x in back})))}
    return {"condition": cond, "state": NOT_CHECKED,
            "basis": "no 8-K/A known by the cutoff is taken to amend it; one not yet read may"}


def _invalidation(h: E.EventHistory, sec: E.Link | None) -> list[dict]:
    def state(cond: bool | None) -> str:
        return NOT_CHECKED if cond is None else TRIGGERED if cond else NOT_TRIGGERED

    form = h.current.content["event_type"]["form"] if h.current else None
    return [
        {"condition": "a second version of the filing becomes visible (revised input, §10.9 rule 3)",
         "state": state(h.revised if h.current else None)},
        _amendment_line(h, form),
        {"condition": "the identity run at D links no single listed security",
         "state": state(None if sec is None else not sec.ids)},
        {"condition": "the event was not read at D (outside the universe, not eligible, or an input not proven by D)",
         "state": state(None if sec is None else sec.body["decision"].get("class") != READ)},
    ]


def move_plan(acceptance: datetime, cal: S.Calendar | None = None) -> tuple[date, datetime, list[date]]:
    """Day 0, the deadline D and the sessions the day-0 move reads (P₋₁'s session first, day 0 last), as the
    identity run plans them. Refuses any session in the D1 holdout."""
    cal = cal or S.RegularCalendar()
    day0, d = FR.deadline_for(acceptance, cal)
    s = S.prev_close_date(acceptance, cal)
    sessions = [x for x in S._sessions_ending(day0, 40, cal) if x >= s]
    if not sessions or sessions[0] <= HOLDOUT_LAST:
        raise CardError(f"the day-0 move of an event accepted {acceptance.isoformat()} would read a D1 holdout "
                        f"session ({sessions[0] if sessions else None}); it is never read")
    return day0, d, sessions


def already_moved_of(day0: date, d: datetime, sessions: Sequence[date], reads: Mapping[date, RD.Read]) -> dict:
    """The day-0 move from the reader's results at D (pure). ``reproduced`` is True only for a non-zero move."""
    bars: dict[date, FU.Bar | str] = {}
    seen = []
    for x in sessions:
        rd = reads.get(x)
        one = rd.one if rd is not None else None
        bars[x] = (FU.Bar(one["close"], one["volume"], one["div_cash"], one["split_factor"]) if one is not None
                   else (rd.exclusion or RD.MISSING) if rd is not None else RD.MISSING)
        seen.append({"session": x, "status": rd.status if rd is not None else RD.MISSING,
                     "content_sha256": one["row_sha256"] if one is not None else None})
    move = FU.day0_move(bars, list(sessions))
    if isinstance(move, Decimal):
        rounded = round(move, FU.MOVE_PLACES)
        state = "ZERO" if rounded == 0 else READ
        value, shown = str(move), str(rounded)
    else:
        state, value, shown = f"BAR_{move.upper()}", None, None
    return {"value": value, "rounded": shown, "state": state, "basis": MOVE_BASIS, "day0": day0, "read_at": d,
            "sessions": list(sessions), "bars": seen, "reproduced": state == READ}


def read_moves(engine: Any, histories: Iterable[E.EventHistory], at: datetime, accepted: Sequence[str],
               cal: S.Calendar | None = None) -> dict[str, dict]:
    """The day-0 move of every event that would be a card, by event id (module docstring). Each is read at its D,
    never after ``at``; abstentions are not priced."""
    out: dict[str, dict] = {}
    for h in histories:
        if abstention_reasons(h):
            continue
        sec = _security(h)
        perma = sec.ids[0].split(":", 1)[1]
        day0, d, sessions = move_plan(h.current.content["clocks"]["first_public"]["value"], cal)
        if d > at:  # a decision cannot end before D; if it did, nothing is read after the cutoff
            out[h.event_id] = {"value": None, "rounded": None, "state": "DEADLINE_AFTER_CUTOFF", "basis": MOVE_BASIS,
                               "day0": day0, "read_at": None, "sessions": sessions, "bars": [], "reproduced": False}
            continue
        got = RD.read_bars(engine, [perma], sessions[0], sessions[-1], sessions, d, accepted)
        out[h.event_id] = already_moved_of(day0, d, sessions, got.get(perma, {}))
    return out


def _event_time(h: E.EventHistory) -> dict:
    """Clock 1, the event date: from the ``EVENT_TIME`` links (the filing's own period of report, read from bytes
    its row commits to; ``analysis/d1_edgar_headers.py``), else unknown with the envelope's basis.

    A revised event has a link per version. Links that read a date and disagree give no date
    (``EVENT_TIME_LINKS_DISAGREE``; note 3 on #1751): neither version wins by order. Otherwise the last-known link
    that read the date is shown; with no date read, the last-known link says why."""
    got = h.links_of(E.EVENT_TIME)
    if not got:
        return {"value": None, "basis": DE.BASIS["event_time"], "link_id": None}
    dated = [y for y in got if y.body["effective"]["value"] is not None]
    if len({y.body["effective"]["value"] for y in dated}) > 1:
        return {"value": None, "basis": EVENT_TIMES_DISAGREE, "link_id": None}
    x = max(dated or got, key=lambda y: (y.known_at, y.link_id))
    return {"value": x.body["effective"]["value"], "basis": x.body["basis"], "link_id": x.link_id}


#: Link kinds of which several stand at once: two different 8-K/As may each be taken to amend one 8-K.
ACCUMULATING = (E.AMENDED_BY,)


def _links_shown(h: E.EventHistory) -> list[dict]:
    """Every link with its class (#1130 item 2) and when it held: from its ``known_at`` until the next link of the
    same kind was known (for an accumulating kind, the next one naming the same ids), or open at the cutoff."""
    out = []
    for x in h.links:
        later = sorted(y.known_at for y in h.links_of(x.kind) if y.known_at > x.known_at
                       and (x.kind not in ACCUMULATING or y.ids == x.ids))
        out.append({"link_id": x.link_id, "kind": x.kind, "class": x.link_class, "ids": list(x.ids),
                    "basis": x.body["basis"], "known_at": x.known_at,
                    "effective": {"value": x.body["effective"]["value"], "basis": x.body["effective"]["basis"]},
                    "valid": {"from": x.known_at, "until": later[0] if later else None,
                              "until_basis": (OPEN_AT_CUTOFF if not later else "A_LATER_LINK_WITH_THE_SAME_IDS"
                                              if x.kind in ACCUMULATING else "A_LATER_LINK_OF_THIS_KIND")}})
    return out


def _chain(h: E.EventHistory, sec: E.Link | None, moved: Mapping[str, Any] | None,
           reasons: Sequence[Mapping[str, Any]]) -> list[dict]:
    """The direct mechanism, step by step (#1130 item 3): what each step requires, the record it rests on, and its
    state at the cutoff. ``CONFIRMED`` holds, ``BROKEN`` does not, ``PENDING`` is not known yet."""
    why = {r["reason"] for r in reasons}

    def because(*codes: str) -> list[str]:  # the abstention reasons that broke a step (#1761 note 4)
        return [c for c in REASONS if c in why and c in codes]

    cur = h.current
    et = cur.content["event_type"] if cur else None
    filing = (BROKEN if cur is None or h.revised else CONFIRMED)
    family = (PENDING if et is None else
              CONFIRMED if et["form"] == "8-K" and et["d1_family"] in FAMILIES else BROKEN)
    if sec is None:
        security = PENDING
    else:
        security = BROKEN if why & {SECURITY_LINKS_DISAGREE, NO_SECURITY_AT_D, NOT_READ_AT_D} else CONFIRMED
    if moved is None:
        move = PENDING
    else:
        move = BROKEN if MOVE_NOT_REPRODUCED in why else CONFIRMED if moved["reproduced"] else BROKEN
    steps = [
        {"step": "FILING_VISIBLE", "requires": "exactly one version of the filing proven visible by the cutoff",
         "rests_on": [v.version_id for v in h.versions], "state": filing,
         "because": because(NO_VISIBLE_VERSION, REVISED_INPUT)},
        {"step": "D1_FAMILY", "requires": "an 8-K whose Items put it in D1-F1 or D1-F2 (D0 5.1)",
         "rests_on": [cur.version_id] if cur else [], "state": family, "because": because(NOT_AN_8K, NOT_A_D1_FAMILY)},
        {"step": "SECURITY_AT_D", "requires": ("one listed security linked by the session's decision log, and the "
                                               "event read at D with it (class READ)"),
         "rests_on": [x.link_id for x in h.links_of(E.SECURITY)], "state": security,
         "because": because(SECURITY_LINKS_DISAGREE, NO_SECURITY_AT_D, NOT_READ_AT_D)},
        {"step": "DAY0_MOVE_AT_D", "requires": "the day-0 move reproduces at D, non-zero, on the decision's day 0",
         "rests_on": _bar_hashes(moved), "state": move,
         "because": because(MOVE_NOT_REPRODUCED) or ([f"MOVE_{moved['state']}"] if move == BROKEN and moved else [])},
    ]
    return steps


def _bar_hashes(moved: Mapping[str, Any] | None) -> list[str]:
    return [b["content_sha256"] for b in moved["bars"] if b.get("content_sha256")] if moved else []


def _counterexamples(h: E.EventHistory, reasons: Sequence[Mapping[str, Any]],
                     moved: Mapping[str, Any] | None = None) -> list[dict]:
    """What known by the cutoff argues against the setup: each with the records it rests on."""
    out = []
    if h.revised:
        out.append({"kind": REVISED_INPUT, "rests_on": [v.version_id for v in h.versions]})
    for r in reasons:
        if r["reason"] == SECURITY_LINKS_DISAGREE:
            out.append({"kind": r["reason"], "rests_on": [x.link_id for x in h.links_of(E.SECURITY)]})
        elif r["reason"] == MOVE_NOT_REPRODUCED:  # the bars read at D, as the chain's move step (#1761 note 3)
            out.append({"kind": r["reason"], "rests_on": _bar_hashes(moved)})
    et = _event_time(h)
    if et["basis"] == EVENT_TIMES_DISAGREE:
        out.append({"kind": EVENT_TIMES_DISAGREE, "rests_on": [x.link_id for x in h.links_of(E.EVENT_TIME)]})
    for x in h.links_of(E.AMENDED_BY):
        out.append({"kind": "AN_8K_A_MAY_AMEND_IT", "rests_on": [x.link_id], "ids": list(x.ids),
                    "basis": x.body["basis"]})
    return out


def card_of(h: E.EventHistory, cutoff: datetime, moved: Mapping[str, Any] | None = None) -> dict:
    """The research record (card or abstention) of one envelope history at ``cutoff`` (module docstring). Every
    version and link it uses must be known by ``cutoff``, and a move read (``moved``) must have been read by it."""
    if not isinstance(cutoff, datetime) or cutoff.tzinfo is None:
        raise CardError("the cutoff must be an aware datetime")
    for v in h.versions:
        E.check_known_by(v, cutoff)
    for x in h.links:
        E.check_link_known_by(x, cutoff)
    if moved is not None and moved.get("read_at") is not None and moved["read_at"] > cutoff:
        raise CardError(f"{h.event_id}: the day-0 move was read at {moved['read_at'].isoformat()}, after the cutoff")
    cid = card_id(h.event_id)
    reasons = abstention_reasons(h)
    sec = _security(h)
    if not reasons and moved is not None:
        dec_day0 = sec.body["decision"].get("day0")
        if not moved["reproduced"] or moved["day0"].isoformat() != dec_day0:
            reasons.append({"reason": MOVE_NOT_REPRODUCED, "state": moved["state"],
                            "day0": moved["day0"].isoformat(), "decision_day0": dec_day0})
    cur = h.current
    clocks = cur.content["clocks"] if cur else None
    et = cur.content["event_type"] if cur else None
    family = et["d1_family"] if et else (sec.body["decision"].get("family") if sec else None)
    first = clocks["first_public"]["value"] if clocks else None
    retrieved = clocks["retrieved"]["value"] if clocks else None
    stored = clocks["stored"]["value"] if clocks else None
    body = {
        "schema": CARD_SCHEMA, "rules": RULES_VERSION, "card_id": cid,
        "kind": ABSTENTION if reasons else CARD,
        "research_only": True,
        "recommendation": {"value": None, "basis": "RESEARCH_ONLY_NO_TRADE_RECOMMENDATION"},
        "abstention": {"reasons": reasons},
        "event": {"event_id": h.event_id, "status": h.status, "exclusion": h.exclusion, "listing": h.listing,
                  "version_ids": [v.version_id for v in h.versions],
                  "current_version_id": cur.version_id if cur else None},
        "instrument": ({"ids": list(sec.ids), "basis": sec.body["basis"], "link_id": sec.link_id,
                        "known_at": sec.known_at} if sec else
                       {"ids": [], "basis": NOT_DECIDED_BY_CUTOFF, "link_id": None, "known_at": None}),
        "horizons": [dict(x) for x in HORIZONS],
        "mechanism": {"family": family, "items": et["items"] if et else None,
                      "statement": MECHANISM.get(family) if family else None, "basis": "D0_5_1_FAMILY",
                      "chain": _chain(h, sec, moved, reasons),
                      "second_order": {"steps": [], "basis": NO_SECOND_ORDER},
                      "counterexamples": _counterexamples(h, reasons, moved),
                      "causal_claim": {"value": False, "basis": NOT_CAUSAL}},
        "observations": [
            {"kind": "SEC_8K", "version_id": v.version_id, "url": v.content["source"]["url"],
             "content_sha256": v.content["source"]["content_sha256"],
             "first_public": v.content["clocks"]["first_public"]["value"],
             "retrieved": v.content["clocks"]["retrieved"]["value"],
             "stored": v.content["clocks"]["stored"]["value"]} for v in h.versions],
        "inferred_links": _links_shown(h),
        "catalyst": {"filing_acceptance": first, "basis": DE.BASIS["first_public"],
                     "day0": (sec.body["decision"].get("day0") if sec else None),
                     "event_time": _event_time(h)},
        "already_moved": (dict(moved) if moved is not None else
                          {"value": None, "state": NOT_READ,
                           "basis": "PRICED_ONLY_FOR_AN_EVENT_READ_AT_D" if reasons else "NOT_READ"}),
        "priced_in": {"value": "UNKNOWN", "basis": "NO_PIT_CONSENSUS_OR_OPTION_IMPLIED_MOVE (D0 5.1 default)"},
        "competing_explanations": [{"explanation": c, "state": NOT_CHECKED} for c in COMPETING.get(family, ())],
        "invalidation": _invalidation(h, sec),
        "price_invalidation": {"value": None, "basis": "NO_DIRECTION_CLAIMED_IN_SLICE_1"},
        "freshness": {
            "replay_status": h.status, "listing": h.listing,
            "latency_us": {"first_public_to_retrieved": _us(first, retrieved),
                           "retrieved_to_stored": _us(retrieved, stored),
                           "stored_to_link": _us(stored, sec.known_at if sec else None)},
        },
        "coverage": {"versions": len(h.versions), "links": len(h.links)},
        "ranking": {"value": None, "basis": "NOT_RANKED: breakpoints are sealed at window open (§10.9 rule 5)"},
        "outcome": {"status": "PENDING", "basis": "OUTCOME_CLOCK_SEPARATE (§2.2); NONE_READ_IN_BURN_IN"},
    }
    canon = E.canonical(body)
    vid = hashlib.sha256(json.dumps(canon, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
                         .encode("ascii")).hexdigest()
    return {"card_id": cid, "version_id": vid, "kind": canon["kind"], "body": canon,
            "read": {"cutoff": E.canonical({"t": cutoff})["t"], "stored_to_cutoff_us": _us(stored, cutoff)}}


def cards(histories: Iterable[E.EventHistory], cutoff: datetime,
          moves: Mapping[str, Mapping[str, Any]] | None = None) -> list[dict]:
    """One record per history, in event-id order, each with its day-0 move when ``moves`` has one. A history that
    cannot give an honest record raises."""
    moves = moves or {}
    return [card_of(h, cutoff, moves.get(h.event_id)) for h in sorted(histories, key=lambda h: h.event_id)]


def summary(records: Sequence[Mapping[str, Any]]) -> dict:
    """Counts only: records by kind, abstentions by reason (each reason that applies), cards by family."""
    reasons = Counter(r["reason"] for x in records for r in x["body"]["abstention"]["reasons"])
    fam = Counter(x["body"]["mechanism"]["family"] or "UNKNOWN" for x in records if x["kind"] == CARD)
    return {"records": len(records), "by_kind": dict(sorted(Counter(x["kind"] for x in records).items())),
            "abstention_reasons": {k: reasons[k] for k in REASONS if reasons[k]},
            "cards_by_family": dict(sorted(fam.items()))}


CODE = (*DE.CODE, "analysis/d1_research_cards.py", "analysis/d1_card_record.py")


def main(argv: Iterable[str] | None = None, *, engine: Any = None, accepted: Sequence[str] | None = None,
         out: Any = None) -> int:
    p = argparse.ArgumentParser(prog="python -m analysis.d1_research_cards", description=__doc__.split("\n")[0])
    p.add_argument("--from", dest="lo", type=date.fromisoformat, required=True)
    p.add_argument("--to", dest="hi", type=date.fromisoformat, required=True)
    p.add_argument("--at", type=datetime.fromisoformat, default=None, help="the cutoff C (aware ISO instant)")
    p.add_argument("--run-dir", type=Path, default=None, help="the forward-D1 run-record root (GRID_D1_RUN_DIR)")
    p.add_argument("--record", action="store_true", help="append new card versions to the durable card record")
    a = p.parse_args(list(argv) if argv is not None else None)
    out = out or sys.stdout
    if a.hi <= a.lo:
        p.error("--to must be after --from")
    if a.at is not None and a.at.tzinfo is None:
        p.error("--at needs a UTC offset")
    from ingestion.d1_forward import qualified_versions as QV
    from ingestion.d1_forward import store as ST

    if accepted is None:
        accepted = QV.producer_versions(QV.load())
    engine = engine or DE.read_engine()
    if a.at is None:
        with engine.connect() as conn:
            at = conn.execute(DE._DB_NOW).scalar_one().astimezone(UTC)
    else:
        at = a.at.astimezone(UTC)
    lo, hi = DE._midnight(a.lo), DE._midnight(a.hi)
    root = a.run_dir
    if root is None:
        try:
            root = ST.run_dir()
        except (ST.D1StoreError, ValueError):  # unset, or the service settings do not load here
            root = None
    links, link_problems = DE.all_links(root, at, accepted) if root is not None else ({}, ["NO_RUN_DIR"])
    histories = list(DE.read_histories(engine, lo, hi, at, accepted, links=links))
    records = cards(histories, at, read_moves(engine, histories, at, accepted))
    code = ST.code_identity(CODE)
    rec_result: dict | None = None
    if a.record:
        from analysis import d1_card_record as CR

        if root is None:
            rec_result = {"error": "NO_RUN_DIR"}
        else:
            run_id = f"cards-{at.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
            try:
                rec_result = CR.record(root, records, run_id=run_id, cutoff=at, db_now=lambda: ST.db_now(engine),
                                       code=code, accepted=accepted)
            except (CR.CardRecordError, ST.D1StoreError) as exc:  # Busy is a D1StoreError
                rec_result = {"error": f"{type(exc).__name__}: {exc}"}
    run = {"kind": "run", "schema": CARD_SCHEMA, "rules": RULES_VERSION, "cutoff": at.isoformat(),
           "acceptance_from": lo.isoformat(), "acceptance_to": hi.isoformat(), "accepted_producers": list(accepted),
           "links_read": root is not None and not link_problems, "link_problems": link_problems,
           "code": code, "summary": summary(records), "recorded": rec_result}
    out.write(json.dumps(run, sort_keys=True) + "\n")
    for r in records:
        out.write(json.dumps({"kind": "record", "record": r}, sort_keys=True) + "\n")
    return 1 if rec_result is not None and "error" in rec_result else 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
