"""GRID #1130 item 7: fixed fixtures for the evidence envelope and the research card, with temporal leakage tests.

Each fixture is a **timeline**: rows stored, decision logs written and header records written, each at its own
instant, in the order they happened. A read at a cutoff C sees only what had happened by C: the rows stored by C
(a stand-in for the store's replay), and the run records up to their first line written after C (the real
readers: ``decision_links`` and ``header_links``).

**The leakage test** (:func:`test_no_later_fact_changes_an_earlier_card`): for every fixture, the cards at each
checkpoint C are taken while the timeline is being played, when nothing after C exists yet; at the end, with every
later row and record on disk, the cards at each C are read again. They must be identical, version for version. A
later fact that leaked into an earlier read (a row stored later, a decision log ended later, a header read later)
would change an earlier card. ``card_of`` also refuses any version clock or link known after C.

The cases named by item 7: late news, amended filings, ticker reuse and delisting, split actions, conflicting
sources, unknown links, repeated announcements and unavailable inputs. Several are also tested on PostgreSQL in
their own modules (``test_d1_forward_card_moves_pg``, ``test_d1_edgar_headers_pg``); this module puts them in one
catalogue and plays each forward in time.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from analysis import d1_edgar_headers as HD
from analysis import d1_event_envelopes as DE
from analysis import d1_research_cards as RC
from analysis import d1_selection as S
from analysis import d1_visibility as V
from analysis import evidence_envelope as E
from ingestion.d1_forward import reader as RD
from ingestion.d1_forward import store as ST
from ingestion.d1_forward import universe_run as UR
from tests.test_d1_event_envelopes import decide_run, decision, row
from tests.test_d1_research_cards import DAY0, DAY_PREV, EARLY, PERMA, D, bar_read

CIK1, CIK2 = "0000999001", "0000999002"
ACC1, ACC2, ACC3, ACCA = ("0000999001-26-000001", "0000999001-26-000002", "0000999002-26-000003",
                          "0000999001-26-000009")
PERIOD = "2026-12-15"
ACCEPTED = [UR.PRODUCER_VERSION]


def iso(t: datetime) -> str:
    """An instant as the card body holds it (canonical UTC text, which sorts as time)."""
    return E.canonical({"t": t})["t"]


def at(minutes: float) -> datetime:
    """Minutes after D (20:00 New York on day 0, 2026-12-16)."""
    return D + timedelta(minutes=minutes)


def filing(acc: str, *, stored: datetime, form: str = "8-K", ciks=(CIK1,), accepted: datetime = EARLY,
           items=("2.02", "9.01"), row_id: int = 1, body: str = "a") -> dict:
    r = row(acc, form=form, ciks=ciks, items=items, row_id=row_id, retrieved=stored - timedelta(seconds=1),
            stored=stored)
    r["acceptance_utc"] = accepted
    r["body_sha256"] = body * 64
    r["row_sha256"] = V.row_sha256("d1_edgar_filings", r)
    return r


def header_run(root: Path, run_id: str, rows: list[dict], *, ended: datetime, period: str | None = PERIOD) -> None:
    """A header record run, as ``d1_edgar_headers.run`` writes it, ending at ``ended`` by both clocks."""
    t = [ended - timedelta(seconds=10)]

    def clock() -> datetime:
        t[0] += timedelta(milliseconds=1)
        return t[0]

    with ST.RunLog(root, HD.PRODUCER, HD.RECORD_VERSION, run_id, clock=clock) as log:
        log.write("run_start", cutoff=HD._iso(ended - timedelta(seconds=10)))
        for r in rows:
            log.write("header", accession=r["accession"], form=r["form"], filer_ciks=sorted(r["filer_ciks"]),
                      acceptance_utc=HD._iso(r["acceptance_utc"]), row_sha256=r["row_sha256"],
                      body_sha256=r["body_sha256"], bytes=HD.DISK if period else HD.NO_BYTES, period=period,
                      period_basis=HD.PERIOD if period else HD.NOT_READ, why="")
        log.write("run_end", started_db=HD._iso(ended - timedelta(seconds=10)), ended_db=HD._iso(ended),
                  status="OK")


@dataclass
class Timeline:
    """A world played forward: steps in time order, and the cards taken at each checkpoint as it is played."""

    root: Path
    rows: list[dict] = field(default_factory=list)
    taken: dict[datetime, dict[str, dict]] = field(default_factory=dict)
    moves: Callable[[list[E.EventHistory], datetime], dict] | None = None

    def store(self, r: dict) -> None:
        self.rows.append(r)

    def histories(self, c: datetime) -> list[E.EventHistory]:
        links, _problems = DE.all_links(self.root, c, ACCEPTED)
        by: dict[str, list[dict]] = {}
        for r in self.rows:
            if r["stored_at"] <= c:  # the replay's stand-in: what was stored by C
                by.setdefault(r["accession"], []).append(r)
        return [DE.history_from_read(RD.Read(k, V.VISIBLE, tuple(sorted(v, key=lambda r: r["row_id"])),
                                             tuple(v)), c, links=links.get(k, ()), listing=DE.LISTED_RECEIPT)
                for k, v in sorted(by.items())]

    def cards(self, c: datetime) -> dict[str, dict]:
        hs = self.histories(c)
        moved = self.moves(hs, c) if self.moves else {}
        return {h.event_id: RC.card_of(h, c, moved.get(h.event_id)) for h in hs}

    def check(self, c: datetime) -> dict[str, dict]:
        """Take the cards at ``c``, now, before anything later has happened."""
        self.taken[c] = self.cards(c)
        return self.taken[c]


def reasons(card: dict) -> list[str]:
    return [r["reason"] for r in card["body"]["abstention"]["reasons"]]


def kinds(card: dict) -> list[tuple[str, str]]:
    return sorted((x["kind"], x["basis"]) for x in card["body"]["inferred_links"])


# ------------------------------------------------------------------------------------------------ the fixtures


def late_news(t: Timeline) -> None:
    """An 8-K accepted on day 0 but stored only after D: absent before it is stored, then late, never read."""
    decide_run(t.root, "d1", [decision(ACC1, None, **{"class": "EXCLUDED", "status": S.EXCLUDED_LATE_INPUT,
                                                       "exclusion_kind": "late", "reason": "STORED_AFTER_D"})])
    assert t.check(at(30)) == {}  # D has passed, the 8-K is not stored: no event at all
    t.store(filing(ACC1, stored=at(45)))
    (card,) = t.check(at(60)).values()
    assert card["kind"] == RC.ABSTENTION and reasons(card) == [RC.NO_SECURITY_AT_D]
    assert card["body"]["observations"][0]["stored"] > iso(D)


def amended_filing(t: Timeline) -> None:
    """An 8-K, then its 8-K/A: two events, the original never overwritten; the link comes from the header record."""
    t.store(filing(ACC1, stored=EARLY + timedelta(minutes=5)))
    decide_run(t.root, "d1", [decision(ACC1, PERMA)])
    first = t.check(at(10))[DE.event_id(ACC1)]
    assert first["kind"] == RC.CARD
    t.store(filing(ACCA, form="8-K/A", stored=at(600), accepted=at(590)))
    got = t.check(at(620))
    assert reasons(got[DE.event_id(ACCA)]) == [RC.NOT_AN_8K] and kinds(got[DE.event_id(ACCA)]) == []
    assert got[DE.event_id(ACC1)]["version_id"] == first["version_id"]  # the amendment changes no original
    header_run(t.root, "h1", [r for r in t.rows], ended=at(700))
    after = t.check(at(710))
    assert (E.AMENDS, HD.AMENDS_ONE) in kinds(after[DE.event_id(ACCA)])
    assert after[DE.event_id(ACC1)]["body"]["catalyst"]["event_time"]["basis"] == HD.PERIOD


def ticker_reuse_and_delisting(t: Timeline) -> None:
    """Two issuers, one symbol: CIKs and perma ids, never the symbol, keep them apart. A delisted issuer has no
    security at D and abstains."""
    t.store(filing(ACC1, stored=EARLY + timedelta(minutes=5)))
    t.store(filing(ACC3, ciks=(CIK2,), stored=EARLY + timedelta(minutes=6)))
    t.store(filing(ACC2, stored=EARLY + timedelta(minutes=7)))
    decide_run(t.root, "d1", [decision(ACC1, PERMA), decision(ACC3, "US000000000002", linked_ciks=[CIK2]),
                              decision(ACC2, None, reason="NO_SECURITY_MASTER")])
    got = t.check(at(10))
    one, two, gone = got[DE.event_id(ACC1)], got[DE.event_id(ACC3)], got[DE.event_id(ACC2)]
    assert one["body"]["instrument"]["ids"] == [f"{DE.PERMA}:{PERMA}"]
    assert two["body"]["instrument"]["ids"] == [f"{DE.PERMA}:US000000000002"]
    assert reasons(gone) == [RC.NO_SECURITY_AT_D] and gone["body"]["instrument"]["ids"] == []
    for c in got.values():  # no card carries a trading symbol to join on
        assert "ticker" not in json.dumps(E.canonical(c["body"])).lower().replace("perma_ticker", "")


def split_action(t: Timeline, monkeypatch: pytest.MonkeyPatch) -> None:
    """A 2-for-1 split between P-1 and day 0: the move is split-adjusted (+5 %), not the raw halving (-47.5 %)."""
    monkeypatch.setattr(RC.RD, "read_bars", lambda *a, **k: {PERMA: {
        DAY_PREV: bar_read(DAY_PREV, "100"), DAY0: bar_read(DAY0, "52.5", split="2")}})
    t.moves = lambda hs, c: RC.read_moves(None, hs, c, ACCEPTED)
    t.store(filing(ACC1, stored=EARLY + timedelta(minutes=5)))
    decide_run(t.root, "d1", [decision(ACC1, PERMA, day0=DAY0.isoformat())])
    (card,) = t.check(at(10)).values()
    moved = card["body"]["already_moved"]
    assert card["kind"] == RC.CARD and moved["state"] == RC.READ and str(moved["rounded"]).startswith("0.05")


def conflicting_sources(t: Timeline) -> None:
    """Two stored versions of one filing (revised input), and a rerun of the decision that names another
    security: the revision abstains from then on, and only the session's decision log counts."""
    t.store(filing(ACC1, stored=EARLY + timedelta(minutes=5)))
    decide_run(t.root, "d1", [decision(ACC1, PERMA)])
    decide_run(t.root, "d2", [decision(ACC1, "US000000000002")], ended=at(30))  # a rerun, not the log
    first = t.check(at(40))[DE.event_id(ACC1)]
    assert first["kind"] == RC.CARD and first["body"]["instrument"]["ids"] == [f"{DE.PERMA}:{PERMA}"]
    t.store(filing(ACC1, stored=at(120), row_id=2, items=("2.02",), body="b"))
    later = t.check(at(130))[DE.event_id(ACC1)]
    assert RC.REVISED_INPUT in reasons(later) and later["body"]["coverage"]["versions"] == 2


def unknown_links(t: Timeline) -> None:
    """Links that are unknown say so: no security at D, no header yet (clock 1 unknown), an amendment whose
    original is not in the store."""
    t.store(filing(ACC1, stored=EARLY + timedelta(minutes=5)))
    t.store(filing(ACCA, form="8-K/A", ciks=(CIK2,), stored=EARLY + timedelta(minutes=6)))
    decide_run(t.root, "d1", [decision(ACC1, None, reason="AMBIGUOUS_CO_REGISTRANTS")])
    got = t.check(at(10))
    assert reasons(got[DE.event_id(ACC1)]) == [RC.NO_SECURITY_AT_D]
    assert got[DE.event_id(ACC1)]["body"]["catalyst"]["event_time"] == {
        "value": None, "basis": DE.BASIS["event_time"], "link_id": None}
    header_run(t.root, "h1", [r for r in t.rows if r["accession"] == ACCA], ended=at(60))
    after = t.check(at(70))
    assert (E.AMENDS, HD.AMENDS_NONE) in kinds(after[DE.event_id(ACCA)])


def repeated_announcements(t: Timeline) -> None:
    """The same filer reports the same period twice: two events, each its own card (never merged or counted
    twice), and an amendment of that period names both as ambiguous candidates."""
    t.store(filing(ACC1, stored=EARLY + timedelta(minutes=5)))
    t.store(filing(ACC2, stored=EARLY + timedelta(minutes=50), accepted=EARLY + timedelta(minutes=45)))
    t.store(filing(ACCA, form="8-K/A", stored=at(300), accepted=at(290)))
    header_run(t.root, "h1", list(t.rows), ended=at(400))
    got = t.check(at(410))
    assert len(got) == 3
    amends = [x for x in got[DE.event_id(ACCA)]["body"]["inferred_links"] if x["kind"] == E.AMENDS]
    assert [(x["basis"], x["ids"]) for x in amends] == [
        (HD.AMENDS_MANY, [DE.event_id(ACC1), DE.event_id(ACC2)])]
    times = {got[DE.event_id(a)]["body"]["catalyst"]["event_time"]["value"] for a in (ACC1, ACC2)}
    assert times == {PERIOD}


def unavailable_inputs(t: Timeline) -> None:
    """An input not available by D excludes the event; a decision record that does not verify withholds its links
    (the event reads undecided) while the header record still stands, and the reverse."""
    t.store(filing(ACC1, stored=EARLY + timedelta(minutes=5)))
    (before,) = t.check(at(5)).values()  # the timer's decide failed: nothing decided yet
    assert reasons(before) == [RC.NOT_DECIDED_BY_CUTOFF]
    decide_run(t.root, "d1", [decision(ACC1, PERMA, **{"class": "EXCLUDED", "status": S.EXCLUDED_INPUT,
                                                        "exclusion_kind": "a", "reason": "NO_BARS_BY_D"})],
               ended=at(120))  # a hand decide, two hours late: still replayed at D
    header_run(t.root, "h1", list(t.rows), ended=at(130))
    (card,) = t.check(at(140)).values()
    assert reasons(card) == [RC.NOT_READ_AT_D] and card["body"]["catalyst"]["event_time"]["basis"] == HD.PERIOD


FIXTURES = {f.__name__: f for f in (late_news, amended_filing, ticker_reuse_and_delisting, split_action,
                                    conflicting_sources, unknown_links, repeated_announcements, unavailable_inputs)}


def play(name: str, root: Path, monkeypatch: pytest.MonkeyPatch) -> Timeline:
    t = Timeline(root)
    f = FIXTURES[name]
    f(t, monkeypatch) if name == "split_action" else f(t)
    return t


# ------------------------------------------------------------------------------------------------ the tests


@pytest.mark.parametrize("name", sorted(FIXTURES))
def test_each_fixture_plays_as_described(name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    t = play(name, tmp_path, monkeypatch)
    assert t.taken  # every fixture takes at least one checkpoint


@pytest.mark.parametrize("name", sorted(FIXTURES))
def test_no_later_fact_changes_an_earlier_card(name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    t = play(name, tmp_path, monkeypatch)
    for c, then in t.taken.items():
        now = t.cards(c)  # every later row and record is on disk now
        assert {k: v["version_id"] for k, v in now.items()} == {k: v["version_id"] for k, v in then.items()}, c
        for card in now.values():
            for x in card["body"]["inferred_links"]:
                assert x["known_at"] <= iso(c)
            for o in card["body"]["observations"]:
                assert o["stored"] <= iso(c) and o["retrieved"] <= iso(c)


def test_a_broken_record_withholds_only_its_own_links(tmp_path: Path) -> None:
    t = Timeline(tmp_path)
    t.store(filing(ACC1, stored=EARLY + timedelta(minutes=5)))
    decide_run(tmp_path, "d1", [decision(ACC1, PERMA)])
    header_run(tmp_path, "h1", list(t.rows), ended=at(20))
    c = at(30)
    (path,) = (tmp_path / HD.PRODUCER).glob("runs-*.jsonl")
    good = path.read_text()
    path.write_text(good.replace(f'"period":"{PERIOD}"', '"period":"2026-12-01"'))
    (card,) = t.cards(c).values()
    assert card["kind"] == RC.CARD and card["body"]["catalyst"]["event_time"]["value"] is None  # header withheld
    path.write_text(good)
    (dpath,) = (tmp_path / UR.PRODUCER).glob("runs-*.jsonl")
    dpath.write_text(dpath.read_text().replace(PERMA, "US999999999999"))
    (card,) = t.cards(c).values()
    assert reasons(card) == [RC.NOT_DECIDED_BY_CUTOFF]  # decision log withheld ...
    assert card["body"]["catalyst"]["event_time"]["basis"] == HD.PERIOD  # ... the header still stands


def test_the_catalogue_names_every_case_of_item_7() -> None:
    cases = ("late", "amended", "ticker_reuse", "delisting", "split", "conflicting", "unknown_links", "repeated",
             "unavailable")
    names = " ".join(FIXTURES)
    assert all(c in names for c in cases), [c for c in cases if c not in names]
    assert UTC is not None
