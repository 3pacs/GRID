"""Forward D1 universe-and-identity decisions (GRID #1129): ``analysis/d1_forward_universe.py``, pure.

Rule 4's SIC table, ruling (d), and rule 9's order of classes on synthetic inputs: an identity snapshot, price files
and bars available by D, and venue evidence. No database, network or clock.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from analysis import d1_forward_universe as FU
from analysis import d1_listing_venue as LV
from analysis import d1_selection as S
from analysis import d1_universe as G3
from tests.d1_forward_support import WeekdayCalendar

CAL = WeekdayCalendar()
P1, P2 = "US000000000201", "US000000000202"
C1, C2, C3 = 999001, 999002, 999003
A = datetime(2027, 3, 3, 17, 0, tzinfo=S.ET).astimezone(UTC)  # after the close: day 0 is Thursday 2027-03-04
DAY0, S_DAY = date(2027, 3, 4), date(2027, 3, 3)


def _c10(c: int) -> str:
    return f"{c:010d}"


# ------------------------------------------------------------------------------------------------ rule 4


def test_the_sic_table_leaves_exactly_the_contracts_unmapped_codes():
    for n in range(10000):
        unmapped = any(lo <= n <= hi for lo, hi in FU.UNMAPPED)
        assert (FU.sic_etf(f"{n:04d}") is None) == unmapped, n


@pytest.mark.parametrize(("code", "etf"), [
    ("6798", "XLRE"), ("6500", "XLRE"), ("6553", "XLRE"), ("6554", "XLF"), ("6324", "XLV"), ("6000", "XLF"),
    ("3812", "XLI"), ("4950", "XLI"), ("4900", "XLU"), ("4922", "XLE"), ("4924", "XLU"), ("7370", "XLK"),
    ("7389", "XLI"), ("7311", "XLC"), ("7320", "XLI"), ("3841", "XLV"), ("2840", "XLP"), ("2845", "XLB"),
    ("7990", "XLY"), ("3600", "XLK"), ("3670", "XLK"), ("5912", "XLP"), ("5911", "XLY"), ("4700", "XLI"),
    ("1531", "XLY"), ("1530", "XLI"), ("3021", "XLY"), ("5171", "XLE"), ("0100", "XLP"), ("8731", "XLV"),
    ("8730", "XLI"), ("2834", "XLV"), ("3571", "XLK"), ("1311", "XLE"), ("4813", "XLC"),
])
def test_the_first_matching_row_wins(code, etf):
    assert FU.sic_etf(code) == etf


@pytest.mark.parametrize("bad", [None, "", "371", "37100", "37a1"])
def test_a_code_that_is_not_four_digits_maps_to_nothing(bad):
    assert FU.sic_etf(bad) is None


# ------------------------------------------------------------------------------------------------ ruling (d)


@pytest.mark.parametrize(("sic", "linking", "want"), [
    ({_c10(C1): "3571"}, [_c10(C1)], ("XLK", "")),
    ({_c10(C1): "3571", _c10(C3): "3572"}, [_c10(C1), _c10(C3)], ("XLK", "")),
    ({_c10(C1): "3571", _c10(C3): None}, [_c10(C1), _c10(C3)], (None, "MISSING_SIC")),  # one with no code
    ({_c10(C1): "3571", _c10(C3): "2834"}, [_c10(C1), _c10(C3)], (None, "UNMAPPED_SIC")),  # two ETFs
    ({_c10(C1): "9995"}, [_c10(C1)], (None, "UNMAPPED_SIC")),
    ({_c10(C1): "3571", _c10(C2): None}, [_c10(C1)], ("XLK", "")),  # a filer that does not link is not read
    ({_c10(C1): "3571"}, [], (None, "MISSING_SIC")),
])
def test_every_linking_filers_code_must_map_to_one_etf(sic, linking, want):
    assert FU.event_sector(sic, linking) == want


# ------------------------------------------------------------------------------------------------ the order


def _ident(tmp: Path, *, same_entity: bool = False, c2_ticker: str = "BRAV") -> G3.Identity:
    rows = [{"t": "sm", "entity_id": "E1", "cik": C1}, {"t": "sm", "entity_id": "E2", "cik": C2},
            {"t": "si", "entity_id": "E1", "id_scheme": "ticker", "id_value": "ALFA", "valid_from": "2020-01-01",
             "valid_to": None, "is_primary": True},
            {"t": "si", "entity_id": "E2", "id_scheme": "ticker", "id_value": c2_ticker, "valid_from": "2020-01-01",
             "valid_to": None, "is_primary": True}]
    if same_entity:  # a second CIK of the same security (a co-registrant on one entity)
        rows.append({"t": "sm", "entity_id": "E1", "cik": C3})
    path = tmp / "ident.jsonl"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))
    return G3.Identity(path)


def _bars(close: str = "30", volume: str = "1000000", day0_close: str = "31", n: int = 75) -> dict:
    days = S._sessions_ending(DAY0, n, CAL)
    out = {d: FU.Bar(Decimal(close), Decimal(volume), Decimal(0), Decimal(1)) for d in days}
    out[DAY0] = FU.Bar(Decimal(day0_close), Decimal(volume), Decimal(0), Decimal(1))
    return out


def _file(perma: str, ticker: str, bars: dict) -> G3.PriceFile:
    days = sorted(bars)
    return G3.PriceFile(perma, ticker, days[0].isoformat(), days[-1].isoformat(), Path(perma))


LISTED = [LV.Evidence(datetime(2015, 6, 1, 14, tzinfo=UTC), "REG", frozenset({"NYSE"}), "", "8-A12B", "x")]


def _inputs(tmp: Path, *, bars: dict | None = None, venue: dict | None = None, gate: str | None = None,
            **ident_kw) -> FU.Inputs:
    b1 = _bars() if bars is None else bars
    b2 = _bars()
    return FU.Inputs(_ident(tmp, **ident_kw), [_file(P1, "ALFA", b1), _file(P2, "BRAV", b2)], {P1: b1, P2: b2},
                     {C1: LISTED, C2: LISTED, C3: LISTED} if venue is None else venue, gate)


def _event(ciks=(C1,), sic=None, gate=None, acceptance=A) -> FU.Event:
    return FU.Event("0000999001-27-000001", tuple(ciks), acceptance, "D1-F1",
                    sic if sic is not None else {_c10(c): "3571" for c in ciks}, gate)


def _cls(d: FU.Decision) -> tuple:
    return d.cls, d.kind, d.reason


def test_a_listed_member_with_a_mapped_sector_is_read(tmp_path):
    d = FU.decide(_event(), _inputs(tmp_path), CAL)
    assert _cls(d) == ("READ", None, "MEMBER_LISTED") and d.sector == "XLK" and d.perma == P1
    assert d.linked_ciks == (_c10(C1),) and d.day0 == DAY0.isoformat() and d.median_dollar_volume == 30_000_000.0
    assert d.status == "READ" and d.record()["class"] == "READ"


@pytest.mark.parametrize(("gate", "kind"), [(S.EXCLUDED_LATE_INPUT, "late"), (S.EXCLUDED_REVISED_INPUT, "revised"),
                                            (S.EXCLUDED_UNKNOWN_AVAILABILITY, "unknown")])
def test_ruling_a_the_events_own_8k_is_gated_first(tmp_path, gate, kind):
    # even an event whose filers are provably unlisted is never classed (b) when its 8-K is not available by D
    none = {C1: [LV.Evidence(datetime(2026, 5, 1, 14, tzinfo=UTC), "COVER", frozenset(), LV.COVER_NONE, "8-K", "y")]}
    d = FU.decide(_event(gate=gate), _inputs(tmp_path, venue=none), CAL)
    assert (d.cls, d.kind, d.status) == ("EXCLUDED", kind, gate)


def test_b_every_filer_provably_unlisted_is_outside(tmp_path):
    none = [LV.Evidence(datetime(2026, 5, 1, 14, tzinfo=UTC), "COVER", frozenset(), LV.COVER_NONE, "8-K", "y")]
    d = FU.decide(_event(), _inputs(tmp_path, venue={C1: none}), CAL)
    assert d.cls == "OUTSIDE_NOT_LISTED" and d.kind is None
    # one filer without proof is not (b); the other linked filer's cover then fails the venue check: (a)
    d = FU.decide(_event(ciks=(C1, C3), sic={_c10(C1): "3571", _c10(C3): "3571"}),
                  _inputs(tmp_path, venue={C1: LISTED, C3: none}, same_entity=True), CAL)
    assert (d.cls, d.kind) == ("EXCLUDED", "a") and d.reason.startswith("VENUE_")


@pytest.mark.parametrize(("gate", "kind"), [("missing", "missing"), (S.EXCLUDED_LATE_INPUT, "late"),
                                            (S.EXCLUDED_REVISED_INPUT, "revised")])
def test_an_identity_snapshot_not_available_by_d_excludes_by_its_kind(tmp_path, gate, kind):
    d = FU.decide(_event(), _inputs(tmp_path, gate=gate), CAL)
    assert (d.cls, d.kind) == ("EXCLUDED", kind)


def test_identity_failures_are_a(tmp_path):
    inp = _inputs(tmp_path)
    assert _cls(FU.decide(_event(ciks=(999777,)), inp, CAL)) == ("EXCLUDED", "a", "NO_SECURITY_MASTER")
    inp.ident = None
    assert _cls(FU.decide(_event(), inp, CAL)) == ("EXCLUDED", "a", "NO_SECURITY_MASTER_SNAPSHOT")
    # two filers linking different securities
    d = FU.decide(_event(ciks=(C1, C2)), _inputs(tmp_path), CAL)
    assert _cls(d) == ("EXCLUDED", "a", "AMBIGUOUS_CO_REGISTRANTS")


def test_a_filer_that_does_not_link_does_not_block_the_event(tmp_path):
    d = FU.decide(_event(ciks=(C1, 999777), sic={_c10(C1): "3571", _c10(999777): None}), _inputs(tmp_path), CAL)
    assert d.cls == "READ" and d.linked_ciks == (_c10(C1),)


def test_a_short_history_is_missing_input_never_below_the_floor(tmp_path):
    d = FU.decide(_event(), _inputs(tmp_path, bars=_bars(volume="1", n=30)), CAL)
    assert _cls(d) == ("EXCLUDED", "missing", "INSUFFICIENT_HISTORY")


@pytest.mark.parametrize(("state", "kind"), [(S.EXCLUDED_LATE_INPUT, "late"), (S.EXCLUDED_REVISED_INPUT, "revised"),
                                             (S.EXCLUDED_UNKNOWN_AVAILABILITY, "unknown"), (None, "missing")])
def test_a_window_bar_not_available_by_d_excludes_by_its_kind(tmp_path, state, kind):
    bars = _bars(volume="1")  # below the floor if it could be measured: it cannot, so never below the floor
    mid = S._sessions_ending(S_DAY, 30, CAL)[0]
    if state is None:
        del bars[mid]
    else:
        bars[mid] = state
    d = FU.decide(_event(), _inputs(tmp_path, bars=bars), CAL)
    assert (d.cls, d.kind) == ("EXCLUDED", kind) and d.reason == f"WINDOW_BAR_{kind.upper()}"


def test_a_bar_with_volume_and_no_positive_close_is_missing_input(tmp_path):
    bars = _bars()
    bars[S._sessions_ending(S_DAY, 10, CAL)[0]] = FU.Bar(Decimal(0), Decimal(500), Decimal(0), Decimal(1))
    assert _cls(FU.decide(_event(), _inputs(tmp_path, bars=bars), CAL)) == ("EXCLUDED", "missing", "BAD_BAR")


def test_below_the_floor_is_outside_and_gets_no_venue_check(tmp_path):
    d = FU.decide(_event(), _inputs(tmp_path, bars=_bars(volume="100"), venue={}), CAL)
    assert d.cls == "OUTSIDE_BELOW_FLOOR" and d.median_dollar_volume == 3000.0


def test_a_zero_day0_move_on_adjusted_closes_is_not_eligible(tmp_path):
    assert FU.decide(_event(), _inputs(tmp_path, bars=_bars(day0_close="30"), venue={}), CAL).cls == "NOT_ELIGIBLE"
    # a 2-for-1 split on day 0: the raw close halves, the adjusted move is zero (rule 5)
    bars = _bars()
    bars[DAY0] = FU.Bar(Decimal(15), Decimal(1000000), Decimal(0), Decimal(2))
    assert FU.decide(_event(), _inputs(tmp_path, bars=bars), CAL).cls == "NOT_ELIGIBLE"
    # a dividend on day 0 offsets an equal fall
    bars[DAY0] = FU.Bar(Decimal("29.5"), Decimal(1000000), Decimal("0.5"), Decimal(1))
    assert FU.decide(_event(), _inputs(tmp_path, bars=bars), CAL).cls == "NOT_ELIGIBLE"


def test_the_day0_move_spans_every_session_from_p_minus_1(tmp_path):
    bars = _bars()
    assert FU.day0_move(bars, [S_DAY, DAY0]) == Decimal(31) / Decimal(30) - 1
    # an acceptance inside the last 5 minutes before the close: P-1 is the session before, day 0 the session after
    late = datetime(2027, 3, 3, 15, 57, tzinfo=S.ET).astimezone(UTC)
    bars[S_DAY] = FU.Bar(Decimal(33), Decimal(1000000), Decimal(0), Decimal(1))
    bars[DAY0] = FU.Bar(Decimal(30), Decimal(1000000), Decimal(0), Decimal(1))  # back to P-1's close: zero move
    assert FU.decide(_event(acceptance=late), _inputs(tmp_path, bars=bars), CAL).cls == "NOT_ELIGIBLE"


@pytest.mark.parametrize(("state", "kind"), [(S.EXCLUDED_LATE_INPUT, "late"), (None, "missing")])
def test_a_day0_close_not_available_by_d_excludes_by_its_kind(tmp_path, state, kind):
    bars = _bars()
    if state is None:
        del bars[DAY0]
    else:
        bars[DAY0] = state
    d = FU.decide(_event(), _inputs(tmp_path, bars=bars), CAL)
    assert (d.cls, d.kind, d.reason) == ("EXCLUDED", kind, f"DAY0_MOVE_{kind.upper()}")


def test_a_member_the_venue_rule_does_not_show_listed_is_a(tmp_path):
    assert _cls(FU.decide(_event(), _inputs(tmp_path, venue={}), CAL)) == ("EXCLUDED", "a", "VENUE_UNKNOWN")
    gone = LISTED + [LV.Evidence(datetime(2027, 1, 4, 14, tzinfo=UTC), "REM", frozenset({"NYSE"}), "", "25", "z")]
    assert _cls(FU.decide(_event(), _inputs(tmp_path, venue={C1: gone}), CAL))[:2] == ("EXCLUDED", "a")


def test_a_missing_or_unmapped_sic_comes_last(tmp_path):
    d = FU.decide(_event(sic={_c10(C1): None}), _inputs(tmp_path), CAL)
    assert (d.cls, d.kind, d.reason, d.status) == ("EXCLUDED", "sic", "MISSING_SIC", S.EXCLUDED_INPUT)
    d = FU.decide(_event(sic={_c10(C1): "9999"}), _inputs(tmp_path), CAL)
    assert _cls(d) == ("EXCLUDED", "sic", "UNMAPPED_SIC")
    # the venue's (a) comes before the SIC kind
    assert FU.decide(_event(sic={_c10(C1): None}), _inputs(tmp_path, venue={}), CAL).kind == "a"


def test_ruling_d_with_two_linking_filers(tmp_path):
    inp = _inputs(tmp_path, same_entity=True)
    two = (C1, C3)
    assert FU.decide(_event(ciks=two, sic={_c10(C1): "3571", _c10(C3): "3572"}), inp, CAL).sector == "XLK"
    d = FU.decide(_event(ciks=two, sic={_c10(C1): "3571", _c10(C3): None}), inp, CAL)
    assert (d.kind, d.reason) == ("sic", "MISSING_SIC")
    d = FU.decide(_event(ciks=two, sic={_c10(C1): "3571", _c10(C3): "2834"}), inp, CAL)
    assert (d.kind, d.reason) == ("sic", "UNMAPPED_SIC")


# ------------------------------------------------------------------------------------------------ venue evidence


def _filing(acc: str, form: str, at: datetime, kind: str, exchanges=(), reason: str = "", rule=LV.RULE_VERSION):
    return {"accession": acc, "form": form, "acceptance_utc": at,
            "cover_12b": {"rule": rule, "kind": kind, "exchanges": list(exchanges), "reason": reason}}


def test_venue_evidence_reads_listing_filings_and_only_the_first_cover_of_each_stretch():
    t = datetime(2026, 1, 5, 15, tzinfo=UTC)
    rows = [_filing("a1", "8-A12B", t, "REG", ["NYSE"]),
            _filing("a2", "8-K", t + timedelta(days=10), "COVER", ["NYSE"]),
            _filing("a3", "8-K", t + timedelta(days=20), "COVER", []),   # later cover in the stretch: not read
            _filing("a4", "10-K", t + timedelta(days=40), "COVER", ["NYSE"]),
            {"accession": "a5", "form": "8-K/A", "acceptance_utc": t + timedelta(days=41), "cover_12b": None},
            _filing("a6", "25-NSE", t + timedelta(days=50), "REM", ["NYSE"]),
            _filing("a7", "8-K", t + timedelta(days=60), "COVER", [])]   # first cover of the next stretch
    got = FU.venue_evidence(rows)
    assert [e.accession for e in got] == ["a1", "a2", "a4", "a6", "a7"]
    assert got[0] == LV.Evidence(t, "REG", frozenset({"NYSE"}), "", "8-A12B", "a1")


def test_a_reading_from_another_rule_version_makes_the_state_unknown():
    t = datetime(2026, 1, 5, 15, tzinfo=UTC)
    (ev,) = FU.venue_evidence([_filing("a1", "8-A12B", t, "REG", ["NYSE"], rule="d1-g15-venue-rule-v0")])
    assert ev.kind == "BREAK" and LV.status_at([ev], t + timedelta(days=1))[0] == LV.UNKNOWN


def test_an_event_with_no_available_bars_carries_their_states(tmp_path):
    # review note 1 of #1700: a capture outage shows by kind on the decision line
    from analysis.smallcap_universe import Company
    from ingestion.d1_forward import universe_run as UR

    ident = _ident(tmp_path)
    alfa = Company(P1, "alfa", "Alfa Corp", True, False, "common")
    brav = Company(P2, "brav", "Bravo", True, False, "common")
    bars = {P1: {DAY0: S.EXCLUDED_LATE_INPUT, S_DAY: S.EXCLUDED_LATE_INPUT,
                 date(2027, 3, 2): S.EXCLUDED_UNKNOWN_AVAILABILITY,
                 date(2027, 3, 1): FU.Bar(Decimal(1), Decimal(1), Decimal(0), Decimal(1))},
            P2: {DAY0: "missing"}}
    got = UR.price_states(_event(), ident, [alfa, brav], bars)
    assert got == {P1: {S.EXCLUDED_LATE_INPUT: 2, S.EXCLUDED_UNKNOWN_AVAILABILITY: 1}}


@pytest.mark.parametrize(("rc", "out", "rev", "want"), [(0, " M analysis/d1_selection.py\n", "abc", True),
                                                        (0, "", "abc", False), (128, "", "abc", None),
                                                        (0, "", None, None)])
def test_the_code_identity_says_whether_a_named_file_differs_from_the_revision(monkeypatch, rc, out, rev, want):
    # R3 of the §10.7 qualification: a dirty-tree flag next to the file hashes and the revision
    import subprocess
    from types import SimpleNamespace

    from ingestion.d1_forward import store as ST
    from ingestion.d1_forward import universe_run as UR

    monkeypatch.setattr(ST, "code_identity", lambda paths: {"files_sha256": dict.fromkeys(paths, "h"),
                                                            "revision": rev})
    asked = []

    def run(cmd, **kw):
        asked.append(cmd)
        return SimpleNamespace(returncode=rc, stdout=out)

    monkeypatch.setattr(subprocess, "run", run)
    got = UR.code_identity()
    assert got["dirty"] is want and set(got["files_sha256"]) == set(UR.CODE)
    assert asked[0][-len(UR.CODE):] == list(UR.CODE)  # only the named files are checked
