"""Module factory, options class: contract identity and quote age in the store reader.

The staged store is keyed by side and whole-dollar strike and keeps no time for a quote. These tests hold two
things: that layout reads exactly as it did (same keys, same values, and its unknowns reported as UNKNOWN), and an
exact store (dated instrument definitions, an event and a receive time per quote) is read by exact contract, point
in time, with one visible reason for everything it leaves out. Nothing is settled by where a row sits in the file:
rows that the stored fields cannot order and that differ are reported as a conflict. Synthetic stores only.
"""

import itertools
import math
import sqlite3
from datetime import timedelta

import numpy as np
import pytest

from analysis import factory_options as fo

LEVELS = fo.load_levels()
DAY, NEXT_DAY = "2023-03-01", "2023-03-02"
SEC = 10 ** 9


def at(hms, day=DAY):
    """Nanoseconds since the epoch for a New York wall time ``HH:MM`` or ``HH:MM:SS`` on ``day``."""
    return int(fo.et(day, hms).timestamp()) * SEC


def staged_store(path, oi, q5, strike_type="integer"):
    con = sqlite3.connect(path)
    con.executescript(f"""
        create table sessions (day text primary key, open_px real, n_contracts integer);
        create table oi (day text, cp text, strike {strike_type}, oi integer, primary key (day, cp, strike));
        create table q5 (day text, cp text, strike {strike_type}, hm text, bid real, ask real,
                         primary key (day, cp, strike, hm));""")
    con.execute("insert into sessions values (?, 400, ?)", (DAY, len(oi)))
    con.executemany("insert into oi values (?, ?, ?, ?)", [(DAY, *r) for r in oi])
    con.executemany("insert into q5 values (?, ?, ?, ?, ?, ?)", [(DAY, *r) for r in q5])
    con.commit()
    con.close()
    return path


QUOTE_EXTRA = ("seq", "bid_size", "ask_size", "venue", "flags", "carried")


def exact_store(path, instruments, oi, quotes=(), adjusted=False, published=False, extra=False):
    """``instruments``: (id, root, expiry, cp, strike_milli, multiplier[, effective, received[, adjusted]]); a
    definition is effective and received at 04:00 on the day unless given. ``oi``: (id, oi[, published]).
    ``quotes``: (id, event, recv, bid, ask[, seq, bid_size, ask_size, venue, flags, carried]). The three flags add
    the optional columns: ``adjusted`` on instruments, ``published`` on oi, the six quote fields."""
    con = sqlite3.connect(path)
    con.executescript(f"""
        create table sessions (day text primary key, open_px real, n_contracts integer);
        create table instruments (instrument_id integer, root text, expiry text, cp text, strike_milli integer,
                                  multiplier real, effective, received{", adjusted" if adjusted else ""});
        create table oi (day text, instrument_id integer, oi integer{", published" if published else ""});
        create table quotes (day text, instrument_id integer, ts_event, ts_recv, bid real, ask real
                             {"".join(", " + c for c in QUOTE_EXTRA) if extra else ""});""")
    con.execute("insert into sessions values (?, 400, ?)", (DAY, len(oi)))
    for r in instruments:
        row = (*r[:6], *(r[6:8] or (at("04:00"), at("04:00"))), *((r[8] if len(r) > 8 else 0,) if adjusted else ()))
        con.execute(f"insert into instruments values ({', '.join('?' * len(row))})", row)
    for r in oi:
        row = (DAY, *r[:2], *((r[2] if len(r) > 2 else None,) if published else ()))
        con.execute(f"insert into oi values ({', '.join('?' * len(row))})", row)
    for r in quotes:
        row = (DAY, *r[:5], *((*r[5:], *[None] * (11 - len(r))) if extra else ()))
        con.execute(f"insert into quotes values ({', '.join('?' * len(row))})", row)
    con.commit()
    con.close()
    return path


def q(event, recv, bid, ask, **more):
    return fo.QuoteRow(event, recv, bid, ask, **more)


def ok(bid, ask, updated, received, since=None, bid_size=None, ask_size=None, venue=None, flags=None):
    return "ok", fo.QuoteDetail(bid, ask, updated, received, updated if since is None else since, bid_size,
                                ask_size, venue, flags)


def reader_before_this_change(path, day, wanted):
    """The store read as it was before exact keys: the query and the ``int`` cast, copied."""
    con = sqlite3.connect(path)
    oi = {(cp, int(k)): int(v) for cp, k, v in con.execute("select cp, strike, oi from oi where day = ?", (day,))}
    marks = {}
    qs = ",".join("?" * len(wanted))
    for cp, k, hm, bid, ask in con.execute(
            f"select cp, strike, hm, bid, ask from q5 where day = ? and hm in ({qs})", (day, *wanted)):
        marks.setdefault(hm, {})[(cp, int(k))] = (bid, ask)
    con.close()
    return oi, marks


def book(spot=400.0):
    """(cp, strike, oi) at $1 strikes within $25, as the staged store holds them."""
    out = []
    for k in range(375, 426):
        near = math.exp(-(((k - spot) / 8.0) ** 2))
        out += [("C", k, int(800 * near) + 50), ("P", k, int(800 * near) + 50)]
    return out


def price(k, call, mark="13:55", spot=400.0, iv=0.15):
    T = (fo.et(DAY, "16:00") - fo.et(DAY, mark) - timedelta(minutes=1)).total_seconds() / (365 * 86400.0)
    return float(fo._bs_price(spot, np.array([float(k)]), T, np.array([iv]), np.array([call]), LEVELS.RATE,
                              LEVELS.DIVY)[0])


# --- the staged layout is unchanged, and says what it cannot show ----------------------------------------------

def test_the_staged_layout_reads_exactly_as_before_and_reports_its_unknowns(tmp_path):
    oi = book()
    q5 = [(cp, k, m, round(0.99 * price(k, cp == "C", m), 4), round(1.01 * price(k, cp == "C", m), 4))
          for cp, k, _v in oi for m in ("13:55", "14:55")] + [("C", 400, "09:55", None, 1.0)]
    path = staged_store(tmp_path / "gexhist.db", oi, q5)
    gex = fo.GexHist(path, ("14:00", "15:00"))
    od = gex.day(DAY)
    old_oi, old_marks = reader_before_this_change(path, DAY, gex.wanted)
    assert gex.wanted == ["13:55", "14:55"] and not gex.exact
    assert od.oi == old_oi and od.marks == old_marks and len(od.oi) == 102
    assert list(od.oi) == list(old_oi) and all(type(k[1]) is int for k in od.oi)      # same keys, same order, whole numbers
    assert all(list(od.marks[m]) == list(old_marks[m]) for m in old_marks)
    assert (od.contracts, od.excluded, od.quote_status, od.quote_detail, od.age_bands) == ({}, {}, {}, {}, {})
    rows, n_iv = fo.dte0_rows(od, LEVELS, "13:55", 400.0)
    assert (rows, n_iv) == fo.dte0_rows(fo.OptionDay(DAY, old_oi, od.known_at, old_marks), LEVELS, "13:55", 400.0)
    assert len(rows) == 102 and n_iv >= 30
    opt = fo.OptionsInputs(gex, levels=LEVELS)
    opt.features_at(DAY, Bars(), "14:00", fo.et(DAY, "14:00"), ("OIR1",))
    cov = opt.coverage()["gexhist"]
    assert cov["identity"].startswith("UNKNOWN") and cov["multiplier"].startswith("UNKNOWN")
    assert cov["quote_age"].startswith("UNKNOWN") and "carried-forward" in cov["quote_age"]
    assert cov["standardness"].startswith("UNKNOWN") and cov["oi_time"].startswith("UNKNOWN")
    assert cov["sessions_read_oi_time_unknown"] == 1                 # the default clock is applied, not proven
    assert not {"contracts_excluded", "quotes_by_status", "ok_quotes_by_age_of_last_update", "quote_fields",
                "stale_seconds_exploratory"} & set(cov)


def test_a_fractional_strike_in_the_staged_layout_is_refused_not_folded_onto_its_neighbour(tmp_path):
    whole = staged_store(tmp_path / "whole.db", [("C", 500.0, 7)], [("C", 500.0, "13:55", 1.0, 1.1)], "real")
    assert fo.GexHist(whole, ("14:00",)).day(DAY).oi == {("C", 500): 7}           # a whole number stored as real is fine
    half = staged_store(tmp_path / "half.db", [("C", 500, 7), ("C", 500.5, 9)], [], "real")
    assert reader_before_this_change(half, DAY, ["13:55"])[0] == {("C", 500): 9}  # what the cast used to do: one key
    with pytest.raises(fo.OptionsDataError, match="no exact key"):
        fo.GexHist(half, ("14:00",)).day(DAY)
    quote = staged_store(tmp_path / "quote.db", [("C", 500, 7)], [("C", 500.5, "13:55", 1.0, 1.1)], "real")
    with pytest.raises(fo.OptionsDataError, match="no exact key"):
        fo.GexHist(quote, ("14:00",)).day(DAY)


# --- exact identity ------------------------------------------------------------------------------------------

def test_a_half_dollar_strike_and_another_expiry_stay_their_own_contracts(tmp_path):
    path = exact_store(tmp_path / "x.db", [
        (1, "SPY", DAY, "C", 500_000, 100), (2, "SPY", DAY, "C", 500_500, 100), (3, "SPY", NEXT_DAY, "C", 500_000, 100),
        (4, "SPY", DAY, "P", 500_000, 100)], [(1, 11), (2, 22), (3, 33), (4, 44)])
    gex = fo.GexHist(path, ("14:00",))
    od = gex.day(DAY)
    assert gex.exact and od.oi == {("C", 500): 11, ("C", 500.5): 22, ("P", 500): 44}
    assert od.contracts[("C", 500.5)] == fo.Contract("SPY", DAY, "C", 500_500)
    assert od.contracts[("C", 500)] == fo.Contract("SPY", DAY, "C", 500_000) and type(next(iter(od.oi))[1]) is int
    assert od.excluded == {"other_expiry": 1}                                       # the next day's 500 call: not summed in
    rows, _ = fo.dte0_rows(od, LEVELS, "13:55", 500.0)
    assert sorted((r["side"], r["strike"], r["oi"]) for r in rows) == \
        [("call", 500.0, 11.0), ("call", 500.5, 22.0), ("put", 500.0, 44.0)]
    assert fo.Contract("SPY", DAY, "P", 432_125).key == ("P", 432.125)


def test_two_instruments_claiming_one_contract_are_both_left_out_under_a_reason(tmp_path):
    ins = [(1, "SPY", DAY, "C", 500_000, 100), (2, "SPY", DAY, "C", 500_000, 100), (3, "SPY", DAY, "P", 500_000, 100)]
    for order in ([(1, 11), (2, 22), (3, 33)], [(3, 33), (2, 22), (1, 11)]):          # whichever is stored first
        path = exact_store(tmp_path / f"x{order[0][0]}.db", ins, order,
                           [(1, at("13:54:00"), at("13:54:01"), 1.0, 1.1), (3, at("13:54:00"), at("13:54:01"), 2.0, 2.1)])
        od = fo.GexHist(path, ("14:00",)).day(DAY)
        assert od.oi == {("P", 500): 33} and od.excluded == {"ambiguous_identity": 2}
        assert od.marks["13:55"] == {("P", 500): (2.0, 2.1)} and od.quote_status["13:55"] == {"ok": 1}


def test_an_instrument_stored_twice_is_one_row_only_when_the_copies_are_identical(tmp_path):
    ins = [(1, "SPY", DAY, "C", 500_000, 100), (1, "SPY", DAY, "C", 500_000, 100), (2, "SPY", DAY, "C", 501_000, 100)]
    same = fo.GexHist(exact_store(tmp_path / "a.db", ins, [(1, 11), (1, 11), (2, 22)]), ("14:00",)).day(DAY)
    assert same.oi == {("C", 500): 11, ("C", 501): 22} and same.excluded == {}
    for n, order in enumerate(([(1, 11), (1, 12), (2, 22)], [(1, 12), (2, 22), (1, 11)])):
        od = fo.GexHist(exact_store(tmp_path / f"b{n}.db", ins, order), ("14:00",)).day(DAY)
        assert od.oi == {("C", 501): 22} and od.excluded == {"ambiguous_open_interest": 2}
    bad = fo.GexHist(exact_store(tmp_path / "c.db", ins, [(1, None), (2, -1)]), ("14:00",)).day(DAY)
    assert bad.oi == {} and bad.excluded == {"malformed_open_interest": 2}


def test_an_unknown_or_adjusted_multiplier_is_left_out_with_its_reason_never_assumed_standard(tmp_path):
    path = exact_store(tmp_path / "x.db", [
        (1, "SPY", DAY, "C", 500_000, 100), (2, "SPY", DAY, "C", 501_000, None), (3, "SPY", DAY, "C", 502_000, 10),
        (4, "SPY1", DAY, "C", 503_000, 100), (5, "SPY", DAY, "X", 504_000, 100), (6, "SPY", DAY, "C", 0, 100)],
        [(i, 10 * i) for i in range(1, 8)])                                        # 7 has open interest and no definition
    od = fo.GexHist(path, ("14:00",)).day(DAY)
    assert od.oi == {("C", 500): 10}
    assert od.excluded == {"multiplier_unknown": 1, "adjusted_multiplier": 1, "other_root": 1,
                           "malformed_definition": 2, "no_definition_by_cutoff": 1}
    assert sum(od.excluded.values()) + len(od.oi) == 7                              # every instrument has one fate


def test_definitions_are_dated_and_one_not_available_by_the_cutoff_is_not_used(tmp_path):
    early, late = at("04:00"), at("10:00")                                          # the open-interest clock is 07:30
    path = exact_store(tmp_path / "x.db", [
        (1, "SPY", DAY, "C", 500_000, 100, at("04:00", "2023-02-01"), at("04:00", "2023-02-01")),
        (1, "SPY", DAY, "C", 500_000, 10, early, early),          # a newer definition in force by the cutoff: adjusted
        (2, "SPY", DAY, "C", 501_000, 100, early, early),
        (2, "SPY", DAY, "C", 501_000, 10, late, late),            # takes effect after the cutoff: not yet the definition
        (3, "SPY", DAY, "C", 502_000, 100, early, late),          # effective early, delivered late: not available
        (4, "SPY", DAY, "C", 503_000, 100, late, early),          # effective only later
        (5, "SPY", DAY, "C", 504_000, 100, "soon", early),        # unreadable effective time
        (6, "SPY", DAY, "C", 505_000, 100, early, None)],         # no receive time
        [(i, i) for i in range(1, 7)])
    od = fo.GexHist(path, ("14:00",)).day(DAY)
    assert od.oi == {("C", 501): 2}
    assert od.excluded == {"adjusted_multiplier": 1, "no_definition_by_cutoff": 4}


def test_conflicting_definitions_with_the_same_effective_time_make_the_instrument_ambiguous(tmp_path):
    """No documented order says which of two definitions effective at the same time is the right one, so neither
    is picked: not the one stored first, not the one stored last, not the one received later."""
    early, later = at("04:00"), at("05:00")
    ins = [(1, "SPY", DAY, "C", 500_000, 100, early, early), (1, "SPY", DAY, "C", 505_000, 100, early, later),
           (2, "SPY", DAY, "C", 501_000, 100, early, early), (2, "SPY", DAY, "C", 501_000, 100, early, later),
           (3, "SPY", DAY, "C", 502_000, 100, early, early), (3, "SPY", DAY, "C", 502_000, 10, early, early),
           (3, "SPY", DAY, "C", 503_000, 100, later, later),      # a later effective time is a documented order
           (4, "SPY", DAY, "C", 504_000, 100, later, later), (4, "SPY", DAY, "C", 504_000, 10, later, later),
           (4, "SPY", DAY, "C", 504_000, 100, early, early)]      # the conflict is at the newest effective time
    seen = set()
    for n, order in enumerate(itertools.islice(itertools.permutations(ins), 0, None, 40_321)):
        od = fo.GexHist(exact_store(tmp_path / f"x{n}.db", order, [(i, i) for i in (1, 2, 3, 4)]), ("14:00",)).day(DAY)
        assert od.oi == {("C", 501): 2, ("C", 503): 3} and od.excluded == {"ambiguous_definition": 2}
        seen.add(order[0])
    assert len(seen) > 5                                                              # many different storage orders


def test_an_adjusted_flag_is_used_when_stored_and_reported_unknown_when_not(tmp_path):
    ins = [(1, "SPY", DAY, "C", 500_000, 100, at("04:00"), at("04:00"), 0),
           (2, "SPY", DAY, "C", 501_000, 100, at("04:00"), at("04:00"), 1),          # adjusted, multiplier still 100
           (3, "SPY", DAY, "C", 502_000, 100, at("04:00"), at("04:00"), None),       # not flagged either way
           (4, "SPY", DAY, "C", 503_000, 100, at("04:00"), at("04:00"), "?")]
    flagged = fo.GexHist(exact_store(tmp_path / "f.db", ins, [(i, i) for i in range(1, 5)], adjusted=True), ("14:00",))
    od = flagged.day(DAY)
    assert od.oi == {("C", 500): 1} and od.excluded == {"adjusted_contract": 1, "standardness_unknown": 2}
    assert fo.OptionsInputs(flagged, levels=LEVELS).coverage()["gexhist"]["standardness"].startswith("stored")
    plain = fo.GexHist(exact_store(tmp_path / "p.db", [r[:8] for r in ins], [(i, i) for i in range(1, 5)]), ("14:00",))
    assert len(plain.day(DAY).oi) == 4                    # read on the multiplier alone, and said to be unproven:
    assert fo.OptionsInputs(plain, levels=LEVELS).coverage()["gexhist"]["standardness"].startswith("UNKNOWN")


def test_open_interest_availability_is_checked_apart_from_the_definition(tmp_path):
    ins = [(i, "SPY", DAY, "C", (500 + i) * 1000, 100) for i in (1, 2, 3)]
    quotes = [(i, at("13:54:00"), at("13:54:01"), 1.0, 1.1) for i in (1, 2, 3)]
    plain = fo.GexHist(exact_store(tmp_path / "p.db", ins, [(1, 5), (2, 6), (3, 7)], quotes), ("14:00",))
    od = plain.day(DAY)
    assert od.known_at == fo.oi_known_at(DAY) and od.oi_time.startswith("UNKNOWN") and len(od.oi) == 3
    opt = fo.OptionsInputs(plain, levels=LEVELS)
    opt.features_at(DAY, Bars(), "14:00", fo.et(DAY, "14:00"), ("OIR1",))
    cov = opt.coverage()["gexhist"]
    assert cov["oi_time"].startswith("UNKNOWN") and cov["sessions_read_oi_time_unknown"] == 1
    timed = fo.GexHist(exact_store(tmp_path / "t.db", ins, [(1, 5, at("06:30")), (2, 6, at("09:45:00") + 1), (3, 7)],
                                   quotes, published=True), ("10:00", "14:00"))
    od = timed.day(DAY)
    assert od.oi == {("C", 501): 5, ("C", 502): 6} and od.excluded == {"oi_time_unknown": 1}
    assert od.oi_time.startswith("stored") and od.known_at > fo.et(DAY, "09:45")      # the latest publication, rounded up
    assert od.known_at - fo.et(DAY, "09:45") == timedelta(microseconds=1)
    opt = fo.OptionsInputs(timed, levels=LEVELS)
    opt.features_at(DAY, Bars(), "09:45", fo.et(DAY, "09:45"), ("OIS1",))
    assert opt.counts["oi_not_known"] == 1                                            # not available at 09:45
    opt.features_at(DAY, Bars(), "14:00", fo.et(DAY, "14:00"), ("OIS1",))
    assert (opt.counts["oi_not_known"], opt.counts["decisions"]) == (1, 2)            # available by 14:00
    assert opt.coverage()["gexhist"]["sessions_read_oi_time_unknown"] == 0
    first = fo.GexHist(exact_store(tmp_path / "e.db", ins, [(1, 5, at("06:30"))], published=True), ("14:00",)).day(DAY)
    assert first.known_at == fo.oi_known_at(DAY)                                      # never before the default clock


# --- quote age, point in time --------------------------------------------------------------------------------

MARK, CUT = at("13:55"), at("13:56")


def test_the_quote_is_the_last_update_at_or_before_the_mark_with_its_receive_time():
    rows = [(at("13:50:00"), at("13:50:01"), 1.00, 1.10), (at("13:54:30"), at("13:54:31"), 1.20, 1.30),
            (at("13:55:00") + 1, at("13:55:01"), 9.0, 9.1), (at("13:58:00"), at("13:58:01"), 5.0, 5.1)]
    assert fo.quote_at(rows, MARK, CUT) == ok(1.20, 1.30, at("13:54:30"), at("13:54:31"))
    assert all(fo.quote_at(p, MARK, CUT) == ok(1.20, 1.30, at("13:54:30"), at("13:54:31"))
               for p in itertools.permutations(rows))
    on_the_instant = [*rows[:2], (MARK, MARK + 5, 2.0, 2.1)]
    assert fo.quote_at(on_the_instant, MARK, CUT) == ok(2.0, 2.1, MARK, MARK + 5)
    # an event after the mark's instant never refreshes it, even one received before the cutoff
    assert fo.quote_at(rows[2:], MARK, CUT) == ("no_update", None)


T0, T1 = at("13:54:30"), at("13:54:31")
OLDER = q(at("13:50:00"), at("13:50:01"), 0.90, 1.00)
CONFLICTS = {
    # two rows of one event time that differ and that nothing orders: no rule picks one
    "same time, prices differ": ([q(T0, T1, 1.0, 1.1), q(T0, T1, 1.2, 1.3)], ("ambiguous_update", None)),
    "same time, only the size differs": ([q(T0, T1, 1.0, 1.1, bid_size=5), q(T0, T1, 1.0, 1.1, bid_size=9)],
                                         ("ambiguous_update", None)),
    "same time, only the receive time differs": ([q(T0, T1, 1.0, 1.1), q(T0, T1 + 1, 1.0, 1.1)],
                                                 ("ambiguous_update", None)),
    "same time and sequence, rows differ": ([q(T0, T1, 1.0, 1.1, seq=7), q(T0, T1, 1.2, 1.3, seq=7)],
                                            ("ambiguous_update", None)),
    "same time, one row without a sequence": ([q(T0, T1, 1.0, 1.1, seq=7), q(T0, T1, 1.2, 1.3)],
                                              ("ambiguous_update", None)),
    "conflict, with an older row": ([OLDER, q(T0, T1, 1.0, 1.1), q(T0, T1, 1.2, 1.3)], ("ambiguous_update", None)),
    # the same rows are settled when the store itself says so
    "identical copies of one event": ([q(T0, T1, 1.0, 1.1), q(T0, T1, 1.0, 1.1), OLDER], ok(1.0, 1.1, T0, T1)),
    "ordered by the source's sequence": ([q(T0, T1, 1.0, 1.1, seq=8), q(T0, T1, 1.2, 1.3, seq=7), OLDER],
                                         ok(1.0, 1.1, T0, T1)),
    "sequence, copies of the newest": ([q(T0, T1, 1.2, 1.3, seq=9), q(T0, T1, 1.2, 1.3, seq=9),
                                        q(T0, T1, 1.0, 1.1, seq=8)], ok(1.2, 1.3, T0, T1)),
    "an older conflict, replaced since": ([q(at("13:53:00"), at("13:53:01"), 1.0, 1.1),
                                           q(at("13:53:00"), at("13:53:01"), 1.2, 1.3), q(T0, T1, 1.4, 1.5)],
                                          ok(1.4, 1.5, T0, T1)),
    "a conflict received too late to be seen": ([OLDER, q(T0, CUT + 1, 1.0, 1.1), q(T0, CUT + 2, 1.2, 1.3)],
                                                ok(0.90, 1.00, at("13:50:00"), at("13:50:01"))),
    "a conflict after the mark": ([OLDER, q(MARK + 1, MARK + 2, 1.0, 1.1), q(MARK + 1, MARK + 2, 1.2, 1.3)],
                                  ok(0.90, 1.00, at("13:50:00"), at("13:50:01"))),
}


@pytest.mark.parametrize("name", CONFLICTS)
def test_every_order_of_a_conflicting_set_gives_the_same_status_and_quote(name):
    rows, want = CONFLICTS[name]
    got = {fo.quote_at(list(p), MARK, CUT) for p in itertools.permutations(rows)}
    assert got == {want}


def test_the_order_rows_are_stored_in_never_settles_a_conflict(tmp_path):
    """Two conflicting rows for one contract, stored in either order: the same answer, and no quote."""
    ins = [(1, "SPY", DAY, "C", 400_000, 100), (2, "SPY", DAY, "P", 400_000, 100)]
    conflict = [(1, T0, T1, 1.0, 1.1), (1, T0, T1, 1.2, 1.3)]
    settled = [(2, T0, T1, 2.0, 2.1, 4), (2, T0, T1, 2.2, 2.3, 5)]                    # these carry the source's sequence
    out = []
    for n, quotes in enumerate((conflict + settled, settled[::-1] + conflict[::-1])):
        od = fo.GexHist(exact_store(tmp_path / f"x{n}.db", ins, [(1, 5), (2, 6)], quotes, extra=True), ("14:00",)).day(DAY)
        out.append((od.marks, od.quote_status, od.quote_detail))
    assert out[0] == out[1]
    assert out[0][0] == {"13:55": {("P", 400): (2.2, 2.3)}} and out[0][1] == {"13:55": {"ambiguous_update": 1, "ok": 1}}


def test_an_update_that_changes_only_size_or_venue_is_an_update_and_keeps_both_times():
    """Equal prices are not proof that nothing happened. The age runs from the last genuine update; how long the
    price has stood is kept beside it."""
    set_at, again = at("13:40:00"), at("13:54:50")
    rows = [q(set_at, set_at + SEC, 1.0, 1.1, bid_size=10, ask_size=10, venue="A"),
            q(again, again + SEC, 1.0, 1.1, bid_size=3, ask_size=10, venue="B", flags=4)]
    assert fo.quote_at(rows, MARK, CUT) == ok(1.0, 1.1, again, again + SEC, since=set_at, bid_size=3, ask_size=10,
                                              venue="B", flags=4)                     # recent, though the price is old
    assert fo.quote_at(rows[:1], MARK, CUT) == ("stale", None)                        # without it: 15 minutes old
    bare = [(set_at, set_at + SEC, 1.0, 1.1), (again, again + SEC, 1.0, 1.1)]         # a store with no sizes at all
    assert fo.quote_at(bare, MARK, CUT) == ok(1.0, 1.1, again, again + SEC, since=set_at)
    back = [(at("13:40:00"), at("13:40:01"), 1.0, 1.1), (at("13:54:00"), at("13:54:01"), 1.2, 1.3),
            (at("13:54:30"), at("13:54:31"), 1.0, 1.1)]                               # moved away and back: set at 13:54:30
    assert fo.quote_at(back, MARK, CUT) == ok(1.0, 1.1, at("13:54:30"), at("13:54:31"))


def test_a_recent_equal_price_update_is_fresh_and_an_old_carried_snapshot_is_not():
    set_at, again = at("13:40:00"), at("13:54:50")
    update = q(set_at, set_at + SEC, 1.0, 1.1, bid_size=10, carried=0)
    genuine = q(again, again + SEC, 1.0, 1.1, bid_size=10, carried=0)                 # same price, same size: an update
    snapshot = q(again, again + SEC, 1.0, 1.1, bid_size=10, carried=1)                # the same row, marked as carried
    assert fo.quote_at([update, genuine], MARK, CUT) == ok(1.0, 1.1, again, again + SEC, since=set_at, bid_size=10)
    assert fo.quote_at([update, snapshot], MARK, CUT) == ("stale", None)              # its update is 15 minutes old
    fresh = q(at("13:52:00"), at("13:52:01"), 1.0, 1.1, bid_size=7, carried=0)
    for rows in itertools.permutations([update, fresh, snapshot, q(at("13:53:00"), at("13:53:01"), 1.0, 1.1, carried=1)]):
        assert fo.quote_at(rows, MARK, CUT) == ok(1.0, 1.1, at("13:52:00"), at("13:52:01"), since=set_at, bid_size=7)
    # a snapshot rests on a stored update of the same book, or it is no quote
    assert fo.quote_at([snapshot], MARK, CUT) == ("no_update", None)
    assert fo.quote_at([q(set_at, set_at + SEC, 0.8, 0.9), snapshot], MARK, CUT) == ("no_update", None)
    two = [q(at("13:52:00"), at("13:52:01"), 1.0, 1.1, bid_size=1), q(at("13:52:00"), at("13:52:01"), 1.0, 1.1, bid_size=2)]
    assert {fo.quote_at([*p, snapshot], MARK, CUT) for p in itertools.permutations(two)} == {("ambiguous_update", None)}
    odd = q(again, again + SEC, 1.0, 1.1, carried="?")                                # an unreadable mark renews nothing
    assert fo.quote_at([update, odd], MARK, CUT) == ("stale", None)
    by_seq = [q(again, again + SEC, 1.0, 1.1, seq=1, carried=0), q(again, again + SEC, 1.0, 1.1, seq=2, carried=1)]
    assert fo.quote_at(by_seq[::-1], MARK, CUT) == ok(1.0, 1.1, again, again + SEC)   # the update behind the snapshot


INF, NAN = float("inf"), float("nan")


@pytest.mark.parametrize("bid, ask, status", [
    (1.0, 1.1, "ok"), (0.0, 0.05, "ok"), (1.0, 1.0, "ok"),
    (NAN, 1.1, "invalid_book"), (1.0, NAN, "invalid_book"), (NAN, NAN, "invalid_book"),
    (1.0, INF, "invalid_book"), (INF, INF, "invalid_book"), (INF, 1.1, "invalid_book"),
    (-INF, 1.1, "invalid_book"), (1.0, -INF, "invalid_book"), (-INF, INF, "invalid_book"),
    (1.2, 1.1, "invalid_book"), (-0.01, 1.0, "invalid_book"), (0.0, 0.0, "invalid_book"), (1.0, -1.0, "invalid_book"),
    (None, 1.0, "invalid_book"), (1.0, None, "invalid_book"), ("1.0", 1.1, "invalid_book"), (True, 1.1, "invalid_book")])
def test_a_bid_or_ask_that_is_not_a_finite_number_or_not_a_market_is_invalid(bid, ask, status):
    good = (at("13:53:00"), at("13:53:01"), 0.5, 0.6)
    assert fo.quote_at([good, (at("13:54:00"), at("13:54:01"), bid, ask)], MARK, CUT)[0] == status


def test_non_finite_prices_in_a_store_never_reach_a_mark(tmp_path):
    ins = [(i, "SPY", DAY, "C", (400 + i) * 1000, 100) for i in range(1, 6)]
    prices = {1: (1.0, 1.1), 2: (1.0, INF), 3: (-INF, 1.1), 4: (INF, INF), 5: (NAN, 1.1)}   # the last is stored as null
    quotes = [(i, at("13:54:00"), at("13:54:01"), *prices[i]) for i in prices]
    od = fo.GexHist(exact_store(tmp_path / "x.db", ins, [(i, 5) for i in prices], quotes), ("14:00",)).day(DAY)
    assert od.marks["13:55"] == {("C", 401): (1.0, 1.1)} and od.quote_status["13:55"] == {"ok": 1, "invalid_book": 4}
    rows, n_iv = fo.dte0_rows(od, LEVELS, "13:55", 400.0)
    assert len(rows) == 5 and all(r["iv"] is None for r in rows if r["strike"] != 401.0)


def test_the_stale_bound_is_an_exploratory_parameter_and_ok_quotes_are_counted_by_age(tmp_path):
    edge = MARK - fo.EXPLORATORY_STALE_SECONDS * SEC
    assert fo.EXPLORATORY_STALE_SECONDS == 300
    assert fo.quote_at([(edge, edge + 1, 1.0, 1.1)], MARK, CUT)[0] == "ok"
    assert fo.quote_at([(edge - 1, edge, 1.0, 1.1)], MARK, CUT) == ("stale", None)
    assert fo.quote_at([(edge - 1, edge, 1.0, 1.1)], MARK, CUT, 600)[0] == "ok"       # another bound, another answer
    assert fo.quote_at([(MARK - 30 * SEC, MARK, 1.0, 1.1)], MARK, CUT, 10) == ("stale", None)
    assert [fo.age_band(n) for n in (0, SEC, SEC + 1, 10 * SEC, 60 * SEC, 300 * SEC, 300 * SEC + 1)] == \
        ["<=1s", "<=1s", "<=10s", "<=10s", "<=60s", "<=300s", ">300s"]
    ages = (0, 1, 5, 45, 200, 301, 900)                                              # seconds before the mark
    oi = book()                                                                       # 102 contracts, each age in turn
    n = {s: len(range(i, len(oi), len(ages))) for i, s in enumerate(ages)}
    ins = [(i, "SPY", DAY, cp, k * 1000, 100) for i, (cp, k, _v) in enumerate(oi)]
    quotes = [(i, MARK - ages[i % 7] * SEC, MARK - ages[i % 7] * SEC + 1, 1.0, 1.1) for i in range(len(oi))]
    path = exact_store(tmp_path / "x.db", ins, [(i, v) for i, (_cp, _k, v) in enumerate(oi)], quotes)
    for bound, old in ((fo.EXPLORATORY_STALE_SECONDS, 0), (600, n[301])):
        gex = fo.GexHist(path, ("14:00",), stale_seconds=bound)
        od = gex.day(DAY)
        want = {"<=1s": n[0] + n[1], "<=10s": n[5], "<=60s": n[45], "<=300s": n[200], ">300s": old}
        assert od.quote_status["13:55"] == {"ok": sum(want.values()), "stale": 102 - sum(want.values())}
        assert od.age_bands["13:55"] == {b: v for b, v in want.items() if v}
        opt = fo.OptionsInputs(gex, levels=LEVELS)
        opt.features_at(DAY, Bars(), "14:00", fo.et(DAY, "14:00"), ("OIR1",))
        cov = opt.coverage()["gexhist"]
        assert cov["stale_seconds_exploratory"] == bound and f"{bound:g} s (exploratory)" in cov["quote_age"]
        assert cov["ok_quotes_by_age_of_last_update"] == want and sum(want.values()) in (74, 88)
        assert all(v.startswith("UNKNOWN") for v in cov["quote_fields"].values()) and len(cov["quote_fields"]) == 6


def test_a_late_delivery_is_not_used_and_an_unreadable_receive_time_is_unknown_not_fresh():
    in_time = (at("13:53:00"), at("13:53:01"), 1.0, 1.1)
    late = (at("13:54:50"), CUT + 1, 1.2, 1.3)                                          # happened in time, arrived late
    assert fo.quote_at([in_time, late], MARK, CUT) == ok(1.0, 1.1, at("13:53:00"), at("13:53:01"))
    assert fo.quote_at([late], MARK, CUT) == ("late_delivery", None)
    assert fo.quote_at([in_time, (at("13:54:50"), CUT, 1.2, 1.3)], MARK, CUT)[1][:2] == (1.2, 1.3)    # on the cutoff
    for bad in (None, at("13:54:49")):                                                  # missing; before it happened
        assert fo.quote_at([in_time, (at("13:54:50"), bad, 1.2, 1.3)], MARK, CUT) == ("unknown_time", None)
        assert fo.quote_at([(at("13:54:50"), bad, 1.2, 1.3)], MARK, CUT) == ("unknown_time", None)
    # an unreadable receive time on a row the one in view already replaced changes nothing
    assert fo.quote_at([(at("13:50:00"), None, 0.5, 0.6), in_time], MARK, CUT)[0] == "ok"
    # a row with no event time cannot be placed: it could be the quote in force
    assert fo.quote_at([in_time, (None, at("13:54:00"), 1.2, 1.3)], MARK, CUT) == ("unknown_time", None)


def test_a_window_that_starts_without_an_update_is_unknown_not_an_imputed_quote(tmp_path):
    """A store holding only a bounded window: a contract with no update at or before the mark has no known quote
    there, whatever a later row or another mark says."""
    ins = [(1, "SPY", DAY, "C", 400_000, 100), (2, "SPY", DAY, "C", 401_000, 100), (3, "SPY", DAY, "P", 399_000, 100)]
    quotes = [(1, at("13:54:00"), at("13:54:01"), 1.0, 1.1, 1, 20, 30, "X", 0, 0),
              (2, at("13:55:30"), at("13:55:31"), 2.0, 2.1),      # first seen after 13:55: unknown there, known at 14:55
              (1, at("14:54:00"), "2023-03-01T19:54:00.123456789Z", 3.0, 3.1)]         # ISO stamps read the same way
    gex = fo.GexHist(exact_store(tmp_path / "x.db", ins, [(1, 5), (2, 6), (3, 7)], quotes, extra=True),
                     ("14:00", "15:00"))
    od = gex.day(DAY)
    assert od.marks["13:55"] == {("C", 400): (1.0, 1.1)}
    assert od.quote_status["13:55"] == {"ok": 1, "no_update": 2}                        # 401 call and the unquoted put
    assert od.quote_detail["13:55"] == {("C", 400): ok(1.0, 1.1, at("13:54:00"), at("13:54:01"), bid_size=20,
                                                       ask_size=30, venue="X", flags=0)[1]}
    assert od.marks["14:55"] == {("C", 400): (3.0, 3.1)} and od.quote_status["14:55"] == {"ok": 1, "stale": 1, "no_update": 1}
    assert od.quote_detail["14:55"][("C", 400)][2:5] == (at("14:54:00"), at("14:54:00") + 123_456_789, at("14:54:00"))
    rows, n_iv = fo.dte0_rows(od, LEVELS, "13:55", 400.0)
    assert len(rows) == 3 and [r["strike"] for r in rows if r["iv"] is None] == [401.0, 399.0]   # counted, never filled
    cov = fo.OptionsInputs(gex, levels=LEVELS).coverage()["gexhist"]
    assert set(cov["quote_fields"].values()) == {"stored"}


def test_store_timestamps_are_exact_or_refused():
    assert fo._ns(1_677_696_900_000_000_001) == 1_677_696_900_000_000_001
    assert fo._ns("2023-03-01T18:55:00Z") == at("13:55") == fo._ns("2023-03-01T13:55:00-05:00")
    assert fo._ns("2023-03-01T18:55:00.000000001Z") == at("13:55") + 1 and fo._ns("2023-03-01T18:55:00.5Z") == at("13:55") + SEC // 2
    for bad in (None, "", "soon", "2023-03-01T18:55:00", "2023-03-01 18:55:00Z", "2023-13-01T18:55:00Z", 0, -5, True, 1.5):
        assert fo._ns(bad) is None


# --- the exact store through the book ------------------------------------------------------------------------

class Bars:
    """The two reads the options class makes of a SPY session."""
    bars = {"09:30": (400.0,)}

    def close(self, _hm):
        return 400.0


def test_an_exact_store_of_the_same_book_gives_the_same_rows_and_counts_what_it_left_out(tmp_path):
    oi = book()
    quote = {(cp, k): (round(0.99 * price(k, cp == "C"), 4), round(1.01 * price(k, cp == "C"), 4)) for cp, k, _v in oi}
    staged = staged_store(tmp_path / "staged.db", oi, [(cp, k, "13:55", *quote[(cp, k)]) for cp, k, _v in oi])
    ins = [(i, "SPY", DAY, cp, k * 1000, 100) for i, (cp, k, _v) in enumerate(oi, 1)]
    quotes = [(i, at("13:54:00"), at("13:54:01"), *quote[(cp, k)]) for i, (cp, k, _v) in enumerate(oi, 1)]
    extra_ins = [(900, "SPY", DAY, "C", 400_500, 100), (901, "SPY", DAY, "C", 430_000, None)]
    exact = exact_store(tmp_path / "exact.db", ins + extra_ins, [(i, v) for i, (_cp, _k, v) in enumerate(oi, 1)]
                        + [(900, 77), (901, 5)], quotes + [(900, at("13:30:00"), at("13:30:01"), 1.0, 1.1)])
    a = fo.GexHist(staged, ("14:00",)).day(DAY)
    gex = fo.GexHist(exact, ("14:00",))
    b = gex.day(DAY)
    assert {k: v for k, v in b.oi.items() if k != ("C", 400.5)} == a.oi and b.oi[("C", 400.5)] == 77
    priced = {k: q for k, q in a.marks["13:55"].items() if q[1] > 0}                  # a 0.00 x 0.00 book is no quote
    assert b.marks["13:55"] == priced and 30 <= len(priced) < 102                     # the stale half-dollar quote is out
    rows_a, n_a = fo.dte0_rows(a, LEVELS, "13:55", 400.0)
    rows_b, n_b = fo.dte0_rows(b, LEVELS, "13:55", 400.0)
    assert n_a == n_b and [r for r in rows_b if r["strike"] != 400.5] == rows_a
    assert [r["iv"] for r in rows_b if r["strike"] == 400.5] == [None]
    opt = fo.OptionsInputs(gex, levels=LEVELS)
    out = opt.features_at(DAY, Bars(), "14:00", fo.et(DAY, "14:00"), ("OIR1", "OIS1"))
    assert out["OIR1"] is not None and out["OIS1"] is not None
    cov = opt.coverage()["gexhist"]
    assert cov["contracts_excluded"] == {"multiplier_unknown": 1}
    assert cov["quotes_by_status"] == {"invalid_book": 102 - len(priced), "ok": len(priced), "stale": 1}
    assert cov["ok_quotes_by_age_of_last_update"] == {"<=1s": 0, "<=10s": 0, "<=60s": len(priced), "<=300s": 0, ">300s": 0}
    assert cov["identity"].startswith("stored") and cov["multiplier"].startswith("stored") \
        and cov["quote_age"].startswith("stored")
