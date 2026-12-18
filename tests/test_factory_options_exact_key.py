"""Module factory, options class: contract identity and quote age in the store reader.

The staged store is keyed by side and whole-dollar strike and keeps no time for a quote. These tests hold two
things: that layout reads exactly as it did (same keys, same values, and its unknowns reported as UNKNOWN), and an
exact store (dated instrument definitions, an event and a receive time per quote) is read by exact contract, point
in time, with one visible reason for everything it leaves out. Synthetic stores only.
"""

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


def exact_store(path, instruments, oi, quotes=()):
    """``instruments``: (id, root, expiry, cp, strike_milli, multiplier[, effective, received]); a definition is
    effective and received at 04:00 on the day unless given. ``oi``: (id, oi). ``quotes``: (id, event, recv, bid, ask)."""
    con = sqlite3.connect(path)
    con.executescript("""
        create table sessions (day text primary key, open_px real, n_contracts integer);
        create table instruments (instrument_id integer, root text, expiry text, cp text, strike_milli integer,
                                  multiplier real, effective, received);
        create table oi (day text, instrument_id integer, oi integer);
        create table quotes (day text, instrument_id integer, ts_event, ts_recv, bid real, ask real);""")
    con.execute("insert into sessions values (?, 400, ?)", (DAY, len(oi)))
    con.executemany("insert into instruments values (?, ?, ?, ?, ?, ?, ?, ?)",
                    [(*r[:6], *(r[6:] or (at("04:00"), at("04:00")))) for r in instruments])
    con.executemany("insert into oi values (?, ?, ?)", [(DAY, *r) for r in oi])
    con.executemany("insert into quotes values (?, ?, ?, ?, ?, ?)", [(DAY, *r) for r in quotes])
    con.commit()
    con.close()
    return path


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
    assert (od.contracts, od.excluded, od.quote_status, od.quote_times) == ({}, {}, {}, {})
    rows, n_iv = fo.dte0_rows(od, LEVELS, "13:55", 400.0)
    assert (rows, n_iv) == fo.dte0_rows(fo.OptionDay(DAY, old_oi, od.known_at, old_marks), LEVELS, "13:55", 400.0)
    assert len(rows) == 102 and n_iv >= 30
    cov = fo.OptionsInputs(gex, levels=LEVELS).coverage()["gexhist"]
    assert cov["identity"].startswith("UNKNOWN") and cov["multiplier"].startswith("UNKNOWN")
    assert cov["quote_age"].startswith("UNKNOWN") and "carried-forward" in cov["quote_age"]
    assert "contracts_excluded" not in cov and "quotes_by_status" not in cov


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


def test_two_instruments_claiming_one_contract_are_refused(tmp_path):
    path = exact_store(tmp_path / "x.db", [(1, "SPY", DAY, "C", 500_000, 100), (2, "SPY", DAY, "C", 500_000, 100)],
                       [(1, 11), (2, 22)])
    with pytest.raises(fo.OptionsDataError, match="two instruments claim"):
        fo.GexHist(path, ("14:00",)).day(DAY)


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


# --- quote age, point in time --------------------------------------------------------------------------------

MARK, CUT = at("13:55"), at("13:56")


def test_the_quote_is_the_last_update_at_or_before_the_mark_with_its_receive_time():
    rows = [(at("13:50:00"), at("13:50:01"), 1.00, 1.10), (at("13:54:30"), at("13:54:31"), 1.20, 1.30),
            (at("13:55:00") + 1, at("13:55:01"), 9.0, 9.1), (at("13:58:00"), at("13:58:01"), 5.0, 5.1)]
    assert fo._quote_at(rows, MARK, CUT) == ("ok", (1.20, 1.30, at("13:54:30"), at("13:54:31")))
    assert fo._quote_at(list(reversed(rows)), MARK, CUT)[1] == (1.20, 1.30, at("13:54:30"), at("13:54:31"))
    on_the_instant = [*rows[:2], (MARK, MARK + 5, 2.0, 2.1)]
    assert fo._quote_at(on_the_instant, MARK, CUT) == ("ok", (2.0, 2.1, MARK, MARK + 5))
    # an event after the mark's instant never refreshes it, even one received before the cutoff
    assert fo._quote_at(rows[2:], MARK, CUT) == ("no_update", None)


def test_a_repeated_quote_is_not_a_new_update_and_goes_stale_from_the_row_that_set_it():
    set_at = at("13:52:00")
    rows = [(at("13:40:00"), at("13:40:01"), 0.9, 1.0), (set_at, set_at + SEC, 1.0, 1.1),
            (at("13:53:00"), at("13:53:01"), 1.0, 1.1), (at("13:54:59"), at("13:55:00"), 1.0, 1.1)]
    assert fo._quote_at(rows, MARK, CUT) == ("ok", (1.0, 1.1, set_at, set_at + SEC))    # the repeats do not renew it
    old = [(at("13:40:00"), at("13:40:01"), 1.0, 1.1), (at("13:54:59"), at("13:55:00"), 1.0, 1.1)]
    assert fo._quote_at(old, MARK, CUT) == ("stale", None)                              # last set 15 minutes back
    edge = at("13:55") - fo.QUOTE_STALE_SECONDS * SEC
    assert fo._quote_at([(edge, edge + 1, 1.0, 1.1)], MARK, CUT)[0] == "ok"
    assert fo._quote_at([(edge - 1, edge, 1.0, 1.1)], MARK, CUT) == ("stale", None)
    changed_back = [(at("13:40:00"), at("13:40:01"), 1.0, 1.1), (at("13:54:00"), at("13:54:01"), 1.2, 1.3),
                    (at("13:54:30"), at("13:54:31"), 1.0, 1.1)]
    assert fo._quote_at(changed_back, MARK, CUT) == ("ok", (1.0, 1.1, at("13:54:30"), at("13:54:31")))


def test_a_late_delivery_is_not_used_and_an_unreadable_receive_time_is_unknown_not_fresh():
    in_time = (at("13:53:00"), at("13:53:01"), 1.0, 1.1)
    late = (at("13:54:50"), CUT + 1, 1.2, 1.3)                                          # happened in time, arrived late
    assert fo._quote_at([in_time, late], MARK, CUT) == ("ok", (1.0, 1.1, at("13:53:00"), at("13:53:01")))
    assert fo._quote_at([late], MARK, CUT) == ("late_delivery", None)
    assert fo._quote_at([in_time, (at("13:54:50"), CUT, 1.2, 1.3)], MARK, CUT)[1][:2] == (1.2, 1.3)   # on the cutoff
    for bad in (None, at("13:54:49")):                                                  # missing; before it happened
        assert fo._quote_at([in_time, (at("13:54:50"), bad, 1.2, 1.3)], MARK, CUT) == ("unknown_time", None)
        assert fo._quote_at([(at("13:54:50"), bad, 1.2, 1.3)], MARK, CUT) == ("unknown_time", None)
    # an unreadable receive time on a row the one in view already replaced changes nothing
    assert fo._quote_at([(at("13:50:00"), None, 0.5, 0.6), in_time], MARK, CUT)[0] == "ok"
    # a row with no event time cannot be placed: it could be the quote in force
    assert fo._quote_at([in_time, (None, at("13:54:00"), 1.2, 1.3)], MARK, CUT) == ("unknown_time", None)


@pytest.mark.parametrize("bid, ask", [(1.2, 1.1), (-0.01, 1.0), (0.0, 0.0), (1.0, -1.0), (None, 1.0), (1.0, None)])
def test_a_crossed_or_non_positive_book_is_invalid(bid, ask):
    good = (at("13:53:00"), at("13:53:01"), 1.0, 1.1)
    assert fo._quote_at([good, (at("13:54:00"), at("13:54:01"), bid, ask)], MARK, CUT) == ("invalid_book", None)


def test_a_window_that_starts_without_an_update_is_unknown_not_an_imputed_quote(tmp_path):
    """A store holding only a bounded window: a contract with no update at or before the mark has no known quote
    there, whatever a later row or another mark says."""
    ins = [(1, "SPY", DAY, "C", 400_000, 100), (2, "SPY", DAY, "C", 401_000, 100), (3, "SPY", DAY, "P", 399_000, 100)]
    quotes = [(1, at("13:54:00"), at("13:54:01"), 1.0, 1.1),
              (2, at("13:55:30"), at("13:55:31"), 2.0, 2.1),      # first seen after 13:55: unknown there, known at 14:55
              (1, at("14:54:00"), "2023-03-01T19:54:00.123456789Z", 3.0, 3.1)]         # ISO stamps read the same way
    gex = fo.GexHist(exact_store(tmp_path / "x.db", ins, [(1, 5), (2, 6), (3, 7)], quotes), ("14:00", "15:00"))
    od = gex.day(DAY)
    assert od.marks["13:55"] == {("C", 400): (1.0, 1.1)}
    assert od.quote_status["13:55"] == {"ok": 1, "no_update": 2}                        # 401 call and the unquoted put
    assert od.quote_times["13:55"] == {("C", 400): (at("13:54:00"), at("13:54:01"))}
    assert od.marks["14:55"] == {("C", 400): (3.0, 3.1)} and od.quote_status["14:55"] == {"ok": 1, "stale": 1, "no_update": 1}
    assert od.quote_times["14:55"][("C", 400)] == (at("14:54:00"), at("14:54:00") + 123_456_789)
    rows, n_iv = fo.dte0_rows(od, LEVELS, "13:55", 400.0)
    assert len(rows) == 3 and [r["strike"] for r in rows if r["iv"] is None] == [401.0, 399.0]   # counted, never filled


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
    assert cov["identity"].startswith("stored") and cov["multiplier"].startswith("stored") \
        and cov["quote_age"].startswith("stored")
