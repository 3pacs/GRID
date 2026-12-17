"""Forced-flow records (GRID #1130 item 6; analysis/forced_flow_record.py).

The record keeps the measured (open interest, the capture's clocks, the verified spot) apart from the assumed dealer
sign and the modeled GEX, never shows modeled gamma as known positioning, and recomputes the regime under sign, spot,
expiry and stale-OI cases. Its GEX is DealerGammaEngine's own, so the two cannot disagree.
"""

from __future__ import annotations

import inspect
import json
from datetime import UTC, date, datetime, timedelta

import pandas as pd
import pytest

from analysis import forced_flow_record as F
from physics import dealer_gamma as DG

DAY = date(2026, 12, 16)
STARTED = datetime(2026, 12, 16, 22, 0, tzinfo=UTC)
DONE = datetime(2026, 12, 16, 22, 20, tzinfo=UTC)
SPOT = 100.0


def chain(rows: list[tuple[float, str, float, int]], **attrs) -> pd.DataFrame:
    """(strike, side, open interest, dte); IV 0.2 throughout."""
    df = pd.DataFrame([{"strike": k, "opt_type": s, "open_interest": oi, "implied_volatility": 0.2,
                        "expiry": DAY + timedelta(days=d), "dte": d} for k, s, oi, d in rows])
    df.attrs.update(snap_date=DAY, batch_id="b-1", capture_ordinal=1, capture_started_at=STARTED,
                    capture_completed_at=DONE, **attrs)
    return df


def receipt(price: float = SPOT) -> dict:
    return {"price": price, "obs_date": DAY - timedelta(days=1), "available_at": STARTED - timedelta(hours=8),
            "receipt_id": "r-1"}


#: Calls heavy near spot: long gamma under the convention, short under its reverse.
CALL_HEAVY = [(100, "call", 900_000, 2), (100, "put", 100_000, 2), (105, "call", 300_000, 30),
              (95, "put", 100_000, 30)]


def rec(rows=CALL_HEAVY, **kw) -> dict:
    return F.record_of("SPY", chain(rows), receipt(), **kw)


def case(fam: dict, name: str) -> dict:
    (c,) = [x for x in fam["cases"] if x["case"] == name]
    return c


def test_the_gex_is_dealer_gamma_s_own() -> None:
    df = chain(CALL_HEAVY)
    dge = DG.DealerGammaEngine(db_engine=None)
    b = rec()["body"]
    assert b["estimated"]["gex_at_spot"] == F._dec(dge._gex_at_spot(df, SPOT))
    per_strike = sum(s["net_gex"] for s in dge._compute_per_strike(df, SPOT))
    assert float(b["estimated"]["gex_at_spot"]) == pytest.approx(per_strike, rel=1e-9, abs=1)


@pytest.mark.parametrize("rows", [CALL_HEAVY, [(100, "put", 900_000, 2), (100, "call", 100_000, 2)],
                                  [(100, "call", 10, 2), (100, "put", 10, 2)]])
def test_the_regime_is_the_one_compute_gex_profile_gives(monkeypatch, rows) -> None:
    df = chain(rows, provider_regular_market_at_min=DONE, provider_regular_market_at_max=DONE, created_at_min=DONE,
               created_at_max=DONE)
    r = {**receipt(), "receipt_created_at": DONE, "release_date": DAY, "vintage_date": DAY}
    monkeypatch.setattr(DG.DealerGammaEngine, "_load_chain", lambda self, *a, **k: df)
    monkeypatch.setattr(DG.DealerGammaEngine, "_get_spot_receipt", lambda self, *a, **k: r)
    profile = DG.DealerGammaEngine(db_engine=None).compute_gex_profile("SPY", DAY, capture_batch_id="b-1")
    b = F.record_of("SPY", df, r)["body"]
    assert b["estimated"]["regime"] == profile["regime"]
    assert b["estimated"]["gex_normalized"] == F._dec(profile["gex_normalized"], 4)


def test_measured_assumed_and_modeled_are_apart_and_nothing_is_known_positioning() -> None:
    b = rec()["body"]
    m = b["measured"]
    assert m["open_interest"]["total"] == "1400000" and m["open_interest"]["contracts"] == 4
    assert m["open_interest"]["as_of"] == {"value": None, "basis": F.OI_AS_OF}
    assert m["open_interest"]["by_expiry"] == [
        {"expiry": "2026-12-18", "dte": 2, "call_oi": "900000", "put_oi": "100000"},
        {"expiry": "2027-01-15", "dte": 30, "call_oi": "300000", "put_oi": "100000"}]
    assert m["flows"] == {"value": None, "basis": F.NO_FLOWS}
    assert m["dealer_positioning"] == {"value": None, "basis": F.NO_POSITIONING}
    assert m["spot"]["value"] == "100.00" and m["spot"]["receipt_id"] == "r-1"
    assert b["assumed"] == {"dealer_call_sign": "1", "dealer_put_sign": "-1", "basis": F.ASSUMED,
                            "source": "physics/dealer_gamma.py DEALER_CALL_SIGN / DEALER_PUT_SIGN",
                            "iv_filled": {"value": "0.25", "contracts": 0, "oi_share": "0.0000",
                                          "basis": F.IV_FILL_BASIS}}
    assert b["estimated"]["basis"] == F.MODELED and b["estimated"]["known_positioning"] is False
    assert b["forced_flow"] == {"value": None, "basis": F.NO_FORCED_FLOW} and b["research_only"] is True
    assert b["clocks"]["capture_completed"] == "2026-12-16T22:20:00.000000Z"


def test_the_sign_cases_and_a_regime_that_rests_on_the_convention() -> None:
    s = rec()["body"]["sensitivity"]
    base = float(case(s["sign"], "ASSUMED_CONVENTION")["gex"])
    assert s["baseline_regime"] == F.LONG and case(s["sign"], "ASSUMED_CONVENTION")["regime"] == F.LONG
    assert float(case(s["sign"], "REVERSED")["gex"]) == pytest.approx(-base, abs=1)
    assert case(s["sign"], "REVERSED")["regime"] == F.SHORT
    assert float(case(s["sign"], "DEALER_LONG_BOTH")["gex"]) > base > 0
    assert float(case(s["sign"], "DEALER_SHORT_BOTH")["gex"]) < 0
    assert s["sign"]["holds"] is False and s["robust"] is False  # the regime is the assumption's


def test_spot_cases_use_the_moved_spot() -> None:
    df = chain(CALL_HEAVY)
    dge = DG.DealerGammaEngine(db_engine=None)
    s = rec()["body"]["sensitivity"]["spot"]
    for p in F.SPOT_SHIFTS_PCT:
        x = SPOT * (1 + float(p) / 100)
        c = case(s, f"SPOT_{p}_PCT")
        assert c["gex"] == F._dec(dge._gex_at_spot(df, x)) and c["spot"] == F._dec(x, 2)
        assert c["regime"] == F.regime_of(dge._gex_at_spot(df, x), x)


def test_the_expiry_and_stale_oi_cases_touch_only_the_nearest_expiry() -> None:
    dge = DG.DealerGammaEngine(db_engine=None)
    near = dge._gex_at_spot(chain(CALL_HEAVY[:2]), SPOT)
    far = dge._gex_at_spot(chain(CALL_HEAVY[2:]), SPOT)
    s = rec()["body"]["sensitivity"]
    assert case(s["expiry"], "WITHOUT_NEAREST_EXPIRY")["gex"] == F._dec(far)
    assert s["expiry"]["nearest_expiry_share_of_abs_gex"] == F._dec(abs(near) / (abs(near) + abs(far)), 4)
    for f in F.STALE_OI_FACTORS:
        assert float(case(s["stale_oi"], f"NEAREST_EXPIRY_OI_X{f}")["gex"]) == pytest.approx(far + float(f) * near,
                                                                                            abs=2)
    assert s["stale_oi"]["basis"] == F.STALE_BASIS


def test_one_expiry_has_no_without_nearest_case_and_a_balanced_book_is_neutral_everywhere() -> None:
    s = rec([(100, "call", 10, 2), (100, "put", 10, 2)])["body"]["sensitivity"]
    assert case(s["expiry"], "WITHOUT_NEAREST_EXPIRY") == {"case": "WITHOUT_NEAREST_EXPIRY", "gex": None,
                                                           "regime": None, "basis": "ONE_EXPIRY_ONLY"}
    assert s["expiry"]["holds"] is False  # unknown is not "holds"
    assert s["sign"]["holds"] and s["spot"]["holds"] and s["stale_oi"]["holds"] and s["baseline_regime"] == F.NEUTRAL
    assert s["robust"] is False  # the only family that fails is expiry (#1762 note 1)


def test_a_regime_that_holds_everywhere_is_robust() -> None:
    rows = [(100, "call", 1, 2), (100, "put", 1, 2), (100, "call", 1, 30), (100, "put", 1, 30)]
    s = rec(rows)["body"]["sensitivity"]
    assert s["robust"] is True and s["baseline_regime"] == F.NEUTRAL


def test_the_version_is_content_addressed() -> None:
    a, b = rec(), rec()
    assert a == b and a["record_id"] == "forced-flow:SPY:b-1"
    other = [(100, "call", 900_001, 2), *CALL_HEAVY[1:]]
    assert rec(other)["version_id"] != a["version_id"]
    json.dumps(a["body"])  # canonical: no floats, no datetimes


@pytest.mark.parametrize(("df", "r", "match"), [
    (chain([]), receipt(), "empty"),
    (chain(CALL_HEAVY), {}, "spot"),
    (chain(CALL_HEAVY), receipt(0.0), "spot"),
    (chain([(100, "call", 10, 0)]), receipt(), "positive time"),
])
def test_what_cannot_be_recorded_is_refused(df, r, match) -> None:
    with pytest.raises(F.RecordError, match=match):
        F.record_of("SPY", df, r)


def test_a_clock_without_a_zone_is_refused() -> None:
    df = chain(CALL_HEAVY)
    df.attrs["capture_completed_at"] = DONE.replace(tzinfo=None)
    with pytest.raises(F.RecordError, match="aware"):
        F.record_of("SPY", df, receipt())


def test_non_finite_estimates_are_refused() -> None:
    with pytest.raises(F.RecordError, match="non-finite"):
        F._dec(float("nan"))
    assert F._dec(1234.5678, 2) == "1234.57" and F._dec(-0.0) in {"0", "-0"}


def test_the_regime_band_matches_dealer_gamma() -> None:
    assert F.regime_of(0.51e6 * SPOT, SPOT) == F.LONG and F.regime_of(0.5e6 * SPOT, SPOT) == F.NEUTRAL
    assert F.regime_of(-0.51e6 * SPOT, SPOT) == F.SHORT and F.regime_of(1.0, 0.0) == F.NEUTRAL


# ------------------------------------------------------------------------------------------------ command


class _Stub:
    def __init__(self, sel, df, r) -> None:
        self.sel, self.df, self.r, self.calls = sel, df, r, []


def _patch(monkeypatch, stub: _Stub) -> None:
    def latest(self, ticker, on_or_before, cutoff):
        stub.calls.append(("latest", ticker, on_or_before, cutoff))
        return stub.sel

    def load(self, ticker, day, *, capture_batch_id=None, cutoff=None):
        stub.calls.append(("load", ticker, day, capture_batch_id, cutoff))
        return stub.df

    def spot(self, ticker, completed):
        stub.calls.append(("spot", ticker, completed))
        return stub.r

    monkeypatch.setattr(DG.DealerGammaEngine, "latest_completed_capture_batch", latest)
    monkeypatch.setattr(DG.DealerGammaEngine, "_load_chain", load)
    monkeypatch.setattr(DG.DealerGammaEngine, "_get_spot_receipt", spot)


AT = datetime(2026, 12, 17, 3, 0, tzinfo=UTC)


def test_the_command_reads_one_batch_at_the_cutoff_and_prints_its_record(monkeypatch, capsys) -> None:
    stub = _Stub((DAY, "b-1"), chain(CALL_HEAVY), receipt())
    _patch(monkeypatch, stub)
    assert F.main(["--at", AT.isoformat()], engine=object(), now=AT) == 0
    line = json.loads(capsys.readouterr().out)
    assert line["status"] == "OK" and line["version_id"] == rec()["version_id"]
    # On or before the cutoff's trading day (as compute_latest_completed_gex_profile reads); the batch it returns
    # is loaded at the same cutoff, and the spot is the one known before that batch completed.
    assert stub.calls == [("latest", "SPY", AT.date(), AT), ("load", "SPY", DAY, "b-1", AT), ("spot", "SPY", DONE)]


@pytest.mark.parametrize(("sel", "df", "r", "why"), [
    (None, None, None, "no completed capture"),
    ((DAY, "b-1"), pd.DataFrame(), None, "did not load"),
    ((DAY, "b-1"), chain(CALL_HEAVY), None, "no verified spot"),
])
def test_the_command_fails_closed(monkeypatch, capsys, sel, df, r, why) -> None:
    _patch(monkeypatch, _Stub(sel, df, r))
    assert F.main([], engine=object(), now=AT) == 3
    line = json.loads(capsys.readouterr().out)
    assert line["status"] == F.UNAVAILABLE and why in line["why"] and "body" not in line
    _, got, said = F.read(DG.DealerGammaEngine(db_engine=None), "SPY", AT)
    assert got is None and why in said  # a reported gap never comes with a spot to use


def test_the_command_refuses_a_cutoff_without_a_zone() -> None:
    with pytest.raises(SystemExit):
        F.main(["--at", "2026-12-17T03:00:00"], engine=object())


def test_a_cutoff_before_the_capture_completed_reads_an_earlier_session(monkeypatch) -> None:
    stub = _Stub(None, None, None)
    _patch(monkeypatch, stub)
    F.main([], engine=object(), now=datetime(2026, 12, 19, 15, 0, tzinfo=UTC))  # a Saturday
    assert stub.calls[0][2] == date(2026, 12, 18)  # the last trading day on or before the cutoff's date



# ------------------------------------------------------------------------------------------------ #1762 review notes


@pytest.mark.parametrize(("family", "rows"), [
    ("sign", [(96, "call", 20_000, 2), (96, "call", 200_000, 30)]),
    ("spot", [(96, "call", 100_000, 2), (96, "call", 100, 30)]),
    ("stale_oi", [(100, "call", 15_000, 2), (100, "call", 100, 30)]),
    ("expiry", [(100, "call", 10, 2), (100, "put", 10, 2)]),  # one expiry: the case is unknown, never "holds"
])
def test_one_family_failing_alone_makes_the_record_not_robust(family: str, rows) -> None:
    s = rec(rows)["body"]["sensitivity"]
    assert [f for f in ("sign", "spot", "expiry", "stale_oi") if not s[f]["holds"]] == [family]
    assert s["robust"] is False


@pytest.mark.parametrize("rows", [[(100, "call", 300_000, 2), (100, "put", 600_000, 30)],   # near long, far short
                                  [(100, "put", 300_000, 2), (100, "call", 600_000, 30)]])  # near short, far long
def test_the_nearest_expiry_share_uses_absolute_gex_across_mixed_signs(rows) -> None:
    dge = DG.DealerGammaEngine(db_engine=None)
    near, far = dge._gex_at_spot(chain(rows[:1]), SPOT), dge._gex_at_spot(chain(rows[1:]), SPOT)
    assert near * far < 0
    share = rec(rows)["body"]["sensitivity"]["expiry"]["nearest_expiry_share_of_abs_gex"]
    assert share == F._dec(abs(near) / (abs(near) + abs(far)), 4) and 0 < float(share) < 1


def test_contracts_without_a_positive_iv_are_counted_as_assumed() -> None:
    rows = [(100, "call", 900_000, 2), (100, "put", 100_000, 2), (105, "call", 300_000, 30)]
    df = chain(rows)
    df.loc[1, "implied_volatility"] = 0.0
    df.loc[2, "implied_volatility"] = float("nan")
    filled = F.record_of("SPY", df, receipt())["body"]
    assert filled["assumed"]["iv_filled"] == {"value": F.IV_FILL, "contracts": 2, "oi_share": "0.3077",
                                              "basis": F.IV_FILL_BASIS}  # 400,000 of 1,300,000
    same = chain(rows)
    same.loc[[1, 2], "implied_volatility"] = float(F.IV_FILL)  # the engine's fill is what IV_FILL says
    assert F.record_of("SPY", same, receipt())["body"]["estimated"] == filled["estimated"]


def test_the_rate_is_the_engine_s_default() -> None:
    default = inspect.signature(DG.DealerGammaEngine.__init__).parameters["risk_free_rate"].default
    assert rec()["body"]["estimated"]["risk_free_rate"] == F._dec(default, 4)
    assert rec(r=0.03)["body"]["estimated"]["risk_free_rate"] == "0.0300"


@pytest.mark.parametrize("at", [AT, AT - timedelta(minutes=4), AT + timedelta(minutes=4),
                                AT - timedelta(minutes=5), AT + timedelta(minutes=5)])
def test_a_cutoff_at_the_run_is_read_and_says_what_its_selection_is(monkeypatch, capsys, at) -> None:
    stub = _Stub((DAY, "b-1"), chain(CALL_HEAVY), receipt())
    _patch(monkeypatch, stub)
    assert F.main(["--at", at.isoformat()], engine=object(), now=AT) == 0
    line = json.loads(capsys.readouterr().out)
    assert line["selection"] == {"basis": F.SELECTION_BASIS}
    assert line["version_id"] == rec()["version_id"]  # the selection's label is outside the record's hash
    assert stub.calls[0][3] == at  # the batch is selected at the cutoff given


@pytest.mark.parametrize("at", [AT - timedelta(minutes=5, microseconds=1), AT - timedelta(days=30),
                                AT + timedelta(minutes=5, microseconds=1), AT + timedelta(days=1)])
def test_a_cutoff_away_from_the_run_is_refused_before_anything_is_read(monkeypatch, capsys, at) -> None:
    stub = _Stub((DAY, "b-1"), chain(CALL_HEAVY), receipt())
    _patch(monkeypatch, stub)
    assert F.main(["--at", at.isoformat()], engine=object(), now=AT) == 4
    line = json.loads(capsys.readouterr().out)
    assert line["status"] == F.REFUSED and line["why"] == F.SELECTION_BASIS and "body" not in line
    assert stub.calls == []  # no batch selected, loaded or priced


def test_a_past_cutoff_is_refused_before_an_engine_is_built(monkeypatch, capsys) -> None:
    from analysis import d1_event_envelopes as DE

    def boom(*a, **k):  # create_engine never connects, so building one must itself fail the test (#1763 note 1)
        raise AssertionError("an engine was built for a refused cutoff")

    monkeypatch.setattr(DE, "read_engine", boom)
    assert F.main(["--at", (AT - timedelta(days=2)).isoformat()], now=AT) == 4
    assert json.loads(capsys.readouterr().out)["status"] == F.REFUSED
    with pytest.raises(AssertionError, match="engine was built"):  # the patch is live: an accepted cutoff reaches it
        F.main(["--at", AT.isoformat()], now=AT)
