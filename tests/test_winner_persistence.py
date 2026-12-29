"""winner_persistence_v1: planted skill is found, drift and luck are not (no database)."""

from __future__ import annotations

import json
from datetime import date, timedelta

import numpy as np

from scripts import winner_persistence as wp

PICK_START, CHECK_START = date(2026, 6, 1), wp.CHECK_FIRST_ENTRY


def _rows(seed: int, skilled: int, drift: float = 1.0, units: int = 40) -> list[tuple]:
    """Each unit makes one call a day on one of 20 stocks; the first ``skilled`` ones know the sign."""
    rng = np.random.default_rng(seed)
    rows = []
    for start, n in ((PICK_START, 60), (CHECK_START, 35)):
        for i in range(n):
            d, x = start + timedelta(days=i), start + timedelta(days=i + 1)
            rets = rng.normal(drift, 2.0, 20)
            for u in range(units):
                k = int(rng.integers(20))
                right = rng.random() < 0.8 if u < skilled else rng.random() < 0.5
                side = "BUY" if (rets[k] > rets.mean()) == right else "SELL"
                rows.append(("feed", f"u{u:02d}", f"T{k}", side, d, x, rets[k], "v"))
    return rows


def test_planted_winners_are_picked_and_persist():
    out = wp.signals_part(_rows(1, skilled=5))
    assert out["picked"]["verdict"] == "PASS"
    assert {r["unit"] for r in out["top"][:5]} == {f"feed / u0{i}" for i in range(5)}


def test_luck_does_not_pass_in_most_worlds():
    passes = sum(wp.signals_part(_rows(s, skilled=0))["best_tenth"]["verdict"] == "PASS" for s in range(30))
    assert passes <= 5


def test_always_long_in_a_rising_market_earns_nothing():
    rng = np.random.default_rng(3)
    rows = []
    for i in range(60):
        d = PICK_START + timedelta(days=i)
        rows += [("feed", "bull", f"T{k}", "BUY", d, d + timedelta(days=1), 3.0 + rng.normal(), "v") for k in range(10)]
    values = [v for v, _ in wp.daily_units(rows)["feed / bull"].values()]
    assert abs(np.mean(values)) < 1e-9


def test_option_strikes_collapse_to_one_unit_and_windows_do_not_overlap():
    d = PICK_START
    rows = [("options_flow", f"whale_aapl_{s}", "AAPL", "BUY", d, d + timedelta(days=7), 5.0, "v") for s in (250, 260, 270)]
    rows += [("feed", "x", f"T{k}", "BUY", d, d + timedelta(days=7), 0.0, "v") for k in range(5)]
    units = wp.daily_units(rows)
    assert [u for u in units if u.startswith("options_flow")] == ["options_flow | AAPL"]
    straddle = [("feed", "x", f"T{k}", "BUY", date(2026, 11, 4), date(2026, 11, 11), 1.0, "v") for k in range(6)]
    out = wp.signals_part(straddle)
    assert out["eligible_units"] == 0 and out["check_rows"] == 0


def test_confidence_that_knows_and_confidence_that_does_not():
    rng = np.random.default_rng(5)
    good, bad = [], []
    for i in range(40):
        cd = date(2026, 4, 1) + timedelta(days=i)
        for k in range(20):
            up, conf = rng.random() < 0.7, float(rng.uniform(0.5, 0.95))
            for bucket, right in ((good, rng.random() < conf), (bad, rng.random() < 0.5)):
                side = "CALL" if up == right else "PUT"
                bucket.append((f"T{k}", side, cd + timedelta(days=7), cd, conf, "hit" if right else "miss", 2.0 if up else -2.0))
    assert wp.oracle_part(good, ["CALL", "LONG"])["confidence_rank"]["identifies_winners"]
    assert not wp.oracle_part(bad, ["CALL", "LONG"])["confidence_rank"]["identifies_winners"]
    always_up = [(tk, "CALL", e, c, conf, "hit" if m > 0 else "miss", m) for tk, _, e, c, conf, _, m in bad]
    for band in wp.oracle_part(always_up, ["CALL", "LONG"])["bands"].values():
        assert abs(band["skill"]) < 0.08


def test_row_order_does_not_change_the_signal_result():
    rows = _rows(7, skilled=3)
    rng = np.random.default_rng(0)
    for start in (PICK_START, CHECK_START):  # conflicting copies in both windows
        d, x = start, start + timedelta(days=1)
        rows += [("feed", "u00", "T1", "BUY", d, x, r, "v") for r in (0.0, 10.0)]
    want = wp.signals_part(rows)
    assert want["return_pairs"]["pick"]["pairs_conflicting_excluded"] == 1
    assert want["return_pairs"]["check"]["pairs_conflicting_excluded"] == 1
    for shuffled in (rows[::-1], [rows[i] for i in rng.permutation(len(rows))]):
        assert wp.signals_part(shuffled) == want


def test_a_conflicting_pair_is_left_out_and_a_newer_version_speaks_for_its_pair():
    d, x = PICK_START, PICK_START + timedelta(days=1)
    peers = [("feed", "p", f"T{k}", "BUY", d, x, 0.0, "sig-eval-5") for k in range(5)]
    clash = [("feed", "a", "A", "BUY", d, x, r, "sig-eval-5") for r in (0.0, 10.0)]
    for rows in (peers + clash, clash[::-1] + peers):
        assert "feed / a" not in wp.daily_units(rows)
        assert wp.daily_units(rows)["feed / p"][d][0] == 0.0
    vintages = [("feed", "a", "A", "BUY", d, x, 50.0, "sig-eval-4"), ("feed", "b", "A", "SELL", d, x, 6.0, "sig-eval-5")]
    for rows in (peers + vintages, vintages[::-1] + peers):
        units = wp.daily_units(rows)
        assert units["feed / a"][d][0] == 5.0 and units["feed / b"][d][0] == -5.0
        assert wp.pair_returns(rows)[1]["pairs_with_two_versions"] == 1


def test_no_signal_in_the_check_window_is_null_not_zero():
    out = wp.group_check(["gone"], {})
    assert out["verdict"] == "TOO_FEW_DAYS" and out["units_without_a_signal"] == 1
    assert out["net_mean_pct"] is None and out["gross_mean_pct"] is None and out["net_t"] is None
    assert wp.oracle_part([], ["CALL"])["confidence_rank"]["t"] is None


def test_base_rate_reads_the_move_and_never_opposite_misses():
    cd, exp = date(2026, 4, 1), date(2026, 4, 17)
    rows = [("A", "CALL", exp, cd, 0.6, "miss", 0.0), ("A", "PUT", exp, cd, 0.6, "miss", 0.0),
            ("B", "CALL", exp, cd, 0.6, "hit", 3.0), ("C", "CALL", exp, cd, 0.6, "miss", -3.0),
            ("D", "CALL", exp, cd, 0.6, "hit", 1.0), ("D", "PUT", exp, cd, 0.6, "hit", -1.0),
            ("E", "CALL", exp, cd, 0.6, "miss", None)]
    want = wp.oracle_part(rows, ["CALL"])
    assert want["tickers_in_base_rate"] == {"directional": 2, "no_change": 1, "contradictory": 1, "unknown": 1}
    assert want["rows_without_a_base_rate"] == 5
    assert want["bands"]["0.55-0.85"]["same_side_base_rate"] == 0.5
    assert wp.oracle_part(rows[::-1], ["CALL"]) == want


def test_leave_one_out_drops_the_calls_own_ticker():
    cd, exp = date(2026, 4, 1), date(2026, 4, 17)
    rows = [("UP", "CALL", exp, cd, 0.6, "hit", 1.0)] + [(f"D{k}", "CALL", exp, cd, 0.4, "miss", -1.0) for k in range(10)]
    band = wp.oracle_part(rows, ["CALL"], leave_one_out=True)["bands"]["0.55-0.85"]
    assert band["same_side_base_rate"] == 0.0 and band["skill"] == 1.0
    assert wp.oracle_part(rows[:10], ["CALL"], leave_one_out=True)["bands"] == {}


def test_no_comparable_unit_gives_null_and_strict_json():
    out = wp.signals_part([r for r in _rows(1, skilled=0) if r[4] < wp.CHECK_FIRST_ENTRY])
    assert out["eligible_units"] and out["rank_correlation_units"] == 0 and out["rank_correlation"] is None
    json.dumps(out, default=str, allow_nan=False)
