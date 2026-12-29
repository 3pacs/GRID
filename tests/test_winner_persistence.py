"""winner_persistence_v1: planted skill is found, drift and luck are not (no database)."""

from __future__ import annotations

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
                bucket.append((f"T{k}", side, cd + timedelta(days=7), cd, conf, "hit" if right else "miss"))
    assert wp.oracle_part(good, ["CALL", "LONG"])["confidence_rank"]["identifies_winners"]
    assert not wp.oracle_part(bad, ["CALL", "LONG"])["confidence_rank"]["identifies_winners"]
    always_up = [(tk, "CALL", e, c, conf, "hit" if (v == "hit") == (s == "CALL") else "miss") for tk, s, e, c, conf, v in bad]
    for band in wp.oracle_part(always_up, ["CALL", "LONG"])["bands"].values():
        assert abs(band["skill"]) < 0.08
