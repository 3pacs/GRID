"""scripts/move_size_study.py: the files it writes are the files it reads, an exam looks once, and its statistics are right."""
from __future__ import annotations

import json
import sys
import types
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import pytest

from analysis import move_size as ms
from scripts import move_size_study as study


class _Conn:
    def __init__(self, rows):
        self.rows, self.sql = rows, []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, q, params=None):
        self.sql.append(str(q))
        return types.SimpleNamespace(fetchall=lambda: self.rows)


def _db(monkeypatch, rows):
    conn = _Conn(rows)
    monkeypatch.setitem(sys.modules, "db", types.SimpleNamespace(get_engine=lambda: types.SimpleNamespace(connect=lambda: conn)))
    monkeypatch.setitem(sys.modules, "sqlalchemy", types.SimpleNamespace(text=lambda x: x))
    return conn


def _rows(days):
    out = []
    for i, d in enumerate(days):
        for j, s in enumerate(study.ETFS):
            c = 100.0 + i + 10 * j
            out += [(f"YF:{s}:{k}", d, v) for k, v in (("open", c - 0.5), ("high", c + 1), ("low", c - 1), ("close", c))]
        out.append(("CBOE:VIX", d, 15.0 + i))
    return out


def test_export_writes_what_the_loaders_read(monkeypatch, tmp_path):
    days = list(pd.bdate_range("2026-01-05", periods=6).date)
    conn = _db(monkeypatch, _rows(days))
    etf, vix = tmp_path / "etf.csv", tmp_path / "vix.csv"
    assert study.main(["export", "--etf", str(etf), "--vix", str(vix)]) == 0
    assert "READ ONLY" in conn.sql[0] and not any(w in " ".join(conn.sql).upper() for w in ("INSERT", "UPDATE ", "DELETE"))
    d = study.prepare(study.load_etfs(etf, None), study.load_vix(vix))
    assert list(d["dates"]) == [str(x) for x in days]
    assert d["vix"].tolist() == [15.0, 16.0, 17.0, 18.0, 19.0, 20.0]
    assert d["r"][3, 0] == pytest.approx(100 * np.log(103 / 102)) and d["r"][3, 1] == pytest.approx(100 * np.log(113 / 112))


def test_export_stops_when_grid_lacks_a_series(monkeypatch, tmp_path):
    _db(monkeypatch, [r for r in _rows(list(pd.bdate_range("2026-01-05", periods=3).date)) if r[0] != "YF:QQQ:low"])
    with pytest.raises(SystemExit, match="YF:QQQ:low"):
        study.main(["export", "--etf", str(tmp_path / "e.csv"), "--vix", str(tmp_path / "v.csv")])


def test_export_takes_equal_ties_and_stops_on_different_ones(monkeypatch, tmp_path):
    rows = _rows(list(pd.bdate_range("2026-01-05", periods=3).date))
    etf, vix = tmp_path / "e.csv", tmp_path / "v.csv"
    argv = ["export", "--etf", str(etf), "--vix", str(vix)]
    name, day, value = rows[0]
    _db(monkeypatch, [*rows, (name, day, value + 1)])
    with pytest.raises(SystemExit, match="tied pull times"):
        study.main(argv)
    assert not etf.exists() and not vix.exists()
    _db(monkeypatch, [*rows, rows[0]])
    assert study.main(argv) == 0
    assert len(study.load_etfs(etf, None)["dates"]) == 3


def _exam(tmp_path, monkeypatch, **changes):
    """A registered exam on inputs that hash; ``run()`` starts it."""
    monkeypatch.setattr(study, "RECEIPTS", tmp_path)
    fz, reg, etf, vix = (tmp_path / n for n in ("frozen.json", "registration.json", "etf.csv", "vix.csv"))
    fz.write_text(json.dumps({"code": study.sha(ms.__file__), "spec": {"form": "log", "inputs": "har", "window": 630}, "best_simple": "A"}))
    reg.write_text(json.dumps({"exam": "test", "reads": "etf", "registered": "2026-04-01", "first": "2026-04-02", "frozen": study.sha(fz),
                               "environment": study.environment(), **changes}))
    etf.write_text("not prices")
    vix.write_text("DATE,CLOSE\n01/05/2026,15\n")
    return lambda: study.main(["exam", "--etf", str(etf), "--vix", str(vix), "--frozen", str(fz), "--registration", str(reg)])


@pytest.mark.parametrize("changes, why", [
    ({"registered": "2026-04-02"}, "already known"), ({"reads": "store"}, "registered to read the store"), ({"frozen": "0" * 64}, "not the registered one"),
    ({"environment": {}}, "changed since"), ({"environment": {**study.environment(), "scorer": "0" * 64}}, "registered: scorer$"),
    ({"exam": "../b"}, "name"), ({"first": "20260402"}, "first has to be a day written YYYY-MM-DD"),
    ({"first": "2026-W14-4"}, "YYYY-MM-DD"), ({"registered": "20260401"}, "registered has to be")])
def test_an_exam_that_is_not_the_registered_one_is_refused_before_its_look_is_spent(tmp_path, monkeypatch, changes, why):
    run = _exam(tmp_path, monkeypatch, **changes)
    with pytest.raises(SystemExit, match=why):
        run()
    assert not list(tmp_path.glob("receipt-*"))


def test_an_exam_needs_the_frozen_code(tmp_path, monkeypatch):
    run = _exam(tmp_path, monkeypatch)
    (tmp_path / "frozen.json").write_text(json.dumps({"code": "0" * 64}))
    with pytest.raises(SystemExit, match="changed"):
        run()


def test_a_crashed_exam_keeps_its_receipt_and_changed_inputs_buy_no_second_look(tmp_path, monkeypatch):
    run = _exam(tmp_path, monkeypatch)
    monkeypatch.setattr(study, "load_etfs", lambda *_: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        run()
    text = (tmp_path / "receipt-test.json").read_text()
    held = json.loads(text)
    assert held["status"] == "STARTED" and held["inputs"]["etf"] == study.sha(tmp_path / "etf.csv")
    assert not (tmp_path / "exam-test.json").exists()
    (tmp_path / "etf.csv").write_text("other prices")
    with pytest.raises(SystemExit, match="one look"):
        run()
    assert (tmp_path / "receipt-test.json").read_text() == text


def test_of_many_starts_at_once_one_gets_the_look(tmp_path, monkeypatch):
    run = _exam(tmp_path, monkeypatch)
    looks = []
    monkeypatch.setattr(study, "score_exam", lambda *_: looks.append(1) or {"pass": None})

    def start(_):
        try:
            return run()
        except SystemExit:
            return "refused"

    with ThreadPoolExecutor(8) as ex:
        got = list(ex.map(start, range(8)))
    assert sorted(map(str, got)) == ["0"] + ["refused"] * 7 and len(looks) == 1


def test_a_new_name_cannot_score_days_an_earlier_exam_reached(tmp_path, monkeypatch):
    spent = study.RECEIPTS
    assert study.spent_through() == "2026-12-22"                       # exam C's last scored day
    for first in ("2026-04-02", "2026-12-22"):
        run = _exam(tmp_path, monkeypatch, exam="new-name", first=first)
        monkeypatch.setattr(study, "RECEIPTS", spent)
        with pytest.raises(SystemExit, match="already spent: earlier exams here reach 2026-12-22"):
            run()
        assert not list(tmp_path.glob("receipt-*")) and not (spent / "receipt-new-name.json").exists()


def test_a_second_name_cannot_score_the_days_of_the_first(tmp_path, monkeypatch):
    run = _exam(tmp_path, monkeypatch)
    monkeypatch.setattr(study, "score_exam", lambda *_: {"pass": None, "days": [3, "2026-04-02", "2026-04-07"]})
    assert run() == 0
    reg = json.loads((tmp_path / "registration.json").read_text())
    for first, ok in (("2026-04-02", False), ("2026-04-07", False), ("2026-04-08", True)):
        (tmp_path / "registration.json").write_text(json.dumps({**reg, "exam": f"again-{first}", "first": first}))
        if ok:
            assert run() == 0
        else:
            with pytest.raises(SystemExit, match="already spent"):
                run()


def test_a_crashed_exam_spends_every_day_up_to_its_receipt(tmp_path, monkeypatch):
    run = _exam(tmp_path, monkeypatch)
    assert study.spent_through() is None
    monkeypatch.setattr(study, "load_etfs", lambda *_: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        run()
    at = json.loads((tmp_path / "receipt-test.json").read_text())["at"][:10]
    assert study.spent_through() == at
    reg = json.loads((tmp_path / "registration.json").read_text())
    (tmp_path / "registration.json").write_text(json.dumps({**reg, "exam": "other", "registered": "2026-04-01", "first": at}))
    with pytest.raises(SystemExit, match="already spent"):
        run()


def test_a_registration_dated_in_the_future_is_refused(tmp_path, monkeypatch):
    run = _exam(tmp_path, monkeypatch, registered="2999-01-01", first="2999-01-02")
    with pytest.raises(SystemExit, match="has not come"):
        run()
    assert not list(tmp_path.glob("receipt-*"))


def test_the_spent_exams_cannot_be_run_again(tmp_path, monkeypatch):
    spent = study.RECEIPTS
    for name in ("a", "b", "c"):
        run = _exam(tmp_path, monkeypatch, exam=name, registered="2026-12-22", first="2026-12-23")
        monkeypatch.setattr(study, "RECEIPTS", spent)
        with pytest.raises(SystemExit, match=f"exam-{name}.json exists"):
            run()


def test_an_exam_on_made_up_prices_counts_what_it_scored_and_what_it_left_out(tmp_path, monkeypatch):
    run = _exam(tmp_path, monkeypatch)
    days = study.sessions("2021-01-04", "2026-12-23", [])
    rng = np.random.default_rng(3)
    cols = {}
    for s in study.ETFS:
        c = 100 * np.exp(np.cumsum(rng.normal(0, 0.01, len(days))))
        o = c * np.exp(rng.normal(0, 0.004, len(days)))
        cols |= {(s, "Open"): o, (s, "High"): np.maximum(o, c) * 1.004, (s, "Low"): np.minimum(o, c) * 0.996, (s, "Close"): c, (s, "Adj Close"): c}
    e = pd.DataFrame(cols, index=days)
    e.drop(index="2026-06-10").to_csv(tmp_path / "etf.csv")
    v = pd.DataFrame({"DATE": pd.to_datetime(days).strftime("%m/%d/%Y"), "CLOSE": 15 + rng.random(len(days))})
    v[~v["DATE"].isin(["08/11/2026", "08/12/2026"])].to_csv(tmp_path / "vix.csv", index=False)
    assert run() == 0
    res = json.loads((tmp_path / "exam-test.json").read_text())
    n = 2 * sum(d >= "2026-04-02" for d in days)
    one = res["support"]["1"]
    assert one["asked"] == n and one["scored"] <= one["outcome_known"] < n
    assert one["scored"] == one["range_finite"] + one["range_infinite"] + one["range_missing"]
    assert res["vix_absent"] == 2 and res["vix_carried_one_day"] == 1 and res["names_left_out"] == []
    assert res["evidence"].startswith("back-test") and res["receipt"] == study.sha(tmp_path / "receipt-test.json")
    with pytest.raises(SystemExit, match="one look"):
        run()


def test_an_exam_with_nothing_to_score_says_so_and_passes_nothing(tmp_path, monkeypatch):
    run = _exam(tmp_path, monkeypatch)
    _etf_file(tmp_path / "etf.csv", study.sessions("2026-01-05", "2026-05-29", []))
    assert run() == 0
    res = json.loads((tmp_path / "exam-test.json").read_text())
    assert res["pass"] is None and "unavailable" in res and res["support"]["1"]["scored"] == 0 < res["support"]["1"]["asked"]
    assert study.spent_through() == json.loads((tmp_path / "receipt-test.json").read_text())["at"][:10]   # it read the prices


def _etf_file(path, days):
    e = pd.DataFrame({(s, n): 100.0 + np.arange(len(days)) for s in study.ETFS for n in ("Open", "High", "Low", "Close", "Adj Close")},
                     index=days)
    e.to_csv(path)
    return path


def test_a_missing_session_stays_as_a_blank_row_and_nothing_is_scored_across_it(tmp_path):
    days = ["2026-01-05", "2026-01-06", "2026-01-08", "2026-01-09"]
    raw = study.load_etfs(_etf_file(tmp_path / "e.csv", days), None)
    assert raw["dates"] == ["2026-01-05", "2026-01-06", "2026-01-07", "2026-01-08", "2026-01-09"]
    assert np.isnan(raw["close"][2]).all()
    v, _ = ms.daily_variance(*(raw[k] for k in study.PRICES))
    assert not np.isfinite(ms.future_sum(v, 1)[1]).any()


@pytest.mark.parametrize("days, why", [(["2026-01-05", "2026-01-07", "2026-01-06"], "out of order"),
                                       (["2026-01-05", "2026-01-06", "2026-01-06"], "repeated"),
                                       (["2025-12-24", "2025-12-25", "2025-12-26"], "not New York sessions")])
def test_days_out_of_order_repeated_or_shut_are_refused(tmp_path, days, why):
    with pytest.raises(SystemExit, match=why):
        study.load_etfs(_etf_file(tmp_path / "e.csv", days), None)


def _store(root, rows):
    (root / "prices").mkdir()
    head = "date,open,high,low,close,adjClose\n"
    (root / "prices" / "AAA.csv").write_text(head + "".join(f"{d},{c},{c},{c},{c},{c}\n" for d, c in rows))
    (root / "members.csv").write_text('date,tickers\n2025-01-01,"AAA"\n')
    (root / "renames.json").write_text('{"renames": {}}')
    return root


def test_the_store_keeps_every_session_and_refuses_two_versions_of_a_day(tmp_path):
    (tmp_path / "ok").mkdir()
    (tmp_path / "bad").mkdir()
    raw = study.load_store(_store(tmp_path / "ok", [("2026-01-05", 1), ("2026-01-05", 1), ("2026-01-07", 3)]))
    assert raw["dates"] == ["2026-01-05", "2026-01-06", "2026-01-07"]
    np.testing.assert_array_equal(raw["close"][:, 0], [1, np.nan, 3])
    with pytest.raises(SystemExit, match="AAA.csv"):
        study.load_store(_store(tmp_path / "bad", [("2026-01-05", 1), ("2026-01-05", 2)]))


def test_holm_and_newey_west():
    assert study.holm([0.01, 0.04, 0.03]) == pytest.approx([0.03, 0.06, 0.06])
    x = np.random.default_rng(0).standard_normal(4000) + 0.05
    assert study.newey_west_t(x, 5) == pytest.approx(x.mean() / (x.std() / np.sqrt(len(x))), rel=0.1)


def test_coverage_interval_is_wider_when_misses_cluster():
    rng = np.random.default_rng(1)
    single = (rng.random((800, 1)) < 0.8).astype(float)
    runs = np.repeat((rng.random((40, 1)) < 0.8).astype(float), 20, axis=0)
    a, b = study.coverage_interval([single]), study.coverage_interval([runs])
    assert a[0] < single.mean() < a[1] and b[1] - b[0] > 2 * (a[1] - a[0])


def test_gain_reads_the_share_of_the_rivals_loss_removed():
    loss = {"M": np.array([[1.0, 3.0], [1.0, np.nan]]), "G": np.array([[2.0, 3.0], [2.0, np.nan]])}
    np.testing.assert_allclose(study.gain(loss, "G", np.array([True, True])), [0.5, 0.0])


def test_the_garch_rival_learns_nothing_from_later_days():
    pytest.importorskip("arch")
    r = np.random.default_rng(2).standard_t(6, 1100)
    a = study.gjr(r)
    r2 = r.copy()
    r2[1051:] = 8.0
    b = study.gjr(r2)
    for h in ms.HORIZONS:
        np.testing.assert_allclose(a[h][:1051], b[h][:1051])
