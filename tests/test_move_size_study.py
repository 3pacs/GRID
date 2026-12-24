"""scripts/move_size_study.py: the files it writes are the files it reads, an exam looks once, and its statistics are right."""
from __future__ import annotations

import json
import sys
import types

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


def test_an_exam_looks_once_and_only_with_the_frozen_code(tmp_path):
    out, frozen = tmp_path / "exam.json", tmp_path / "frozen.json"
    base = ["exam", "--etf", "x", "--vix", "x", "--frozen", str(frozen), "--out", str(out)]
    frozen.write_text(json.dumps({"code": "0" * 64}))
    with pytest.raises(SystemExit, match="changed"):
        study.main(base)
    out.write_text("{}")
    with pytest.raises(SystemExit, match="one look"):
        study.main(base)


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
