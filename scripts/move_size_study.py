"""Score the move-size forecast against today's GRID estimate, once, under docs/research/move-size-v2-protocol.md.

    # on a machine that reaches GRID's database: SPY, QQQ and VIX as held today (one read-only query)
    python -m scripts.move_size_study export --etf etf.csv --vix vix.csv
    # an exam that was registered before its first day; DIR holds prices/<TICKER>.csv, members.csv, renames.json
    python -m scripts.move_size_study exam --registration registration-d.json --frozen frozen-v2.json --store DIR --vix vix.csv
    python -m scripts.move_size_study exam --registration registration-e.json --frozen frozen-v2.json --etf etf.csv --vix vix.csv

``dev`` chose the configuration on days up to 2022-12-30. An exam runs once. Its registration names it and pins the model, this
script and the packages; it writes a receipt beside the results before it reads a price; and it refuses a second start. Exams A, B
and C are spent: docs/research/move-size-results.md says what they can and cannot show. A new exam's first day has to come after
every day an earlier result or receipt in this checkout could have scored. The registration's own date is what its author typed:
nothing here checks it against a clock it does not control, so a reviewer checks it against the commit that added the file.
Apart from ``export`` it reads files only. ``arch`` 9.0.0 adds the GARCH rival and the Model Confidence Set to an index exam;
without it they are left out and the result says so.
"""
from __future__ import annotations

import argparse
import bisect
import csv
import hashlib
import importlib.metadata
import importlib.util
import json
import math
import platform
import re
import secrets
import sys
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from datetime import date, datetime, timezone
from itertools import product
from pathlib import Path

import numpy as np
import pandas as pd

from analysis import move_size as ms

DEV_LAST = "2022-12-30"
ETFS = ("SPY", "QQQ")
SIMPLE_ORDER = ("GS", "R", "A", "B", "J")        # simplest first, for the keep-it-simple rule
INPUT_ORDER = {"har": 0, "har_vix": 1, "har_vix_down": 2}
PRICES = ("open", "high", "low", "close", "adjClose")
MIN_EXAM_DAYS = 250
RECEIPTS = Path(__file__).resolve().parents[1] / "docs" / "research" / "move-size"
EVIDENCE = ("back-test on prices as held today: a later correction of an old price is in it, so it does not show what a live "
            "forecast would have said on the day")
CHUNK = 60


def sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def sessions(first: str, last: str, held) -> list:
    """Every New York session from ``first`` through ``last``. A row of the arrays has to be one session, or "5 sessions
    ahead" is not. A session with no prices stays as a blank row, so nothing is scored across it; a day the exchange was
    shut is refused."""
    from ingestion.market_calendar import is_market_open

    days = [d.strftime("%Y-%m-%d") for d in pd.bdate_range(first, last) if is_market_open(d.date())]
    extra = sorted(set(held) - set(days))
    if extra:
        raise SystemExit(f"prices on {len(extra)} days that are not New York sessions, the first being {extra[0]}")
    return days


def load_vix(path: Path) -> pd.Series:
    d = pd.read_csv(path)
    return pd.Series(pd.to_numeric(d["CLOSE"]).values, index=pd.to_datetime(d["DATE"], format="%m/%d/%Y").dt.strftime("%Y-%m-%d"))


def load_etfs(path: Path, last: str | None) -> dict:
    d = pd.read_csv(path, header=[0, 1], index_col=0)
    d.index = d.index.astype(str).str[:10]
    if d.index.has_duplicates or not d.index.is_monotonic_increasing:
        raise SystemExit(f"{path.name}: days are repeated or out of order; the file is refused, not repaired")
    d = d[d.index <= last] if last else d
    d = d.reindex(sessions(d.index[0], d.index[-1], d.index))
    names = {"open": "Open", "high": "High", "low": "Low", "close": "Close", "adjClose": "Adj Close"}
    f = {k: pd.DataFrame({s: pd.to_numeric(d[(s, n)]) for s in ETFS}) for k, n in names.items()}
    return {"dates": list(d.index), "names": list(ETFS), "member": np.ones((len(d), len(ETFS)), bool),
            **{k: x.to_numpy(dtype=float) for k, x in f.items()}}


def load_store(root: Path) -> dict:
    """GRID's Tiingo index store, members by date, the same files the cross-section factory reads."""
    from analysis.cross_section_factory import _price_rows

    store: dict = {k: {} for k in PRICES}
    for p in sorted((root / "prices").glob("*.csv")):
        d = _price_rows(p.read_bytes(), p.name, PRICES)
        if d.empty:
            continue
        d["date"] = d["date"].str[:10]
        d = d.drop_duplicates()
        if d["date"].duplicated().any():
            raise SystemExit(f"{p.name}: one day holds two different rows; the file is refused, not repaired")
        d = d.set_index("date")
        for k in PRICES:
            store[k][p.stem] = d[k]
    f = {k: pd.DataFrame(x).sort_index() for k, x in store.items()}
    held = f["close"].index
    days = sessions(held[0], held[-1], held)
    f = {k: x.reindex(days) for k, x in f.items()}
    dates, names = list(f["close"].index), list(f["close"].columns)
    csv.field_size_limit(16 * 1024 * 1024)
    with open(root / "members.csv", newline="") as fh:
        rows = sorted((r["date"], {t.strip() for t in r["tickers"].split(",")}) for r in csv.DictReader(fh))
    renames = json.loads((root / "renames.json").read_text())["renames"]
    renames = dict(renames)
    at, starts = {n: j for j, n in enumerate(names)}, [d for d, _ in rows]
    member = np.zeros((len(dates), len(names)), bool)
    for i, d in enumerate(dates):
        k = bisect.bisect_right(starts, d) - 1
        cols = [at[x] for x in (renames.get(t, t) for t in (rows[k][1] if k >= 0 else ())) if x in at]
        member[i, cols] = True
    return {"dates": dates, "names": names, "member": member, **{k: x.to_numpy(dtype=float) for k, x in f.items()}}


def prepare(raw: dict, vix: pd.Series) -> dict:
    v, r = ms.daily_variance(*(raw[k] for k in PRICES))
    x = vix.reindex(raw["dates"])
    return {"dates": np.array(raw["dates"]), "names": raw["names"], "member": raw["member"], "v": v, "r": r,
            "vix": x.ffill(limit=1).to_numpy(), "vix_missing": int(x.isna().sum()), "vix_stale": x.isna().to_numpy()}


def gjr(r: np.ndarray, every: int = 21, window: int = 1000) -> dict:
    """GJR-GARCH(1,1) with Student-t errors: the variance of the next h sessions, refit every ``every`` sessions."""
    from arch import arch_model

    t_n = len(r)
    out = {h: np.full(t_n, np.nan) for h in ms.HORIZONS}
    first = int(np.flatnonzero(np.isfinite(r))[0])
    for t0 in range(first + window, t_n, every):
        y = r[t0 - window + 1:t0 + 1]
        y = y[np.isfinite(y)]
        p = arch_model(y, mean="Constant", vol="GARCH", p=1, o=1, q=1, dist="t", rescale=False).fit(disp="off", show_warning=False)
        mu, om, al, ga, be = (p.params[k] for k in ("mu", "omega", "alpha[1]", "gamma[1]", "beta[1]"))
        s2 = float(p.conditional_volatility[-1] ** 2)
        k = al + ga / 2 + be
        nxt = s2
        for t in range(t0, min(t0 + every, t_n)):
            s2 = nxt                                     # the variance of session t, known since the session before
            e = r[t] - mu                                # a session with no price moves the variance by its expected step
            nxt = om + ((al + ga * (e < 0)) * e * e + be * s2 if np.isfinite(e) else k * s2)
            step, tot = nxt, 0.0
            for h in range(1, max(ms.HORIZONS) + 1):
                tot += step
                step = om + k * step
                if h in out:
                    out[h][t] = tot
    return out


def rivals(d: dict, h: int, y: np.ndarray, garch: list | None) -> dict:
    n = d["v"].shape[1]
    g, a = ms.grid_today(d["r"], h), h * ms.vix_variance(d["vix"], n)
    out = {"G": g, "GS": ms.trailing_scale(g, y, h), "A": a, "B": ms.trailing_scale(a, y, h),
           "R": ms.trailing_scale(h * ms.rolling_mean(d["v"], 21), y, h)}
    if garch:
        out["J"] = ms.trailing_scale(np.column_stack([x[h] for x in garch]), y, h)
    return out


def newey_west_t(x: np.ndarray, lags: int) -> float:
    x = x[np.isfinite(x)]
    e = x - x.mean()
    s = e @ e / len(x) + 2 * sum((1 - j / (lags + 1)) * (e[j:] @ e[:-j]) / len(x) for j in range(1, lags + 1))
    return float(x.mean() / math.sqrt(s / len(x)))


def p_two_sided(t: float) -> float:
    return math.erfc(abs(t) / math.sqrt(2))


def holm(p: list) -> list:
    order, out, worst = np.argsort(p), [0.0] * len(p), 0.0
    for i, j in enumerate(order):
        worst = max(worst, min(1.0, (len(p) - i) * p[j]))
        out[j] = worst
    return out


def cmd_dev(a: argparse.Namespace) -> dict:
    raw = load_etfs(a.etf, DEV_LAST)
    vix = load_vix(a.vix)
    d = prepare(raw, vix[vix.index <= DEV_LAST])
    vixv = ms.vix_variance(d["vix"], len(ETFS))
    specs = [ms.Spec(*x) for x in product(ms.FORMS, ms.INPUTS, ms.WINDOWS)]
    garch = [gjr(d["r"][:, j]) for j in range(len(ETFS))]
    table, simple = {s.name: {} for s in specs}, {}
    for h in ms.HORIZONS:
        y = ms.future_sum(d["v"], h)
        fs = {s.name: ms.trailing_scale(ms.har_forecast(d["v"], d["r"], vixv, h, s), y, h) for s in specs}
        rv = rivals(d, h, y, garch)
        good = np.isfinite(y) & np.logical_and.reduce([np.isfinite(x) for x in (*fs.values(), *rv.values())])
        for j, name in enumerate(ETFS):
            g = good[:, j]
            base = ms.qlike(y, rv["GS"])[g, j].mean()
            for k, f in fs.items():
                table[k][f"{name}-{h}"] = float(ms.qlike(y, f)[g, j].mean() / base)
            for k, f in rv.items():
                simple.setdefault(k, {})[f"{name}-{h}"] = float(ms.qlike(y, f)[g, j].mean() / base)
            table.setdefault("_days", {})[f"{name}-{h}"] = [int(g.sum()), str(d["dates"][g][0]), str(d["dates"][g][-1])]
    days = table.pop("_days")
    mean = {k: float(np.mean(list(x.values()))) for k, x in table.items()}
    best = min(mean.values())
    near = [s for s in specs if mean[s.name] <= best * 1.005]
    pick = min(near, key=lambda s: (INPUT_ORDER[s.inputs], mean[s.name]))
    s_mean = {k: float(np.mean(list(x.values()))) for k, x in simple.items()}
    rival = min((k for k in s_mean if k != "G"), key=lambda k: (s_mean[k], SIMPLE_ORDER.index(k)))
    return {"schema": "move-size-frozen/1", "spec": asdict(pick), "best_simple": rival, "data_last": DEV_LAST,
            "loss_vs_GS": {"candidates": mean, "simple": s_mean}, "cells": {**table, **simple}, "days": days,
            "vix_missing": d["vix_missing"], "inputs": {p.name: sha(p) for p in (a.etf, a.vix)},
            "code": sha(Path(ms.__file__))}


def cmd_export(a: argparse.Namespace) -> dict:
    """SPY, QQQ and VIX from ``raw_series``, the newest accepted value of each day, in the shapes the loaders read."""
    from sqlalchemy import text

    from db import get_engine

    ids = {f"YF:{s}:{k}": (s, n) for s in ETFS for k, n in (("open", "Open"), ("high", "High"), ("low", "Low"), ("close", "Close"))}
    # no id tie-break: with one, no index covers the query and it runs past 10 minutes; ties are checked below instead
    q = text("SELECT series_id, obs_date, value FROM (SELECT series_id, obs_date, value, "
             "rank() OVER (PARTITION BY series_id, obs_date ORDER BY pull_timestamp DESC) AS k FROM raw_series "
             "WHERE series_id = ANY(:ids) AND pull_status = 'SUCCESS' AND obs_date >= '2010-01-04' AND obs_date < CURRENT_DATE) t "
             "WHERE k = 1 ORDER BY series_id, obs_date")
    with get_engine().connect() as conn:
        conn.execute(text("SET TRANSACTION READ ONLY"))
        rows = pd.DataFrame(conn.execute(q, {"ids": [*ids, "CBOE:VIX"]}).fetchall(), columns=["id", "day", "value"])
    tied = rows[rows.duplicated(["id", "day"], keep=False)]
    differ = tied.groupby(["id", "day"])["value"].nunique(dropna=False)
    print(f"tied days: {len(differ)}, with different values: {int((differ > 1).sum())}", file=sys.stderr)
    if (differ > 1).any():
        raise SystemExit("tied pull times hold different prices")
    rows = rows.drop_duplicates(["id", "day"])
    wide = rows.pivot(index="day", columns="id", values="value").sort_index()
    wide.index = pd.to_datetime(wide.index).strftime("%Y-%m-%d")
    missing = sorted({*ids, "CBOE:VIX"} - set(wide.columns))
    if missing:
        raise SystemExit(f"GRID holds no rows for {missing}")
    vix = wide["CBOE:VIX"].dropna()
    pd.DataFrame({"DATE": pd.to_datetime(vix.index).strftime("%m/%d/%Y"), "OPEN": vix.values, "HIGH": vix.values, "LOW": vix.values,
                  "CLOSE": vix.values}).to_csv(a.vix, index=False)
    e = wide[list(ids)].dropna(how="all")
    e.columns = pd.MultiIndex.from_tuples([ids[c] for c in e.columns])
    for s in ETFS:
        e[(s, "Adj Close")] = e[(s, "Close")]        # as traded: see the protocol's note on dividends
    e.to_csv(a.etf)
    return {"etf_days": {f"{s} {n}": int(e[(s, n)].notna().sum()) for s, n in ids.values()}, "first": e.index[0], "last": e.index[-1],
            "vix": [len(vix), vix.index[0], vix.index[-1]]}


def _score_chunk(args: tuple) -> dict:
    d, spec, garch, first = args
    f = ms.forecast(d["v"], d["r"], d["vix"], spec)
    out = {}
    for h in ms.HORIZONS:
        y = ms.future_sum(d["v"], h)
        all_f = {"M": f[h]["variance"], **rivals(d, h, y, garch)}
        ok = np.isfinite(y) & d["member"] & np.logical_and.reduce([np.isfinite(x) for x in all_f.values()])
        ok &= (d["dates"] >= first)[:, None]
        move = ms.future_sum(d["r"], h)
        y2 = ms.future_sum(d["r"] ** 2, h)
        out[h] = {"loss": {k: np.where(ok, ms.qlike(y, x), np.nan) for k, x in all_f.items()},
                  "loss2": {k: np.where(ok, ms.qlike_noisy(y2, all_f[k]), np.nan) for k in ("M", "G", "GS")},
                  "hit": np.where(ok & np.isfinite(move) & ~np.isnan(f[h]["half"]), np.abs(move) <= f[h]["half"], np.nan),
                  "half": f[h]["half"]}
    return out


def score(d: dict, spec: ms.Spec, garch: list | None, first: str, workers: int) -> dict:
    n = len(d["names"])
    parts = []
    for i in range(0, n, CHUNK):
        s = slice(i, i + CHUNK)
        parts.append(({"v": d["v"][:, s], "r": d["r"][:, s], "vix": d["vix"], "member": d["member"][:, s], "dates": d["dates"]}, spec, garch, first))
    if len(parts) == 1:
        res = [_score_chunk(parts[0])]
    else:
        with ProcessPoolExecutor(workers) as ex:
            res = list(ex.map(_score_chunk, parts))

    def side_by_side(xs: list) -> np.ndarray:
        return np.concatenate(xs, axis=1)

    return {h: {"loss": {k: side_by_side([x[h]["loss"][k] for x in res]) for k in res[0][h]["loss"]},
                "loss2": {k: side_by_side([x[h]["loss2"][k] for x in res]) for k in res[0][h]["loss2"]},
                "hit": side_by_side([x[h]["hit"] for x in res]), "half": side_by_side([x[h]["half"] for x in res])}
            for h in ms.HORIZONS}


def has_arch() -> bool:
    return importlib.util.find_spec("arch") is not None


def coverage_interval(hits: list, reps: int = 5000, block: int = 21, seed: int = 20261223) -> list:
    """95 % interval of the pooled share of moves inside their range: sessions are redrawn in circular blocks."""
    n = np.sum([np.isfinite(x).sum(axis=1) for x in hits], axis=0).astype(float)
    k = np.sum([np.nansum(x, axis=1) for x in hits], axis=0)
    rng, t = np.random.default_rng(seed), len(n)
    starts = rng.integers(0, t, (reps, math.ceil(t / block)))
    idx = ((starts[..., None] + np.arange(block)) % t).reshape(reps, -1)[:, :t]
    return np.quantile(k[idx].sum(axis=1) / n[idx].sum(axis=1), [0.025, 0.975]).round(4).tolist()


def gain(loss: dict, rival: str, rows: np.ndarray) -> np.ndarray:
    """Share of the rival's loss the candidate removes, per name."""
    with np.errstate(invalid="ignore", divide="ignore"):
        m, g = (np.nansum(loss[k][rows], axis=0) for k in ("M", rival))
        return np.where(g > 0, 1 - m / g, np.nan)


def environment() -> dict:
    """What can change a score besides the inputs: the scorer, the calendar and the packages."""
    from ingestion import market_calendar

    def held(name: str) -> str | None:
        return importlib.metadata.version(name) if importlib.util.find_spec(name) else None

    return {"model": sha(Path(ms.__file__)), "scorer": sha(Path(__file__)), "calendar": sha(Path(market_calendar.__file__)),
            "python": platform.python_version(), **{k: held(k) for k in ("numpy", "pandas", "arch")}}


def input_hashes(a: argparse.Namespace) -> dict:
    """What the exam reads, by content; for the store, every price file by name."""
    out = {"vix": sha(a.vix), "frozen": sha(a.frozen), "registration": sha(a.registration)}
    if a.store is None:
        return {**out, "etf": sha(a.etf)}
    return {**out, "members": sha(a.store / "members.csv"), "renames": sha(a.store / "renames.json"),
            "prices": {p.name: sha(p) for p in sorted((a.store / "prices").glob("*.csv"))}}


def spent_through() -> str | None:
    """The last day an exam recorded in this checkout could have scored: a result's last scored day, or, for an exam with
    a receipt and no scored day (it crashed, or had nothing to score), the day the receipt was written, since it may have
    read every price up to then. None when there is neither."""
    days = []
    for p in sorted(RECEIPTS.glob("exam-*.json")):
        got = json.loads(p.read_text()).get("days")
        if got:
            days.append(str(got[2]))
    for p in sorted(RECEIPTS.glob("receipt-*.json")):
        result = RECEIPTS / p.name.replace("receipt-", "exam-", 1)
        try:
            if not (result.exists() and json.loads(result.read_text()).get("days")):
                days.append(str(json.loads(p.read_text())["at"])[:10])
        except json.JSONDecodeError:                 # being written by another start right now: it may read up to today
            days.append(datetime.now(timezone.utc).date().isoformat())
    return max(days, default=None)


def reserved_through() -> str | None:
    """The last day a forward test has reserved for itself (``scripts/move_size_forward.py``), or None. An exam registered here
    has no last day, so it may only start after this one."""
    return max((json.loads(p.read_text())["verdict_on"] for p in RECEIPTS.glob("forward-*.json")), default=None)


def registered(a: argparse.Namespace) -> dict:
    """The exam's registration, refused when its first day is not after its stated date, when that date is in the future, or
    when something it pins has moved. The stated date is self-declared. ``open_exam`` refuses spent days."""
    reg = json.loads(a.registration.read_text())
    if not re.fullmatch(r"[a-z0-9-]{1,40}", reg["exam"]):
        raise SystemExit("an exam's name is lower-case letters, digits and dashes")
    for k in ("first", "registered"):                # compared as text below, so one spelling only
        if not isinstance(reg[k], str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", reg[k]):
            raise SystemExit(f"exam {reg['exam']}: {k} has to be a day written YYYY-MM-DD")
    if date.fromisoformat(reg["first"]) <= date.fromisoformat(reg["registered"]):
        raise SystemExit(f"exam {reg['exam']} would score days that were already known when it was registered")
    if date.fromisoformat(reg["registered"]) > datetime.now(timezone.utc).date():
        raise SystemExit(f"exam {reg['exam']} is registered on a day that has not come")
    if reg["reads"] != ("etf" if a.store is None else "store"):
        raise SystemExit(f"exam {reg['exam']} is registered to read the {reg['reads']}")
    if reg["frozen"] != sha(a.frozen):
        raise SystemExit("the frozen configuration is not the registered one")
    now = environment()
    moved = sorted(k for k in now if reg["environment"].get(k) != now[k])
    if moved:
        raise SystemExit(f"changed since exam {reg['exam']} was registered: {', '.join(moved)}")
    return reg


def open_exam(a: argparse.Namespace, reg: dict) -> tuple:
    """The one look, spent before any price is read: ``(receipt, where the result goes)``. Both places follow from the exam's
    name alone. "x" lets one of two starts through, and a crash leaves the receipt, so neither buys another look.

    A first day that is not after ``spent_through()`` is refused, so another name does not score days an earlier exam reached.
    That holds in one checkout, for exams started one after another: two names started at the same moment both pass it."""
    receipt, result = (RECEIPTS / f"{kind}-{reg['exam']}.json" for kind in ("receipt", "exam"))
    if result.exists():
        raise SystemExit(f"{result.name} exists: this exam has had its one look")
    if receipt.exists():
        raise SystemExit(f"{receipt.name} exists: this exam has had its one look, whatever became of it")
    spent = spent_through()
    if spent is not None and reg["first"] <= spent:
        raise SystemExit(f"exam {reg['exam']} would score days already spent: earlier exams here reach {spent}")
    kept = reserved_through()
    if kept is not None and reg["first"] <= kept:
        raise SystemExit(f"exam {reg['exam']} would score days a forward test has reserved: they end on {kept}")
    body = {"status": "STARTED", "exam": reg["exam"], "at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "nonce": secrets.token_hex(8),
            "registration": reg, "environment": environment(), "inputs": input_hashes(a)}
    text = json.dumps(body, indent=1) + "\n"
    try:
        with open(receipt, "x") as fh:
            fh.write(text)
    except FileExistsError:
        raise SystemExit(f"{receipt.name} exists: this exam has had its one look, whatever became of it") from None
    return receipt, result


def support(s: dict, d: dict, first: str, names_ok: np.ndarray) -> dict:
    """How many forecasts were asked for, scored and left out at each horizon, among the names kept (``names_ok``). In a store
    exam that leaves out index members with no price file and names under ``MIN_EXAM_DAYS`` scored sessions: the second are
    listed in ``names_left_out`` without counts, the first are not listed."""
    asked = d["member"][:, names_ok] & (d["dates"] >= first)[:, None]
    out = {}
    for h in ms.HORIZONS:
        scored, half = np.isfinite(s[h]["loss"]["M"][:, names_ok]), s[h]["half"][:, names_ok]
        known = np.isfinite(ms.future_sum(d["v"], h)[:, names_ok])
        out[h] = {"asked": int(asked.sum()), "outcome_known": int((asked & known).sum()), "scored": int(scored.sum()),
                  "range_finite": int((scored & np.isfinite(half)).sum()), "range_infinite": int((scored & np.isinf(half)).sum()),
                  "range_missing": int((scored & np.isnan(half)).sum())}
    return out


def cmd_exam(a: argparse.Namespace) -> dict:
    fz = json.loads(a.frozen.read_text())
    if fz["code"] != sha(Path(ms.__file__)):
        raise SystemExit("analysis/move_size.py changed since the configuration was frozen; a changed model is a v2")
    reg = registered(a)
    receipt, result = open_exam(a, reg)
    res = {"schema": "move-size-exam/3", "exam": reg["exam"], "evidence": EVIDENCE, "receipt": sha(receipt), **score_exam(a, fz, reg["first"])}
    with open(result, "x") as fh:
        fh.write(json.dumps(res, indent=1) + "\n")
    return res


def score_exam(a: argparse.Namespace, fz: dict, first: str) -> dict:
    spec, vix = ms.Spec(**fz["spec"]), load_vix(a.vix)
    etf = a.store is None
    raw = load_etfs(a.etf, None) if etf else load_store(a.store)
    d = prepare(raw, vix)
    garch = [gjr(d["r"][:, j]) for j in range(len(d["names"]))] if etf and has_arch() else None
    s = score(d, spec, garch, first, a.workers)
    dates = d["dates"]
    seen = np.isfinite(s[1]["loss"]["M"]).any(axis=1)
    exam = dates[seen]
    if not seen.any():
        return {"pass": None, "unavailable": "no session has a forecast, a baseline and a known outcome",
                "support": support(s, d, first, np.ones(len(d["names"]), bool))}
    mid = exam[len(exam) // 2]
    enough = np.isfinite(s[1]["loss"]["M"]).sum(axis=0) >= MIN_EXAM_DAYS
    cuts = {"all": dates >= first, "first_half": (dates >= first) & (dates < mid), "second_half": dates >= mid,
            **{y: np.char.startswith(dates.astype(str), y) for y in ("2023", "2024", "2025", "2026")}}
    who = np.array([n == "SPY" for n in d["names"]]) if etf else enough

    def head(x: np.ndarray) -> float:                # SPY itself, or the median stock
        return float(np.nanmedian(np.where(who, x, np.nan)))

    gains = {c: {r: {h: head(gain(s[h]["loss"], r, rows)) for h in ms.HORIZONS} for r in ("G", "GS")} for c, rows in cuts.items()}
    per_name = {r: np.mean([gain(s[h]["loss"], r, cuts["all"]) for h in ms.HORIZONS], axis=0) for r in ("G", "GS")}
    headline = {r: head(per_name[r]) for r in ("G", "GS")}
    names_ok = np.ones(len(d["names"]), bool) if etf else enough
    hits = np.concatenate([s[h]["hit"][:, names_ok].ravel() for h in ms.HORIZONS])
    vd = d["vix"][seen]
    lo, hi = np.nanquantile(vd, [1 / 3, 2 / 3])
    thirds = {"calm": d["vix"] < lo, "middle": (d["vix"] >= lo) & (d["vix"] < hi), "fearful": d["vix"] >= hi}
    second = {h: {r: head(np.nanmean(s[h]["loss2"][r] - s[h]["loss2"]["M"], axis=0)) for r in ("G", "GS")} for h in ms.HORIZONS}
    cover = float(np.nanmean(hits))
    halves = all(np.mean(list(gains[c][r].values())) > 0 for c in ("first_half", "second_half") for r in ("G", "GS"))
    ci = coverage_interval([s[h]["hit"][seen][:, names_ok] for h in ms.HORIZONS])
    bar = {"error_cut_5pct_vs_G": headline["G"] >= 0.05, "error_cut_5pct_vs_GS": headline["GS"] >= 0.05,
           **({"range_80_inside_interval": ci[0] <= 0.80 <= ci[1]} if etf else
              {"better_in_both_halves": halves, "range_holds_78_to_82": 0.78 <= cover <= 0.82}),
           "second_proxy_same_sign": all(np.mean([second[h][r] for h in ms.HORIZONS]) > 0 for r in ("G", "GS"))}
    out = {"spec": fz["spec"], "best_simple": fz["best_simple"],
           "days": [int(seen.sum()), str(exam[0]), str(exam[-1])], "names": int(names_ok.sum()), "split_at": str(mid),
           "headline_error_cut": headline, "error_cut": gains, "second_proxy_gain": second,
           "coverage": {"pooled": cover, "interval_95": ci, **{str(h): float(np.nanmean(s[h]["hit"][:, names_ok])) for h in ms.HORIZONS},
                        **{k: float(np.nanmean(np.concatenate([s[h]["hit"][x][:, names_ok].ravel() for h in ms.HORIZONS]))) for k, x in thirds.items()},
                        **{k: float(np.nanmean(np.concatenate([s[h]["hit"][cuts[k]][:, names_ok].ravel() for h in ms.HORIZONS]))) for k in ("2023", "2024", "2025", "2026")}},
           "infinite_ranges": int(sum(np.isinf(s[h]["half"][seen][:, names_ok]).sum() for h in ms.HORIZONS)),
           "bar": bar, "pass": all(bar.values()), "support": support(s, d, first, names_ok),
           "names_left_out": [n for n, k in zip(d["names"], names_ok) if not k],
           "vix_absent": int(d["vix_stale"][dates >= first].sum()), "vix_carried_one_day": int((d["vix_stale"] & np.isfinite(d["vix"]))[dates >= first].sum())}
    if etf:
        if has_arch():
            from arch.bootstrap import MCS

        r, ts, sets = fz["best_simple"], {}, {}
        for h in ms.HORIZONS:
            z = np.column_stack([x[:, 0] for x in s[h]["loss"].values()])
            z = z[np.isfinite(z).all(axis=1)]
            kept = "not run: arch is not installed"
            if has_arch():
                m = MCS(pd.DataFrame(z, columns=list(s[h]["loss"])), size=0.10, reps=5000, block_size=max(10, 2 * h), seed=20261223)
                m.compute()
                kept = list(m.included)
            sets[h] = {"kept": kept, "mean_loss": dict(zip(s[h]["loss"], z.mean(axis=0).round(4).tolist()))}
            ts[h] = newey_west_t((s[h]["loss"][r] - s[h]["loss"]["M"])[:, 0], max(5, h - 1))
        ps = holm([p_two_sided(t) for t in ts.values()])
        out["keep_it_simple"] = {"rival": r, "t": ts, "p_holm": dict(zip(ts, ps)),
                                 "candidate_earns_its_place": all(t > 0 and p < 0.05 for t, p in zip(ts.values(), ps))}
        out["model_confidence_set"] = sets
        out["qqq_error_cut"] = {k: float(x[1]) for k, x in per_name.items()}
    else:
        q = {r: np.nanquantile(per_name[r][enough], [0.1, 0.25, 0.5, 0.75, 0.9]).round(4).tolist() for r in ("G", "GS")}
        out["error_cut_quantiles"] = q
        out["share_of_stocks_better"] = {r: float(np.mean(per_name[r][enough] > 0)) for r in ("G", "GS")}
    return out


def main(argv: list | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("step", choices=("export", "dev", "exam"))
    p.add_argument("--etf", type=Path)
    p.add_argument("--store", type=Path)
    p.add_argument("--vix", type=Path, required=True)
    p.add_argument("--frozen", type=Path)
    p.add_argument("--registration", type=Path)
    p.add_argument("--out", type=Path)
    p.add_argument("--workers", type=int, default=4)
    a = p.parse_args(argv)
    if a.step == "export":
        if a.etf is None:
            p.error("export needs --etf")
        print(json.dumps(cmd_export(a), indent=1))
        return 0
    if a.step == "dev":
        if a.etf is None or a.out is None:
            p.error("dev needs --etf and --out")
        res = cmd_dev(a)
        a.out.write_text(json.dumps(res, indent=1) + "\n")
    else:
        if a.frozen is None or a.registration is None or a.out or (a.etf is None) == (a.store is None):
            p.error("exam needs --registration, --frozen and one of --etf or --store; its result is written beside its receipt")
        res = cmd_exam(a)
    print(json.dumps(res, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
