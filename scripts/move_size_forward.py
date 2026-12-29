"""The move-size forecast on days that have not happened yet: saved each evening, scored once.

    python -m scripts.move_size_forward check   [--minutes 60]                              # any time: could it open today?
    python -m scripts.move_size_forward open    --log-dir DIR --merge-receipt pull.json     # once, before the first day
    python -m scripts.move_size_forward run     --log-dir DIR                               # evening and morning, every day
    python -m scripts.move_size_forward status  --log-dir DIR [--anchor OFFHOST_COPY]       # counts, never a score; exit 1 when behind
    python -m scripts.move_size_forward closure --log-dir DIR --session 2027-03-04 --source https://www.nyse.com/... \\
        --notice saved-page.html --checked-by NAME                                          # a note for the reader; it changes no count
    python -m scripts.move_size_forward audit   --log-dir DIR --session 2027-02-01          # recompute one saved forecast

Exit codes: 0 done or ready, 1 not ready or behind, 2 refused, 3 the prices could not all be read.

Rules and pass bars: docs/research/move-size-forward-1-protocol.md. Changes since: docs/research/move-size-forward-1-changes.md.
Days, names and hashes: docs/research/move-size/forward-1.json.

``open`` reads GRID's stored history once, writes it to ``base.npz`` and starts the hash-chained log
(``analysis.research_forward_log.ForwardLog``). ``run`` adds the prices GRID has stored since, then the forecast for the session that
just closed, and only before the next session opens. A session with no forecast by then is written down as missed and is never filled
in later. The run on or after the registered verdict day scores what was saved, once. The database is read, never written.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import os
import sys
import time
from collections import defaultdict
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import numpy as np

from analysis import move_size as ms
from analysis.research_forward_log import ForwardLog, lf_sha256, resolve_code_sha
from ingestion.market_calendar import is_market_open
from scripts import move_size_study as study

REPO = Path(__file__).resolve().parents[1]
REGISTRATION = Path("docs/research/move-size/forward-1.json")
CODE = ("analysis/move_size.py", "analysis/research_forward_log.py", "ingestion/market_calendar.py", "scripts/move_size_study.py",
        "scripts/move_size_forward.py")
NEW_YORK = ZoneInfo("America/New_York")
CLOSE_HOUR, READY_HOUR, OPEN = 16, 18, (9, 30)      # New York; a half day closes earlier, so 16:00 is safe for it too
LAST_CHANCE = timedelta(hours=2)          # this close to the next open, save what there is
ENOUGH_NAMES = 0.95                       # before that, wait for a later run while fewer names than this have their prices
LOOK_BACK = 40                            # sessions re-read for prices that came late
BASE_LAG = 10                             # the base ends this many sessions back, so that a price that is late today is not lost with it
BATCH = 25                                # names held in memory at a time; a query asks for one
VIX = "CBOE:VIX"
EXPLAINED = 4                             # reads whose measured plan a check reports: VIX and the first three names
FIELDS = ("open", "high", "low", "close")
SAVED = ("model", "model_half", "rule", "rule_half", "grid", "grid_scaled")
JUMP = 0.6                                # a log move this large with no recorded split is most likely an unrecorded split


class Refused(RuntimeError):
    """A step the registration does not allow."""


class Unfinished(RuntimeError):
    """The prices could not all be read, which says nothing about whether they would do. ``args[0]`` is what to print."""


# --- the registration ------------------------------------------------------------------------------------------------------------


def sessions(first: date, last: date) -> list[str]:
    n = (last - first).days + 1
    return [d.isoformat() for d in (first + timedelta(i) for i in range(n)) if is_market_open(d)]


def _back(day: str, n: int) -> str:
    """The session ``n`` sessions before ``day``."""
    d = date.fromisoformat(day)
    return sessions(d - timedelta(days=2 * n + 10), d)[-1 - n]


def load_registration(repo: Path = REPO) -> tuple[dict, str]:
    """``(registration, its sha256)``, refused when a file it pins is not the pinned one or its days do not add up."""
    raw = (repo / REGISTRATION).read_bytes()
    reg = json.loads(raw)
    for path, want in reg["pinned"].items():
        if lf_sha256((repo / path).read_bytes()) != want:
            raise Refused(f"{path} is not the registered file")
    first, last, verdict = (date.fromisoformat(reg[k]) for k in ("first_forecast", "last_forecast", "verdict_on"))
    days = sessions(first, verdict)
    if days[0] != reg["first_forecast"] or reg["last_forecast"] not in days or days[-1] != reg["verdict_on"]:
        raise Refused("a registered day is not a trading day")
    if len(days) - 1 - days.index(last.isoformat()) < max(reg["judged_horizons"]):
        raise Refused("the verdict day comes before the last judged outcome")
    names = [*reg["etfs"], *reg["stocks"]]
    if len(set(names)) != len(names):
        raise Refused("a name is registered twice")
    return reg, lf_sha256(raw)


def refuse_overlap(reg: dict, spent: str | None, others: list[dict]) -> None:
    """A forward test's days are its own: none already scored by an exam, none reserved by another registration."""
    if spent is not None and reg["first_forecast"] <= spent:
        raise Refused(f"days up to {spent} are already spent")
    for o in others:
        if o["first_forecast"] <= reg["verdict_on"] and reg["first_forecast"] <= o["verdict_on"]:
            raise Refused(f"{o['id']} has reserved some of these days")


def check_merge(receipt: dict, reg: dict, code_sha: str, now: datetime) -> dict:
    """The time that nobody here typed: GitHub's own record of when the pull request with the registration was merged.

    ``receipt`` is what ``gh api repos/OWNER/REPO/pulls/N`` returned. Anyone can ask GitHub again and compare."""
    try:
        merged, sha = receipt["merged_at"], receipt["merge_commit_sha"]
        where = {"repository": receipt["base"]["repo"]["full_name"], "pull_request": receipt["number"], "merged_at": merged, "merge_commit_sha": sha}
        at = datetime.fromisoformat(merged.replace("Z", "+00:00"))
    except (KeyError, TypeError, AttributeError, ValueError):
        raise Refused("the merge receipt is not GitHub's record of a merged pull request") from None
    if where["repository"].lower() != reg["repository"].lower():
        raise Refused("the merge receipt is for another repository")
    if sha != code_sha:
        raise Refused("this code is not the commit that GitHub's record names")
    if at.tzinfo is None or at > now:                         # and ``start`` runs before the first day only, so the merge came before it too
        raise Refused("GitHub's record has the merge in the future")
    return where


# --- clocks ------------------------------------------------------------------------------------------------------------------------


def _at(day: str, hour: int, minute: int = 0) -> datetime:
    d = date.fromisoformat(day)
    return datetime(d.year, d.month, d.day, hour, minute, tzinfo=NEW_YORK).astimezone(timezone.utc)


def opens(day: str) -> datetime:
    return _at(day, *OPEN)


def last_session(now: datetime) -> str:
    """The newest session whose prices should be out."""
    d = now.astimezone(NEW_YORK).date()
    while not (is_market_open(d) and _at(d.isoformat(), READY_HOUR) <= now):
        d -= timedelta(days=1)
    return d.isoformat()


def deadline(day: str) -> datetime:
    """The open of the session after ``day``: a forecast saved later has seen part of what it forecasts."""
    d = date.fromisoformat(day) + timedelta(days=1)
    while not is_market_open(d):
        d += timedelta(days=1)
    return opens(d.isoformat())


# --- prices -----------------------------------------------------------------------------------------------------------------------

PRICES_SQL = ("SELECT r.series_id, r.obs_date, r.value, r.pull_timestamp FROM raw_series r "
              "WHERE r.series_id = ANY(:ids) AND r.source_id = :src AND r.pull_status = 'SUCCESS' "
              "AND r.obs_date >= :first AND r.obs_date <= :last")
_VIX_ROW = ("(SELECT r.series_id, r.obs_date, r.value, r.pull_timestamp FROM raw_series r "
            "WHERE r.series_id = :id AND r.source_id = :src AND r.obs_date = d.day AND r.pull_status = 'SUCCESS' "
            "AND r.value > '-Infinity' AND r.value < 'Infinity' ")               # PostgreSQL sorts NaN above Infinity
VIX_SQL = ("SELECT x.* FROM (SELECT CAST(g AS date) AS day FROM generate_series(CAST(:first AS timestamp), CAST(:last AS timestamp), "
           "INTERVAL '1 day') AS g) AS d CROSS JOIN LATERAL ("
           + _VIX_ROW + "AND r.pull_timestamp <= :now ORDER BY r.pull_timestamp DESC LIMIT 1) UNION "
           + _VIX_ROW + "AND r.pull_timestamp >= (d.day + TIME '16:00') AT TIME ZONE 'America/New_York' ORDER BY r.pull_timestamp LIMIT 1)) AS x")
NO_FULL_SCAN = "SET enable_seqscan = off"     # ``raw_series`` is over 500 GB on a hard disk: reading all of it is never the plan


class Stored:
    """GRID's stored prices, read only. Call it for the rows; ``report`` says how the reading went.

    One statement a name, so a slow disk costs one name's time and not a batch's, and a stop names what it stopped at. ``budget_s``
    ends the reading between two statements."""

    def __init__(self, connect: Callable, *, names: int, limit_s: int, budget_s: float | None = None, explain: int = 0):
        self.connect, self.names, self.limit_s, self.budget_s, self.explain = connect, names, limit_s, budget_s, explain
        self.took: dict[str, float] = {}
        self.rows, self.plans, self.t0 = 0, {}, time.monotonic()

    def report(self) -> dict:
        slow = sorted(self.took.items(), key=lambda x: -x[1])[:5]
        return {"names_read": sum(n != VIX for n in self.took), "names_asked": self.names, "rows": self.rows,
                "seconds": round(sum(self.took.values()), 1), "slowest": {n: round(t, 1) for n, t in slow}, "plans": self.plans}

    def _stop(self, name: str, why: str) -> Unfinished:
        return Unfinished({"ready": None, "could_not_finish": why, "stopped_at": name, "read": self.report()})

    def __call__(self, names: list[str], first: str, last: str, now: datetime) -> list[tuple]:
        """Every stored Tiingo price, adjusted close and split of ``names``, ``(id, day, value, pulled)``. Tiingo days are written once.

        For ``VIX`` in ``names``, two rows a day at most: the newest that was stored by ``now`` and the first one stored after the close.
        Cboe's whole history was stored again on every pull for a time, so all the rows would be many copies of the same days."""
        from sqlalchemy import text
        from sqlalchemy.exc import DBAPIError

        span, out = {"first": date.fromisoformat(first), "last": date.fromisoformat(last)}, []
        with self.connect() as conn:
            conn.execute(text(NO_FULL_SCAN))
            src = {n: conn.execute(text("SELECT id FROM source_catalog WHERE name = :n"), {"n": n}).scalar() for n in ("TIINGO", "CBOE")}
            if None in src.values():
                raise Refused("GRID has no TIINGO or no CBOE source")
            for n in names:
                if self.budget_s is not None and time.monotonic() - self.t0 >= self.budget_s:
                    raise self._stop(n, f"the {self.budget_s / 60:g} minutes allowed for reading ran out")
                if n == VIX:
                    sql, ask = VIX_SQL, {"id": VIX, "src": src["CBOE"], "now": now, **span}
                else:
                    sql, ask = PRICES_SQL, {"ids": [f"YF:{n}:{f}" for f in (*FIELDS, "adj_close", "split_factor")], "src": src["TIINGO"], **span}
                t = time.monotonic()
                try:
                    if len(self.plans) < self.explain:           # measured first, while nothing of it is in memory yet
                        self.plans[n] = [x[0] for x in conn.execute(text("EXPLAIN (ANALYZE, BUFFERS) " + sql), ask).fetchall()]
                    got = conn.execute(text(sql), ask).fetchall()
                except DBAPIError as e:
                    if getattr(e.orig, "pgcode", None) != "57014":                 # query_canceled
                        raise
                    if n not in self.plans:
                        self.plans[n] = [x[0] for x in conn.execute(text("EXPLAIN " + sql), ask).fetchall()]
                    raise self._stop(n, f"the database stopped the read of {n} after {time.monotonic() - t:.0f} s (limit {self.limit_s} s)") from None
                self.took[n] = time.monotonic() - t
                self.rows += len(got)
                out += [(s, d.isoformat(), float(v), p) for s, d, v, p in got]
        return out


def by_day(rows: list[tuple], now: datetime) -> dict:
    """``{series: {day: (value, pulled)}}``: the newest stored value of each day that was pulled after that day's close."""
    out: dict = defaultdict(dict)
    for sid, day, value, pulled in rows:
        early = pulled < _at(day, CLOSE_HOUR) and not sid.endswith(":split_factor")      # a split is known before its day trades
        if not math.isfinite(value) or early or pulled > now:
            continue
        held = out[sid].get(day)
        if held is None or pulled > held[1]:
            out[sid][day] = (value, pulled)
    return out


def bars(got: dict, names: list[str]) -> dict:
    """``{"rows": {name: {day: [open, high, low, close]}}, "splits": {name: {day: factor}}, "vix": {day: close}}``."""
    out: dict = {"rows": {}, "splits": {}, "vix": {d: x[0] for d, x in sorted(got.get(VIX, {}).items())}}
    for n in names:
        cols = [got.get(f"YF:{n}:{f}", {}) for f in FIELDS]
        days = sorted(set.intersection(*(set(c) for c in cols)))
        if days:
            out["rows"][n] = {d: [c[d][0] for c in cols] for d in days}
        splits = {d: x[0] for d, x in sorted(got.get(f"YF:{n}:split_factor", {}).items()) if x[0] > 0}
        if splits:
            out["splits"][n] = splits
    return out


def base_arrays(got: dict, names: list[str], first: str, last: str) -> tuple[dict, dict]:
    """The history the model learns from, as arrays, and what was left out of it.

    Closes are put on one footing with the ratio of adjusted to plain close between two days pulled together, and with the
    recorded splits between days pulled apart: a stored adjusted close is never rewritten, so two pulls can disagree."""
    days = sessions(date.fromisoformat(first), date.fromisoformat(last))
    at, b = {d: i for i, d in enumerate(days)}, bars(got, names)
    out = {k: np.full((len(days), len(names)), np.nan) for k in (*FIELDS, "adj")}
    blanked, short = {}, []
    for j, n in enumerate(names):
        adj, close = got.get(f"YF:{n}:adj_close", {}), got.get(f"YF:{n}:close", {})
        rows, splits = b["rows"].get(n, {}), b["splits"].get(n, {})
        factor, prev = 1.0, None
        for d, x in rows.items():
            if d not in at:
                continue
            if prev is not None:
                split = math.prod(f for s, f in splits.items() if prev < s <= d)
                together = all(k in adj and adj[k][1] == close[k][1] and adj[k][0] > 0 for k in (prev, d)) and close[prev][1] == close[d][1]
                step = (adj[d][0] / x[3]) / (adj[prev][0] / rows[prev][3]) if together and x[3] > 0 and rows[prev][3] > 0 else split
                factor *= step
                before = out["adj"][at[prev], j]
                if x[3] > 0 and before > 0 and abs(math.log(x[3] * factor / before)) > JUMP and split == 1.0:
                    blanked.setdefault(n, []).append(d)
                    x = [math.nan, *x[1:]]
            for k, v in zip(FIELDS, x):
                out[k][at[d], j] = v
            out["adj"][at[d], j] = x[3] * factor
            prev = d
        if len(rows) < 1200:                     # about what the regression, its scale and its ranges need
            short.append(n)
    vix = np.array([b["vix"].get(d, np.nan) for d in days])
    return {"days": np.array(days), "names": np.array(names), **out, "vix": vix}, {"jumps_blanked": blanked, "short_history": short}


def panel(base: dict, records: list[dict], through: str, *, for_model: bool = False) -> dict:
    """The base and every price the log holds, one row a session to ``through``. The first value saved for a day stays. Splits after
    the base move the adjusted close; dividends after it do not.

    Scores use every registered session: nothing in the log can take one out. ``for_model`` leaves out the rows on which no name has a
    price, whatever the reason, because the frozen model reads 22 rows without a gap and one empty row would silence every name for a
    month. That changes what a forecast is made from, never which forecasts and outcomes are counted."""
    old = [str(d) for d in base["days"]]
    after = date.fromisoformat(old[-1]) + timedelta(days=1)
    days = old + sessions(after, date.fromisoformat(through))
    at, names = {d: i for i, d in enumerate(days)}, [str(n) for n in base["names"]]
    x = {k: np.vstack([base[k], np.full((len(days) - len(old), len(names)), np.nan)]) for k in FIELDS}
    vix = np.concatenate([base["vix"], np.full(len(days) - len(old), np.nan)])
    split = np.ones((len(days), len(names)))
    col = {n: j for j, n in enumerate(names)}
    for rec in records:
        if rec["kind"] != "bars":
            continue
        for n, got in rec["rows"].items():
            for d, v in got.items():
                i, j = at.get(d), col[n]
                if i is not None and i >= len(old) and np.isnan(x["close"][i, j]):
                    for k, y in zip(FIELDS, v):
                        x[k][i, j] = y
        for n, got in rec["splits"].items():
            for d, f in got.items():
                if d in at and at[d] >= len(old):
                    split[at[d], col[n]] = f
        for d, v in rec["vix"].items():
            if d in at and np.isnan(vix[at[d]]):
                vix[at[d]] = v
    last_factor = np.ones(len(names))
    for j in range(len(names)):
        ok = np.flatnonzero(np.isfinite(base["adj"][:, j]) & (base["close"][:, j] > 0))
        if len(ok):
            last_factor[j] = base["adj"][ok[-1], j] / base["close"][ok[-1], j]
    adj = np.vstack([base["adj"], x["close"][len(old):] * last_factor * np.cumprod(split, axis=0)[len(old):]])
    if for_model:
        some = np.isfinite(x["close"]).any(axis=1)
        x, adj, vix, days = {k: y[some] for k, y in x.items()}, adj[some], vix[some], [d for d, z in zip(days, some) if z]
    v, r = ms.daily_variance(x["open"], x["high"], x["low"], x["close"], adj)
    stale = np.isnan(vix)
    carried = vix.copy()
    carried[1:] = np.where(stale[1:], vix[:-1], vix[1:])           # one session at most, as in the exams
    return {"days": days, "names": names, "v": v, "r": r, "vix": carried, "vix_carried": stale & np.isfinite(carried)}


def panel_sha(p: dict) -> str:
    h = hashlib.sha256("\n".join([*p["days"], *p["names"]]).encode())
    for k in ("v", "r", "vix"):
        h.update(np.ascontiguousarray(p[k], dtype="<f8").tobytes())
    return h.hexdigest()


# --- forecasts --------------------------------------------------------------------------------------------------------------------


def _saved(x: float) -> float | str | None:
    return None if np.isnan(x) else "inf" if np.isinf(x) else float(f"{x:.12g}")


def _plain(x):
    """JSON's own types; a number that is not finite becomes null."""
    if isinstance(x, dict):
        return {str(k): _plain(v) for k, v in x.items()}
    if isinstance(x, (list, tuple)):
        return [_plain(v) for v in x]
    if isinstance(x, (bool, np.bool_)):
        return bool(x)
    if isinstance(x, (float, np.floating)):
        return float(x) if math.isfinite(x) else None
    return x


def _number(x: float | str | None) -> float:
    return math.nan if x is None else float(x)


def forecast_last(p: dict, reg: dict, spec: ms.Spec) -> dict:
    """``{name: {horizon: SAVED}}`` for the panel's last session. The rule beside the model is VIX squared over 252: as it is
    for the index funds, on each stock's own trailing scale for the stocks."""
    out: dict = {}
    for i in range(0, len(p["names"]), study.CHUNK):
        s = slice(i, i + study.CHUNK)
        v, r, names = p["v"][:, s], p["r"][:, s], p["names"][s]
        f = ms.forecast(v, r, p["vix"], spec)
        plain = np.array([n in reg["etfs"] for n in names])
        for h in ms.HORIZONS:
            y, move = ms.future_sum(v, h), ms.future_sum(r, h)
            g, a = ms.grid_today(r, h), h * ms.vix_variance(p["vix"], len(names))
            rule = np.where(plain, a, ms.trailing_scale(a, y, h))
            cols = (f[h]["variance"], f[h]["half"], rule, ms.ranges(move, rule, h), g, ms.trailing_scale(g, y, h))
            for j, n in enumerate(names):
                out.setdefault(n, {})[str(h)] = [_saved(c[-1, j]) for c in cols]
    return out


def self_check(spec: ms.Spec) -> list[float]:
    """The model on made-up prices: the same numbers on every run, or the packages under it have changed what it says."""
    t = np.arange(1600.0)[:, None] + np.array([0.0, 37.0])
    size = 0.8 + 0.5 * np.sin(t / 53) + 0.2 * np.sin(t / 7)
    r = size * np.sin(t * 1.7 + np.sin(t * 0.31))
    v = size ** 2 * (0.6 + 0.3 * np.sin(t * 2.3) ** 2)
    f = ms.forecast(v, r, 16 * size[:, 0], spec)
    return [float(x) for h in ms.HORIZONS for k in ("variance", "half") for x in f[h][k][-1]]


# --- the log ----------------------------------------------------------------------------------------------------------------------


def open_log(log_dir: Path, reg_sha: str) -> ForwardLog:
    return ForwardLog(log_dir, log_filename="move_size_forward_1.jsonl", anchor_filename="move_size_forward_1.anchors.jsonl",
                      lock_filename=".move_size_forward_1.lock", prereg_sha256=reg_sha)


def _cut_tail(path: Path) -> bool:
    """Cut off a last line that a crash left half written; it is kept beside the file."""
    data = path.read_bytes() if path.exists() else b""
    if not data or data.endswith(b"\n"):
        return False
    keep = data.rfind(b"\n") + 1
    with open(path.with_name(f"torn-{hashlib.sha256(data[keep:]).hexdigest()[:12]}.txt"), "wb") as fh:
        fh.write(data[keep:])
    with open(path, "r+b") as fh:
        fh.truncate(keep)
        fh.flush()
        os.fsync(fh.fileno())
    return True


def drop_torn_tails(log: ForwardLog) -> bool:
    """A half-written log line was never acknowledged, and a line whose anchor is half written is covered by the next anchor."""
    return any([_cut_tail(log.path), _cut_tail(log.anchor_path)])


def _opened(log: ForwardLog) -> bool:
    """Whether the header and its anchor were ever written. What a crash left of an opening before that is moved aside."""
    drop_torn_tails(log)
    lines = log.path.read_bytes().count(b"\n") if log.path.exists() else 0
    if lines > 1 or (lines and log.anchor_path.exists()):
        return True
    if log.path.exists():
        os.replace(log.path, log.path.with_name(f"unfinished-{time.time_ns()}.txt"))
    log.anchor_path.unlink(missing_ok=True)
    return False


def code_files(repo: Path = REPO) -> dict:
    return {p: lf_sha256((repo / p).read_bytes()) for p in CODE}


def load_base(log_dir: Path, want: str) -> dict:
    data = (log_dir / "base.npz").read_bytes()               # hashed and parsed from the same bytes
    if hashlib.sha256(data).hexdigest() != want:
        raise Refused("base.npz is not the file the log was opened with")
    with np.load(io.BytesIO(data), allow_pickle=False) as z:
        return {k: z[k] for k in z.files}


def _spec(reg: dict, repo: Path) -> ms.Spec:
    return ms.Spec(**json.loads((repo / reg["frozen"]).read_text())["spec"])


def _prepare(read: Callable, now: datetime, reg: dict, spec: ms.Spec) -> tuple[dict, dict, dict]:
    """``(base arrays, what they leave out, could the test run on GRID's data as it stands)``."""
    names, today = [*reg["etfs"], *reg["stocks"]], last_session(now)
    last, parts, recent = _back(today, BASE_LAG), [], []
    vix = read([VIX], reg["history_from"], today, now)
    for i in range(0, len(names), BATCH):                    # eight years of 505 names is six million rows: a batch at a time in memory
        some = names[i:i + BATCH]
        got = by_day(vix + read(some, reg["history_from"], today, now), now)
        parts.append(base_arrays({k: {d: x for d, x in v.items() if d <= last} for k, v in got.items()}, some, reg["history_from"], last))
        recent.append({"kind": "bars", **new_bars(bars(got, some), [], last)})
    arrays = {k: x if k in ("days", "vix") else np.concatenate([a[k] for a, _ in parts], axis=x.ndim - 1) for k, x in parts[0][0].items()}
    left_out = {"jumps_blanked": {n: d for _, o in parts for n, d in o["jumps_blanked"].items()}, "short_history": [n for _, o in parts for n in o["short_history"]]}
    p = panel(arrays, recent, today, for_model=True)
    saved = forecast_last(p, reg, spec)
    without = [n for n in names if any(x is None for h in ms.HORIZONS for x in saved[n][str(h)])]
    seen: dict = {}
    for _, day, value, pulled in vix:
        if math.isfinite(value) and pulled >= _at(day, CLOSE_HOUR):
            seen[day] = min(pulled, seen.get(day, pulled))
    past = [d for d in sessions(date.fromisoformat(_back(today, 60)), date.fromisoformat(today)) if deadline(d) <= now]
    late = [d for d in past if d not in seen or seen[d] >= deadline(d)]
    stocks = sum(n in without for n in reg["stocks"])
    why = [w for w, bad in ((f"{stocks} of {len(reg['stocks'])} stocks have no complete forecast today", stocks > (1 - ENOUGH_NAMES) * len(reg["stocks"])),
                            ("SPY has no complete forecast today", "SPY" in without),
                            (f"VIX was stored too late on {len(late)} of the last {len(past)} sessions", len(late) > reg["bar"]["vix_carried_share"] * len(past))) if bad]
    return arrays, left_out, {"ready": not why, "why_not": why, "session": today, "without_a_forecast": without, "vix_late": late}


def check(read: Callable, clock: Callable[[], datetime], repo: Path = REPO) -> dict:
    """Whether GRID's stored prices would carry the test, read only and written nowhere."""
    reg, _ = load_registration(repo)
    _, left_out, ready = _prepare(read, clock(), reg, _spec(reg, repo))
    return {**ready, **left_out}


def start(log_dir: Path, read: Callable, receipt: dict, code_sha: str, clock: Callable[[], datetime], repo: Path = REPO) -> dict:
    """Write the base and the header. Refused after the first day began, on spent or reserved days, when GRID's stored prices would
    not carry the test, or when a log exists."""
    reg, reg_sha = load_registration(repo)
    others = [json.loads(p.read_text()) for p in sorted((repo / REGISTRATION).parent.glob("forward-*.json")) if p.name != REGISTRATION.name]
    refuse_overlap(reg, study.spent_through(), others)
    now = clock()
    if now >= opens(reg["first_forecast"]):
        raise Refused("the first day has begun")
    merge = check_merge(receipt, reg, code_sha, now)
    if log_dir.resolve() != Path(reg["log_dir"]).resolve():
        raise Refused(f"this test keeps one log, in {reg['log_dir']}")
    log, spec = open_log(log_dir, reg_sha), _spec(reg, repo)
    with log.locked():
        if _opened(log):
            raise Refused("this test has already been opened")
        arrays, left_out, ready = _prepare(read, now, reg, spec)
        if not ready["ready"]:
            raise Refused("; ".join(ready["why_not"]))
        buf = io.BytesIO()
        np.savez_compressed(buf, **arrays)
        header = {"kind": "header", "id": reg["id"], "prereg_sha256": reg_sha, "merge": merge, "code_sha": code_sha, "code": code_files(repo),
                  "environment": study.environment(), "self_check": self_check(spec), "base_sha256": hashlib.sha256(buf.getvalue()).hexdigest(),
                  "base_last": str(arrays["days"][-1]), "ready": ready, "base": left_out, "promotion_allowed": False}
        with open(log_dir / "base.tmp", "wb") as fh:             # a crash before the header leaves nothing that counts
            fh.write(buf.getvalue())
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(log_dir / "base.tmp", log_dir / "base.npz")
        now = clock()
        if now >= opens(reg["first_forecast"]):
            raise Refused("the first day has begun")
        log.append_locked([{**header, "run_at": now.isoformat()}])
    return header


def _held(records: list[dict]) -> tuple[dict, dict, set]:
    rows, splits, vix = defaultdict(set), defaultdict(set), set()
    for rec in records:
        if rec["kind"] == "bars":
            for n, got in rec["rows"].items():
                rows[n] |= set(got)
            for n, got in rec["splits"].items():
                splits[n] |= set(got)
            vix |= set(rec["vix"])
    return rows, splits, vix


def new_bars(b: dict, records: list[dict], base_last: str) -> dict:
    """Of ``b``, what neither the base nor the log holds."""
    rows, splits, vix = _held(records)

    def fresh(got: dict, held: dict) -> dict:
        kept = {n: {d: x for d, x in days.items() if d > base_last and d not in held[n]} for n, days in got.items()}
        return {n: days for n, days in kept.items() if days}

    return {"rows": fresh(b["rows"], rows), "splits": fresh(b["splits"], splits),
            "vix": {d: x for d, x in b["vix"].items() if d > base_last and d not in vix}}


def run(log_dir: Path, read: Callable, clock: Callable[[], datetime], repo: Path = REPO) -> dict:
    """One evening or morning run. Safe to repeat: a session gets one forecast, the test gets one verdict."""
    reg, reg_sha = load_registration(repo)
    log = open_log(log_dir, reg_sha)
    with log.locked():
        torn = drop_torn_tails(log)
    records = _checked(log)
    head = records[0]
    if head["code"] != code_files(repo):
        raise Refused("this is not the code the test was opened with; run the installed copy")
    if any(r["kind"] == "verdict" for r in records):
        return {"did": "nothing: the verdict is in"}
    spec = _spec(reg, repo)
    if not np.allclose(self_check(spec), head["self_check"], rtol=1e-9, atol=0):
        raise Refused("the packages here change what the model says")
    now = clock()
    ready = last_session(now)
    if now >= deadline(ready):
        return {"did": "nothing: the market has opened, and the next prices are out at 18:00 New York"}
    t = min(ready, reg["verdict_on"])
    base = load_base(log_dir, head["base_sha256"])
    names = [str(n) for n in base["names"]]
    since = min(_back(t, LOOK_BACK), max(r["through"] if r["kind"] == "bars" else head["base_last"] for r in records if r["kind"] in ("header", "bars")))
    b = bars(by_day(read([VIX, *names], since, t, now), now), names)
    have = sum(t in b["rows"].get(n, {}) for n in names) / len(names)
    early = deadline(t) - now > LAST_CHANCE
    if t == ready and (have == 0 or (early and (have < ENOUGH_NAMES or t not in b["vix"]))):
        return {"did": "waiting", "session": t, "names_with_prices": round(have, 4), "vix": t in b["vix"]}
    with log.locked():
        records = _checked(log)                                  # another run may have written since
        if any(r["kind"] == "verdict" for r in records):
            return {"did": "nothing: the verdict is in"}
        fresh = {"kind": "bars", "through": t, **new_bars(b, records, head["base_last"])}
        done = {r["session"] for r in records if r["kind"] in ("forecast", "missed")}
        asked = sessions(date.fromisoformat(reg["first_forecast"]), date.fromisoformat(reg["last_forecast"]))
        write = [{"kind": "missed", "session": d} for d in asked if d not in done and d < ready]
        if fresh["rows"] or fresh["splits"] or fresh["vix"]:
            write.append(fresh)
        out = {"did": "saved prices", "session": t, "names_with_prices": round(have, 4), "missed": len(write) - (fresh in write)}
        if t == reg["verdict_on"]:
            p = panel(base, [*records, *write], t)
            write.append({"kind": "verdict", "id": reg["id"], "panel_sha256": panel_sha(p), "promotion_allowed": False,
                          "closures_noted": closure_notes(log_dir, records), **_plain(verdict(p, [*records, *write], reg))})
            out["did"] = "wrote the verdict"
        elif t not in done:
            p = panel(base, [*records, *write], t, for_model=True)
            saved = forecast_last(p, reg, spec)
            out["names_with_a_forecast"] = sum(saved[n]["1"][0] is not None for n in names)
            if t in asked:
                write.append({"kind": "forecast", "session": t, "deadline": deadline(t).isoformat(), "vix_carried": bool(p["vix_carried"][-1]),
                              "panel_sha256": panel_sha(p), "environment": study.environment(), "saved": SAVED, "forecasts": saved})
                out["did"] = "saved the forecast"
        now = clock()                                            # after the work, just before the write
        if t == ready and now >= deadline(t):
            raise Refused("the market opened before the forecast was ready: nothing was saved, and the next run marks the day missed")
        log.append_locked([{**r, "run_at": now.isoformat()} for r in write])
    if torn:
        out["recovered"] = "a half-written last line was set aside"
    return out


CLOSURE_SOURCES = ("nyse.com", "nasdaqtrader.com", "sec.gov")


def closure(log_dir: Path, session: str, source: str, notice: bytes, checked_by: str, clock: Callable[[], datetime], repo: Path = REPO) -> dict:
    """Note in the log that the exchange did not open on a session of the test. For whoever reads the result: it changes no count.

    The saved page is kept beside the log and pinned by its hash, with its address, who read it, when it was recorded and whether that was
    before the next scheduled session opened. What the page says is for the reader to judge."""
    reg, reg_sha = load_registration(repo)
    log = open_log(log_dir, reg_sha)
    url = urlsplit(source)
    host = url.hostname or ""
    if url.scheme != "https" or url.path in ("", "/") or not any(host == h or host.endswith("." + h) for h in CLOSURE_SOURCES):
        raise Refused(f"a closure needs the notice itself, on {', '.join(CLOSURE_SOURCES)}")
    if not checked_by.strip() or not notice.strip():
        raise Refused("a closure needs the saved notice and the name of whoever read it")
    with log.locked():
        drop_torn_tails(log)
        records = _checked(log)
        if any(r["kind"] == "verdict" for r in records):
            raise Refused("the verdict is in")
        if session not in sessions(date.fromisoformat(reg["first_forecast"]), date.fromisoformat(reg["verdict_on"])):
            raise Refused(f"{session} is not a session of this test")
        if any(r["kind"] == "closure" and r["session"] == session for r in records):
            raise Refused(f"{session} is already noted")
        now, digest = clock(), hashlib.sha256(notice).hexdigest()
        kept = log_dir / f"closure-{session}-{digest[:12]}.html"
        kept.write_bytes(notice)
        return log.append_locked([{"kind": "closure", "session": session, "source": source, "notice_sha256": digest, "notice_file": kept.name,
                                   "checked_by": checked_by.strip(), "before_next_session": now < deadline(session), "run_at": now.isoformat()}])[0]


def closure_notes(log_dir: Path, records: list[dict]) -> list[dict]:
    """The closures noted, each with whether its saved notice is still the one that was hashed and whether prices are stored for the day."""
    rows, _, vix = _held(records)
    out = []
    for r in records:
        if r["kind"] == "closure":
            path, d = log_dir / Path(r["notice_file"]).name, r["session"]
            state = "missing" if not path.exists() else "as recorded" if hashlib.sha256(path.read_bytes()).hexdigest() == r["notice_sha256"] else "changed"
            out.append({**{k: r[k] for k in ("session", "source", "checked_by", "before_next_session")}, "notice": state,
                        "prices_stored": d in vix or any(d in days for days in rows.values())})
    return out


def _checked(log: ForwardLog, anchor: Path | None = None) -> list[dict]:
    check = log.verify_chain(anchor)
    if not check["ok"]:
        raise Refused(f"the log does not add up: {check['detail']}")
    if not check["records"]:
        raise Refused("this test has not been opened here")
    return log.read_all()


def audit(log_dir: Path, session: str, repo: Path = REPO) -> dict:
    """Does the saved forecast follow from the prices that stood in the log before it?"""
    reg, reg_sha = load_registration(repo)
    records = _checked(open_log(log_dir, reg_sha))
    at = next((i for i, r in enumerate(records) if r["kind"] == "forecast" and r["session"] == session), None)
    if at is None:
        raise Refused(f"no forecast was saved for {session}")
    p = panel(load_base(log_dir, records[0]["base_sha256"]), records[:at], session, for_model=True)
    again = forecast_last(p, reg, _spec(reg, repo))
    a, b = ([_number(x) for n in p["names"] for h in ms.HORIZONS for x in f[n][str(h)]] for f in (again, records[at]["forecasts"]))
    return {"session": session, "same_prices": panel_sha(p) == records[at]["panel_sha256"],
            "same_forecasts": bool(np.allclose(a, b, rtol=1e-8, atol=0, equal_nan=True))}


def status(log_dir: Path, now: datetime, anchor: Path | None = None, repo: Path = REPO) -> dict:
    """Counts, and the verdict once it is written. Never a score before that. ``behind`` names the sessions that should have been
    dealt with by now and were not, so whatever watches this can tell a job that stopped from a quiet day."""
    reg, reg_sha = load_registration(repo)
    records = _checked(open_log(log_dir, reg_sha), anchor)
    kinds = [r["kind"] for r in records]
    done = {r["session"] for r in records if r["kind"] in ("forecast", "missed")}
    asked = sessions(date.fromisoformat(reg["first_forecast"]), date.fromisoformat(reg["last_forecast"]))
    behind = [d for d in asked if deadline(d) <= now and d not in done]
    if deadline(reg["verdict_on"]) <= now and "verdict" not in kinds:
        behind.append("verdict")
    return {"id": reg["id"], "closures_noted": closure_notes(log_dir, records), "forecasts": kinds.count("forecast"), "missed": [r["session"] for r in records if r["kind"] == "missed"],
            "vix_carried": sum(bool(r.get("vix_carried")) for r in records), "behind": behind, "last_run": records[-1]["run_at"], "off_host_copy_checked": anchor is not None,
            "verdict": next((r for r in records if r["kind"] == "verdict"), None)}


# --- the one look -----------------------------------------------------------------------------------------------------------------


def _saved_arrays(records: list[dict], days: list[str], names: list[str], h: int) -> dict:
    by = {r["session"]: r["forecasts"] for r in records if r["kind"] == "forecast"}
    x = np.full((len(SAVED), len(days), len(names)), np.nan)
    for i, d in enumerate(days):
        if d in by:
            x[:, i] = np.array([[_number(y) for y in by[d][n][str(h)]] for n in names]).T
    return dict(zip(SAVED, x))


def _one_horizon(p: dict, records: list[dict], days: list[str], h: int) -> dict:
    f, rows = _saved_arrays(records, days, p["names"], h), [p["days"].index(d) for d in days]
    y, y2, move = (ms.future_sum(x, h)[rows] for x in (p["v"], p["r"] ** 2, p["r"]))
    wild = np.nansum([np.abs(ms.lead(p["r"], k)) > 100 * JUMP for k in range(1, h + 1)], axis=0)[rows] > 0
    ok = np.isfinite(y) & np.isfinite(move) & np.logical_and.reduce([np.isfinite(f[k]) for k in ("model", "rule", "grid", "grid_scaled")])
    out: dict = {"ok": ok, "wild": wild}
    for k in ("model", "rule", "grid", "grid_scaled"):
        out[k] = np.where(ok, ms.qlike(y, f[k]), np.nan)
        out[k + "_2"] = np.where(ok, ms.qlike_noisy(y2, f[k]), np.nan)
    for k in ("model", "rule"):
        half = f[k + "_half"]
        out[k + "_hit"] = np.where(ok & np.isfinite(half), np.abs(move) <= half, np.nan)
        out[k + "_endless"] = ok & ~np.isfinite(half)         # no finite range was given
    return out


def _cut(s: dict, who: np.ndarray, a: str, b: str, hs: list[int], rows: slice = slice(None)) -> np.ndarray:
    """Per name, the share of ``b``'s error that ``a`` removes, averaged over ``hs``. A name with nothing scored counts as none."""
    out = []
    for h in hs:
        m, g = (np.nansum(s[h][k][rows][:, who], axis=0) for k in (a, b))
        out.append(np.where(g > 0, 1 - m / np.where(g > 0, g, 1.0), 0.0))
    return np.mean(out, axis=0)


def _less(x: dict, who: np.ndarray, b: str) -> np.ndarray:
    """Per name, how much lower the model's squared-return loss is than ``b``'s, on average. Nothing scored counts as no difference."""
    d = x[b + "_2"][:, who] - x["model_2"][:, who]
    n = np.isfinite(d).sum(axis=0)
    return np.nansum(d, axis=0) / np.maximum(n, 1)


def _beats(s: dict, who: np.ndarray, a: str, b: str, hs: list[int]) -> dict:
    """Is ``a``'s error lower than ``b``'s, session by session, averaged over ``who``? One-sided, Holm over the horizons. Outcomes
    with a jump past ``JUMP`` are left out here and counted: one unrecorded split outweighs every other stock in an average."""
    ts, wild = [], 0
    for h in hs:
        d = np.where(s[h]["wild"], np.nan, s[h][b] - s[h][a])[:, who]
        wild += int((s[h]["wild"] & s[h]["ok"])[:, who].sum())
        n = np.isfinite(d).sum(axis=1)
        ts.append(study.newey_west_t(np.nansum(d, axis=1)[n > 0] / n[n > 0], max(5, h - 1)))
    ps = study.holm([math.erfc(t / math.sqrt(2)) / 2 for t in ts])
    return {"t": dict(zip(map(str, hs), ts)), "p_holm": dict(zip(map(str, hs), ps)), "yes": all(q < 0.05 for q in ps), "jumps_left_out": wild}


def _range(s: dict, who: np.ndarray, k: str, hs: list[int]) -> dict:
    hits = [s[h][k + "_hit"][:, who] for h in hs]
    n = sum(int(s[h]["ok"][:, who].sum()) for h in hs)
    return {"held": float(np.nanmean(np.concatenate([x.ravel() for x in hits]))), "interval_95": study.coverage_interval(hits, block=10),
            "endless_share": sum(int(s[h][k + "_endless"][:, who].sum()) for h in hs) / n}


def _spy(p: dict, s: dict, count: dict, asked: int, reg: dict) -> dict:
    """SPY's own part: which forecasts fit it, and the VIX rule unless the model fits and is clearly better."""
    bar, hs = reg["bar"], reg["judged_horizons"]
    thin = [f"{h} sessions ahead: scored on {count[str(h)]['SPY_scored']} of {asked}" for h in hs if count[str(h)]["SPY_scored"] < bar["scored_share"] * asked]
    if thin:
        return {"result": "INCOMPLETE", "why": thin}
    spy, (lo, hi) = np.array([n == "SPY" for n in p["names"]]), bar["spy_range_held"]
    cut = {f"{a}_vs_{b}": float(_cut(s, spy, a, b, hs)[0]) for a, b in (("rule", "grid_scaled"), ("model", "grid_scaled"), ("model", "rule"))}
    rng, beats = {k: _range(s, spy, k, hs) for k in ("rule", "model")}, _beats(s, spy, "model", "rule", hs)
    fit = {k: cut[f"{k}_vs_grid_scaled"] >= bar["error_cut"] and lo <= rng[k]["held"] <= hi and rng[k]["endless_share"] <= bar["endless_share"]
           for k in ("rule", "model")}
    return {"result": "JUDGED", "error_cut": cut, "range": rng, "model_beats_rule": beats, "fit": fit,
            "offer": "model" if fit["model"] and beats["yes"] else "rule" if fit["rule"] else None}


def verdict(p: dict, records: list[dict], reg: dict) -> dict:
    """The registered comparison, over every registered name and session. With too little saved it says so and gives no score."""
    days = sessions(date.fromisoformat(reg["first_forecast"]), date.fromisoformat(reg["last_forecast"]))
    bar, hs = reg["bar"], reg["judged_horizons"]
    s = {h: _one_horizon(p, records, days, h) for h in ms.HORIZONS}
    stocks = np.array([n not in reg["etfs"] for n in p["names"]])
    ended = {h: sum(p["days"].index(d) + h < len(p["days"]) for d in days) for h in ms.HORIZONS}      # sessions whose outcome is over by the verdict
    count = {str(h): {"asked": len(days) * len(p["names"]), "eligible": ended[h] * len(p["names"]), "scored": int(s[h]["ok"].sum()),
                      "stocks_scored_share": float(s[h]["ok"][:, stocks].mean()),
                      **{f"{n}_scored": int(s[h]["ok"][:, p["names"].index(n)].sum()) for n in reg["etfs"]}} for h in ms.HORIZONS}
    carried = sum(bool(r["vix_carried"]) for r in records if r["kind"] == "forecast")
    support = {"sessions_asked": len(days), "sessions_saved": sum(r["kind"] == "forecast" for r in records), "vix_carried": carried, "by_horizon": count,
               "names_never_scored": [n for j, n in enumerate(p["names"]) if not s[1]["ok"][:, j].any()]}
    thin = [f"{h} sessions ahead: {count[str(h)]['stocks_scored_share']:.0%} of stock forecasts scored" for h in hs
            if count[str(h)]["stocks_scored_share"] < bar["scored_share"]]
    if carried > bar["vix_carried_share"] * len(days):
        thin.append(f"{carried} forecasts used the day before's VIX")
    if thin:
        return {"result": "INCOMPLETE", "why": thin, "support": support}

    def median_cut(a: str, b: str, rows: slice = slice(None), horizons: list[int] = hs) -> float:
        return float(np.median(_cut(s, stocks, a, b, horizons, rows)))

    half = len(days) // 2
    cut = {b: median_cut("model", b) for b in ("grid", "grid_scaled", "rule")}
    halves = [median_cut("model", "grid_scaled", r) for r in (slice(None, half), slice(half, None))]
    second = {b: float(np.median(np.mean([_less(s[h], stocks, b) for h in hs], axis=0))) for b in ("grid", "grid_scaled")}
    rng, rule = _range(s, stocks, "model", hs), _beats(s, stocks, "model", "rule", hs)
    lo, hi = bar["stock_range_held"]
    checks = {"error_cut_vs_grid": cut["grid"] >= bar["error_cut"], "error_cut_vs_grid_scaled": cut["grid_scaled"] >= bar["error_cut"],
              "better_in_both_halves": min(halves) > 0, "second_measure_agrees": min(second.values()) > 0,
              "range_held": lo <= rng["held"] <= hi, "few_endless_ranges": rng["endless_share"] <= bar["endless_share"]}
    others = {n: {f"{a}_vs_grid_scaled": float(_cut(s, np.array([m == n for m in p["names"]]), a, "grid_scaled", hs)[0]) for a in ("rule", "model")}
              for n in reg["etfs"] if n != "SPY"}
    return {"result": "JUDGED", "support": support,
            "stocks": {"pass": all(checks.values()), "checks": checks, "median_error_cut": cut, "halves": halves, "second_measure": second, "range": rng,
                       "rule_range": _range(s, stocks, "rule", hs), "model_beats_rule": rule,
                       "offer": ("model" if rule["yes"] else "rule or model: the model did not clearly beat the VIX rule") if all(checks.values()) else None},
            "SPY": _spy(p, s, count, len(days), reg),
            "not_judged": {"others": others, "21_sessions": {"sessions_eligible": ended[21], "stocks_median_error_cut": median_cut("model", "grid_scaled", horizons=[21]),
                                                             "stocks_scored_share_of_eligible": float(s[21]["ok"][:ended[21], stocks].mean()) if ended[21] else None}}}


# --- command line -----------------------------------------------------------------------------------------------------------------


def _reader(names: int, limit_s: int, budget_s: float | None = None, explain: int = 0) -> Stored:
    from contextlib import contextmanager

    from scripts.run_real_panel_scan import read_only_engine

    @contextmanager
    def connect():
        engine = read_only_engine(limit_s, "move_size_forward", max_statement_timeout_s=300)
        try:
            with engine.connect() as conn:
                yield conn
        finally:
            engine.dispose()

    return Stored(connect, names=names, limit_s=limit_s, budget_s=budget_s, explain=explain)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m scripts.move_size_forward")
    ap.add_argument("command", choices=["check", "open", "run", "status", "audit", "closure"])
    ap.add_argument("--log-dir", type=Path)
    ap.add_argument("--merge-receipt", type=Path, help="open: what `gh api repos/OWNER/REPO/pulls/N` returned")
    ap.add_argument("--session", help="audit: the day of the forecast; closure: the day the exchange stayed shut")
    ap.add_argument("--source", help="closure: the address of the exchange's or the SEC's own notice")
    ap.add_argument("--notice", type=Path, help="closure: that page, saved")
    ap.add_argument("--checked-by", help="closure: who read the notice")
    ap.add_argument("--anchor", type=Path, help="status: a copy of the anchor file kept on another machine")
    ap.add_argument("--statement-timeout-s", type=int, default=120)
    ap.add_argument("--minutes", type=float, help="check, open, run: stop reading prices after this long, with an answer that says how far it got")
    a = ap.parse_args(argv)
    if (a.command == "open") != (a.merge_receipt is not None) or (a.command in ("audit", "closure")) != (a.session is not None) or \
            any((a.command == "closure") != (x is not None) for x in (a.source, a.notice, a.checked_by)):
        ap.error("open needs --merge-receipt, audit needs --session, closure needs --session, --source, --notice and --checked-by, and none "
                 "goes with another command")

    if (a.command == "check") != (a.log_dir is None):
        ap.error("every command but check needs --log-dir")
    reads = a.command in ("check", "open", "run")
    if a.minutes is not None and not (reads and 0 < a.minutes < math.inf):
        ap.error("--minutes is a time above 0, for check, open or run")

    def clock() -> datetime:
        return datetime.now(timezone.utc)

    t0 = time.monotonic()
    try:
        if reads:
            reg, _ = load_registration()
            stored = _reader(len(reg["etfs"]) + len(reg["stocks"]), a.statement_timeout_s, a.minutes and a.minutes * 60, EXPLAINED if a.command == "check" else 0)
        if a.command == "check":
            out = {**check(stored, clock), "read": stored.report()}
        elif a.command == "open":
            out = start(a.log_dir, stored, json.loads(a.merge_receipt.read_text()), resolve_code_sha(REPO), clock)
        elif a.command == "run":
            out = run(a.log_dir, stored, clock)
        elif a.command == "closure":
            out = closure(a.log_dir, a.session, a.source, a.notice.read_bytes(), a.checked_by, clock)
        elif a.command == "audit":
            out = audit(a.log_dir, a.session)
        else:
            out = status(a.log_dir, clock(), a.anchor)
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return 2
    except Unfinished as e:                                      # neither ready nor not ready, and nothing was written
        print(json.dumps({**e.args[0], "seconds": round(time.monotonic() - t0, 1)}, indent=1))
        return 3
    print(json.dumps({**out, "seconds": round(time.monotonic() - t0, 1)}, indent=1))
    return 1 if out.get("behind") or out.get("ready") is False else 0


if __name__ == "__main__":
    sys.exit(main())
