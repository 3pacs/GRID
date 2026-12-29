"""The net-call paper record: GRID's one net call per ticker, logged before the close it is judged from.

    python -m scripts.net_call_record check                                    # read only: what it would have logged lately; no result
    python -m scripts.net_call_record open   --log-dir DIR                     # once: starts the record
    python -m scripts.net_call_record run    --log-dir DIR                     # safe to repeat: logs what is due, and nothing else
    python -m scripts.net_call_record status --log-dir DIR [--anchor COPY]     # counts, never a score; exit 1 when behind

Rules and pass marks: docs/paper_log/net-call-record-v1-preregistration.md. Numbers and hashes: docs/paper_log/net-call-record-v1.json.

Each session, between 30 and 10 minutes before the close, ``run`` nets the Oracle's one-day forecasts of that day into one call per
ticker and appends it to a hash-chained log (``analysis.research_forward_log.ForwardLog``). A call is judged from that session's
close to the next one's, so nothing it is judged on has happened when it is logged. A session without a call by then is written down
as missed and never filled in. The database is read, never written. No order of any kind is made, on paper or for real.

The log is the owner's private view: it is built from forecasts marked private-use. Nothing may serve it.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sys
from collections.abc import Callable, Iterator
from datetime import date, datetime, timedelta, timezone
from itertools import islice
from pathlib import Path
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np

from analysis.research_forward_log import ForwardLog, canonical, lf_sha256, resolve_code_sha
from evaluation.realized_outcomes import PostgresSettledMarket, session_close_utc, session_settled_utc, settled_path
from ingestion.market_calendar import is_market_open
from oracle.entry_price_policy import ABSTENTION_KIND_KEY, ABSTENTION_NO_QUALIFIED_QUOTE
from oracle.net_calls import net_calls
from scripts.move_size_forward import _opened, drop_torn_tails
from scripts.move_size_study import holm, newey_west_t
from store.options_provenance import oracle_predictions_from

REPO = Path(__file__).resolve().parents[1]
REGISTRATION = Path("docs/paper_log/net-call-record-v1.json")
NEW_YORK = ZoneInfo("America/New_York")
DAY = timedelta(days=1)


class Refused(RuntimeError):
    """A step the registration does not allow."""


def load_registration(repo: Path = REPO) -> tuple[dict, str]:
    """``(registration, its sha256)``, refused when a file it pins is not the pinned one."""
    raw = (repo / REGISTRATION).read_bytes()
    reg = json.loads(raw)
    for path, want in reg["pinned"].items():
        if lf_sha256((repo / path).read_bytes()) != want:
            raise Refused(f"{path} is not the registered file")
    return reg, lf_sha256(raw)


# --- the calendar -----------------------------------------------------------------------------------------------------------------


def window(day: date, reg: dict) -> tuple[datetime, datetime]:
    """``(cutoff, last moment to log)`` of a session. Forecasts made after the cutoff do not count."""
    close = session_close_utc("SPY", day)
    return tuple(close - timedelta(minutes=reg[k]) for k in ("cutoff_minutes_before_close", "logged_by_minutes_before_close"))


def judged(day: date) -> bool:
    """The Oracle's call is for the next calendar day. It has something left to be judged on only when that day is a session."""
    return is_market_open(day + DAY)


def sessions_from(opened: datetime, reg: dict) -> Iterator[date]:
    """Every session whose cutoff comes after ``opened``."""
    day = opened.astimezone(NEW_YORK).date()
    while True:
        if is_market_open(day) and window(day, reg)[0] > opened:
            yield day
        day += DAY


def judged_sessions(opened: datetime, reg: dict) -> list[date]:
    """The sessions the verdict is about: the first ``judged_sessions`` after the opening, by the calendar alone."""
    return list(islice((d for d in sessions_from(opened, reg) if judged(d)), reg["judged_sessions"]))


# --- reading GRID -----------------------------------------------------------------------------------------------------------------

_ROWS_SQL = (
    "SELECT id, created_at, ticker, direction, target_price, entry_price, expiry, confidence, model_name,"
    " flow_context ->> :kind AS abstention_kind"
    " FROM " + oracle_predictions_from(True) + " oracle_predictions"
    " WHERE dedup_keep = TRUE AND recording_policy = :policy AND horizon_days = :horizon AND expiry = :expiry"
    " AND ticker IN :tickers AND created_at >= :since AND created_at <= :cutoff"
    " ORDER BY ticker, created_at, id")


def read_forecasts(conn: Any, day: date, reg: dict) -> list[Any]:
    """The day's one-day Oracle forecasts and abstentions for the registered tickers, made by the cutoff."""
    from sqlalchemy import bindparam, text

    since = datetime(day.year, day.month, day.day, tzinfo=NEW_YORK).astimezone(timezone.utc)
    return conn.execute(text(_ROWS_SQL).bindparams(bindparam("tickers", expanding=True)), {
        "kind": ABSTENTION_KIND_KEY, "policy": reg["recording_policy"], "horizon": reg["horizon_days"], "expiry": day + DAY,
        "tickers": reg["tickers"], "since": since, "cutoff": window(day, reg)[0]}).fetchall()


def read_closes(conn: Any, ticker: str, first: date, last: date, known_at: datetime, reg: dict) -> dict[date, dict]:
    """GRID's settled closes on ``first`` and ``last``, both on the share basis of ``first``, under the registered grading rule."""
    path = settled_path(PostgresSettledMarket(conn), ticker, start=first, end=last, known_at=known_at, basis_date=first,
                        rule=reg["close_rule"])
    return {p.obs_date: {"price": p.price, "source": p.close.source, "received_at": p.close.received_at.isoformat()} for p in path}


# --- one call ---------------------------------------------------------------------------------------------------------------------


def one_call(rows: list[Any], reg: dict) -> dict:
    """One ticker's net call from its rows of the day, with everything needed to check it.

    ``conviction`` is how far the votes lean to the called side: (for - against) / all, between one third and 1. It is not a chance of
    being right. An abstention for want of a usable quote is left out: it says a price was missing, not that a model changed its mind."""
    voting = [r for r in rows if r.abstention_kind != ABSTENTION_NO_QUALIFIED_QUOTE]
    groups = net_calls(voting)
    if len(groups) > 1:
        raise Refused("more than one expiry or forecast day in one ticker's rows")
    up, down = (groups[0].up, groups[0].down) if groups else ((), ())
    net, votes = groups[0].net if groups else None, len(up) + len(down)
    stated = sorted(float(r.confidence) for r in {"UP": up, "DOWN": down}.get(net, ()) if r.confidence is not None)
    conviction = round(abs(len(up) - len(down)) / votes, 6) if net else None
    strong = reg["strong"]
    seen = [[str(r.id), str(r.created_at), str(r.direction), str(r.model_name), *(None if v is None else float(v) for v in
             (r.entry_price, r.target_price, r.confidence))] for r in rows]
    return {"call": net or "NONE", "conviction": conviction, "votes_up": len(up), "votes_down": len(down),
            "strong": net is not None and votes >= strong["votes"] and conviction >= strong["conviction"],
            "stated_confidence": [stated[0], median(stated), stated[-1]] if stated else None,
            "stored_rows": len(rows), "without_quote": len(rows) - len(voting), "row_ids": [str(r.id) for r in rows],
            "rows_sha256": hashlib.sha256(json.dumps(seen, separators=(",", ":")).encode()).hexdigest()}


def day_calls(rows: list[Any], reg: dict) -> dict:
    return {t: one_call([r for r in rows if r.ticker == t], reg) for t in reg["tickers"]}


# --- the log ----------------------------------------------------------------------------------------------------------------------


def open_log(log_dir: Path, reg_sha: str) -> ForwardLog:
    return ForwardLog(log_dir, log_filename="net_call_record_v1.jsonl", anchor_filename="net_call_record_v1.anchors.jsonl",
                      lock_filename=".net_call_record_v1.lock", prereg_sha256=reg_sha)


def _checked(log: ForwardLog, anchor: Path | None = None) -> list[dict]:
    check = log.verify_chain(anchor)
    if not check["ok"]:
        raise Refused(f"the record does not add up: {check['detail']}")
    if not check["records"]:
        raise Refused("this record has not been opened here")
    return log.read_all()


def start(log_dir: Path, code_sha: str, clock: Callable[[], datetime], repo: Path = REPO) -> dict:
    """Write the header. The first session is the next one whose cutoff is still ahead."""
    reg, reg_sha = load_registration(repo)
    if log_dir.resolve() != Path(reg["log_dir"]).resolve():
        raise Refused(f"there is one record, in {reg['log_dir']}")
    log = open_log(log_dir, reg_sha)
    with log.locked():
        if _opened(log):                                         # what a crash left of an opening is moved aside
            raise Refused("this record has already been opened")
        now = clock()
        days = judged_sessions(now, reg)
        return log.append_locked([{"kind": "header", "id": reg["id"], "prereg_sha256": reg_sha, "code_sha": code_sha,
                                   "first_judged": days[0].isoformat(), "last_judged": days[-1].isoformat(), "orders": False,
                                   "promotion_allowed": False, "run_at": now.isoformat()}])[0]


def _outcomes(records: list[dict], closes: Callable, now: datetime, reg: dict) -> list[dict]:
    """The results that are due: both closes settled in GRID, or given up on after ``give_up_days``. Each is written once."""
    done = {r["session"] for r in records if r["kind"] == "outcome"}
    out = []
    for rec in records:
        if rec["kind"] != "call" or not rec["judged"] or rec["session"] in done:
            continue
        first = date.fromisoformat(rec["session"])
        settled = session_settled_utc("SPY", first + DAY)
        if now < settled:
            continue
        got = {t: closes(t, first, first + DAY, now) for t in reg["tickers"]}
        whole = all(d in g for g in got.values() for d in (first, first + DAY))
        if not whole and now < settled + timedelta(days=reg["give_up_days"]):
            continue
        out.append({"kind": "outcome", "session": rec["session"], "complete": whole, "close_rule": reg["close_rule"],
                    "closes": {t: {d.isoformat(): x for d, x in g.items() if d in (first, first + DAY)} for t, g in got.items()}})
    return out


def run(log_dir: Path, forecasts: Callable, closes: Callable, code_sha: str, clock: Callable[[], datetime], repo: Path = REPO) -> dict:
    """Append what is due: results, sessions that were missed, today's call inside its window, and at the end the verdict, once."""
    reg, reg_sha = load_registration(repo)
    log = open_log(log_dir, reg_sha)
    with log.locked():
        torn = drop_torn_tails(log)
        records = _checked(log)
        if any(r["kind"] == "verdict" for r in records):
            return {"did": ["nothing: the verdict is in"]}
        opened, now = datetime.fromisoformat(records[0]["run_at"]), clock()
        asked = judged_sessions(opened, reg)
        dealt = {r["session"] for r in records if r["kind"] in ("call", "missed")}
        write, limit = [], None
        for day in sessions_from(opened, reg):
            cutoff, last = window(day, reg)
            if day > asked[-1] or now < cutoff:
                break
            if day.isoformat() in dealt:
                continue
            base = {"session": day.isoformat(), "judged": judged(day)}
            if now < last:
                write.append({"kind": "call", **base, "cutoff": cutoff.isoformat(), "calls": day_calls(forecasts(day), reg)})
                limit = last
            else:
                write.append({"kind": "missed", **base})
        if limit is None:                                        # today's call goes first; its window is short and results can wait
            write += _outcomes(records, closes, now, reg)
        at = clock()                                            # after the work, just before the write
        if limit is not None and at >= limit:
            raise Refused("the window closed before the call was ready: nothing was saved, and the next run marks the session missed")
        have = {r["session"] for r in [*records, *write] if r["kind"] in ("outcome", "missed")}
        if all(d.isoformat() in have for d in asked):
            write.append({"kind": "verdict", "id": reg["id"], "promotion_allowed": False, **verdict([*records, *write], asked, reg)})
        log.append_locked([{**r, "code_sha": code_sha, "logged_at": at.isoformat(), "run_at": at.isoformat()} for r in write])
    did = [f"{r['kind']} {r.get('session', '')}".strip() for r in write] or ["nothing due"]
    return {"did": did, **({"recovered": "a half-written last line was set aside"} if torn else {})}


def status(log_dir: Path, now: datetime, anchor: Path | None = None, repo: Path = REPO) -> dict:
    """Counts, and the verdict once it is written; never a score before that. ``behind`` names sessions nobody dealt with in time."""
    reg, reg_sha = load_registration(repo)
    records = _checked(open_log(log_dir, reg_sha), anchor)
    opened = datetime.fromisoformat(records[0]["run_at"])
    asked = judged_sessions(opened, reg)
    by = {k: [r for r in records if r["kind"] == k] for k in ("call", "missed", "outcome", "verdict")}
    dealt = {r["session"] for r in by["call"] + by["missed"]}
    behind = []
    for day in sessions_from(opened, reg):
        if day > asked[-1] or window(day, reg)[1] > now:
            break
        if day.isoformat() not in dealt:
            behind.append(day.isoformat())
    given_up = {r["session"] for r in by["outcome"]}
    late = timedelta(days=reg["give_up_days"] + 4)
    behind += [f"result of {r['session']}" for r in by["call"] if r["judged"] and r["session"] not in given_up
               and now > session_settled_utc("SPY", date.fromisoformat(r["session"]) + DAY) + late]
    return {"id": reg["id"], "opened": records[0]["run_at"], "judged_sessions_needed": len(asked), "last_judged": asked[-1].isoformat(),
            "calls_logged": len(by["call"]), "judged_calls_logged": sum(r["judged"] for r in by["call"]), "results_in": len(by["outcome"]),
            "missed": [r["session"] for r in by["missed"]], "no_price": [r["session"] for r in by["outcome"] if not r["complete"]],
            "newest_call": {t: {k: c[k] for k in ("call", "conviction", "votes_up", "votes_down")} for t, c in by["call"][-1]["calls"].items()}
            | {"session": by["call"][-1]["session"], "logged_at": by["call"][-1]["logged_at"]} if by["call"] else None,
            "behind": behind, "off_host_copy_checked": anchor is not None, "verdict": by["verdict"][0] if by["verdict"] else None}


# --- the one look -----------------------------------------------------------------------------------------------------------------


def _plain(x: Any) -> Any:
    if isinstance(x, dict):
        return {k: _plain(v) for k, v in x.items()}
    if isinstance(x, (np.bool_, bool)):
        return bool(x)
    if isinstance(x, (float, np.floating)):
        return round(float(x), 10) if math.isfinite(x) else None
    return x


def judge(position: np.ndarray, move: np.ndarray, reg: dict) -> dict:
    """One rule over sessions x tickers: ``position`` is 1, -1 or 0 and ``move`` the close-to-close return.

    Timing is what the calls earned beyond holding their own average position every day, so a rule that always says up in a rising
    market scores nothing. Tickers are averaged first: SPY and QQQ on one day are one observation, not two."""
    changes = int((position != np.array([max((-1, 0, 1), key=lambda v: (c == v).sum()) for c in position.T])).any(axis=1).sum())
    timing = ((position - position.mean(axis=0)) * move).mean(axis=1)
    earned = (position * move - reg["cost"] * np.abs(position)).mean(axis=1)
    varied = changes >= reg["bar"]["sessions_off_usual_side"]
    t = newey_west_t(timing, reg["bar"]["newey_west_lags"]) if varied else None
    called = position != 0
    return {"t": t, "p": math.erfc(t / math.sqrt(2)) / 2 if varied else 1.0, "varied_enough": varied, "sessions_off_usual_side": changes,
            "timing_mean": timing.mean(), "net_mean": earned.mean(), "calls": int(called.sum()), "calls_up": int((position > 0).sum()),
            "right": float((position * move > 0)[called].mean()) if called.any() else None}


def verdict(records: list[dict], asked: list[date], reg: dict) -> dict:
    """The registered look, over every asked session that has a call and both closes. With too few, it says so and scores nothing."""
    calls = {r["session"]: r["calls"] for r in records if r["kind"] == "call"}
    results = {r["session"]: r["closes"] for r in records if r["kind"] == "outcome" and r["complete"]}
    days = [d for d in asked if d.isoformat() in results]
    support = {"asked": len(asked), "scored": len(days), "missed": sum(d.isoformat() not in calls for d in asked)}
    support["no_price"] = support["asked"] - support["scored"] - support["missed"]
    if len(days) < reg["bar"]["scored_share"] * len(asked):
        return {"result": "INCOMPLETE", "support": support}
    side = {"UP": 1.0, "DOWN": -1.0, "NONE": 0.0}
    saved = [[calls[d.isoformat()][t] for t in reg["tickers"]] for d in days]
    position = np.array([[side[c["call"]] for c in row] for row in saved])
    strong = np.array([[c["strong"] for c in row] for row in saved])
    price = np.array([[[results[d.isoformat()][t][x.isoformat()]["price"] for x in (d, d + DAY)] for t in reg["tickers"]] for d in days])
    move = price[:, :, 1] / price[:, :, 0] - 1
    rules = {"all_calls": judge(position, move, reg), "strong_calls": judge(np.where(strong, position, 0.0), move, reg)}
    for rule, p in zip(rules.values(), holm([r["p"] for r in rules.values()])):
        rule["p_holm"] = p
        rule["reading"] = ("CANNOT TELL: it hardly ever changed side" if not rule["varied_enough"]
                           else "WINNER" if p < reg["bar"]["alpha"] and rule["net_mean"] > 0 else "NOT SHOWN TO WIN")
    return _plain({"result": "JUDGED", "support": support, **rules, "always_up": {"net_mean": (move - reg["cost"]).mean(), "right": (move > 0).mean()}})


# --- command line -----------------------------------------------------------------------------------------------------------------


def check(forecasts: Callable, closes: Callable, now: datetime, reg: dict, back: int = 10) -> dict:
    """What the record would have logged on the last sessions, and whether their closes are stored. It reads no result."""
    day, out = now.astimezone(NEW_YORK).date(), []
    while len(out) < back:
        if is_market_open(day) and window(day, reg)[0] <= now:
            calls = day_calls(forecasts(day), reg)
            out.append({"session": day.isoformat(), "judged": judged(day), "record_bytes": len(canonical(calls)),
                        "close_stored": all(day in closes(t, day, day, now) for t in reg["tickers"]),
                        "calls": {t: {k: v for k, v in c.items() if k not in ("row_ids", "rows_sha256")} for t, c in calls.items()}})
        day -= DAY
    return {"sessions": out[::-1]}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m scripts.net_call_record")
    ap.add_argument("command", choices=["check", "open", "run", "status"])
    ap.add_argument("--log-dir", type=Path)
    ap.add_argument("--anchor", type=Path, help="status: a copy of the anchor file kept on another machine")
    a = ap.parse_args(argv)
    if a.command != "check" and a.log_dir is None:
        ap.error(f"{a.command} needs --log-dir")
    os.umask(0o077)                                              # the owner's private view

    def clock() -> datetime:
        return datetime.now(timezone.utc)

    try:
        if a.command == "status":
            out = status(a.log_dir, clock(), a.anchor)
        elif a.command == "open":
            out = start(a.log_dir, resolve_code_sha(REPO), clock)
        else:
            from scripts.run_real_panel_scan import read_only_engine

            reg, _ = load_registration()
            engine = read_only_engine(60, "net_call_record")
            try:
                with engine.connect() as conn:
                    def forecasts(day: date) -> list[Any]:
                        return read_forecasts(conn, day, reg)

                    def closes(ticker: str, first: date, last: date, known_at: datetime) -> dict:
                        return read_closes(conn, ticker, first, last, known_at, reg)

                    out = (check(forecasts, closes, clock(), reg) if a.command == "check"
                           else run(a.log_dir, forecasts, closes, resolve_code_sha(REPO), clock))
            finally:
                engine.dispose()
    except Refused as why:
        print(f"refused: {why}", file=sys.stderr)
        return 2
    print(json.dumps(out, indent=2))
    return 1 if out.get("behind") else 0


if __name__ == "__main__":
    sys.exit(main())
