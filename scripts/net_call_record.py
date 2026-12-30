"""The net-call paper record: GRID's one net call per ticker, logged before the close it is judged from.

    python -m scripts.net_call_record check                                    # read only: what it would have logged lately; no result
    python -m scripts.net_call_record open   --log-dir DIR --anchor-copies WHERE   # once: starts the record
    python -m scripts.net_call_record run    --log-dir DIR                     # safe to repeat: logs what is due, and nothing else
    python -m scripts.net_call_record status --log-dir DIR [--anchor COPY]     # counts, never a score; exit 1 when behind
    python -m scripts.net_call_record pin                                      # before the opening only: re-hash after a change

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
from datetime import date, datetime, time, timedelta, timezone
from itertools import islice
from pathlib import Path
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np

from analysis.research_forward_log import ForwardLog, canonical, lf_sha256, resolve_code_sha
from evaluation.realized_outcomes import PostgresSettledMarket, settled_path
from ingestion.market_calendar import is_market_open, market_close_time
from oracle.entry_price_policy import ABSTENTION_KIND_KEY, ABSTENTION_NO_QUALIFIED_QUOTE
from oracle.net_calls import _clock, _day, net_calls
from scripts.code_pins import closure
from scripts.move_size_forward import _opened, drop_torn_tails
from scripts.move_size_study import holm, newey_west_t
from store.options_provenance import oracle_predictions_from

REPO = Path(__file__).resolve().parents[1]
REGISTRATION = Path("docs/paper_log/net-call-record-v1.json")
NEW_YORK = ZoneInfo("America/New_York")
DAY = timedelta(days=1)
FLAT = 1e-9                                                      # a daily return this small is rounding, not a result
SETTLED = time(17)                                               # New York: a stored close received earlier is not a close (the grading rule's own)


class Refused(RuntimeError):
    """A step the registration does not allow."""


def load_registration(repo: Path = REPO) -> tuple[dict, str]:
    """``(registration, its sha256)``, refused when a file, or a piece of code the result rests on, is not the pinned one."""
    raw = (repo / REGISTRATION).read_bytes()
    reg = json.loads(raw)
    for path, want in reg["pinned"].items():
        if lf_sha256((repo / path).read_bytes()) != want:
            raise Refused(f"{path} is not the registered file")
    have, want = code_pins(repo, reg), reg["pinned_code"]
    if have != want:
        changed = sorted(k for k in have.keys() | want.keys() if have.get(k) != want.get(k))
        raise Refused(f"not the registered code: {', '.join(changed)}")
    return reg, lf_sha256(raw)


def code_pins(repo: Path, reg: dict) -> dict[str, str]:
    return closure(repo, "scripts/net_call_record.py", reg["not_pinned"])


def pin(repo: Path = REPO) -> dict:
    """Write the hashes as they are now into the registration. An opened record holds the old registration's hash and refuses the new one."""
    reg = json.loads((repo / REGISTRATION).read_bytes())
    reg["pinned"] = {p: lf_sha256((repo / p).read_bytes()) for p in reg["pinned"]}
    reg["pinned_code"] = code_pins(repo, reg)
    (repo / REGISTRATION).write_text(json.dumps(reg, indent=2) + "\n", encoding="utf-8")
    return {"files": len(reg["pinned"]), "pieces_of_code": len(reg["pinned_code"])}


# --- the registered calendar ------------------------------------------------------------------------------------------------------


def is_session(day: date, reg: dict) -> bool:
    cal = reg["calendar"]
    if not date.fromisoformat(cal["first"]) <= day <= date.fromisoformat(cal["last"]):
        raise Refused(f"{day} is outside the registered calendar")
    return day.weekday() < 5 and day.isoformat() not in cal["closed"]


def closes_at(day: date, reg: dict) -> time:
    return time(13) if day.isoformat() in reg["calendar"]["half_days"] else time(16)


def _at(day: date, clock: time) -> datetime:
    return datetime.combine(day, clock, NEW_YORK).astimezone(timezone.utc)


def as_registered(day: date, reg: dict) -> bool:
    """Whether GRID's live calendar still has this session with its registered close. If not, no call is logged on it."""
    return is_market_open(day) and market_close_time(day).replace(tzinfo=None) == closes_at(day, reg)


def window(day: date, reg: dict) -> tuple[datetime, datetime]:
    """``(cutoff, last moment to log)`` of a session. Forecasts made after the cutoff do not count."""
    close = _at(day, closes_at(day, reg))
    return tuple(close - timedelta(minutes=reg[k]) for k in ("cutoff_minutes_before_close", "logged_by_minutes_before_close"))


def judged(day: date, reg: dict) -> bool:
    """The Oracle's call is for the next calendar day. It has something left to be judged on only when that day is a session."""
    return is_session(day + DAY, reg)


def sessions_from(opened: datetime, reg: dict) -> Iterator[date]:
    """Every session whose cutoff comes after ``opened``."""
    day = opened.astimezone(NEW_YORK).date()
    while True:
        if is_session(day, reg) and window(day, reg)[0] > opened:
            yield day
        day += DAY


def judged_sessions(opened: datetime, reg: dict) -> list[date]:
    """The sessions the verdict is about: the first ``judged_sessions`` after the opening, by the calendar alone."""
    return list(islice((d for d in sessions_from(opened, reg) if judged(d, reg)), reg["judged_sessions"]))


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

    return conn.execute(text(_ROWS_SQL).bindparams(bindparam("tickers", expanding=True)), {
        "kind": ABSTENTION_KIND_KEY, "policy": reg["recording_policy"], "horizon": reg["horizon_days"], "expiry": day + DAY,
        "tickers": reg["tickers"], "since": _at(day, time(0)), "cutoff": window(day, reg)[0]}).fetchall()


def read_closes(conn: Any, ticker: str, first: date, last: date, known_at: datetime, reg: dict) -> dict[date, dict]:
    """GRID's settled closes on ``first`` and ``last``, both on the share basis of ``first``, under the registered grading rule."""
    path = settled_path(PostgresSettledMarket(conn), ticker, start=first, end=last, known_at=known_at, basis_date=first,
                        rule=reg["close_rule"])
    return {p.obs_date: {"price": p.price, "source": p.close.source, "received_at": p.close.received_at.isoformat()} for p in path}


# --- one call ---------------------------------------------------------------------------------------------------------------------


def _seen(r: Any) -> dict:
    """Every field of a stored row that the call rests on, in one fixed spelling."""
    return {"id": str(r.id), "ticker": str(r.ticker), "model": str(r.model_name), "direction": str(r.direction),
            "abstention_kind": None if r.abstention_kind is None else str(r.abstention_kind),
            "created_at": _clock(r.created_at).isoformat(), "expiry": _day(r.expiry).isoformat(),
            **{k: None if v is None else repr(float(v)) for k, v in
               (("entry_price", r.entry_price), ("target_price", r.target_price), ("confidence", r.confidence))}}


def _usable(r: Any) -> bool:
    """Prices above zero and a confidence from 0 to 1, where they are given at all. Not a number is not usable."""
    return (all(v is None or (math.isfinite(v) and v > 0) for v in (r.entry_price, r.target_price))
            and (r.confidence is None or 0 <= r.confidence <= 1))


def one_call(rows: list[Any], reg: dict) -> dict:
    """One ticker's net call from its rows of the day, with everything needed to check it.

    ``conviction`` is how far the votes lean to the called side: (for - against) / all, between one third and 1. It is not a chance of
    being right. An abstention for want of a usable quote is left out: it says a price was missing, not that a model changed its mind.
    A model with an impossible number in any row of the day has no vote."""
    broken = {str(r.model_name) for r in rows if not _usable(r)}
    whole = [r for r in rows if str(r.model_name) not in broken]
    voting = [r for r in whole if r.abstention_kind != ABSTENTION_NO_QUALIFIED_QUOTE]
    groups = net_calls(voting)
    if len(groups) > 1:
        raise Refused("more than one expiry or forecast day in one ticker's rows")
    up, down = (groups[0].up, groups[0].down) if groups else ((), ())
    net, votes = groups[0].net if groups else None, len(up) + len(down)
    stated = sorted(float(r.confidence) for r in {"UP": up, "DOWN": down}.get(net, ()) if r.confidence is not None)
    conviction = round(abs(len(up) - len(down)) / votes, 6) if net else None
    strong = reg["strong"]
    return {"call": net or "NONE", "conviction": conviction, "votes_up": len(up), "votes_down": len(down),
            "strong": net is not None and votes >= strong["votes"] and conviction >= strong["conviction"],
            "stated_confidence": [stated[0], median(stated), stated[-1]] if stated else None,
            "stored_rows": len(rows), "without_quote": len(whole) - len(voting), "models_left_out": sorted(broken), "row_ids": [str(r.id) for r in rows],
            "rows_sha256": hashlib.sha256(canonical([_seen(r) for r in rows])).hexdigest()}


def day_calls(rows: list[Any], reg: dict) -> dict:
    return {t: one_call([r for r in rows if r.ticker == t], reg) for t in reg["tickers"]}


# --- the log ----------------------------------------------------------------------------------------------------------------------


def open_log(log_dir: Path, reg: dict, reg_sha: str) -> ForwardLog:
    """The one record, in its registered place. A copy elsewhere is refused, and so is one that others can read or that is not ours."""
    if log_dir.resolve() != Path(reg["log_dir"]).resolve():
        raise Refused(f"there is one record, in {reg['log_dir']}")
    log = ForwardLog(log_dir, log_filename="net_call_record_v1.jsonl", anchor_filename="net_call_record_v1.anchors.jsonl",
                     lock_filename=".net_call_record_v1.lock", prereg_sha256=reg_sha)
    for path in (log_dir, log.path, log.anchor_path):
        if path.exists() and (path.stat().st_uid != os.geteuid() or path.stat().st_mode & 0o077):
            raise Refused(f"{path} must belong to the user running this and be closed to everyone else")
    return log


def _checked(log: ForwardLog, reg: dict, anchor: Path | None = None) -> list[dict]:
    check = log.verify_chain(anchor)
    if not check["ok"]:
        raise Refused(f"the record does not add up: {check['detail']}")
    if not check["records"]:
        raise Refused("this record has not been opened here")
    records = log.read_all()
    if records[0].get("id") != reg["id"]:
        raise Refused(f"this is not the record {reg['id']}")
    return records


def start(log_dir: Path, code_sha: str, clock: Callable[[], datetime], anchor_copies: str, repo: Path = REPO) -> dict:
    """Write the header. The first session is the next one whose cutoff is still ahead. ``anchor_copies`` says where the copies of the
    anchor file go: without a place for them on another machine the record is not opened."""
    reg, reg_sha = load_registration(repo)
    if not anchor_copies.strip():
        raise Refused("say where copies of the anchor file are kept, on another machine")
    log = open_log(log_dir, reg, reg_sha)
    log_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    with log.locked():
        if _opened(log):                                         # what a crash left of an opening is moved aside
            raise Refused("this record has already been opened")
        now = clock()
        days = judged_sessions(now, reg)
        return log.append_locked([{"kind": "header", "id": reg["id"], "prereg_sha256": reg_sha, "code_sha": code_sha,
                                   "first_judged": days[0].isoformat(), "last_judged": days[-1].isoformat(), "orders": False,
                                   "anchor_copies": anchor_copies.strip(), "anchor_copy_days": reg["anchor_copy_days"],
                                   "promotion_allowed": False, "run_at": now.isoformat()}])[0]


def _outcomes(records: list[dict], closes: Callable, now: datetime, reg: dict) -> list[dict]:
    """The results that are due: both closes settled in GRID, or given up on after ``give_up_days``. Each is written once."""
    done = {r["session"] for r in records if r["kind"] == "outcome"}
    out = []
    for rec in records:
        if rec["kind"] != "call" or not rec["judged"] or rec["session"] in done:
            continue
        first = date.fromisoformat(rec["session"])
        settled = _at(first + DAY, SETTLED)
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
    log = open_log(log_dir, reg, reg_sha)
    with log.locked():
        torn = drop_torn_tails(log)
        records = _checked(log, reg)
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
            base = {"session": day.isoformat(), "judged": judged(day, reg)}
            if not as_registered(day, reg):
                write.append({"kind": "missed", **base, "why": "GRID's calendar no longer has this session as registered"})
            elif now < last:
                read_at = clock()                                # what GRID held from here on is what the call rests on, not what it held at the cutoff
                write.append({"kind": "call", **base, "cutoff": cutoff.isoformat(), "read_at": read_at.isoformat(),
                              "calls": day_calls(forecasts(day), reg)})
                limit = last
            else:
                write.append({"kind": "missed", **base, "why": "no call was logged in the window"})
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
    records = _checked(open_log(log_dir, reg, reg_sha), reg, anchor)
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
               and now > _at(date.fromisoformat(r["session"]) + DAY, SETTLED) + late]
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


def timing_t(x: np.ndarray, lags: int) -> float | None:
    """Newey-West t, or None where there is nothing to test: a value that is not a number, or results that do not differ day to day."""
    if len(x) <= lags or not np.isfinite(x).all() or np.ptp(x) < FLAT:
        return None
    try:
        with np.errstate(all="ignore"):
            t = newey_west_t(x, lags)
    except (ValueError, ZeroDivisionError):                      # a variance at or below zero
        return None
    if not math.isfinite(t) or (t and abs(x.mean() / t) * math.sqrt(len(x)) < FLAT):
        return None                                              # a variance that is only rounding
    return t


def judge(position: np.ndarray, move: np.ndarray, reg: dict) -> dict:
    """One rule over sessions x tickers: ``position`` is 1, -1 or 0 and ``move`` the close-to-close return.

    Timing is what the calls earned beyond holding their own average position every day, so a rule that always says up in a rising
    market scores nothing. Tickers are averaged first: SPY and QQQ on one day are one observation, not two."""
    changes = int((position != np.array([max((-1, 0, 1), key=lambda v: (c == v).sum()) for c in position.T])).any(axis=1).sum())
    timing = ((position - position.mean(axis=0)) * move).mean(axis=1)
    earned = (position * move - reg["cost"] * np.abs(position)).mean(axis=1)
    varied = changes >= reg["bar"]["sessions_off_usual_side"]
    t = timing_t(timing, reg["bar"]["newey_west_lags"]) if varied else None
    called = position != 0
    return {"t": t, "p": math.erfc(t / math.sqrt(2)) / 2 if t is not None else 1.0, "varied_enough": varied, "testable": t is not None, "sessions_off_usual_side": changes,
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
                           else "CANNOT TELL: its results do not vary, so there is nothing to test" if not rule["testable"]
                           else "WINNER" if p < reg["bar"]["alpha"] and rule["net_mean"] > 0 else "NOT SHOWN TO WIN")
    return _plain({"result": "JUDGED", "support": support, **rules, "always_up": {"net_mean": (move - reg["cost"]).mean(), "right": (move > 0).mean()}})


# --- command line -----------------------------------------------------------------------------------------------------------------


def check(forecasts: Callable, closes: Callable, now: datetime, reg: dict, back: int = 10) -> dict:
    """What the record would have logged on the last sessions, and whether their closes are stored. It reads no result."""
    day, out = now.astimezone(NEW_YORK).date(), []
    while len(out) < back:
        if is_session(day, reg) and window(day, reg)[0] <= now:
            calls = day_calls(forecasts(day), reg)
            out.append({"session": day.isoformat(), "judged": judged(day, reg), "record_bytes": len(canonical(calls)),
                        "close_stored": all(day in closes(t, day, day, now) for t in reg["tickers"]),
                        "calls": {t: {k: v for k, v in c.items() if k not in ("row_ids", "rows_sha256")} for t, c in calls.items()}})
        day -= DAY
    return {"sessions": out[::-1]}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m scripts.net_call_record")
    ap.add_argument("command", choices=["check", "open", "run", "status", "pin"])
    ap.add_argument("--log-dir", type=Path)
    ap.add_argument("--anchor", type=Path, help="status: a copy of the anchor file kept on another machine")
    ap.add_argument("--anchor-copies", default="", help="open: where copies of the anchor file are kept, on another machine")
    a = ap.parse_args(argv)
    if a.command not in ("check", "pin") and a.log_dir is None:
        ap.error(f"{a.command} needs --log-dir")
    os.umask(0o077)                                              # the owner's private view

    def clock() -> datetime:
        return datetime.now(timezone.utc)

    try:
        if a.command == "status":
            out = status(a.log_dir, clock(), a.anchor)
        elif a.command == "pin":
            out = pin()
        elif a.command == "open":
            out = start(a.log_dir, resolve_code_sha(REPO), clock, a.anchor_copies)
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
