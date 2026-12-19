"""Private, read-only SPY GEX opening status; never renders brokerage values."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime, timedelta
from http.client import HTTPConnection, HTTPException
import json
import math
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
HOST, PORT, PATH = "127.0.0.1", 8769, "/api/private/state"
MAX_BYTES = 4 * 1024 * 1024
MAX_AGE = 20.0  # gex-watch producer limit; do not use HTTP serve time
OPEN_WINDOW = timedelta(minutes=5)
LIVE = {"live-schwab": "schwab", "live-rtd": "rtd"}


def exchange_session(day):
    from analysis.factory_session_calendar import FactoryCalendar, PINS

    return FactoryCalendar(pins=PINS).for_day(day.isoformat())


def utc_now():
    return datetime.now(UTC)


def finite(value):
    # bool is not an epoch, and int values can be too large to convert.
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def decode(raw):
    def object_pairs(pairs):
        out = {}
        for key, value in pairs:
            if key in out:
                raise ValueError("duplicate key")
            out[key] = value
        return out

    if not 0 < len(raw) <= MAX_BYTES:
        raise ValueError("invalid body size")
    return json.loads(raw, object_pairs_hook=object_pairs)


def fetch_private():
    # HTTPConnection does not follow redirects, use proxy settings, or send auth.
    connection = HTTPConnection(HOST, PORT, timeout=1.5)
    try:
        connection.request("GET", PATH, headers={"Accept": "application/json"})
        response = connection.getresponse()
        if response.status != 200 or response.headers.get_content_type() != "application/json":
            raise ValueError("unexpected private response")
        return decode(response.read(MAX_BYTES + 1))
    finally:
        connection.close()


def classify(payload, checked, opens):
    if not isinstance(payload, dict) or not isinstance(payload.get("current_gex"), dict):
        return "invalid-response"
    state = payload["current_gex"]
    # Do not let an unfamiliar source/status, a public frame or a different ticker qualify.
    if state.get("status") not in ("live-schwab", "live-rtd"):
        return "producer-not-live"
    if state.get("symbol") != "SPY" or state.get("source_id") != LIVE[state["status"]]:
        return "unexpected-symbol-or-source"
    if state.get("current_interpretation") is not True:
        return "producer-not-live"
    chain, modeled, receipt = (state.get(k) for k in ("chain_as_of", "computed_at", "receipt_time"))
    if not all(finite(x) for x in (chain, modeled, receipt)):
        return "missing-or-invalid-clock"
    now = checked.timestamp()
    if not (opens.timestamp() <= chain <= modeled <= now and opens.timestamp() <= receipt <= now):
        return "clock-outside-session"
    if now - min(chain, receipt) > MAX_AGE:
        return "stale-snapshot"
    return None


def make_card(enabled=False, *, now=utc_now, find_session=exchange_session, fetch=fetch_private):
    started = now()
    checked, reason = started, "disabled"
    day = started.astimezone(NY).date()
    if enabled:
        try:
            session = find_session(day)
        except (OSError, ValueError, ImportError, TypeError):
            session, reason = None, "calendar-unavailable"
        if session is None and reason != "calendar-unavailable":
            reason = "no-market-session"
        if session is not None:
            end = min(session.opens + OPEN_WINDOW, session.closes)
            if not session.opens <= started < end:
                reason = "outside-opening-window"
            else:
                try:
                    payload = fetch()
                except (OSError, ValueError, HTTPException, RecursionError):
                    payload, reason = None, "private-source-unavailable"
                finally:
                    checked = now()
                if not started <= checked < end:
                    reason = "check-clock-outside-window"
                elif reason != "private-source-unavailable":
                    reason = classify(payload, checked, session.opens)
    return {
        "schema": "desk-spy-gex-opening-status/1",
        "session": day.isoformat(),
        "symbol": "SPY",
        "checked_at": checked.astimezone(UTC).isoformat(),
        "status": "fresh-at-check" if reason is None else "unavailable",
        "reason": reason,
    }


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check-private-loopback", action="store_true", help="One owner-only opening check on grid-svr.")
    p.add_argument("--json", action="store_true", help="Output the same minimal fields in JSON.")
    args = p.parse_args(argv)
    card = make_card(args.check_private_loopback)
    if args.json:
        print(json.dumps(card, sort_keys=True))
    else:
        print(f"### SPY GEX opening check\n\n{card['status']} at {card['checked_at']}")
        if card["reason"]:
            print(f"Reason: {card['reason']}")
        print("Point-in-time status only. No levels or trading signal.")


if __name__ == "__main__":
    main()
