"""Show or change the overall kill switch (``oracle/risk.py``).

    python scripts/kill_switch.py status
    python scripts/kill_switch.py on  --by anik --reason "why"
    python scripts/kill_switch.py off --by anik --reason "why"
    python scripts/kill_switch.py cap --by anik --reason "why"
    python scripts/kill_switch.py opening --receipt FILE --by anik --reason "why"
    python scripts/kill_switch.py settle KEY --pnl -12.50 --by anik --reason "why"

``cap`` is the most real money that orders and holdings may add up to over all
venues, at cost, and a leveraged position at its full size. Until it is set, or
at 0, no new real order goes out. A lower cap counts from the next order on.
The amount is private, so it is no argument, which would end up in the shell's
history and the process list: the command asks for it without showing it, or
reads it from standard input. Don't write it in ``--reason``. ``status`` only
says whether a cap is set. If the answer is NOT KNOWN, run it again: setting
the same cap twice does no harm.

``opening`` is needed once, before the first real order: FILE is JSON with
what each venue shows, read within the last hour. Every venue has to be there,
also one that holds nothing, and none may have an open order:

    {"as_of": "2027-01-04T15:00:00+00:00", "venues": {
      "robinhood": {"source": "account page", "open_orders": 0,
                    "holdings": {"BTC-USD": {"qty": 0.01, "cost": 600}}},
      "kalshi": {"source": "not used", "open_orders": 0, "holdings": {}}, ...}}

``status`` also lists open orders and holdings. ``settle`` is for one whose
end GRID cannot see: KEY is the order's id or the holding's market, and
``--pnl`` the profit or loss it made, which counts toward the loss limits.

Run it as the user that runs the GRID services.

The state is one database row, so a change reaches every GRID process at its
next check and stays through restarts and deploys. ``off`` also works when the
row is missing: it writes a new one.

Exit codes: 0 done. 1 ``status`` found the switch on or unreadable. 2 not
done: ``off`` was refused, or ``on`` stopped nothing but this command. 3 ``on``
could not reach the database but was saved to disk, so every GRID process on
this server is stopped.
"""

from __future__ import annotations

import argparse
import getpass
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from oracle.breaker_store import BreakerStateUnavailable  # noqa: E402
from oracle.order_book import OrderRefused  # noqa: E402
from oracle.risk import StopNotConfirmed, get_global_circuit_breaker  # noqa: E402


def _private_usd() -> float:
    """The amount, asked for without showing it. An error never repeats what was typed."""
    typed = getpass.getpass("Cap in USD (not shown): ") if sys.stdin.isatty() else sys.stdin.readline()
    try:
        return float(typed.strip())
    except ValueError:
        raise ValueError("the cap is not a number") from None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    for name in ("on", "off"):
        change = sub.add_parser(name)
        change.add_argument("--by", required=True)
        change.add_argument("--reason", required=True)
    settle = sub.add_parser("settle")
    settle.add_argument("key")
    settle.add_argument("--pnl", required=True, type=float)
    settle.add_argument("--by", required=True)
    settle.add_argument("--reason", required=True)
    cap = sub.add_parser("cap")
    cap.add_argument("--by", required=True)
    cap.add_argument("--reason", required=True)
    opening = sub.add_parser("opening")
    opening.add_argument("--receipt", required=True, type=Path)
    opening.add_argument("--by", required=True)
    opening.add_argument("--reason", required=True)
    args = parser.parse_args(argv)

    breaker = get_global_circuit_breaker()
    try:
        if args.command == "on":
            breaker.activate_kill_switch(args.reason, by=args.by)
        elif args.command == "off":
            breaker.reset_kill_switch(args.reason, by=args.by)
        elif args.command == "cap":
            breaker.set_real_money_cap(_private_usd(), reason=args.reason, by=args.by)
        elif args.command == "opening":
            receipt = json.loads(args.receipt.read_text(encoding="utf-8"))
            breaker.change_order_book(
                lambda book: book.open_with(receipt), reason=args.reason, market="opening", by=args.by,
            )
        elif args.command == "settle":
            breaker.change_order_book(
                lambda book: book.settle(args.key, args.pnl), reason=args.reason, market=args.key, by=args.by,
            )
    except (OrderRefused, OSError, ValueError) as exc:
        print(f"NOT CHANGED: {exc}", file=sys.stderr)
        return 2
    except BreakerStateUnavailable as exc:
        if args.command == "cap":  # the commit's answer may have been lost
            print(f"NOT KNOWN whether the cap changed: {exc}. Run the same command again.", file=sys.stderr)
            return 2
        print(exc if args.command == "on" else f"NOT CHANGED: {exc}", file=sys.stderr)
        return 3 if args.command == "on" and not isinstance(exc, StopNotConfirmed) else 2
    status = breaker.get_status()
    print(json.dumps(status, indent=2))
    return 1 if args.command == "status" and status["is_halted"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
