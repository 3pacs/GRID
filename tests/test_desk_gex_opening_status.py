import contextlib
from datetime import UTC, datetime, timedelta
from io import StringIO
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scripts import desk_gex_opening_status as m

OPEN = datetime(2026, 11, 30, 14, 30, tzinfo=UTC)
NOW = OPEN + timedelta(seconds=25)


def fixture(**changes):
    return {"served_at": "always looks new", "current_gex": {
        "status": "live-schwab", "symbol": "SPY", "source_id": "schwab",
        "current_interpretation": True, "chain_as_of": NOW.timestamp() - 5,
        "computed_at": NOW.timestamp() - 4, "receipt_time": NOW.timestamp() - 3,
        "levels": {"sentinel-private": 987654321}, **changes},
        "brokerage_quote": {"sentinel-private": 987654321}}


class OpeningStatusTest(unittest.TestCase):
    def card(self, payload=None, *, started=NOW, finished=NOW, session=True, enabled=True):
        reader = Mock(return_value=fixture() if payload is None else payload)
        actual = m.make_card(
            enabled, now=iter([started, finished]).__next__,
            find_session=Mock(return_value=SimpleNamespace(opens=OPEN, closes=OPEN+timedelta(hours=6)) if session else None),
            fetch=reader,
        )
        return actual, reader

    def test_enabled_private_snapshot_is_minimal(self):
        card, reader = self.card()
        reader.assert_called_once_with()
        self.assertEqual(card["status"], "fresh-at-check")
        self.assertEqual(card["checked_at"], NOW.isoformat())
        self.assertEqual(set(card), {"schema", "session", "symbol", "checked_at", "status", "reason"})
        self.assertNotIn("987654321", json.dumps(card))

    def test_never_calls_when_disabled_closed_early_or_late(self):
        for kwargs, reason in [
            ({"enabled": False}, "disabled"), ({"session": False}, "no-market-session"),
            ({"started": OPEN-timedelta(seconds=1)}, "outside-opening-window"),
            ({"started": OPEN+m.OPEN_WINDOW}, "outside-opening-window"),
        ]:
            with self.subTest(reason=reason):
                card, reader = self.card(**kwargs)
                self.assertEqual(card["reason"], reason)
                reader.assert_not_called()

    def test_calendar_failure_never_fetches(self):
        reader = Mock()
        card = m.make_card(True, now=lambda: NOW, find_session=Mock(side_effect=ValueError), fetch=reader)
        self.assertEqual(card["reason"], "calendar-unavailable")
        reader.assert_not_called()

    def test_bad_producer_statuses_and_clocks_fail_closed(self):
        for changes, reason in [
            ({"status":"withheld"}, "producer-not-live"), ({"status":"unverified-delayed"}, "producer-not-live"),
            ({"symbol":"QQQ"}, "unexpected-symbol-or-source"), ({"source_id":"rtd"}, "unexpected-symbol-or-source"),
            ({"current_interpretation":1}, "producer-not-live"), ({"chain_as_of":None}, "missing-or-invalid-clock"),
            ({"computed_at":float("nan")}, "missing-or-invalid-clock"), ({"receipt_time":True}, "missing-or-invalid-clock"),
            ({"receipt_time":10**400}, "missing-or-invalid-clock"),
            ({"chain_as_of":NOW.timestamp()-21}, "stale-snapshot"),
            ({"receipt_time":NOW.timestamp()-21}, "stale-snapshot"),
            ({"chain_as_of":OPEN.timestamp()-1}, "clock-outside-session"),
            ({"computed_at":NOW.timestamp()+1}, "clock-outside-session"),
            ({"computed_at":NOW.timestamp()-6}, "clock-outside-session"),
        ]:
            with self.subTest(changes=changes):
                card,_ = self.card(fixture(**changes))
                self.assertEqual((card["status"],card["reason"]),("unavailable",reason))

    def test_inclusive_threshold_and_receipt_not_serve_time(self):
        card,_ = self.card(fixture(chain_as_of=NOW.timestamp()-20))
        self.assertEqual(card["status"],"fresh-at-check")
        card,_ = self.card(fixture(),finished=NOW+timedelta(seconds=20))
        self.assertEqual(card["reason"],"stale-snapshot")

    def test_clock_regression_or_finishing_outside_window(self):
        for completed in (NOW-timedelta(seconds=1), OPEN+m.OPEN_WINDOW):
            card,_ = self.card(finished=completed)
            self.assertEqual(card["reason"],"check-clock-outside-window")

    def test_transport_fixed_origin_no_redirect_and_closes(self):
        with patch.object(m, "HTTPConnection") as factory:
            conn = factory.return_value
            response = conn.getresponse.return_value
            response.status = 302
            with self.assertRaises(ValueError):
                m.fetch_private()
            factory.assert_called_once_with("127.0.0.1",8769,timeout=1.5)
            conn.request.assert_called_once_with("GET","/api/private/state",headers={"Accept":"application/json"})
            response.read.assert_not_called()
            conn.close.assert_called_once_with()

    def test_copy_nothing_from_transport_errors(self):
        card = m.make_card(True, now=lambda:NOW, find_session=lambda _:
                           SimpleNamespace(opens=OPEN,closes=OPEN+timedelta(hours=6)),
                           fetch=Mock(side_effect=TimeoutError("sentinel-private")))
        self.assertEqual(card["reason"],"private-source-unavailable")
        self.assertNotIn("sentinel-private",json.dumps(card))

    def test_duplicate_malformed_empty_and_oversize_json_refused(self):
        for body in (b'{"a":1,"a":2}', b'{', b'', b'x'*(m.MAX_BYTES+1)):
            with self.subTest(bytes=len(body)), self.assertRaises(ValueError):
                m.decode(body)

    def test_cli_default_disabled_markdown_and_json(self):
        for args in ([],["--json"]):
            with contextlib.redirect_stdout(StringIO()) as out:
                m.main(args)
            self.assertIn("unavailable",out.getvalue())
            self.assertIn("disabled",out.getvalue())

    def test_pinned_calendar_open_and_thanksgiving(self):
        self.assertEqual(m.exchange_session(OPEN.astimezone(m.NY).date()).opens, OPEN)
        self.assertIsNone(m.exchange_session(datetime(2026,11,26).date()))


if __name__ == "__main__":
    unittest.main()
