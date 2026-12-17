"""Offline fixture and exact Hermes caller coverage; no DB or provider."""
import ast
from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock
import threading

from oracle.forward_receipt import duplicate_forecast_count, make_forward_receipt

NOW = datetime(2026, 11, 30, 15, 5, tzinfo=timezone.utc)


class ForwardReceiptTests(unittest.TestCase):
    def test_distinguishes_available_output_and_abstention(self):
        for response, stage in [
            ({"status": "completed", "tickers_with_forecast": ["SPY", "QQQ"],
              "distinct_positions_written": 2}, "full-cohort-forecast"),
            ({"status": "completed", "tickers_with_forecast": ["SPY"],
              "duplicate_forecasts": 1, "distinct_positions_written": 0},
             "partial-cohort-forecast"),
            ({"status": "all_abstained"}, "explicit-abstention"),
            ({"status": "completed"}, "unverified"),
        ]:
            with self.subTest(stage=stage):
                self.assertEqual(make_forward_receipt(NOW, response)["stage"], stage)

    def test_no_result_stage_has_explicit_evidence(self):
        for evidence, stage in [
            ({"guard_evaluated": 0}, "no-candidate-entered-guard"),
            ({"guard_evaluated": 5}, "guard-evaluated-no-record"),
            ({"guard_evaluated": 5, "rejected": 4}, "store-rejected"),
            ({"failed_tickers": 1}, "ticker-worker-failed"),
            ({}, "no-candidate-stage-unverified"),
        ]:
            with self.subTest(evidence=evidence):
                self.assertEqual(make_forward_receipt(
                    NOW, {"status": "no_result", **evidence})["stage"], stage)

    def test_deferred_capture_and_failed_are_distinct(self):
        for status, reason, stage in [
            ("deferred", "forward_pass_in_flight", "admission-deferred"),
            ("deferred", "options_writer_policy", "writer-policy-deferred"),
            ("abstained", "no_fresh_cohort_capture", "no-qualified-capture"),
            ("failed", "timeout_or_worker_failure", "worker-failed"),
        ]:
            value = make_forward_receipt(NOW, {"status": status, "reason": reason})
            self.assertEqual(value["stage"], stage)
            self.assertEqual(value["session_et"], "2026-11-30")

    def test_not_a_forecast_serializer_and_invalid_remains_unknown(self):
        value = make_forward_receipt(NOW, {
            "status": "secret", "reason": "secret", "top_predictions": ["secret"],
            "leaderboard": {"secret": 17}, "distinct_positions_written": True,
            "guard_evaluated": 1000001, "duplicate_forecasts": -1,
            "captured_tickers": ["SPY", "SPY"], "tickers_abstained": ["secret"],
        })
        self.assertNotIn("secret", json.dumps(value))
        self.assertEqual(value["status"], "unknown")
        self.assertTrue(all(x is None for x in value["coverage"].values()))
        self.assertTrue(all(x is None for x in value["counts"].values()))
        with self.assertRaises(ValueError):
            make_forward_receipt(NOW.replace(tzinfo=None), {})

    def test_duplicate_abstention_is_not_duplicate_forecast(self):
        detail = {"tickers": {"SPY": {"duplicate_forecasts": 2, "duplicate_abstentions": 9},
                              "QQQ": {"duplicate_forecasts": 0, "duplicate_abstentions": 3}}}
        self.assertEqual(duplicate_forecast_count(detail, ["SPY", "QQQ"]), 2)
        self.assertIsNone(duplicate_forecast_count(None, ["SPY"]))
        self.assertIsNone(duplicate_forecast_count(
            {"tickers": {"SPY": {"duplicate_forecasts": True}}}, ["SPY"]))

    def test_duplicate_forecast_count_requires_every_captured_row_and_key(self):
        cohort = ["SPY", "QQQ"]
        both = {"tickers": {"SPY": {"duplicate_forecasts": 2}, "QQQ": {"duplicate_forecasts": 3}}}
        self.assertEqual(duplicate_forecast_count(both, cohort), 5)
        absent_row = {"tickers": {"SPY": {"duplicate_forecasts": 2}}}
        self.assertIsNone(duplicate_forecast_count(absent_row, cohort))
        absent_key = {"tickers": {"SPY": {"duplicate_forecasts": 2},
                                  "QQQ": {"duplicate_abstentions": 3}}}
        self.assertIsNone(duplicate_forecast_count(absent_key, cohort))
        zero = {"tickers": {"SPY": {"duplicate_forecasts": 0}, "QQQ": {"duplicate_forecasts": 0}}}
        self.assertEqual(duplicate_forecast_count(zero, cohort), 0)
        self.assertIsNotNone(duplicate_forecast_count(zero, cohort))

    def test_hermes_receipt_is_once_from_existing_dispatch(self):
        src = Path(__file__).resolve().parents[1] / "scripts" / "hermes_operator.py"
        node = next(n for n in ast.parse(src.read_text()).body
                    if isinstance(n, ast.FunctionDef) and n.name == "_run_oracle_forward_step")
        for market, dry, timed_out, expected, count in [
            (False, False, False, None, 0),
            (True, True, False, None, 0),
            (True, False, True, "worker-failed", 1),
            (True, False, False, "no-candidate-entered-guard", 1),
        ]:
            with self.subTest(market=market, dry=dry, timed_out=timed_out):
                logger = Mock()
                run = Mock(return_value=(None, False) if timed_out else (
                    {"status": "no_result", "guard_evaluated": 0}, True))
                alert = Mock()
                env = dict(Any=object, OperatorState=object, log=logger, timezone=timezone,
                           datetime=SimpleNamespace(now=lambda *_: NOW), threading=threading,
                           time=SimpleNamespace(monotonic=lambda: 0),
                           _oracle_forward_regular_session=lambda _: market,
                           _oracle_forward_next_gap=lambda _: 3600, _oracle_forward_alert=alert,
                           _run_with_timeout=run, ORACLE_FORWARD_TIMEOUT_SECONDS=180,
                           ORACLE_CYCLE_CLEANUP_RESERVE_SECONDS=10)
                code = compile(ast.Module(body=[node], type_ignores=[]), str(src), "exec")
                exec(code, env)
                state = SimpleNamespace(last_oracle_cycle=None, cooldowns=Mock())
                env[node.name](None, state, dry, {}, 400)
                self.assertEqual(run.call_count, count)
                self.assertEqual(logger.info.call_count, count)
                self.assertEqual(alert.call_count, count)
                if count:
                    value = json.loads(logger.info.call_args.kwargs["receipt"])
                    self.assertEqual(value["stage"], expected)


if __name__ == "__main__":
    unittest.main()
