"""The overall kill switch keeps its state across restarts, and an unknown state means stopped."""

from __future__ import annotations

import email
import json
from datetime import date

import pytest

from oracle import risk
from oracle.breaker_store import BreakerStateUnavailable
from oracle.risk import CircuitBreaker
from scripts import kill_switch
from tests.kill_switch_fakes import FakeStore


@pytest.fixture
def alerts(monkeypatch) -> list[tuple[str, str, str]]:
    sent: list[tuple[str, str, str]] = []
    monkeypatch.setattr("alerts.email.send_alert", lambda *a: sent.append(a) or True)
    return sent


def _allowed(breaker: CircuitBreaker) -> bool:
    return breaker.check_recommendation("GROWTH", 0.8, "BUY", position_size=100.0).passed


def test_stop_and_reset_both_survive_a_restart_and_reach_other_processes(alerts):
    store = FakeStore()
    first, second = CircuitBreaker(store=store), CircuitBreaker(store=store)
    assert _allowed(second)

    first.activate_kill_switch("bad fills", by="anik")
    assert not _allowed(second)
    restarted = CircuitBreaker(store=store)
    assert restarted.is_halted and not _allowed(restarted)
    assert restarted.get_status()["halt_reason"] == "bad fills"
    assert restarted.get_status()["in_cooldown"] is True

    second.reset_kill_switch("fixed", by="anik")
    assert not first.is_halted and not CircuitBreaker(store=store).is_halted
    assert not _allowed(first), "the cooldown still runs after a reset"
    assert [a[0] for a in alerts] == ["Kill switch ON", "Kill switch OFF"]


def test_unreadable_state_is_stopped_alerts_once_and_recovers(alerts):
    store = FakeStore(down=True)
    breaker = CircuitBreaker(store=store)
    assert breaker.is_halted and not _allowed(breaker) and not _allowed(breaker)
    assert breaker.get_status()["state_readable"] is False
    assert breaker.check_recommendation("GROWTH", 0.8, "HOLD").passed, "HOLD adds no exposure"
    assert len(alerts) == 1

    store.down = False
    assert _allowed(breaker)
    store.down = True
    assert not _allowed(breaker)
    assert len(alerts) == 2


def test_a_stop_that_was_not_saved_holds_here_and_is_saved_later(alerts):
    store = FakeStore(down=True)
    breaker = CircuitBreaker(store=store)
    with pytest.raises(BreakerStateUnavailable):
        breaker.activate_kill_switch("stop now")
    assert breaker.is_halted

    store.down = False
    assert breaker.is_halted
    assert store.row.halted and store.row.halt_reason == "stop now"


def test_a_loss_that_was_not_saved_stops_trading(alerts):
    store = FakeStore(down=True)
    breaker = CircuitBreaker(store=store)
    with pytest.raises(BreakerStateUnavailable):
        breaker.record_outcome("GROWTH", pnl=-10.0)
    store.down = False
    assert not _allowed(breaker) and store.row.halted


def test_losses_add_up_over_restarts_and_each_limit_alerts_once(alerts):
    store = FakeStore()
    for _ in range(4):
        CircuitBreaker(store=store).record_outcome("GROWTH", pnl=-3_000.0)
    assert store.row.halted and store.row.daily_pnl == -12_000.0
    assert [a[0] for a in alerts] == ["Daily loss limit reached", "Kill switch ON"]


def test_the_daily_limit_ends_with_the_day_but_a_halt_does_not(alerts, monkeypatch):
    store = FakeStore()
    monkeypatch.setattr(risk, "_trading_day", lambda: date(2026, 12, 28))
    CircuitBreaker(store=store).record_outcome("GROWTH", pnl=-6_000.0)
    assert not _allowed(CircuitBreaker(store=store))
    monkeypatch.setattr(risk, "_trading_day", lambda: date(2026, 12, 29))
    assert _allowed(CircuitBreaker(store=store))

    CircuitBreaker(store=store).record_outcome("GROWTH", pnl=-15_000.0)
    monkeypatch.setattr(risk, "_trading_day", lambda: date(2026, 12, 30))
    assert CircuitBreaker(store=store).is_halted


@pytest.mark.parametrize("bad", [float("nan"), float("inf")])
def test_a_loss_that_is_not_a_number_is_refused(bad):
    store = FakeStore()
    with pytest.raises(ValueError):
        CircuitBreaker(store=store).record_outcome("GROWTH", pnl=bad)
    assert store.row.daily_pnl == 0.0


def test_closed_positions_do_not_use_up_slots(alerts):
    store = FakeStore()
    breaker = CircuitBreaker(store=store)
    for i in range(12):
        breaker.record_outcome(f"R{i}", pnl=0.0, position_delta=5.0, price=1.0)
        breaker.record_outcome(f"R{i}", pnl=0.0, position_delta=-5.0, price=1.0)
    assert _allowed(breaker)


def test_the_alert_reaches_the_mail_relay(monkeypatch):
    """The real e-mail path, up to the SMTP call."""
    from alerts import email as mail

    sent = []

    class Relay:
        def __init__(self, *a, **k): ...
        def sendmail(self, sender, to, message):
            sent.append(message)
            return {}
        def quit(self): ...

    settings = type("S", (), dict(
        ALERT_EMAIL_ENABLED=True, ALERT_EMAIL_FROM="from@example.com", ALERT_EMAIL_TO="to@example.com",
        ALERT_SMTP_HOST="localhost", ALERT_SMTP_PORT=25, ALERT_SMTP_USE_TLS=False,
        ALERT_SMTP_USER="", ALERT_SMTP_PASSWORD="",
    ))
    monkeypatch.setattr(mail, "_get_settings", lambda: settings)
    monkeypatch.setattr(mail.smtplib, "SMTP", Relay)
    CircuitBreaker(store=FakeStore()).record_outcome("GROWTH", pnl=-15_000.0)
    mail._drain_pending_sends(10)

    message = email.message_from_string(sent[0])
    assert message["Subject"] == "[GRID CRITICAL] Kill switch ON"
    assert "below kill threshold" in message.get_payload()[0].get_payload(decode=True).decode()


def test_a_failing_alert_does_not_undo_the_stop(monkeypatch):
    def boom(*a):
        raise RuntimeError("mail is down")

    monkeypatch.setattr("alerts.email.send_alert", boom)
    store = FakeStore()
    CircuitBreaker(store=store).activate_kill_switch("stop")
    assert store.row.halted


def test_command_turns_it_on_and_off_and_reports_a_failed_save(alerts, monkeypatch, capsys):
    store = FakeStore()
    monkeypatch.setattr(risk, "_default_store", lambda: store)
    assert kill_switch.main(["status"]) == 0
    assert kill_switch.main(["on", "--by", "anik", "--reason", "test"]) == 0
    assert store.row.halted and store.row.changed_by == "anik"
    assert kill_switch.main(["status"]) == 1
    capsys.readouterr()
    assert kill_switch.main(["off", "--by", "anik", "--reason", "done"]) == 0
    assert json.loads(capsys.readouterr().out)["is_halted"] is False
    store.down = True
    assert kill_switch.main(["on", "--by", "anik", "--reason", "x"]) == 2
