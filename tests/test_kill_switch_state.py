"""The overall kill switch keeps its state across restarts, and an unknown state means stopped."""

from __future__ import annotations

import email
import json
import stat
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

from oracle import risk
from oracle.breaker_pending import BreakerEvent, PendingEvents
from oracle.breaker_store import BreakerStateUnavailable, BreakerStore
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


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -1e300])
def test_a_loss_that_is_not_a_number_is_refused(bad):
    store = FakeStore()
    with pytest.raises(ValueError):
        CircuitBreaker(store=store).record_outcome("GROWTH", pnl=bad)
    with pytest.raises(ValueError):
        CircuitBreaker(store=store).record_outcome("GROWTH", pnl=0.0, position_delta=1.0, price=0.0)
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
    monkeypatch.setattr(risk, "_GLOBAL_BREAKER", None)
    assert kill_switch.main(["status"]) == 0
    assert kill_switch.main(["on", "--by", "anik", "--reason", "test"]) == 0
    assert store.row.halted and store.row.changed_by == "anik"
    assert kill_switch.main(["status"]) == 1
    capsys.readouterr()
    assert kill_switch.main(["off", "--by", "anik", "--reason", "done"]) == 0
    assert json.loads(capsys.readouterr().out)["is_halted"] is False
    store.down = True
    assert kill_switch.main(["off", "--by", "anik", "--reason", "x"]) == 2
    assert kill_switch.main(["on", "--by", "anik", "--reason", "x"]) == 3
    assert "every GRID process" in capsys.readouterr().err
    store.pending = _full_disk()
    assert kill_switch.main(["on", "--by", "anik", "--reason", "x"]) == 2
    assert "GLOBAL STOP NOT CONFIRMED" in capsys.readouterr().err


def _full_disk() -> PendingEvents:
    """A folder that cannot be made, because its parent is a file."""
    return PendingEvents(Path(__file__) / "kill-switch")


def test_a_failed_stop_outlives_its_process_while_the_old_row_still_says_off(alerts, monkeypatch):
    store = FakeStore()
    store.write_down = True
    monkeypatch.setattr(risk, "_default_store", lambda: store)
    monkeypatch.setattr(risk, "_GLOBAL_BREAKER", None)
    assert kill_switch.main(["on", "--by", "anik", "--reason", "stop now"]) == 3
    assert store.row.halted is False

    other = CircuitBreaker(store=store)
    assert not _allowed(other) and other.is_halted
    with pytest.raises(BreakerStateUnavailable):
        other.reset_kill_switch("go", by="anik")

    store.write_down = False
    restarted = CircuitBreaker(store=store)
    assert not _allowed(restarted) and store.row.halt_reason == "stop now"
    assert store.pending.load() == []
    assert CircuitBreaker(store=store).is_halted, "it stays on until someone turns it off"
    restarted.reset_kill_switch("fixed", by="anik")
    assert store.row.halted is False


def test_a_failed_loss_is_counted_once_and_a_reset_waits_for_it(alerts):
    store = FakeStore()
    store.write_down = True
    with pytest.raises(BreakerStateUnavailable):
        CircuitBreaker(store=store).record_outcome("GROWTH", pnl=-10.0)
    waiting = store.pending.load()
    store.write_down = False
    with pytest.raises(BreakerStateUnavailable, match="only saved now"):
        CircuitBreaker(store=store).reset_kill_switch("not seen yet", by="anik")
    assert store.row.halted
    CircuitBreaker(store=store).reset_kill_switch("checked", by="anik")
    assert (store.row.daily_pnl, store.row.halted) == (-10.0, False)

    store.pending.save(waiting[0])  # the file outlived its commit
    assert CircuitBreaker(store=store).get_status()["daily_pnl"] == -10.0


def test_a_stop_that_reached_nothing_holds_in_its_process_until_saved(alerts):
    store = FakeStore(down=True)
    disk, store.pending = store.pending, _full_disk()
    breaker = CircuitBreaker(store=store)
    with pytest.raises(risk.StopNotConfirmed):
        breaker.activate_kill_switch("stop now")
    store.pending, store.down = disk, False
    assert breaker.is_halted and store.row.halt_reason == "stop now"
    assert [a[0] for a in alerts] == ["Kill switch: global stop NOT confirmed"]


@pytest.mark.parametrize("content", ["", "{}", '{"kind": "reset", "reason": "", "by": ""}', "[1]"])
def test_a_file_that_makes_no_sense_stops_and_blocks_a_reset(alerts, content):
    store = FakeStore()
    (store.pending.folder / "x.json").write_text(content)
    breaker = CircuitBreaker(store=store)
    assert not _allowed(breaker)
    with pytest.raises(BreakerStateUnavailable, match="x.json"):
        breaker.reset_kill_switch("go")


@pytest.mark.parametrize("change", [
    {"pnl": float("nan")}, {"at": "2026-12-29T10:00:00"}, {"at": "soon"}, {"kind": "reset"}, {"reason": 1},
    {"id": "11111111-1111-1111-1111-111111111111"},
])
def test_a_waiting_event_with_a_bad_field_stops(alerts, change):
    store = FakeStore()
    event = BreakerEvent("stop", "r", "b")
    store.pending.save(event)
    path = store.pending.folder / f"{event.id}.json"
    path.write_text(json.dumps({**json.loads(path.read_text()), **change}))
    assert not _allowed(CircuitBreaker(store=store)) and not store.row.halted and path.exists()


def test_a_folder_that_is_gone_stops_until_a_reset_makes_it_again(alerts):
    store = FakeStore()
    store.row.folder_ready = False  # the very first check makes it
    store.pending.folder.rmdir()
    assert _allowed(CircuitBreaker(store=store)) and store.row.folder_ready
    assert stat.S_IMODE(store.pending.folder.stat().st_mode) == 0o700

    store.pending.folder.rmdir()
    breaker = CircuitBreaker(store=store)
    assert not _allowed(breaker) and "is gone" in breaker.get_status()["halt_reason"]
    breaker.reset_kill_switch("checked, nothing was lost", by="anik")
    assert _allowed(CircuitBreaker(store=store))


@pytest.mark.parametrize("spoil", ["open to others", "a link"])
def test_a_folder_that_others_could_change_is_not_trusted(alerts, spoil, tmp_path):
    store = FakeStore()
    if spoil == "a link":
        store.pending.folder.rmdir()
        store.pending.folder.symlink_to(tmp_path)
    else:
        store.pending.folder.chmod(0o770)
    assert not _allowed(CircuitBreaker(store=store))


_SAVE_WHILE_LOCKED = """
import sys, time
from oracle.breaker_pending import BreakerEvent, PendingEvents
pending = PendingEvents(sys.argv[1])
with pending.locked():
    print("locked", flush=True)
    time.sleep(0.7)
    pending.save(BreakerEvent("stop", "from another process", "other"))
"""


@pytest.mark.parametrize("action", ["check", "reset"])
def test_a_stop_another_process_is_saving_is_not_missed(alerts, action):
    store = FakeStore()
    other = subprocess.Popen(
        [sys.executable, "-c", _SAVE_WHILE_LOCKED, str(store.pending.folder)],
        cwd=Path(__file__).resolve().parents[1], stdout=subprocess.PIPE, text=True,
    )
    assert other.stdout.readline() == "locked\n"
    breaker = CircuitBreaker(store=store)
    if action == "check":
        assert not _allowed(breaker)
    else:
        with pytest.raises(BreakerStateUnavailable, match="from another process"):
            breaker.reset_kill_switch("go", by="anik")
    assert other.wait(10) == 0 and store.row.halted


def test_a_lock_that_is_never_freed_blocks_a_check_but_not_a_stop(alerts, monkeypatch):
    store = FakeStore()
    free = store.pending.locked
    with free():
        monkeypatch.setattr(store.pending, "locked", lambda: free(0.05))
        assert not _allowed(CircuitBreaker(store=store)) and CircuitBreaker(store=store).is_halted
        with pytest.raises(BreakerStateUnavailable, match="lock"):
            CircuitBreaker(store=store).reset_kill_switch("go")
        CircuitBreaker(store=store).activate_kill_switch("stop now")
    assert store.row.halt_reason == "stop now"


def test_one_outage_sends_one_alert_for_all_processes(alerts):
    store = FakeStore(down=True)
    assert all(CircuitBreaker(store=store).is_halted for _ in range(3))
    assert len(alerts) == 1
    store.down = False
    assert _allowed(CircuitBreaker(store=store))
    store.down = True
    assert CircuitBreaker(store=store).is_halted
    assert len(alerts) == 2


def test_a_database_error_is_named_without_its_text(tmp_path):
    from sqlalchemy.exc import OperationalError

    class Refused(Exception):
        sqlstate = "57014"

    def engine():
        raise OperationalError("SELECT secret_column", {"p": "hunter2"}, Refused("host db.internal"))

    with pytest.raises(BreakerStateUnavailable) as failed:
        BreakerStore(engine, PendingEvents(tmp_path)).read()
    assert str(failed.value) == "OperationalError (SQLSTATE 57014)"
