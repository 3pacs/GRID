"""Decision-time read receipt for the GEX-levels v1 paper log's pre-open.

Pins (2026-12-11):

* ``scripts/run_gex_levels_read_receipt.py`` opens a bracket only on a weekday
  between 08:30:00 and 08:44:30 New York, and otherwise touches nothing;
* a receipt is LINKED only when one pre-open record was written inside the
  bracket, its own start time is inside the bracket, the record shows that the
  pinned engine produced a measured reference, the reference row's version is
  the same in both snapshots, and exactly one batch shares that version's
  transaction; every other sequence gets its own status and the label unknown;
* a pre-open that stopped before the reference (a stale chain, an engine that
  had no spot) is never linked, however well the row and batch match; an
  exclusion after the reference (``ref_mismatch``) does not undo the read;
* a session's label holds only while the receipt's line is the pre-open line
  the trial itself uses for that session (the last one for the date), and only
  while the whole paper log verifies as the pinned store verifies it (the
  registration's hash on the first record, each record carrying the hash of the
  line before it): a change anywhere in the log takes every label away;
* the label is the linked batch's writer: ``options_closing`` is near-close,
  anything else is other; nothing is inferred from a date or a schedule;
* the trial's note's two worked examples come out as the note says;
* from a pre-open line only ``session_date``, ``run_at``, ``chain.snap_date``,
  ``code_sha``, the exclusion fields and one yes/no are kept, never a level,
  price or outcome; the SQL selects no price or chain value;
* the receipts file is an append-only hash chain that refuses to grow once
  broken, and it is never inside the trial's log directory;
* the unit and timer templates are what the install note says.

Offline: the database is a stand-in (the real-PostgreSQL behaviour of ``xmin``
is in ``tests/test_gex_levels_read_receipt_pg.py``); every file is under tmp_path.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from scripts import run_gex_levels_read_receipt as rr
from tests.test_options_dedicated_timer import SYSTEMD, _seconds, _unit

NY = ZoneInfo("America/New_York")
SESSION = date(2026, 12, 14)        # a Monday
CHAIN_DAY = "2026-12-11"            # the previous session
SATURDAY = date(2026, 12, 12)
B7 = "0b7b7b7b-0000-4000-8000-0000000000b7"
A3 = "0a3a3a3a-0000-4000-8000-0000000000a3"
B9 = "0b9b9b9b-0000-4000-8000-0000000000b9"


def _ny(day: date, hour: int, minute: int, second: int = 0, micro: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, second, micro, tzinfo=NY).astimezone(timezone.utc)


def _batch(batch_id: str, source: str, ordinal: int = 3) -> dict[str, Any]:
    return {"capture_batch_id": batch_id, "capture_source": source, "spot_provider": "schwab",
            "capture_ordinal": ordinal, "capture_completed_at": "2026-12-11T20:54:03.500000+00:00"}


def _row(xid: str, batches: list[dict[str, Any]], *, named: str | None = "same", has_spot: bool = True,
         ctid: str = "(12,3)", created_at: str = "2026-12-11T20:54:03.499000+00:00") -> dict[str, Any]:
    if named == "same":
        named = batches[0]["capture_batch_id"] if batches else None
    return {"signal_date": CHAIN_DAY, "xid": xid, "ctid": ctid, "created_at": created_at,
            "has_spot": has_spot, "named_batch": named, "batches": batches}


PINNED = "07e1fc162e9f1cf9e28eaa104ac7f461a90a75dd"
# The pinned adapter's two result shapes (engine_adapter.LevelsResult minus ``raw``), with values a
# receipt must never copy.
ENGINE_OK = {"available": True, "unavailable_reason": None, "spot": 123.45, "spot_source": "SOURCE-TEXT",
             "gamma_flip": 999.9, "gamma_flip_crossings": 1, "engine_put_wall": 555.5, "engine_call_wall": 777.7,
             "gex_aggregate": 4242.42, "gex_normalized": 0.4242, "regime": "SECRET"}
ENGINE_DOWN = {"available": False, "unavailable_reason": "no measured spot price for SPY", "spot": None,
               "spot_source": None, "gamma_flip": None, "gamma_flip_crossings": None, "engine_put_wall": None,
               "engine_call_wall": None, "gex_aggregate": None, "gex_normalized": None, "regime": None}
_UNSET: Any = object()


def _preopen_record(*, run_at: datetime, session: date = SESSION, chain_day: str | None = CHAIN_DAY,
                    exit: str | None = None, engine: Any = _UNSET, **over: Any) -> dict[str, Any]:
    """A pre-open record as the pinned release writes it at each of its exits (preopen.run_preopen)."""
    before_chain = exit in ("market_closed", "late_preopen", "no_chain") or chain_day is None
    if engine is _UNSET:
        engine = None if before_chain or exit == "stale_chain" else (
            ENGINE_DOWN if exit == "engine_unavailable" else ENGINE_OK)
    done = exit is None and not before_chain
    record = {"chain": None if before_chain else {"created_at": "2026-12-11T20:54:03+00:00", "snap_date": chain_day},
              "code_sha": PINNED, "engine": engine, "excluded": exit is not None, "exclusion_reason": exit,
              "kind": "preopen", "levels": {"real": {"gamma_flip": 999.9}} if done else None,
              "p0": {"price": 678.9} if exit in (None, "ref_mismatch") and not before_chain else None,
              "ref_mismatch_pct": 0.0011 if exit in (None, "ref_mismatch") and not before_chain else None,
              "run_at": run_at.isoformat(), "session_date": session.isoformat(),
              "vix_prev_close": {"price": 17.7} if exit in (None, "ref_mismatch") and not before_chain else None}
    record.update(over)
    return record


def _preopen_line(**how: Any) -> bytes:
    return (json.dumps(_preopen_record(**how), sort_keys=True) + "\n").encode()


def _append(log: Path, record: dict[str, Any]) -> bytes:
    """Append ``record`` the way the pinned store does (storage.PaperLogStore.append); returns the line."""
    last = None
    if log.exists():
        for raw in log.read_bytes().split(b"\n"):
            last = raw.rstrip(b"\r") or last
    record = dict(record, prev_sha256=None if last is None else hashlib.sha256(last).hexdigest())
    if last is None:
        record["prereg_sha256"] = rr.PINNED_PREREG_SHA256
    line = json.dumps(record, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    with open(log, "ab") as stream:
        stream.write(line)
    return line


class _World:
    """A scripted morning: a clock, a paper log, and what the database shows at each snapshot."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, start: datetime) -> None:
        self.now = start
        self.log = tmp_path / "gex_levels_v1" / "gex_levels_v1.jsonl"
        self.log.parent.mkdir()
        _append(self.log, {"kind": "postclose", "session_date": "2026-12-11", "reaches": {"x": 1}})
        self.receipts = tmp_path / "gex_levels_v1_read_receipts" / "read_receipts.jsonl"
        self.snapshots: list[Any] = []
        self.snapshot_calls: list[tuple[datetime, date]] = []
        self.events: dict[int, list[Any]] = {}        # sleep count -> callables run when that sleep ends
        self.at_snapshot: dict[int, list[Any]] = {}   # snapshot number (1-based) -> callables run during it
        self.sleeps = 0
        monkeypatch.setenv("GRID_GEX_LEVELS_LOG", str(self.log))
        monkeypatch.setenv("GRID_GEX_LEVELS_READ_RECEIPTS", str(self.receipts))

    def clock(self) -> datetime:
        self.now += timedelta(milliseconds=10)
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps += 1
        self.now += timedelta(seconds=seconds)
        for event in self.events.pop(self.sleeps, []):
            event()

    def snapshot(self, since: date) -> dict[str, dict[str, Any]]:
        self.snapshot_calls.append((self.now, since))
        for event in self.at_snapshot.pop(len(self.snapshot_calls), []):
            event()
        shown = self.snapshots[len(self.snapshot_calls) - 1]
        if isinstance(shown, Exception):
            raise shown
        return shown

    def preopen_runs(self, **over: Any) -> None:
        """The pre-open starts now and its record lands in the log."""
        _append(self.log, _preopen_record(run_at=over.pop("run_at", self.now), **over))

    def run(self, capsys: pytest.CaptureFixture[str]) -> tuple[int, dict[str, Any], list[dict[str, Any]]]:
        code = rr.main([], now=self.clock, sleep=self.sleep, snapshot=self.snapshot)
        out = [line for line in capsys.readouterr().out.splitlines() if line.startswith("GEX_LEVELS_READ_RECEIPT ")]
        assert len(out) == 1
        report = json.loads(out[0].split(" ", 1)[1])
        return code, report, rr.read_receipts(self.receipts) if self.receipts.exists() else []


@pytest.fixture
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _World:
    return _World(tmp_path, monkeypatch, start=_ny(SESSION, 8, 43))


def _morning(world: _World, before: Any, after: Any, *, at_sleep: int = 120, **preopen: Any) -> None:
    world.snapshots = [before, after]
    world.events[at_sleep] = [lambda: world.preopen_runs(**preopen)]


# ── the window ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize("moment, expected", [
    (_ny(SESSION, 8, 30), None),
    (_ny(SESSION, 8, 44, 29), None),
    (_ny(SESSION, 8, 29, 59), "outside the opening window"),
    (_ny(SESSION, 8, 44, 30), "outside the opening window"),
    (_ny(SESSION, 8, 45), "outside the opening window"),
    (_ny(SESSION, 15, 54), "outside the opening window"),
    (_ny(SATURDAY, 8, 43), "not a weekday in New York"),
])
def test_a_bracket_opens_only_on_a_weekday_before_the_preopen_starts(moment: datetime, expected: str | None) -> None:
    why = rr.refusal(moment)
    assert why is None if expected is None else (why or "").startswith(expected)


def test_the_window_shuts_before_the_cron_lines_start_time() -> None:
    # The trial's cron line: minute 45 of New York hour 08. The bracket must be open before that.
    assert rr.OPENS_UNTIL < datetime(2026, 1, 1, 8, 45).time() < rr.WAITS_UNTIL


def test_outside_the_window_nothing_is_read_or_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                       capsys: pytest.CaptureFixture[str]) -> None:
    world = _World(tmp_path, monkeypatch, start=_ny(SESSION, 1, 7))
    before = world.log.read_bytes()
    code, report, receipts = world.run(capsys)
    assert code == 0 and report["status"] == "REFUSED" and report["reason"].startswith("outside the opening window")
    assert world.snapshot_calls == [] and receipts == [] and not world.receipts.parent.exists()
    assert world.log.read_bytes() == before


def test_a_missing_paper_log_is_a_refusal(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    world.log.unlink()
    code, report, receipts = world.run(capsys)
    assert (code, report["status"], receipts) == (0, "REFUSED", []) and world.snapshot_calls == []


def test_a_slow_first_snapshot_cannot_open_a_late_bracket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                          capsys: pytest.CaptureFixture[str]) -> None:
    world = _World(tmp_path, monkeypatch, start=_ny(SESSION, 8, 44, 20))
    world.snapshots = [{CHAIN_DAY: _row("900", [_batch(B7, "options_closing")])}]
    world.at_snapshot[1] = [lambda: setattr(world, "now", world.now + timedelta(seconds=30))]
    code, report, receipts = world.run(capsys)
    assert code == 0 and report["status"] == "REFUSED" and "before the pre-open's start" in report["reason"]
    assert receipts == [] and len(world.snapshot_calls) == 1


# ── the two worked examples of the trial's note ─────────────────────────────

def test_the_notes_positive_receipt_is_near_close(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    code, report, receipts = world.run(capsys)
    assert code == 0 and report == {"status": "LINKED", "input": "near_close", "session_date": SESSION.isoformat(),
                                    "reason": report["reason"]}
    receipt, = receipts
    assert receipt["row"]["xid"] == receipt["row_at_close"]["xid"] == "900"
    assert [b["capture_batch_id"] for b in receipt["batches"]] == [B7]
    assert receipt["preopen"]["chain_snap_date"] == CHAIN_DAY and rr.label(receipt) == "near_close"
    opened, closed = (datetime.fromisoformat(receipt["bracket"][k]) for k in ("opened_at", "closed_at"))
    assert opened <= datetime.fromisoformat(receipt["preopen"]["run_at"]) <= closed


def test_the_same_row_from_another_writer_is_other(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(A3, "smart_scheduler")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    _code, report, _receipts = world.run(capsys)
    assert (report["status"], report["input"]) == ("LINKED", "other")


def test_the_notes_same_spot_overwrite_is_unknown(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    # A3 wrote the row the pre-open read; B9 wrote the same row afterwards. The spot is the same, the version is not.
    read = _row("900", [_batch(A3, "smart_scheduler")])
    later = _row("977", [_batch(B9, "options_closing", 9)], ctid="(12,4)")
    _morning(world, {CHAIN_DAY: read}, {CHAIN_DAY: later})
    _code, report, (receipt,) = world.run(capsys)
    assert (report["status"], report["input"]) == ("CHANGED", "unknown")
    assert (receipt["row"]["xid"], receipt["row_at_close"]["xid"]) == ("900", "977")


def test_what_the_row_holds_at_reporting_does_not_enter_into_it(world: _World,
                                                                capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    world.run(capsys)
    # Only the receipts file and the paper log are consulted for the label: no database, no clock.
    assert rr.session_labels(world.receipts, world.log) == {SESSION.isoformat(): "near_close"}


# ── every other sequence is unknown ─────────────────────────────────────────

@pytest.mark.parametrize("name, before, after, status", [
    ("the row is rewritten with identical values (a new version all the same)",
     _row("900", [_batch(B7, "options_closing")]), _row("901", [_batch(B7, "options_closing")]), "CHANGED"),
    ("the row appears only after the bracket opened", None, _row("900", [_batch(B7, "options_closing")]), "CHANGED"),
    ("no batch shares the row version's transaction (a repair or a spot update wrote it)",
     _row("950", [], named=B7), _row("950", [], named=B7), "NO_BATCH"),
    ("two batches share the transaction",
     _row("900", [_batch(B7, "options_closing"), _batch(B9, "smart_scheduler", 4)], named=B7),
     _row("900", [_batch(B7, "options_closing"), _batch(B9, "smart_scheduler", 4)], named=B7), "AMBIGUOUS_BATCH"),
    ("the row names a different batch from the one sharing its transaction",
     _row("900", [_batch(B7, "options_closing")], named=A3), _row("900", [_batch(B7, "options_closing")], named=A3),
     "INCONSISTENT"),
    ("the row has no spot, so the pinned engine looked elsewhere",
     _row("900", [_batch(B7, "options_closing")], has_spot=False),
     _row("900", [_batch(B7, "options_closing")], has_spot=False), "ROW_HAS_NO_SPOT"),
    ("there is no row for the chain's day", None, None, "NO_ROW"),
])
def test_a_sequence_that_does_not_prove_the_read_is_unknown(world: _World, capsys: pytest.CaptureFixture[str],
                                                            name: str, before: Any, after: Any, status: str) -> None:
    _morning(world, {CHAIN_DAY: before} if before else {}, {CHAIN_DAY: after} if after else {})
    code, report, (receipt,) = world.run(capsys)
    assert (code, report["status"], report["input"]) == (0, status, "unknown"), name
    assert rr.label(receipt) == "unknown"


def test_a_row_that_names_no_batch_is_still_linked_by_its_transaction(world: _World,
                                                                     capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")], named=None)
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    _code, report, _receipts = world.run(capsys)
    assert (report["status"], report["input"]) == ("LINKED", "near_close")


def test_no_preopen_record_by_the_deadline(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    world.snapshots = [{CHAIN_DAY: row}, {CHAIN_DAY: row}]
    code, report, (receipt,) = world.run(capsys)
    assert (code, report["status"], report["input"]) == (0, "NO_PREOPEN_RECORD", "unknown")
    assert receipt["preopen"] is None and world.now >= _ny(SESSION, 8, 55)


def test_a_preopen_that_selected_no_chain_read_no_reference_row(world: _World,
                                                                capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)}, chain_day=None)
    _code, report, _receipts = world.run(capsys)
    assert (report["status"], report["input"]) == ("NO_REFERENCE_ROW", "unknown")


@pytest.mark.parametrize("name, preopen, reason", [
    ("a record for another session", {"session": date(2026, 12, 11)}, "another session"),
    ("a record whose own start time is before the bracket opened", {"run_at": _ny(SESSION, 8, 42, 59)},
     "not inside the bracket"),
    ("a record whose own start time is after the bracket closed", {"run_at": _ny(SESSION, 8, 50)},
     "not inside the bracket"),
])
def test_a_record_outside_the_bracket_links_nothing(world: _World, capsys: pytest.CaptureFixture[str],
                                                    name: str, preopen: dict[str, Any], reason: str) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)}, **preopen)
    _code, report, _receipts = world.run(capsys)
    assert (report["status"], report["input"]) == ("NOT_BRACKETED", "unknown") and reason in report["reason"], name


def test_two_preopen_records_in_one_bracket_link_nothing(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    world.snapshots = [{CHAIN_DAY: row}, {CHAIN_DAY: row}]
    world.events[120] = [world.preopen_runs, world.preopen_runs]
    _code, report, _receipts = world.run(capsys)
    assert (report["status"], report["input"]) == ("NOT_BRACKETED", "unknown") and "2 pre-open records" in report["reason"]


def test_a_record_that_lands_while_the_bracket_is_closing_voids_it(world: _World,
                                                                  capsys: pytest.CaptureFixture[str]) -> None:
    # The first record is seen; a second arrives during snapshot 2, from a run that may have read after it.
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    world.at_snapshot[2] = [world.preopen_runs]
    _code, report, (receipt,) = world.run(capsys)
    assert (report["status"], report["input"]) == ("NOT_BRACKETED", "unknown")
    assert "while the bracket was closing" in report["reason"] and receipt["batches"] == []


def test_a_late_record_cannot_be_linked_after_the_deadline(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    # Nothing by 08:55; the record lands during snapshot 2 with a start time inside the bracket.
    row = _row("900", [_batch(B7, "options_closing")])
    world.snapshots = [{CHAIN_DAY: row}, {CHAIN_DAY: row}]
    world.at_snapshot[2] = [lambda: world.preopen_runs(run_at=_ny(SESSION, 8, 45))]
    _code, report, _receipts = world.run(capsys)
    assert (report["status"], report["input"]) == ("NOT_BRACKETED", "unknown")


def test_an_unreadable_new_line_links_nothing(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    world.snapshots = [{CHAIN_DAY: row}, {CHAIN_DAY: row}]
    world.events[120] = [lambda: world.log.open("ab").write(b"{not json}\n")]
    _code, report, _receipts = world.run(capsys)
    assert (report["status"], report["input"]) == ("NOT_BRACKETED", "unknown") and "did not parse" in report["reason"]


def test_an_unfinished_line_is_not_a_record_yet(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    world.snapshots = [{CHAIN_DAY: row}, {CHAIN_DAY: row}]
    half = _preopen_line(run_at=_ny(SESSION, 8, 45))[:-1]           # no newline: still being written
    world.events[120] = [lambda: world.log.open("ab").write(half)]
    _code, report, _receipts = world.run(capsys)
    assert report["status"] == "NO_PREOPEN_RECORD"


def test_a_failed_closing_snapshot_is_recorded_not_raised(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    _morning(world, {CHAIN_DAY: _row("900", [_batch(B7, "options_closing")])}, RuntimeError("db went away"))
    code, report, _receipts = world.run(capsys)
    assert (code, report["status"], report["input"]) == (0, "NOT_BRACKETED", "unknown")
    assert "closing snapshot could not be read (RuntimeError)" in report["reason"]


def test_a_failed_opening_snapshot_writes_nothing(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    world.snapshots = [RuntimeError("db is down")]
    with pytest.raises(RuntimeError):
        rr.main([], now=world.clock, sleep=world.sleep, snapshot=world.snapshot)
    assert not world.receipts.exists()


# ── the label, and nothing inferred ─────────────────────────────────────────

_READ = {"preopen": {"reference_measured": True}}


@pytest.mark.parametrize("receipt, expected", [
    ({"status": "LINKED", "batches": [_batch(B7, "options_closing")], **_READ}, "near_close"),
    ({"status": "LINKED", "batches": [_batch(A3, "oracle_forward")], **_READ}, "other"),
    ({"status": "CHANGED", "batches": [_batch(B7, "options_closing")], **_READ}, "unknown"),
    ({"status": "LINKED", "batches": [], **_READ}, "unknown"),
    ({"status": "LINKED", "batches": [_batch(B7, "options_closing"), _batch(B9, "options_closing")], **_READ},
     "unknown"),
    ({"status": "LINKED", "batches": [{"capture_batch_id": B7, "capture_source": None}], **_READ}, "unknown"),
    ({"status": "LINKED", **_READ}, "unknown"),
    # A receipt that does not itself say the reference was measured gives no label, whatever its status.
    ({"status": "LINKED", "batches": [_batch(B7, "options_closing")]}, "unknown"),
    ({"status": "LINKED", "batches": [_batch(B7, "options_closing")], "preopen": None}, "unknown"),
    ({"status": "LINKED", "batches": [_batch(B7, "options_closing")], "preopen": {"reference_measured": "yes"}},
     "unknown"),
    ({"status": "LINKED", "batches": [_batch(B7, "options_closing")], "preopen": {"reference_measured": False}},
     "unknown"),
    ({}, "unknown"),
])
def test_only_a_linked_receipt_with_one_named_writer_gives_a_label(receipt: dict[str, Any], expected: str) -> None:
    assert rr.label(receipt) == expected


def test_the_near_close_writer_is_the_closing_captures_own_label() -> None:
    from scripts import run_options_closing as roc

    assert rr.NEAR_CLOSE_SOURCE == roc.CLOSING_CAPTURE_SOURCE


def _log_with(tmp_path: Path, *items: Any) -> tuple[Path, list[dict[str, Any]]]:
    """A paper log holding ``items`` (a record is appended as the pinned store would; bytes go in as
    they are), and where each one sits (offset and SHA-256)."""
    log = tmp_path / "log" / "gex_levels_v1.jsonl"
    log.parent.mkdir(exist_ok=True)
    log.write_bytes(b"")
    where, offset = [], 0
    for item in items:
        if isinstance(item, bytes):
            with open(log, "ab") as stream:
                stream.write(item)
            line = item
        else:
            line = _append(log, item)
        where.append({"log_offset": offset, "line_sha256": hashlib.sha256(line[:-1]).hexdigest()})
        offset += len(line)
    return log, where


def _linked(day: str, where: dict[str, Any], source: str = "options_closing") -> dict[str, Any]:
    return {"session_date": day, "status": "LINKED", "batches": [_batch(B7, source)],
            "preopen": dict(where, reference_measured=True)}


def test_a_session_without_a_receipt_has_no_label_and_two_receipts_make_it_unknown(tmp_path: Path) -> None:
    path = tmp_path / "r" / "read_receipts.jsonl"
    log, (mon, tue) = _log_with(tmp_path, _preopen_record(run_at=_ny(SESSION, 8, 45)),
                                _preopen_record(run_at=_ny(date(2026, 12, 15), 8, 45), session=date(2026, 12, 15)))
    rr.append_receipt(path, _linked("2026-12-14", mon))
    rr.append_receipt(path, _linked("2026-12-15", tue))
    rr.append_receipt(path, _linked("2026-12-15", tue))
    labels = rr.session_labels(path, log)
    assert labels == {"2026-12-14": "near_close", "2026-12-15": "unknown"}
    assert "2026-12-11" not in labels          # no receipt: the caller reports unknown, never a guess
    assert rr.session_inputs(path, log)["2026-12-15"]["why"] == "2 receipts for this session"


# ── the label holds only for the line the trial itself uses ─────────────────

def test_a_receipt_followed_by_a_newer_preopen_line_for_the_session_is_unknown(world: _World,
                                                                               capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    _code, report, (receipt,) = world.run(capsys)
    assert (report["status"], report["input"]) == ("LINKED", "near_close")
    assert rr.session_labels(world.receipts, world.log) == {SESSION.isoformat(): "near_close"}
    # A second pre-open for the same session is appended later (a re-run). The pinned release now pairs
    # the session with that line (postclose._find_latest_preopen: the last one wins), not the receipt's.
    world.now = _ny(SESSION, 9, 5)
    world.preopen_runs()
    found = rr.session_inputs(world.receipts, world.log)[SESSION.isoformat()]
    assert found["input"] == "unknown" and "not the one the trial uses" in found["why"]
    assert rr.label(receipt) == "near_close"            # the receipt alone still looks fine: never use it alone
    effective = rr.effective_preopen_lines(world.log)[SESSION.isoformat()]
    assert effective["preopen_lines"] == 2 and effective["log_offset"] > receipt["preopen"]["log_offset"]
    assert rr.main(["--verify"]) == 0
    assert json.loads(capsys.readouterr().out.split(" ", 1)[1])["sessions"] == {"unknown": 1}


def test_a_later_line_for_another_session_or_another_kind_changes_nothing(world: _World,
                                                                          capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    world.run(capsys)
    _append(world.log, {"kind": "postclose", "session_date": SESSION.isoformat()})
    _append(world.log, _preopen_record(run_at=_ny(date(2026, 12, 15), 8, 45), session=date(2026, 12, 15)))
    assert rr.session_labels(world.receipts, world.log) == {SESSION.isoformat(): "near_close"}


def test_a_log_that_ends_in_an_unfinished_line_gives_no_label_until_the_line_is_whole(
        world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    # The pinned store's own readers cannot read such a log either (storage.read_all, verify_chain).
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    world.run(capsys)
    whole = world.log.read_bytes()
    line = _append(world.log, {"kind": "postclose", "session_date": SESSION.isoformat()})
    world.log.write_bytes(whole + line[:-1])                # the append has not finished
    found = rr.session_inputs(world.receipts, world.log)[SESSION.isoformat()]
    assert found["input"] == "unknown" and "unfinished line" in found["why"]
    world.log.write_bytes(whole + line)
    assert rr.session_labels(world.receipts, world.log) == {SESSION.isoformat(): "near_close"}


@pytest.mark.parametrize("damage", ["missing", "unparsable", "rewritten", "session_line_gone"])
def test_a_log_that_no_longer_holds_the_receipts_line_gives_no_label(world: _World, capsys: pytest.CaptureFixture[str],
                                                                     damage: str) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    world.run(capsys)
    data = world.log.read_bytes()
    if damage == "missing":
        world.log.unlink()
    elif damage == "unparsable":
        world.log.write_bytes(data + b"{not json}\n")
    elif damage == "rewritten":                        # same length, same place, one character changed
        world.log.write_bytes(data.replace(b'"SECRET"', b'"SECRES"'))
    else:
        world.log.write_bytes(data.split(b"\n")[0] + b"\n")
    assert rr.session_labels(world.receipts, world.log) == {SESSION.isoformat(): "unknown"}


def test_the_effective_line_is_the_last_preopen_line_for_each_date(tmp_path: Path) -> None:
    first = _preopen_record(run_at=_ny(SESSION, 8, 45))
    other = _preopen_record(run_at=_ny(date(2026, 12, 15), 8, 45), session=date(2026, 12, 15))
    again = _preopen_record(run_at=_ny(SESSION, 9, 1))
    log, where = _log_with(tmp_path, first, b"\n", other, {"kind": "postclose", "session_date": "2026-12-14"}, again)
    lines = rr.effective_preopen_lines(log)
    assert lines == {"2026-12-14": dict(where[4], preopen_lines=2), "2026-12-15": dict(where[2], preopen_lines=1)}
    assert rr.verified_preopen_lines(log) == (lines, None)
    # The same rule as the pinned release's own readers, quoted so a change of rule there is noticed here.
    assert "last ``preopen`` line for a date wins" in rr.verified_preopen_lines.__doc__
    assert rr.effective_preopen_lines(tmp_path / "absent.jsonl") is None
    assert rr.verified_preopen_lines(tmp_path / "absent.jsonl") == (None, "the paper log is missing or cannot be read")


# ── the label holds only while the whole log verifies ───────────────────────

def test_a_same_length_change_earlier_in_the_log_takes_the_label_away(world: _World,
                                                                     capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    _code, _report, (receipt,) = world.run(capsys)
    assert rr.session_labels(world.receipts, world.log) == {SESSION.isoformat(): "near_close"}
    data = world.log.read_bytes()
    changed = data.replace(b'"reaches":{"x":1}', b'"reaches":{"x":2}')    # the older, unrelated first line
    assert changed != data and len(changed) == len(data)
    world.log.write_bytes(changed)
    # The receipt's own line is where it was and hashes as it did: the join alone would still label it.
    place = receipt["preopen"]["log_offset"]
    session_line = changed[place:].split(b"\n")[0]
    assert changed[place:] == data[place:]
    assert hashlib.sha256(session_line).hexdigest() == receipt["preopen"]["line_sha256"]
    assert json.loads(session_line)["session_date"] == SESSION.isoformat()
    found = rr.session_inputs(world.receipts, world.log)[SESSION.isoformat()]
    assert found["input"] == "unknown"
    assert "does not verify" in found["why"] and "record 2 does not carry the SHA-256 of the line before it" in found["why"]
    assert rr.main(["--verify"]) == 0
    shown = json.loads(capsys.readouterr().out.split(" ", 1)[1])
    assert (shown["sessions"], shown["paper_log_verified"]) == ({"unknown": 1}, False)
    assert "record 2" in shown["paper_log_problem"]


def _records() -> list[dict[str, Any]]:
    return [{"kind": "postclose", "session_date": "2026-12-11", "reaches": {"x": 1}},
            _preopen_record(run_at=_ny(SESSION, 8, 45)),
            {"kind": "postclose", "session_date": SESSION.isoformat(), "reaches": {"x": 3}},
            _preopen_record(run_at=_ny(date(2026, 12, 15), 8, 45), session=date(2026, 12, 15))]


@pytest.mark.parametrize("damage, why", [
    ("an old line edited to the same length", "record 2 does not carry"),
    ("the first line removed", "record 1 does not carry"),
    ("a middle line removed", "record 3 does not carry"),
    ("two lines swapped", "record 2 does not carry"),
    ("a line that is not a record", "record 5 is not a record"),
    ("a line that does not parse", "record 5 does not parse"),
    ("an unfinished last line", "unfinished line"),
])
def test_the_chain_check_agrees_with_the_pinned_store(tmp_path: Path, damage: str, why: str) -> None:
    # paper_log/gex_levels/storage.py and config.py in this repository are byte-identical to the pinned
    # release's (07e1fc16), so the store here is the trial's own writer and verifier.
    from paper_log.gex_levels import config
    from paper_log.gex_levels.storage import PaperLogStore

    assert rr.PINNED_PREREG_SHA256 == config.PREREG_SHA256
    store = PaperLogStore(tmp_path / "pinned")
    for record in _records():
        store.append(record)
    lines, problem = rr.verified_preopen_lines(store.log_path)
    assert problem is None and store.verify_chain().ok
    assert sorted(lines) == [SESSION.isoformat(), "2026-12-15"]
    # The stand-in writer of these tests writes what the pinned store writes.
    log, _where = _log_with(tmp_path, *_records())
    assert log.read_bytes() == store.log_path.read_bytes()

    whole = store.log_path.read_bytes().split(b"\n")[:-1]
    if damage == "an old line edited to the same length":
        broken = [whole[0].replace(b'{"x":1}', b'{"x":2}')] + whole[1:]
    elif damage == "the first line removed":
        broken = whole[1:]
    elif damage == "a middle line removed":
        broken = whole[:2] + whole[3:]
    elif damage == "two lines swapped":
        broken = [whole[0], whole[2], whole[1], whole[3]]
    elif damage == "a line that is not a record":
        broken = whole + [b"[1, 2]"]
    else:
        broken = whole + [b"{not json}"]
    data = b"\n".join(broken) + b"\n"
    if damage == "an unfinished last line":
        data = b"\n".join(whole) + b"\n" + whole[1][:40]
    store.log_path.write_bytes(data)
    assert rr.verified_preopen_lines(store.log_path)[0] is None
    assert why in rr.verified_preopen_lines(store.log_path)[1]
    try:
        pinned_ok = store.verify_chain().ok
    except (ValueError, AttributeError):                    # the pinned verifier raises on these
        pinned_ok = False
    assert pinned_ok is False


def test_a_log_whose_first_record_names_another_registration_gives_no_label(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(rr, "PINNED_PREREG_SHA256", "0" * 64)
    log, _where = _log_with(tmp_path, *_records())           # consistent hashes, but another registration
    monkeypatch.undo()
    assert rr.verified_preopen_lines(log) == (None, "the paper log's first record does not carry the registration's SHA-256")
    bare = tmp_path / "bare.jsonl"
    bare.write_bytes(json.dumps({"kind": "preopen", "session_date": SESSION.isoformat(), "prev_sha256": None}).encode() + b"\n")
    assert rr.verified_preopen_lines(bare)[0] is None


def test_an_empty_log_verifies_and_holds_no_session(tmp_path: Path) -> None:
    empty = tmp_path / "empty.jsonl"
    empty.write_bytes(b"")
    assert rr.verified_preopen_lines(empty) == ({}, None)


@pytest.mark.parametrize("reason", [["ref_mismatch"], {"ref_mismatch": 1}, 7, True, 0.5])
def test_an_exclusion_reason_that_is_not_text_is_a_no_and_never_an_error(world: _World, capsys: pytest.CaptureFixture[str],
                                                                        reason: Any) -> None:
    record = _preopen_record(run_at=_ny(SESSION, 8, 45), exit="ref_mismatch", exclusion_reason=reason)
    assert rr.attest_reference(record) == (False, "the pre-open's exclusion is not one this check knows")
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)}, exit="ref_mismatch", exclusion_reason=reason)
    code, report, (receipt,) = world.run(capsys)
    assert (code, report["status"], report["input"]) == (0, "NO_MEASURED_REFERENCE", "unknown")
    assert receipt["preopen"]["exclusion_reason"] == "unrecognised" and receipt["preopen"]["reference_measured"] is False
    assert rr.session_labels(world.receipts, world.log) == {SESSION.isoformat(): "unknown"}


# ── did the pre-open read a reference at all? ───────────────────────────────

@pytest.mark.parametrize("exit, measured", [
    (None, True),                       # the four shapes in the live log on 2026-12-11: 43 of these,
    ("ref_mismatch", True),             # 10 of these (excluded after the reference was measured),
    ("stale_chain", False),             # 1 of these (chain recorded, engine never called),
    ("market_closed", False),           # 1 of these; the rest are the pinned release's other exits
    ("data_unavailable", True),
    ("engine_unavailable", False),
    ("no_chain", False),
    ("late_preopen", False),
])
def test_each_exit_of_the_pinned_preopen_is_before_or_after_the_reference(exit: str | None, measured: bool) -> None:
    record = _preopen_record(run_at=_ny(SESSION, 8, 45), exit=exit)
    assert rr.attest_reference(record)[0] is measured
    assert (exit in rr.EXITS_BEFORE_REFERENCE, exit in rr.EXITS_AFTER_REFERENCE) == (
        exit is not None and not measured, exit is not None and measured)


def test_a_stale_chain_with_a_matching_row_and_batch_is_not_linked(world: _World,
                                                                   capsys: pytest.CaptureFixture[str]) -> None:
    # The pinned pre-open records its chain, then stops at the stale-chain gate without calling the engine.
    # The row for that chain's day is stable and was written with one closing batch: everything else matches.
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)}, exit="stale_chain")
    code, report, (receipt,) = world.run(capsys)
    assert (code, report["status"], report["input"]) == (0, "NO_MEASURED_REFERENCE", "unknown")
    assert "stale_chain" in report["reason"] and receipt["preopen"]["chain_snap_date"] == CHAIN_DAY
    assert receipt["preopen"]["reference_measured"] is False and receipt["batches"] == [] and receipt["row"] is None
    assert rr.label(receipt) == "unknown"
    assert rr.session_labels(world.receipts, world.log) == {SESSION.isoformat(): "unknown"}


def test_an_engine_that_failed_before_its_spot_is_not_linked(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)}, exit="engine_unavailable")
    _code, report, (receipt,) = world.run(capsys)
    assert (report["status"], report["input"]) == ("NO_MEASURED_REFERENCE", "unknown")
    assert "engine_unavailable" in report["reason"] and receipt["preopen"]["exclusion_reason"] == "engine_unavailable"


@pytest.mark.parametrize("exit", ["ref_mismatch", "data_unavailable"])
def test_an_exclusion_after_the_reference_does_not_undo_the_read(world: _World, capsys: pytest.CaptureFixture[str],
                                                                 exit: str) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)}, exit=exit)
    _code, report, (receipt,) = world.run(capsys)
    assert (report["status"], report["input"]) == ("LINKED", "near_close")
    assert (receipt["preopen"]["excluded"], receipt["preopen"]["exclusion_reason"]) == (True, exit)
    assert receipt["preopen"]["reference_measured"] is True


@pytest.mark.parametrize("name, over", [
    ("another release wrote the record", {"code_sha": "0" * 40}),
    ("a short code id", {"code_sha": "07e1fc16"}),
    ("no code id", {"code_sha": None}),
    ("the engine result is missing", {"engine": None}),
    ("the engine result is not a mapping", {"engine": "available"}),
    ("availability is not a plain yes", {"engine": dict(ENGINE_OK, available="true")}),
    ("availability is absent", {"engine": {k: v for k, v in ENGINE_OK.items() if k != "available"}}),
    ("available, but no reference", {"engine": dict(ENGINE_OK, spot=None)}),
    ("the reference is text", {"engine": dict(ENGINE_OK, spot="123.45")}),
    ("the reference is a yes/no", {"engine": dict(ENGINE_OK, spot=True)}),
    ("the reference is zero", {"engine": dict(ENGINE_OK, spot=0.0)}),
    ("the reference is below zero", {"engine": dict(ENGINE_OK, spot=-1.0)}),
    ("the reference is not a number", {"engine": dict(ENGINE_OK, spot=float("nan"))}),
    ("the reference is infinite", {"engine": dict(ENGINE_OK, spot=float("inf"))}),
    ("no regime, so not the pinned success shape", {"engine": dict(ENGINE_OK, regime=None)}),
    ("the excluded flag is missing", {"excluded": None}),
    ("the excluded flag is text", {"excluded": "false"}),
    ("not excluded, yet a reason is given", {"exclusion_reason": "ref_mismatch"}),
    ("excluded with no reason", {"excluded": True}),
    ("excluded for a reason this check does not know", {"excluded": True, "exclusion_reason": "something_new"}),
    ("an exit before the reference, even with a full engine result",
     {"excluded": True, "exclusion_reason": "stale_chain"}),
])
def test_a_missing_or_uncertain_flag_is_not_a_read(world: _World, capsys: pytest.CaptureFixture[str],
                                                   name: str, over: dict[str, Any]) -> None:
    assert rr.attest_reference(_preopen_record(run_at=_ny(SESSION, 8, 45), **over))[0] is False, name
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)}, **over)
    _code, report, (receipt,) = world.run(capsys)
    assert (report["status"], report["input"]) == ("NO_MEASURED_REFERENCE", "unknown"), name
    assert receipt["preopen"]["exclusion_reason"] in (None, "ref_mismatch", "stale_chain", "unrecognised")


def test_the_attestation_is_about_the_pinned_release_and_its_named_exits() -> None:
    assert rr.PINNED_CODE_SHA == PINNED and len(PINNED) == 40
    # The pinned config's nine exclusions: seven belong to the pre-open, two to the post-close.
    assert rr.EXITS_BEFORE_REFERENCE | rr.EXITS_AFTER_REFERENCE == {
        "market_closed", "late_preopen", "no_chain", "stale_chain", "engine_unavailable", "data_unavailable",
        "ref_mismatch"}
    assert not rr.EXITS_BEFORE_REFERENCE & rr.EXITS_AFTER_REFERENCE


# ── what is read, and what is kept ──────────────────────────────────────────

@pytest.mark.parametrize("exit", [None, "ref_mismatch", "engine_unavailable"])
def test_no_level_price_or_outcome_of_the_preopen_record_reaches_the_receipt(world: _World,
                                                                             capsys: pytest.CaptureFixture[str],
                                                                             exit: str | None) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)}, exit=exit)
    world.run(capsys)
    text = world.receipts.read_text()
    receipt = json.loads(text)
    assert set(receipt["preopen"]) == {"session_date", "run_at", "chain_snap_date", "code_sha", "excluded",
                                       "exclusion_reason", "reference_measured", "reference_note", "log_offset",
                                       "line_sha256"}
    assert receipt["preopen"]["code_sha"] == PINNED and isinstance(receipt["preopen"]["reference_measured"], bool)
    for kept_out in ("123.45", "678.9", "999.9", "17.7", "0.0011", "555.5", "777.7", "4242", "SECRET", "SOURCE-TEXT",
                     "no measured spot price", "gamma_flip", '"levels"', '"p0"', '"engine"', '"spot"', '"regime"',
                     '"unavailable_reason"', '"vix_prev_close"', '"ref_mismatch_pct"'):
        assert kept_out not in text
    # The receipt points at the exact record without copying it.
    data = world.log.read_bytes()
    line = data[receipt["preopen"]["log_offset"]:].split(b"\n")[0]
    assert hashlib.sha256(line).hexdigest() == receipt["preopen"]["line_sha256"]
    assert receipt["bracket"]["log_offset"] == receipt["preopen"]["log_offset"]


def test_the_snapshot_selects_no_price_and_no_chain_value() -> None:
    selected = rr._SNAPSHOT_SQL.split(" FROM options_daily_signals ods")[0]
    for column in ("put_call_ratio", "max_pain", "iv_skew", "total_oi", "total_volume", "iv_atm", "near_expiry",
                   "iv_m90_put_v1", "iv_m110_call_v1", "term_structure_slope", "oi_concentration", "row_count",
                   "clock_metadata", "provider_regular_market_at", "b.spot_price", "ods.*", "b.*", " * "):
        assert column not in selected
    # The spot appears once, as a yes/no; the wing metadata appears once, for the batch id it names.
    assert re.findall(r"spot_price[^,]*", selected) == ["spot_price > 0"]
    assert "COALESCE(ods.spot_price > 0, false) AS has_spot" in selected
    assert re.findall(r"wing_iv_metadata[^,]*", selected) == ["wing_iv_metadata->>'capture_batch_id' AS named_batch"]
    assert "b.xmin::text = ods.xmin::text" in rr._SNAPSHOT_SQL
    assert "b.ticker = ods.ticker AND b.snap_date = ods.signal_date" in rr._SNAPSHOT_SQL


class _Conn:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows, self.sql, self.rolled_back = rows, [], False

    def __enter__(self) -> "_Conn":
        return self

    def __exit__(self, *_exc: Any) -> None:
        return None

    def execute(self, statement: Any, params: dict[str, Any] | None = None) -> "_Conn":
        self.sql.append((str(statement), params))
        return self

    def mappings(self) -> "_Conn":
        return self

    def all(self) -> list[dict[str, Any]]:
        return self.rows

    def rollback(self) -> None:
        self.rolled_back = True


class _Engine:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.conn = _Conn(rows)

    def connect(self) -> _Conn:
        return self.conn


def test_the_snapshot_is_one_read_only_statement_and_is_rolled_back() -> None:
    completed = datetime(2026, 12, 11, 20, 54, 3, 500000, tzinfo=timezone.utc)
    engine = _Engine([{"signal_date": date(2026, 12, 11), "xid": "900", "ctid": "(12,3)",
                       "created_at": completed - timedelta(milliseconds=1), "has_spot": True, "named_batch": B7,
                       "batches": [{"capture_batch_id": B7, "capture_source": "options_closing",
                                    "spot_provider": "schwab", "capture_ordinal": 3,
                                    "capture_completed_at": "2026-12-11T20:54:03.5+00:00"}]}])
    shown = rr.read_snapshot(engine, date(2026, 11, 30))
    statements = [sql for sql, _params in engine.conn.sql]
    assert statements[0] == "SET TRANSACTION READ ONLY" and engine.conn.rolled_back
    assert sum("options_daily_signals" in sql for sql in statements) == 1
    assert engine.conn.sql[-1][1] == {"ticker": "SPY", "since": date(2026, 11, 30)}
    assert shown == {"2026-12-11": {
        "signal_date": "2026-12-11", "xid": "900", "ctid": "(12,3)", "created_at": "2026-12-11T20:54:03.499000+00:00",
        "has_spot": True, "named_batch": B7,
        "batches": [{"capture_batch_id": B7, "capture_source": "options_closing", "spot_provider": "schwab",
                     "capture_ordinal": 3, "capture_completed_at": "2026-12-11T20:54:03.5+00:00"}]}}


def test_the_snapshot_looks_back_two_weeks_from_the_session(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    world.run(capsys)
    assert [since for _at, since in world.snapshot_calls] == [SESSION - timedelta(days=14)] * 2


# ── the receipts file ───────────────────────────────────────────────────────

def test_the_receipts_file_is_a_hash_chain_outside_the_trials_log_directory(world: _World,
                                                                            capsys: pytest.CaptureFixture[str]) -> None:
    assert Path(rr.RECEIPTS_DEFAULT).parent != Path(rr.LOG_DEFAULT).parent
    assert Path(rr.LOG_DEFAULT).parent not in Path(rr.RECEIPTS_DEFAULT).parents
    row = _row("900", [_batch(B7, "options_closing")])
    for _day in range(2):
        world.snapshots, world.snapshot_calls, world.sleeps = [{CHAIN_DAY: row}, {CHAIN_DAY: dict(row)}], [], 0
        world.events = {120: [world.preopen_runs]}
        world.now = _ny(SESSION, 8, 43)
        world.run(capsys)
    lines = world.receipts.read_bytes().split(b"\n")[:-1]
    first, second = (json.loads(line) for line in lines)
    assert first["prev_sha256"] is None and second["prev_sha256"] == hashlib.sha256(lines[0]).hexdigest()
    assert first["writer_sha256"] == hashlib.sha256(Path(rr.__file__).read_bytes()).hexdigest()
    # Two receipts for one session: neither is trusted.
    assert rr.session_labels(world.receipts, world.log) == {SESSION.isoformat(): "unknown"}
    assert rr.main(["--verify"]) == 0
    assert '"status": "VERIFIED"' in capsys.readouterr().out


@pytest.mark.parametrize("damage", ["edit", "drop_first", "unfinished"])
def test_a_broken_receipts_file_is_refused_and_never_appended_to(world: _World, capsys: pytest.CaptureFixture[str],
                                                                 damage: str) -> None:
    for day in ("2026-12-10", "2026-12-11"):
        rr.append_receipt(world.receipts, {"session_date": day, "status": "LINKED",
                                           "batches": [_batch(B7, "options_closing")]})
    lines = world.receipts.read_bytes().split(b"\n")[:-1]
    if damage == "edit":
        broken = lines[0].replace(b"options_closing", b"smart_scheduler") + b"\n" + lines[1] + b"\n"
    elif damage == "drop_first":
        broken = lines[1] + b"\n"
    else:
        broken = lines[0] + b"\n" + lines[1]
    world.receipts.write_bytes(broken)
    with pytest.raises(ValueError):
        rr.session_labels(world.receipts, world.log)
    assert rr.main(["--verify"]) == 1 and '"status": "BROKEN"' in capsys.readouterr().out
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    with pytest.raises(ValueError):
        rr.main([], now=world.clock, sleep=world.sleep, snapshot=world.snapshot)
    assert world.receipts.read_bytes() == broken and world.snapshot_calls == []


def test_a_second_run_while_one_holds_the_lock_is_refused(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    held = rr._acquire(world.receipts.with_name(world.receipts.name + ".lock"))
    assert held is not None
    try:
        code, report, receipts = world.run(capsys)
    finally:
        import os

        os.close(held)
    assert (code, report["status"], receipts) == (0, "REFUSED", []) and "holds the lock" in report["reason"]
    assert world.snapshot_calls == []


def test_the_runner_never_touches_the_trials_lock_or_log(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    source = Path(rr.__file__).read_text(encoding="utf-8")
    assert "paper-log-gex-levels" not in source          # the trial's flock files live under that name
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    before = world.log.read_bytes()
    world.run(capsys)
    after = world.log.read_bytes()
    # The only change to the log is the pre-open's own line, written by the stand-in, not by the runner.
    assert after.startswith(before) and after[len(before):].count(b"\n") == 1
    assert sorted(p.name for p in world.log.parent.iterdir()) == ["gex_levels_v1.jsonl"]


def test_the_check_reads_one_snapshot_and_writes_nothing(world: _World, capsys: pytest.CaptureFixture[str]) -> None:
    world.snapshots = [{"2026-12-10": _row("880", [_batch(A3, "smart_scheduler")]),
                        CHAIN_DAY: _row("900", [_batch(B7, "options_closing")])}]
    before = world.log.read_bytes()
    code = rr.main(["--check"], now=world.clock, sleep=world.sleep, snapshot=world.snapshot)
    out = capsys.readouterr().out
    report = json.loads(out.split(" ", 1)[1])
    assert code == 0 and report == {
        "status": "CHECKED", "paper_log_present": True, "paper_log_verified": True, "paper_log_problem": None,
        "rows": 2, "would_open_a_bracket_now": True,
        "latest_row": {"signal_date": CHAIN_DAY, "has_spot": True, "batches_sharing_its_transaction": 1,
                       "writers": ["options_closing"]}}
    assert len(world.snapshot_calls) == 1 and world.sleeps == 0
    assert not world.receipts.parent.exists() and world.log.read_bytes() == before


# ── the units ───────────────────────────────────────────────────────────────

def test_the_unit_runs_the_runner_as_grid_from_the_release_and_sets_no_provider_switch() -> None:
    unit = dict(_unit("grid-gex-levels-read-receipt.service.template"))
    assert unit["Type"] == "oneshot" and unit["User"] == "grid"
    assert unit["WorkingDirectory"] == "/data/grid_v4/grid_release"
    assert unit["ExecStart"] == ("/data/grid_v4/grid_venv-314/bin/python"
                                 " /data/grid_v4/grid_release/scripts/run_gex_levels_read_receipt.py")
    assert not any("GRID_OPTIONS_" in value for _key, value in _unit("grid-gex-levels-read-receipt.service.template"))
    text = (SYSTEMD / "grid-gex-levels-read-receipt.service.template").read_text(encoding="utf-8")
    assert "deploy-sync: managed" in text and "TEMPLATE — NOT INSTALLED" in text


def test_the_timer_fires_inside_the_opening_window_and_the_unit_outlasts_the_wait() -> None:
    timer = dict(_unit("grid-gex-levels-read-receipt.timer.template"))
    match = re.fullmatch(r"Mon\.\.Fri \*-\*-\* (\d\d):(\d\d):(\d\d) America/New_York", timer["OnCalendar"])
    assert match, timer["OnCalendar"]
    fires = datetime(2026, 1, 1, *(int(part) for part in match.groups())).time()
    assert rr.OPENS_FROM <= fires < rr.OPENS_UNTIL
    assert rr.refusal(_ny(SESSION, fires.hour, fires.minute, fires.second)) is None
    assert timer["Persistent"] == "false" and timer["Unit"] == "grid-gex-levels-read-receipt.service"
    assert timer["RandomizedDelaySec"] == "0" and timer["AccuracySec"] == "1s"
    timeout = timedelta(seconds=_seconds(dict(_unit("grid-gex-levels-read-receipt.service.template"))["TimeoutStartSec"]))
    waits = (datetime.combine(SESSION, rr.WAITS_UNTIL) - datetime.combine(SESSION, fires))
    assert timeout >= waits + timedelta(minutes=5)


def _install_note() -> str:
    readme = (SYSTEMD / "README.md").read_text(encoding="utf-8")
    start = readme.index("## `grid-gex-levels-read-receipt.{service,timer}`")
    return readme[start:readme.index("\n## ", start + 1)]


def test_the_install_note_proves_the_refusal_before_the_timer_is_enabled() -> None:
    note = _install_note()
    order = [note.index("deploy/systemd/grid-gex-levels-read-receipt.service.template"),
             note.index("sudo systemctl daemon-reload"),
             note.index("sudo systemctl start grid-gex-levels-read-receipt.service"),
             note.index("PROVED"),
             note.index("sudo systemctl enable --now grid-gex-levels-read-receipt.timer")]
    assert order == sorted(order)
    assert "outside the opening window" in note and "--verify" in note
    # The verdict stands on its own line: joined to the parentheses with && the shell would ignore set -e inside.
    assert "\n)\n[ $? -eq 0 ] && echo \"PROVED" in note
    for said in ("never takes the trial's lock", "stays unknown", "Roll back"):
        assert said in note


# ── the install proof, run against stand-ins ────────────────────────────────

UNIT = "grid-gex-levels-read-receipt.service"
REFUSED_RECORD = ('GEX_LEVELS_READ_RECEIPT {"reason": "outside the opening window (08:30:00 to 08:44:30 New York;'
                  ' now 01:07:54 New York, 06:07:54Z)", "status": "REFUSED"}')
WEEKEND_RECORD = 'GEX_LEVELS_READ_RECEIPT {"reason": "not a weekday in New York", "status": "REFUSED"}'
LINKED_RECORD = ('GEX_LEVELS_READ_RECEIPT {"input": "near_close", "reason": "one row version in both snapshots",'
                 ' "session_date": "2026-12-14", "status": "LINKED"}')

_STUBS = {
    "sudo": 'exec "$@"\n',
    "date": '[ "${TZ:-}" = America/New_York ] && [ "$1" = +%H%M ] && echo "$NY_HHMM" || echo 2359\n',
    "systemctl": (
        'echo "systemctl $*" >> "$CALLS"\n'
        'case "$1" in\n'
        '  is-active)  echo "$TIMER_ACTIVE";  [ "$TIMER_ACTIVE" = active ] ;;\n'
        '  is-enabled) echo "$TIMER_ENABLED"; [ "$TIMER_ENABLED" = enabled ] ;;\n'
        '  start)      cp "$AFTER_START" "$JOURNAL_NEW" ;;\n'
        'esac\n'),
    "journalctl": (
        'case " $* " in\n'
        '  *" --show-cursor "*) echo "Dec 11 some earlier line"; [ -n "$CURSOR" ] && echo "-- cursor: $CURSOR" ;;\n'
        '  *" --sync "*) : ;;\n'
        '  *" -u ' + UNIT + ' "*)\n'
        '      case " $* " in *" --after-cursor=$CURSOR "*) : ;; *) cat "$JOURNAL_OLD" ;; esac\n'   # unscoped: old lines too
        '      cat "$JOURNAL_NEW" 2>/dev/null ;;\n'
        'esac\n'
        'exit 0\n'),
}


def _proof_block() -> str:
    note = _install_note()
    start = note.index("```bash\n", note.index("Paste as one block.")) + len("```bash\n")
    return note[start:note.index("```", start)]


def _run_proof(tmp_path: Path, *, fresh: list[str], hhmm: str = "0107", active: str = "inactive",
               enabled: str = "disabled", cursor: str = "s=abc;i=1") -> tuple[str, bool]:
    import subprocess

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in _STUBS.items():
        stub = bin_dir / name
        stub.write_text("#!/bin/bash\n" + body, encoding="utf-8")
        stub.chmod(0o755)
    (tmp_path / "old").write_text(REFUSED_RECORD + "\n", encoding="utf-8")   # an earlier refusal, already in the journal
    (tmp_path / "after").write_text("".join(line + "\n" for line in fresh), encoding="utf-8")
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "CALLS": str(tmp_path / "calls"), "NY_HHMM": hhmm,
           "TIMER_ACTIVE": active, "TIMER_ENABLED": enabled, "CURSOR": cursor,
           "JOURNAL_OLD": str(tmp_path / "old"), "JOURNAL_NEW": str(tmp_path / "new"),
           "AFTER_START": str(tmp_path / "after")}
    done = subprocess.run(["bash", "-c", _proof_block()], env=env, capture_output=True, text=True, timeout=30)
    calls = (tmp_path / "calls").read_text(encoding="utf-8") if (tmp_path / "calls").exists() else ""
    return done.stdout.strip().splitlines()[-1], f"systemctl start {UNIT}" in calls


@pytest.mark.parametrize("fresh", [[REFUSED_RECORD], [WEEKEND_RECORD]], ids=["outside-window", "weekend"])
def test_the_proof_passes_on_exactly_one_fresh_refusal(tmp_path: Path, fresh: list[str]) -> None:
    verdict, started = _run_proof(tmp_path, fresh=fresh)
    assert verdict == "PROVED: the installed unit runs and refuses outside its window" and started


@pytest.mark.parametrize("fresh", [
    [],                                              # nothing fresh: the earlier refusal must not stand in for it
    [REFUSED_RECORD, REFUSED_RECORD],                # a duplicate
    [LINKED_RECORD],                                 # it opened a bracket: this was inside the window
    ['GEX_LEVELS_READ_RECEIPT {"reason": "the paper log is not there", "status": "REFUSED"}'],
    ["Traceback (most recent call last):"],          # it did not run
], ids=["empty", "duplicate", "ran", "no-log", "crashed"])
def test_the_proof_stops_on_an_empty_stale_duplicate_or_different_record(tmp_path: Path, fresh: list[str]) -> None:
    verdict, started = _run_proof(tmp_path, fresh=fresh)
    assert verdict == "STOP: leave the timer disabled" and started


@pytest.mark.parametrize("state", [
    {"hhmm": "0815"}, {"hhmm": "0830"}, {"hhmm": "0843"}, {"hhmm": "0845"}, {"hhmm": "0900"},   # near the window
    {"active": "active"}, {"enabled": "enabled"},    # the timer must still be off
    {"cursor": ""},                                  # no journal cursor: fail closed
], ids=lambda s: ",".join(f"{k}={v or 'none'}" for k, v in s.items()))
def test_the_proof_does_not_start_the_unit_unless_every_precondition_holds(tmp_path: Path, state: dict) -> None:
    verdict, started = _run_proof(tmp_path, fresh=[REFUSED_RECORD], **state)
    assert verdict == "STOP: leave the timer disabled" and not started


@pytest.mark.parametrize("hhmm", ["0000", "0107", "0814", "0901", "1554", "2359"])
def test_the_proof_may_be_run_at_any_time_well_away_from_the_window(tmp_path: Path, hhmm: str) -> None:
    verdict, started = _run_proof(tmp_path, fresh=[REFUSED_RECORD], hhmm=hhmm)
    assert verdict.startswith("PROVED") and started
    hour, minute = int(hhmm[:2]), int(hhmm[2:])
    assert rr.refusal(_ny(SESSION, hour, minute)) is not None        # and the runner itself refuses then


def test_the_proof_reads_only_this_unit_after_its_own_cursor() -> None:
    block = _proof_block()
    assert f'journalctl -u {UNIT} --after-cursor="$cursor"' in block
    assert block.index("--show-cursor") < block.index("systemctl start") < block.index("--after-cursor")
    assert "\n)\n[ $? -eq 0 ] &&" in block
