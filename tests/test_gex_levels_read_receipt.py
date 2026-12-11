"""Decision-time read receipt for the GEX-levels v1 paper log's pre-open.

Pins (2026-12-11):

* ``scripts/run_gex_levels_read_receipt.py`` opens a bracket only on a weekday
  between 08:30:00 and 08:44:30 New York, and otherwise touches nothing;
* a receipt is LINKED only when one pre-open record was written inside the
  bracket, its own start time is inside the bracket, the reference row's
  version is the same in both snapshots, and exactly one batch shares that
  version's transaction; every other sequence gets its own status and the
  label unknown;
* the label is the linked batch's writer: ``options_closing`` is near-close,
  anything else is other; nothing is inferred from a date or a schedule;
* the trial's note's two worked examples come out as the note says;
* from the paper log only ``kind``, ``session_date``, ``run_at`` and
  ``chain.snap_date`` are taken; the SQL selects no price or chain value;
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


def _preopen_line(*, run_at: datetime, session: date = SESSION, chain_day: str | None = CHAIN_DAY) -> bytes:
    """A pre-open record shaped like the pinned code's, with values a receipt must never copy."""
    record = {"chain": {"created_at": "2026-12-11T20:54:03+00:00", "snap_date": chain_day} if chain_day else None,
              "code_sha": "07e1fc16", "engine": {"spot": 123.45, "regime": "SECRET"}, "excluded": False,
              "exclusion_reason": None, "kind": "preopen", "levels": {"real": {"gamma_flip": 999.9}},
              "p0": {"price": 678.9}, "ref_mismatch_pct": 0.0011, "run_at": run_at.isoformat(),
              "session_date": session.isoformat(), "vix_prev_close": 17.7}
    return (json.dumps(record, sort_keys=True) + "\n").encode()


class _World:
    """A scripted morning: a clock, a paper log, and what the database shows at each snapshot."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, start: datetime) -> None:
        self.now = start
        self.log = tmp_path / "gex_levels_v1" / "gex_levels_v1.jsonl"
        self.log.parent.mkdir()
        self.log.write_bytes(b'{"kind": "postclose", "session_date": "2026-12-11", "reaches": {"x": 1}}\n')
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
        with open(self.log, "ab") as stream:
            stream.write(_preopen_line(run_at=over.pop("run_at", self.now), **over))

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
    # Nothing but the receipts file is consulted for the label: no database, no clock.
    assert rr.session_labels(world.receipts) == {SESSION.isoformat(): "near_close"}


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

@pytest.mark.parametrize("receipt, expected", [
    ({"status": "LINKED", "batches": [_batch(B7, "options_closing")]}, "near_close"),
    ({"status": "LINKED", "batches": [_batch(A3, "oracle_forward")]}, "other"),
    ({"status": "CHANGED", "batches": [_batch(B7, "options_closing")]}, "unknown"),
    ({"status": "LINKED", "batches": []}, "unknown"),
    ({"status": "LINKED", "batches": [_batch(B7, "options_closing"), _batch(B9, "options_closing")]}, "unknown"),
    ({"status": "LINKED", "batches": [{"capture_batch_id": B7, "capture_source": None}]}, "unknown"),
    ({"status": "LINKED"}, "unknown"),
    ({}, "unknown"),
])
def test_only_a_linked_receipt_with_one_named_writer_gives_a_label(receipt: dict[str, Any], expected: str) -> None:
    assert rr.label(receipt) == expected


def test_the_near_close_writer_is_the_closing_captures_own_label() -> None:
    from scripts import run_options_closing as roc

    assert rr.NEAR_CLOSE_SOURCE == roc.CLOSING_CAPTURE_SOURCE


def test_a_session_without_a_receipt_has_no_label_and_two_receipts_make_it_unknown(tmp_path: Path) -> None:
    path = tmp_path / "r" / "read_receipts.jsonl"
    linked = {"session_date": "2026-12-14", "status": "LINKED", "batches": [_batch(B7, "options_closing")]}
    rr.append_receipt(path, linked)
    rr.append_receipt(path, dict(linked, session_date="2026-12-15"))
    rr.append_receipt(path, dict(linked, session_date="2026-12-15"))
    labels = rr.session_labels(path)
    assert labels == {"2026-12-14": "near_close", "2026-12-15": "unknown"}
    assert "2026-12-11" not in labels          # no receipt: the caller reports unknown, never a guess


# ── what is read, and what is kept ──────────────────────────────────────────

def test_only_four_fields_of_the_preopen_record_reach_the_receipt(world: _World,
                                                                  capsys: pytest.CaptureFixture[str]) -> None:
    row = _row("900", [_batch(B7, "options_closing")])
    _morning(world, {CHAIN_DAY: row}, {CHAIN_DAY: dict(row)})
    world.run(capsys)
    text = world.receipts.read_text()
    receipt = json.loads(text)
    assert set(receipt["preopen"]) == {"session_date", "run_at", "chain_snap_date", "log_offset", "line_sha256"}
    for kept_out in ("123.45", "678.9", "999.9", "17.7", "0.0011", "SECRET", "gamma_flip", '"levels"', '"p0"',
                     '"engine"', '"excluded"', '"vix_prev_close"', '"ref_mismatch_pct"'):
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
    assert re.findall(r"spot_price[^,]*", selected) == ["spot_price IS NOT NULL) AS has_spot"]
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
    assert rr.session_labels(world.receipts) == {SESSION.isoformat(): "unknown"}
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
        rr.session_labels(world.receipts)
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
        "status": "CHECKED", "paper_log_present": True, "rows": 2, "would_open_a_bracket_now": True,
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
