"""The #1583 settle_basis backfill: each basis is shown from stored evidence, or is ``unknown``.

Owner's ruling (2026-12-12): "yes, backfill settle_basis on the 778 rows". The script rebuilds
which leg of the old tracker's chain had a price when each row was scored (``closed_at``), and
writes a basis only when a stored price of that leg reproduces the stored outcome and return.
"""

from __future__ import annotations

import pathlib
from datetime import date, datetime, timezone

import pytest
from sqlalchemy import create_engine, text

from scripts import backfill_settle_basis_1583 as bf

UTC = timezone.utc
CLOSED = datetime(2026, 9, 18, 3, 16, tzinfo=UTC)
EXP = date(2026, 9, 18)
EARLY = datetime(2026, 9, 17, 20, 0, tzinfo=UTC)          # before closed_at
LATE = datetime(2026, 9, 19, 20, 0, tzinfo=UTC)           # after closed_at, before the revision clock
AFTER_CLOCK = datetime(2026, 11, 25, 12, 0, tzinfo=UTC)   # created_at may have moved since


def rec(**kw):
    base = {"id": 1, "direction": "CALL", "strike": 100.0, "entry_price": 2.0, "outcome": "WIN",
            "actual_return": 1.5, "closed_at": CLOSED}   # spot 105 -> intrinsic 5 -> (5-2)/2 = 1.5
    return {**base, **kw}


def no_batches(_session):
    return []


def no_raw():
    raise AssertionError("the YF leg is read only when no daily-signals row existed")


def test_old_formula() -> None:
    assert bf.old_score("CALL", 100, 2.0, 105.0) == ("WIN", 1.5)
    assert bf.old_score("CALL", 100, 2.0, 101.0) == ("LOSS", -0.5)
    assert bf.old_score("PUT", 100, 2.0, 101.0) == ("EXPIRED", -1.0)
    assert bf.old_score("PUT", 100, 3.0, 97.0) == ("LOSS", 0.0)


def test_the_newest_capture_that_existed_reproduces_the_return() -> None:
    signals = [(date(2026, 9, 18), 105.0, EARLY, False), (date(2026, 9, 17), 90.0, EARLY, False)]
    ev = bf.classify(rec(), signals, no_batches, no_raw)
    assert (ev.basis, ev.session, ev.price, ev.proof) == (bf.BASIS_CAPTURE, "2026-09-18", 105.0,
                                                          "stored daily-signals spot")
    assert ev.captured_by == CLOSED.isoformat() and ev.captured_from == EARLY.isoformat()


@pytest.mark.parametrize("newer_created", [LATE, AFTER_CLOCK])
def test_a_newer_capture_written_after_closed_at_may_have_existed(newer_created) -> None:
    # created_at moves on upserts (pull_surfacer_options.py since April, ingestion on revision since
    # November): a later created_at does not show the row was absent at closed_at. Leg 1 priced the
    # row either way; which session it read is not shown.
    signals = [(date(2026, 9, 18), 150.0, newer_created, False), (date(2026, 9, 17), 105.0, EARLY, False)]
    put = rec(direction="PUT", outcome="EXPIRED", actual_return=-1.0)
    ev = bf.classify(put, signals, no_batches, no_raw)
    assert (ev.basis, ev.session, ev.price) == (bf.BASIS_CAPTURE, None, None)
    assert "session not shown: 1 newer" in ev.proof


def test_an_in_the_money_return_shows_the_session_by_value() -> None:
    # Only the newer (possible) capture's spot reproduces the 6-dp return: that is the one it read.
    signals = [(date(2026, 9, 18), 105.0, LATE, False), (date(2026, 9, 17), 90.0, EARLY, False)]
    ev = bf.classify(rec(), signals, no_batches, no_raw)
    assert (ev.basis, ev.session, ev.price) == (bf.BASIS_CAPTURE, "2026-09-18", 105.0)
    assert "session shown by value" in ev.proof
    # Both sessions' spots reproduce it: not shown.
    both = [(date(2026, 9, 18), 105.0, LATE, False), (date(2026, 9, 17), 105.0, EARLY, False)]
    assert bf.classify(rec(), both, no_batches, no_raw).session is None
    # Out of the money, any far-side spot reproduces -100%: never shown by value.
    put = rec(direction="PUT", outcome="EXPIRED", actual_return=-1.0)
    otm = [(date(2026, 9, 18), 105.0, LATE, False), (date(2026, 9, 17), 90.0, EARLY, False)]
    assert bf.classify(put, otm, no_batches, no_raw).session is None
    none = bf.classify(rec(), [(date(2026, 9, 18), 80.0, LATE, False), (date(2026, 9, 17), 90.0, EARLY, False)],
                       no_batches, no_raw)
    assert none.basis == bf.BASIS_UNKNOWN


def test_no_capture_shown_to_exist_but_one_may_have_is_unknown() -> None:
    ev = bf.classify(rec(), [(date(2026, 9, 18), 105.0, LATE, False)], no_batches, no_raw)
    assert ev.basis == bf.BASIS_UNKNOWN and "may have" in ev.proof


def test_a_zero_spot_never_reproduces() -> None:
    # Old formula at spot 0: an expired call. Only the newer possible capture has it; the existing
    # capture is in the money and does not reproduce the stored EXPIRED.
    expired_call = rec(outcome="EXPIRED", actual_return=-1.0)
    signals = [(date(2026, 9, 18), 0.0, LATE, False), (date(2026, 9, 17), 105.0, EARLY, False)]
    assert bf.classify(expired_call, signals, no_batches, no_raw).basis == bf.BASIS_UNKNOWN


def test_by_value_price_is_left_out_when_two_reproducing_values_differ() -> None:
    signals = [(date(2026, 9, 18), 105.0, LATE, False), (date(2026, 9, 17), 90.0, EARLY, False)]
    batches = {date(2026, 9, 18): [(date(2026, 9, 18), 105.0000001, EARLY, False)]}
    ev = bf.classify(rec(), signals, lambda d: batches.get(d, []), no_raw)
    assert (ev.session, ev.price) == ("2026-09-18", None)


def test_the_evidence_file_is_written_before_the_write(tmp_path, monkeypatch) -> None:
    eng = _db()
    path = tmp_path / "evidence.json"
    seen = {}
    real = bf.table_fingerprint

    def spy(conn):
        seen.setdefault("file_before_lock", path.exists())
        return real(conn)

    monkeypatch.setattr(bf, "table_fingerprint", spy)
    _summary, evidence, code = bf.run(eng, expect=5, apply=True, evidence_path=str(path))
    import json
    assert code == 0 and seen["file_before_lock"] and len(json.loads(path.read_text())) == len(evidence) == 5


def test_a_capture_written_exactly_at_closed_at_existed() -> None:
    ev = bf.classify(rec(), [(date(2026, 9, 18), 105.0, CLOSED, False)], no_batches, no_raw)
    assert (ev.basis, ev.session) == (bf.BASIS_CAPTURE, "2026-09-18")


def test_the_return_must_match_to_six_places_and_the_outcome_too() -> None:
    signals = [(date(2026, 9, 18), 105.0, EARLY, False)]
    assert bf.classify(rec(actual_return=1.500001), signals, no_batches, no_raw).basis == bf.BASIS_UNKNOWN
    # -1.0 out of the money is EXPIRED under the old formula; a stored LOSS at -1.0 is not reproduced.
    put = rec(direction="PUT", outcome="LOSS", actual_return=-1.0)
    assert bf.classify(put, signals, no_batches, no_raw).basis == bf.BASIS_UNKNOWN


def test_an_overwritten_spot_reads_the_batch_registered_by_closed_at() -> None:
    signals = [(date(2026, 9, 18), 111.0, EARLY, False)]       # overwritten after scoring
    batches = [(date(2026, 9, 18), 104.0, EARLY, False), (date(2026, 9, 18), 105.0, EARLY, False),
               (date(2026, 9, 18), 111.0, LATE, False)]
    ev = bf.classify(rec(), signals, lambda d: batches, no_raw)
    assert (ev.basis, ev.price, ev.proof) == (bf.BASIS_CAPTURE, 105.0, "capture batch registered by closed_at")


def test_no_recorded_spot_reproducing_the_return_is_unknown() -> None:
    signals = [(date(2026, 9, 18), 111.0, EARLY, False)]
    batches = [(date(2026, 9, 18), 105.0, LATE, False)]        # registered after closed_at: not what it read
    ev = bf.classify(rec(), signals, lambda d: batches, no_raw)
    assert ev.basis == bf.BASIS_UNKNOWN and ev.session == "2026-09-18" and ev.price is None


def test_a_schwab_derived_capture_or_batch_never_prices_a_row() -> None:
    ev = bf.classify(rec(), [(date(2026, 9, 18), 105.0, EARLY, True)], no_batches, no_raw)
    assert (ev.basis, ev.price) == (bf.BASIS_UNKNOWN, None) and "Schwab" in ev.proof
    batches = [(date(2026, 9, 18), 105.0, EARLY, True)]
    ev = bf.classify(rec(), [(date(2026, 9, 18), 111.0, EARLY, False)], lambda d: batches, no_raw)
    assert (ev.basis, ev.price) == (bf.BASIS_UNKNOWN, None)
    # A newer capture that may have existed is Schwab-derived: the row is not priced on it either.
    newer = [(date(2026, 9, 18), 105.0, LATE, True), (date(2026, 9, 17), 105.0, EARLY, False)]
    ev = bf.classify(rec(), newer, no_batches, no_raw)
    assert (ev.basis, ev.price) == (bf.BASIS_UNKNOWN, None) and "Schwab" in ev.proof


def test_a_capture_without_a_positive_spot_is_unknown() -> None:
    ev = bf.classify(rec(), [(date(2026, 9, 18), 0.0, EARLY, False)], no_batches, no_raw)
    assert ev.basis == bf.BASIS_UNKNOWN and "no positive spot" in ev.proof


def test_without_a_capture_the_yf_close_pulled_by_closed_at() -> None:
    raw = [(date(2026, 9, 18), 99.0, LATE, "SUCCESS"),       # pulled after scoring: not read then
           (date(2026, 9, 17), 105.0, EARLY, "SUCCESS"),
           (date(2026, 9, 17), 105.0, EARLY, "SUCCESS"),
           (date(2026, 9, 16), 70.0, EARLY, "SUCCESS")]
    ev = bf.classify(rec(), [], no_batches, lambda: raw)
    assert (ev.basis, ev.session, ev.price) == (bf.BASIS_RAW_CLOSE, "2026-09-17", 105.0)


@pytest.mark.parametrize("raw, why", [
    ([(date(2026, 9, 17), 105.0, EARLY, "SUCCESS"), (date(2026, 9, 17), 104.0, EARLY, "SUCCESS")], "differ"),
    ([(date(2026, 9, 17), 104.0, EARLY, "SUCCESS"), (date(2026, 9, 17), 105.0, EARLY, "SUCCESS")], "differ"),
    ([(date(2026, 9, 17), 105.0, EARLY, "QUARANTINED")], "quarantined"),
    ([(date(2026, 9, 17), 80.0, EARLY, "SUCCESS")], "does not reproduce"),
    ([(date(2026, 9, 17), 105.0, LATE, "SUCCESS")], "no stored price"),
    ([], "no stored price"),
])
def test_the_yf_leg_is_unknown_unless_one_value_reproduces(raw, why) -> None:
    ev = bf.classify(rec(), [], no_batches, lambda: raw)
    assert ev.basis == bf.BASIS_UNKNOWN and why in ev.proof


def test_an_out_of_the_money_row_is_consistent_with_any_out_of_the_money_spot() -> None:
    r = rec(direction="PUT", outcome="EXPIRED", actual_return=-1.0)
    ev = bf.classify(r, [(date(2026, 9, 17), 105.0, EARLY, False)], no_batches, no_raw)
    assert (ev.basis, ev.session) == (bf.BASIS_CAPTURE, "2026-09-17")
    wrong_side = bf.classify(r, [(date(2026, 9, 17), 95.0, EARLY, False)], no_batches, no_raw)
    assert wrong_side.basis == bf.BASIS_UNKNOWN


# ── run(): one transaction, settle_basis only ─────────────────────────────

def _db():
    eng = create_engine("sqlite://")
    with eng.begin() as c:
        c.execute(text("CREATE TABLE options_recommendations (id INTEGER PRIMARY KEY, ticker TEXT, "
                       "direction TEXT, strike REAL, expiry DATE, entry_price REAL, outcome TEXT, "
                       "actual_return REAL, closed_at TIMESTAMP, thesis TEXT, settle_basis TEXT)"))
        c.execute(text("CREATE TABLE options_daily_signals (ticker TEXT, signal_date DATE, "
                       "spot_price REAL, created_at TIMESTAMP, wing_iv_metadata TEXT)"))
        c.execute(text("CREATE TABLE options_capture_batches (ticker TEXT, snap_date DATE, "
                       "spot_price REAL, registered_at TIMESTAMP, spot_provider TEXT, clock_metadata TEXT)"))
        c.execute(text("CREATE TABLE raw_series (series_id TEXT, obs_date DATE, value REAL, "
                       "pull_timestamp TIMESTAMP, pull_status TEXT)"))
        rows = [
            (1, "AAA", "CALL", 100, "2026-09-18", 2.0, "WIN", 1.5, "2026-09-18 03:16:00", None),
            (2, "BBB", "PUT", 100, "2026-09-18", 2.0, "EXPIRED", -1.0, "2026-09-18 03:16:00", None),
            (3, "CCC", "CALL", 100, "2026-09-18", 2.0, "WIN", 1.5, "2026-09-18 03:16:00", None),
            (4, "AAA", "CALL", 100, "2027-01-15", 2.0, None, None, None, None),            # open
            (5, "AAA", "CALL", 100, "2026-12-10", 2.0, "WIN", 1.5, "2026-12-12 15:00:00", "settled_close"),
            (6, "DDD", "CALL", 100, "2026-09-18", 2.0, "WIN", 1.5, "2026-09-18 03:16:00", None),
            (7, "EEE", "CALL", 100, "2026-09-18", 2.0, "WIN", 1.5, "2026-09-18 03:16:00", None),
        ]
        c.execute(text("INSERT INTO options_recommendations VALUES (:i, :t, :d, :k, :e, :p, :o, :r, :c, "
                       "'thesis', :b)"),
                  [dict(zip(("i", "t", "d", "k", "e", "p", "o", "r", "c", "b"), r)) for r in rows])
        c.execute(text("INSERT INTO options_daily_signals VALUES ('AAA', '2026-09-18', 105.0, "
                       "'2026-09-17 20:00:00', NULL), ('BBB', '2026-09-17', 120.0, '2026-09-17 20:00:00', NULL), "
                       "('CCC', '2026-09-18', 111.0, '2026-09-17 20:00:00', NULL), "
                       # Schwab by the row's own metadata, and by a Schwab batch of the same day.
                       "('DDD', '2026-09-18', 105.0, '2026-09-17 20:00:00', '{\"source\": \"schwab\"}'), "
                       "('EEE', '2026-09-18', 105.0, '2026-09-17 20:00:00', NULL)"))
        c.execute(text("INSERT INTO options_capture_batches VALUES ('EEE', '2026-09-18', 105.0, "
                       "'2026-09-17 20:00:00', 'schwab', NULL), ('CCC', '2026-09-18', 105.0, "
                       "'2026-09-17 20:00:00', NULL, '{\"provider\": \"schwab\"}')"))
    return eng


def _table(eng):
    with eng.connect() as c:
        return [tuple(r) for r in c.execute(text("SELECT * FROM options_recommendations ORDER BY id"))]


def test_dry_run_writes_nothing() -> None:
    eng = _db()
    before = _table(eng)
    summary, evidence, code = bf.run(eng, expect=5, apply=False)
    assert code == 0 and _table(eng) == before
    assert summary["by_basis"] == {bf.BASIS_CAPTURE: 2, bf.BASIS_UNKNOWN: 3}
    by_id = {e.id: e for e in evidence}
    assert {i: e.basis for i, e in by_id.items()} == {
        1: bf.BASIS_CAPTURE, 2: bf.BASIS_CAPTURE, 3: bf.BASIS_UNKNOWN, 6: bf.BASIS_UNKNOWN, 7: bf.BASIS_UNKNOWN}
    # Schwab-derived rows (6: its own metadata; 7: a Schwab batch that day) carry no price, and the
    # Schwab batch that would reproduce row 3 is not used either.
    assert by_id[6].price is None and by_id[7].price is None and by_id[3].price is None
    assert "Schwab" in by_id[6].proof and "Schwab" in by_id[7].proof


def test_apply_writes_settle_basis_only_on_scored_rows_without_one() -> None:
    eng = _db()
    before = _table(eng)
    summary, _, code = bf.run(eng, expect=5, apply=True)
    after = _table(eng)
    assert code == 0 and summary["written"] == 5 and summary["table_after"] == summary["table_before"]
    assert [r[-1] for r in after] == [bf.BASIS_CAPTURE, bf.BASIS_CAPTURE, bf.BASIS_UNKNOWN, None, "settled_close",
                                      bf.BASIS_UNKNOWN, bf.BASIS_UNKNOWN]
    assert [r[:-1] for r in after] == [r[:-1] for r in before]    # no other column changed
    assert summary["scored_with_basis"] == 6
    # Re-running finds nothing left to backfill.
    assert bf.run(eng, expect=0, apply=False)[2] == 0


def test_a_wrong_count_writes_nothing() -> None:
    eng = _db()
    before = _table(eng)
    summary, _, code = bf.run(eng, expect=771, apply=True)
    assert code == 4 and "refused" in summary and _table(eng) == before


def test_a_table_changed_since_the_dry_read_rolls_back(monkeypatch) -> None:
    eng = _db()
    before = _table(eng)
    real = bf.table_fingerprint
    calls = {"n": 0}

    def drifting(conn):
        calls["n"] += 1
        fp = real(conn)
        return fp if calls["n"] == 1 else {**fp, "sha256": "changed"}

    monkeypatch.setattr(bf, "table_fingerprint", drifting)
    summary, _, code = bf.run(eng, expect=5, apply=True)
    assert code == 3 and "changed" in summary["error"] and _table(eng) == before


@pytest.mark.parametrize("drift_call", [2, 3])   # 2: re-read under the lock; 3: after the UPDATEs
def test_each_fingerprint_check_rolls_back_on_its_own(monkeypatch, drift_call) -> None:
    eng = _db()
    before = _table(eng)
    real = bf.table_fingerprint
    calls = {"n": 0}

    def drifting(conn):
        calls["n"] += 1
        fp = real(conn)
        return {**fp, "sha256": "changed"} if calls["n"] == drift_call else fp

    monkeypatch.setattr(bf, "table_fingerprint", drifting)
    summary, _, code = bf.run(eng, expect=5, apply=True)
    assert code == 3 and _table(eng) == before


def test_an_open_row_is_never_written(monkeypatch) -> None:
    eng = _db()
    before = _table(eng)
    real_derive = bf.derive
    monkeypatch.setattr(bf, "derive", lambda conn: [*real_derive(conn),
                                                    bf.Evidence(4, bf.BASIS_UNKNOWN, None, None, "open row")])
    _summary, _, code = bf.run(eng, expect=6, apply=True)
    assert code == 6 and _table(eng) == before


def test_apply_needs_an_evidence_file() -> None:
    with pytest.raises(SystemExit):
        bf.main(["--expect", "771", "--apply"])


def test_a_short_write_rolls_back(monkeypatch) -> None:
    eng = _db()
    before = _table(eng)
    real_derive = bf.derive

    def derive_plus_ghost(conn):
        return [*real_derive(conn), bf.Evidence(99, bf.BASIS_UNKNOWN, None, None, "not a row")]

    monkeypatch.setattr(bf, "derive", derive_plus_ghost)
    _summary, _, code = bf.run(eng, expect=6, apply=True)
    assert code == 6 and _table(eng) == before


# ── the values match the migration and the schema ─────────────────────────

def test_legacy_values_match_the_migration_and_schema() -> None:
    from migrations.versions import opt_rec_basis_legacy_20261212 as mig
    from trading import options_tracker as ot

    assert set(bf.LEGACY_BASES) == set(mig.LEGACY_BASES)
    assert set(ot.SETTLE_BASES) == set(mig.LIVE_BASES)
    assert not set(bf.LEGACY_BASES) & set(ot.SETTLE_BASES)
    repo = pathlib.Path(__file__).resolve().parent.parent
    schema = (repo / "schema.sql").read_text(encoding="utf-8")
    for basis in (*mig.LIVE_BASES, *mig.LEGACY_BASES):
        assert f"'{basis}'" in schema and f"'{basis}'" in mig._WIDE_CHECK
    for basis in mig.LIVE_BASES:
        assert f"'{basis}'" in mig._LIVE_CHECK
    for basis in mig.LEGACY_BASES:
        assert f"'{basis}'" not in mig._LIVE_CHECK
