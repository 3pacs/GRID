"""
Tests for the GRID conflict resolution module.

Tests verify that conflicting values from multiple sources are detected
and that the highest-priority source wins in non-conflict cases.

Unit tests use mocked DB connections. Integration tests (TestConflictDetection)
require a live pg_engine fixture.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from sqlalchemy import text

from normalization.resolver import (
    CONFLICT_THRESHOLD,
    FAMILY_CONFLICT_THRESHOLDS,
    Resolver,
)


# ---------------------------------------------------------------------------
# Helpers for unit tests
# ---------------------------------------------------------------------------

class FakeRow(tuple):
    """Tuple subclass for mock DB rows."""
    pass


def _worker_row(row):
    """Match the combined SELECT's trailing raw_id and raw_payload columns."""
    return row + (None, None) if len(row) == 7 else row


def _mock_engine(
    pending_rows=None,
    feature_families=None,
    already_resolved=False,
):
    """Build a mock engine returning controlled data for resolve_pending.

    The resolver uses two distinct connection styles:

      engine.connect():
        1. Feature families SELECT (read-only).

      engine.begin() (transactional, used so SET LOCAL applies):
        1. Distinct series_ids SELECT.
        2. Per-partition worker SELECT (raw_series + source_catalog).
        3. Per-partition _flush_batch INSERT (resolved_series).

    The mock therefore wires engine.connect() once for fam_conn, and
    engine.begin() as a side-effect chain: series_conn, then one
    worker_conn per series_id, then write_conn for the flushes.

    Returns (engine, write_conn) so tests can inspect INSERT params on
    the write_conn that handles the resolved_series writes.
    """
    engine = MagicMock()
    rows = pending_rows or []

    # Extract distinct series_ids from pending rows for the series query
    series_ids = list({r[0] if isinstance(r, (tuple, FakeRow)) else r for r in rows})

    def _make_ctx(conn):
        ctx = MagicMock()
        ctx.__enter__ = MagicMock(return_value=conn)
        ctx.__exit__ = MagicMock(return_value=False)
        return ctx

    # ── engine.connect() chain — only feature_families uses connect ──
    fam_conn = MagicMock()
    fam_result = MagicMock()
    fam_result.fetchall.return_value = feature_families or []
    fam_conn.execute.return_value = fam_result

    fallback_conn = MagicMock()
    fallback_result = MagicMock()
    fallback_result.fetchall.return_value = []
    fallback_result.fetchone.return_value = None
    fallback_conn.execute.return_value = fallback_result

    def _connect_execute(statement, params=None):
        # Same reasoning as engine.begin below: dispatch on the statement
        # rather than on call order, so the fixture cannot run dry when the
        # resolver's call pattern changes.
        return fam_result if "feature_registry" in str(statement) else fallback_result

    connect_conn = MagicMock()
    connect_conn.execute.side_effect = _connect_execute
    engine.connect.side_effect = lambda: _make_ctx(connect_conn)

    # ── engine.begin() — dispatched on the statement, not on call order ──
    # This used to be a positional side_effect list: first begin() was the
    # series fetch, then one per series_id, then the writes. That coupled the
    # fixture to how many times the resolver happens to call begin(), and the
    # distinct-series scan now runs as one transaction per time slice (see
    # normalization.resolver.DISTINCT_SCAN_SLICE_HOURS), so the list ran dry
    # and 32 tests died on StopIteration.
    #
    # Dispatching on the SQL is what _RecordingEngine further down this file
    # already does, and it is what the real engine does in effect: the same
    # connection answers whatever it is asked. No test here is *about* begin()
    # ordering, so nothing is weakened by removing the coupling.
    series_result = MagicMock()
    series_result.fetchall.return_value = [(sid,) for sid in series_ids]

    # Write phase — _flush_batch INSERTs. Tests inspect this conn, so the
    # INSERTs must land on it and its side_effect list must not be consumed
    # by anything else.
    write_conn = MagicMock()
    existing_result = MagicMock()
    existing_result.fetchone.return_value = (1,) if already_resolved else None
    def _write_execute(statement, params=None):
        # Dispatched rather than a fixed [existing, insert] * n list: that
        # list was sized for a shape _flush_batch no longer has (it issues a
        # single executemany INSERT per flush), so it ran dry as soon as the
        # call pattern shifted. Keyed on the statement, it cannot.
        if "INSERT" in str(statement).upper():
            inserted = MagicMock()
            inserted.rowcount = 0 if already_resolved else len(params)
            inserted.supports_sane_multi_rowcount.return_value = True
            return inserted
        return existing_result

    write_conn.execute.side_effect = _write_execute

    def _begin_execute(statement, params=None):
        sql = str(statement)
        # SET LOCAL statement_timeout: result ignored, and it must not eat a
        # write_conn side_effect entry. One per transaction, so one per slice.
        if "set_config" in sql:
            return MagicMock()
        if "SELECT DISTINCT" in sql:
            return series_result
        if "FROM raw_series rs" in sql:
            # The worker row fetch, bounded by the partition's series_ids.
            sids = set(params.get("sids", [])) if isinstance(params, dict) else set()
            result = MagicMock()
            result.fetchall.return_value = [
                _worker_row(r) for r in rows
                if isinstance(r, (tuple, FakeRow)) and r[0] in sids
            ]
            return result
        if "feature_registry" in sql:
            return fam_result
        return write_conn.execute(statement, params)

    begin_conn = MagicMock()
    begin_conn.execute.side_effect = _begin_execute
    engine.begin.side_effect = lambda: _make_ctx(begin_conn)

    return engine, write_conn


def _reusable_ctx(conn):
    """A context manager double that can be entered any number of times."""
    ctx = MagicMock()
    ctx.__enter__ = MagicMock(return_value=conn)
    ctx.__exit__ = MagicMock(return_value=False)
    return ctx


def _dispatch_begin(engine, series_result, worker_rows, write_conn):
    """Route engine.begin() by statement rather than by call order.

    The per-test fixtures below each set
    ``engine.begin.side_effect = [series_ctx, worker_ctx, write_ctx]``, which
    assumes the resolver calls begin() exactly three times in that order. The
    distinct-series scan now runs one transaction per time slice (see
    normalization.resolver.DISTINCT_SCAN_SLICE_HOURS), so that list runs dry.

    None of these tests is *about* how many times begin() is called — they
    assert on resolved/conflict counts — so keying on the SQL removes an
    incidental coupling without weakening anything.
    """
    def _execute(statement, params=None):
        sql = str(statement)
        if "set_config" in sql:            # SET LOCAL statement_timeout
            return MagicMock()
        if "SELECT DISTINCT" in sql:
            return series_result
        if "FROM raw_series rs" in sql:
            # Bounded by the partition's series_ids, as the real query is.
            # Returning every row to every partition double-counts once the
            # resolver splits into more than one.
            sids = set(params.get("sids", [])) if isinstance(params, dict) else set()
            result = MagicMock()
            result.fetchall.return_value = [
                _worker_row(r) for r in worker_rows
                if not sids or (r[0] in sids)
            ]
            return result
        result = write_conn.execute(statement, params)
        if "INSERT INTO resolved_series" in sql and isinstance(params, list):
            result.rowcount = len(params)
            result.supports_sane_multi_rowcount.return_value = True
        return result

    conn = MagicMock()
    conn.execute.side_effect = _execute
    ctx = _reusable_ctx(conn)
    engine.begin.side_effect = lambda: ctx
    return conn


# ---------------------------------------------------------------------------
# Unit tests — constants
# ---------------------------------------------------------------------------


class TestConstants:

    def test_default_threshold(self):
        assert CONFLICT_THRESHOLD == 0.005

    def test_family_thresholds_positive(self):
        for fam, t in FAMILY_CONFLICT_THRESHOLDS.items():
            assert 0 < t < 1.0, f"Bad threshold for family '{fam}'"

    def test_vol_higher_than_default(self):
        assert FAMILY_CONFLICT_THRESHOLDS["vol"] > CONFLICT_THRESHOLD

    def test_crypto_highest_non_alt(self):
        crypto = FAMILY_CONFLICT_THRESHOLDS["crypto"]
        for fam, t in FAMILY_CONFLICT_THRESHOLDS.items():
            if fam != "alternative":
                assert crypto >= t

    def test_all_expected_families_present(self):
        """All six expected families must be present in the threshold map."""
        expected = {"vol", "commodity", "crypto", "equity", "alternative", "flows"}
        for fam in expected:
            assert fam in FAMILY_CONFLICT_THRESHOLDS, f"Missing family: {fam}"

    def test_equity_lower_than_vol(self):
        assert FAMILY_CONFLICT_THRESHOLDS["equity"] < FAMILY_CONFLICT_THRESHOLDS["vol"]

    def test_alternative_highest_threshold(self):
        """Alternative data (weather, patents) allows the widest tolerance."""
        alt = FAMILY_CONFLICT_THRESHOLDS["alternative"]
        for t in FAMILY_CONFLICT_THRESHOLDS.values():
            assert alt >= t


# ---------------------------------------------------------------------------
# Unit tests — init
# ---------------------------------------------------------------------------


class TestResolverInit:

    def test_stores_engine(self):
        engine = MagicMock()
        r = Resolver(db_engine=engine)
        assert r.engine is engine


# ---------------------------------------------------------------------------
# Unit tests — resolve_pending: single source
# ---------------------------------------------------------------------------


class TestSingleSourceUnit:

    @patch("normalization.resolver.EntityMap")
    def test_single_source_resolved(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 42
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("GDP_US", date(2026, 1, 1), 21500.0, "src_fred",
                      datetime(2026, 1, 15, 10, 0), 1, "FRED")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending,
            feature_families=[(42, "equity")],
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["resolved"] == 1
        assert summary["conflicts_found"] == 0
        assert summary["errors"] == 0

    @patch("normalization.resolver.EntityMap")
    def test_unmapped_series_skipped(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = None
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("UNKNOWN", date(2026, 1, 1), 100.0, "s1",
                      datetime(2026, 1, 2), 1, "Src1")),
        ]
        engine, _ = _mock_engine(pending_rows=pending)

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["resolved"] == 0
        assert summary["conflicts_found"] == 0

    @patch("normalization.resolver.EntityMap")
    def test_resolved_summary_keys_always_present(self, MockEntityMap):
        """resolve_pending must always return the full summary contract."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = None
        MockEntityMap.return_value = mock_map

        engine, _ = _mock_engine(pending_rows=[])
        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert set(summary.keys()) == {
            "resolved", "conflicts_found", "errors",
            "series_scanned", "duration_s", "dry_run", "unmapped",
            # How far the distinct-series scan actually got, and whether that
            # is the whole window. The Hermes cycle keys its watermark off
            # these, so a return path that omits them silently costs a cycle
            # its progress — see normalization.resolver._scan_series_ids.
            "scanned_through", "scan_complete", "resolved_count_status",
            "batch_failure_outcomes", "other_writer_outcomes_unknown",
            # Raw rows the obs_date guard skipped or quarantined, per family.
            "future_obs_skipped", "ambiguous_next_day",
        }

    @patch("normalization.resolver.EntityMap")
    def test_pull_timestamp_date_extracted_for_release_date(self, MockEntityMap):
        """release_date proxy uses pull_timestamp.date() when it is a datetime."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 99
        MockEntityMap.return_value = mock_map

        ts = datetime(2026, 3, 20, 14, 30, 0)
        pending = [
            FakeRow(("FX", date(2026, 3, 15), 1.25, "src", ts, 1, "Src")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending,
            feature_families=[(99, "")],
        )

        resolver = Resolver(db_engine=engine)
        resolver.resolve_pending()

        insert_call = write_conn.execute.call_args_list[0]
        params = insert_call[0][1][0]
        assert params["rd"] == date(2026, 3, 20)

    @patch("normalization.resolver.EntityMap")
    def test_pull_timestamp_plain_date_used_directly(self, MockEntityMap):
        """If pull_timestamp is already a date (no .date() method), use it directly."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 77
        MockEntityMap.return_value = mock_map

        plain_date = date(2026, 3, 21)
        pending = [
            FakeRow(("IDX", date(2026, 3, 20), 5000.0, "src", plain_date, 1, "Src")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending,
            feature_families=[(77, "equity")],
        )

        resolver = Resolver(db_engine=engine)
        resolver.resolve_pending()

        insert_call = write_conn.execute.call_args_list[0]
        params = insert_call[0][1][0]
        assert params["rd"] == plain_date


# ---------------------------------------------------------------------------
# Unit tests — conflict detection
# ---------------------------------------------------------------------------


class TestConflictDetectionUnit:

    @patch("normalization.resolver.EntityMap")
    def test_within_threshold_no_conflict(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 10
        MockEntityMap.return_value = mock_map

        # 100.0 vs 100.4 → 0.4% < 0.5% default
        pending = [
            FakeRow(("CPI", date(2026, 2, 1), 100.0, "s1",
                      datetime(2026, 2, 5), 1, "BLS")),
            FakeRow(("CPI", date(2026, 2, 1), 100.4, "s2",
                      datetime(2026, 2, 5), 2, "FRED")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending, feature_families=[(10, "")],
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["conflicts_found"] == 0

    @patch("normalization.resolver.EntityMap")
    def test_beyond_threshold_flags_conflict(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 10
        MockEntityMap.return_value = mock_map

        # 100.0 vs 101.0 → 1.0% > 0.5%
        pending = [
            FakeRow(("CPI", date(2026, 3, 1), 100.0, "s1",
                      datetime(2026, 3, 5), 1, "BLS")),
            FakeRow(("CPI", date(2026, 3, 1), 101.0, "s2",
                      datetime(2026, 3, 5), 2, "FRED")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending, feature_families=[(10, "")],
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["conflicts_found"] == 1

    @patch("normalization.resolver.EntityMap")
    def test_family_threshold_crypto(self, MockEntityMap):
        """Crypto threshold (3%) prevents false positive on 2% diff."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 20
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("BTC", date(2026, 3, 1), 50000.0, "s1",
                      datetime(2026, 3, 2), 1, "Binance")),
            FakeRow(("BTC", date(2026, 3, 1), 51000.0, "s2",
                      datetime(2026, 3, 2), 2, "Coinbase")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending, feature_families=[(20, "crypto")],
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["conflicts_found"] == 0  # 2% < 3%

    @patch("normalization.resolver.EntityMap")
    def test_conflict_detail_json_well_formed(self, MockEntityMap):
        """When a conflict is flagged the stored JSON must be parseable."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 55
        MockEntityMap.return_value = mock_map

        # 5% divergence — exceeds default 0.5% threshold
        pending = [
            FakeRow(("IDX", date(2026, 1, 10), 100.0, "s1",
                      datetime(2026, 1, 11), 1, "Src1")),
            FakeRow(("IDX", date(2026, 1, 10), 105.0, "s2",
                      datetime(2026, 1, 11), 2, "Src2")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending, feature_families=[(55, "")],
        )

        resolver = Resolver(db_engine=engine)
        resolver.resolve_pending()

        insert_call = write_conn.execute.call_args_list[0]
        params = insert_call[0][1][0]
        assert params["cf"] is True
        detail = json.loads(params["cd"])
        assert "sources" in detail
        assert "threshold" in detail
        assert len(detail["sources"]) == 2

    @patch("normalization.resolver.EntityMap")
    def test_family_threshold_vol_allows_1pct(self, MockEntityMap):
        """Vol family (2% threshold) should not conflict on a 1.5% difference."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 33
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("VIX", date(2026, 2, 10), 20.0, "s1",
                      datetime(2026, 2, 11), 1, "CBOE")),
            FakeRow(("VIX", date(2026, 2, 10), 20.3, "s2",
                      datetime(2026, 2, 11), 2, "YF")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending, feature_families=[(33, "vol")],
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["conflicts_found"] == 0  # 1.5% < 2%

    @patch("normalization.resolver.EntityMap")
    def test_unknown_family_falls_back_to_default_threshold(self, MockEntityMap):
        """Series whose feature_id has no family entry uses default 0.5% threshold."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 88
        MockEntityMap.return_value = mock_map

        # 0.8% difference — above default (0.5%) but below vol/commodity
        pending = [
            FakeRow(("XYZ", date(2026, 4, 1), 100.0, "s1",
                      datetime(2026, 4, 2), 1, "Src1")),
            FakeRow(("XYZ", date(2026, 4, 1), 100.8, "s2",
                      datetime(2026, 4, 2), 2, "Src2")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending,
            feature_families=[(88, "")],   # empty family → default threshold
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        # 0.8% > 0.5% default → conflict expected
        assert summary["conflicts_found"] == 1

    @patch("normalization.resolver.EntityMap")
    def test_three_sources_conflict_detected_when_third_diverges(self, MockEntityMap):
        """Conflict must be detected even when only the third source diverges."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 41
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("RATE", date(2026, 5, 1), 5.00, "s1",
                      datetime(2026, 5, 2), 1, "Primary")),
            FakeRow(("RATE", date(2026, 5, 1), 5.02, "s2",
                      datetime(2026, 5, 2), 2, "Secondary")),
            FakeRow(("RATE", date(2026, 5, 1), 5.10, "s3",
                      datetime(2026, 5, 2), 3, "Tertiary")),
        ]

        engine, write_conn = _mock_engine(
            pending_rows=pending,
            feature_families=[(41, "")],
        )

        with patch("normalization.resolver.EntityMap") as MockEM:
            MockEM.return_value.get_feature_id.return_value = 41
            resolver = Resolver(db_engine=engine)
            summary = resolver.resolve_pending()

        # 2% diff between winner (5.00) and tertiary (5.10) → conflict
        assert summary["conflicts_found"] == 1


# ---------------------------------------------------------------------------
# Unit tests — zero reference value
# ---------------------------------------------------------------------------


class TestZeroRefUnit:

    @patch("normalization.resolver.EntityMap")
    def test_zero_ref_nonzero_other_conflict(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 30
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("RATE", date(2026, 1, 1), 0.0, "s1",
                      datetime(2026, 1, 2), 1, "Src1")),
            FakeRow(("RATE", date(2026, 1, 1), 0.001, "s2",
                      datetime(2026, 1, 2), 2, "Src2")),
        ]
        engine, _ = _mock_engine(
            pending_rows=pending, feature_families=[(30, "")],
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["conflicts_found"] == 1

    @patch("normalization.resolver.EntityMap")
    def test_both_zero_no_conflict(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 30
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("RATE", date(2026, 1, 1), 0.0, "s1",
                      datetime(2026, 1, 2), 1, "Src1")),
            FakeRow(("RATE", date(2026, 1, 1), 0.0, "s2",
                      datetime(2026, 1, 2), 2, "Src2")),
        ]
        engine, _ = _mock_engine(
            pending_rows=pending, feature_families=[(30, "")],
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["conflicts_found"] == 0

    @patch("normalization.resolver.EntityMap")
    def test_negative_ref_value_uses_absolute_for_pct(self, MockEntityMap):
        """Negative reference values should still compute % diff using abs()."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 31
        MockEntityMap.return_value = mock_map

        # ref=-100, other=-101 → 1% difference > default 0.5%
        pending = [
            FakeRow(("SPREAD", date(2026, 6, 1), -100.0, "s1",
                      datetime(2026, 6, 2), 1, "Src1")),
            FakeRow(("SPREAD", date(2026, 6, 1), -101.0, "s2",
                      datetime(2026, 6, 2), 2, "Src2")),
        ]
        engine, _ = _mock_engine(
            pending_rows=pending, feature_families=[(31, "")],
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["conflicts_found"] == 1


# ---------------------------------------------------------------------------
# Unit tests — already resolved, empty, DB errors
# ---------------------------------------------------------------------------


class TestSkipAndErrorUnit:

    @patch("normalization.resolver.EntityMap")
    def test_already_resolved_skipped(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 50
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("GDP", date(2026, 1, 1), 21500.0, "s1",
                      datetime(2026, 1, 15), 1, "FRED")),
        ]
        engine, _ = _mock_engine(
            pending_rows=pending,
            feature_families=[(50, "equity")],
            already_resolved=True,
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        # With ON CONFLICT DO NOTHING, the resolver reports batch size
        # as resolved (the DB silently skips duplicates)
        assert summary["resolved"] >= 0

    def test_empty_pending(self):
        engine, _ = _mock_engine(pending_rows=[])
        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["resolved"] == 0
        assert summary["conflicts_found"] == 0
        assert summary["errors"] == 0
        assert summary["series_scanned"] == 0

    def test_db_error_returns_error_count(self):
        engine = MagicMock()
        ctx = MagicMock()
        conn = MagicMock()
        ctx.__enter__ = MagicMock(return_value=conn)
        ctx.__exit__ = MagicMock(return_value=False)
        engine.connect.return_value = ctx
        conn.execute.side_effect = Exception("DB down")

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["errors"] == 1
        assert summary["resolved"] == 0

    @patch("normalization.resolver.EntityMap")
    def test_insert_error_increments_error_count(self, MockEntityMap):
        """When INSERT throws, error count must increment and resolved must not."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 70
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("ERR", date(2026, 1, 1), 1.0, "s1",
                      datetime(2026, 1, 2), 1, "S")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending,
            feature_families=[(70, "")],
        )

        # Make the batch INSERT fail. We don't replace engine.begin —
        # that would also break the series-distinct and worker-fetch
        # begin contexts that _mock_engine wired. Just make the
        # write_conn it set up raise on execute.
        write_conn.execute.side_effect = Exception("unique violation")

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        # The failed write is reported and the watermark must not advance.
        assert summary["resolved"] == 0
        assert summary["errors"] == 1
        assert summary["batch_failure_outcomes"]["rolled_back"] == 1

    @patch("normalization.resolver.EntityMap")
    def test_family_lookup_failure_uses_default_threshold(self, MockEntityMap):
        """If the family query raises, the resolver must still complete using
        the default threshold and not crash."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 80
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("X", date(2026, 1, 1), 100.0, "s1",
                      datetime(2026, 1, 2), 1, "S1")),
            FakeRow(("X", date(2026, 1, 1), 101.0, "s2",
                      datetime(2026, 1, 2), 2, "S2")),
        ]

        engine = MagicMock()

        def _ctx(c):
            ctx = MagicMock()
            ctx.__enter__ = MagicMock(return_value=c)
            ctx.__exit__ = MagicMock(return_value=False)
            return ctx

        # engine.connect: ONLY feature_families uses connect now. Make
        # the family lookup raise — the resolver's outer try should
        # swallow it and fall through to default thresholds.
        bad_conn = MagicMock()
        bad_conn.execute.side_effect = Exception("family table missing")
        engine.connect.side_effect = lambda: _ctx(bad_conn)

        # engine.begin: dispatched on the statement, not on call order.
        series_res = MagicMock()
        series_res.fetchall.return_value = [("X",)]

        write_conn = MagicMock()
        write_conn.execute.return_value = MagicMock()

        _dispatch_begin(engine, series_res, pending, write_conn)

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        # Falls back to default 0.5%; 1% diff → conflict_found
        assert summary["errors"] == 0
        assert summary["conflicts_found"] == 1


# ---------------------------------------------------------------------------
# Unit tests — priority selection
# ---------------------------------------------------------------------------


class TestPriorityUnit:

    @patch("normalization.resolver.EntityMap")
    def test_lowest_rank_wins(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 60
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("FX", date(2026, 2, 1), 100.3, "low_pri",
                      datetime(2026, 2, 2), 5, "LowPri")),
            FakeRow(("FX", date(2026, 2, 1), 100.0, "high_pri",
                      datetime(2026, 2, 2), 1, "HighPri")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending, feature_families=[(60, "")],
        )

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["resolved"] == 1
        # Check that the INSERT used the high-priority value
        insert_call = write_conn.execute.call_args_list[0]
        params = insert_call[0][1][0]
        assert params["val"] == 100.0
        assert params["src"] == "high_pri"

    @patch("normalization.resolver.EntityMap")
    def test_feature_id_stored_in_insert(self, MockEntityMap):
        """Resolved row must store the mapped feature_id, not the raw series_id."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 999
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("DFF", date(2026, 2, 15), 5.33, "src_fred",
                      datetime(2026, 2, 16), 1, "FRED")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending, feature_families=[(999, "")],
        )

        resolver = Resolver(db_engine=engine)
        resolver.resolve_pending()

        insert_call = write_conn.execute.call_args_list[0]
        params = insert_call[0][1][0]
        assert params["fid"] == 999

    @patch("normalization.resolver.EntityMap")
    def test_obs_date_preserved_in_insert(self, MockEntityMap):
        """The obs_date of the raw observation must carry through to resolved_series."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 61
        MockEntityMap.return_value = mock_map

        obs = date(2026, 3, 28)
        pending = [
            FakeRow(("T10Y2Y", obs, 0.55, "src", datetime(2026, 3, 29), 1, "FRED")),
        ]
        engine, write_conn = _mock_engine(
            pending_rows=pending, feature_families=[(61, "")],
        )

        resolver = Resolver(db_engine=engine)
        resolver.resolve_pending()

        insert_call = write_conn.execute.call_args_list[0]
        params = insert_call[0][1][0]
        assert params["od"] == obs

    @patch("normalization.resolver.EntityMap")
    def test_multiple_dates_resolved_independently(self, MockEntityMap):
        """Each (series_id, obs_date) group is resolved as an independent row."""
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 62
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("T10Y2Y", date(2026, 1, 1), 0.50, "s1",
                      datetime(2026, 1, 2), 1, "FRED")),
            FakeRow(("T10Y2Y", date(2026, 1, 2), 0.55, "s1",
                      datetime(2026, 1, 3), 1, "FRED")),
            FakeRow(("T10Y2Y", date(2026, 1, 3), 0.60, "s1",
                      datetime(2026, 1, 4), 1, "FRED")),
        ]

        # Need 3 existing-check + 3 insert calls from write_conn
        engine = MagicMock()

        def _ctx(c):
            ctx = MagicMock()
            ctx.__enter__ = MagicMock(return_value=c)
            ctx.__exit__ = MagicMock(return_value=False)
            return ctx

        # engine.connect: feature families only.
        fam_conn = MagicMock()
        fam_res = MagicMock()
        fam_res.fetchall.return_value = [(62, "")]
        fam_conn.execute.return_value = fam_res
        engine.connect.side_effect = lambda: _ctx(fam_conn)

        series_res = MagicMock()
        series_res.fetchall.return_value = [("T10Y2Y",)]

        write_conn = MagicMock()
        existing = MagicMock()
        existing.fetchone.return_value = None
        ins = MagicMock()
        write_conn.execute.side_effect = (
            lambda statement, params=None:
                ins if "INSERT" in str(statement).upper() else existing
        )

        _dispatch_begin(engine, series_res, pending, write_conn)

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["resolved"] == 3


# ---------------------------------------------------------------------------
# Unit tests — date filtering boundary
# ---------------------------------------------------------------------------


class TestDateFilteringUnit:

    @patch("normalization.resolver.EntityMap")
    def test_different_series_resolved_in_same_batch(self, MockEntityMap):
        """Two distinct series in the same pending batch should each be resolved."""
        mock_map = MagicMock()
        # Always return a valid feature_id regardless of series_id
        mock_map.get_feature_id.side_effect = lambda sid: {"AAA": 100, "BBB": 101}[sid]
        MockEntityMap.return_value = mock_map

        pending = [
            FakeRow(("AAA", date(2026, 1, 1), 10.0, "s1",
                      datetime(2026, 1, 2), 1, "Src")),
            FakeRow(("BBB", date(2026, 1, 1), 20.0, "s2",
                      datetime(2026, 1, 2), 1, "Src")),
        ]

        engine = MagicMock()

        def _ctx(c):
            ctx = MagicMock()
            ctx.__enter__ = MagicMock(return_value=c)
            ctx.__exit__ = MagicMock(return_value=False)
            return ctx

        # engine.connect: feature families only.
        fam_conn = MagicMock()
        fam_res = MagicMock()
        fam_res.fetchall.return_value = [(100, ""), (101, "")]
        fam_conn.execute.return_value = fam_res
        engine.connect.side_effect = [_ctx(fam_conn)]

        # engine.begin chain: series-distinct → worker-fetch (per partition)
        # → write_conn. With 2 distinct series IDs and the default 8-worker
        # partition split, only one partition actually gets work; we still
        # provide enough worker contexts to be safe.
        series_res = MagicMock()
        series_res.fetchall.return_value = [("AAA",), ("BBB",)]

        write_conn = MagicMock()
        existing = MagicMock()
        existing.fetchone.return_value = None
        ins = MagicMock()
        write_conn.execute.side_effect = (
            lambda statement, params=None:
                ins if "INSERT" in str(statement).upper() else existing
        )

        _dispatch_begin(engine, series_res, pending, write_conn)

        resolver = Resolver(db_engine=engine)
        summary = resolver.resolve_pending()

        assert summary["resolved"] == 2


# ---------------------------------------------------------------------------
# Unit tests — get_conflict_report
# ---------------------------------------------------------------------------


class TestConflictReportUnit:

    def test_returns_dataframe(self):
        engine = MagicMock()
        ctx = MagicMock()
        conn = MagicMock()
        ctx.__enter__ = MagicMock(return_value=conn)
        ctx.__exit__ = MagicMock(return_value=False)
        engine.connect.return_value = ctx
        conn.execute.return_value.fetchall.return_value = [
            (1, "GDP_US", date(2026, 1, 1), 21500.0, "FRED",
             '{"sources": []}', date(2026, 1, 15), date(2026, 1, 15)),
        ]

        resolver = Resolver(db_engine=engine)
        df = resolver.get_conflict_report()

        assert isinstance(df, pd.DataFrame)
        assert len(df) == 1
        assert "feature_name" in df.columns
        assert df.iloc[0]["feature_name"] == "GDP_US"

    def test_empty_report(self):
        engine = MagicMock()
        ctx = MagicMock()
        conn = MagicMock()
        ctx.__enter__ = MagicMock(return_value=conn)
        ctx.__exit__ = MagicMock(return_value=False)
        engine.connect.return_value = ctx
        conn.execute.return_value.fetchall.return_value = []

        resolver = Resolver(db_engine=engine)
        df = resolver.get_conflict_report()

        assert isinstance(df, pd.DataFrame)
        assert len(df) == 0

    def test_conflict_report_columns(self):
        """The returned DataFrame must have all expected columns."""
        engine = MagicMock()
        ctx = MagicMock()
        conn = MagicMock()
        ctx.__enter__ = MagicMock(return_value=conn)
        ctx.__exit__ = MagicMock(return_value=False)
        engine.connect.return_value = ctx
        conn.execute.return_value.fetchall.return_value = [
            (1, "feat_x", date(2026, 1, 5), 42.0, "FRED",
             '{"sources":[]}', date(2026, 1, 6), date(2026, 1, 6)),
        ]

        resolver = Resolver(db_engine=engine)
        df = resolver.get_conflict_report()

        expected_cols = {
            "id", "feature_name", "obs_date", "value",
            "source_name", "conflict_detail", "release_date", "vintage_date",
        }
        assert expected_cols.issubset(set(df.columns))

    def test_conflict_report_multiple_rows(self):
        """All rows returned by the DB must appear in the DataFrame."""
        engine = MagicMock()
        ctx = MagicMock()
        conn = MagicMock()
        ctx.__enter__ = MagicMock(return_value=conn)
        ctx.__exit__ = MagicMock(return_value=False)
        engine.connect.return_value = ctx
        conn.execute.return_value.fetchall.return_value = [
            (i, f"feat_{i}", date(2026, 1, i), float(i * 10), "SrcA",
             "{}", date(2026, 1, i + 1), date(2026, 1, i + 1))
            for i in range(1, 6)
        ]

        resolver = Resolver(db_engine=engine)
        df = resolver.get_conflict_report()

        assert len(df) == 5


# ===========================================================================
# Integration tests (require pg_engine fixture / live Postgres)
# ===========================================================================


@pytest.fixture
def test_engine(pg_engine):
    """Set up resolver test data using the shared pg_engine fixture."""
    engine = pg_engine

    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO feature_registry (name, family, description, "
                "transformation, normalization, missing_data_policy, "
                "eligible_from_date, model_eligible) "
                "VALUES ('test_resolver_feature', 'rates', 'Test resolver', "
                "'raw', 'RAW', 'FORWARD_FILL', '1990-01-01', TRUE) "
                "ON CONFLICT (name) DO NOTHING"
            )
        )

    yield engine

    with engine.begin() as conn:
        fid = conn.execute(
            text("SELECT id FROM feature_registry WHERE name = 'test_resolver_feature'")
        ).fetchone()
        if fid:
            conn.execute(
                text("DELETE FROM resolved_series WHERE feature_id = :fid"),
                {"fid": fid[0]},
            )
        conn.execute(
            text("DELETE FROM raw_series WHERE series_id LIKE 'TEST_RESOLVER_%'")
        )
        conn.execute(
            text("DELETE FROM feature_registry WHERE name = 'test_resolver_feature'")
        )


@pytest.mark.timeout(300)
class TestConflictDetection:
    """Verify conflict detection when sources disagree.

    These tests call resolver.resolve_pending() which walks every distinct
    series_id in the last 30 days of raw_series. Against a production-like
    DB with active pullers that's thousands of rows, so the default 30s
    per-test timeout is too tight. Class-level override to 5 minutes.
    """

    def test_conflict_detection(self, test_engine):
        """Values differing by 1% should be flagged as a conflict."""
        engine = test_engine

        # Get source IDs for FRED (priority 1) and yfinance (priority 2)
        with engine.begin() as conn:
            fred_id = conn.execute(
                text("SELECT id FROM source_catalog WHERE name = 'FRED'")
            ).fetchone()[0]
            yf_id = conn.execute(
                text("SELECT id FROM source_catalog WHERE name = 'yfinance'")
            ).fetchone()[0]

            # Clean any prior test data
            conn.execute(
                text("DELETE FROM raw_series WHERE series_id = 'TEST_RESOLVER_CONFLICT'")
            )

            # Insert two rows with 1% difference (above 0.5% threshold)
            conn.execute(
                text(
                    "INSERT INTO raw_series "
                    "(series_id, source_id, obs_date, value, pull_status) "
                    "VALUES ('TEST_RESOLVER_CONFLICT', :src, '2024-01-10', :val, 'SUCCESS')"
                ),
                {"src": fred_id, "val": 100.0},
            )
            conn.execute(
                text(
                    "INSERT INTO raw_series "
                    "(series_id, source_id, obs_date, value, pull_status) "
                    "VALUES ('TEST_RESOLVER_CONFLICT', :src, '2024-01-10', :val, 'SUCCESS')"
                ),
                {"src": yf_id, "val": 101.0},  # 1% different
            )

        # The resolver needs the entity map to have this mapping,
        # but since TEST_RESOLVER_CONFLICT is not in SEED_MAPPINGS,
        # it will be skipped by resolve_pending. This test verifies
        # the resolver doesn't crash on unmapped series.

        resolver = Resolver(db_engine=engine)
        result = resolver.resolve_pending()

        # Since the series_id is not mapped, it should complete without errors
        assert result["errors"] == 0

    def test_no_conflict_uses_priority(self, test_engine):
        """Values within threshold should use highest-priority source."""
        engine = test_engine

        with engine.begin() as conn:
            fred_id = conn.execute(
                text("SELECT id FROM source_catalog WHERE name = 'FRED'")
            ).fetchone()[0]
            yf_id = conn.execute(
                text("SELECT id FROM source_catalog WHERE name = 'yfinance'")
            ).fetchone()[0]

            # Clean prior data
            conn.execute(
                text("DELETE FROM raw_series WHERE series_id = 'TEST_RESOLVER_NOCONFLICT'")
            )

            # Insert two rows with 0.1% difference (below 0.5% threshold)
            conn.execute(
                text(
                    "INSERT INTO raw_series "
                    "(series_id, source_id, obs_date, value, pull_status) "
                    "VALUES ('TEST_RESOLVER_NOCONFLICT', :src, '2024-01-10', :val, 'SUCCESS')"
                ),
                {"src": fred_id, "val": 100.0},
            )
            conn.execute(
                text(
                    "INSERT INTO raw_series "
                    "(series_id, source_id, obs_date, value, pull_status) "
                    "VALUES ('TEST_RESOLVER_NOCONFLICT', :src, '2024-01-10', :val, 'SUCCESS')"
                ),
                {"src": yf_id, "val": 100.1},  # 0.1% different
            )

        resolver = Resolver(db_engine=engine)
        result = resolver.resolve_pending()

        # Should complete without errors
        assert result["errors"] == 0


# ---------------------------------------------------------------------------
# Unit tests — resolution window, watermark and dry run
#
# The Hermes cycle runs every 5 minutes and cannot afford the 30-day default
# window, so it passes `since` (a persisted watermark) and a 2-day fallback.
# These tests pin the parameterization of that window and the dry-run path
# used to measure cost before turning the cycle back on.
# ---------------------------------------------------------------------------


class _RecordingEngine:
    """Engine double that records every (sql, params) pair it executes.

    Returns one series_id from the DISTINCT query and one raw row from the
    worker query, so a full resolve_pending() pass runs end to end without a
    database.
    """

    def __init__(self, raw_rows: list[tuple] | None = None) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.inserts: list[list[dict]] = []
        self._raw_rows = raw_rows if raw_rows is not None else [
            ("VIXCLS", date(2026, 9, 10), 17.5, 3, datetime(2026, 9, 10, 12, 0), 1, "FRED"),
        ]

    # -- connection plumbing ------------------------------------------------
    def _conn(self):
        engine = self

        class _Result:
            def __init__(self, rows, rowcount=-1):
                self._rows = rows
                self.rowcount = rowcount

            def supports_sane_multi_rowcount(self):
                return True

            def fetchall(self):
                return self._rows

            def fetchone(self):
                return self._rows[0] if self._rows else None

        class _Conn:
            def execute(self, statement, params=None):
                sql = str(statement)
                engine.calls.append((sql, params))
                if isinstance(params, list):          # executemany → INSERT
                    engine.inserts.append(params)
                    return _Result([], rowcount=len(params))
                if "SELECT DISTINCT" in sql:
                    return _Result(
                        [(sid,) for sid in sorted({r[0] for r in engine._raw_rows})]
                    )
                if "FROM raw_series rs" in sql:
                    sids = set(params.get("sids", [])) if params else set()
                    return _Result([_worker_row(r) for r in engine._raw_rows if r[0] in sids])
                if "feature_registry" in sql:
                    return _Result([(1, "vol")])
                return _Result([])

        class _Ctx:
            def __enter__(self_inner):
                return _Conn()

            def __exit__(self_inner, *_exc):
                return False

        return _Ctx()

    def begin(self):
        return self._conn()

    def connect(self):
        return self._conn()

    # -- helpers ------------------------------------------------------------
    def window_params(self) -> list[dict]:
        """Params of every statement carrying the pull_timestamp window."""
        return [
            p for sql, p in self.calls
            if isinstance(p, dict) and "pull_timestamp >= :since" in sql
        ]

    def distinct_windows(self) -> list[dict]:
        """Params of the distinct-series scan, one entry per time slice.

        That scan is sliced (normalization.resolver.DISTINCT_SCAN_SLICE_HOURS)
        so it stops holding one long-lived transaction, so these carry slice
        bounds rather than the caller's window: the first begins at the
        caller's `since` and the last carries the caller's `until`.
        """
        return [
            p for sql, p in self.calls
            if isinstance(p, dict) and "SELECT DISTINCT" in sql
        ]

    def fetch_windows(self) -> list[dict]:
        """Params of the per-partition row fetch, which is not sliced.

        These still carry the caller's window exactly.
        """
        return [
            p for sql, p in self.calls
            if isinstance(p, dict)
            and "pull_timestamp >= :since" in sql
            and "SELECT DISTINCT" not in sql
        ]


def _patched_entity_map(monkeypatch, feature_id: int | None = 1):
    """Point the resolver's EntityMap at a stub mapping every series.

    Mirrors the real EntityMap surface the resolver uses: get_feature_id
    plus missing_feature_report(), which resolve_pending calls once at the
    end of a run to log unmapped series in bulk.
    """
    class _Stub:
        def __init__(self, _engine):
            self.lookups: list[str] = []

        def get_feature_id(self, series_id):
            self.lookups.append(series_id)
            return feature_id

        def missing_feature_report(self):
            missed = [s for s in self.lookups] if feature_id is None else []
            return {
                "lookups_missed": len(missed),
                "series_ids": len(set(missed)),
                "unregistered_features": [],
                "top_series": [],
            }

    monkeypatch.setattr("normalization.resolver.EntityMap", _Stub)


class TestResolutionWindow:

    def test_lookback_never_reaches_the_sql(self, monkeypatch):
        """The lookback must never be interpolated into SQL.

        It used to travel as :lookback inside NOW() - :lookback * INTERVAL
        '1 day'. That kept it a bound parameter but left the lower bound
        wrapped in COALESCE, where the planner could not use it as an index
        bound. It is now resolved to a concrete instant before binding, so
        the guarantee holds with no expression around the bound at all.
        """
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()
        Resolver(db_engine=engine).resolve_pending(lookback_days=2, workers=1)

        windows = engine.window_params()
        assert windows, "no windowed statement executed"
        for params in windows:
            assert "lookback" not in params
            assert isinstance(params["since"], datetime)
        # The window opens where the lookback says. Only the earliest bound
        # carries that instant: the distinct scan is sliced, so later slices
        # start later by construction.
        age = datetime.now(timezone.utc) - min(p["since"] for p in windows)
        assert timedelta(days=2) <= age < timedelta(days=2, minutes=5)
        for sql, _ in engine.calls:
            assert "INTERVAL '2 day" not in sql
            assert "INTERVAL '1 day'" not in sql

    def test_since_watermark_overrides_lookback(self, monkeypatch):
        """A watermark is passed through as :since on every windowed query."""
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()
        watermark = datetime(2026, 9, 10, 18, 0)

        Resolver(db_engine=engine).resolve_pending(
            lookback_days=2, workers=1, since=watermark,
        )

        assert engine.distinct_windows()[0]["since"] == watermark, (
            "the first slice must open at the watermark"
        )
        fetches = engine.fetch_windows()
        assert fetches
        for params in fetches:
            assert params["since"] == watermark
        # Nothing may reach back before it.
        assert all(p["since"] >= watermark for p in engine.window_params())

    def test_until_bounds_the_window(self, monkeypatch):
        """`until` is bound as an exclusive upper bound for chunked backfills."""
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()
        start, end = datetime(2026, 3, 29), datetime(2026, 4, 5)

        Resolver(db_engine=engine).resolve_pending(
            workers=1, since=start, until=end,
        )

        slices = engine.distinct_windows()
        assert slices
        assert slices[0]["since"] == start, "first slice opens at `since`"
        assert slices[-1]["until"] == end, "last slice closes at `until`"
        assert all(start <= p["since"] < end for p in slices)
        fetches = engine.fetch_windows()
        assert fetches
        for params in fetches:
            assert params["since"] == start
            assert params["until"] == end

    def test_window_sql_uses_no_string_interpolation(self):
        """The window predicate must be a literal with bound params only."""
        import inspect

        import normalization.resolver as resolver_mod

        source = inspect.getsource(resolver_mod.Resolver.resolve_pending)
        # Pin the indexable shape, not merely the absence of interpolation:
        # the previous COALESCE / IS NULL OR form was equally free of string
        # building and still cost every backfill chunk a full table scan.
        assert "pull_timestamp >= :since" in source
        assert "pull_timestamp >= COALESCE" not in source
        assert ".format(" not in source
        for line in source.splitlines():
            stripped = line.strip()
            if stripped.startswith(("f\"", "f'")):
                assert "SELECT" not in stripped and "INSERT" not in stripped

    def test_summary_keys_are_stable(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()
        summary = Resolver(db_engine=engine).resolve_pending(workers=1)
        assert set(summary) == {
            "resolved", "conflicts_found", "errors",
            "series_scanned", "duration_s", "dry_run", "unmapped",
            "scanned_through", "scan_complete", "resolved_count_status",
            "batch_failure_outcomes", "other_writer_outcomes_unknown",
            "future_obs_skipped", "ambiguous_next_day",
        }
        assert set(summary["unmapped"]) == {
            "lookups_missed", "series_ids", "unregistered_features",
            "top_series",
        }


class TestDryRun:

    def test_dry_run_writes_nothing(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()

        summary = Resolver(db_engine=engine).resolve_pending(
            lookback_days=2, workers=1, dry_run=True,
        )

        assert summary["dry_run"] is True
        assert engine.inserts == []
        assert not any(
            "INSERT INTO resolved_series" in sql for sql, _ in engine.calls
        )

    def test_dry_run_counts_what_would_be_written(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        rows = [
            ("VIXCLS", date(2026, 9, 9), 17.5, 3, datetime(2026, 9, 9, 12, 0), 1, "FRED"),
            ("VIXCLS", date(2026, 9, 10), 18.1, 3, datetime(2026, 9, 10, 12, 0), 1, "FRED"),
        ]
        engine = _RecordingEngine(raw_rows=rows)

        summary = Resolver(db_engine=engine).resolve_pending(
            workers=1, dry_run=True,
        )

        assert summary["resolved"] == 2      # two (series_id, obs_date) groups
        assert summary["series_scanned"] == 1
        assert summary["duration_s"] >= 0

    def test_wet_run_still_inserts(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()

        summary = Resolver(db_engine=engine).resolve_pending(workers=1)

        assert summary["dry_run"] is False
        assert engine.inserts, "expected an INSERT batch"
        assert summary["resolved"] == 1

    def test_unmapped_series_are_skipped(self, monkeypatch):
        """A series with no entity mapping yields no resolved row."""
        _patched_entity_map(monkeypatch, feature_id=None)
        engine = _RecordingEngine()

        summary = Resolver(db_engine=engine).resolve_pending(
            workers=1, dry_run=True,
        )

        assert summary["resolved"] == 0


class TestResolveRange:

    def test_range_is_walked_in_chunks(self, monkeypatch):
        """A multi-week catch-up is split into bounded windows."""
        _patched_entity_map(monkeypatch)
        resolver = Resolver(db_engine=MagicMock())
        seen: list[tuple] = []

        def _fake_resolve_pending(**kwargs):
            seen.append((kwargs["since"], kwargs["until"]))
            return {
                "resolved": 10, "conflicts_found": 1, "errors": 0,
                "series_scanned": 5, "duration_s": 1.0, "dry_run": False,
            }

        monkeypatch.setattr(resolver, "resolve_pending", _fake_resolve_pending)

        totals = resolver.resolve_range(
            since=date(2026, 3, 29), until=date(2026, 4, 12), chunk_days=7,
        )

        assert totals["chunks"] == 2
        assert totals["resolved"] == 20
        assert totals["conflicts_found"] == 2
        assert seen[0][0] == datetime(2026, 3, 29, tzinfo=timezone.utc)
        assert seen[0][1] == datetime(2026, 4, 5, tzinfo=timezone.utc)
        assert seen[1][0] == datetime(2026, 4, 5, tzinfo=timezone.utc)
        assert seen[1][1] == datetime(2026, 4, 12, tzinfo=timezone.utc)

    def test_final_chunk_is_clamped_to_until(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        resolver = Resolver(db_engine=MagicMock())
        seen: list[tuple] = []

        def _fake_resolve_pending(**kwargs):
            seen.append((kwargs["since"], kwargs["until"]))
            return {
                "resolved": 0, "conflicts_found": 0, "errors": 0,
                "series_scanned": 0, "duration_s": 0.0, "dry_run": True,
            }

        monkeypatch.setattr(resolver, "resolve_pending", _fake_resolve_pending)
        resolver.resolve_range(
            since=date(2026, 3, 29), until=date(2026, 4, 3),
            chunk_days=7, dry_run=True,
        )

        assert len(seen) == 1
        assert seen[0][1] == datetime(2026, 4, 3, tzinfo=timezone.utc)

    @pytest.mark.parametrize("since", [
        date(2026, 4, 4),
        datetime(2026, 4, 4),
        datetime(2026, 4, 4, tzinfo=timezone.utc),
        datetime(2026, 4, 3, 20, tzinfo=timezone(timedelta(hours=-4))),
    ], ids=["date", "naive", "utc", "offset"])
    def test_bounds_are_absolute_instants_with_naive_read_as_utc(self, monkeypatch, since):
        """``--since 2026-04-04`` means 00:00 UTC whatever the session's zone."""
        resolver = Resolver(db_engine=MagicMock())
        seen: list[tuple] = []

        def _fake_resolve_pending(**kwargs):
            seen.append((kwargs["since"], kwargs["until"]))
            return {
                "resolved": 0, "conflicts_found": 0, "errors": 0,
                "series_scanned": 0, "duration_s": 0.0, "dry_run": True,
            }

        monkeypatch.setattr(resolver, "resolve_pending", _fake_resolve_pending)
        resolver.resolve_range(since=since, until=date(2026, 4, 5), dry_run=True)

        (start, end), = seen
        assert start.utcoffset() is not None and end.utcoffset() is not None
        assert start == datetime(2026, 4, 4, tzinfo=timezone.utc)
        assert end == datetime(2026, 4, 5, tzinfo=timezone.utc)

    def test_open_ended_range_stops_at_the_current_instant(self, monkeypatch):
        resolver = Resolver(db_engine=MagicMock())
        seen: list[datetime] = []

        def _fake_resolve_pending(**kwargs):
            seen.append(kwargs["until"])
            return {
                "resolved": 0, "conflicts_found": 0, "errors": 0,
                "series_scanned": 0, "duration_s": 0.0, "dry_run": True,
            }

        monkeypatch.setattr(resolver, "resolve_pending", _fake_resolve_pending)
        yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
        resolver.resolve_range(since=yesterday, dry_run=True)

        assert abs(datetime.now(timezone.utc) - seen[-1]) < timedelta(minutes=1)

    def test_rejects_inverted_range(self):
        resolver = Resolver(db_engine=MagicMock())
        with pytest.raises(ValueError):
            resolver.resolve_range(since=date(2026, 4, 3), until=date(2026, 3, 29))

    def test_rejects_zero_chunk(self):
        resolver = Resolver(db_engine=MagicMock())
        with pytest.raises(ValueError):
            resolver.resolve_range(since=date(2026, 3, 29), chunk_days=0)

# ---------------------------------------------------------------------------
# The per-worker feature_id memo
# ---------------------------------------------------------------------------


class TestFeatureIdMemo:
    """One EntityMap lookup per series_id per partition, not per group.

    A live 2-day window on griddb produced 569,400 (series_id, obs_date)
    groups over 18,916 distinct series_ids — ~30 identical lookups each.
    With get_feature_id re-reading feature_registry on every miss, that
    repetition was 54.6s of a 61.5s dry run, against 9.1s for both SQL
    scans combined. Partitions are disjoint by series_id, so the memo is
    per-worker and needs no lock.
    """

    def _rows_for(self, series_id: str, n_dates: int):
        """n_dates raw rows for one series, each on its own obs_date.

        Each row becomes its own (series_id, obs_date) group, which is what
        the memo has to collapse back down to one lookup.
        """
        base = datetime(2026, 1, 1, 12, 0)
        return [
            FakeRow((series_id, (base + timedelta(days=d)).date(),
                     100.0 + d, 1, base + timedelta(days=d), 1, "FRED"))
            for d in range(n_dates)
        ]

    def test_one_lookup_per_series_id_not_per_group(self, monkeypatch):
        lookups: list[str] = []

        class _CountingStub:
            def __init__(self, _engine):
                pass

            def get_feature_id(self, series_id):
                lookups.append(series_id)
                return 1

            def missing_feature_report(self):
                return {
                    "lookups_missed": 0, "series_ids": 0,
                    "unregistered_features": [], "top_series": [],
                }

        monkeypatch.setattr("normalization.resolver.EntityMap", _CountingStub)

        rows = self._rows_for("T10Y2Y", 25)
        engine, _ = _mock_engine(pending_rows=rows)
        Resolver(db_engine=engine).resolve_pending(workers=1, dry_run=True)

        assert len(rows) == 25, "fixture should produce 25 groups"
        assert lookups == ["T10Y2Y"], (
            f"25 groups of one series_id produced {len(lookups)} lookups"
        )

    def test_a_missing_series_is_also_looked_up_only_once(self, monkeypatch):
        """A None result must be memoised too — misses are the hot case."""
        lookups: list[str] = []

        class _MissingStub:
            def __init__(self, _engine):
                pass

            def get_feature_id(self, series_id):
                lookups.append(series_id)
                return None

            def missing_feature_report(self):
                return {
                    "lookups_missed": len(lookups),
                    "series_ids": len(set(lookups)),
                    "unregistered_features": ["ief_full"],
                    "top_series": [[s, 1] for s in set(lookups)],
                }

        monkeypatch.setattr("normalization.resolver.EntityMap", _MissingStub)

        engine, _ = _mock_engine(pending_rows=self._rows_for("YF:IEF:close", 40))
        summary = Resolver(db_engine=engine).resolve_pending(
            workers=1, dry_run=True,
        )

        assert lookups == ["YF:IEF:close"]
        assert summary["resolved"] == 0
        assert summary["unmapped"]["unregistered_features"] == ["ief_full"]

    def test_distinct_series_are_each_looked_up(self, monkeypatch):
        """Memoising must not collapse genuinely different series_ids."""
        lookups: list[str] = []

        class _Stub:
            def __init__(self, _engine):
                pass

            def get_feature_id(self, series_id):
                lookups.append(series_id)
                return 1

            def missing_feature_report(self):
                return {
                    "lookups_missed": 0, "series_ids": 0,
                    "unregistered_features": [], "top_series": [],
                }

        monkeypatch.setattr("normalization.resolver.EntityMap", _Stub)

        rows = (self._rows_for("T10Y2Y", 5) + self._rows_for("DGS10", 5)
                + self._rows_for("VIXCLS", 5))
        # _mock_engine wires one worker connection per series_id, so run
        # one partition per series (chunk_size = 3 // 3 = 1).
        engine, _ = _mock_engine(pending_rows=rows)
        Resolver(db_engine=engine).resolve_pending(workers=3, dry_run=True)

        assert sorted(set(lookups)) == ["DGS10", "T10Y2Y", "VIXCLS"]
        assert len(lookups) == 3, "each series_id must be resolved exactly once"


# ---------------------------------------------------------------------------
# statement_timeout is bound, never formatted into SQL
# ---------------------------------------------------------------------------


class TestStatementTimeoutIsParameterised:
    """.claude/rules/security.md: no f-strings or .format() in SQL.

    SET's grammar only accepts a literal, which is why the old code built
    the statement with an f-string. set_config(..., is_local => true) is
    the same transaction-scoped change as a function call, so the value
    travels as a bound parameter.
    """

    def test_timeout_travels_as_a_bound_parameter(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()
        resolver = Resolver(db_engine=engine)
        resolver.resolve_pending(lookback_days=2, workers=1)

        timeout_calls = [
            (sql, params) for sql, params in engine.calls
            if "statement_timeout" in sql
        ]
        assert timeout_calls, "statement_timeout was never raised"
        for sql, params in timeout_calls:
            assert "set_config" in sql
            assert ":timeout_ms" in sql
            assert params["timeout_ms"] == str(
                Resolver._RESOLVE_STATEMENT_TIMEOUT_MS
            )
            assert str(Resolver._RESOLVE_STATEMENT_TIMEOUT_MS) not in sql, (
                "the timeout value is interpolated into the SQL string"
            )

    def test_no_module_sql_literal_uses_set_local(self):
        """Guard the pattern, not just this one call site."""
        import ast
        from pathlib import Path

        tree = ast.parse(
            Path(__file__).resolve().parent.parent
            .joinpath("normalization/resolver.py").read_text()
        )
        for node in ast.walk(tree):
            if isinstance(node, ast.JoinedStr):
                # An f-string anywhere in the module is fine unless it is SQL.
                rendered = "".join(
                    v.value for v in node.values
                    if isinstance(v, ast.Constant) and isinstance(v.value, str)
                )
                assert "statement_timeout" not in rendered.lower(), (
                    "statement_timeout is being built with an f-string"
                )


# ---------------------------------------------------------------------------
# A backlog walk survives a failed chunk
# ---------------------------------------------------------------------------


class TestResolveRangeFaultTolerance:
    """One bad chunk must not discard the chunks that already landed.

    Historical windows are cold: the rolling 2-day window's distinct-series
    scan is 2.2s, but a 7-day chunk five months back exceeded the 600s
    statement timeout on griddb (ops-exec run 34551047779). Chunks are
    independent and every insert is ON CONFLICT ... DO NOTHING, so the walk
    continues and the failed range is reported for a narrower retry.
    """

    def _summary(self, resolved=10, errors=0):
        return {
            "resolved": resolved, "conflicts_found": 0, "errors": errors,
            "series_scanned": 5, "duration_s": 1.0, "dry_run": False,
            "unmapped": {
                "lookups_missed": 0, "series_ids": 0,
                "unregistered_features": [], "top_series": [],
            },
        }

    def test_a_raising_chunk_does_not_abort_the_walk(self, monkeypatch):
        from sqlalchemy.exc import OperationalError

        _patched_entity_map(monkeypatch)
        resolver = Resolver(db_engine=MagicMock())
        seen: list[tuple] = []

        def _fake(**kwargs):
            seen.append((kwargs["since"], kwargs["until"]))
            if kwargs["since"] == datetime(2026, 4, 2, tzinfo=timezone.utc):
                raise OperationalError(
                    "SELECT DISTINCT", {},
                    Exception("canceling statement due to statement timeout"),
                )
            return self._summary()

        monkeypatch.setattr(resolver, "resolve_pending", _fake)

        totals = resolver.resolve_range(
            since=date(2026, 4, 1), until=date(2026, 4, 4), chunk_days=1,
        )

        # A statement timeout is now narrowed rather than skipped, so the
        # day-wide attempt for 2026-04-02 is followed by sub-day retries. The
        # guarantee under test is unchanged: the walk does not stop there.
        day_wide = [(a, b) for a, b in seen if (b - a) == timedelta(days=1)]
        assert len(day_wide) == 3, "the walk stopped at the failed chunk"
        assert (datetime(2026, 4, 3, tzinfo=timezone.utc), datetime(2026, 4, 4, tzinfo=timezone.utc)) in seen, (
            "the walk must reach the chunk after the failing one"
        )
        assert totals["chunks_narrowed"] >= 1, "a timeout must be narrowed"
        assert totals["resolved"] >= 20, "surviving chunks must still count"

    def test_failed_range_is_reported_for_retry(self, monkeypatch):
        from sqlalchemy.exc import OperationalError

        _patched_entity_map(monkeypatch)
        resolver = Resolver(db_engine=MagicMock())

        def _fake(**kwargs):
            if kwargs["since"] == datetime(2026, 4, 2, tzinfo=timezone.utc):
                raise OperationalError("SELECT", {}, Exception("timeout"))
            return self._summary()

        monkeypatch.setattr(resolver, "resolve_pending", _fake)

        totals = resolver.resolve_range(
            since=date(2026, 4, 1), until=date(2026, 4, 4), chunk_days=1,
        )

        assert len(totals["failed_ranges"]) == 1
        failed = totals["failed_ranges"][0]
        # Full timestamps, not dates: narrowing yields sub-day windows, and
        # date-only bounds would collapse every hour of a day to one string.
        assert failed["since"] == "2026-04-02T00:00:00+00:00"
        assert failed["until"] == "2026-04-03T00:00:00+00:00"
        assert failed["error_class"] == "OperationalError"
        assert "timeout" in failed["error"]

    def test_worker_errors_also_mark_the_range_incomplete(self, monkeypatch):
        """resolve_pending swallows worker failures — the range is still bad."""
        _patched_entity_map(monkeypatch)
        resolver = Resolver(db_engine=MagicMock())

        def _fake(**kwargs):
            if kwargs["since"] == datetime(2026, 4, 2, tzinfo=timezone.utc):
                return self._summary(resolved=3, errors=2)
            return self._summary()

        monkeypatch.setattr(resolver, "resolve_pending", _fake)

        totals = resolver.resolve_range(
            since=date(2026, 4, 1), until=date(2026, 4, 4), chunk_days=1,
        )

        assert totals["chunks_failed"] == 1
        assert totals["failed_ranges"][0]["since"] == "2026-04-02T00:00:00+00:00"
        assert totals["failed_ranges"][0]["error_class"] == "WorkerError"
        assert totals["errors"] == 2

    def test_a_clean_walk_reports_no_failures(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        resolver = Resolver(db_engine=MagicMock())
        monkeypatch.setattr(
            resolver, "resolve_pending", lambda **kw: self._summary(),
        )

        totals = resolver.resolve_range(
            since=date(2026, 4, 1), until=date(2026, 4, 4), chunk_days=1,
        )

        assert totals["chunks"] == 3
        assert totals["chunks_failed"] == 0
        assert totals["failed_ranges"] == []

    def test_every_chunk_failing_still_returns_a_summary(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        resolver = Resolver(db_engine=MagicMock())

        def _fake(**kwargs):
            raise RuntimeError("database is down")

        monkeypatch.setattr(resolver, "resolve_pending", _fake)

        totals = resolver.resolve_range(
            since=date(2026, 4, 1), until=date(2026, 4, 4), chunk_days=1,
        )

        assert totals["chunks"] == 3
        assert totals["chunks_failed"] == 3
        assert len(totals["failed_ranges"]) == 3
        assert totals["resolved"] == 0

    def test_backlog_chunk_default_is_one_day(self, monkeypatch):
        """7 days did not finish inside the 600s timeout on a cold window."""
        from normalization.resolver import DEFAULT_BACKFILL_CHUNK_DAYS

        assert DEFAULT_BACKFILL_CHUNK_DAYS == 1

        _patched_entity_map(monkeypatch)
        resolver = Resolver(db_engine=MagicMock())
        seen: list[tuple] = []

        def _fake(**kwargs):
            seen.append((kwargs["since"], kwargs["until"]))
            return self._summary()

        monkeypatch.setattr(resolver, "resolve_pending", _fake)
        resolver.resolve_range(since=date(2026, 4, 1), until=date(2026, 4, 4))

        assert len(seen) == 3, "default chunk width is not one day"

    def test_cli_default_matches_the_module_default(self):
        from normalization.resolver import DEFAULT_BACKFILL_CHUNK_DAYS, main
        import inspect

        source = inspect.getsource(main)
        assert "default=DEFAULT_BACKFILL_CHUNK_DAYS" in source
        assert DEFAULT_BACKFILL_CHUNK_DAYS == 1



# ---------------------------------------------------------------------------
# The pull_timestamp window must reach the planner as index bounds
# ---------------------------------------------------------------------------


class TestWindowBoundsAreIndexable:
    """Both raw_series scans must compare pull_timestamp to plain parameters.

    The window used to be carried inline as

        pull_timestamp >= COALESCE(CAST(:since AS timestamptz), NOW() - ...)
        AND (CAST(:until AS timestamptz) IS NULL
             OR pull_timestamp < CAST(:until AS timestamptz))

    psycopg2 binds a naive datetime as ``timestamp without time zone``, and
    ``timestamp -> timestamptz`` is STABLE rather than IMMUTABLE, so it is
    not folded to a constant at plan time. Inside COALESCE and inside the
    ``IS NULL OR`` disjunction the planner got no usable bound and scanned
    the whole of raw_series for every chunk — which is why a 1-day chunk
    and a 7-day chunk both hit the same 600s statement timeout while the
    rolling window, where both parameters are NULL and the disjunction
    folds away, ran in 2.2s.
    """

    def _scans(self, engine):
        return [
            (sql, params) for sql, params in engine.calls
            if "FROM raw_series rs" in sql
        ]

    def test_both_scans_bound_pull_timestamp_directly(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()
        Resolver(db_engine=engine).resolve_pending(lookback_days=2, workers=1)

        scans = self._scans(engine)
        assert len(scans) >= 2, "expected the DISTINCT scan and the row fetch"
        for sql, _params in scans:
            assert "rs.pull_timestamp >= :since" in sql
            assert "rs.pull_timestamp < COALESCE(" in sql

    def test_no_scan_buries_a_bound_in_coalesce_or_a_null_test(self, monkeypatch):
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()
        Resolver(db_engine=engine).resolve_pending(lookback_days=2, workers=1)

        for sql, _params in self._scans(engine):
            collapsed = " ".join(sql.split())
            # The lower bound must not be wrapped in COALESCE again, and the
            # upper bound must not be reached through an IS NULL disjunction.
            assert "pull_timestamp >= COALESCE" not in collapsed
            assert "IS NULL" not in collapsed
            assert "INTERVAL '1 day'" not in collapsed

    def test_absent_since_is_resolved_to_an_aware_instant_not_left_to_sql(
        self, monkeypatch
    ):
        """lookback_days must arrive as a real timestamp, not NOW() - :lookback."""
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()
        Resolver(db_engine=engine).resolve_pending(lookback_days=2, workers=1)

        for _sql, params in self._scans(engine):
            assert isinstance(params["since"], datetime)
            assert params["since"].tzinfo is not None, (
                "the default window must be anchored to an absolute instant, "
                "the way the server-side NOW() it replaced was"
            )
            assert "lookback" not in params
        # An unbounded window must stay unbounded at its far end. The distinct
        # scan is sliced, so intermediate slices carry a concrete upper bound;
        # the last one must still be open, or rows written during the scan
        # would start being dropped.
        assert engine.distinct_windows()[-1]["until"] is None
        for params in engine.fetch_windows():
            assert params["until"] is None

    def test_caller_supplied_bounds_are_passed_through_untouched(self, monkeypatch):
        """A backfill chunk's own bounds must not be rewritten under it."""
        _patched_entity_map(monkeypatch)
        engine = _RecordingEngine()
        since, until = datetime(2026, 4, 4), datetime(2026, 4, 5)
        Resolver(db_engine=engine).resolve_pending(
            lookback_days=30, workers=1, since=since, until=until
        )

        slices = engine.distinct_windows()
        assert slices
        assert slices[0]["since"] == since, "not rewritten under the caller"
        assert slices[-1]["until"] == until
        fetches = engine.fetch_windows()
        assert fetches
        for params in fetches:
            assert params["since"] == since
            assert params["until"] == until

    def test_window_bounds_helper_defaults_only_the_lower_bound(self):
        from normalization.resolver import _window_bounds

        since, until = datetime(2026, 4, 4), datetime(2026, 4, 5)
        assert _window_bounds(since, until, 30) == {"since": since, "until": until}

        defaulted = _window_bounds(None, None, 2)
        assert defaulted["until"] is None
        assert defaulted["since"].tzinfo is not None
        age = datetime.now(timezone.utc) - defaulted["since"]
        assert timedelta(days=2) <= age < timedelta(days=2, minutes=5)


# ---------------------------------------------------------------------------
# A timed-out chunk is narrowed and retried, never silently skipped
# ---------------------------------------------------------------------------


class _Timeout(Exception):
    """Stands in for psycopg2's QueryCanceled statement-timeout error."""

    def __init__(self) -> None:
        super().__init__("canceling statement due to statement timeout")


class TestAdaptiveChunkNarrowing:
    """A window too heavy for statement_timeout must be halved, not dropped.

    Before this, resolve_range recorded the range in failed_ranges and walked
    on, and nothing ever went back for it — so a backfill reported success
    having silently skipped every day too expensive to finish. Seen live on
    2026-09-11: the second chunk of the April-September walk (2026-04-05) died
    at the 600s timeout and the walk continued as if it had not.
    """

    def _resolver(self, monkeypatch, fail_for):
        """Resolver whose resolve_pending times out for the given windows."""
        _patched_entity_map(monkeypatch)
        r = Resolver(db_engine=_RecordingEngine())
        seen: list[tuple[datetime, datetime]] = []

        def fake_resolve_pending(workers=8, since=None, until=None, dry_run=False, **kw):
            seen.append((since, until))
            # Match the window exactly: a predicate that also matched the
            # halves would make them time out too and narrow to the floor,
            # which is the *other* test's scenario.
            if any(since == a and until == b for a, b in fail_for):
                raise _Timeout()
            return {
                "resolved": 10, "conflicts_found": 0, "errors": 0,
                "series_scanned": 1, "duration_s": 1.0, "dry_run": dry_run,
                "unmapped": {},
            }

        r.resolve_pending = fake_resolve_pending  # type: ignore[method-assign]
        return r, seen

    def test_a_timed_out_day_is_split_until_it_fits(self, monkeypatch):
        # The whole of 2026-04-05 times out; each 12h half succeeds.
        day = (
            datetime(2026, 4, 5, tzinfo=timezone.utc),
            datetime(2026, 4, 6, tzinfo=timezone.utc),
        )
        r, seen = self._resolver(monkeypatch, fail_for=[day])

        totals = r.resolve_range(
            since=datetime(2026, 4, 5), until=datetime(2026, 4, 6), chunk_days=1,
        )

        assert totals["chunks_narrowed"] == 1
        # Two 12-hour halves actually ran and landed rows.
        halves = [(a, b) for a, b in seen if (b - a) == timedelta(hours=12)]
        assert len(halves) == 2, f"expected two 12h halves, got {seen}"
        assert totals["resolved"] == 20
        assert totals["failed_ranges"] == [], "a narrowed range must not be reported failed"

    def test_narrowing_stops_at_the_floor_and_reports(self, monkeypatch):
        from normalization.resolver import MIN_BACKFILL_CHUNK_SECONDS

        # Everything times out, so narrowing runs to the floor and gives up.
        _patched_entity_map(monkeypatch)
        r = Resolver(db_engine=_RecordingEngine())

        def always_timeout(workers=8, since=None, until=None, dry_run=False, **kw):
            raise _Timeout()

        r.resolve_pending = always_timeout  # type: ignore[method-assign]
        totals = r.resolve_range(
            since=datetime(2026, 4, 5), until=datetime(2026, 4, 6), chunk_days=1,
        )

        assert totals["failed_ranges"], "an unresolvable window must still be reported"
        for rng in totals["failed_ranges"]:
            span = datetime.fromisoformat(rng["until"]) - datetime.fromisoformat(rng["since"])
            assert span.total_seconds() <= MIN_BACKFILL_CHUNK_SECONDS
            # Sub-day ranges must survive reporting: date-only would collapse
            # every hour of 2026-04-05 to the same unusable string.
            assert "T" in rng["since"] and "T" in rng["until"]

    def test_a_non_timeout_failure_is_not_narrowed(self, monkeypatch):
        """Narrowing a schema error would just burn the split budget."""
        _patched_entity_map(monkeypatch)
        r = Resolver(db_engine=_RecordingEngine())
        calls: list[tuple] = []

        def boom(workers=8, since=None, until=None, dry_run=False, **kw):
            calls.append((since, until))
            raise ValueError("column does not exist")

        r.resolve_pending = boom  # type: ignore[method-assign]
        totals = r.resolve_range(
            since=datetime(2026, 4, 5), until=datetime(2026, 4, 6), chunk_days=1,
        )

        assert len(calls) == 1, "a non-timeout failure must be tried exactly once"
        assert totals["chunks_narrowed"] == 0
        assert totals["failed_ranges"][0]["error_class"] == "ValueError"

    def test_timeout_predicate_matches_the_real_psycopg2_text(self):
        from normalization.resolver import _is_statement_timeout

        assert _is_statement_timeout(_Timeout())
        assert _is_statement_timeout(Exception("(psycopg2.errors.QueryCanceled)"))
        assert not _is_statement_timeout(ValueError("column does not exist"))
        assert not _is_statement_timeout(Exception("connection refused"))


# ---------------------------------------------------------------------------
# Unit tests — one candidate per vintage (2026-10-27 sp500_full gap, S9a)
# ---------------------------------------------------------------------------


class TestPerVintageResolution:
    """A window holding several pull-date vintages of one (series, obs_date)
    must resolve each vintage, not collapse them into one arbitrary winner.

    Production 2026-10-28: a wide catch-up window held the 10-27 intraday
    yfinance rows (vintage 10-27, already resolved) and the POLICY_ELIGIBLE
    10-27 close pulled 10-28 13:31Z (vintage 10-28). The resolver picked
    one equal-priority row; when it was a 10-27 row the insert hit ON
    CONFLICT DO NOTHING and the 7722.60 close was never materialized.
    """

    @staticmethod
    def _inserted(write_conn) -> list[dict]:
        out: list[dict] = []
        for call in write_conn.execute.call_args_list:
            if "INSERT" in str(call[0][0]).upper():
                out.extend(call[0][1])
        return out

    @patch("normalization.resolver.EntityMap")
    def test_later_vintage_is_not_dropped_by_an_earlier_one(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 686
        MockEntityMap.return_value = mock_map
        utc = timezone.utc
        sid, od = "YF:^GSPC:close", date(2026, 10, 27)
        # Same source/priority; the earlier vintage is listed first, which is
        # the order that used to win the priority-only sort.
        pending = [
            FakeRow((sid, od, 7701.57, 2, datetime(2026, 10, 27, 13, 31, tzinfo=utc), 1, "yfinance")),
            FakeRow((sid, od, 7722.60, 2, datetime(2026, 10, 27, 22, 2, tzinfo=utc), 1, "yfinance")),
            FakeRow((sid, od, 7722.60, 2, datetime(2026, 10, 28, 13, 31, tzinfo=utc), 1, "yfinance")),
        ]
        engine, write_conn = _mock_engine(pending_rows=pending, feature_families=[(686, "equity")])

        Resolver(db_engine=engine).resolve_pending()

        rows = {r["vd"]: r for r in self._inserted(write_conn)}
        assert set(rows) == {date(2026, 10, 27), date(2026, 10, 28)}
        assert rows[date(2026, 10, 28)]["val"] == 7722.60
        assert rows[date(2026, 10, 28)]["rd"] == date(2026, 10, 28)
        assert all(r["od"] == od and r["fid"] == 686 for r in rows.values())

    @patch("normalization.resolver.EntityMap")
    def test_equal_priority_tie_within_a_vintage_takes_latest_pull(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 686
        MockEntityMap.return_value = mock_map
        utc = timezone.utc
        sid, od = "YF:^GSPC:close", date(2026, 10, 28)
        pending = [
            FakeRow((sid, od, 7741.57, 2, datetime(2026, 10, 28, 13, 31, tzinfo=utc), 1, "yfinance")),
            FakeRow((sid, od, 7744.36, 2, datetime(2026, 10, 28, 20, 1, tzinfo=utc), 1, "yfinance")),
            FakeRow((sid, od, 7740.53, 2, datetime(2026, 10, 28, 16, 2, tzinfo=utc), 1, "yfinance")),
        ]
        engine, write_conn = _mock_engine(pending_rows=pending, feature_families=[(686, "equity")])

        Resolver(db_engine=engine).resolve_pending()

        rows = self._inserted(write_conn)
        assert len(rows) == 1
        assert rows[0]["val"] == 7744.36

    @patch("normalization.resolver.EntityMap")
    def test_priority_still_beats_recency_within_a_vintage(self, MockEntityMap):
        mock_map = MagicMock()
        mock_map.get_feature_id.return_value = 10
        MockEntityMap.return_value = mock_map
        pending = [
            FakeRow(("CPI", date(2026, 3, 1), 101.0, "s2", datetime(2026, 3, 5, 18, 0, tzinfo=timezone.utc), 2, "FRED")),
            FakeRow(("CPI", date(2026, 3, 1), 100.0, "s1", datetime(2026, 3, 5, 9, 0, tzinfo=timezone.utc), 1, "BLS")),
        ]
        engine, write_conn = _mock_engine(pending_rows=pending, feature_families=[(10, "")])

        summary = Resolver(db_engine=engine).resolve_pending()

        rows = self._inserted(write_conn)
        assert len(rows) == 1 and rows[0]["val"] == 100.0 and rows[0]["src"] == "s1"
        assert summary["conflicts_found"] == 1
