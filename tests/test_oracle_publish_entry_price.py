"""D-M32: `oracle_predictions.entry_price` is a measurement or it is NULL.

`oracle/publish.py` published the literal `0.0` as the entry price of every
AstroGrid prediction. It rendered as "$0.00" on the prediction card and made
every downstream `(exit - entry) / entry` meaningless, while being
indistinguishable from a price somebody had looked up.

These tests pin the three halves of the fix:

* the publish path stores the measured spot at `as_of_date` **with its source
  and the date it was observed on**, or `None` -- never `0.0`;
* the scorers treat `None` as *not scorable* -- excluded, with a reason
  written to `score_notes` -- never as a 0% return and never as a division;
* the read path (`/oracle/predictions` tracking P&L) returns no P&L rather
  than dividing.

Policy: `docs/reference/CONFIDENCE_POLICY.md` -- null plus a basis, never a
placeholder number.
"""

from __future__ import annotations

import inspect
import json
from datetime import date
from pathlib import Path

import pytest


# -- Fake engine -------------------------------------------------------------
#
# `oracle/publish.py` writes postgres-flavoured SQL (jsonb casts, an
# expression-index ON CONFLICT), so the insert is captured rather than run.


class _Result:
    def __init__(self, rows):
        self._rows = list(rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def scalar(self):
        return self._rows[0][0] if self._rows else None


class _Conn:
    def __init__(self, engine):
        self._engine = engine

    def execute(self, stmt, params=None):
        sql = str(stmt)
        self._engine.calls.append((sql, params))
        if "FROM options_daily_signals" in sql:
            if self._engine.spot_raises:
                raise RuntimeError("options_daily_signals is not there")
            return _Result(self._engine.spot_rows)
        if "INSERT INTO oracle_predictions" in sql:
            return _Result([(params["id"],)])
        if "SELECT entry_price, signals FROM oracle_predictions" in sql:
            inserted = _insert_params(self._engine)
            return _Result([(inserted["entry_price"], json.loads(inserted["signals"]))])
        return _Result([])

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _Engine:
    def __init__(self, spot_rows=(), spot_raises=False):
        self.spot_rows = list(spot_rows)
        self.spot_raises = spot_raises
        self.calls: list[tuple] = []

    def connect(self):
        return _Conn(self)

    def begin(self):
        return _Conn(self)


def _insert_params(engine: _Engine) -> dict:
    for sql, params in engine.calls:
        if "INSERT INTO oracle_predictions" in sql:
            return params
    raise AssertionError("no INSERT INTO oracle_predictions was issued")


@pytest.fixture()
def no_context(monkeypatch):
    """The conviction-context lookup is not what these tests are about."""
    from oracle import publish

    monkeypatch.setattr(
        publish,
        "build_prediction_context",
        lambda *a, **k: {
            "regime": "NEUTRAL",
            "fci_regime": "NEUTRAL",
            "vix_level": None,
            "signal_contributions": {},
        },
    )
    return publish


_PAYLOAD = {
    "prediction_id": "p-1",
    "target_symbols": ["AAPL"],
    "horizon_label": "swing",
    "as_of_ts": "2026-09-16T14:00:00+00:00",
    "call": "buy the dip",
    "confidence": 0.61,
}


class TestMeasuredEntryPrice:
    def test_an_observed_spot_comes_back_with_the_day_it_was_observed(self):
        from oracle.publish import _measured_entry_price

        engine = _Engine(spot_rows=[(214.5, date(2026, 9, 15))])
        price, basis = _measured_entry_price(engine, "AAPL", date(2026, 9, 16))

        assert price == pytest.approx(214.5)
        assert basis["status"] == "measured"
        assert basis["source"] == "options_daily_signals.spot_price"
        assert basis["observed_on"] == "2026-09-15"
        assert basis["as_of"] == "2026-09-16"

    def test_the_lookup_is_point_in_time(self):
        """A close from after the prediction is not an entry price."""
        from oracle.publish import _measured_entry_price

        engine = _Engine(spot_rows=[(214.5, date(2026, 9, 15))])
        _measured_entry_price(engine, "AAPL", date(2026, 9, 16))
        sql, params = engine.calls[0]
        assert "signal_date <= :d" in sql
        assert params["d"] == date(2026, 9, 16)

    def test_no_observation_is_none_with_a_reason(self):
        from oracle.publish import _measured_entry_price

        price, basis = _measured_entry_price(_Engine(), "AAPL", date(2026, 9, 16))
        assert price is None
        assert basis["status"] == "unavailable"
        assert basis["source"] is None
        assert "AAPL" in basis["reason"]
        assert "2026-09-16" in basis["reason"]

    def test_a_failed_lookup_is_none_not_a_raise(self):
        from oracle.publish import _measured_entry_price

        price, basis = _measured_entry_price(
            _Engine(spot_raises=True), "AAPL", date(2026, 9, 16)
        )
        assert price is None
        assert basis["status"] == "unavailable"
        assert "lookup failed" in basis["reason"]


class TestPublishedRow:
    def test_the_published_row_carries_the_measured_price(self, no_context):
        from oracle.publish import publish_astrogrid_prediction

        engine = _Engine(spot_rows=[(214.5, date(2026, 9, 15))])
        out = publish_astrogrid_prediction(engine, dict(_PAYLOAD))

        params = _insert_params(engine)
        assert params["entry_price"] == pytest.approx(214.5)
        assert out["entry_price"] == pytest.approx(214.5)
        assert out["entry_price_basis"]["observed_on"] == "2026-09-15"

    def test_the_basis_is_stored_on_the_row_beside_the_price(self, no_context):
        from oracle.publish import publish_astrogrid_prediction

        engine = _Engine(spot_rows=[(214.5, date(2026, 9, 15))])
        publish_astrogrid_prediction(engine, dict(_PAYLOAD))

        signals = json.loads(_insert_params(engine)["signals"])
        assert signals["entry_price_basis"]["status"] == "measured"
        assert signals["entry_price_basis"]["source"] == (
            "options_daily_signals.spot_price"
        )

    def test_no_observation_publishes_null_not_zero(self, no_context):
        from oracle.publish import publish_astrogrid_prediction

        engine = _Engine()          # no options_daily_signals row at all
        out = publish_astrogrid_prediction(engine, dict(_PAYLOAD))

        params = _insert_params(engine)
        assert params["entry_price"] is None, "a missing price is NULL, not 0.0"
        assert out["entry_price"] is None

        signals = json.loads(params["signals"])
        assert signals["entry_price_basis"]["status"] == "unavailable"

    def test_the_retired_literal_is_gone_from_the_source(self):
        from oracle import publish

        src = inspect.getsource(publish.publish_astrogrid_prediction)
        assert '"entry_price": 0.0' not in src
        assert '"entry_price": entry_price' in src

    def test_a_publish_with_no_target_symbol_still_measures_hybrid(self, no_context):
        from oracle.publish import publish_astrogrid_prediction

        payload = dict(_PAYLOAD)
        payload.pop("target_symbols")
        engine = _Engine()
        publish_astrogrid_prediction(engine, payload)

        params = _insert_params(engine)
        assert params["ticker"] == "HYBRID"
        assert params["entry_price"] is None


class TestNullWritePolicyStamp:
    """Historical-NULL provenance boundary (item (a), packet 2a): every row
    this writer inserts must carry the policy stamp, whether or not this
    particular row ends up NULL -- the stamp proves the boundary, not just
    the NULL case. Never set in the ON CONFLICT UPDATE (written once)."""

    def test_every_insert_carries_the_policy_stamp_measured(self, no_context):
        from oracle.entry_price_policy import NULL_WRITE_POLICY
        from oracle.publish import publish_astrogrid_prediction

        engine = _Engine(spot_rows=[(214.5, date(2026, 9, 15))])
        publish_astrogrid_prediction(engine, dict(_PAYLOAD))

        assert _insert_params(engine)["null_write_policy"] == NULL_WRITE_POLICY

    def test_every_insert_carries_the_policy_stamp_unavailable(self, no_context):
        from oracle.entry_price_policy import NULL_WRITE_POLICY
        from oracle.publish import publish_astrogrid_prediction

        engine = _Engine()  # no options_daily_signals row -> NULL entry_price
        publish_astrogrid_prediction(engine, dict(_PAYLOAD))

        params = _insert_params(engine)
        assert params["entry_price"] is None
        assert params["null_write_policy"] == NULL_WRITE_POLICY

    def test_the_stamp_is_absent_from_the_on_conflict_update(self):
        from oracle import publish

        src = inspect.getsource(publish.publish_astrogrid_prediction)
        assert "DO UPDATE SET" not in src
        assert "DO NOTHING RETURNING id" in src



# -- Scoring consumers -------------------------------------------------------


# The grader's handling of a NULL / zero entry (Held or No data, never
# divided by) is pinned at its interface: tests/test_realized_outcomes.py and
# tests/test_oracle_null_readers.py.


class TestCalibrationIgnoresEntryPrice:
    def test_calibration_does_not_read_entry_price(self):
        """Reliability is scored off `confidence` and `verdict`; nothing in
        oracle/calibration.py computes a return from `entry_price`, so a NULL
        entry cannot reach it. Pinned so a future edit has to notice."""
        import oracle.calibration as calibration

        src = Path(calibration.__file__).read_text(encoding="utf-8")
        assert "entry_price" not in src


class TestTrackingPnlGuard:
    def test_the_read_path_refuses_a_null_entry_explicitly(self):
        """The route decides before it divides, and says which case it hit.

        The guard used to be `and r[6]`, which only escaped a divide-by-zero
        because 0.0 happens to be falsy. It is now the shared classifier, and
        the row carries a `tracking_pnl_basis` naming the reason instead of a
        bare null the client has to interpret.
        """
        import api.routers.oracle as oracle_router

        src = Path(oracle_router.__file__).read_text(encoding="utf-8")
        assert 'if r[17] == "pending" and r[6]:' not in src
        assert "entry_price_pnl_basis(entry_raw)" in src
        assert '"tracking_pnl_basis": tracking_pnl_basis,' in src

    def test_the_basis_names_null_and_zero_differently(self):
        from oracle.entry_price_policy import (
            PNL_BASIS_ENTRY_NULL,
            PNL_BASIS_ENTRY_ZERO,
            entry_price_pnl_basis,
        )

        assert entry_price_pnl_basis(None) == PNL_BASIS_ENTRY_NULL
        assert entry_price_pnl_basis(0) == PNL_BASIS_ENTRY_ZERO
        assert entry_price_pnl_basis(0.0) == PNL_BASIS_ENTRY_ZERO
        assert PNL_BASIS_ENTRY_NULL != PNL_BASIS_ENTRY_ZERO
        # A positive entry divides: no reason, so no basis to report.
        assert entry_price_pnl_basis(214.5) is None


class TestSchemaAllowsNull:
    def test_the_bootstrap_ddl_does_not_declare_entry_price_not_null(self):
        import oracle.engine as engine_mod

        src = Path(engine_mod.__file__).read_text(encoding="utf-8")
        assert "entry_price DOUBLE PRECISION NOT NULL" not in src
        # The relaxation of an existing table lives in alembic, not in the
        # bootstrap (see tests/test_oracle_predictions_schema_parity.py).
        rev = Path(engine_mod.__file__).resolve().parents[1] / "migrations" / "versions" / "oracle_pred_nullable_0918.py"
        assert "DROP NOT NULL" in rev.read_text(encoding="utf-8")
