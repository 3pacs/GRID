"""The scoreboard reads allowlisted rescores in place of stale stored verdicts (#1583).

Owner's ruling on #1583 (2026-12-11): "yes, have the scoreboard read the rescores". Only the
versions in ``SCOREBOARD_RESCORE_VERSIONS`` (``oracle_expiry_close_v3``: the 1,013 stale-zero
misses) are read; the 11-06 versions are not. ``oracle_predictions`` is never written, and every
figure says how many of its scored rows read a rescore.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from unittest.mock import patch

from sqlalchemy import create_engine, text

from oracle import scoreboard as sb

V3 = "oracle_expiry_close_v3"


def _engine(*, rescore_table: bool = True):
    eng = create_engine("sqlite://")
    with eng.begin() as c:
        c.execute(text("CREATE TABLE oracle_models (name TEXT, weight REAL, predictions_made INT, hits INT, "
                       "misses INT, partials INT, cumulative_pnl REAL, sharpe REAL, description TEXT)"))
        c.execute(text("CREATE TABLE oracle_predictions (id TEXT, model_name TEXT, ticker TEXT, verdict TEXT, "
                       "pnl_pct REAL, dedup_keep BOOLEAN, expiry DATE, recording_policy TEXT, flow_context TEXT)"))
        c.execute(text("INSERT INTO oracle_models VALUES ('flow', 1.0, 0, 0, 0, 0, 0, 0, 'f'), "
                       "('macro', 1.0, 0, 0, 0, 0, 0, 0, 'm')"))
        for pid, model, ticker, verdict, pnl in (
            ("stale", "flow", "AAPL", "miss", 0.0),    # a stale-zero miss with a v3 rescore
            ("old", "flow", "AAPL", "miss", 0.0),      # only an 11-06 rescore: not read
            ("plain", "macro", "MSFT", "hit", 2.0),    # no rescore at all
            ("nodata", "macro", "MSFT", "miss", 0.0),  # a v3 No data rescore: the stored row stays
            ("odd", "macro", "MSFT", "partial", 0.5),  # v3 rows that are not a Verdict rescore: ignored
            ("waiting", "macro", "MSFT", "pending", None),  # a rescore of a pending row: ignored
            ("later", "macro", "MSFT", "hit", 1.0),    # a v3 rescore written after the batch: ignored
        ):
            c.execute(text("INSERT INTO oracle_predictions (id, model_name, ticker, verdict, pnl_pct, dedup_keep) "
                           "VALUES (:i, :m, :t, :v, :p, TRUE)"),
                      {"i": pid, "m": model, "t": ticker, "v": verdict, "p": pnl})
        if rescore_table:
            c.execute(text("CREATE TABLE oracle_prediction_rescores (prediction_id TEXT, scoring_version TEXT, "
                           "status TEXT, verdict TEXT, pnl_pct REAL, official BOOLEAN DEFAULT FALSE, "
                           "rescored_at TIMESTAMP)"))
            for pid, version, status, verdict, pnl in (
                ("stale", V3, "verdict", "hit", 3.0),
                ("stale", "oracle_rescore_hindsight_v1", "verdict", "partial", 0.4),  # not allowlisted
                ("old", "oracle_rescore_split_adjusted_v1", "verdict", "hit", 9.0),   # not allowlisted
                ("nodata", V3, "no_data", None, None),
                ("odd", V3, "no_data", "miss", -4.0),      # not status 'verdict'
                ("odd", "oracle_rescore_hindsight_v1", "verdict", "void", -4.0),
                ("odd", V3, "verdict", "void", -4.0),       # a verdict that is not hit/partial/miss
                ("waiting", V3, "verdict", "hit", 5.0),    # the stored row is pending
            ):
                c.execute(text("INSERT INTO oracle_prediction_rescores VALUES (:i, :v, :s, :d, :p, FALSE, "
                               "'2026-12-11 22:17:32.039716')"),
                          {"i": pid, "v": version, "s": status, "d": verdict, "p": pnl})
            c.execute(text("INSERT INTO oracle_prediction_rescores VALUES ('later', :v, 'verdict', 'miss', -7.0, "
                           "FALSE, '2026-12-20 10:00:00.000000')"), {"v": V3})
    return eng


def _stored(eng) -> list[tuple]:
    with eng.connect() as c:
        return c.execute(text("SELECT * FROM oracle_predictions ORDER BY id")).fetchall()


# Stored, as the scoreboard reads them: stale -> v3 hit +3.0 (rescored); old miss 0.0 (only an 11-06
# rescore); plain hit +2.0; nodata miss 0.0 (v3 No data); odd partial +0.5 (no Verdict rescore under
# an allowlisted batch); waiting pending (a rescore of a pending row is ignored); later hit +1.0 (its
# v3 rescore was written after the batch).


def test_the_allowlist_is_the_ruling_batch_only() -> None:
    assert sb.SCOREBOARD_RESCORE_VERSIONS == (V3,)
    ((version, written_by),) = sb.SCOREBOARD_RESCORE_BATCHES
    assert version == V3 and written_by.isoformat() == "2026-12-11T22:17:32.039716+00:00"


def test_a_rescored_miss_changes_the_scoreboard_and_says_so() -> None:
    eng = _engine()
    before = _stored(eng)
    overall = sb.build_oracle_ticker_rollup(eng)["overall"]
    assert (overall["hits"], overall["misses"], overall["partials"], overall["pending"]) == (3, 2, 1, 1)
    assert overall["mean_signed_return_pct"] == round((3.0 + 0.0 + 2.0 + 0.0 + 0.5 + 1.0) / 6, 2)
    assert overall["accuracy"] == round(3.5 / 6, 4)
    basis = overall["verdict_basis"]
    assert (basis["rescored"], basis["stored"], basis["official"]) == (1, 5, False)
    assert basis["rescore_versions"] == [V3]
    assert basis["rescore_batches"] == [{"scoring_version": V3, "rescored_at": "2026-12-11T22:17:32.039716+00:00"}]
    assert _stored(eng) == before                       # never written


def test_a_version_or_batch_off_the_allowlist_is_ignored() -> None:
    eng = _engine()
    rows = {r["lookup_ticker"]: r for r in sb.build_oracle_ticker_rollup(eng)["by_ticker"]}
    # AAPL: stale -> v3 hit (+3.0; its hindsight_v1 partial is ignored); old stays a miss (its
    # split_adjusted_v1 hit is ignored).
    assert (rows["AAPL"]["hits"], rows["AAPL"]["misses"], rows["AAPL"]["partials"]) == (1, 1, 0)
    assert rows["AAPL"]["total_pnl"] == 3.0 and rows["AAPL"]["rescored"] == 1
    run = datetime(2026, 12, 11, 22, 17, 32, 39716, tzinfo=timezone.utc)
    with patch.object(sb, "SCOREBOARD_RESCORE_BATCHES", (("oracle_rescore_split_adjusted_v1", run),)):
        widened = {r["lookup_ticker"]: r for r in sb.build_oracle_ticker_rollup(eng)["by_ticker"]}
    assert widened["AAPL"]["hits"] == 1 and widened["AAPL"]["total_pnl"] == 9.0   # old, not stale
    # The later run is its own batch: allowlisting it reads that rescore and drops the first run's.
    later_run = datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)
    with patch.object(sb, "SCOREBOARD_RESCORE_BATCHES", ((V3, later_run),)):
        later = {r["lookup_ticker"]: r for r in sb.build_oracle_ticker_rollup(eng)["by_ticker"]}
    assert later["MSFT"]["rescored"] == 1 and later["MSFT"]["total_pnl"] == 2.0 + 0.0 + 0.5 - 7.0
    assert later["AAPL"]["rescored"] == 0 and later["AAPL"]["total_pnl"] == 0.0
    # A rescore with an earlier knowledge instant (rescore_predictions(now=...)) is not the batch.
    with eng.begin() as c:
        c.execute(text("INSERT INTO oracle_prediction_rescores VALUES ('plain', :v, 'verdict', 'miss', -2.0, "
                       "FALSE, '2026-12-01 00:00:00.000000')"), {"v": V3})
    assert {r["lookup_ticker"]: r for r in sb.build_oracle_ticker_rollup(eng)["by_ticker"]}["MSFT"]["rescored"] == 0


def test_an_empty_allowlist_reads_every_row_as_stored() -> None:
    with patch.object(sb, "SCOREBOARD_RESCORE_BATCHES", ()):
        overall = sb.build_oracle_ticker_rollup(_engine())["overall"]
    assert (overall["hits"], overall["misses"], overall["verdict_basis"]["rescored"]) == (2, 3, 0)


def test_one_rescore_per_prediction_when_two_batches_match() -> None:
    run = datetime(2026, 12, 11, 22, 17, 32, 39716, tzinfo=timezone.utc)
    both = ((V3, run), ("oracle_rescore_hindsight_v1", run))
    with patch.object(sb, "SCOREBOARD_RESCORE_BATCHES", both):
        rows = {r["lookup_ticker"]: r for r in sb.build_oracle_ticker_rollup(_engine())["by_ticker"]}
    # stale has a v3 hit and a hindsight_v1 partial written at the same instant: one row, v3 first.
    assert rows["AAPL"]["total"] == 2 and rows["AAPL"]["hits"] == 1 and rows["AAPL"]["total_pnl"] == 3.0


def test_a_prediction_without_a_usable_rescore_is_unchanged() -> None:
    rows = {r["lookup_ticker"]: r for r in sb.build_oracle_ticker_rollup(_engine())["by_ticker"]}
    msft = rows["MSFT"]
    # plain, nodata (No data rescore), odd (not a Verdict rescore), waiting (pending), later (after
    # the batch): all as stored.
    assert (msft["hits"], msft["misses"], msft["partials"], msft["pending"]) == (2, 1, 1, 1)
    assert (msft["total_pnl"], msft["rescored"]) == (3.5, 0)


def test_no_rescore_table_reads_every_row_as_stored() -> None:
    overall = sb.build_oracle_ticker_rollup(_engine(rescore_table=False))["overall"]
    assert (overall["hits"], overall["misses"], overall["partials"]) == (2, 3, 1)
    assert overall["verdict_basis"]["rescored"] == 0 and overall["verdict_basis"]["stored"] == 6


def test_model_rows_and_cohorts_share_the_basis() -> None:
    eng = _engine()
    models = {m["name"]: m for m in sb._fetch_model_rows(eng)}
    assert (models["flow"]["hits"], models["flow"]["misses"], models["flow"]["cumulative_pnl"]) == (1, 1, 3.0)
    assert models["flow"]["rescored"] == 1 and models["macro"]["rescored"] == 0
    legacy = sb._fetch_recording_cohorts(eng)["legacy"]
    assert legacy["scored"] == 6 and legacy["rescored"] == 1
    assert legacy["mean_signed_return_pct"] == (3.0 + 0.0 + 2.0 + 0.0 + 0.5 + 1.0) / 6


def test_the_scorecard_route_states_the_rescored_rows() -> None:
    from api.routers import oracle as oracle_router

    with patch.object(oracle_router, "get_db_engine", return_value=_engine()):
        card = oracle_router.get_scorecard(_token="tok", include_schwab=False)
    assert "allowlisted rescores" in card["basis"]
    assert {m["model"]: m["rescored"] for m in card["models"]} == {"flow": 1, "macro": 0}


def test_the_api_exposes_the_basis() -> None:
    import json

    from api.routers import oracle as oracle_router

    eng = _engine()
    with patch.object(oracle_router, "get_db_engine", return_value=eng), \
         patch("oracle.calibration.compute_calibration", side_effect=RuntimeError("no calibration")):
        board: dict[str, Any] = oracle_router.get_scoreboard(_token="tok", include_schwab=False)
    json.dumps(board, allow_nan=False)
    assert board["verdict_basis"]["rescored"] == 1 and board["verdict_basis"]["rescore_versions"] == [V3]
    assert board["overall"]["verdict_basis"] == board["verdict_basis"]
    assert {m["name"]: m["rescored"] for m in board["models"]} == {"flow": 1, "macro": 0}
    assert {t["lookup_ticker"]: t["rescored"] for t in board["by_ticker"]} == {"AAPL": 1, "MSFT": 0}
    assert board["recording_cohorts"]["legacy"]["rescored"] == 1


def test_always_up_reads_the_scoreboards_own_rows_and_rescores() -> None:
    eng = _engine()
    with eng.begin() as c:
        c.execute(text("ALTER TABLE oracle_predictions ADD COLUMN direction TEXT"))
        c.execute(text("ALTER TABLE oracle_predictions ADD COLUMN expected_move_pct REAL"))
        c.execute(text("UPDATE oracle_predictions SET direction = 'PUT'"))
    overall = sb.build_oracle_ticker_rollup(eng)["overall"]
    with eng.connect() as c:
        base = sb.always_up_baseline(c)
    assert base["scored"] == base["compared"] == overall["scored"] == 6
    assert base["oracle"]["accuracy"] == overall["accuracy"]
    assert round(base["oracle"]["mean_signed_return_pct"], 2) == overall["mean_signed_return_pct"]
    assert (base["always_up"]["hits"], base["always_up"]["partials"], base["down_calls"]) == (0, 0, 6)
