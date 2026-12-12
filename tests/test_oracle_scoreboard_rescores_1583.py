"""The scoreboard reads allowlisted rescores in place of stale stored verdicts (#1583).

Owner's ruling on #1583 (2026-12-11): "yes, have the scoreboard read the rescores". Only the
versions in ``SCOREBOARD_RESCORE_VERSIONS`` (``oracle_expiry_close_v3``: the 1,013 stale-zero
misses) are read; the 11-06 versions are not. ``oracle_predictions`` is never written, and every
figure says how many of its scored rows read a rescore.
"""

from __future__ import annotations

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
            ):
                c.execute(text("INSERT INTO oracle_prediction_rescores VALUES (:i, :v, :s, :d, :p, FALSE, "
                               "'2026-12-11 22:17:32')"),
                          {"i": pid, "v": version, "s": status, "d": verdict, "p": pnl})
    return eng


def _stored(eng) -> list[tuple]:
    with eng.connect() as c:
        return c.execute(text("SELECT * FROM oracle_predictions ORDER BY id")).fetchall()


def test_the_allowlist_is_the_ruling_and_only_v3() -> None:
    assert sb.SCOREBOARD_RESCORE_VERSIONS == (V3,)


def test_a_rescored_miss_changes_the_scoreboard_and_says_so() -> None:
    eng = _engine()
    before = _stored(eng)
    overall = sb.build_oracle_ticker_rollup(eng)["overall"]
    # stale reads hit +3.0 (v3); old stays miss 0.0; plain hit 2.0; nodata stays miss 0.0.
    assert (overall["hits"], overall["misses"], overall["partials"]) == (2, 2, 0)
    assert overall["mean_signed_return_pct"] == round((3.0 + 0.0 + 2.0 + 0.0) / 4, 2)
    assert overall["accuracy"] == 0.5
    basis = overall["verdict_basis"]
    assert (basis["rescored"], basis["stored"], basis["official"]) == (1, 3, False)
    assert basis["rescore_versions"] == [V3]
    assert _stored(eng) == before                       # never written


def test_a_version_off_the_allowlist_is_ignored() -> None:
    eng = _engine()
    rows = {r["lookup_ticker"]: r for r in sb.build_oracle_ticker_rollup(eng)["by_ticker"]}
    # AAPL: stale -> v3 hit (+3.0; the hindsight_v1 partial is ignored); old stays a miss (the
    # split_adjusted_v1 hit is ignored).
    assert (rows["AAPL"]["hits"], rows["AAPL"]["misses"], rows["AAPL"]["partials"]) == (1, 1, 0)
    assert rows["AAPL"]["total_pnl"] == 3.0 and rows["AAPL"]["rescored"] == 1
    with patch.object(sb, "SCOREBOARD_RESCORE_VERSIONS", ("oracle_rescore_split_adjusted_v1",)):
        widened = {r["lookup_ticker"]: r for r in sb.build_oracle_ticker_rollup(eng)["by_ticker"]}
    assert widened["AAPL"]["hits"] == 1 and widened["AAPL"]["total_pnl"] == 9.0   # old, not stale


def test_a_prediction_without_a_rescore_or_with_a_no_data_rescore_is_unchanged() -> None:
    rows = {r["lookup_ticker"]: r for r in sb.build_oracle_ticker_rollup(_engine())["by_ticker"]}
    msft = rows["MSFT"]
    assert (msft["hits"], msft["misses"], msft["total_pnl"], msft["rescored"]) == (1, 1, 2.0, 0)


def test_no_rescore_table_reads_every_row_as_stored() -> None:
    overall = sb.build_oracle_ticker_rollup(_engine(rescore_table=False))["overall"]
    assert (overall["hits"], overall["misses"]) == (1, 3)
    assert overall["verdict_basis"]["rescored"] == 0 and overall["verdict_basis"]["stored"] == 4


def test_model_rows_and_cohorts_share_the_basis() -> None:
    eng = _engine()
    models = {m["name"]: m for m in sb._fetch_model_rows(eng)}
    assert (models["flow"]["hits"], models["flow"]["misses"], models["flow"]["cumulative_pnl"]) == (1, 1, 3.0)
    assert models["flow"]["rescored"] == 1 and models["macro"]["rescored"] == 0
    legacy = sb._fetch_recording_cohorts(eng)["legacy"]
    assert legacy["scored"] == 4 and legacy["rescored"] == 1
    assert legacy["mean_signed_return_pct"] == (3.0 + 0.0 + 2.0 + 0.0) / 4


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
