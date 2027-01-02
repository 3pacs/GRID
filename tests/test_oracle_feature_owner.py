"""One company's features are evidence about that company only."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest

from intelligence.adapters.feature_adapter import FeatureAdapter
from oracle.feature_owner import applies_to, feature_company
from tests.test_oracle_gather_signals_pit import _engine_with, _oracle


@pytest.mark.parametrize("name,company", [
    ("dvn_analyst_buy", "DVN"), ("klra_pcr", "KLRA"), ("a_max_pain", "A"), ("aapl_full", "AAPL"),
    ("tsm_full", "TSM"), ("ci_full", "CI"), ("rxt_full", "RXT"),
    ("es_term_slope", "ES"), ("cl_opt_vol", "CL"), ("brk_b_pcr", "BRK-B"), ("DVN_ANALYST_BUY", "DVN"),
    ("spy_pcr", None), ("iwm_term_slope", None), ("qqq_full", None), ("xlk_full", None), ("hyg_full", None),
    ("kre_full", None), ("gold_full", None), ("sp500_full", None), ("btc_usd_full", None), ("btc_total_volume", None),
    ("cl_close", None), ("smh_close", None), ("vix_spot", None), ("vix_3m_ratio", None), ("wn_total_volume", None),
    ("put_call_ratio", None), ("tga_drawdown", None), ("", None), (None, None),
])
def test_feature_company(name, company) -> None:
    assert feature_company(name) == company


def test_a_company_feature_applies_to_its_company_and_a_market_one_to_all() -> None:
    assert applies_to("brk_b_pcr", "BRK-B") and applies_to("brk_b_pcr", "BRK.B")
    assert applies_to("dvn_analyst_buy", "dvn") and not applies_to("dvn_analyst_buy", "SPY")
    assert applies_to("spy_pcr", "QQQ") and applies_to("vix_spot", "AAPL")


@pytest.mark.parametrize("ticker,expected", [
    ("SPY", {"vix_spot", "iwm_pcr"}), ("DVN", {"vix_spot", "iwm_pcr", "dvn_analyst_buy"})])
def test_the_family_fallback_reads_no_other_company(ticker, expected) -> None:
    rows = [(1, "vix_spot", "vol"), (2, "iwm_pcr", "sentiment"), (3, "dvn_analyst_buy", "sentiment"),
            (4, "klra_pcr", "sentiment")]
    idx = pd.DatetimeIndex([date.today() - timedelta(days=i) for i in range(9, -1, -1)])
    pit = MagicMock()
    pit.get_feature_matrix.side_effect = lambda ids, **kw: pd.DataFrame({i: [1.0] * 9 + [5.0] for i in ids}, index=idx)
    signals = _oracle(_engine_with(rows), pit)._gather_signals(ticker, ["vol", "sentiment"])
    assert {s.name for s in signals} == expected


def test_the_registry_row_of_a_company_feature_carries_its_ticker() -> None:
    days = [date.today() - timedelta(days=i) for i in range(6)]
    rows = [(fid, name, "momentum", 9.0 if i == 0 else 1.0, d)
            for fid, name in ((1, "dvn_analyst_buy"), (2, "spy_pcr")) for i, d in enumerate(days)]
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value.execute.return_value.fetchall.return_value = rows
    signals, _ = FeatureAdapter()._build_signals_and_count(engine, datetime.now(timezone.utc))
    assert {s.metadata["feature_name"]: s.ticker for s in signals} == {"dvn_analyst_buy": "DVN", "spy_pcr": None}
