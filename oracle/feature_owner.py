"""Which single company a feature is about, if any.

A model without registry rows falls back to every eligible feature of its
families, and the feature adapter publishes every feature to the registry.
Both once treated ``dvn_analyst_buy`` (Devon's analyst count) as evidence
about whichever ticker was being forecast, SPY and QQQ included. A replay of
2026-12-30 and 12-31 gave the same market-wide vote on all 41 core names,
carried mostly by such features.

The rule: evidence about one company counts for that company only. Funds,
indices, futures, currencies and crypto are not companies; they stay market
evidence for every ticker.
"""
from __future__ import annotations

import re
from functools import lru_cache
from typing import Any

#: How the feature adapter names a row's feature in ``provenance``.
_PROVENANCE = "feature_registry:"

#: Listed tickers that are funds (sector, country, theme, bond, commodity, currency,
#: volatility, coin trusts) and indices: market evidence whatever the suffix.
MARKET_TICKERS = frozenset({
    "spy", "qqq", "iwm", "dia", "voo", "vti", "rsp", "eem", "efa", "fxi", "ewj", "ewz", "vnq", "smh", "soxx", "kre",
    "xbi", "ibb", "ita", "icln", "lit", "ura", "arkk", "xhb", "xop", "xme", "xrt", "xlb", "xlc", "xle", "xlf", "xli",
    "xlk", "xlp", "xlre", "xlu", "xlv", "xly",
    "tlt", "ief", "shy", "tip", "bnd", "agg", "lqd", "hyg", "jnk", "emb", "mub", "gld", "slv", "uso", "ung", "dba",
    "dbc", "uup", "vxx", "uvxy", "btc", "eth",
    "vix", "vvix", "vxn", "spx", "ndx", "rut", "dxy",
})
#: A metal, future or coin by this name, but a listed stock where only a stock can have the
#: feature: ``gold_full`` is the metal and ``gold_pcr`` the options of ticker GOLD.
MARKET_NAMES = frozenset({
    "gold", "nq", "rty", "ym", "gc", "ng",
    "sol", "xrp", "doge", "ada", "bnb", "ltc", "link", "avax", "usdt", "usdc",
})

# The per-ticker families of ``oracle.feature_polarity.PATTERN_POLARITY``. The
# option ones are chains of listed tickers, so ``es_pcr`` is Eversource and
# ``cl_pcr`` Colgate, not the futures; ``cl_close`` (crude oil) has no suffix here.
_TICKER = r"^([a-z]{1,5}(?:[-_./][ab])?)"
_STOCK_ONLY = re.compile(
    _TICKER + r"_(?:"
    r"pcr|iv_atm|iv_skew|iv_25d_put|iv_25d_call|iv_m90_put_v1|iv_m110_call_v1|iv_m90_m110_spread_v1|term_slope|"
    r"max_pain|total_oi|opt_vol|oi_conc|"
    r"analyst_buy|analyst_sell|analyst_hold|insider_buys|insider_sells|earnings_surprise|revenue_growth|"
    r"profit_margin|roe|fcf|current_ratio|short_pct|debt_to_equity|pe_ratio|forward_pe|pb_ratio|ev_ebitda|"
    r"dividend_yield|inst_ownership)$")
_ANY_TRADED = re.compile(
    _TICKER + r"_(?:"
    r"intraday_vol|intraday_range|vwap_dev|close_location|volume_skew|"
    r"market_cap|beta|avg_volume|fifty_day_avg|two_hundred_avg|fifty_two_high|fifty_two_low)$")
#: Company prices stored under the bare ticker (``scripts/load_more_data.py``).
_BARE_PRICES = frozenset({"eog", "dvn", "cmcsa", "rtx", "gd", "ci", "pypl", "siri", "rxt", "intc", "tsm"})
#: Company price features that no mapping names a feed for.
_UNMAPPED_PRICES = {"ci_full": "CI", "rxt_full": "RXT"}
_PRICE_FEED = re.compile(r"^YF:([A-Z.\-]+):adj_close$")


def _dashed(ticker: str) -> str:
    """One spelling for share classes: ``brk_b``, ``BRK.B`` and ``BRK/B`` are ``BRK-B``."""
    return re.sub(r"[_./]", "-", ticker.strip().upper())


@lru_cache(maxsize=1)
def _company_prices() -> dict[str, str]:
    """``{ticker}_full`` price features of single companies, from the mappings that feed them."""
    from normalization.entity_map import NEW_MAPPINGS_V2, SEED_MAPPINGS

    found = dict(_UNMAPPED_PRICES)
    for series, feature in (*SEED_MAPPINGS.items(), *NEW_MAPPINGS_V2.items()):
        match = _PRICE_FEED.match(series)
        if match and feature.endswith("_full") and match[1].lower() not in MARKET_TICKERS | MARKET_NAMES:
            found[feature] = _dashed(match[1])
    return found


def feature_company(name: str | None) -> str | None:
    """The ticker of the one company ``name`` is about, or ``None`` for market evidence."""
    key = (name or "").strip().lower()
    if key in _BARE_PRICES:
        return key.upper()
    if key.endswith("_full"):
        return _company_prices().get(_dashed(key[:-5]).lower() + "_full")
    match = _STOCK_ONLY.match(key)
    if match is None:
        match = _ANY_TRADED.match(key)
        if match is None or match[1] in MARKET_NAMES:
            return None
    return None if match[1] in MARKET_TICKERS else _dashed(match[1])


def applies_to(name: str | None, ticker: str) -> bool:
    """Whether a feature may count as evidence about ``ticker``."""
    company = feature_company(name)
    return company is None or company == _dashed(ticker)


def owned_feature_rows(rows: list[dict[str, Any]], ticker: str | None) -> list[dict[str, Any]]:
    """Registry rows with each company feature under its company, other companies' left out.

    The registry never changes a stored row, so rows written before the adapter
    named the company have no ticker. Reading them as that company keeps them
    from voting on ``ticker`` and from counting beside their newer, named copy.
    Rows of other sources pass unchanged. ``ticker=None`` leaves nothing out.
    """
    kept = []
    for row in rows:
        provenance = str(row.get("provenance") or "")
        company = feature_company(provenance[len(_PROVENANCE):]) if provenance.startswith(_PROVENANCE) else None
        if company is None:
            kept.append(row)
        elif ticker is None or company == _dashed(ticker):
            kept.append({**row, "ticker": ticker or company})
    return kept
