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

#: Prefixes of per-ticker features that are not about one company.
MARKET_PREFIXES = frozenset({
    # index, sector, country and theme funds
    "spy", "qqq", "iwm", "dia", "voo", "vti", "rsp", "eem", "efa", "fxi", "ewj", "ewz", "vnq", "smh", "soxx", "kre",
    "xbi", "ibb", "ita", "icln", "lit", "ura", "arkk", "xhb", "xop", "xme", "xrt", "xlb", "xlc", "xle", "xlf", "xli",
    "xlk", "xlp", "xlre", "xlu", "xlv", "xly",
    # bond, commodity, currency and volatility funds
    "tlt", "ief", "shy", "tip", "bnd", "agg", "lqd", "hyg", "jnk", "emb", "mub", "gld", "slv", "uso", "ung", "dba",
    "dbc", "uup", "vxx", "uvxy",
    # indices and futures roots that are not also listed companies here
    "vix", "vvix", "vxn", "spx", "ndx", "rut", "dxy", "nq", "rty", "ym", "gc", "ng",
    # metals and crypto by name
    "gold", "btc", "eth", "sol", "xrp", "doge", "ada", "bnb", "ltc", "link", "avax", "usdt", "usdc",
})

# The per-ticker families of ``oracle.feature_polarity.PATTERN_POLARITY``
# (options, intraday, analyst, insider and fundamental features). The option
# ones are chains of listed tickers, so ``es_pcr`` is Eversource and ``cl_pcr``
# is Colgate, not the futures; ``cl_close`` (crude oil) has no suffix here.
_PER_TICKER = re.compile(
    r"^([a-z]{1,5}(?:[_-][ab])?)_(?:"
    r"pcr|iv_atm|iv_skew|iv_25d_put|iv_25d_call|iv_m90_put_v1|iv_m110_call_v1|iv_m90_m110_spread_v1|term_slope|"
    r"max_pain|total_oi|opt_vol|oi_conc|"
    r"intraday_vol|intraday_range|vwap_dev|close_location|volume_skew|"
    r"analyst_buy|analyst_sell|analyst_hold|insider_buys|insider_sells|earnings_surprise|revenue_growth|"
    r"profit_margin|roe|fcf|current_ratio|short_pct|debt_to_equity|pe_ratio|forward_pe|pb_ratio|ev_ebitda|"
    r"market_cap|beta|dividend_yield|avg_volume|fifty_day_avg|two_hundred_avg|fifty_two_high|fifty_two_low|"
    r"inst_ownership)$")
#: Company price features that no mapping names a feed for.
_UNMAPPED_PRICES = {"ci_full": "CI", "rxt_full": "RXT"}
_PRICE_FEED = re.compile(r"^YF:([A-Z.\-]+):adj_close$")


@lru_cache(maxsize=1)
def _company_prices() -> dict[str, str]:
    """``{ticker}_full`` price features of single companies, from the mapping that feeds them."""
    from normalization.entity_map import NEW_MAPPINGS_V2, SEED_MAPPINGS

    found = dict(_UNMAPPED_PRICES)
    for series, feature in (*SEED_MAPPINGS.items(), *NEW_MAPPINGS_V2.items()):
        match = _PRICE_FEED.match(series)
        if match and feature.endswith("_full") and match[1].lower() not in MARKET_PREFIXES:
            found[feature] = match[1]
    return found


def feature_company(name: str | None) -> str | None:
    """The ticker of the one company ``name`` is about, or ``None`` for market evidence."""
    key = (name or "").strip().lower()
    if key in _company_prices():
        return _company_prices()[key]
    match = _PER_TICKER.match(key)
    if match is None or match[1] in MARKET_PREFIXES:
        return None
    return match[1].upper().replace("_", "-")


def applies_to(name: str | None, ticker: str) -> bool:
    """Whether a feature may count as evidence about ``ticker``."""
    company = feature_company(name)
    return company is None or company == ticker.strip().upper().replace(".", "-")
