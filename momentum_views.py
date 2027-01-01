"""Display rules shared by the Streamlit app and offline market reports."""

import pandas as pd

import market_logic as market


PERIODS = ("1d", "5d", "1mo", "3mo", "6mo", "YTD", "1y")
_HORIZONS = tuple(p for p in PERIODS if p != "YTD")


def rank_stocks(metrics, period):
    """Return the full leader and laggard pools; only leaders use consistency."""
    if period not in PERIODS:
        raise ValueError(f"Unknown ranking period: {period}")
    leaders = metrics.sort_values(period, ascending=False)
    if period not in ("1d", "YTD"):
        # The original screen ignores missing shorter returns and keeps ties.
        keep = leaders[period].notna()
        for short in _HORIZONS[:_HORIZONS.index(period)]:
            if short in leaders:
                keep &= leaders[short].isna() | (leaders[short] <= leaders[period])
        leaders = leaders.loc[keep]
    return leaders, metrics.sort_values(period, ascending=True)


def rank_themes(metrics, period):
    names = {ticker: name for name, ticker in market.THEMATIC_ETFS.items()}
    etfs = metrics.loc[metrics["Ticker"].isin(names)].copy()
    etfs["Theme"] = etfs["Ticker"].map(names)
    ranked = etfs.sort_values(period, ascending=False)
    # Keep the old tie order, including when there are fewer than 20 ETFs.
    return ranked.head(10).copy(), ranked.tail(10).sort_values(period).copy()


def reversal_candidates(rows):
    """Show all scores >= 100 if at least ten qualify, otherwise the first ten."""
    qualified = [row for row in rows if row.get("BullScore", 0) >= 100]
    return qualified if len(qualified) >= 10 else rows[:10]


def stock_picks(metrics, regime):
    etfs = metrics.loc[metrics["Ticker"].isin(market.THEMATIC_ETFS.values())]
    return market.get_ai_stock_picks(metrics, etf_metrics=etfs, news_checker=None,
                                     top_n=3, regime=regime)


def portfolio_exclusions(metrics):
    return {
        ticker
        for horizon in ("1d", "5d")
        for ticker in metrics.sort_values(horizon).head(10)["Ticker"]
    }


def generate_ai_portfolios(leaders, excluded):
    """Preserve the four existing strategies, including their fallback sizes."""
    pool = leaders.loc[~leaders["Ticker"].isin(excluded)]
    active = pool[pool["RVOL"] > 1.2]
    hunter = active.sort_values("1mo", ascending=False).head(5)
    if len(hunter) < 5:
        hunter = pool.sort_values("1mo", ascending=False).head(5)

    trending = pool[pool["3mo"] > 0]
    steady = trending[(trending["6mo"] > 0) & (trending["YTD"] > 0)]
    fortress = (steady if len(steady) >= 5 else trending).sort_values(
        "3mo", ascending=False
    ).head(8)

    candidates = pool[(pool["RSI"] < 70) & (pool["1mo"] > 0)]
    liquid = candidates[candidates["RVOL"] > 1.2]
    sniper = (liquid if len(liquid) >= 3 else candidates).sort_values(
        "1mo", ascending=False
    ).head(5)

    groups = (
        ("AI", "Semi"), ("Energy", "Resources", "Infra"), ("FinTech", "Crypto"),
        ("Space", "Defense"), ("Consumer", "Health", "Auto"),
    )
    bento = []
    for keywords in groups:
        tickers = [
            t for t in pool["Ticker"]
            if any(k in market.TICKER_TO_SECTOR.get(t, "") for k in keywords)
        ]
        matches = pool[pool["Ticker"].isin(tickers)].sort_values("1mo", ascending=False)
        if not matches.empty:
            bento.append(matches.iloc[0])
    return {"Hunter": hunter.copy(), "Fortress": fortress.copy(),
            "Sniper": sniper.copy(), "Bento": pd.DataFrame(bento)}
