"""Deterministic synthetic metrics and OHLCV. No personal lists or API responses."""

import numpy as np
import pandas as pd


def metrics():
    tickers = (
        "AMD AAPL AVGO CAT TSLA XOM CVX JPM WMT HD V MA LMT BA UNH JNJ "
        "COST KO DIS NFLX AMZN INTC MSFT IBM CSCO GOOGL META NOC GLD SMH "
        "BOTZ IHI XLE XLU SLV XLP XOP COPX VYM CLOU CIBR XLV ARKX SPY"
    ).split()
    records = []
    for i, symbol in enumerate(tickers):
        trend = (i * 17 % 43) - 18
        price = 30 + i
        records.append({
            "Ticker": symbol, "Price": price, "1d": trend / 3, "5d": trend / 2,
            "1mo": trend + (i % 5) / 10, "3mo": trend * 2 + i / 10,
            "6mo": trend * 3 + i / 7, "YTD": (i * 11 % 47) - 16,
            "1y": trend * 5 + i / 9, "RSI": 25 + (i * 7 % 69),
            "RVOL": 0.5 + (i * 13 % 41) / 10, "High52": price + (i % 12),
            "SMA50": price - trend / 2, "SMA200": price - trend,
            "Above_SMA50": trend > 0, "Is_Squeeze": i % 4 == 0,
            "GC_Just_Now": i % 7 == 0, "DC_Just_Now": i % 11 == 0,
            "InstOwnership": (i * 7 % 99) / 100, "ShortRatio": i % 8,
            "SMA50_Deviation": trend * 2, "Beta": 0.6 + (i * 7 % 30) / 10,
        })
    records[2]["1mo"] = 140  # A short spike filters out a would-be long-term leader.
    return pd.DataFrame(records)


def histories():
    result = {}
    for seed in (10, 14, 23, 43, 64, 99, 47, 50, 84, 79, 125, 177):
        rng = np.random.default_rng(seed)
        close = 100 + rng.normal(0, 2, 80).cumsum()
        result[f"TEST{seed}"] = pd.DataFrame({
            "Open": close - 0.5, "High": close + 1, "Low": close - 1,
            "Close": close, "Volume": rng.integers(1500, 6000, 80),
        })
    return result
