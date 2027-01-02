"""A stable comparison format for the old UI and the mobile app.

Keep order and the displayed precision. Do not put quotes, notification text,
watchlists or full input files in the reference report.
"""

GROUPS = ("Buy_Breakout", "Buy_Reversal", "Buy_Reentry", "Sell")
REGIMES = ("extreme_greed", "greed", "neutral", "fear", "extreme_fear")


def summarize(rankings, signals, reversals, picks):
    if set(signals) != set(GROUPS):
        raise ValueError("Expected all four daily signal groups")
    periods = {}
    for period, (up, down, hot, cold, portfolios) in rankings.items():
        periods[period] = {
            "top": up["Ticker"].tolist(),
            "bottom": down["Ticker"].tolist(),
            "hot": [] if hot.empty else hot["Ticker"].tolist(),
            "cold": [] if cold.empty else cold["Ticker"].tolist(),
            "portfolios": {
                name: {
                    "tickers": [] if rows.empty else rows["Ticker"].tolist(),
                    "return_1mo": None if rows.empty else f"{rows['1mo'].mean():.2f}",
                }
                for name, rows in portfolios.items()
            },
        }
    return {
        "periods": periods,
        "signals": {
            key: [[row["Ticker"], row["Reason"], f"{row['BullScore']:.2f}"]
                  for row in signals[key]]
            for key in GROUPS
        },
        "reversal_candidates": reversals,
        "picks": {
            horizon: [[row["ticker"], f"{row['score']:.2f}", row["reason"],
                       int(row["crash_risk"])] for row in selected]
            for horizon, selected in picks.items()
        },
    }
