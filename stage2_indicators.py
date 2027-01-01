"""Daily Stage 2 inputs. This module does not change legacy metrics or rankings."""

from datetime import timedelta
import hashlib
import json
import math
from pathlib import Path
import re
from tempfile import NamedTemporaryFile

import pandas as pd


SCHEMA = 1
SYMBOL = re.compile(r"[A-Z0-9^][A-Z0-9._=-]{0,31}")
MIN_ROWS = 636
FIELDS = ("sma50", "sma150", "sma200", "sma200_20d_ago", "sma200_slope_pct",
          "high52", "low52", "return_1y", "rs_rating")


def finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (ValueError, TypeError, OverflowError):
        return None


def session_date(value):
    if value is None or pd.isna(value):
        raise ValueError("Missing session")
    return pd.Timestamp(value).date()


def build(frame, history, sessions, csv_sha256, *, minimum_rows=MIN_ROWS):
    """Use the same daily bars and 1y returns as the legacy batch."""
    if not re.fullmatch(r"[0-9a-f]{64}", csv_sha256):
        raise ValueError("Invalid CSV fingerprint")
    if (len(frame) < minimum_rows or not frame.columns.is_unique or
            not {"Ticker", "Price", "1y"}.issubset(frame) or
            not frame["Ticker"].is_unique):
        raise ValueError("Invalid daily universe")
    current = session_date(sessions["^GSPC"][-1])
    rows, returns = {}, {}
    for item in frame[["Ticker", "Price", "1y"]].to_dict("records"):
        symbol = item["Ticker"]
        if not isinstance(symbol, str) or not SYMBOL.fullmatch(symbol):
            raise ValueError("Invalid symbol")
        price = finite(item["Price"])
        row = {"status": "invalid", "as_of": None, "bars": 0, "price": price,
               **dict.fromkeys(FIELDS)}
        rows[symbol] = row
        bars = history.get(symbol)
        if (price is None or price <= 0 or bars is None or bars.empty or
                "Close" not in bars or not bars.index.is_monotonic_increasing or
                not bars.index.is_unique):
            continue
        try:
            dates = [session_date(d) for d in bars.index]
            closes = [finite(v) for v in bars["Close"]]
        except (ValueError, TypeError):
            continue
        if not dates or any(v is None or v <= 0 for v in closes):
            continue
        row.update(as_of=dates[-1].isoformat(), bars=len(closes))
        if dates[-1] > current or not math.isclose(closes[-1], price, rel_tol=1e-8):
            continue
        if dates[-1] < current:
            row["status"] = "stale"
            continue
        row["status"] = "history_short"
        if len(closes) >= 50:
            row["sma50"] = sum(closes[-50:]) / 50
        if len(closes) >= 150:
            row["sma150"] = sum(closes[-150:]) / 150
        if len(closes) >= 200:
            row["sma200"] = sum(closes[-200:]) / 200
        if len(closes) >= 220:
            previous = sum(closes[-220:-20]) / 200
            row["sma200_20d_ago"] = previous
            row["sma200_slope_pct"] = (row["sma200"] / previous - 1) * 100
        # A one-year download can contain fewer than 252 sessions around holidays.
        # Require near-full calendar coverage as well as at least 245 daily bars.
        if len(closes) < 245 or (current - dates[0]).days < 357:
            continue
        year_closes = [v for d, v in zip(dates, closes) if d >= current - timedelta(days=364)]
        base = closes[-252] if len(closes) >= 252 else closes[0]
        expected = (closes[-1] / base - 1) * 100
        annual = finite(item["1y"])
        if (not year_closes or annual is None or
                not math.isclose(annual, expected, rel_tol=1e-7, abs_tol=1e-6)):
            row["status"] = "invalid"
            continue
        row.update(status="ready", high52=max(year_closes), low52=min(year_closes),
                   return_1y=annual)
        returns[symbol] = annual
    fresh = sum(r["status"] in ("ready", "history_short") for r in rows.values())
    if fresh < math.ceil(len(rows) * 0.9) or not returns:
        raise ValueError("Insufficient current daily history")
    # pandas' average rank matches the legacy RS_Rating formula on the eligible pool.
    ranks = pd.Series(returns, dtype=float).rank(method="average", pct=True) * 99
    for symbol, value in ranks.items():
        rows[symbol]["rs_rating"] = float(value)
    return {"schema_version": SCHEMA, "trading_date": current.isoformat(),
            "csv_sha256": csv_sha256, "universe_count": len(rows),
            "rs_count": len(returns), "rows": rows}


def export(frame, history, sessions, csv_path=Path("data/momentum_cache.csv"),
           path=Path("data/stage2_indicators.json")):
    """Atomically replace the public market-only file after validation."""
    digest = hashlib.sha256(Path(csv_path).read_bytes()).hexdigest()
    data = build(frame, history, sessions, digest)
    path = Path(path)
    temporary = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            json.dump(data, stream, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        temporary.replace(path)
    finally:
        if temporary:
            temporary.unlink(missing_ok=True)
    return data["rs_count"]


def export_safely(frame, history, sessions, csv_path=Path("data/momentum_cache.csv")):
    """Optional output must never interrupt the legacy update or notification."""
    try:
        count = export(frame, history, sessions, csv_path)
        print(f"Stage 2 indicators ready ({count} eligible stocks)")
        return True
    except Exception:
        print("::warning::Stage 2 indicators unavailable; previous file retained.")
        return False
