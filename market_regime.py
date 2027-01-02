"""Publish validated SPY/VIX inputs for the mobile market regime display."""

import hashlib
import json
import math
from pathlib import Path
import re
from tempfile import NamedTemporaryFile

import pandas as pd


def positive(value):
    try:
        value = float(value)
        return value if math.isfinite(value) and value > 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def session_date(value):
    if value is None or pd.isna(value):
        raise ValueError("Missing session")
    return pd.Timestamp(value).date().isoformat()


def build(history, sessions, vix_history, csv_sha256):
    """Use the same adjusted SPY closes as the legacy daily calculation."""
    if not re.fullmatch(r"[0-9a-f]{64}", csv_sha256):
        raise ValueError("Invalid CSV fingerprint")
    date = session_date(sessions["^GSPC"][-1])
    result = {"schema_version": 1, "trading_date": date,
              "csv_sha256": csv_sha256, "status": "unavailable"}
    spy = history.get("SPY")
    if (spy is None or "Close" not in spy or len(spy) < 200 or
            not spy.index.is_unique or not spy.index.is_monotonic_increasing):
        return {**result, "reason": "spy_unavailable"}
    closes = [positive(v) for v in spy["Close"].iloc[-200:]]
    if session_date(spy.index[-1]) != date or any(v is None for v in closes):
        return {**result, "reason": "spy_unavailable"}
    if (vix_history is None or "Close" not in vix_history or
            not vix_history.index.is_unique or not vix_history.index.is_monotonic_increasing):
        return {**result, "reason": "vix_unavailable"}
    matches = [positive(v) for d, v in vix_history["Close"].items() if session_date(d) == date]
    if len(matches) != 1 or matches[0] is None:
        return {**result, "reason": "vix_unavailable"}
    return {**result, "status": "ready", "vix": matches[0], "spy": closes[-1],
            "sma50": sum(closes[-50:]) / 50, "sma200": sum(closes) / 200}


def export_safely(history, sessions, csv_path=Path("data/momentum_cache.csv"),
                  path=Path("data/market_regime.json"), fetch_vix=None, fetch_spy=None):
    """Failure here must not interrupt the existing batch or its notifications."""
    temporary = None
    try:
        digest = hashlib.sha256(Path(csv_path).read_bytes()).hexdigest()
        # The daily ranking universe need not contain SPY. Never add it to the
        # shared history, which also drives ranking and signal generation.
        if build(history, sessions, None, digest).get("reason") == "spy_unavailable":
            try:
                if fetch_spy is None:
                    import yfinance as yf
                    fetch_spy = lambda: yf.Ticker("SPY").history(
                        period="1y", auto_adjust=True, timeout=12)
                history = {**history, "SPY": fetch_spy()}
            except Exception:
                history = {**history, "SPY": None}
        try:
            if fetch_vix is None:
                import yfinance as yf
                fetch_vix = lambda: yf.Ticker("^VIX").history(period="5d", auto_adjust=False, timeout=12)
            vix = fetch_vix()
        except Exception:
            vix = None
        data = build(history, sessions, vix, digest)
        path = Path(path)
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            json.dump(data, stream, allow_nan=False, separators=(",", ":"))
        temporary.replace(path)
        print("Market regime inputs ready." if data["status"] == "ready" else
              "::warning::Market regime inputs unavailable.")
        return data["status"] == "ready"
    except Exception:
        print("::warning::Market regime export failed.")
        return False
    finally:
        if temporary:
            temporary.unlink(missing_ok=True)
