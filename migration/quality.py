"""Validate the daily generation before it can be published."""

import csv
from datetime import date, datetime, time, timedelta, timezone
import json
import math
from pathlib import Path
import re
from zoneinfo import ZoneInfo


MIN_ROWS = 636
MAX_ROWS = 3000
SYMBOL = re.compile(r"[A-Z0-9^][A-Z0-9._=-]{0,31}")
PERIODS = ("1d", "5d", "1mo", "3mo", "6mo", "YTD", "1y")
US_INDICES = ("^GSPC", "^NDX", "^DJI", "^RUT")
SIGNAL_GROUPS = ("Buy_Breakout", "Buy_Reversal", "Buy_Reentry", "Sell")

# Keep in sync with web/server/sessions.mjs. Unknown years fail closed.
HOLIDAYS = frozenset("""
2026-01-01 2026-01-19 2026-02-16 2026-04-03 2026-05-25 2026-06-19 2026-07-03 2026-09-07 2026-11-26 2026-12-25
2027-01-01 2027-01-18 2027-02-15 2027-03-26 2027-05-31 2027-06-18 2027-07-05 2027-09-06 2027-11-25 2027-12-24
2028-01-17 2028-02-21 2028-04-14 2028-05-29 2028-06-19 2028-07-04 2028-09-04 2028-11-23 2028-12-25
2029-01-01 2029-01-15 2029-02-19 2029-03-30 2029-05-28 2029-06-19 2029-07-04 2029-09-03 2029-11-22 2029-12-25
""".split())
SHORT_SESSIONS = frozenset("""
2026-11-27 2026-12-24 2027-11-26 2028-07-03 2028-11-24 2029-07-03 2029-11-23 2029-12-24
""".split())
NEW_YORK = ZoneInfo("America/New_York")


class QualityError(ValueError):
    """A fixed, log-safe reason for rejecting a generation."""

    def __init__(self, code):
        self.code = code
        super().__init__(code)


def finite(value):
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def trading_day(day):
    if not 2026 <= day.year <= 2029:
        raise QualityError("calendar_unavailable")
    return day.weekday() < 5 and day.isoformat() not in HOLIDAYS


def expected_session(now=None):
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise QualityError("clock_unavailable")
    local = now.astimezone(NEW_YORK)
    day = local.date()
    close = time(13 if day.isoformat() in SHORT_SESSIONS else 16)
    if trading_day(day) and local.time().replace(tzinfo=None) >= close:
        return day
    day -= timedelta(days=1)
    while not trading_day(day):
        day -= timedelta(days=1)
    return day


def as_date(value):
    try:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        return date.fromisoformat(str(value)[:10])
    except (TypeError, ValueError):
        raise QualityError("invalid_session") from None


def previous_count(path=Path("data/momentum_cache.csv")):
    if not path.exists():
        return 0
    try:
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            if not reader.fieldnames or "Ticker" not in reader.fieldnames:
                raise QualityError("previous_invalid")
            symbols = [row["Ticker"] for row in reader]
        if not symbols or len(set(symbols)) != len(symbols):
            raise QualityError("previous_invalid")
        return len(symbols)
    except (OSError, csv.Error):
        raise QualityError("previous_invalid") from None


def validate_metrics(candidates, frame, previous=0):
    if not candidates or frame is None or frame.empty:
        raise QualityError("empty_universe")
    expected = set(candidates)
    required = {"Ticker", "Price", "RVOL", *PERIODS}
    if not frame.columns.is_unique or not required.issubset(frame.columns):
        raise QualityError("invalid_columns")
    records = frame.to_dict("records")
    count = len(records)
    if not MIN_ROWS <= count <= MAX_ROWS or count * 10 < len(expected) * 9:
        raise QualityError("coverage_low")
    if previous and count * 10 < previous * 9:
        raise QualityError("universe_shrank")
    metrics = {}
    for row in records:
        ticker = row["Ticker"]
        if (not isinstance(ticker, str) or not SYMBOL.fullmatch(ticker)
                or ticker not in expected or ticker in metrics):
            raise QualityError("invalid_symbol")
        values = {k: finite(row[k]) for k in ("Price", "RVOL", *PERIODS)}
        if any(v is None for v in values.values()) or values["Price"] <= 0:
            raise QualityError("invalid_metrics")
        metrics[ticker] = values
    return metrics


def validate_context(metrics, history, indices, sessions, signals, now=None, *, signal_diagnostics=None):
    day = expected_session(now)
    try:
        json.dumps(indices, allow_nan=False)
    except (TypeError, ValueError, OverflowError):
        raise QualityError("indices_invalid") from None
    valid = {}
    for ticker in US_INDICES:
        item = (indices or {}).get(ticker, {})
        dates = (sessions or {}).get(ticker)
        if (item.get("error") is not False or (finite(item.get("price")) or 0) <= 0
                or finite((item.get("returns") or {}).get("1d")) is None
                or dates is None or len(dates) < 2):
            continue
        latest, prior = as_date(dates[-1]), as_date(dates[-2])
        if prior < latest:
            valid[ticker] = latest
    matching = sum(d == day for d in valid.values())
    if valid.get("^GSPC") != day or matching < 2 or matching * 2 <= len(valid):
        raise QualityError("index_session_unavailable")

    fresh = 0
    for ticker, row in metrics.items():
        bars = (history or {}).get(ticker)
        if (bars is None or len(bars) < 55 or "Close" not in bars
                or not bars.index.is_unique or not bars.index.is_monotonic_increasing):
            continue
        close = finite(bars["Close"].iloc[-1])
        if (as_date(bars.index[-1]) == day and close is not None
                and math.isclose(close, row["Price"], rel_tol=1e-8, abs_tol=1e-8)):
            fresh += 1
    if fresh * 10 < len(metrics) * 9:
        raise QualityError("history_incomplete")

    if not isinstance(signal_diagnostics, dict):
        raise QualityError("signals_unavailable")
    eligible, failed = signal_diagnostics.get("eligible"), signal_diagnostics.get("failed")
    if (type(eligible) is not int or type(failed) is not int
            or not 0 <= failed <= eligible <= len(metrics)
            or (eligible - failed) * 10 < len(metrics) * 9):
        raise QualityError("signal_calculation_incomplete")
    if not isinstance(signals, dict) or set(signals) != set(SIGNAL_GROUPS):
        raise QualityError("signals_unavailable")
    try:
        json.dumps(signals, allow_nan=False)
    except (TypeError, ValueError, OverflowError):
        raise QualityError("signals_invalid") from None
    for group in SIGNAL_GROUPS:
        items = signals[group]
        if not isinstance(items, list):
            raise QualityError("signals_invalid")
        seen = set()
        for item in items:
            if not isinstance(item, dict):
                raise QualityError("signals_invalid")
            numeric = ("Price", "DailyPct", "RVOL", "RSI", "BullScore", "SMA50Dist",
                       "ADX", "High50", "MACD", "MACD_Signal", "Chandelier_Exit")
            if (any(finite(item.get(field)) is None for field in numeric)
                    or not isinstance(item.get("Reason"), str)):
                raise QualityError("signals_invalid")
            ticker = item.get("Ticker")
            price, change = finite(item.get("Price")), finite(item.get("DailyPct"))
            if (ticker not in metrics or ticker in seen or price is None or change is None
                    or not math.isclose(price, metrics[ticker]["Price"], rel_tol=1e-8, abs_tol=1e-6)
                    or not math.isclose(change, metrics[ticker]["1d"], rel_tol=1e-8, abs_tol=1e-6)):
                raise QualityError("signals_invalid")
            seen.add(ticker)
    return day.isoformat()
