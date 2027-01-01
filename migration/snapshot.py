"""Build private mobile snapshots from the existing batch, without network I/O."""

from datetime import datetime, timedelta, timezone
import json
import math
from numbers import Real
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from uuid import uuid4

import pandas as pd

from market_logic import MAJOR_INDICES
from migration.report import GROUPS
from momentum_views import PERIODS, rank_stocks, reversal_candidates


SCHEMA = 1
JST = timezone(timedelta(hours=9))
DIRECTORY = Path(".migration/snapshots")
US_INDICES = {"^DJI", "^GSPC", "^NDX", "^RUT"}
# Five successful legacy runs with 706, 710, 718, 707, 710 rows.
MINIMUM_ROWS = math.ceil(706 * 0.90)
SYMBOL = re.compile(r"[A-Z0-9^][A-Z0-9._=-]{0,31}")
SIGNAL_FIELDS = ("Price", "RVOL", "RSI", "DailyPct", "BullScore", "SMA50Dist",
                 "ADX", "High50", "MACD", "MACD_Signal", "Chandelier_Exit")


class SnapshotError(ValueError):
    """Only use static messages, safe to record in public job logs."""


def number(value):
    if isinstance(value, bool) or not isinstance(value, Real) or not math.isfinite(value):
        raise SnapshotError("Invalid numeric field")
    return float(value)


def price(value):
    result = number(value)
    if result <= 0:
        raise SnapshotError("Invalid price")
    return result


def day(value):
    # These are daily bar labels in the exchange's calendar, not instants in JST.
    if not isinstance(value, (datetime, pd.Timestamp)) or pd.isna(value):
        raise SnapshotError("Missing market date")
    return value.date().isoformat()


def index_rows(indices, sessions):
    if set(indices) != set(MAJOR_INDICES) or set(sessions) != set(indices):
        raise SnapshotError("Incomplete index coverage")
    previous, current = map(day, sessions["^GSPC"])
    if previous >= current or any(pd.Timestamp(d).weekday() >= 5 for d in (previous, current)):
        raise SnapshotError("Invalid US session pair")
    result = {}
    for symbol, (name, _) in MAJOR_INDICES.items():
        row = indices[symbol]
        as_of = day(sessions[symbol][-1])
        if row.get("error") is not False or set(row.get("returns", {})) != set(PERIODS):
            raise SnapshotError("Missing index metrics")
        if symbol in US_INDICES and as_of != current:
            raise SnapshotError("US index date mismatch")
        result[symbol] = {
            "name": name, "as_of": as_of, "price": price(row["price"]),
            "returns": {p: number(row["returns"][p]) for p in PERIODS},
        }
    return previous, current, result


def stock_rows(frame, history, current):
    required = {"Ticker", "Price", "RSI", "RVOL", *PERIODS}
    if (len(frame) < MINIMUM_ROWS or not frame.columns.is_unique
            or not required.issubset(frame) or not frame["Ticker"].is_unique):
        raise SnapshotError("Missing or duplicate stock metrics")
    rows = {}
    for row in frame.to_dict("records"):
        symbol = row["Ticker"]
        if not isinstance(symbol, str) or not SYMBOL.fullmatch(symbol):
            raise SnapshotError("Invalid market symbol")
        if symbol not in history or history[symbol].empty:
            raise SnapshotError("Missing stock history")
        as_of = day(history[symbol].index[-1])
        if as_of > current:
            raise SnapshotError("Stock date ahead of benchmark")
        rows[symbol] = {
            "as_of": as_of, "price": price(row["Price"]), "rvol": number(row["RVOL"]),
            "rsi": None if pd.isna(row["RSI"]) else number(row["RSI"]),
            "returns": {p: number(row[p]) for p in PERIODS},
        }
    fresh = sum(v["as_of"] == current for v in rows.values())
    if fresh < math.ceil(0.90 * len(rows)):
        raise SnapshotError("Excessive stale stock data")
    return rows, fresh


def signal_rows(signals, stocks):
    if set(signals) != set(GROUPS):
        raise SnapshotError("Missing signal group")
    output = {}
    for group in GROUPS:
        items = signals[group]
        seen = set()
        output[group] = []
        if not isinstance(items, list):
            raise SnapshotError("Invalid signal list")
        for row in items:
            symbol = row["Ticker"]
            if symbol in seen or symbol not in stocks:
                raise SnapshotError("Duplicate or unknown signal")
            seen.add(symbol)
            if not isinstance(row["Reason"], str) or not row["Reason"].strip():
                raise SnapshotError("Missing signal reason")
            values = {field: number(row[field]) for field in SIGNAL_FIELDS}
            output[group].append({"Ticker": symbol, "Reason": row["Reason"], **values})
    return output


def build(frame, history, candidates, signals, indices, sessions, *, now=None):
    previous, current, index_data = index_rows(indices, sessions)
    stocks, fresh = stock_rows(frame, history, current)
    universe = set(candidates)
    if not universe.issuperset(stocks):
        raise SnapshotError("Unknown stock outside candidate universe")
    groups = signal_rows(signals, stocks)
    rankings = {}
    for period in PERIODS:
        up, down = rank_stocks(frame, period)
        rankings[period] = {"top": up["Ticker"].tolist(), "bottom": down["Ticker"].tolist()}
    timestamp = now or datetime.now(JST)
    if timestamp.utcoffset() is None:
        raise SnapshotError("Missing time zone")
    return {
        "schema_version": SCHEMA, "generation_id": uuid4().hex,
        "trading_date": current, "previous_trading_date": previous,
        "generated_at": timestamp.astimezone(JST).isoformat(timespec="seconds"),
        "counts": {"candidates": len(universe), "stocks": len(stocks), "fresh": fresh,
                   "indices": len(index_data), "signals": {k: len(v) for k, v in groups.items()}},
        "indices": index_data, "stocks": stocks, "rankings": rankings, "signals": groups,
        "reversal_candidates": [r["Ticker"] for r in reversal_candidates(groups["Buy_Reversal"])],
    }


def _encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")


def _stage(folder, payload):
    with NamedTemporaryFile(dir=folder, delete=False) as stream:
        path = Path(stream.name)
        try:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        except Exception:
            path.unlink(missing_ok=True)
            raise
    return path


def export(frame, history, candidates, signals, indices, sessions, *, folder=DIRECTORY, now=None):
    """Publish on a single writer's local disk. The manifest is the commit point."""
    data = build(frame, history, candidates, signals, indices, sessions, now=now)
    raw = _encode(data)
    folder.mkdir(parents=True, mode=0o700, exist_ok=True)
    manifest = folder / "latest.json"
    day_key = data["trading_date"]
    prior = None
    if manifest.exists():
        old = json.loads(manifest.read_bytes())
        last = old["current"]
        if old["schema_version"] != SCHEMA or last["trading_date"] > day_key:
            raise SnapshotError("Incompatible or older generation")
        if data["counts"]["stocks"] < math.ceil(last["stocks"] * 0.90):
            raise SnapshotError("Abrupt drop in stock coverage")
        # Never treat the last run of the same session as yesterday.
        candidate = old["previous"] if last["trading_date"] == day_key else last
        if candidate and candidate["trading_date"] == data["previous_trading_date"]:
            prior = candidate
    current = {k: data[k] for k in ("trading_date", "generated_at", "generation_id")}
    current["stocks"] = data["counts"]["stocks"]
    name = f"{day_key}-{data['generation_id']}.json"
    current["file"] = name
    pointer = _encode({"schema_version": SCHEMA, "current": current, "previous": prior})
    staged = _stage(folder, raw)
    try:
        os.replace(staged, folder / name)
        staged = _stage(folder, pointer)
        os.replace(staged, manifest)
    finally:
        staged.unlink(missing_ok=True)
    return current
