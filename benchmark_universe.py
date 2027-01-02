"""Measure isolated universe acquisition and Stage 2 output without publishing data."""

import argparse
import contextlib
import csv
from datetime import date, timedelta
import io
import json
import math
import os
from pathlib import Path
import re
import resource
import subprocess
import sys
import time
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd

import stage2_indicators

DEFAULT_SIZES = (1000, 1500, 2000, 3000)
EQUITY = re.compile(r"[A-Z][A-Z0-9]{0,9}(?:-[A-Z])?")
OHLCV = {"Open", "High", "Low", "Close", "Volume"}


def read_symbols(path):
    """Read a Ticker CSV or a one-symbol-per-line file, preserving order."""
    with Path(path).open(encoding="utf-8-sig", newline="") as stream:
        first = stream.readline()
        stream.seek(0)
        if "ticker" in [v.strip().lower() for v in next(csv.reader([first]), [])]:
            reader = csv.DictReader(stream)
            key = next(k for k in reader.fieldnames if k.strip().lower() == "ticker")
            values = [row[key] for row in reader]
        else:
            values = list(stream)
    symbols = [str(v or "").strip().upper().replace(".", "-") for v in values]
    symbols = [v for v in symbols if v]
    if not symbols or len(symbols) != len(set(symbols)) or any(not EQUITY.fullmatch(v) for v in symbols):
        raise ValueError("銘柄一覧に空、重複、または不正な記号があります")
    return symbols


def synthetic_history(symbols, as_of):
    dates = pd.bdate_range(end=as_of, periods=260)
    result = {}
    for symbol in symbols:
        seed = sum(ord(c) for c in symbol) % 29
        closes = [50 + seed + i * (0.02 + seed / 1000) for i in range(len(dates))]
        result[symbol] = pd.DataFrame({"Open": closes, "High": [v * 1.01 for v in closes],
                                       "Low": [v * 0.99 for v in closes], "Close": closes,
                                       "Volume": 400_000}, index=dates)
    return result


def live_history(symbols, as_of):
    """Download adjusted prices with the same single-threaded batching as the daily job."""
    import yfinance as yf

    with open(os.devnull, "w", encoding="utf-8") as sink:
        with contextlib.redirect_stdout(sink), contextlib.redirect_stderr(sink):
            data = yf.download(symbols, start=(as_of - timedelta(days=400)).isoformat(),
                               end=(as_of + timedelta(days=1)).isoformat(),
                               group_by="ticker", auto_adjust=True, progress=False,
                               threads=False, timeout=15)
    result = {}
    if data is None or data.empty:
        return result
    for symbol in symbols:
        if isinstance(data.columns, pd.MultiIndex):
            if symbol not in data.columns.get_level_values(0):
                continue
            bars = data[symbol]
        elif len(symbols) == 1:
            bars = data
        else:
            continue
        if OHLCV.issubset(bars.columns):
            result[symbol] = bars[sorted(OHLCV)].dropna(subset=sorted(OHLCV))
    return result


def legacy_calculate(histories):
    """Run the real legacy calculation against captured bars, with network disabled."""
    import market_logic

    def captured_download(tickers, **_kwargs):
        return pd.concat({t: histories[t] for t in tickers}, axis=1)

    # Replace only this module's clock binding. The benchmark already measured
    # acquisition and its throttle, so a second download or sleep would distort it.
    with patch.object(market_logic.yf, "download", side_effect=captured_download), \
         patch.object(market_logic, "time", SimpleNamespace(sleep=lambda _seconds: None)), \
         contextlib.redirect_stdout(io.StringIO()):
        frame, calculated = market_logic.calculate_momentum_metrics(list(histories), include_fundamentals=False)
    if frame is None or calculated is None:
        raise ValueError("Legacy calculation returned no data")
    return frame, calculated


def classify(bars, as_of):
    if bars is None or bars.empty or not OHLCV.issubset(bars.columns):
        return "missing"
    if not bars.index.is_unique or not bars.index.is_monotonic_increasing:
        return "invalid"
    try:
        if pd.Timestamp(bars.index[-1]).date() != as_of:
            return "stale"
        if len(bars) < 245 or (as_of - pd.Timestamp(bars.index[0]).date()).days < 357:
            return "short"
        if any(not math.isfinite(float(v)) or float(v) <= 0 for v in bars["Close"]):
            return "invalid"
        if any(not math.isfinite(float(v)) or float(v) < 0 for v in bars["Volume"]):
            return "invalid"
    except (TypeError, ValueError, OverflowError):
        return "invalid"
    return "ready"


def run_benchmark(symbols, sizes, as_of, provider, *, live=False, pause=5,
                  min_coverage=0.9, sleep=time.sleep, calculate=legacy_calculate, on_result=None):
    """Measure acquisition, legacy calculation, and Stage 2 separately at each size."""
    histories, counts, results = {}, {k: 0 for k in ("ready", "missing", "stale", "short", "invalid")}, []
    fetch_seconds, batch_errors, offset = 0.0, 0, 0
    for size in sizes:
        while offset < size:
            batch = symbols[offset:min(offset + 10, size)]
            started = time.perf_counter()
            if live and pause:
                sleep(pause)
            try:
                fetched = provider(batch, as_of)
            except Exception:
                fetched = {}
                batch_errors += 1
            fetch_seconds += time.perf_counter() - started
            for symbol in batch:
                bars = fetched.get(symbol)
                status = classify(bars, as_of)
                counts[status] += 1
                if status == "ready":
                    histories[symbol] = bars
            offset += len(batch)

        started = time.perf_counter()
        error, rs_count, payload_bytes, csv_bytes, serialization_seconds, legacy_seconds = None, 0, None, None, None, None
        try:
            frame, calculated = calculate(histories)
            legacy_seconds = time.perf_counter() - started
            started = time.perf_counter()
            output = stage2_indicators.build(frame, calculated, {"^GSPC": [pd.Timestamp(as_of)]},
                                             "0" * 64, minimum_rows=min(636, size))
            calculation_seconds = time.perf_counter() - started
            rs_count = output["rs_count"]
            started = time.perf_counter()
            payload_bytes = len(json.dumps(output, ensure_ascii=False, allow_nan=False,
                                           separators=(",", ":")).encode("utf-8"))
            csv_bytes = len(frame.to_csv(index=False).encode("utf-8"))
            serialization_seconds = time.perf_counter() - started
        except (ValueError, TypeError, OverflowError, ImportError) as exc:
            calculation_seconds = None
            if legacy_seconds is None:
                legacy_seconds = time.perf_counter() - started
            error = type(exc).__name__
        coverage = rs_count / size
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        peak_mib = peak / (1024 * 1024 if sys.platform == "darwin" else 1024)
        results.append({"symbols": size, "history_status": dict(counts), "batch_errors": batch_errors,
                        "fetch_seconds_cumulative": round(fetch_seconds, 3),
                        "legacy_seconds": None if legacy_seconds is None else round(legacy_seconds, 3),
                        "stage2_seconds": None if calculation_seconds is None else round(calculation_seconds, 3),
                        "serialization_seconds": None if serialization_seconds is None else round(serialization_seconds, 3),
                        "stage2_bytes": payload_bytes, "legacy_csv_bytes": csv_bytes,
                        "peak_process_mib": round(peak_mib, 1),
                        "rs_count": rs_count, "coverage": round(coverage, 4), "error": error,
                        "status": "pass" if error is None and coverage >= min_coverage else "fail"})
        if on_result:
            on_result(results[-1])
    return results


def parse_sizes(value):
    try:
        sizes = tuple(int(v) for v in value.split(","))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("銘柄数はカンマ区切りの整数で指定してください") from exc
    if not sizes or tuple(sorted(set(sizes))) != sizes or sizes[0] < 1 or sizes[-1] > 3000:
        raise argparse.ArgumentTypeError("銘柄数は1〜3000の昇順で指定してください")
    return sizes


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", type=parse_sizes, default=DEFAULT_SIZES)
    parser.add_argument("--live", action="store_true", help="明示的に価格データを取得する")
    parser.add_argument("--symbols", type=Path, help="Ticker列のCSVまたは1行1銘柄のファイル")
    parser.add_argument("--as-of", type=date.fromisoformat, help="米国の取引日 YYYY-MM-DD")
    parser.add_argument("--max-seconds", type=float, default=900, help="全体の制限秒数")
    parser.add_argument("--output", type=Path, help="新規レポートの保存先。既存ファイルは上書きしない")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if not math.isfinite(args.max_seconds) or args.max_seconds <= 0:
        parser.error("--max-seconds は正の有限数を指定してください")
    if args.live and (args.symbols is None or args.as_of is None):
        parser.error("--live には --symbols と --as-of が必要です")
    if not args.live and args.symbols is not None:
        parser.error("--symbols は --live と併用してください")
    if args.output and args.output.exists():
        parser.error("出力先は既に存在します")
    as_of = args.as_of or date(2026, 12, 31)
    if as_of.weekday() >= 5:
        parser.error("--as-of は米国の取引日を指定してください")
    if not args.worker:
        command = [sys.executable, str(Path(__file__).resolve()), "--worker", "--sizes",
                   ",".join(map(str, args.sizes)), "--as-of", as_of.isoformat(),
                   "--max-seconds", str(args.max_seconds)]
        if args.live:
            command += ["--live", "--symbols", str(args.symbols.resolve())]
        def read_results(output):
            if isinstance(output, bytes):
                output = output.decode("utf-8", errors="replace")
            return [json.loads(line) for line in (output or "").splitlines() if line.strip()]

        try:
            child = subprocess.run(command, capture_output=True, text=True, timeout=args.max_seconds, check=False)
            if child.returncode not in (0, 1):
                print(child.stderr.strip() or "計測を開始できませんでした", file=sys.stderr)
                return 2
            rows = read_results(child.stdout)
            if len(rows) != len(args.sizes):
                raise ValueError("Incomplete results")
            report = {"mode": "live" if args.live else "synthetic", "as_of": as_of.isoformat(),
                      "status": "pass" if child.returncode == 0 else "fail", "minimum_coverage": 0.9,
                      "max_seconds": args.max_seconds, "results": rows}
        except subprocess.TimeoutExpired as exc:
            try:
                rows = read_results(exc.stdout)
            except (ValueError, UnicodeError):
                rows = []
            report = {"mode": "live" if args.live else "synthetic", "status": "timeout",
                      "as_of": as_of.isoformat(), "minimum_coverage": 0.9,
                      "max_seconds": args.max_seconds, "results": rows}
        except (OSError, ValueError):
            print("計測結果を取得できませんでした", file=sys.stderr)
            return 2
        rendered = json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
        if args.output:
            try:
                with args.output.open("x", encoding="utf-8") as stream:
                    stream.write(rendered)
            except OSError as exc:
                print(f"レポートを保存できませんでした ({type(exc).__name__})", file=sys.stderr)
                return 2
        else:
            print(rendered, end="")
        return 0 if report["status"] == "pass" else 1

    try:
        symbols = read_symbols(args.symbols) if args.live else [f"T{i}" for i in range(args.sizes[-1])]
        if len(symbols) < args.sizes[-1]:
            raise ValueError("指定した最大銘柄数に対して銘柄一覧が不足しています")
        if args.live:
            import yfinance  # Fail immediately if the optional provider is unavailable.
        results = run_benchmark(symbols, args.sizes, as_of, live_history if args.live else synthetic_history,
                                live=args.live, on_result=lambda row: print(json.dumps(row, allow_nan=False), flush=True))
        status = "pass" if all(row["status"] == "pass" for row in results) else "fail"
        return 0 if status == "pass" else 1
    except (OSError, ValueError, ImportError) as exc:
        print(f"計測を開始できませんでした ({type(exc).__name__})", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
