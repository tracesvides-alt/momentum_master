"""Offline tests for the isolated universe benchmark."""

from datetime import date
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pandas as pd

import benchmark_universe as benchmark

DAY = date(2026, 12, 31)


def calculate_fixture(histories):
    records = []
    for symbol, bars in histories.items():
        closes = bars["Close"]
        records.append({"Ticker": symbol, "Price": closes.iloc[-1],
                        "1y": (closes.iloc[-1] - closes.iloc[-252]) / closes.iloc[-252] * 100})
    return pd.DataFrame(records, columns=["Ticker", "Price", "1y"]), histories


class BenchmarkTests(unittest.TestCase):
    def test_symbol_file_normalizes_and_rejects_duplicates(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "symbols.csv"
            path.write_text("Ticker,Price\nbrk.b,1\nMSFT,2\n", encoding="utf-8")
            self.assertEqual(benchmark.read_symbols(path), ["BRK-B", "MSFT"])
            path.write_text("BRK.B\nBRK-B\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                benchmark.read_symbols(path)

    def test_classification_distinguishes_missing_stale_short_invalid(self):
        bars = benchmark.synthetic_history(["A"], DAY)["A"]
        self.assertEqual(benchmark.classify(None, DAY), "missing")
        self.assertEqual(benchmark.classify(bars, date(2027, 1, 1)), "stale")
        self.assertEqual(benchmark.classify(bars.tail(10), DAY), "short")
        broken = bars.copy()
        broken.iloc[0, broken.columns.get_loc("Volume")] = -1
        self.assertEqual(benchmark.classify(broken, DAY), "invalid")
        self.assertEqual(benchmark.classify(bars, DAY), "ready")

    def test_sizes_use_cumulative_fetch_and_do_not_modify_inputs(self):
        calls = []
        def provider(symbols, day):
            calls.extend(symbols)
            return benchmark.synthetic_history(symbols, day)
        symbols = [f"T{i}" for i in range(20)]
        results = benchmark.run_benchmark(symbols, (10, 20), DAY, provider, calculate=calculate_fixture)
        self.assertEqual(calls, symbols)
        self.assertEqual([r["rs_count"] for r in results], [10, 20])
        self.assertTrue(all(r["status"] == "pass" and r["stage2_bytes"] > 0 for r in results))
        self.assertGreaterEqual(results[1]["fetch_seconds_cumulative"], results[0]["fetch_seconds_cumulative"])

    def test_provider_failure_is_reported_and_not_published(self):
        def failing(_symbols, _day):
            raise TimeoutError("unavailable")
        result = benchmark.run_benchmark(["A", "B"], (2,), DAY, failing, calculate=calculate_fixture)[0]
        self.assertEqual(result["status"], "fail")
        self.assertEqual(result["batch_errors"], 1)
        self.assertEqual(result["history_status"]["missing"], 2)

    def test_live_adapter_uses_adjusted_data_and_single_ticker_shape(self):
        bars = benchmark.synthetic_history(["A"], DAY)["A"]
        download = Mock(return_value=bars)
        with patch.dict(sys.modules, {"yfinance": SimpleNamespace(download=download)}):
            result = benchmark.live_history(["A"], DAY)
        self.assertEqual(len(result["A"]), len(bars))
        self.assertTrue(download.call_args.kwargs["auto_adjust"])
        self.assertFalse(download.call_args.kwargs["threads"])

    def test_legacy_calculation_uses_captured_data_without_network(self):
        import market_logic
        bars = benchmark.synthetic_history(["AAA", "BBB"], DAY)
        with patch.object(market_logic.yf, "download", side_effect=AssertionError("network")):
            frame, calculated = benchmark.legacy_calculate(bars)
        self.assertEqual(set(frame["Ticker"]), {"AAA", "BBB"})
        self.assertEqual(set(calculated), set(bars))

    def test_cli_timeout_and_existing_output_are_safe(self):
        script = str(Path(benchmark.__file__).resolve())
        timeout = subprocess.run([sys.executable, script, "--sizes", "2", "--max-seconds", "0.01"],
                                 capture_output=True, text=True, check=False)
        self.assertEqual(timeout.returncode, 1)
        self.assertEqual(json.loads(timeout.stdout)["status"], "timeout")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "report.json"
            path.write_text("original", encoding="utf-8")
            result = subprocess.run([sys.executable, script, "--output", str(path)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(path.read_text(encoding="utf-8"), "original")

    def test_limits_and_live_opt_in(self):
        for value in ("0", "3001", "20,10", "10,10", "bad"):
            with self.assertRaises(Exception):
                benchmark.parse_sizes(value)
        script = str(Path(benchmark.__file__).resolve())
        result = subprocess.run([sys.executable, script, "--live"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn("--symbols", result.stderr)


if __name__ == "__main__":
    unittest.main()
