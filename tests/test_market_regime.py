"""Offline checks for the market-regime daily inputs."""

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pandas as pd

import market_regime as regime


def fixture():
    dates = pd.bdate_range(end="2026-12-31", periods=220)
    spy = pd.DataFrame({"Close": [100 + n / 10 for n in range(220)]}, index=dates)
    vix = pd.DataFrame({"Close": [18.5]}, index=dates[-1:])
    return {"SPY": spy}, {"^GSPC": dates[-2:]}, vix


class MarketRegimeTests(unittest.TestCase):
    def test_inputs_use_same_session_and_adjusted_spy_closes(self):
        history, sessions, vix = fixture()
        result = regime.build(history, sessions, vix, "a" * 64)
        self.assertEqual(result["status"], "ready")
        self.assertEqual(result["trading_date"], "2026-12-31")
        self.assertEqual(result["vix"], 18.5)
        self.assertAlmostEqual(result["sma50"], history["SPY"]["Close"].tail(50).mean())
        self.assertAlmostEqual(result["sma200"], history["SPY"]["Close"].tail(200).mean())

    def test_missing_stale_and_invalid_inputs_are_unavailable(self):
        history, sessions, vix = fixture()
        for spy in (None, history["SPY"].tail(199), history["SPY"].iloc[:-1]):
            self.assertEqual(regime.build({"SPY": spy}, sessions, vix, "a" * 64)["reason"],
                             "spy_unavailable")
        for bad in (None, vix.iloc[:0], vix * float("nan"), vix.set_axis(vix.index - pd.Timedelta(days=1))):
            self.assertEqual(regime.build(history, sessions, bad, "a" * 64)["reason"], "vix_unavailable")
        with self.assertRaises(ValueError):
            regime.build(history, sessions, vix, "bad")

    def test_optional_spy_is_isolated_and_session_checked(self):
        history, sessions, vix = fixture()
        with TemporaryDirectory() as directory:
            csv = Path(directory) / "metrics.csv"
            target = Path(directory) / "regime.json"
            csv.write_text("Ticker,Price\nABC,100\n", encoding="utf-8")
            calls = []
            def run(shared, spy):
                def fetch():
                    calls.append(1)
                    if spy is None:
                        raise TimeoutError()
                    return spy
                return regime.export_safely(shared, sessions, csv, target, lambda: vix, fetch)

            self.assertTrue(run(history, None))
            self.assertFalse(calls)
            shared = {}
            self.assertTrue(run(shared, history["SPY"]))
            self.assertEqual(len(calls), 1)
            self.assertEqual(shared, {})
            self.assertEqual(json.loads(target.read_text())["status"], "ready")
            for bad in (history["SPY"].iloc[:-1], history["SPY"].tail(199), None):
                self.assertFalse(run(shared, bad))
                self.assertEqual(json.loads(target.read_text())["reason"], "spy_unavailable")
                self.assertEqual(shared, {})

    def test_export_binds_to_csv_and_records_fetch_failure(self):
        history, sessions, vix = fixture()
        with TemporaryDirectory() as directory:
            csv = Path(directory) / "momentum_cache.csv"
            target = Path(directory) / "market_regime.json"
            csv.write_text("Ticker,Price\nSPY,121.9\n", encoding="utf-8")
            self.assertTrue(regime.export_safely(history, sessions, csv, target, lambda: vix))
            data = json.loads(target.read_text(encoding="utf-8"))
            self.assertEqual(data["csv_sha256"], hashlib.sha256(csv.read_bytes()).hexdigest())
            def fail():
                raise TimeoutError()
            self.assertFalse(regime.export_safely(history, sessions, csv, target, fail))
            data = json.loads(target.read_text(encoding="utf-8"))
            self.assertEqual(data["status"], "unavailable")
            self.assertEqual(data["reason"], "vix_unavailable")


if __name__ == "__main__":
    unittest.main()
