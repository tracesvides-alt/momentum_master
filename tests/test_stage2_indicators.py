"""Offline tests for Stage 2 inputs and the optional daily export."""

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pandas as pd

import stage2_indicators as stage2


def fixture(count=10):
    dates = pd.bdate_range(end="2026-12-31", periods=262)
    history, rows = {}, []
    for i in range(count):
        symbol = f"T{i}"
        closes = [100 + n * (1 + i % 3) / 10 for n in range(len(dates))]
        history[symbol] = pd.DataFrame({"Close": closes}, index=dates)
        rows.append({"Ticker": symbol, "Price": closes[-1],
                     "1y": (closes[-1] / closes[-252] - 1) * 100})
    return pd.DataFrame(rows), history, {"^GSPC": dates[-2:]}


class Stage2Tests(unittest.TestCase):
    def setUp(self):
        self.frame, self.history, self.sessions = fixture()
        self.digest = "a" * 64

    def build(self):
        return stage2.build(self.frame, self.history, self.sessions, self.digest, minimum_rows=10)

    def test_values_rank_ties_and_no_mutation(self):
        original = self.frame.copy(deep=True)
        result = self.build()
        row = result["rows"]["T0"]
        closes = self.history["T0"]["Close"].tolist()
        self.assertEqual(result["trading_date"], "2026-12-31")
        self.assertEqual(result["rs_count"], 10)
        self.assertAlmostEqual(row["sma150"], sum(closes[-150:]) / 150)
        self.assertAlmostEqual(row["sma200_20d_ago"], sum(closes[-220:-20]) / 200)
        self.assertAlmostEqual(row["sma200_slope_pct"],
                               (row["sma200"] / row["sma200_20d_ago"] - 1) * 100)
        window = self.history["T0"].loc["2026-01-01":]["Close"]
        self.assertEqual(row["high52"], window.max())
        self.assertEqual(row["low52"], window.min())
        self.assertEqual(row["rs_rating"], result["rows"]["T3"]["rs_rating"])
        pd.testing.assert_frame_equal(self.frame, original)

    def test_short_history_boundaries_and_no_zero_substitution(self):
        for count in (149, 150, 199, 200, 219, 220, 244):
            with self.subTest(count=count):
                self.history["T0"] = fixture()[1]["T0"].tail(count)
                row = self.build()["rows"]["T0"]
                self.assertEqual(row["status"], "history_short")
                self.assertEqual(row["sma150"] is not None, count >= 150)
                self.assertEqual(row["sma200"] is not None, count >= 200)
                self.assertEqual(row["sma200_20d_ago"] is not None, count >= 220)
                self.assertIsNone(row["rs_rating"])
                self.assertIsNone(row["high52"])

    def test_stale_invalid_and_bad_annual_are_not_ranked(self):
        self.history["T0"] = self.history["T0"].iloc[:-1]
        self.frame.loc[0, "Price"] = self.history["T0"]["Close"].iloc[-1]
        self.history["T1"].iloc[-1, 0] = float("nan")
        self.frame.loc[2, "1y"] = 999
        # Three invalid rows exceed the allowed 10% coverage loss.
        with self.assertRaises(ValueError):
            self.build()
        self.history["T1"] = fixture()[1]["T1"]
        self.frame.loc[2, "1y"] = fixture()[0].loc[2, "1y"]
        result = self.build()
        self.assertEqual(result["rows"]["T0"]["status"], "stale")
        self.assertIsNone(result["rows"]["T0"]["rs_rating"])
        self.assertEqual(result["rs_count"], 9)

    def test_reject_bad_universe_and_fingerprint(self):
        with self.assertRaises(ValueError):
            stage2.build(self.frame, self.history, self.sessions, "bad", minimum_rows=10)
        with self.assertRaises(ValueError):
            stage2.build(self.frame, self.history, self.sessions, self.digest)
        self.frame.loc[1, "Ticker"] = "T0"
        with self.assertRaises(ValueError):
            self.build()

    def test_atomic_export_and_failure_preserves_last_good(self):
        with TemporaryDirectory() as directory:
            csv = Path(directory) / "momentum_cache.csv"
            target = Path(directory) / "stage2_indicators.json"
            frame, history, sessions = fixture(636)
            frame.to_csv(csv, index=False)
            stage2.export(frame, history, sessions, csv, target)
            saved = target.read_bytes()
            data = json.loads(saved)
            self.assertEqual(data["csv_sha256"], hashlib.sha256(csv.read_bytes()).hexdigest())
            self.assertEqual(data["universe_count"], 636)
            with patch.object(stage2, "export", side_effect=ValueError("failed")):
                self.assertFalse(stage2.export_safely(frame, history, sessions, csv))
            self.assertEqual(target.read_bytes(), saved)
            self.assertEqual(sorted(p.name for p in Path(directory).iterdir()),
                             ["momentum_cache.csv", "stage2_indicators.json"])


if __name__ == "__main__":
    unittest.main()
