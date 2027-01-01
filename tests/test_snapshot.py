"""Offline tests of the batch-to-mobile boundary, with synthetic daily bars."""

import contextlib
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pandas as pd

from migration import snapshot as mobile
from tests.samples import metrics


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name)
        self.manifest = self.path / "latest.json"
        self.frame = metrics()
        self.candidates = [*self.frame["Ticker"], "UNAVAILABLE"]
        self.signals = {k: [] for k in mobile.GROUPS}
        event = dict.fromkeys(mobile.SIGNAL_FIELDS, 50.0)
        event.update(Ticker=self.candidates[0], Reason="test", PRIVATE_FIELD="DO_NOT_COPY")
        self.signals["Buy_Reversal"].append(event)
        self.indices = {k: {"price": 50, "error": False, "returns": dict.fromkeys(mobile.PERIODS, 1)}
                        for k in mobile.MAJOR_INDICES}
        self.set_sessions("2026-12-29", "2026-12-30")
        self.now = datetime(2026, 12, 31, 22, 15, tzinfo=timezone.utc)
        threshold = patch.object(mobile, "MINIMUM_ROWS", 25)
        threshold.start()
        self.addCleanup(threshold.stop)

    def set_sessions(self, previous, current):
        dates = pd.to_datetime([previous, current]).tz_localize("America/New_York")
        self.history = dict.fromkeys(self.frame["Ticker"], pd.DataFrame({"Close": [1, 2]}, index=dates))
        self.sessions = dict.fromkeys(mobile.MAJOR_INDICES, dates)

    def save(self):
        return mobile.export(self.frame, self.history, self.candidates, self.signals, self.indices,
                             self.sessions, folder=self.path, now=self.now)

    def test_preserve_precision_dates_and_legacy_ranking_rules(self):
        self.frame.loc[0, "RSI"] = float("nan")
        self.frame["Watchlist"] = "DO_NOT_COPY"
        self.sessions["BTC-USD"] = pd.to_datetime(["2026-12-30", "2026-12-31"])
        old = self.frame.copy()
        pointer = self.save()
        raw = (self.path / pointer["file"]).read_text(encoding="utf-8")
        data = json.loads(raw)
        self.assertNotIn("DO_NOT_COPY", raw)
        self.assertNotIn("NaN", raw)
        self.assertEqual(data["schema_version"], 1)
        self.assertEqual(data["generated_at"], "2027-01-01T07:15:00+09:00")
        self.assertEqual(data["trading_date"], "2026-12-30")
        self.assertEqual(data["indices"]["BTC-USD"]["as_of"], "2026-12-31")
        self.assertIsNone(data["stocks"][self.candidates[0]]["rsi"])
        self.assertEqual(data["counts"]["candidates"], len(self.frame) + 1)
        self.assertEqual(data["counts"]["stocks"], len(self.frame))
        self.assertEqual(len(data["rankings"]), 7)
        self.assertEqual(len(data["indices"]), 6)
        self.assertEqual(len(data["signals"]), 4)
        self.assertEqual(data["reversal_candidates"], self.candidates[:1])
        self.assertNotIn(self.candidates[2], data["rankings"]["3mo"]["top"])
        self.assertIn(self.candidates[2], data["rankings"]["3mo"]["bottom"])
        pd.testing.assert_frame_equal(self.frame, old)

    def test_rerun_preserves_previous_distinct_market_day(self):
        first = self.save()
        self.set_sessions("2026-12-30", "2026-12-31")
        second = self.save()
        last = self.save()
        self.assertNotEqual(second["generation_id"], last["generation_id"])
        saved = json.loads(self.manifest.read_bytes())
        self.assertEqual(saved["current"], last)
        self.assertEqual(saved["previous"], first)
        self.assertTrue((self.path / first["file"]).is_file())

    def test_gaps_are_not_reported_as_yesterday_and_no_regression(self):
        self.set_sessions("2026-12-24", "2026-12-28")
        self.save()
        self.set_sessions("2026-12-30", "2026-12-31")
        self.save()
        before = self.manifest.read_bytes()
        self.assertIsNone(json.loads(before)["previous"])
        self.set_sessions("2026-12-29", "2026-12-30")
        with self.assertRaises(mobile.SnapshotError):
            self.save()
        self.assertEqual(self.manifest.read_bytes(), before)

    def test_missing_columns_signals_or_indices_and_invalid_numbers_keep_good_data(self):
        version = self.save()
        before = self.manifest.read_bytes()
        source = self.frame
        for bad in [source.drop(columns=["YTD"]), source.assign(Price=float("inf")),
                    source.assign(RVOL=float("nan")), source.assign(Ticker="DUPLICATE"),
                    source.assign(RSI="unknown"), source.iloc[:8], source.iloc[:34]]:
            with self.subTest(size=len(bad)), self.assertRaises(mobile.SnapshotError):
                self.frame = bad
                self.save()
            self.assertEqual(self.manifest.read_bytes(), before)
        self.frame = source
        with patch.dict(self.signals, {"Sell": None}), self.assertRaises(mobile.SnapshotError):
            self.save()
        with patch.dict(self.signals), self.assertRaises(mobile.SnapshotError):
            self.signals.pop("Buy_Breakout")
            self.save()
        with patch.dict(self.indices), self.assertRaises(mobile.SnapshotError):
            self.indices.pop("^RUT")
            self.save()
        with patch.dict(self.indices["^DJI"], {"error": True}), self.assertRaises(mobile.SnapshotError):
            self.save()
        with patch.dict(self.sessions), self.assertRaises(mobile.SnapshotError):
            self.sessions["^NDX"] = pd.to_datetime(["2026-12-28", "2026-12-29"])
            self.save()
        with patch.dict(self.signals["Buy_Reversal"][0], {"Ticker": "UNKNOWN"}), \
                self.assertRaises(mobile.SnapshotError):
            self.save()
        self.assertEqual(self.manifest.read_bytes(), before)
        self.assertTrue((self.path / version["file"]).is_file())

    def test_reject_missing_or_stale_history(self):
        self.save()
        before = self.manifest.read_bytes()
        with patch.dict(self.history), self.assertRaises(mobile.SnapshotError):
            del self.history[self.candidates[0]]
            self.save()
        self.sessions = dict.fromkeys(self.indices, pd.to_datetime(["2026-12-30", "2026-12-31"]))
        with self.assertRaises(mobile.SnapshotError):
            self.save()
        self.assertEqual(self.manifest.read_bytes(), before)

    def test_atomic_replace_failure_keeps_previous_pointer_and_contents(self):
        item = self.save()
        before = self.manifest.read_bytes()
        payload = (self.path / item["file"]).read_bytes()
        replace = os.replace

        def fail_pointer(source, dest):
            if dest == self.manifest:
                raise OSError("interrupted")
            replace(source, dest)

        with patch.object(os, "replace", side_effect=fail_pointer), self.assertRaises(OSError):
            self.save()
        self.assertEqual(self.manifest.read_bytes(), before)
        self.assertEqual((self.path / item["file"]).read_bytes(), payload)

    def test_mobile_failure_does_not_raise_or_rewrite_legacy_csv(self):
        with patch.dict(sys.modules, {"yfinance": ModuleType("yfinance")}):
            from update_data import export_mobile_snapshot
        file = self.path / "legacy.csv"
        self.frame.to_csv(file, index=False)
        before = file.read_bytes()
        output = io.StringIO()
        with patch.object(mobile, "export", side_effect=OSError("PRIVATE_DETAIL")), \
                contextlib.redirect_stdout(output):
            ok = export_mobile_snapshot(file, self.history, self.candidates, self.signals,
                                        self.indices, self.sessions)
        self.assertFalse(ok)
        self.assertIn("::warning::", output.getvalue())
        self.assertNotIn("PRIVATE_DETAIL", output.getvalue())
        self.assertEqual(file.read_bytes(), before)

    def test_batch_keeps_legacy_outputs_on_index_failure_after_integer_close(self):
        # Exercise both writers without reading a real pickle or making API calls.
        days = pd.bdate_range(end="2026-12-30", periods=265, tz="America/New_York")
        bars = pd.DataFrame({"Close": range(1, 266)}, index=days)
        quote = SimpleNamespace(history=Mock(return_value=bars), calendar={})
        fake = {"yfinance": SimpleNamespace(Ticker=Mock(return_value=quote)),
                "requests": SimpleNamespace(get=Mock(return_value=SimpleNamespace(status_code=503)))}
        with patch.dict(sys.modules, fake), contextlib.chdir(self.path), \
                patch("socket.socket.connect", side_effect=AssertionError) as network, \
                patch("socket.getaddrinfo", side_effect=AssertionError) as dns:
            import update_data as batch
            with patch.object(batch, "yf", fake["yfinance"]), \
                    patch.object(batch, "fetch_metadata_batch", return_value={}), \
                    patch.object(batch.market_logic, "get_momentum_candidates", return_value=self.candidates), \
                    patch.object(batch.market_logic, "calculate_momentum_metrics",
                                 return_value=(self.frame, self.history)), \
                    patch.object(batch.market_logic, "get_todays_signals", return_value=self.signals), \
                    contextlib.redirect_stdout(io.StringIO()) as log:
                batch.main()
                legacy = Path("data/momentum_cache.csv").read_bytes()
                indices = json.loads(Path("data/indices_cache.json").read_bytes())
                self.assertEqual(indices["^GSPC"]["price"], 265)
                manifest = mobile.DIRECTORY / "latest.json"
                before = manifest.read_bytes()
                self.assertEqual(json.loads(before)["current"]["trading_date"], "2026-12-30")
                quote.history.return_value = bars.iloc[:1]
                batch.main()
                self.assertIn("::warning::Mobile snapshot failed", log.getvalue())
                self.assertEqual(legacy, Path("data/momentum_cache.csv").read_bytes())
                self.assertEqual(manifest.read_bytes(), before)
            network.assert_not_called()
            dns.assert_not_called()


if __name__ == "__main__":
    unittest.main()
