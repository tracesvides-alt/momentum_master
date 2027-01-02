"""Offline failure and recovery checks for the optional market-regime export."""

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pandas as pd

import market_regime as regime


def inputs():
    dates = pd.bdate_range(end="2026-12-31", periods=220)
    history = {"SPY": pd.DataFrame({"Close": [100 + n / 10 for n in range(220)]}, index=dates)}
    return history, {"^GSPC": dates[-2:]}, pd.DataFrame({"Close": [18.5]}, index=dates[-1:])


def unavailable():
    raise TimeoutError("Synthetic provider failure")


class MarketRegimeFailureTests(unittest.TestCase):
    def test_provider_failure_is_explicit_and_next_export_recovers(self):
        history, sessions, vix = inputs()
        with TemporaryDirectory() as directory:
            root = Path(directory)
            csv = root / "metrics.csv"
            output = root / "regime.json"
            csv.write_text("Ticker,Price\nEXAMPLE,100\n", encoding="utf-8")
            original = csv.read_bytes()
            digest = hashlib.sha256(original).hexdigest()

            # A failed optional SPY request must not mutate the shared history.
            shared = {}
            self.assertFalse(regime.export_safely(shared, sessions, csv, output,
                                                 fetch_vix=lambda: vix, fetch_spy=unavailable))
            data = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual((data["status"], data["reason"]), ("unavailable", "spy_unavailable"))
            self.assertEqual(data["csv_sha256"], digest)
            self.assertEqual(shared, {})

            self.assertFalse(regime.export_safely(history, sessions, csv, output, fetch_vix=unavailable))
            data = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual((data["status"], data["reason"]), ("unavailable", "vix_unavailable"))
            self.assertTrue(regime.export_safely(history, sessions, csv, output, fetch_vix=lambda: vix))
            self.assertEqual(json.loads(output.read_text(encoding="utf-8"))["status"], "ready")
            self.assertEqual(csv.read_bytes(), original)

    def test_failed_atomic_replace_preserves_previous_file_and_cleans_temporary(self):
        history, sessions, vix = inputs()
        with TemporaryDirectory() as directory:
            root = Path(directory)
            csv = root / "metrics.csv"
            output = root / "regime.json"
            csv.write_text("Ticker,Price\nEXAMPLE,100\n", encoding="utf-8")
            output.write_text('{"previous":true}', encoding="utf-8")
            with patch.object(Path, "replace", side_effect=OSError("Synthetic disk failure")):
                self.assertFalse(regime.export_safely(history, sessions, csv, output, fetch_vix=lambda: vix))
            self.assertEqual(output.read_text(encoding="utf-8"), '{"previous":true}')
            self.assertEqual({p.name for p in root.iterdir()}, {"metrics.csv", "regime.json"})
            self.assertFalse(regime.export_safely(history, sessions, root / "missing.csv", output,
                                                 fetch_vix=unavailable))
            self.assertEqual(output.read_text(encoding="utf-8"), '{"previous":true}')


if __name__ == "__main__":
    unittest.main()
