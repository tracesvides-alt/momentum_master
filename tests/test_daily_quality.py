"""Offline checks for daily publication quality and market-session boundaries."""

from datetime import datetime, timezone
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch
import contextlib
import io

import pandas as pd
import numpy as np

from migration import quality as q


NOW = datetime(2026, 12, 31, 22, tzinfo=timezone.utc)
DATES = pd.to_datetime(["2026-12-30", "2026-12-31"])


def frame(count=636):
    return pd.DataFrame([
        {"Ticker": f"T{i:04}", "Price": 100., "RVOL": 1., **dict.fromkeys(q.PERIODS, 0.)}
        for i in range(count)
    ])


def context(count=636):
    bars = pd.DataFrame({"Close": [100.] * 55},
                        index=pd.bdate_range(end="2026-12-31", periods=55))
    history = {f"T{i:04}": bars for i in range(count)}
    indices = {t: {"error": False, "price": 100., "returns": {"1d": 0.}} for t in q.US_INDICES}
    sessions = {t: DATES for t in q.US_INDICES}
    signals = {k: [] for k in q.SIGNAL_GROUPS}
    return history, indices, sessions, signals


def validate(metrics, history, indices, sessions, signals, now):
    return q.validate_context(metrics, history, indices, sessions, signals, now,
                              signal_diagnostics={"eligible": len(metrics), "failed": 0})


def signal(price=100.):
    return {"Ticker": "T0000", "Price": price, "DailyPct": 0., "Reason": "test",
            **dict.fromkeys(("RVOL", "RSI", "BullScore", "SMA50Dist", "ADX", "High50",
                             "MACD", "MACD_Signal", "Chandelier_Exit"), 1.)}


class QualityTests(unittest.TestCase):
    def test_session_close_holiday_short_day_and_calendar_limit(self):
        utc = timezone.utc
        self.assertEqual(q.expected_session(NOW).isoformat(), "2026-12-31")
        self.assertEqual(q.expected_session(datetime(2027, 1, 1, 22, tzinfo=utc)).isoformat(), "2026-12-31")
        self.assertEqual(q.expected_session(datetime(2026, 12, 24, 18, tzinfo=utc)).isoformat(), "2026-12-24")
        self.assertEqual(q.expected_session(datetime(2026, 12, 24, 17, tzinfo=utc)).isoformat(), "2026-12-23")
        self.assertEqual(q.expected_session(datetime(2027, 3, 15, 20, tzinfo=utc)).isoformat(), "2027-03-15")
        with self.assertRaises(q.QualityError):
            q.expected_session(datetime(2030, 1, 2, tzinfo=utc))
        with self.assertRaises(q.QualityError):
            q.expected_session(datetime(2027, 1, 2))

    def test_minimum_coverage_and_previous_boundaries(self):
        good = frame()
        self.assertEqual(len(q.validate_metrics(list(good.Ticker), good)), 636)
        with self.assertRaises(q.QualityError):
            q.validate_metrics(list(frame(635).Ticker), frame(635))
        with self.assertRaises(q.QualityError):
            q.validate_metrics(list(good.Ticker), good, previous=707)
        larger = frame(637)
        self.assertEqual(len(q.validate_metrics(list(larger.Ticker), larger, previous=707)), 637)
        with self.assertRaises(q.QualityError):
            q.validate_metrics(list(frame(708).Ticker), good)

    def test_invalid_prices_duplicates_and_missing_columns(self):
        bad = frame()
        candidates = list(bad.Ticker)
        bad.loc[0, "Price"] = float("nan")
        with self.assertRaisesRegex(q.QualityError, "invalid_metrics"):
            q.validate_metrics(candidates, bad)
        bad = frame()
        bad.loc[0, "Ticker"] = bad.loc[1, "Ticker"]
        with self.assertRaisesRegex(q.QualityError, "invalid_symbol"):
            q.validate_metrics(candidates, bad)
        with self.assertRaisesRegex(q.QualityError, "invalid_columns"):
            q.validate_metrics(candidates, frame().drop(columns=["1d"]))

    def test_zero_signals_are_valid_only_with_complete_fresh_inputs(self):
        data = frame()
        metrics = q.validate_metrics(list(data.Ticker), data)
        history, indices, sessions, signals = context()
        self.assertEqual(validate(metrics, history, indices, sessions, signals, NOW), "2026-12-31")
        del signals["Sell"]
        with self.assertRaisesRegex(q.QualityError, "signals_unavailable"):
            validate(metrics, history, indices, sessions, signals, NOW)
        signals["Sell"] = []
        for t in list(history)[:64]:
            del history[t]
        with self.assertRaisesRegex(q.QualityError, "history_incomplete"):
            validate(metrics, history, indices, sessions, signals, NOW)

    def test_stale_index_and_mismatched_signal_are_rejected(self):
        data = frame()
        metrics = q.validate_metrics(list(data.Ticker), data)
        history, indices, sessions, signals = context()
        indices["^NDX"]["price"] = float("nan")
        with self.assertRaisesRegex(q.QualityError, "indices_invalid"):
            validate(metrics, history, indices, sessions, signals, NOW)
        indices["^NDX"]["price"] = 100.
        sessions["^GSPC"] = pd.to_datetime(["2026-12-29", "2026-12-30"])
        with self.assertRaisesRegex(q.QualityError, "index_session_unavailable"):
            validate(metrics, history, indices, sessions, signals, NOW)
        sessions["^GSPC"] = DATES
        signals["Sell"] = [signal(101.)]
        with self.assertRaisesRegex(q.QualityError, "signals_invalid"):
            validate(metrics, history, indices, sessions, signals, NOW)
        signals["Sell"] = [signal()]
        self.assertEqual(validate(metrics, history, indices, sessions, signals, NOW), "2026-12-31")
        signals["Sell"][0]["RSI"] = float("nan")
        with self.assertRaisesRegex(q.QualityError, "signals_invalid"):
            validate(metrics, history, indices, sessions, signals, NOW)

    def test_silent_signal_calculation_failures_are_rejected(self):
        import market_logic
        data = frame()
        metrics = q.validate_metrics(list(data.Ticker), data)
        history, indices, sessions, signals = context()
        diagnostics = {}
        result = market_logic.get_todays_signals({"BAD": history["T0000"]}, diagnostics=diagnostics)
        self.assertEqual(diagnostics, {"eligible": 1, "failed": 1})
        self.assertEqual(result, signals)
        with self.assertRaisesRegex(q.QualityError, "signal_calculation_incomplete"):
            q.validate_context(metrics, history, indices, sessions, result, NOW,
                               signal_diagnostics={"eligible": 636, "failed": 64})
        self.assertEqual(q.validate_context(metrics, history, indices, sessions, result, NOW,
                                            signal_diagnostics={"eligible": 636, "failed": 63}), "2026-12-31")

    def test_real_signal_calculation_reports_success(self):
        import market_logic
        n = 260
        close = 100 + np.arange(n) * .03 + 2 * np.sin(np.arange(n) * .19)
        bars = pd.DataFrame({"Open": close - .2, "High": close + 1, "Low": close - 1,
                             "Close": close, "Volume": 1000000 + np.arange(n) * 100},
                            index=pd.bdate_range(end="2026-12-31", periods=n))
        diagnostics = {}
        signals = market_logic.get_todays_signals({"TEST": bars}, diagnostics=diagnostics)
        self.assertEqual(diagnostics, {"eligible": 1, "failed": 0})
        items = [item for group in signals.values() for item in group]
        self.assertTrue(items)
        self.assertAlmostEqual(items[0]["DailyPct"], (close[-1] - close[-2]) / close[-2] * 100)

    def test_previous_count_never_treats_corruption_as_empty(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "previous.csv"
            self.assertEqual(q.previous_count(path), 0)
            path.write_text("Ticker,Price\nA,1\nB,2\n")
            self.assertEqual(q.previous_count(path), 2)
            path.write_text("Ticker,Price\nA,1\nA,2\n")
            with self.assertRaises(q.QualityError):
                q.previous_count(path)

    def test_batch_rejects_small_universe_before_overwriting_files(self):
        import update_data as batch
        with tempfile.TemporaryDirectory() as folder, contextlib.chdir(folder):
            path = Path("data/momentum_cache.csv")
            path.parent.mkdir()
            path.write_text("Ticker,Price\nOLD,100\n")
            small = frame(635)
            with patch.object(batch.market_logic, "get_momentum_candidates", return_value=list(small.Ticker)), \
                    patch.object(batch.market_logic, "calculate_momentum_metrics", return_value=(small, {})), \
                    patch("weekly_discovery.published_symbols", return_value={"OLD"}), \
                    contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(q.QualityError, "coverage_low"):
                    batch.main()
            self.assertEqual(path.read_text(), "Ticker,Price\nOLD,100\n")
            self.assertEqual(list(path.parent.iterdir()), [path])


if __name__ == "__main__":
    unittest.main()
