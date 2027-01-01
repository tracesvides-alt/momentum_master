import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd

import market_logic as market
import momentum_views as views
from migration.baseline import capture
from migration.report import GROUPS, REGIMES
from tests.samples import histories, metrics


def fixture(name):
    return json.loads((Path(__file__).parent / "fixtures" / name).read_text(encoding="utf-8"))


class OfflineBaseline(unittest.TestCase):
    def setUp(self):
        # Some legacy branches catch third-party exceptions. Check calls as well.
        for target in ("socket.socket.connect", "socket.getaddrinfo"):
            stub = patch(target, side_effect=AssertionError("Unexpected network access"))
            guard = stub.start()
            self.addCleanup(stub.stop)
            self.addCleanup(guard.assert_not_called)

    def test_original_display_results(self):
        frame = metrics()
        original = frame.copy()
        signals = market.get_todays_signals(histories())
        self.assertEqual({k: len(v) for k, v in signals.items()}, dict.fromkeys(GROUPS, 3))
        expected = fixture("expected.json")
        self.assertEqual(capture(frame, signals, "neutral"), expected)
        pd.testing.assert_frame_equal(frame, original)

    def test_picks_for_both_bull_and_bear_regimes(self):
        frame = metrics()
        expected = fixture("expected_picks.json")
        self.assertEqual(set(expected), set(REGIMES) - {"neutral"})
        for regime, picks in expected.items():
            with self.subTest(regime=regime):
                self.assertEqual(capture(frame, dict.fromkeys(GROUPS, []), regime)["picks"], picks)

    def test_consistency_applies_to_leaders_only(self):
        frame = pd.DataFrame({
            "Ticker": ["SPIKE", "TIE", "GAP", "NO_RET", "FALL"],
            "1d": [2, 2, 1, 2, -2], "5d": [9, 4, np.nan, 2, -3],
            "1mo": [8, 4, 3, np.nan, -5], "YTD": [1, -5, 0, -4, -1],
        })
        up, down = views.rank_stocks(frame, "1mo")
        self.assertEqual(up.Ticker.tolist(), ["TIE", "GAP"])
        self.assertEqual(down.Ticker.tolist(), ["FALL", "GAP", "TIE", "SPIKE", "NO_RET"])
        self.assertEqual(views.rank_stocks(frame, "YTD")[0].Ticker.iloc[0], "SPIKE")
        self.assertEqual(len(views.rank_stocks(frame, "1d")[0]), 5)

    def test_ytd_is_not_a_shorter_period_of_one_year(self):
        frame = pd.DataFrame({"Ticker": ["A"], "YTD": [500], "1y": [2]})
        self.assertEqual(len(views.rank_stocks(frame, "1y")[0]), 1)

    def test_reversal_threshold_includes_all_over_cutoff(self):
        rows = [{"Ticker": str(i), "BullScore": 110-i} for i in range(12)]
        self.assertEqual(views.reversal_candidates(rows), rows[:11])
        for row in rows[9:]:
            row["BullScore"] = 99
        self.assertEqual(views.reversal_candidates(rows), rows[:10])
        self.assertEqual(views.reversal_candidates([]), [])

    def test_empty_and_short_history_do_not_create_signals(self):
        data = histories()
        short = {k: v.tail(54) for k, v in data.items()}
        for sample in ({}, short):
            self.assertEqual(market.get_todays_signals(sample), dict.fromkeys(GROUPS, []))

    def test_small_universe_has_no_portfolio_after_exclusion(self):
        frame = metrics().head(8)
        result = capture(frame, dict.fromkeys(GROUPS, []), "neutral")
        for table in result["periods"].values():
            self.assertEqual(table["hot"], [])
            self.assertTrue(all(not item["tickers"] for item in table["portfolios"].values()))

    def test_missing_group_and_duplicate_tickers_fail(self):
        with self.assertRaises(ValueError):
            capture(metrics(), {}, "neutral")
        with self.assertRaises(ValueError):
            capture(pd.concat([metrics()] * 2), dict.fromkeys(GROUPS, []), "neutral")
        with self.assertRaises(ValueError):
            capture(metrics(), dict.fromkeys(GROUPS, []), "unknown")

    def test_existing_5d_lookbacks_are_different(self):
        """Document the two legacy conventions until a separate decision changes them."""
        close = np.arange(10.0, 270.0)
        candles = pd.DataFrame({
            "Open": close, "High": close + 1, "Low": close - 1, "Close": close,
            "Volume": 500000,
        }, index=pd.bdate_range("2024-01-01", periods=len(close)))
        yf = SimpleNamespace(
            download=lambda *a, **k: candles.copy(),
            Ticker=lambda symbol: SimpleNamespace(
                info={}, calendar={}, history=lambda **kw: candles.copy()
            ),
        )
        offline = SimpleNamespace(get=lambda *a, **k: SimpleNamespace(status_code=503))
        with patch.dict(sys.modules, {"yfinance": yf, "requests": offline}), \
             patch.object(market.time, "sleep"), redirect_stdout(io.StringIO()):
            import update_data
            frame, history = market.calculate_momentum_metrics(["DEMO"])
            self.assertAlmostEqual(frame.at[0, "5d"], 100 * (close[-1] / close[-5] - 1))
            # Run only the writer in an isolated directory. The real workflow
            # posts to Discord in a separate executable, never invoked here.
            with tempfile.TemporaryDirectory() as tmp, \
                 patch.object(market, "get_momentum_candidates", return_value=["DEMO"]), \
                 patch.object(market, "calculate_momentum_metrics", return_value=(frame, history)), \
                 patch.object(update_data, "fetch_metadata_batch", return_value={}):
                old = os.getcwd()
                try:
                    os.chdir(tmp)
                    update_data.main()
                    indices = json.loads(Path("data/indices_cache.json").read_text(encoding="utf-8"))
                finally:
                    os.chdir(old)
            for item in indices.values():
                self.assertFalse(item["error"])
                self.assertAlmostEqual(item["returns"]["5d"], 100 * (close[-1] / close[-6] - 1))
