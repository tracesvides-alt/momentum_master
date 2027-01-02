"""3-5: deterministic boundary tests for optional daily indicators."""
import unittest

import pandas as pd

import market_regime
import stage2_indicators


def stage_fixture(count=10):
    dates = pd.bdate_range(end="2026-12-31", periods=262)
    history, rows = {}, []
    for i in range(count):
        symbol = f"T{i}"
        closes = [100 + n * (1 + i % 3) / 10 for n in range(len(dates))]
        history[symbol] = pd.DataFrame({"Close": closes}, index=dates)
        rows.append({"Ticker": symbol, "Price": closes[-1],
                     "1y": (closes[-1] / closes[-252] - 1) * 100})
    return pd.DataFrame(rows), history, {"^GSPC": dates[-2:]}


def regime_fixture():
    dates = pd.bdate_range(end="2026-12-31", periods=220)
    spy = pd.DataFrame({"Close": [100 + n / 10 for n in range(220)]}, index=dates)
    vix = pd.DataFrame({"Close": [18.5]}, index=dates[-1:])
    return {"SPY": spy}, {"^GSPC": dates[-2:]}, vix


class DecisionBoundaryTests(unittest.TestCase):
    def test_stage2_daily_universe_635_636_637(self):
        frame, history, sessions = stage_fixture(637)
        for count in (635, 636, 637):
            with self.subTest(count=count):
                inputs = (frame.iloc[:count], history, sessions, "a" * 64)
                if count < 636:
                    with self.assertRaisesRegex(ValueError, "daily universe"):
                        stage2_indicators.build(*inputs)
                else:
                    self.assertEqual(stage2_indicators.build(*inputs)["universe_count"], count)

    def test_stage2_fresh_coverage_89_90_91_percent(self):
        frame, history, sessions = stage_fixture(100)
        for fresh in (89, 90, 91):
            with self.subTest(fresh=fresh):
                available = {f"T{i}": history[f"T{i}"] for i in range(fresh)}
                before = frame.copy(deep=True)
                inputs = (frame, available, sessions, "a" * 64)
                if fresh < 90:
                    with self.assertRaisesRegex(ValueError, "Insufficient current"):
                        stage2_indicators.build(*inputs, minimum_rows=100)
                else:
                    data = stage2_indicators.build(*inputs, minimum_rows=100)
                    self.assertEqual(data["rs_count"], fresh)
                    self.assertIsNone(data["rows"]["T99"]["rs_rating"])
                pd.testing.assert_frame_equal(before, frame)

    def test_stage2_history_length_and_calendar_coverage_independently(self):
        frame, history, sessions = stage_fixture()
        end = pd.Timestamp("2026-12-31")
        for bars, days, ready in (
            (244, 357, False), (245, 356, False), (245, 357, True),
            (245, 358, True), (246, 357, True), (251, 364, True),
            (252, 364, True), (253, 364, True),
        ):
            with self.subTest(bars=bars, days=days):
                # Unique daily dates, evenly sampled across the supplied calendar span.
                dates = [end - pd.Timedelta(days=days - i * days // (bars - 1))
                         for i in range(bars)]
                closes = [100 + i for i in range(bars)]
                current_history = dict(history, T0=pd.DataFrame({"Close": closes}, index=dates))
                current_frame = frame.copy(deep=True)
                current_frame.loc[0, "Price"] = closes[-1]
                current_frame.loc[0, "1y"] = (closes[-1] / closes[-min(252, bars)] - 1) * 100
                row = stage2_indicators.build(current_frame, current_history, sessions,
                                               "a" * 64, minimum_rows=10)["rows"]["T0"]
                self.assertEqual(row["status"], "ready" if ready else "history_short")
                self.assertEqual(row["rs_rating"] is not None, ready)
                self.assertEqual(row["high52"] is not None, ready)

    def test_regime_spy_history_199_200_201(self):
        history, sessions, vix = regime_fixture()
        for bars in (199, 200, 201):
            with self.subTest(bars=bars):
                spy = history["SPY"].tail(bars)
                original = spy.copy(deep=True)
                row = market_regime.build({"SPY": spy}, sessions, vix, "a" * 64)
                self.assertEqual(row["status"], "ready" if bars >= 200 else "unavailable")
                if bars >= 200:
                    self.assertAlmostEqual(row["sma200"], spy["Close"].tail(200).mean())
                else:
                    self.assertEqual(row["reason"], "spy_unavailable")
                    self.assertNotIn("sma200", row)
                pd.testing.assert_frame_equal(original, spy)

    def test_regime_vix_nonpositive_and_date_mismatch(self):
        history, sessions, vix = regime_fixture()
        for value in (-0.001, 0, 0.001):
            with self.subTest(value=value):
                candidate = vix.assign(Close=value)
                row = market_regime.build(history, sessions, candidate, "a" * 64)
                self.assertEqual(row["status"], "ready" if value > 0 else "unavailable")
        for offset in (-1, 1):
            with self.subTest(offset=offset):
                candidate = vix.set_axis(vix.index + pd.Timedelta(days=offset))
                row = market_regime.build(history, sessions, candidate, "a" * 64)
                self.assertEqual(row["reason"], "vix_unavailable")


if __name__ == "__main__":
    unittest.main()
