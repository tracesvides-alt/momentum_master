import json
import tempfile
import time
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd

import mobile_universe as mobile


def bars():
    index = pd.bdate_range(end="2026-12-31", periods=260)
    return pd.DataFrame({"Close": 50., "Volume": 200_000}, index=index)


def metrics(t):
    return {"Ticker": t, **dict.fromkeys(mobile.FIELDS, 0.), "Price": 50., "RSI": 50., "RVOL": 1.}


def fixture(path):
    base = pd.DataFrame([metrics(f"B{i}") for i in range(707)])
    base.to_csv(path, index=False)
    b = bars()
    shared = {t: b for t in base.Ticker}
    def calculate(ts, *, include_fundamentals):
        assert not include_fundamentals
        return pd.DataFrame(map(metrics, ts)), {t: b for t in ts}
    def signals(history):
        assert set(history).isdisjoint(shared)
        return {k: [] for k in ["Buy_Breakout", "Buy_Reversal", "Buy_Reentry", "Sell"]}
    names = {f"C{i}": f"Company {i}" for i in range(330)}
    return (base, shared, {"^GSPC": b.index[-2:]}, path), dict(
        logic=SimpleNamespace(calculate_momentum_metrics=calculate, get_todays_signals=signals),
        listing=lambda: ("2026-12-31", names), source=lambda: ((k, {}) for k in names),
        path=path.with_name("mobile_extension.json"))


class UniverseTests(unittest.TestCase):
    def test_directory(self):
        raw = "\n".join(["Symbol|Security Name|Test Issue|Listing Exchange|ETF|NextShares",
                         "ABC.A|Example Class A Common Stock|N|Q|N|N",
                         "ETF|Fund Common Shares|N|Q|Y|N", "WW|Common Stock Warrants|N|N|N|N",
                         "DD|American Depositary Shares of Common Stock|N|N|N|N",
                         "TEST|Test Common Stock|Y|Q|N|N",
                         *[f"S{i}|Example Common Shares|N|N|N|N" for i in range(2000)],
                         "File Creation Time: 1231202617:00|||||"])
        stamp, result = mobile.directory(raw, date(2027, 1, 2))
        self.assertEqual(stamp, "2026-12-31")
        self.assertIn("ABC-A", result)
        self.assertEqual(len(result), 2001)
        with self.assertRaises(ValueError):
            mobile.directory(raw, date(2027, 1, 8))
        with self.assertRaises(ValueError):
            mobile.directory(raw.replace("Common Shares", "Warrants"), date(2027, 1, 2))

    def test_turnover_threshold_and_bars(self):
        b, row = bars(), metrics("C")
        self.assertEqual(mobile.turnover(row, b, b.index), 10_000_000)
        for bad in (b.iloc[:-1], b.iloc[-244:], b.drop(b.index[-2]), b[::-1]):
            self.assertIsNone(mobile.turnover(row, bad, b.index))
        for value in (0, 199999, float("nan")):
            changed = b.copy()
            changed.iloc[-2, 1] = value
            self.assertIsNone(mobile.turnover(row, changed, b.index))
        cheap = b.assign(Close=4.99, Volume=5_000_000)
        self.assertIsNone(mobile.turnover(dict(row, Price=4.99), cheap, b.index))
        self.assertIsNone(mobile.turnover(row, b.assign(Volume=199999), b.index))

    def test_prior_first_and_fallback(self):
        def failed():
            raise TimeoutError
        names = {"A": "A", "B": "B", "C": "C", "D": "D"}
        self.assertEqual(list(mobile.pool(names, {"B"}, {"C": {}, "B": {}, "X": {}}, 2, failed))[0], "C")
        b = bars()
        def calc(ts, **kwargs):
            return pd.DataFrame(map(metrics, ts)), {t: b.assign(Volume=500_000 if t != "C" else 200_000) for t in ts}
        result = mobile.select(names, {"C"}, 2, b.index, calc, time.monotonic()+5)
        self.assertEqual(list(result), ["C", "A"])

    def test_full_and_retry_without_side_effects(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "base.csv"
            args, kw = fixture(path)
            original = path.read_bytes()
            mobile.export_mobile(*args, **kw)
            output = kw["path"].read_bytes()
            data = json.loads(output)
            self.assertEqual(len(data["members"]), 293)
            self.assertEqual(data["stage"]["rs_count"], 1000)
            self.assertEqual(len(args[1]), 707)
            self.assertEqual(path.read_bytes(), original)
            mobile.export_mobile(*args, **kw)
            self.assertEqual(kw["path"].read_bytes(), output)
            kw["listing"] = lambda: ("2026-12-31", {"C": "Only one"})
            with self.assertRaises(ValueError):
                mobile.export_mobile(*args, **kw)
            self.assertEqual(kw["path"].read_bytes(), output)
