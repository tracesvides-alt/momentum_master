from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock

import pandas as pd

import mobile_universe as mobile
import weekly_discovery as w


def series(day="2026-12-31", n=260):
    return pd.DataFrame({"Close": 50., "Volume": 200_000.},
                        index=pd.bdate_range(end=day, periods=n))


def reference(data):
    return w.observations(data, ("Close",))


class FeatureTests(unittest.TestCase):
    def test_weekend_utc_and_holiday_retry(self):
        for instant in ("2027-01-01T21:00Z", "2027-01-02T21:00Z", "2027-01-03T21:00Z"):
            self.assertEqual(w.week_end(datetime.fromisoformat(instant)),
                             (date(2027, 1, 1), date(2026, 12, 31)))
        for instant in ("2027-01-04T21:00Z", "2027-01-08T20:59Z"):
            self.assertIsNone(w.week_end(datetime.fromisoformat(instant)))
        self.assertEqual(w.week_end(datetime.fromisoformat("2027-07-09T21:00Z"))[1], date(2027, 7, 9))

    def test_high_volume_and_cross(self):
        data = series()
        ref = reference(data)
        data.iloc[-1] = [60., 400_000.]
        state, item = w.analyze(data, ref)
        self.assertEqual(state, "eligible")
        self.assertEqual(item["reasons"], ["high52", "volume", "cross200"])
        self.assertAlmostEqual(item["spyDiff"], 20)
        self.assertEqual(item["rvol"], 2)
        data.iloc[-2, 0] = 55
        self.assertNotIn("cross200", w.analyze(data, ref)[1]["reasons"])
        data.iloc[-1] = [55*.98, 399999.]
        self.assertEqual(w.analyze(data, ref)[1]["reasons"], ["near52"])
        data.iloc[-1, 0] -= 0.001
        self.assertEqual(w.analyze(data, ref)[1]["reasons"], [])

    def test_aligned_spy_changes_and_missing_values(self):
        spy = series()
        spy.iloc[-22, 0] = 40
        equity = series()
        equity.iloc[-22, 0] = 25
        item = w.analyze(equity, reference(spy))[1]
        self.assertEqual((item["ret1m"], item["spyDiff"]), (100., 75.))
        short = equity.tail(20)
        item = w.analyze(short, reference(spy))[1]
        self.assertTrue(all(item[k] is None for k in ("ret1m","ret3m","ret6m","spyDiff","rvol","high52Prior","sma200")))
        self.assertFalse(item["dailyEligible"])
        self.assertEqual(item["reasons"], [])
        self.assertEqual(w.analyze(short.tail(19), reference(spy))[0], "short")

    def test_no_ipo_inference_from_history_length(self):
        data = series()
        recent = data.tail(30)
        first = recent.index[0].date()
        for start in [None, first-timedelta(days=1)]:
            self.assertEqual(w.analyze(recent, reference(data), start)[1]["reasons"], [])
        self.assertEqual(w.analyze(recent, reference(data), first)[1]["reasons"], ["recentTrading"])
        self.assertNotIn("recentTrading", w.analyze(data, reference(data), data.index[0].date())[1]["reasons"])
        self.assertIsNone(w.first_trade({"firstTradeDateMilliseconds": "unknown"}))

    def test_fail_closed_on_stale_gaps_invalid_and_illiquid(self):
        b = series()
        ref = reference(b)
        self.assertEqual(w.analyze(b, ref)[0], "eligible")
        for bars, status in [(b.iloc[:-1], "stale"), (b.drop(b.index[-2]), "gap"),
                             (b[::-1], "invalid"), (b.assign(Close=float("nan")), "invalid"),
                             (b.assign(Close=49.99), "illiquid"), (b.assign(Volume=199999.), "illiquid"),
                             (b.assign(Close=4.99, Volume=9_000_000.), "illiquid")]:
            self.assertEqual(w.analyze(bars, ref)[0], status)
        self.assertEqual(w.analyze(b.assign(Close=5., Volume=2_000_000.), ref)[0], "eligible")

    def test_ties_and_consistent_limit(self):
        rows = {f"X{i:02}": dict(ret1m=10 if i < 5 else -1, ret3m=None, spyDiff=0,
                                 adv20=20_000_000, reasons=["volume"]) for i in reversed(range(40))}
        ranked = w.rank(rows)
        self.assertEqual(ranked, [f"X{i:02}" for i in range(30)])
        self.assertEqual(rows["X04"]["reasons"], ["volume", "ret1m"])
        self.assertEqual(rows["X05"]["reasons"], ["volume"])

    def test_bounded_rotating_and_no_duplicates(self):
        names = {f"X{i}": f"Company {i}" for i in range(400)}
        quotes = {t: {"regularMarketVolume": int(t[1:])} for t in names}
        select = lambda d: w.shortlist(names, {"X0"}, ["X0","X1","X1","OLD"], quotes, d)
        a = select(date(2027, 1, 1))
        self.assertEqual(len(set(a)), w.EXTRA)
        self.assertEqual(a[:2], ["X1","X399"])
        self.assertNotIn("X0", a)
        self.assertEqual(a, select(date(2027, 1, 1)))
        self.assertNotEqual(a, select(date(2027, 1, 8)))

    def test_continuing_returning_new_and_gap(self):
        old = {"ticker":"X","first":"2026-12-18","streak":2}
        weeks = [{"friday":"2026-12-18","rows":[dict(old,ticker="Y")]},
                 {"friday":"2026-12-25","rows":[old]}]
        picks = [{"ticker":t} for t in "XYZ"]
        w.track(picks, weeks, date(2027,1,1), date(2026,12,31))
        self.assertEqual([r["state"] for r in picks], ["continuing","returning","new"])
        self.assertEqual([r["streak"] for r in picks], [3,1,1])
        self.assertEqual(picks[1]["first"], "2026-12-18")
        w.track(picks, weeks, date(2027,1,8), date(2027,1,8))
        self.assertTrue(all(r["state"]=="unknown" and r["streak"]==1 for r in picks))

    def test_priority_never_bypasses_daily_filter(self):
        bars = series()
        rows = {t: {**dict.fromkeys(mobile.FIELDS, 0.), "Price":50., "Ticker":t} for t in "ABC"}
        def calc(ts, **kwargs):
            return pd.DataFrame(rows.values()), {t: bars.assign(Volume=1 if t=="A" else 200000) for t in ts}
        selected = mobile.select(rows, {"B":{}}, 1, bars.index, calc, time.monotonic()+2, ["A","C"])
        self.assertEqual(list(selected), ["C"])


    def test_price_extraction_and_retry_missing_symbols(self):
        bars = series()
        grouped = pd.concat({"AAA": bars, "BBB": bars * 2}, axis=1)
        self.assertEqual(w.extract_prices(grouped, "BBB").iloc[-1]["Close"], 100.)
        self.assertIsNone(w.extract_prices(grouped, "CCC"))
        self.assertIsNone(w.extract_prices(bars, "AAA"))
        self.assertIsNotNone(w.extract_prices(bars, "AAA", single=True))
        calls = []
        def fetch(symbols, **kwargs):
            calls.append(list(symbols))
            return pd.concat({"AAA": bars}, axis=1) if len(calls) == 1 else bars
        result = w.fetch_extra(["AAA", "BBB"], fetch=fetch, pause=lambda _:None)
        self.assertEqual(set(result), {"AAA", "BBB"})
        self.assertEqual(calls, [["AAA", "BBB"], ["BBB"]])

    def test_zero_historical_volume_is_valid(self):
        bars = series()
        bars.loc[bars.index[:-1], "Volume"] = 0
        bars.iloc[-1, 1] = 5_000_000
        state, item = w.analyze(bars, reference(series()))
        self.assertEqual(state, "eligible")
        self.assertIsNone(item["rvol"])


class WeeklyTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/"weekly.json"
        base = series()
        self.history = {f"B{i}":base for i in range(707)}
        self.names = {t:t for t in list(self.history)+["EXTRA"]}
        other = base.copy()
        other.iloc[-1] = [80., 500_000.]
        self.args = dict(history=self.history, sessions={"^GSPC":base.index[-2:]},
                         metadata={"B1":{"name":"Name","summary":"NEVER_COPY"}},
                         mobile=("2026-12-31", self.names, {}, {}, {"trading_date":"2026-12-31","rows":{}}),
                         path=self.path, now=datetime(2027,1,2,21,tzinfo=timezone.utc),
                         listing=lambda:("2026-12-31", self.names),
                         source=lambda: [("EXTRA", {"regularMarketChangePercent":60})],
                         benchmark=lambda:base, download=lambda ts:{"EXTRA":other})

    def test_full_run_repeat_and_daily_priority(self):
        self.assertEqual(w.run(**self.args), "saved")
        raw = self.path.read_bytes()
        self.assertNotIn(b"NEVER_COPY",raw)
        week, = w.read_weeks(self.path)
        self.assertEqual(week["date"], "2026-12-31")
        self.assertEqual(week["eligible"], 1)
        self.assertEqual(week["selectionScope"], "outside_daily")
        self.assertEqual(len(week["rows"]),1)
        self.assertEqual({r["ticker"] for r in week["rows"]}, {"EXTRA"})
        top = week["rows"][0]
        self.assertEqual((top["ticker"], top["state"], top["source"]), ("EXTRA","unknown","directory"))
        self.assertIsNone(top["stage2"])
        self.assertEqual(w.daily_priority(date(2026,12,31), path=self.path), [])
        self.assertEqual(w.daily_priority(date(2027,1,4), self.history, self.path), ["EXTRA"])
        self.assertEqual(w.daily_priority(date(2027,1,9), path=self.path), [])
        blocked = Mock(side_effect=AssertionError)
        self.assertEqual(w.run(**{**self.args,"benchmark":blocked}),"already recorded")
        self.assertEqual(self.path.read_bytes(),raw)
        blocked.assert_not_called()
        self.assertNotIn("EXTRA", self.history)

    def test_bad_source_preserves_previous(self):
        w.run(**self.args)
        raw = self.path.read_bytes()
        with self.assertRaises(ValueError):
            w.run(**{**self.args, "now":datetime(2027,1,9,tzinfo=timezone.utc)})
        self.assertEqual(self.path.read_bytes(),raw)
        self.path.write_text("{")
        with self.assertRaises(ValueError):
            w.run(**self.args)
        self.assertEqual(self.path.read_text(),"{")

    def test_invalid_benchmark_or_failed_external_does_not_publish(self):
        for override in [dict(benchmark=lambda:series().iloc[:-1]),dict(download=lambda _:{}),
                         dict(history={**self.history, "B0.1":series(), "B0-1":series()},
                              mobile=("2026-12-31",{**self.names,"B0-1":"test"},{},{},
                                      {"trading_date":"2026-12-31","rows":{}}))]:
            with self.assertRaises(ValueError):
                w.run(**{**self.args, **override})
        self.assertFalse(self.path.exists())

    def test_missing_daily_extension_cannot_publish(self):
        with self.assertRaisesRegex(ValueError, "Complete daily universe"):
            w.run(**{**self.args,"mobile":None})
        self.assertFalse(self.path.exists())

    def test_published_symbols_excluded_when_mobile_export_fails(self):
        self.assertEqual(w.run(**{**self.args, "mobile":None, "published":set(self.history)}), "saved")
        self.path.unlink()
        with self.assertRaises(ValueError):
            w.run(**{**self.args, "mobile":None, "published":set(self.history) | {"EXTRA"}})
        self.assertFalse(self.path.exists())

    def test_published_extension_is_included_in_exclusion(self):
        folder = self.path.parent
        (folder / "momentum_cache.csv").write_text("Ticker\n" + "\n".join(self.history))
        (folder / "mobile_extension.json").write_text(json.dumps({"schema":1,"members":{"EXTRA":{}}}))
        self.assertIn("EXTRA", w.published_symbols(folder))
        self.assertEqual(len(w.published_symbols(folder)), 708)

    def test_published_only_uses_no_daily_download(self):
        bars = series()
        bars.iloc[-1] = [80., 500_000.]
        params = {**self.args, "history":{}, "mobile":None, "published":set(self.history),
                  "published_only":True, "benchmark":lambda:bars,
                  "sessions":{"^GSPC":bars.index[-2:]}}
        self.assertEqual(w.run(**params), "saved")
        week = w.read_weeks(self.path)[0]
        self.assertEqual(week["daily"], 707)
        self.assertEqual([r["ticker"] for r in week["rows"]], ["EXTRA"])

    def test_liquidity_exclusion_is_not_download_failure(self):
        bars = series()
        bars.iloc[-1] = [80., 500_000.]
        symbols = [f"E{i}" for i in range(10)]
        names = {**self.names, **dict.fromkeys(symbols, "Company")}
        extras = {t: (bars if i < 6 else bars.assign(Volume=100))
                  for i,t in enumerate(symbols)}
        params = {**self.args, "history":{}, "mobile":None, "published":set(self.history),
                  "published_only":True, "benchmark":lambda:series(),
                  "sessions":{"^GSPC":bars.index[-2:]},
                  "listing":lambda:("2026-12-31",names), "source":lambda:[],
                  "download":lambda _:extras}
        self.assertEqual(w.run(**params), "saved")
        self.path.unlink()
        extras = {t: bars for t in symbols[:6]}
        with self.assertRaisesRegex(ValueError, "Insufficient weekly coverage"):
            w.run(**params)
        self.assertFalse(self.path.exists())

    def test_daily_coverage_cannot_hide_external_download_failure(self):
        symbols = [f"E{i}" for i in range(10)]
        names = {**self.names, **dict.fromkeys(symbols, "Company")}
        params = {**self.args, "mobile":None, "published":set(self.history),
                  "listing":lambda:("2026-12-31",names), "source":lambda:[],
                  "download":lambda _:{"E0":series()}}
        with self.assertRaisesRegex(ValueError, "Insufficient weekly coverage"):
            w.run(**params)
        self.assertFalse(self.path.exists())

    def test_replace_mixed_current_week_once(self):
        w.run(**self.args)
        weeks=w.read_weeks(self.path)
        weeks[-1].pop("selectionScope")
        w.write_weeks(self.path,weeks)
        self.assertEqual(w.run(**self.args),"saved")
        self.assertEqual(len(w.read_weeks(self.path)),1)
        self.assertEqual(w.run(**self.args),"already recorded")

    def test_weekday_makes_no_calls(self):
        self.assertEqual(w.run(**{**self.args,"now":datetime(2027,1,5,21,tzinfo=timezone.utc),
                                  "benchmark":Mock(side_effect=AssertionError)}), "weekday")
        self.assertFalse(self.path.exists())

    def test_missing_bulk_quotes_recorded(self):
        self.assertEqual(w.run(**{**self.args,"source":Mock(side_effect=TimeoutError)}),"saved")
        self.assertFalse(w.read_weeks(self.path)[-1]["bulkComplete"])

    def test_archive_rolls_at_thirteen_weeks_and_rejects_duplicates(self):
        weeks = []
        for k in range(14):
            friday = date(2027,1,8)+timedelta(weeks=k)
            day = friday-timedelta(days=int(friday.isoformat() in w.CLOSED_FRIDAYS))
            weeks.append({"friday":friday.isoformat(),"date":day.isoformat(),"rows":[]})
        w.write_weeks(self.path, weeks)
        self.assertEqual(w.read_weeks(self.path), weeks[1:])
        w.write_weeks(self.path, weeks + weeks[-1:])
        with self.assertRaises(ValueError):
            w.read_weeks(self.path)

    def test_weekly_integration_with_mobile_and_second_week(self):
        def run_day(day, now):
            bars = series(day)
            history = {f"B{i}":bars for i in range(707)}
            extras = {f"C{i}":bars for i in range(293)}
            names = {k:k for k in {**history, **extras}}
            stage = {"trading_date":day, "rows":{}}
            params = {**self.args, "now":datetime.fromisoformat(now), "history":history,
                      "sessions":{"^GSPC":bars.index[-2:]}, "benchmark":lambda:bars,
                      "mobile":(day,{**names,"EXTRA":"EXTRA"},extras,{},stage), "listing":Mock(side_effect=AssertionError),
                      "source":lambda:[("EXTRA",{})],"download":lambda ts:{"EXTRA":bars},
                      "listing":lambda:(day,{**names,"EXTRA":"EXTRA"})}
            self.assertEqual(w.run(**params),"saved")
            self.assertEqual(len(history),707)
            self.assertEqual(len(extras),293)
        run_day("2026-12-31","2027-01-02T21:00Z")
        run_day("2027-01-08","2027-01-08T21:00Z")
        first,second = w.read_weeks(self.path)
        self.assertEqual(second["eligible"],1)
        self.assertTrue(all(r["state"]=="continuing" and r["streak"]==2 and r["first"]==first["date"]
                            for r in second["rows"]))
