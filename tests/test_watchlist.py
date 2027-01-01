"""No network, private files, credentials or actual webhooks are used here."""

import contextlib
from datetime import datetime
import io
import json
import logging
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import generate_tweet as daily
from watchlist_config import (
    SECRET, WatchlistError, load_watchlist, parse_watchlist, verify_migration,
)


def document(items):
    return json.dumps({"watchlist": items})


@contextlib.contextmanager
def capture():
    output = io.StringIO()
    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
        yield output


class PrivateSettings(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "legacy.json"
        self.items = [f"TEST{i}" for i in range(9)]
        self.raw = document(self.items)
        self.path.write_text(self.raw, encoding="utf-8")
        env = patch.dict(os.environ, {SECRET: ""})
        env.start()
        self.addCleanup(env.stop)

    def test_absent_secret_only_uses_existing_legacy_file(self):
        self.assertEqual(load_watchlist(self.path), self.items)
        with self.assertRaises(WatchlistError):
            load_watchlist(self.path, verify=True)
        self.path.unlink()
        with self.assertRaises(WatchlistError):
            load_watchlist(self.path)

    def test_private_only_after_removal_and_both_required_for_handover(self):
        os.environ[SECRET] = self.raw
        self.assertEqual(load_watchlist(self.path, verify=True), self.items)
        self.path.unlink()
        self.assertEqual(load_watchlist(self.path), self.items)
        with self.assertRaises(WatchlistError):
            load_watchlist(self.path, verify=True)

    def test_malformed_and_ambiguous_lists_fail_without_sensitive_details(self):
        cases = ["bad{", 'null', '[]', '{}', '{"watchlist":["DEMO"],"watchlist":[]}',
                 document([]), document([None]), document("TEST0"), document([""]),
                 document(["TEST0", " test0 "]), document(["TEST0/../"]),
                 document(["ＴＥＳＴ"]), document(["TEST0\nTEST1"])]
        for raw in cases:
            with self.subTest(raw=raw):
                os.environ[SECRET] = raw
                with self.assertRaises(WatchlistError) as exc:
                    load_watchlist(self.path)
                self.assertNotIn("TEST", str(exc.exception))
        self.assertEqual(parse_watchlist(document(["demo-a", " XX.Y ", "^ZZ"])),
                         ["DEMO-A", "XX.Y", "^ZZ"])

    def test_verify_rejects_missing_changed_and_reordered_items(self):
        for items in [self.items[:-1], self.items[::-1], self.items[:-1] + ["EXTRA"]]:
            with self.subTest(items=items), capture() as output:
                os.environ[SECRET] = document(items)
                self.assertEqual(verify_migration(self.path), 1)
                self.assertNotIn("TEST", output.getvalue())
                self.assertNotIn("EXTRA", output.getvalue())
                with self.assertRaises(WatchlistError):
                    load_watchlist(self.path)

    def test_handover_logs_only_status_and_requires_nine_entries(self):
        os.environ[SECRET] = self.raw
        with capture() as output:
            self.assertEqual(verify_migration(self.path), 0)
        self.assertIn("9 unique", output.getvalue())
        self.assertNotIn("TEST", output.getvalue())
        os.environ[SECRET] = document(self.items[:2])
        self.path.write_text(os.environ[SECRET], encoding="utf-8")
        with capture():
            self.assertEqual(verify_migration(self.path), 1)


class PrivateReport(unittest.TestCase):
    def test_weekday_and_saturday_reports_suppress_noisy_dependencies(self):
        def analyze(ticker):
            print(ticker)
            print(ticker, file=sys.stderr)
            logging.warning("sensitive %s", ticker)
            return dict(ticker=ticker, price=10, status="BUY", rsi=60, macd=0.2,
                        chandelier=9, day_return=4.0, week_return=1.0)

        before = logging.root.manager.disable
        for date, expected in [(25, 1), (26, 2)]:
            with self.subTest(day=date), patch.object(daily, "datetime") as clock, \
                    patch.object(daily, "load_watchlist", return_value=["PRIVATE_X"]), \
                    patch.object(daily, "get_stock_analysis", side_effect=analyze), \
                    patch.object(daily, "post_to_discord") as send, capture() as output:
                clock.now.return_value = datetime(2026, 12, date)
                daily.post_watchlist_reports()
                self.assertEqual(send.call_count, expected)
                for call in send.call_args_list:
                    self.assertIn("PRIVATE_X", call.args[0])
                self.assertNotIn("PRIVATE_X", output.getvalue())
                self.assertNotIn("ウォッチリスト分析", output.getvalue())
                self.assertEqual(before, logging.root.manager.disable)

    def test_failed_analysis_restores_logging_without_posting(self):
        before = logging.root.manager.disable
        with patch.object(daily, "load_watchlist", return_value=["PRIVATE_X"]), \
                patch.object(daily, "get_stock_analysis", side_effect=RuntimeError("PRIVATE_X")), \
                patch.object(daily, "post_to_discord") as send, capture() as output:
            daily.post_watchlist_reports()
        send.assert_not_called()
        self.assertEqual(before, logging.root.manager.disable)
        self.assertNotIn("PRIVATE_X", output.getvalue())

    def test_misconfigured_watchlist_does_not_stop_other_reports(self):
        with patch.object(daily, "load_cache", return_value=[]), \
                patch.object(daily, "get_major_indices", return_value=[]), \
                patch.object(daily, "get_top_movers", return_value=([], [])), \
                patch.object(daily, "get_sector_performance"), \
                patch.object(daily, "format_tweet", return_value="MARKET_BODY"), \
                patch.object(daily, "load_watchlist", side_effect=WatchlistError("Missing")), \
                patch.object(daily, "get_signal_stocks_from_history", return_value={"test": [1]}), \
                patch.object(daily, "format_signal_alert_message", return_value="SIGNAL_BODY"), \
                patch.object(daily, "post_to_discord") as send, capture() as output:
            daily.main()
        self.assertEqual([c.args[0] for c in send.call_args_list], ["MARKET_BODY", "SIGNAL_BODY"])
        self.assertNotIn("_BODY", output.getvalue())

    def test_http_error_in_either_sender_never_exposes_url(self):
        private_url = "https://example.invalid/SECRET_TEST_VALUE"
        http = SimpleNamespace(post=Mock(side_effect=OSError(private_url)),
                               exceptions=SimpleNamespace(RequestException=OSError))
        with patch.dict(sys.modules, {"requests": http}), \
                patch.object(daily, "DISCORD_WEBHOOK_URL", private_url), capture() as output:
            import discord_utils
            with patch.object(discord_utils, "requests", http), \
                    patch.object(discord_utils, "DISCORD_WEBHOOK_URL", private_url):
                self.assertFalse(daily.post_to_discord("PRIVATE_X"))
                ok, message = discord_utils.send_discord_alert("demo", "PRIVATE_X")
        self.assertFalse(ok)
        self.assertNotIn(private_url, message + output.getvalue())
        self.assertNotIn("PRIVATE_X", message + output.getvalue())
        self.assertEqual(http.post.call_count, 2)
        self.assertTrue(all(c.kwargs["timeout"] == (5, 20) for c in http.post.call_args_list))


if __name__ == "__main__":
    unittest.main()
