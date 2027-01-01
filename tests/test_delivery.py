"""Use local, temporary Git remotes and fake senders only."""

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pandas as pd

import generate_tweet as batch
from migration import delivery as d


DAY = "2026-12-31"
URL = "https://example.invalid/api/webhooks/100/PRIVATE_TOKEN"
REPORTS = {"market": "PRIVATE_BODY", "signal": "OTHER_BODY"}


class LedgerTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.enterContext(contextlib.chdir(tmp.name))
        for args in (["init", "--quiet", "--bare", "remote.git"], ["init", "--quiet"],
                     ["config", "user.name", "Offline"], ["config", "user.email", "offline@example.invalid"],
                     ["remote", "add", "origin", str(Path("remote.git").absolute())]):
            subprocess.run(["git", *args], check=True, capture_output=True)
        self.sender = Mock(return_value="sent")

    def dispatch(self, day=DAY, url=URL, **kwargs):
        return d.dispatch(day, REPORTS, url, sender=self.sender, **kwargs)

    def test_same_day_new_runner_skips_sent_but_new_day_and_target_send(self):
        self.dispatch()
        self.dispatch()
        self.dispatch(url=URL.replace("PRIVATE_TOKEN", "ROTATED"))
        self.assertEqual(self.sender.call_count, 2)
        self.dispatch(day="2027-01-04")
        self.dispatch(url=URL.replace("/100/", "/200/"))
        self.assertEqual(self.sender.call_count, 6)
        saved = d.Ledger().rows
        self.assertEqual(len(saved), 6)
        self.assertNotIn("PRIVATE", json.dumps(saved))
        self.assertNotIn("example.invalid", json.dumps(saved))

    def test_known_rejection_is_retryable_unknown_is_not(self):
        self.sender.side_effect = ["rejected", TimeoutError("PRIVATE_TOKEN"), "sent"]
        self.assertEqual(set(self.dispatch().values()), {"rejected", "unknown"})
        self.assertEqual(set(self.dispatch().values()), {"sent", "unknown"})
        self.assertEqual(self.sender.call_count, 3)
        self.assertEqual(self.sender.call_args.args[1], REPORTS["market"])

    def test_failed_final_push_leaves_pending_and_no_resend(self):
        class Interrupted(d.Ledger):
            def save(self):
                if self.head:
                    raise d.LedgerError("write failed")
                super().save()
        with self.assertRaises(d.LedgerError):
            self.dispatch(ledger_factory=Interrupted)
        self.assertEqual(set(self.dispatch().values()), {"pending"})
        self.assertEqual(self.sender.call_count, 2)

    def test_racing_writers_only_one_can_send(self):
        first, other = d.Ledger(), d.Ledger()
        self.dispatch(ledger_factory=lambda: first)
        with self.assertRaises(d.LedgerError):
            self.dispatch(ledger_factory=lambda: other)
        self.assertEqual(self.sender.call_count, 2)

    def test_invalid_trade_day_or_endpoint_sends_nothing(self):
        for params in ({"day": ""}, {"day": "2027-01-02"}, {"url": "http://example.invalid/x"}):
            with self.assertRaises(ValueError):
                self.dispatch(**params)
        self.sender.assert_not_called()

    def test_data_only_and_non_main_do_not_collect_or_send(self):
        collect = Mock()
        for event, branch in (("workflow_dispatch", "main"), ("schedule", "topic")):
            with patch.dict(os.environ, GITHUB_EVENT_NAME=event, GITHUB_REF="refs/heads/" + branch), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(d.run(collect), 0)
        collect.assert_not_called()


class ReportTests(unittest.TestCase):
    def test_discord_wait_malformed_http_errors_and_timeouts(self):
        http = SimpleNamespace(post=Mock())
        with patch.dict(sys.modules, {"requests": http}):
            for code, body, expected in ((200, {"id": "x"}, "sent"), (204, {}, "unknown"),
                                         (200, {}, "unknown"), (429, {}, "rejected"),
                                         (403, {}, "rejected"), (500, {}, "unknown"),
                                         (408, {}, "unknown"), (301, {}, "unknown")):
                http.post.return_value = SimpleNamespace(status_code=code, json=lambda: body)
                self.assertEqual(d.post(URL, {}), expected)
            self.assertEqual(http.post.call_args.kwargs["params"], {"wait": "true"})
            self.assertFalse(http.post.call_args.kwargs["allow_redirects"])
            http.post.side_effect = TimeoutError("PRIVATE_TOKEN")
            self.assertEqual(d.post(URL, {}), "unknown")

    def test_report_failure_does_not_stop_independent_reports_or_log_payload(self):
        output = io.StringIO()
        def prepare(result):
            print("PRIVATE_BODY", file=sys.stderr)
            result["signal"] = "PRIVATE_BODY"
        with patch.object(batch, "prepare_market", side_effect=RuntimeError("PRIVATE_BODY")), \
                patch.object(batch, "prepare_existing_reports"), \
                patch.object(batch, "prepare_signals", side_effect=prepare), \
                patch.dict(os.environ, GITHUB_EVENT_NAME="schedule", GITHUB_REF="refs/heads/main",
                           MARKET_SESSION=DAY, DISCORD_WEBHOOK_URL=URL), \
                patch.object(d, "dispatch", return_value={"test": "sent"}) as send, \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            self.assertEqual(d.run(batch.collect), 1)
        send.assert_called_once_with(DAY, {"signal": "PRIVATE_BODY"}, URL)
        self.assertNotIn("PRIVATE", output.getvalue())

    def test_session_uses_majority_when_mobile_snapshot_fails(self):
        with patch.dict(sys.modules, {"yfinance": SimpleNamespace()}):
            from update_data import record_market_session
        with TemporaryDirectory() as folder, patch.dict(os.environ, GITHUB_OUTPUT=folder+"/out"), \
                contextlib.redirect_stdout(io.StringIO()):
            pair = pd.to_datetime(["2026-12-30", DAY])
            other = pd.to_datetime(["2026-12-29", "2026-12-30"])
            record_market_session({"^DJI": pair, "^GSPC": other})
            record_market_session({"^DJI": pair, "^NDX": pair, "BTC-USD": other})
            self.assertEqual(Path(folder, "out").read_text(), f"market_session={DAY}\n")

    def test_schedule_uses_one_update_and_saves_before_notifications(self):
        text = Path(".github/workflows/daily_update.yml").read_text()
        self.assertEqual(text.count("python update_data.py"), 1)
        self.assertEqual(text.count("python generate_tweet.py"), 1)
        self.assertLess(text.index("git push origin"), text.index("python generate_tweet.py"))
        self.assertIn("if: github.event_name == 'schedule'", text)
        self.assertNotIn("git add -f data/", text)


if __name__ == "__main__":
    unittest.main()
