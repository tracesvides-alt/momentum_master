"""Use temporary Git remotes and fake Discord responses only."""

import contextlib
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pandas as pd
from migration import delivery as d
import generate_tweet as reports


DAY = "2026-12-31"
URL = "https://discord.com/api/webhooks/123456/TEST_TOKEN"
BODY = {"market": {"content": "PRIVATE_BODY"}, "signal": {"content": "OTHER_BODY"}}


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

    def send(self, **kwargs):
        return d.dispatch(DAY, BODY, URL, sender=self.sender, **kwargs)

    def test_repeat_token_rotation_and_target_are_distinct(self):
        self.send()
        self.send()
        d.dispatch(DAY, BODY, URL.replace("TEST_TOKEN", "ROTATED"), sender=self.sender)
        self.assertEqual(self.sender.call_count, 2)
        d.dispatch(DAY, BODY, URL + "?thread_id=987", sender=self.sender)
        self.assertEqual(self.sender.call_count, 4)
        saved = d.Ledger().rows
        self.assertEqual(len(saved), 4)
        self.assertNotIn("PRIVATE", json.dumps(saved))
        self.assertNotIn("TOKEN", json.dumps(saved))
        self.assertNotIn("discord.com", json.dumps(saved))

    def test_rejected_can_retry_unknown_and_pending_never_retry(self):
        self.sender.side_effect = ["rejected", TimeoutError("PRIVATE_TOKEN"), "sent"]
        self.assertEqual(set(self.send().values()), {"rejected", "unknown"})
        self.assertEqual(set(self.send().values()), {"sent", "unknown"})
        self.assertEqual(self.sender.call_count, 3)

    def test_failed_final_save_preserves_pending(self):
        class Interrupted(d.Ledger):
            def save(self):
                if self.head:
                    raise d.LedgerError("failed")
                super().save()
        with self.assertRaises(d.LedgerError):
            self.send(ledger_factory=Interrupted)
        self.assertEqual(set(self.send().values()), {"pending"})
        self.assertEqual(self.sender.call_count, 2)

    def test_concurrent_claims_fail_closed(self):
        first, stale = d.Ledger(), d.Ledger()
        self.send(ledger_factory=lambda: first)
        with self.assertRaises(d.LedgerError):
            self.send(ledger_factory=lambda: stale)
        self.assertEqual(self.sender.call_count, 2)

    def test_ledger_can_reserve_after_a_batch_failure_without_git_identity(self):
        for key in ("user.name", "user.email"):
            subprocess.run(["git", "config", "--unset", key], check=True, capture_output=True)
        with patch.dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1"):
            self.assertEqual(set(d.dispatch("run:123", {"quality": {}}, URL,
                                            sender=self.sender).values()), {"sent"})

    def test_bad_configuration_never_sends(self):
        for url in ("http://discord.com/api/webhooks/123/token",
                    "https://example.invalid/api/webhooks/123/token",
                    URL + "?thread_id=invalid", URL + "#fragment"):
            with self.assertRaises(ValueError):
                d.dispatch(DAY, BODY, url, sender=self.sender)
        self.sender.assert_not_called()


class WorkflowTests(unittest.TestCase):
    def test_partial_index_and_sector_reports_do_not_crash(self):
        text = reports.format_tweet([("AAA", 1.)], [("BBB", -1.)],
                                    pd.Series({"Tech": 1.}), [("S&P500", 1.), ("ナス100", 2.)])
        self.assertIn("S&P500", text)
        self.assertIn("Tech", text)

    def test_discord_response_classification_without_network(self):
        with patch("requests.post") as post:
            for code, payload, expected in ((200, {"id": "123"}, "sent"), (200, {}, "unknown"),
                                            (204, {}, "unknown"), (429, {}, "rejected"),
                                            (408, {}, "unknown"), (500, {}, "unknown")):
                post.return_value = SimpleNamespace(status_code=code, json=lambda: payload)
                self.assertEqual(d.post(URL, {}), expected)
            self.assertFalse(post.call_args.kwargs["allow_redirects"])
            self.assertEqual(post.call_args.kwargs["params"], {"wait": "true"})
            d.post(URL + "?thread_id=987&wait=false", {})
            self.assertEqual(post.call_args.args[0], URL + "?thread_id=987")
            post.side_effect = TimeoutError("PRIVATE_TOKEN")
            self.assertEqual(d.post(URL, {}), "unknown")

    def test_manual_and_non_main_never_send(self):
        collect = Mock()
        for event, ref in (("workflow_dispatch", "refs/heads/main"), ("schedule", "refs/heads/topic")):
            with patch.dict(os.environ, GITHUB_EVENT_NAME=event, GITHUB_REF=ref), \
                    patch.object(d, "dispatch") as send, contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(d.run(collect), 0)
                self.assertEqual(d.alert(), 0)
                send.assert_not_called()
        collect.assert_not_called()

    def test_partial_report_failure_does_not_expose_payload(self):
        output = io.StringIO()
        def fail_market(result):
            print("PRIVATE_BODY")
            raise ValueError("PRIVATE_BODY")
        def signals(result):
            result["signal"] = {"content": "PRIVATE_BODY"}
        env = {"GITHUB_EVENT_NAME": "schedule", "GITHUB_REF": "refs/heads/main",
               "MARKET_SESSION": DAY, "DISCORD_WEBHOOK_URL": URL}
        with patch.dict(os.environ, env), patch.object(reports, "prepare_market", side_effect=fail_market), \
                patch.object(reports, "prepare_existing_reports"), \
                patch.object(reports, "prepare_signals", side_effect=signals), \
                patch.object(d, "datetime") as clock, patch.object(d, "dispatch", return_value={"key": "sent"}) as send, \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            clock.now.return_value = datetime(2026, 12, 31, 17, tzinfo=timezone.utc)
            self.assertEqual(d.run(reports.collect), 1)
        send.assert_called_once_with(DAY, {"signal": {"content": "PRIVATE_BODY"}}, URL)
        self.assertNotIn("PRIVATE", output.getvalue())
        self.assertNotIn("TEST_TOKEN", output.getvalue())

    def test_weekend_only_allows_weekly_and_alert_is_scoped_to_run(self):
        env = {"GITHUB_EVENT_NAME": "schedule", "GITHUB_REF": "refs/heads/main",
               "MARKET_SESSION": DAY, "DISCORD_WEBHOOK_URL": URL,
               "GITHUB_RUN_ID": "123", "GITHUB_REPOSITORY": "owner/repo"}
        def collect(result):
            result.update(market={}, weekly={})
        with patch.dict(os.environ, env), patch.object(d, "datetime") as clock, \
                patch.object(d, "dispatch", return_value={"key": "sent"}) as send, \
                contextlib.redirect_stdout(io.StringIO()):
            clock.now.return_value = datetime(2027, 1, 2, 17, tzinfo=timezone.utc)
            self.assertEqual(d.run(collect), 0)
            send.assert_called_once_with(DAY, {"weekly": {}}, URL)
            send.reset_mock()
            self.assertEqual(d.alert(), 0)
            self.assertEqual(send.call_args.args[0], "run:123")
            self.assertNotIn("TEST_TOKEN", str(send.call_args.args[1]))

    def test_workflow_publishes_before_scheduled_notifications(self):
        import yaml
        workflow = yaml.safe_load(Path(".github/workflows/daily_update.yml").read_text())
        steps = workflow["jobs"]["update-data"]["steps"]
        positions = {s.get("id", s.get("name")): i for i, s in enumerate(steps)}
        self.assertLess(positions["market"], positions["publish"])
        self.assertLess(positions["publish"], positions["Send scheduled reports after publication"])
        notify = steps[positions["Send scheduled reports after publication"]]
        self.assertEqual(notify["if"], "github.event_name == 'schedule'")
        self.assertIn("failure()", steps[positions["Report a failed daily generation"]]["if"])

    def test_publish_script_limits_files_and_failed_push_leaves_remote_unchanged(self):
        import yaml
        workflow = yaml.safe_load(Path(".github/workflows/daily_update.yml").read_text())
        steps = workflow["jobs"]["update-data"]["steps"]
        script = next(s["run"] for s in steps if s.get("id") == "publish")
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            remote, work = root / "remote.git", root / "work"
            work.mkdir()
            def git(*args, cwd=work):
                return subprocess.run(["git", *args], cwd=cwd, check=True,
                                      text=True, capture_output=True).stdout.strip()
            git("init", "--quiet", "--bare", "--initial-branch=main", str(remote), cwd=root)
            git("init", "--quiet", "--initial-branch=main")
            git("config", "user.name", "Offline")
            git("config", "user.email", "offline@example.invalid")
            (work / "seed").write_text("seed")
            git("add", "seed")
            git("commit", "-qm", "seed")
            git("remote", "add", "origin", str(remote))
            git("push", "-q", "origin", "main")
            data = work / "data"
            data.mkdir()
            required = ("momentum_cache.csv", "history_cache.pkl", "daily_signals_cache.json",
                        "metadata_cache.json", "indices_cache.json", "earnings_cache.json", "last_updated.txt",
                        "daily_freshness.json")
            for name in (*required, "stage2_indicators.json", "not-for-publication.json"):
                (data / name).write_text("fixture")
            (work / "watchlist.json").write_text("private fixture")
            subprocess.run(["bash", "-c", script], cwd=work, check=True, capture_output=True)
            files = set(git("ls-tree", "-r", "--name-only", "main", cwd=remote).splitlines())
            self.assertTrue({"data/" + name for name in required} <= files)
            self.assertIn("data/stage2_indicators.json", files)
            self.assertNotIn("data/not-for-publication.json", files)
            self.assertNotIn("watchlist.json", files)
            subprocess.run(["bash", "-c", script], cwd=work, check=True, capture_output=True)
            other = root / "other"
            git("clone", "--quiet", str(remote), str(other), cwd=root)
            git("config", "user.name", "Offline", cwd=other)
            git("config", "user.email", "offline@example.invalid", cwd=other)
            git("commit", "--quiet", "--allow-empty", "-m", "Concurrent update", cwd=other)
            git("push", "--quiet", "origin", "main", cwd=other)
            stale = subprocess.run(["bash", "-c", script], cwd=work, capture_output=True)
            self.assertNotEqual(stale.returncode, 0)
            git("fetch", "--quiet", "origin")
            git("reset", "--hard", "origin/main")
            published = git("rev-parse", "main", cwd=remote)
            hook = remote / "hooks" / "pre-receive"
            hook.write_text("#!/bin/sh\nexit 1\n")
            hook.chmod(0o755)
            (data / "momentum_cache.csv").write_text("new generation")
            result = subprocess.run(["bash", "-c", script], cwd=work, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(git("rev-parse", "main", cwd=remote), published)


if __name__ == "__main__":
    unittest.main()
