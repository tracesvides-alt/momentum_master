"""Exercise daily freshness using temporary files and fake notification endpoints."""

import contextlib
from datetime import datetime, timezone
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from migration import freshness as f


def utc(value):
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


class FreshnessTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        self.status = self.directory / f.STATUS_FILE

    def inputs(self, updated):
        (self.directory / "momentum_cache.csv").write_text(
            "Ticker,Price\n" + "".join(f"T{i:04d},10\n" for i in range(f.MIN_ROWS)),
            encoding="utf-8")
        (self.directory / "last_updated.txt").write_text(
            updated.astimezone(f.JAPAN).strftime("%Y-%m-%d %H:%M:%S"), encoding="utf-8")

    def stamp(self, day, updated):
        self.inputs(updated)
        return f.write_status(day, self.directory, now=updated)

    def test_winter_summer_and_short_sessions(self):
        cases = (("2026-12-31", "2026-12-31T21:00:00"),
                 ("2027-07-06", "2027-07-06T20:00:00"),
                 ("2026-12-24", "2026-12-24T18:00:00"))
        for day, close in cases:
            with self.subTest(day=day):
                self.assertEqual(f.session_close(f.session_date(day)), utc(close))
        self.stamp("2026-12-24", utc("2026-12-24T18:10:00"))
        result = f.inspect(self.directory, utc("2026-12-26T00:30:00"))
        self.assertEqual((result["expected_session"], result["status"]), ("2026-12-24", "ok"))
        self.stamp("2026-12-31", utc("2026-12-31T21:10:00"))
        result = f.inspect(self.directory, utc("2027-01-02T00:30:00"))
        self.assertEqual((result["expected_session"], result["status"]), ("2026-12-31", "ok"))

    def test_deadline_stale_missing_and_late(self):
        before, deadline = utc("2026-12-31T23:59:59"), utc("2027-01-01T00:00:00")
        self.assertEqual(f.inspect(self.directory, before)["status"], "waiting")
        self.assertEqual(f.inspect(self.directory, deadline)["status"], "missing")
        self.stamp("2026-12-30", utc("2026-12-30T21:10:00"))
        self.assertEqual(f.inspect(self.directory, before)["status"], "waiting")
        self.assertEqual(f.inspect(self.directory, deadline)["status"], "stale")
        self.stamp("2026-12-31", utc("2027-01-01T00:00:00"))
        self.assertEqual(f.inspect(self.directory, deadline)["status"], "ok")
        self.stamp("2027-01-04", utc("2027-01-05T00:00:01"))
        self.assertEqual(f.inspect(self.directory, utc("2027-01-05T00:30:00"))["status"], "late")

    def test_repeated_generation_preserves_first_update(self):
        self.stamp("2026-12-30", utc("2026-12-30T21:10:00"))
        first = self.stamp("2026-12-31", utc("2027-01-01T00:01:00"))
        second = self.stamp("2026-12-31", utc("2027-01-02T12:00:00"))
        self.assertEqual(first["first_updated_at"], second["first_updated_at"])
        self.assertNotEqual(first["updated_at"], second["updated_at"])
        self.assertEqual(f.inspect(self.directory, utc("2027-01-02T12:01:00"))["status"], "late")

    def test_initial_weekend_stamp_does_not_invent_a_late_first_update(self):
        first = self.stamp("2026-12-31", utc("2027-01-02T21:00:00"))
        self.assertIsNone(first["first_updated_at"])
        report = f.inspect(self.directory, utc("2027-01-03T00:30:00"))
        self.assertEqual((report["status"], report["reason"]), ("baseline", "first_update_unverified"))
        repeated = self.stamp("2026-12-31", utc("2027-01-03T21:00:00"))
        self.assertIsNone(repeated["first_updated_at"])
        self.stamp("2027-01-04", utc("2027-01-05T00:01:00"))
        self.assertEqual(f.inspect(self.directory, utc("2027-01-05T00:30:00"))["status"], "late")

    def test_rejects_invalid_generation_and_clock(self):
        now = utc("2026-12-31T21:10:00")
        self.stamp("2026-12-31", now)
        original = self.status.read_text()
        csv = self.directory / "momentum_cache.csv"
        csv.write_text(csv.read_text().replace("T0000,10", "T0000,11"))
        self.assertEqual(f.inspect(self.directory, now)["status"], "invalid")
        self.inputs(now)
        for change in ({"schema_version": True}, {"row_count": 1}, {"trading_date": "2027-01-01"},
                       {"first_updated_at": "2026-12-31T20:00:00+00:00"},
                       {"updated_at": "2027-01-01T00:00:00+00:00"}, {"csv_sha256": "bad"}):
            with self.subTest(change=change):
                value = json.loads(original)
                value.update(change)
                self.status.write_text(json.dumps(value))
                self.assertEqual(f.inspect(self.directory, now)["status"], "invalid")
        self.status.write_text("[]")
        self.assertEqual(f.inspect(self.directory, now)["status"], "invalid")
        self.status.write_text(original)
        (self.directory / "last_updated.txt").unlink()
        self.assertEqual(f.inspect(self.directory, now)["status"], "invalid")
        self.assertEqual(f.inspect(self.directory, datetime(2026, 12, 31))["status"], "unavailable")
        self.assertEqual(f.inspect(self.directory, utc("2030-02-01T00:00:00"))["reason"], "calendar_unavailable")

    def test_write_rejects_duplicate_rows_and_future_time(self):
        now = utc("2026-12-31T21:10:00")
        self.inputs(now)
        with self.assertRaises(ValueError):
            f.write_status("2026-12-31", self.directory, now=utc("2026-12-31T21:00:00"))
        csv = self.directory / "momentum_cache.csv"
        csv.write_text(csv.read_text().replace("T0001", "T0000"))
        with self.assertRaises(ValueError):
            f.write_status("2026-12-31", self.directory, now=now)
        self.assertFalse(self.status.exists())

    def test_notifications_are_scheduled_main_only_and_sanitized(self):
        report = {"status": "stale", "expected_session": "2026-12-31"}
        env = {"GITHUB_EVENT_NAME": "schedule", "GITHUB_REF": "refs/heads/main",
               "GITHUB_REPOSITORY": "owner/repo", "GITHUB_RUN_ID": "123",
               "DISCORD_WEBHOOK_URL": "SECRET"}
        dispatch = Mock(return_value={"hash": "sent"})
        for change in ({"GITHUB_EVENT_NAME": "workflow_dispatch"}, {"GITHUB_REF": "refs/heads/test"}):
            self.assertEqual(f.notify(report, env | change, dispatch), "disabled")
        self.assertEqual(f.notify({"status": "ok"}, env, dispatch), "not_needed")
        dispatch.assert_not_called()
        self.assertEqual(f.notify(report, env, dispatch), "sent")
        args, kwargs = dispatch.call_args
        self.assertEqual(args[0], "2026-12-31")
        self.assertEqual(set(args[1]), {"freshness"})
        self.assertEqual(args[2], "SECRET")
        self.assertNotIn("SECRET", json.dumps(args[1]))
        self.assertIs(kwargs["sender"], f.post_stdlib)
        dispatch.side_effect = RuntimeError("SECRET")
        self.assertEqual(f.notify(report, env, dispatch), "unconfirmed")

    def test_repeated_incident_uses_the_delivery_ledger(self):
        class Ledger:
            rows = {}

            def save(self):
                pass

        sender = Mock(return_value="sent")

        def dispatch(scope, reports, url, **kwargs):
            return f.delivery.dispatch(scope, reports, url, ledger_factory=Ledger, sender=sender)

        env = {"GITHUB_EVENT_NAME": "schedule", "GITHUB_REF": "refs/heads/main",
               "GITHUB_REPOSITORY": "owner/repo", "GITHUB_RUN_ID": "123",
               "DISCORD_WEBHOOK_URL": "https://discord.com/api/webhooks/123456/TEST_TOKEN"}
        report = {"status": "stale", "expected_session": "2026-12-31"}
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(f.notify(report, env, dispatch), "sent")
            self.assertEqual(f.notify(report | {"status": "late"}, env, dispatch), "sent")
        sender.assert_called_once()
        self.assertNotIn("TEST_TOKEN", json.dumps(Ledger.rows))

    def test_workflow_only_schedules_main_and_preserves_report(self):
        import yaml

        workflow = yaml.safe_load(Path(".github/workflows/freshness.yml").read_text())
        triggers = workflow.get("on", workflow.get(True))
        self.assertEqual(triggers, {"schedule": [{"cron": "30 0 * * *"}]})
        job = workflow["jobs"]["check-freshness"]
        self.assertEqual(job["if"], "github.ref == 'refs/heads/main'")
        steps = job["steps"]
        check = next(step for step in steps if step.get("name") == "Check published generation")
        self.assertIn("migration.freshness", check["run"])
        self.assertIn("--notify", check["run"])
        artifact = next(step for step in steps if step.get("name") == "Preserve check report")
        self.assertEqual(artifact["if"], "always()")

    def test_sender_classifies_responses_without_network(self):
        url = "https://discord.com/api/webhooks/123456/TEST_TOKEN"
        with patch.object(f, "build_opener") as opener:
            manager = opener.return_value.open.return_value
            manager.__enter__ = Mock()
            # Use an object with an HTTP status and a readable body.
            class Response(io.BytesIO):
                status = 200
            manager.__enter__.return_value = Response(b'{"id":"123"}')
            manager.__exit__ = Mock(return_value=False)
            self.assertEqual(f.post_stdlib(url, {"content": "test"}), "sent")
            request = opener.return_value.open.call_args.args[0]
            self.assertIn("wait=true", request.full_url)
            self.assertEqual(request.method, "POST")
            for code, expected in ((429, "rejected"), (302, "unknown"), (500, "unknown")):
                opener.return_value.open.side_effect = HTTPError(url, code, "error", {}, None)
                self.assertEqual(f.post_stdlib(url, {}), expected)
            opener.reset_mock()
            self.assertEqual(f.post_stdlib("https://example.invalid/webhook", {}), "unknown")
            opener.assert_not_called()

    def test_report_is_local_and_does_not_include_secrets(self):
        report = f.inspect(self.directory, utc("2027-01-01T00:30:00"))
        path, summary = self.directory / "report.json", self.directory / "summary"
        f.write_report(report, path, summary)
        self.assertEqual(json.loads(path.read_text()), report)
        self.assertIn("対象取引日", summary.read_text())
        with patch.object(f, "inspect", return_value=report), \
                patch.object(f, "notify", return_value="unconfirmed"), \
                patch.dict("os.environ", {"GITHUB_STEP_SUMMARY": str(summary)}), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(f.main(["--report", str(path), "--notify"]), 1)


if __name__ == "__main__":
    unittest.main()
