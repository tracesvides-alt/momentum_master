"""Record and independently check the freshness of the published daily generation."""

import argparse
import csv
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zoneinfo import ZoneInfo

from migration import delivery
from migration.quality import (MIN_ROWS, MAX_ROWS, NEW_YORK, SHORT_SESSIONS, SYMBOL,
                               QualityError, expected_session, trading_day)


JAPAN = ZoneInfo("Asia/Tokyo")
STATUS_FILE = "daily_freshness.json"
DEADLINE_HOURS = 3
CLOCK_SKEW = timedelta(minutes=5)
INCIDENTS = {"missing", "invalid", "stale", "late", "unavailable"}


def session_date(value):
    if not isinstance(value, str):
        raise ValueError("Invalid session")
    day = date.fromisoformat(value)
    if day.isoformat() != value or not trading_day(day):
        raise ValueError("Invalid session")
    return day


def session_close(day):
    hour = 13 if day.isoformat() in SHORT_SESSIONS else 16
    return datetime.combine(day, time(hour), NEW_YORK).astimezone(timezone.utc)


def aware_time(value):
    if not isinstance(value, str):
        raise ValueError("Invalid timestamp")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Invalid timestamp")
    return parsed.astimezone(timezone.utc)


def updated_time(directory):
    raw = (directory / "last_updated.txt").read_text(encoding="utf-8").strip()
    return datetime.strptime(raw, "%Y-%m-%d %H:%M:%S").replace(tzinfo=JAPAN).astimezone(timezone.utc)


def csv_identity(directory):
    path = directory / "momentum_cache.csv"
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames or "Ticker" not in reader.fieldnames:
            raise ValueError("Invalid CSV")
        tickers = [row.get("Ticker") for row in reader]
    if (not MIN_ROWS <= len(tickers) <= MAX_ROWS or len(set(tickers)) != len(tickers)
            or any(not isinstance(t, str) or not SYMBOL.fullmatch(t) for t in tickers)):
        raise ValueError("Invalid CSV")
    return digest.hexdigest(), len(tickers)


def write_status(market_session, directory=Path("data"), now=None):
    """Write alongside the generation; the daily workflow publishes all files together."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("Invalid clock")
    day = session_date(market_session)
    updated = updated_time(directory)
    if not session_close(day) <= updated <= now + CLOCK_SKEW:
        raise ValueError("Invalid update time")
    digest, count = csv_identity(directory)
    path = directory / STATUS_FILE
    first = updated
    try:
        old = json.loads(path.read_text(encoding="utf-8"))
        if old.get("schema_version") == 1 and old.get("trading_date") == market_session:
            previous_first = old["first_updated_at"]
            if previous_first is None:
                first = None
            else:
                candidate = aware_time(previous_first)
                if session_close(day) <= candidate <= updated:
                    first = candidate
    except FileNotFoundError:
        # The first stamp may be created on a weekend for an already published
        # session. Its original publication time cannot be inferred from this run.
        if updated > session_close(day) + timedelta(hours=DEADLINE_HOURS):
            first = None
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        pass
    data = {"schema_version": 1, "trading_date": market_session,
            "updated_at": updated.isoformat(), "first_updated_at": first.isoformat() if first else None,
            "csv_sha256": digest, "row_count": count}
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)
    return data


def inspect(directory=Path("data"), now=None):
    """Return a sanitized report. A new session may wait until its publication deadline."""
    now = now or datetime.now(timezone.utc)
    report = {"checked_at": None, "expected_session": None, "data_session": None,
              "updated_at": None, "first_updated_at": None, "row_count": None,
              "status": "unavailable", "reason": "clock_unavailable"}
    if now.tzinfo is None:
        return report
    now = now.astimezone(timezone.utc)
    report["checked_at"] = now.isoformat()
    try:
        expected = expected_session(now)
        deadline = session_close(expected) + timedelta(hours=DEADLINE_HOURS)
    except QualityError:
        report["reason"] = "calendar_unavailable"
        return report
    report["expected_session"] = expected.isoformat()

    def finish(status, reason):
        report.update(status=status, reason=reason)
        return report

    path = directory / STATUS_FILE
    if not path.exists():
        return finish("waiting" if now < deadline else "missing", "status_missing")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if type(data.get("schema_version")) is not int or data["schema_version"] != 1:
            raise ValueError("Invalid schema")
        day = session_date(data["trading_date"])
        updated = aware_time(data["updated_at"])
        first = aware_time(data["first_updated_at"]) if data["first_updated_at"] is not None else None
        count = data["row_count"]
        digest = data["csv_sha256"]
        if (type(count) is not int or not MIN_ROWS <= count <= MAX_ROWS
                or not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)
                or not session_close(day) <= updated <= now + CLOCK_SKEW
                or (first is not None and not session_close(day) <= first <= updated)
                or (first is None and updated <= session_close(day) + timedelta(hours=DEADLINE_HOURS))
                or day > expected or updated != updated_time(directory)):
            raise ValueError("Invalid status")
        actual_digest, actual_count = csv_identity(directory)
        if digest != actual_digest or count != actual_count:
            raise ValueError("Generation mismatch")
    except (OSError, ValueError, TypeError, KeyError, AttributeError, csv.Error):
        return finish("invalid", "generation_invalid")
    report.update(data_session=day.isoformat(), updated_at=updated.isoformat(),
                  first_updated_at=first.isoformat() if first else None, row_count=count)
    if day < expected:
        return finish("waiting" if now < deadline else "stale", "session_behind")
    if first is None:
        return finish("baseline", "first_update_unverified")
    if first > deadline:
        return finish("late", "deadline_exceeded")
    return finish("ok", "current")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def post_stdlib(url, payload):
    """Send only to the validated Discord destination, without following redirects."""
    try:
        delivery.delivery_key("run:1", "quality", url)
        parsed = urlsplit(url)
        query = parse_qs(parsed.query)
        query["wait"] = ["true"]
        target = parsed._replace(query=urlencode(query, doseq=True)).geturl()
        request = Request(target, data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                          headers={"Content-Type": "application/json", "User-Agent": "MomentumMaster/1"},
                          method="POST")
        with build_opener(NoRedirect()).open(request, timeout=20) as response:
            if response.status == 200:
                body = json.load(response)
                if isinstance(body, dict) and body.get("id"):
                    return "sent"
    except HTTPError as exc:
        if exc.code in {400, 401, 403, 404, 405, 413, 422, 429}:
            return "rejected"
    except (OSError, URLError, ValueError, TypeError):
        pass
    return "unknown"


def notify(report, environ=None, dispatch=delivery.dispatch):
    """Send at most once per session and destination. Return a log-safe state."""
    env = os.environ if environ is None else environ
    if report["status"] not in INCIDENTS:
        return "not_needed"
    if env.get("GITHUB_EVENT_NAME") != "schedule" or env.get("GITHUB_REF") != "refs/heads/main":
        return "disabled"
    try:
        repo, run = env["GITHUB_REPOSITORY"], env["GITHUB_RUN_ID"]
        if not re.fullmatch(r"[\w.-]+/[\w.-]+", repo) or not run.isdigit():
            raise ValueError("Invalid run")
        session = report.get("expected_session")
        scope, kind = (session, "freshness") if session else (f"run:{run}", "quality")
        body = {"content": "Momentum Masterの日次データに鮮度異常があります。\n"
                           f"状態 {report['status']} / 対象取引日 {session or '不明'}\n"
                           f"https://github.com/{repo}/actions/runs/{run}",
                "allowed_mentions": {"parse": []}}
        result = dispatch(scope, {kind: body}, env["DISCORD_WEBHOOK_URL"], sender=post_stdlib)
        return ",".join(sorted(set(result.values()))) or "unknown"
    except Exception:
        return "unconfirmed"


def write_report(report, path=None, summary=None):
    if path:
        Path(path).write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if summary:
        with Path(summary).open("a", encoding="utf-8") as stream:
            stream.write("## Momentum Master 日次鮮度\n\n")
            for key, label in (("status", "状態"), ("reason", "理由"), ("checked_at", "確認時刻（UTC）"),
                               ("expected_session", "対象取引日"), ("data_session", "データ取引日"),
                               ("updated_at", "更新時刻（UTC）"), ("first_updated_at", "初回更新（UTC）"),
                               ("row_count", "銘柄数"), ("notification", "通知")):
                stream.write(f"- {label}　{report.get(key) if report.get(key) is not None else '―'}\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", help="Write a sanitized JSON report")
    parser.add_argument("--notify", action="store_true", help="Allow alerts in the scheduled main workflow")
    args = parser.parse_args(argv)
    report = inspect()
    if args.notify:
        report["notification"] = notify(report)
    write_report(report, args.report, os.environ.get("GITHUB_STEP_SUMMARY"))
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return int(report["status"] in INCIDENTS or report.get("notification") in {"disabled", "unconfirmed", "unknown", "pending", "rejected"})


if __name__ == "__main__":
    raise SystemExit(main())
