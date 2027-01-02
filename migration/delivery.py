"""Durably reserve Discord deliveries before sending. No payloads enter the ledger."""

from datetime import date, datetime
from hashlib import sha256
import json
import os
import re
import subprocess
import sys
from urllib.parse import parse_qs, urlencode, urlsplit
from uuid import uuid4

from migration.quality import NEW_YORK


REF = "refs/heads/automation/delivery-state"
STATES = {"pending", "sent", "rejected", "unknown"}
KINDS = {"market", "daily", "weekly", "signal", "quality", "freshness"}
WEBHOOK = re.compile(r"/api(?:/v[0-9]+)?/webhooks/([0-9]+)/([A-Za-z0-9._-]+)")
HOSTS = {"discord.com", "discordapp.com", "canary.discord.com", "ptb.discord.com"}


class LedgerError(RuntimeError):
    pass


def _git(*args, data=None, missing=False):
    try:
        result = subprocess.run(["git", *args], input=data, capture_output=True, text=True,
                                timeout=40, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise LedgerError("Notification history unavailable") from None
    if missing and result.returncode == 2:
        return ""
    if result.returncode != 0:
        raise LedgerError("Notification history unavailable")
    return result.stdout.strip()


class Ledger:
    """A separate Git branch. Non-forced pushes reject concurrent claims."""

    def __init__(self, remote="origin"):
        self.remote = remote
        self.head = None
        self.rows = {}
        if _git("ls-remote", "--exit-code", remote, REF, missing=True):
            _git("fetch", "--no-tags", remote, REF)
            self.head = _git("rev-parse", "FETCH_HEAD")
            try:
                self.rows = json.loads(_git("show", f"{self.head}:delivery.json"))
            except (ValueError, TypeError):
                raise LedgerError("Invalid notification history") from None
            if not isinstance(self.rows, dict) or not all(
                re.fullmatch(r"[a-f0-9]{64}", key) and isinstance(value, str) and value in STATES
                for key, value in self.rows.items()
            ):
                raise LedgerError("Invalid notification history")

    def save(self):
        raw = json.dumps(self.rows, sort_keys=True, indent=2, allow_nan=False) + "\n"
        blob = _git("hash-object", "-w", "--stdin", data=raw)
        tree = _git("mktree", data=f"100644 blob {blob}\tdelivery.json\n")
        parent = ["-p", self.head] if self.head else []
        # Unique commits ensure simultaneous initial claims cannot both succeed.
        commit = _git("-c", "user.name=github-actions[bot]", "-c",
                      "user.email=41898282+github-actions[bot]@users.noreply.github.com",
                      "commit-tree", tree, *parent, "-m", f"Notification state {uuid4().hex}")
        _git("push", "--quiet", self.remote, f"{commit}:{REF}")
        self.head = commit


def delivery_key(scope, kind, url):
    if kind not in KINDS:
        raise ValueError("Invalid notification kind")
    if kind == "quality":
        if not re.fullmatch(r"run:[0-9]+", scope):
            raise ValueError("Invalid run")
    else:
        day = date.fromisoformat(scope)
        if day.isoformat() != scope or day.weekday() >= 5:
            raise ValueError("Invalid trading date")
    parsed = urlsplit(url)
    match = WEBHOOK.fullmatch(parsed.path)
    query = parse_qs(parsed.query, strict_parsing=True)
    if (parsed.scheme != "https" or parsed.hostname not in HOSTS or parsed.username
            or parsed.password or parsed.port not in (None, 443) or parsed.fragment
            or not match or set(query) - {"thread_id", "wait"}
            or ("thread_id" in query and
                (len(query["thread_id"]) != 1 or not query["thread_id"][0].isdigit()))):
        raise ValueError("Invalid webhook configuration")
    # Token rotation keeps the same destination. A thread is a separate target.
    destination = match.group(1) + "|" + query.get("thread_id", [""])[0]
    return sha256(f"{scope}|{kind}|{destination}".encode()).hexdigest()


def post(url, payload):
    import requests

    try:
        parsed = urlsplit(url)
        query = parse_qs(parsed.query)
        query.pop("wait", None)
        target = parsed._replace(query=urlencode(query, doseq=True)).geturl()
        response = requests.post(target, json=payload, timeout=(5, 20),
                                 params={"wait": "true"}, allow_redirects=False)
        if response.status_code == 200:
            body = response.json()
            if isinstance(body, dict) and body.get("id"):
                return "sent"
        if response.status_code in {400, 401, 403, 404, 405, 413, 422, 429}:
            return "rejected"
    except Exception:
        # The request may have arrived. Never log the URL or response body.
        pass
    return "unknown"


def dispatch(scope, reports, url, *, ledger_factory=Ledger, sender=post):
    if not url or not reports:
        raise ValueError("Missing notification prerequisites")
    ledger = ledger_factory()
    queue, status = {}, {}
    for kind, body in reports.items():
        key = delivery_key(scope, kind, url)
        previous = ledger.rows.get(key)
        if previous in ("pending", "unknown", "sent"):
            status[key] = previous
            continue
        ledger.rows[key] = "pending"
        queue[key] = body
    if queue:
        ledger.save()
        for key, body in queue.items():
            print(f"Notification {key[:12]} reserved")
            try:
                outcome = sender(url, body)
            except Exception:
                outcome = "unknown"
            if outcome not in {"sent", "rejected", "unknown"}:
                outcome = "unknown"
            status[key] = ledger.rows[key] = outcome
        # A failed final write leaves the durable pending reservation in place.
        ledger.save()
    return status


def scheduled():
    return (os.environ.get("GITHUB_EVENT_NAME") == "schedule"
            and os.environ.get("GITHUB_REF") == "refs/heads/main")


def report_status(status):
    for key, value in status.items():
        if value != "sent":
            print(f"::warning::Check notification {key[:12]} ({value}) before retrying")
    print(f"Notifications confirmed {list(status.values()).count('sent')}/{len(status)}")
    return int(any(value != "sent" for value in status.values()))


def run(collect):
    if not scheduled():
        print("Update only, skipping notifications")
        return 0
    try:
        session = os.environ["MARKET_SESSION"]
        url = os.environ["DISCORD_WEBHOOK_URL"]
        if not url:
            raise ValueError("Missing configuration")
        reports = {}
        incomplete = False
        try:
            collect(reports)
        except Exception:
            incomplete = True
            print("::warning::Some notifications could not be prepared")
        # On holidays and weekends, only the existing weekly report can be new.
        if session != datetime.now(NEW_YORK).date().isoformat():
            reports = {k: v for k, v in reports.items() if k == "weekly"}
        if not reports:
            return int(incomplete)
        status = dispatch(session, reports, url)
    except Exception:
        print("::warning::Check notification configuration and history before retrying")
        return 1
    return max(int(incomplete), report_status(status))


def alert():
    """A fixed failure notice, deduplicated by workflow run across re-runs."""
    if not scheduled():
        return 0
    try:
        run_id = os.environ["GITHUB_RUN_ID"]
        repo = os.environ["GITHUB_REPOSITORY"]
        if not run_id.isdigit() or not re.fullmatch(r"[\w.-]+/[\w.-]+", repo):
            raise ValueError("Invalid run")
        body = {"content": "日次データの取得または保存に失敗しました。公開済みデータを確認してください。\n"
                           f"https://github.com/{repo}/actions/runs/{run_id}",
                "allowed_mentions": {"parse": []}}
        return report_status(dispatch(f"run:{run_id}", {"quality": body},
                                      os.environ["DISCORD_WEBHOOK_URL"]))
    except Exception:
        print("::warning::Failure notification could not be confirmed")
        return 1


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] != "alert":
        raise SystemExit(2)
    raise SystemExit(alert())
