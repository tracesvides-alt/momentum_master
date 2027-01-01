"""Reserve each delivery before calling Discord. Only opaque IDs and states leave the runner."""

from datetime import date
from hashlib import sha256
import json
import os
import re
import subprocess
from urllib.parse import urlsplit
from uuid import uuid4


REF = "refs/heads/automation/delivery-state"
STATES = {"pending", "sent", "rejected", "unknown"}


class LedgerError(RuntimeError):
    pass


def _git(*args, data=None, missing=False):
    result = subprocess.run(["git", *args], input=data, capture_output=True, text=True,
                            timeout=40, check=False)
    if missing and result.returncode == 2:
        return ""
    if result.returncode != 0:
        raise LedgerError("Cannot access notification history")
    return result.stdout.strip()


class Ledger:
    """An isolated data branch. No checkout or force push. Concurrent claims conflict."""

    def __init__(self, remote="origin"):
        self.remote = remote
        self.head = None
        self.rows = {}
        if _git("ls-remote", "--exit-code", remote, REF, missing=True):
            _git("fetch", "--no-tags", remote, REF)
            self.head = _git("rev-parse", "FETCH_HEAD")
            self.rows = json.loads(_git("show", f"{self.head}:delivery.json"))
            if not isinstance(self.rows, dict) or not all(
                re.fullmatch(r"[a-f0-9]{64}", key) and status in STATES
                for key, status in self.rows.items()
            ):
                raise LedgerError("Invalid notification history")

    def save(self):
        raw = json.dumps(self.rows, sort_keys=True, indent=2, allow_nan=False) + "\n"
        blob = _git("hash-object", "-w", "--stdin", data=raw)
        tree = _git("mktree", data=f"100644 blob {blob}\tdelivery.json\n")
        parent = ["-p", self.head] if self.head else []
        # A unique commit avoids two identical concurrent claims both reporting success.
        commit = _git("commit-tree", tree, *parent, "-m", f"Notification state {uuid4().hex}")
        _git("push", "--quiet", self.remote, f"{commit}:{REF}")
        self.head = commit


def delivery_key(session, kind, url):
    parsed = urlsplit(url)
    # Keep the token out of the key. Token rotation leaves the webhook ID unchanged.
    parts = parsed.path.rstrip("/").split("/")
    if (parsed.scheme != "https" or len(parts) < 4 or parts[-3] != "webhooks"
            or not parts[-2].isdigit() or not parts[-1]):
        raise ValueError("Invalid webhook configuration")
    return sha256(f"{session}|{kind}|{parts[-2]}".encode()).hexdigest()


def post(url, payload):
    import requests
    try:
        response = requests.post(url, json=payload, timeout=(5, 20),
                                 params={"wait": "true"}, allow_redirects=False)
        if response.status_code == 200 and response.json().get("id"):
            return "sent"
        if 400 <= response.status_code < 500 and response.status_code != 408:
            return "rejected"
    except Exception:
        # The message may already have been delivered. Never print the response or URL.
        pass
    return "unknown"


def dispatch(session, reports, url, *, ledger_factory=Ledger, sender=post):
    """Rejections are retried on a future run. Uncertain results require review."""
    if not session or not url or not reports:
        raise ValueError("Missing notification prerequisites")
    day = date.fromisoformat(session)
    if day.isoformat() != session or day.weekday() >= 5:
        raise ValueError("Invalid trading date")
    ledger = ledger_factory()
    queue = {}
    status = {}
    for kind, body in reports.items():
        key = delivery_key(session, kind, url)
        previous = ledger.rows.get(key)
        if previous in ("pending", "unknown", "sent"):
            status[key] = previous
            continue
        ledger.rows[key] = "pending"
        queue[key] = body
    if queue:
        ledger.save()  # Fail closed before any network send, even if the push result is uncertain.
        for key, body in queue.items():
            try:
                outcome = sender(url, body)
                if outcome not in STATES:
                    outcome = "unknown"
            except Exception:
                outcome = "unknown"
            status[key] = ledger.rows[key] = outcome
        ledger.save()  # If this fails, the remote 'pending' state still blocks repeats.
    return status


def run(collect):
    """The scheduled workflow is the only path allowed to send real messages."""
    if (os.environ.get("GITHUB_EVENT_NAME") != "schedule"
            or os.environ.get("GITHUB_REF") != "refs/heads/main"):
        print("Update only, skipping notifications")
        return 0
    try:
        session = os.environ["MARKET_SESSION"]
        url = os.environ["DISCORD_WEBHOOK_URL"]
        if not session or not url:
            raise ValueError("Incomplete configuration")
        reports = {}
        incomplete = False
        try:
            collect(reports)
        except Exception:
            incomplete = True
            print("::warning::Some notifications could not be prepared")
        status = dispatch(session, reports, url)
    except Exception:
        print("::warning::Check notification configuration and history before retrying")
        return 1
    for key, result in status.items():
        if result != "sent":
            print(f"::warning::Check notification {key[:12]} ({result}) before retrying")
    print(f"Notifications confirmed (including previous runs) {list(status.values()).count('sent')}/{len(status)}")
    return int(incomplete or any(result != "sent" for result in status.values()))
