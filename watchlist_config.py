"""Private watchlist handover. The command only checks, never posts or writes."""

import json
import os
from pathlib import Path
import re
import sys


SECRET = "MOMENTUM_WATCHLIST_JSON"
LEGACY = Path("watchlist.json")
EXPECTED_AT_HANDOVER = 9
_SYMBOL = re.compile(r"[A-Z0-9^][A-Z0-9._=-]*", re.ASCII)


class WatchlistError(ValueError):
    """Messages must be safe for public workflow logs."""


def _unique_keys(pairs):
    if len(dict(pairs)) != len(pairs):
        raise WatchlistError("Duplicate JSON key")
    return dict(pairs)


def parse_watchlist(raw):
    try:
        document = json.loads(raw, object_pairs_hook=_unique_keys)
    except (ValueError, TypeError, RecursionError):
        raise WatchlistError("Invalid watchlist JSON") from None
    if not isinstance(document, dict) or set(document) != {"watchlist"}:
        raise WatchlistError("Expected a watchlist object")
    items = document["watchlist"]
    if not isinstance(items, list) or not items:
        raise WatchlistError("Missing or empty watchlist")
    if not all(isinstance(item, str) and item.isascii() for item in items):
        raise WatchlistError("Invalid watchlist element")
    symbols = [item.strip().upper() for item in items]
    if not all(_SYMBOL.fullmatch(symbol) for symbol in symbols):
        raise WatchlistError("Invalid watchlist symbol")
    if len(symbols) != len(set(symbols)):
        raise WatchlistError("Duplicate watchlist symbol")
    return symbols


def legacy_symbols(path):
    try:
        return parse_watchlist(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError):
        raise WatchlistError("Could not read the legacy watchlist") from None


def load_watchlist(path=LEGACY, *, verify=False):
    """Support both migration stages without mixing or merging the two lists."""
    raw = os.environ.get(SECRET, "")
    if not raw:
        if verify or not path.exists():
            raise WatchlistError("Private watchlist not configured")
        # Temporary compatibility while the original list is still tracked.
        return legacy_symbols(path)
    private = parse_watchlist(raw)
    if verify or path.exists():
        if private != legacy_symbols(path):
            raise WatchlistError("Watchlist values or order differ")
    return private


def verify_migration(path=LEGACY):
    try:
        symbols = load_watchlist(path, verify=True)
        if len(symbols) != EXPECTED_AT_HANDOVER:
            raise WatchlistError("Unexpected entry count for handover")
    except WatchlistError as exc:
        print(f"Verification failed: {exc}", file=sys.stderr)
        return 1
    print(f"Verified {len(symbols)} unique entries in the same order")
    return 0


if __name__ == "__main__":
    raise SystemExit(verify_migration())
