"""Run from the repository root with python -m migration.baseline --pinned."""

import argparse
import hashlib
import io
import json
import os
import subprocess
from pathlib import Path

import pandas as pd

import momentum_views as views
from migration.report import GROUPS, REGIMES, summarize


# Blob IDs from e49604bbb494df78fbc55462eae04d3f82d2b754. The daily job
# overwrites both paths. Never silently compare today's input to this reference.
PINNED = {
    "momentum_cache.csv": "00939b49327c560aa9e4ae6ca1e339a1b967eef2",
    "daily_signals_cache.json": "f0521084e63b368c363294e6d399f62eb9161af2",
}


def read_inputs(folder=None):
    def read(name):
        if folder is not None:
            return (folder / name).read_bytes()
        try:
            return subprocess.check_output(
                ["git", "cat-file", "blob", PINNED[name]],
                env={**os.environ, "GIT_NO_LAZY_FETCH": "1", "GIT_ALLOW_PROTOCOL": ""},
                stderr=subprocess.PIPE,
            )
        except (OSError, subprocess.CalledProcessError) as exc:
            raise ValueError("Missing local baseline objects. Use a full checkout.") from exc

    frame = pd.read_csv(io.BytesIO(read("momentum_cache.csv")))
    signals = json.loads(read("daily_signals_cache.json"))
    return frame, signals


def capture(frame, signals, regime):
    if regime not in REGIMES:
        raise ValueError("Supply a known regime instead of using live SPY/VIX")
    if frame.empty or frame["Ticker"].isna().any() or not frame["Ticker"].is_unique:
        raise ValueError("Expected unique, non-empty market data")
    if set(signals) != set(GROUPS):
        raise ValueError("Expected all four daily signal groups")
    result = {}
    excluded = views.portfolio_exclusions(frame)
    for period in views.PERIODS:
        leaders, laggards = views.rank_stocks(frame, period)
        result[period] = (
            leaders.head(10), laggards.head(10), *views.rank_themes(frame, period),
            views.generate_ai_portfolios(leaders, excluded),
        )
    reversals = views.reversal_candidates(signals["Buy_Reversal"])
    return summarize(result, signals, [s["Ticker"] for s in reversals],
                     views.stock_picks(frame, regime))


def signature(value):
    raw = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                     allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()


def check_pinned(report, regime):
    path = Path(__file__).resolve().parents[1] / "tests/fixtures/real_signatures.json"
    pinned = json.loads(path.read_text(encoding="utf-8"))
    expected = {**pinned["common"], "picks": pinned["picks"][regime]}
    return [key for key, checksum in expected.items() if signature(report[key]) != checksum]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--pinned", action="store_true", help="Test 710 rows and all five regimes")
    source.add_argument("--data", type=Path, help="Read a directory of CSV/JSON inputs")
    parser.add_argument("--regime", choices=REGIMES)
    parser.add_argument("--compare", type=Path, help="Compare one saved report from the same inputs")
    parser.add_argument("--save", action="store_true", help="Write reports under .migration/")
    args = parser.parse_args()
    if args.data and not args.regime:
        parser.error("--data requires an explicit --regime")
    if args.compare and not args.regime:
        parser.error("--compare requires an explicit --regime")
    frame, signals = read_inputs(args.data)
    if args.pinned and len(frame) != 710:
        raise SystemExit("Pinned dataset has an unexpected size")
    expected = json.loads(args.compare.read_text(encoding="utf-8")) if args.compare else None
    print(f"rows={len(frame)}, signals={sum(len(v) for v in signals.values())}")
    failed = False
    for regime in ([args.regime] if args.regime else REGIMES):
        report = capture(frame, signals, regime)
        errors = check_pinned(report, regime) if args.pinned else []
        if args.compare:
            if not isinstance(expected, dict):
                parser.error("Expected a JSON report object")
            errors.extend(k for k in sorted(set(report) | set(expected))
                          if k not in report or k not in expected or report[k] != expected[k])
        if errors:
            failed = True
            print(f"{regime}: mismatch in {', '.join(errors)}")
            continue
        if args.save:
            path = Path(".migration") / f"{'pinned' if args.pinned else 'current'}-{regime}.json"
            path.parent.mkdir(mode=0o700, exist_ok=True)
            if args.compare and path.resolve() == args.compare.resolve():
                parser.error("Do not overwrite the comparison target")
            path.write_text(json.dumps(report, ensure_ascii=False, indent=2,
                                       allow_nan=False) + "\n", encoding="utf-8")
        print(f"{regime}: {'matched' if args.pinned or args.compare else 'captured'}")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
