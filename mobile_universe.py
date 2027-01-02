"""Stage 3-7. Append liquid common stocks only to the mobile daily universe."""
import hashlib
import json
import math
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile

import pandas as pd

from stage2_indicators import build, session_date

DIRECTORY = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt"
TARGET = 1000
MIN_PRICE = 5
MIN_VOLUME = 200_000
MIN_TURNOVER = 10_000_000
SYMBOL = re.compile(r"[A-Z][A-Z0-9]{0,9}(?:-[A-Z])?")
COMMON = re.compile(r"\b(common (stock|shares?)|ordinary shares?|shares? of common stock|common voting shares?)\b", re.I)
OTHER = re.compile(r"\b(warrants?|rights?|units?|preferred|preference|notes?|debentures?|bonds?|ETN|"
                   r"subordinated debt|American depositary|American depository|ADRs?|ADSs?)\b", re.I)
FIELDS = ["Price", "RVOL", "1d", "5d", "1mo", "3mo", "6mo", "YTD", "1y", "RSI"]


def normalize(ticker):
    return ticker.strip().upper().replace(".", "-")


def directory(text, today):
    # Same source and ordinary share rules as web/server/listings.mjs. No Blob token in CI.
    lines = text.strip().splitlines()
    keys = lines[0].lstrip("\ufeff").split("|")
    footer = re.fullmatch(r"File Creation Time:\s*(\d{8})(\d{2}):?(\d{2})\|+", lines[-1])
    if not footer or len(keys) != len(set(keys)):
        raise ValueError("Invalid directory")
    stamp = datetime.strptime("".join(footer.groups()), "%m%d%Y%H%M").date()
    if not today - timedelta(days=7) <= stamp <= today:
        raise ValueError("Stale directory")
    names = {}
    for line in lines[1:-1]:
        row = dict(zip(keys, line.split("|"), strict=True))
        name = row["Security Name"].strip()
        symbol = normalize(row["Symbol"])
        if (row["Test Issue"] != "N" or row["ETF"] != "N" or row["NextShares"] != "N"
                or row["Listing Exchange"] not in ("Q", "N", "A", "P", "Z", "V")
                or not SYMBOL.fullmatch(symbol) or not COMMON.search(name) or OTHER.search(name)):
            continue
        if symbol in names and names[symbol] != name:
            raise ValueError("Symbol conflict")
        names[symbol] = name
    if len(names) < 2000:
        raise ValueError("Incomplete directory")
    return stamp.isoformat(), names


def load_directory():
    import requests
    with requests.get(DIRECTORY, timeout=(5, 15), stream=True, allow_redirects=False,
                      headers={"User-Agent": "MomentumMaster/1.0"}) as response:
        response.raise_for_status()
        raw = bytearray()
        for part in response.iter_content(65536):
            raw.extend(part)
            if len(raw) > 8_000_000:
                raise ValueError("Oversize directory")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("cp1252")
    return directory(text, datetime.now(timezone.utc).date())


def screen():
    import yfinance as yf
    q = yf.EquityQuery
    query = q("and", [q("eq", ["region", "us"]), q("gt", ["intradayprice", MIN_PRICE]),
                      q("gt", ["avgdailyvol3m", MIN_VOLUME])])
    for offset in range(0, 2000, 250):
        result = yf.screen(query, size=250, offset=offset, sortField="intradaymarketcap", sortAsc=False)
        rows = result["quotes"]
        for row in rows:
            yield normalize(row["symbol"]), row
        if not rows:
            break


def pool(names, excluded, prior, limit, source=screen):
    picks = {t: info for t, info in prior.items() if t in names and t not in excluded}
    try:
        for t, item in source():
            if t in names and t not in excluded and t not in picks:
                picks[t] = {"industry": str(item.get("industry") or item.get("sector") or "")[:80],
                            "name": str(item.get("shortName") or names[t])[:100]}
            if len(picks) >= limit:
                break
    except Exception:
        print("::warning::Equity screen incomplete. Using directory reserves.")
    # Stable, bounded fallback without alphabetic bias if the screener is unavailable.
    for t in sorted(names.keys() - excluded - picks.keys(), key=lambda s: hashlib.sha256(s.encode()).digest()):
        if len(picks) >= limit:
            break
        picks[t] = {}
    return picks


def turnover(row, bars, sessions):
    if bars is None or len(bars) < 245 or not bars.index.is_unique or not bars.index.is_monotonic_increasing:
        return None
    if [session_date(d) for d in bars.index[-2:]] != [session_date(d) for d in sessions[-2:]]:
        return None
    if (session_date(bars.index[-1]) - session_date(bars.index[0])).days < 357:
        return None
    if not all(math.isfinite(row[k]) for k in FIELDS):
        return None
    closes, volumes = bars.Close.tail(20), bars.Volume.tail(20)
    if not all(math.isfinite(v) and v > 0 for v in [*closes, *volumes]):
        return None
    if closes.iloc[-1] < MIN_PRICE or volumes.iloc[-1] < MIN_VOLUME or row["Price"] != closes.iloc[-1]:
        return None
    amount = float((closes * volumes).mean())
    return amount if math.isfinite(amount) and amount >= MIN_TURNOVER else None


def select(picks, prior, count, sessions, calculate, deadline, priority=()):
    preferred = {t: i for i, t in enumerate(priority)}
    valid = {}
    attempted = 0
    while len(valid) < count and attempted < len(picks) and time.monotonic() < deadline:
        size = min(100, count - len(valid) + (40 if not prior else 10))
        batch = list(picks)[attempted:attempted + size]
        attempted += len(batch)
        df, history = calculate(batch, include_fundamentals=False)
        if df is None or df.empty:
            if attempted >= 200 and not valid:
                break
            continue
        for row in df.to_dict("records"):
            t = row["Ticker"]
            if t not in batch:
                continue
            amount = turnover(row, history.get(t), sessions)
            if amount is not None:
                valid[t] = (amount, row, history[t])
    ordered = sorted(valid, key=lambda t: (preferred.get(t, len(preferred)), t not in prior, -valid[t][0], t))
    print(f"Mobile candidate check: {attempted} requested, {len(ordered)} qualified, {count} needed")
    if len(ordered) < count:
        raise ValueError("Insufficient qualified shares")
    return {t: valid[t] for t in ordered[:count]}


def export_mobile(frame, history, sessions, csv_path, *, path=Path("data/mobile_extension.json"),
                  listing=load_directory, source=screen, logic=None, priority=()):
    if logic is None:
        import market_logic as logic
    if len(frame) >= TARGET:
        return
    if len(frame) < 636 or len(set(frame.Ticker.map(normalize))) != len(frame):
        raise ValueError("Invalid base")
    started = time.monotonic()
    deadline = started + 900
    day = session_date(sessions["^GSPC"][-1]).isoformat()
    raw = Path(csv_path).read_bytes()
    if not raw.endswith(b"\n"):
        raise ValueError("Invalid base CSV")
    prior = {}
    if path.is_file():
        try:
            last = json.loads(path.read_bytes())
            if last["schema"] == 1 and last["date"] <= day:
                prior = {t: v for t, v in last["members"].items() if isinstance(v, dict)}
        except (ValueError, KeyError, TypeError, AttributeError):
            print("::warning::Invalid prior extension ignored.")
    stamp, names = listing()
    need = TARGET - len(frame)
    excluded = set(frame.Ticker.map(normalize))
    featured = {t: prior.get(t, {}) for t in priority if t in names and t not in excluded}
    picks = pool(names, excluded, {**featured, **prior}, min(950, need * 3), source)
    chosen = select(picks, prior, need, sessions["^GSPC"], logic.calculate_momentum_metrics,
                    deadline, featured)
    members = {}
    for t, (amount, _, _) in chosen.items():
        members[t] = {"name": str(picks[t].get("name") or names[t])[:100],
                      "industry": str(picks[t].get("industry") or "")[:80],
                      "since": picks[t].get("since", day), "adv20": round(amount, 2)}
    extra = pd.DataFrame([item[1] for item in chosen.values()]).reindex(columns=frame.columns)
    bars = {t: item[2] for t, item in chosen.items()}
    tail = extra.to_csv(index=False, header=False, lineterminator="\n")
    full = pd.concat([frame, extra], ignore_index=True)
    stage = build(full, {**history, **bars}, sessions, hashlib.sha256(raw + tail.encode()).hexdigest())
    if any(stage["rows"][t]["status"] != "ready" for t in chosen):
        raise ValueError("Invalid history")
    data = {"schema": 1, "date": day, "directory": stamp, "base": hashlib.sha256(raw).hexdigest(),
            "members": members, "tail": tail, "signals": logic.get_todays_signals(bars), "stage": stage}
    payload = json.dumps(data, separators=(",", ":"), allow_nan=False, default=float).encode()
    if len(payload) > 1_500_000:
        raise ValueError("Oversize mobile output")
    with NamedTemporaryFile(dir=path.parent, delete=False) as output:
        temp = Path(output.name)
        try:
            output.write(payload)
            output.close()
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)
    print(f"Mobile universe ready {day}: {len(frame)} + {need} = {len(full)}, "
          f"{len(payload)} bytes in {time.monotonic()-started:.1f}s")
    return stamp, names, bars, members, stage
