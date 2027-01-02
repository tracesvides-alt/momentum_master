"""Weekly public-market candidates. No holdings, notification access or live orders."""
from datetime import date, datetime, timedelta
import hashlib
import csv
import json
import math
import time
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

from mobile_universe import MIN_PRICE, MIN_TURNOVER, MIN_VOLUME, SYMBOL, load_directory, normalize
from stage2_indicators import session_date

NY = ZoneInfo("America/New_York")
PATH = Path("data/weekly_discovery.json")
LIMIT, EXTRA, KEEP, PRIORITY = 30, 120, 13, 20
SCOPE = "outside_daily"
# Friday closures from the application's US equity calendar (web/server/sessions.mjs).
CLOSED_FRIDAYS = set("""
2026-04-03 2026-06-19 2026-07-03 2026-12-25
2027-01-01 2027-03-26 2027-06-18 2027-12-24
2028-04-14 2029-03-30
""".split())


def week_end(now):
    local = now.astimezone(NY)
    if local.weekday() < 4 or (local.weekday() == 4 and local.hour < 16):
        return None
    friday = local.date() - timedelta(days=local.weekday() - 4)
    if not 2026 <= friday.year <= 2029:
        raise ValueError("Calendar unavailable")
    return friday, friday - timedelta(days=int(friday.isoformat() in CLOSED_FRIDAYS))


def read_weeks(path):
    if not path.exists():
        return []
    if path.stat().st_size > 1_500_000:
        raise ValueError("Oversize archive")
    data = json.loads(path.read_bytes())
    weeks = data["weeks"]
    if data["schema"] != 1 or not isinstance(weeks, list) or not 1 <= len(weeks) <= KEEP:
        raise ValueError("Invalid archive")
    previous = None
    for w in weeks:
        end = date.fromisoformat(w["friday"])
        session = date.fromisoformat(w["date"])
        if (end.weekday() != 4 or (previous and previous >= end) or
                end - session != timedelta(days=int(w["friday"] in CLOSED_FRIDAYS)) or
                not isinstance(w["rows"], list) or len(w["rows"]) > LIMIT):
            raise ValueError("Invalid week")
        seen = set()
        for row in w["rows"]:
            t = row["ticker"]
            if (not SYMBOL.fullmatch(t) or t in seen or not row["reasons"] or
                    not 1 <= row["streak"] or date.fromisoformat(row["first"]) > session):
                raise ValueError("Invalid candidate")
            seen.add(t)
        previous = end
    return weeks


def published_symbols(folder=Path("data")):
    """Read the published daily universe before update_data overwrites its files."""
    base = folder / "momentum_cache.csv"
    with base.open(encoding="utf-8-sig", newline="") as stream:
        symbols = {normalize(row["Ticker"]) for row in csv.DictReader(stream)}
    if len(symbols) < 636 or not all(SYMBOL.fullmatch(t) for t in symbols):
        raise ValueError("Invalid published base")
    extension = folder / "mobile_extension.json"
    if extension.exists():
        data = json.loads(extension.read_bytes())
        if data["schema"] != 1 or not isinstance(data["members"], dict):
            raise ValueError("Invalid published extension")
        extra = {normalize(t) for t in data["members"]}
        if not all(SYMBOL.fullmatch(t) for t in extra):
            raise ValueError("Invalid published symbols")
        symbols.update(extra)
    return symbols


def daily_priority(day, base=(), path=PATH):
    """A recent weekly observation only orders candidates. Daily validation still applies."""
    weeks = read_weeks(path)
    if not weeks or not 1 <= (day - date.fromisoformat(weeks[-1]["date"])).days <= 8:
        return []
    excluded = {normalize(t) for t in base}
    return [r["ticker"] for r in weeks[-1]["rows"]
            if r["dailyEligible"] and r["ticker"] not in excluded][:PRIORITY]


def number(value):
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (ValueError, TypeError, OverflowError):
        return None


def first_trade(quote):
    value = number(quote.get("firstTradeDateMilliseconds"))
    if value is not None and 0 < value < 4_102_444_800_000:
        return datetime.fromtimestamp(value / 1000, NY).date()
    return None


def shortlist(names, daily, previous, quotes, friday):
    """Select bounded extra price histories, including last week's non-daily picks."""
    available = names.keys() - daily
    picks = dict.fromkeys(t for t in previous if t in available)
    market = {t: q for t, q in quotes.items() if t in available}

    def add(order, count):
        for t in order:
            if len(picks) >= EXTRA or not count:
                break
            if t not in picks:
                picks[t] = None
                count -= 1

    recent = {t: d for t, q in market.items() if (d := first_trade(q)) and 0 <= (friday-d).days <= 100}
    add(sorted(recent, key=lambda t: (-recent[t].toordinal(), t)), 20)
    for field in ("regularMarketChangePercent", "regularMarketVolume", "fiftyTwoWeekHighChangePercent"):
        values = {t: v for t, q in market.items() if (v := number(q.get(field))) is not None}
        add(sorted(values, key=lambda t: (-values[t], t)), 20)
    # Check a rotating sample even when a symbol has no bulk quote.
    add(sorted(available, key=lambda t: hashlib.sha256(f"{friday}/{t}".encode()).digest()), EXTRA)
    return list(picks)


def observations(bars, columns):
    if bars is None or bars.empty or not set(columns).issubset(bars.columns):
        return None
    days = [session_date(d) for d in bars.index]
    if any(a >= b for a, b in zip(days, days[1:])):
        return None
    values = [[number(x) for x in bars[c]] for c in columns]
    if any(v is None or (v < 0 if c == "Volume" else v <= 0)
           for c, col in zip(columns, values) for v in col):
        return None
    return days, *values


def change(prices, n):
    return (prices[-1] / prices[-1-n] - 1) * 100 if len(prices) > n else None


def analyze(bars, reference, first=None):
    """Return status and features. Compare only returns with identical US sessions."""
    item = observations(bars, ("Close", "Volume"))
    dates, spy = reference
    if not item:
        return "invalid", None
    days, prices, volumes = item
    if days[-1] != dates[-1]:
        return "stale", None
    if len(days) < 20:
        return "short", None
    length = min(len(days), len(dates))
    if days[-length:] != dates[-length:]:
        return "gap", None
    price = prices[-1]
    amount = sum(c*v for c, v in zip(prices[-20:], volumes[-20:])) / 20
    if price < MIN_PRICE or volumes[-1] < MIN_VOLUME or amount < MIN_TURNOVER:
        return "illiquid", None
    reasons = []
    year = len(days) >= 245 and (days[-1]-days[0]).days >= 357
    high = max(p for d, p in zip(days[:-1], prices[:-1]) if (days[-1]-d).days <= 364) if year else None
    if high and price >= high * 0.98:
        reasons.append("high52" if price > high else "near52")
    prior_volume = sum(volumes[-21:-1]) if len(days) >= 21 else 0
    rvol = volumes[-1] * 20 / prior_volume if prior_volume else None
    if rvol is not None and rvol >= 2:
        reasons.append("volume")
    sma = sum(prices[-200:])/200 if len(prices) >= 200 else None
    if len(prices) >= 201 and prices[-2] <= sum(prices[-201:-1])/200 and price > sma:
        reasons.append("cross200")
    # A short chart alone is not evidence of a recent listing.
    recent = first == days[0] and (days[-1]-first).days <= 90
    if recent:
        reasons.append("recentTrading")
    one = change(prices, 21)
    return "eligible", {"price": price, "adv20": amount, "rvol": rvol, "high52Prior": high,
                        "sma200": sma, "ret1m": one, "ret3m": change(prices, 63),
                        "ret6m": change(prices, 126), "bars": len(prices),
                        "spyDiff": None if one is None else one - change(spy, 21),
                        "firstTrade": first.isoformat() if recent else None,
                        "dailyEligible": year, "reasons": reasons}


def rank(rows):
    # The cutoff includes ties. Relative strength is a positive spread, not a ratio.
    for key in ("ret1m", "ret3m", "spyDiff"):
        values = sorted((r[key] for r in rows.values() if r[key] is not None), reverse=True)
        if not values:
            continue
        cutoff = values[math.ceil(len(values) / 10) - 1]
        for r in rows.values():
            if r[key] is not None and r[key] > 0 and r[key] >= cutoff:
                r["reasons"].append(key)

    def order(t):
        # A common benchmark preserves the order of 21-session returns.
        reasons = set(rows[t]["reasons"])
        if "ret1m" in reasons:
            reasons.discard("spyDiff")
        return -len(reasons), -rows[t]["adv20"], t
    return sorted((t for t in rows if rows[t]["reasons"]), key=order)[:LIMIT]


def track(choices, weeks, friday, session):
    prior = {r["ticker"]: r for w in weeks for r in w["rows"]}
    adjacent = bool(weeks and date.fromisoformat(weeks[-1]["friday"]) == friday-timedelta(days=7))
    last = {r["ticker"] for r in weeks[-1]["rows"]} if adjacent else set()
    for row in choices:
        t = row["ticker"]
        old = prior.get(t)
        state = "unknown" if not adjacent else "continuing" if t in last else "returning" if old else "new"
        row.update(state=state, first=old["first"] if old else session.isoformat(),
                   streak=old["streak"]+1 if t in last else 1)


def write_weeks(path, weeks):
    raw = json.dumps({"schema": 1, "weeks": weeks[-KEEP:]}, allow_nan=False,
                     ensure_ascii=False, separators=(",", ":")).encode()
    if len(raw) > 1_500_000:
        raise ValueError("Oversize archive")
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(raw)
            stream.close()
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


def market_quotes():
    import yfinance as yf
    q = yf.EquityQuery
    query = q("and", [q("eq", ["region", "us"]), q("gte", ["intradayprice", MIN_PRICE]),
                      q("gte", ["dayvolume", MIN_VOLUME])])
    for offset in range(0, 8000, 250):
        page = yf.screen(query, size=250, offset=offset, sortField="dayvolume", sortAsc=False)
        quotes = page["quotes"]
        for quote in quotes:
            yield normalize(quote["symbol"]), quote
        if offset + len(quotes) >= page.get("total", 8001):
            return
        if len(quotes) < 250:
            if "total" in page:
                raise ValueError("Incomplete quote page")
            return
    raise ValueError("Quote page limit")


def fetch_spy():
    import yfinance as yf
    return yf.Ticker("SPY").history(period="1y", auto_adjust=True, timeout=12)


def extract_prices(frame, symbol, single=False):
    """Extract only the requested symbol from yfinance's grouped response."""
    import pandas as pd
    if frame is None or frame.empty:
        return None
    if isinstance(frame.columns, pd.MultiIndex):
        levels = [i for i in range(frame.columns.nlevels)
                  if symbol in frame.columns.get_level_values(i)]
        if len(levels) != 1:
            return None
        bars = frame.xs(symbol, axis=1, level=levels[0], drop_level=True)
    elif single:
        bars = frame
    else:
        return None
    if not {"Close", "Volume"}.issubset(bars.columns):
        return None
    bars = bars[["Close", "Volume"]].dropna()
    return bars if not bars.empty else None


def fetch_extra(symbols, *, fetch=None, pause=time.sleep):
    """Download price and volume directly in small batches, retrying missing symbols."""
    if fetch is None:
        import yfinance as yf
        fetch = yf.download
    result = {}
    for start in range(0, len(symbols), 10):
        pending = list(symbols[start:start+10])
        if start:
            pause(2)
        for attempt in range(2):
            if not pending:
                break
            if attempt:
                pause(4)
            try:
                frame = fetch(pending, period="1y", group_by="ticker", auto_adjust=True,
                              progress=False, threads=False, timeout=20)
                for symbol in pending:
                    bars = extract_prices(frame, symbol, single=len(pending) == 1)
                    if bars is not None:
                        result[symbol] = bars
            except Exception as exc:
                print(f"::warning::Weekly price batch {start//10+1} failed ({type(exc).__name__}).")
            pending = [t for t in pending if t not in result]
    print(f"Weekly price histories: {len(result)}/{len(symbols)} downloaded")
    return result


def run(history, sessions, metadata, mobile=None, *, published=None, published_only=False, now=None, path=PATH,
        listing=load_directory, source=market_quotes, benchmark=fetch_spy, download=fetch_extra):
    due = week_end(now or datetime.now(NY))
    if due is None:
        return "weekday"
    friday, day = due
    weeks = read_weeks(path)
    if weeks and weeks[-1]["friday"] >= friday.isoformat():
        if weeks[-1]["friday"] != friday.isoformat() or weeks[-1].get("selectionScope") == SCOPE:
            return "already recorded"
        # Replace only the current week's old mixed-universe selection.
        weeks = weeks[:-1]
    index_days = [session_date(d) for d in sessions["^GSPC"][-2:]]
    if published_only and (published is None or len(published) < 636 or history or mobile):
        raise ValueError("Published daily universe required")
    if len(index_days) != 2 or index_days[-1] != day or (not published_only and len(history) < 636):
        raise ValueError("Incomplete daily generation")
    reference = observations(history.get("SPY"), ("Close",))
    if not reference or len(reference[0]) < 245 or reference[0][-2:] != index_days:
        reference = observations(benchmark(), ("Close",))
    if not reference or len(reference[0]) < 245 or reference[0][-2:] != index_days:
        raise ValueError("No matching SPY series")

    if mobile:
        stamp, names, added, members, stage = mobile
        if stage["trading_date"] != day.isoformat():
            raise ValueError("Mismatched mobile generation")
    else:
        stamp, names = listing()
        added, members, stage = {}, {}, {}
    if mobile is None and published is None and len(history) < 1000:
        raise ValueError("Complete daily universe required for exclusion")
    if abs((date.fromisoformat(stamp) - day).days) > 7:
        raise ValueError("Stale listing date")

    daily = {}
    if history.keys() & added.keys():
        raise ValueError("Duplicate daily symbol")
    for t, bars in {**history, **added}.items():
        symbol = normalize(t)
        if symbol in daily:
            raise ValueError("Duplicate share")
        if symbol in names:
            daily[symbol] = bars
    quotes = {}
    try:
        for t, q in source():
            if t in names:
                quotes[t] = q
        complete = bool(quotes)
    except Exception:
        complete = False
    if not complete:
        print("::warning::Weekly quotes incomplete, using a rotating directory sample.")
        quotes.clear()
    last = [r["ticker"] for r in weeks[-1]["rows"]] if weeks else []
    excluded = set(daily) | {normalize(t) for t in (published or ())}
    outside = shortlist(names, excluded, last, quotes, friday)
    extra = download(outside) if outside else {}
    pool = {**daily, **{t: extra.get(t) for t in outside}}
    counts, rows, fresh, usable = {}, {}, 0, 0
    outside_set = set(outside)
    for t, bars in pool.items():
        q = quotes.get(t, {})
        status, item = analyze(bars, reference, first_trade(q))
        counts[status] = counts.get(status, 0) + 1
        if t in outside_set and status in ("eligible", "illiquid", "short"):
            usable += 1
        if t in daily and status in ("eligible", "illiquid", "short"):
            fresh += 1
        # Daily names already have their own Stage 2 view.
        if item is None or t in daily:
            continue
        info = members.get(t) or metadata.get(t) or {}
        s = stage.get("rows", {}).get(t, {})
        checks = None
        if s.get("status") == "ready":
            p = item["price"]
            checks = (p > s["sma50"] > s["sma150"] > s["sma200"] > s["sma200_20d_ago"]
                      and p*10 >= s["low52"]*13 and p*4 >= s["high52"]*3 and s["rs_rating"] >= 90)
        rows[t] = {**item, "ticker": t, "kind": "stock", "stage2": checks,
                   "source": "daily" if t in daily else "directory",
                   "name": str(info.get("name") or q.get("shortName") or names[t])[:100],
                   "industry": str(info.get("industry") or q.get("industry") or "")[:80]}
    previous_count = weeks[-1]["eligible"] if weeks and weeks[-1].get("selectionScope") == SCOPE else 0
    print(f"Weekly coverage: daily={len(daily)}, external={len(outside)}, "
          f"downloaded={len(extra)}, usable={usable}, statuses={counts}")
    if (fresh < len(daily)*0.9 or not rows or usable < len(outside)*0.7 or
            (previous_count and len(rows) < previous_count*0.7)):
        raise ValueError("Insufficient weekly coverage")
    if outside and not any(t in rows for t in outside):
        raise ValueError("External histories unavailable")
    choices = [rows[t] for t in rank(rows)]
    track(choices, weeks, friday, day)
    record = {"selectionScope": SCOPE, "friday": friday.isoformat(), "date": day.isoformat(), "directory": stamp,
              "universe": hashlib.sha256("\n".join(sorted(rows)).encode()).hexdigest(),
              "benchmark": "SPY", "spy21": change(reference[1], 21),
              "listed": len(names), "bulk": len(quotes), "bulkComplete": complete,
              "daily": len(published) if published_only else len(daily), "outside": len(outside), "eligible": len(rows),
              "counts": counts, "rows": choices}
    write_weeks(path, weeks + [record])
    print(f"Weekly discovery ready {day}: {len(rows)} eligible, {len(choices)} selected, "
          f"{len(outside)} external checks, {len(quotes)} bulk quotes")
    return "saved"

def run_published():
    """Screen against the committed daily universe without rebuilding daily data."""
    published = published_symbols()
    bars = fetch_spy()
    if bars is None or len(bars) < 245:
        raise ValueError("Insufficient SPY history")
    metadata_path = Path("data/metadata_cache.json")
    metadata = json.loads(metadata_path.read_bytes()) if metadata_path.exists() else {}
    return run({}, {"^GSPC": bars.index[-2:]}, metadata, published=published,
               published_only=True, benchmark=lambda: bars)


if __name__ == "__main__":
    try:
        print("Published weekly discovery:", run_published())
    except ValueError as exc:
        print(f"::error::Weekly discovery validation: {exc}")
        raise
