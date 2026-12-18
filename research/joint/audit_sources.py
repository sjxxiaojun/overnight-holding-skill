"""Cross-check a frozen sample of 14:30 panel rows against untrimmed source data."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import time
import hashlib
import json
from math import fsum, isclose, isfinite, log, sqrt
from pathlib import Path
import re
from statistics import pstdev

import duckdb
import pandas as pd


ROOT = Path(__file__).resolve().parents[2]
FIRST, LAST = "2020-01-01", "2026-08-06"
WINDOWS = (5, 15, 30)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def expected_labels():
    minutes = [*range(570, 691), *range(781, 870)]
    return [time(*divmod(minute, 60)) for minute in minutes]


LABELS = expected_labels()


def _hash(text):
    return hashlib.sha256(text.encode()).digest()


def _file_hash(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def summarize_prefix(rows, precision=2):
    """Direct arithmetic from timestamp-ordered source tuples."""
    prefix = [(ts.time(), o, h, low, c, v, a) for ts, o, h, low, c, v, a in rows
              if ts.time() <= time(14, 29)]
    if [row[0] for row in prefix] != LABELS:
        return None
    prices = []
    for _, o, h, low, c, v, a in prefix:
        if v is None or a is None or v < 0 or not isfinite(a) or a < 0 or (v == 0 and a != 0):
            return None
        o, h, low, c = (round(n, precision) if n is not None else float("nan") for n in (o, h, low, c))
        if v > 0 and not (0 < low <= o <= h and low <= c <= h and isfinite(h) and a > 0):
            return None
        prices.append((o, h, low, c, v, a))
    if prices[-1][4] <= 0:
        return None
    positive = [row for row in prices if row[4] > 0]
    volume = sum(row[4] for row in prices)
    amount = fsum(row[5] for row in prices)
    last = prices[-1][3]
    summary = {
        "prefix_bars": len(prices), "open": positive[0][0], "high": max(row[1] for row in positive),
        "low": min(row[2] for row in positive), "signal_price": last,
        "volume": volume, "amount": amount, "vwap": amount / volume,
        "vwap_distance": last / (amount / volume) - 1,
    }
    for window in WINDOWS:
        previous = prices[-window - 1][3]
        tail = prices[-window:]
        closes = [previous, *(row[3] for row in tail)]
        amounts = [row[5] for row in tail]
        traded = [row for row in tail if row[4] > 0]
        changes = [(c1, c2, a) for c1, c2, a in zip(closes[:-1], closes[1:], amounts)
                   if c1 > 0 and c2 > 0]
        summary.update({
            f"momentum_{window}m": last / previous - 1 if previous > 0 else float("nan"),
            f"amount_{window}m": fsum(amounts),
            f"range_{window}m": max(row[1] for row in traded) / min(row[2] for row in traded) - 1,
            f"signed_amount_{window}m": fsum(((c2 > c1) - (c2 < c1)) * a for c1, c2, a in changes)
            if changes else float("nan"),
            f"volatility_{window}m": sqrt(fsum(log(c2 / c1) ** 2 for c1, c2, _ in changes))
            if changes else float("nan"),
        })
    return summary


def _compare(actual, expected, context):
    for key, value in expected.items():
        candidate = actual[key]
        if pd.isna(value):
            require(pd.isna(candidate), f"Expected missing {key} at {context}")
        else:
            require(pd.notna(candidate) and isclose(candidate, value, rel_tol=1e-10, abs_tol=1e-9),
                    f"Source difference {key} at {context}: panel={candidate} source={value}")


def _source_calendar(db, cache, sessions):
    calendar = db.execute("""
        select date::date from read_parquet(?) where index_code = '000001'
        and date >= '2019-10-01' and date <= ?::date order by date
    """, [str(cache / "CryUshio_index_daily.parquet"), LAST]).fetchall()
    exchange = db.execute("""
        select date::date from read_parquet(?) where is_trading_day
        and date >= ?::date and date <= ?::date order by date
    """, [str(cache / "CryUshio_trade_calendar.parquet"), FIRST, LAST]).fetchall()
    days = [str(row[0]) for row in calendar]
    expected = [day for day in days if day >= FIRST]
    require(sessions == expected == [str(row[0]) for row in exchange],
            "Panel sessions differ from exchange calendar or SSE daily dates")
    alternative = db.execute("""
        select date::date from read_csv_auto(?) where is_trading_day
        and date >= ?::date and date <= ?::date order by date
    """, [str(cache / "neigezhu_market_calendar.csv"), FIRST, LAST]).fetchall()
    require(expected == [str(row[0]) for row in alternative], "Vendor exchange sessions differ")
    require(len(days) == len(set(days)), "Duplicate source sessions")
    return days


def _source_history(db, cache, code):
    data = db.execute("""
        select date::date, close, low, amount from read_parquet(?) where stock_code = ?
        and date between '2019-10-01' and ?::date order by date
    """, [str(cache / "CryUshio_daily.parquet"), code, LAST]).fetchall()
    flags = db.execute("""
        select date::date, is_st from read_parquet(?) where stock_code = ?
        and date between '2019-10-01' and ?::date order by date
    """, [str(cache / "CryUshio_valuation.parquet"), code, LAST]).fetchall()
    events = db.execute("""
        select ex_date::date, back_factor from read_parquet(?) where stock_code = ?
        and ex_date <= ?::date order by ex_date
    """, [str(cache / "CryUshio_adj_factor.parquet"), code, LAST]).fetchall()
    require(all(len(rows) == len({row[0] for row in rows}) for rows in (data, flags, events)),
            f"Duplicate daily source observations for {code}")
    return ({str(day): (close, low, amount) for day, close, low, amount in data},
            {str(day): flag for day, flag in flags},
            [(str(day), factor) for day, factor in events])


def _history_check(row, day, prior, prefix, daily, flags, events, active, recent_ipo):
    def factor_at(as_of):
        return next((factor for event, factor in reversed(events) if event <= as_of), float("nan"))

    def adjusted(when, offset, current_factor):
        raw = daily.get(when, (float("nan"),) * 3)[offset]
        factor = factor_at(when)
        if raw is None or current_factor <= 0 or factor <= 0:
            return float("nan")
        return round(raw, 2) * factor / current_factor

    current_factor = factor_at(day)
    lag = prior[-1]
    flag = flags.get(lag)
    valid_history = len(prior) >= 20 and all(
        all(value is not None and isfinite(value) and value > 0 for value in (*daily.get(d, ()), factor_at(d)))
        and d in daily for d in prior[-20:]
    )
    eligible = (active and not recent_ipo and prefix is not None and valid_history
                and isfinite(current_factor) and current_factor > 0 and flag is False)
    _compare(row, {"active": active, "recent_ipo": recent_ipo, "eligible": eligible, "adj_factor": current_factor,
                   "prior_is_st": float("nan") if flag is None else flag}, f"{day}/{row['symbol']}")
    if prefix is None or not valid_history or not isfinite(current_factor) or current_factor <= 0:
        return
    price = prefix["signal_price"]
    closes = [adjusted(d, 0, current_factor) for d in prior]
    lows = [adjusted(d, 1, current_factor) for d in prior]
    amounts = [daily[d][2] for d in prior]
    streak = 0
    for recent, earlier in zip([prefix["low"], *lows[:-3:-1]], lows[:-4:-1]):
        if recent < earlier:
            break
        streak += 1
    checks = {
        "raw_prev_close": round(daily[lag][0], 2), "prev_close": closes[-1], "prev_low": lows[-1],
        "change_rate": price / closes[-1] - 1, "ret3": price / closes[-3] - 1,
        "ret5": price / closes[-5] - 1, "amplitude": (prefix["high"] - prefix["low"]) / closes[-1],
        "amount_ratio": prefix["amount"] / (fsum(amounts[-5:]) / 5), "hl_streak": streak,
    }
    for window in (5, 10, 20):
        checks[f"ma{window}"] = fsum([price, *closes[-(window - 1):]]) / window
    checks["dist_ma10"] = price / checks["ma10"] - 1
    if len(prior) == 21 and all(isfinite(value) and value > 0 for value in closes):
        checks["daily_volatility_20d"] = pstdev(log(c2 / c1) for c1, c2 in zip(closes, closes[1:]))
    _compare(row, checks, f"{day}/{row['symbol']}")


def _days_to_check(code, sessions, events):
    years = sorted({day[:4] for day in sessions})
    days = set()
    for year in years:
        yearly = [day for day in sessions if day.startswith(year)]
        days.update(sorted(yearly, key=lambda day: _hash(f"joint-source-check-1:{code}:{day}"))[:4])
        days.update((yearly[0], yearly[-1]))
    return days | {day for day, _ in events if day in sessions}


def _tape(db, path, code, dates):
    by_day = defaultdict(list)
    for ts, image_symbol, *bar in db.execute("""
        select timestamp, symbol, open, high, low, close, volume, turnover from read_parquet(?)
        where timestamp >= ?::date and timestamp < ?::date + interval '1 day'
        and timestamp::date in (select unnest(?::date[])) order by timestamp
    """, [str(path), min(dates), max(dates), list(sorted(dates))]).fetchall():
        require(image_symbol == code, f"Source symbol mismatch in {path.name}")
        by_day[str(ts.date())].append((ts, *bar))
    return by_day


def _file_sample(cache, universe):
    original = json.loads((ROOT / "research" / "sources.json").read_text(encoding="utf8"))
    if universe == "broad":
        joint = cache / "joint"
        broad = json.loads((joint / "sources.json").read_text(encoding="utf8"))
        roster = pd.read_csv(joint / "universe.csv", dtype={"stock_code": str})
        selected = sorted(roster.stock_code, key=lambda code: _hash(f"joint-audit-v1:{code}"))[:12]
        require(selected == broad["raw_audit_codes"], "Broad raw audit selection changed")
        require(broad["roster_sha256"] == _file_hash(joint / "universe.csv"), "Changed broad roster hash")
        require(broad["source_manifest_sha256"] == _file_hash(ROOT / "research" / "sources.json")
                and broad["minute_commit"] == original["neigezhu"]["commit"], "Changed broad source commit")
        return {code: (joint / "audit_raw" / f"{code}.parquet", broad["files"][code]["sha256"])
                for code in selected}
    roster = pd.read_csv(ROOT / "research" / "universe.csv", dtype=str)
    checksums = {Path(path).stem: checksum for path, checksum in original["neigezhu"]["files"].items()}
    selected = sorted(roster.symbol.str[:6], key=lambda code: _hash(f"joint-audit-v1:{code}"))[:12]
    return {code: (cache / f"neigezhu_{code}.parquet", checksums[code]) for code in selected}


def _panel_grid(db, panel_path, sessions, universe):
    counts = db.execute("""
        select cast(day as varchar), count(*), count(distinct symbol),
               countif(eligible), countif(active and not recent_ipo),
               min(source_coverage), max(source_coverage), bool_and(benchmark_valid)
        from read_parquet(?) group by day order by day
    """, [str(panel_path)]).fetchall()
    signature = db.read_parquet(str(panel_path)).columns
    forbidden = {"raw_close", "raw_low", "daily_amount", "is_st", "exit_day", "exit_price", "net_pnl"}
    require(not (set(signature) & forbidden), "End-of-day or forward values appear in the signal schema")
    require([row[0] for row in counts] == sessions, "Panel has a missing or extra exchange date")
    expected = 120 if universe == "original" else 1000
    missing_etf, low_coverage = Counter(), Counter()
    for day, count, unique, eligible, seasoned, min_cov, max_cov, benchmark_valid in counts:
        require(count == unique == expected, f"Changed or duplicate roster rows on {day}")
        require(seasoned and isclose(min_cov, eligible / seasoned) and isclose(max_cov, eligible / seasoned),
                f"Inconsistent candidate coverage on {day}")
        if not benchmark_valid:
            missing_etf[day[:4]] += 1
        if min_cov < 0.90:
            low_coverage[day[:4]] += 1
    return dict(invalid_benchmark_sessions_by_year=missing_etf, below_90pct_sessions_by_year=low_coverage)


def _audit_benchmark(db, cache, panel_path, days, sessions):
    manifest = json.loads((ROOT / "research" / "sources.json").read_text(encoding="utf8"))
    source = cache / "neigezhu_etf_510210.parquet"
    checksums = [checksum for path, checksum in manifest["neigezhu_etf"]["files"].items()
                 if Path(path).name == "510210.parquet"]
    require(checksums == [_file_hash(source)], "Changed pinned ETF minute tape")
    tape = _tape(db, source, "510210", set(days))
    full_labels = [*LABELS, *(time(*divmod(minute, 60)) for minute in range(870, 901))]
    closes = {}
    for day, observed in tape.items():
        if [row[0].time() for row in observed] == full_labels:
            close = observed[-1][4]
            low = min((bar[3] for bar in observed if bar[5] > 0), default=0)
            amount = fsum(bar[6] for bar in observed)
            if all(value > 0 and isfinite(value) for value in (close, low, amount)):
                closes[day] = round(close, 3)
    panel = db.execute("""
        select distinct day, benchmark_valid, benchmark_risk_off, benchmark_signal_price,
            benchmark_ret3, benchmark_ret5, benchmark_ma5, benchmark_ma10, benchmark_ma20,
            benchmark_momentum_5m, benchmark_momentum_15m, benchmark_momentum_30m
        from read_parquet(?) order by day
    """, [str(panel_path)]).df()
    require(panel.day.tolist() == sessions, "Benchmark proxy differs across stocks or sessions")
    checked = Counter()
    indices = {day: i for i, day in enumerate(days)}
    for row in panel.to_dict(orient="records"):
        day = row["day"]
        prefix = summarize_prefix(tape[day], precision=3)
        prior = days[indices[day] - 20:indices[day]]
        valid = prefix is not None and len(prior) == 20 and all(d in closes for d in prior)
        calculated = {"benchmark_valid": valid}
        if prefix is not None:
            price = prefix["signal_price"]
            calculated["benchmark_signal_price"] = price
            calculated.update({f"benchmark_momentum_{w}m": prefix[f"momentum_{w}m"] for w in WINDOWS})
            if valid:
                for window in (3, 5):
                    calculated[f"benchmark_ret{window}"] = price / closes[prior[-window]] - 1
                for window in (5, 10, 20):
                    calculated[f"benchmark_ma{window}"] = fsum(
                        [price, *(closes[d] for d in prior[-(window - 1):])]) / window
                calculated["benchmark_risk_off"] = (
                    price < min(calculated["benchmark_ma5"], calculated["benchmark_ma10"])
                    and round(calculated["benchmark_ret3"], 12) < -0.005
                )
        _compare(row, calculated, day + "/510210")
        checked["benchmark_days"] += 1
        checked["valid_benchmark_days"] += valid
    return checked


def _audit_broad_roster(db, cache, days):
    roster = pd.read_csv(cache / "joint" / "universe.csv", dtype={"stock_code": str})
    presample = [day for day in days if day < FIRST][-60:]
    require(len(presample) == 60 and presample[-1] == "2019-12-31", "Missing pre-sample 60-date calendar")
    daily = db.execute("""
        select stock_code,date::date,amount,volume from read_parquet(?)
        where date between ?::date and ?::date order by date
    """, [str(cache / "CryUshio_daily.parquet"), presample[0], presample[-1]]).fetchall()
    calendar = set(presample)
    observations = defaultdict(dict)
    duplicates = set()
    for code, day, amount, volume in daily:
        if (str(day) in calendar and re.fullmatch(r"(60[0135]|68[89]|00[0123]|30[01])[0-9]{3}", code)
                and amount is not None and isfinite(amount) and amount > 0 and volume and volume > 0):
            if day in observations[code]:
                duplicates.add((code, day))
            else:
                observations[code][day] = amount
    for code, day in duplicates:
        del observations[code][day]
    ranking = sorted(((-fsum(rows.values()) / len(rows), code, len(rows))
                      for code, rows in observations.items() if len(rows) >= 40))[:1000]
    require([code for _, code, _ in ranking] == roster.stock_code.tolist(), "Broad selection differs from pre-period rank")
    for row, (negative, code, count) in zip(roster.itertuples(index=False), ranking):
        require(row.observed_sessions == count and isclose(row.average_amount, -negative, rel_tol=1e-10),
                f"Unexpected roster liquidity or coverage for {code}")
    return {"independently_ranked_broad_constituents": len(ranking), "roster_ranking_sessions": len(presample)}


def audit_panel(cache, universe):
    source = _file_sample(cache, universe)
    panel_path = cache / "joint" / f"panel_{universe}.parquet"
    sessions = json.loads((cache / "joint" / "sessions.json").read_text(encoding="utf8"))
    checked = Counter()
    with duckdb.connect(config={"threads": 2, "memory_limit": "512MB"}) as db:
        days = _source_calendar(db, cache, sessions)
        coverage = _panel_grid(db, panel_path, sessions, universe)
        checked.update(_audit_benchmark(db, cache, panel_path, days, sessions))
        if universe == "broad":
            checked.update(_audit_broad_roster(db, cache, days))
        indices = {day: i for i, day in enumerate(days)}
        basic = db.read_parquet(str(cache / "CryUshio_stock_basic.parquet")).df().set_index("stock_code")
        for code, (path, checksum) in source.items():
            require(path.is_file() and _file_hash(path) == checksum, f"Missing or changed untrimmed tape {path}")
            daily, flags, events = _source_history(db, cache, code)
            sampled = _days_to_check(code, sessions, events)
            needs = sampled | {d for day in sampled for d in days[indices[day] - 20:indices[day]]}
            tape = _tape(db, path, code, needs)
            summaries = {day: summarize_prefix(tape[day]) for day in needs}
            sql = """
                select * from read_parquet(?) where code = ?
                and cast(day as varchar) in (select unnest(?)) order by day
            """
            panel = db.execute(sql, [str(panel_path), code, list(sorted(sampled))]).df()
            require(set(panel.day) == sampled and len(panel) == len(sampled), f"Missing panel sample for {code}")
            ipo, out = (basic.at[code, column] for column in ("ipo_date", "out_date"))
            for row in panel.to_dict(orient="records"):
                day = row["day"]
                context = f"{day}/{row['symbol']}"
                prefix = summaries[day]
                if prefix is None:
                    _compare(row, {"prefix_bars": 0, "signal_price": float("nan")}, context)
                else:
                    _compare(row, prefix, context)
                    checked["complete_stock_prefixes"] += 1
                checked["sampled_stock_days"] += 1
                checked[f"sampled_in_{day[:4]}"] += 1
                prior = days[indices[day] - 21:indices[day]]
                active = day >= ipo and (not out or day < out)
                recent_ipo = active and sum(previous >= ipo for previous in prior) < 20
                _history_check(row, day, prior, prefix, daily, flags, events, active, recent_ipo)
                recent = prior[-20:]
                if prefix is not None and all(summaries[d] is not None for d in recent):
                    relative = {f"relative_amount_{w}m": prefix[f"amount_{w}m"] / (
                        fsum(summaries[d][f"amount_{w}m"] for d in recent) / 20) for w in WINDOWS}
                    _compare(row, relative, context)
                    checked["stock_prior_minute_amount_checks"] += 1
    return {"universe": universe, "sample_codes": list(source), "coverage": coverage, "checked": checked}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=ROOT / "market_data")
    parser.add_argument("--universe", choices=("original", "broad"), default="original")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = audit_panel(args.cache, args.universe)
    output = json.dumps(report, indent=2, allow_nan=False) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf8")
    else:
        print(output, end="")


if __name__ == "__main__":
    main()
