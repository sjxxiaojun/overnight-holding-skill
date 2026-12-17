"""Read-only cross-check of the exploratory sample. Does not import the simulator."""
from collections import Counter
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
from math import isclose
from pathlib import Path

import duckdb
import pandas as pd

HERE = Path(__file__).resolve().parent
DATA = HERE.parent / "market_data"


def check(condition, message):
    if not condition:
        raise ValueError(message)


def checked_json(path, checksum):
    data = json.loads(path.read_text(encoding="utf8"))
    canonical = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    check(hashlib.sha256(canonical.encode()).hexdigest() == checksum, f"Digest mismatch in {path.name}")
    return data


def verify_file(path, checksum):
    with path.open("rb") as stream:
        check(hashlib.file_digest(stream, "sha256").hexdigest() == checksum, f"Changed {path.name}")


def cents(amount):
    return int((Decimal(str(amount)) * 100).to_integral_value(rounding=ROUND_HALF_UP))


def reference_data(db, report):
    """Independent daily closes, highs and adjustment factors for held shares."""
    db.read_parquet(str(DATA / "CryUshio_daily.parquet")).create_view("daily")
    db.read_parquet(str(DATA / "CryUshio_adj_factor.parquet")).create_view("factors")
    db.read_csv(str(HERE / "universe.csv")).create_view("roster")
    start = min(period["start"] for period in report["periods"].values())
    end = max(period["end"] for period in report["periods"].values())
    rows = db.execute("""
        WITH subset AS (
            SELECT * FROM daily WHERE date BETWEEN ? AND ?
            AND stock_code IN (SELECT left(symbol, 6) FROM roster)
        )
        SELECT d.stock_code, d.date::date, round(d.close,2), round(d.high,2), f.back_factor
        FROM subset d ASOF LEFT JOIN factors f
        ON d.stock_code=f.stock_code AND d.date>=f.ex_date
    """, [start, end]).fetchall()
    return {(sym, str(day)): (close, high, factor) for sym, day, close, high, factor in rows}


def audit_scenario(year, scenario, sessions, picks, cfg, daily, legs):
    bps = scenario["slippage_bps"]
    detail = checked_json(DATA / f"{year}_audit_{bps}.json", scenario["audit_sha256"])
    orders, curve = detail["orders"], detail["curve"]
    check([point["day"] for point in curve] == sessions, "Equity curve has calendar gaps")
    check(len(orders) == scenario["closed"] and not scenario["unresolved"], "Expected fully closed sample")
    check(len(orders) + sum(scenario["no_fill"].values()) == len(picks), "Lost or extra orders")
    remaining = dict(picks)
    initial = cents(cfg["initial_cash"])
    flows, marks = Counter(), Counter()
    hits = observed = 0
    pnl = fees = wins = before_costs = 0
    for order in orders:
        date, symbol, qty = order["date"], order["symbol"], order["shares"]
        pick = remaining.pop((date, symbol))
        buy, sell = order["buy"], order["sell"]
        sold = sell["timestamp"][:10]
        check(qty > 0 and qty % 100 == 0 and buy["shares"] == sell["shares"] == qty, "Invalid size")
        check(sold in sessions and sold > date, "Invalid exit session")
        check(pick["trigger_low"] <= buy["price"] <= pick["trigger_high"], "Entry outside trigger")
        result = cents(order["adjustment"])
        code = symbol[:6]
        factor = daily[code, date][2]
        ratio = daily[code, sold][2] / factor
        check(result == cents(sell["price"] * qty * (ratio - 1)), "Adjustment mismatch")
        flows[sold] += result
        before_costs += cents((sell["reference"] * ratio - buy["reference"]) * qty)
        start, end = sessions.index(date), sessions.index(sold)
        for day in sessions[start:end]:
            marks[day] += cents(daily[code, day][0]) * qty
        next_bar = daily.get((code, sessions[start + 1]))
        if next_bar and next_bar[1] and next_bar[1] > 0:
            observed += 1
            hits += round(next_bar[1] * next_bar[2] / factor / buy["price"] - 1, 10) > 0.02
        for side, day, fill, sign, label in (
            ("buy", date, buy, -1, cfg["entry_label"]),
            ("sell", sold, sell, 1, cfg["exit_label"]),
        ):
            check(fill["timestamp"] == f"{day}T{label}:00", "Wrong fill time")
            legs.append((symbol[:6], fill["timestamp"], fill["price"], fill["reference"], qty))
            check(sign * (fill["price"] - fill["reference"]) <= 0, "Favorable slippage")
            notional = cents(fill["price"]) * qty
            check(notional == cents(fill["notional"]), "Notional mismatch")
            value = Decimal(notional) / 100
            commission = max(cents(cfg["min_commission"]), cents(value * Decimal(str(cfg["commission"]))))
            tax = cents(value * Decimal(str(cfg["sell_tax"]))) if side == "sell" else 0
            check((commission, tax) == (cents(fill["commission"]), cents(fill["sell_tax"])), "Fee mismatch")
            cash = sign * notional - commission - tax
            check(cash == cents(fill["cash_flow"]), "Cash flow mismatch")
            fees += commission + tax
            result += cash
            flows[day] += cash
        check(result == cents(order["net_pnl"]), "Trade P&L mismatch")
        wins += result > 0
        pnl += result

    diagnostic = dict(hits=hits, observed=observed, unavailable=len(orders) - observed)
    check(diagnostic == scenario["next_day_high_over_2pct"], "Ex-post high mismatch")
    balance = peak = initial
    drawdown = 0
    for point in curve:
        balance += flows[point["day"]]
        check(balance == cents(point["cash"]) and balance >= 0, "Cash mismatch")
        equity = cents(point["equity"])
        check(equity == balance + marks[point["day"]], "Daily mark mismatch")
        peak = max(peak, equity)
        drawdown = max(drawdown, 1 - equity / peak)
    check(cents(curve[-1]["equity"]) == balance == initial + pnl, "Final equity mismatch")
    check(fees == cents(scenario["total_fees_cny"]), "Total fee mismatch")
    for key, actual in (
        ("same_fills_before_slippage_and_fees", before_costs / initial),
        ("trade_win_rate", wins / len(orders)),
        ("net_return", pnl / initial),
        ("max_drawdown", drawdown),
    ):
        check(isclose(actual, scenario[key], rel_tol=0, abs_tol=1e-10), f"Incorrect {key}")
    return dict(year=year, bps=bps, trades=len(orders), wins=wins, fees=fees / 100, net_pnl=pnl / 100)


def main():
    report = json.loads((DATA / "results.json").read_text(encoding="utf8"))
    check(report["mode"] == "exploratory_only", "Unexpected experiment type")
    frozen = json.loads((HERE / "results.json").read_text(encoding="utf8"))
    check(report == frozen, "Local results differ from the published experiment summary")
    verify_file(HERE / "universe.csv", report["roster_sha256"])
    manifest = HERE / "sources.json"
    verify_file(manifest, report["manifest_sha256"])
    prices = []
    for source, entry in json.loads(manifest.read_text(encoding="utf8")).items():
        for name, checksum in entry["files"].items():
            path = DATA / f"{source}_{Path(name).name}"
            verify_file(path, checksum)
            if source == "neigezhu" and path.suffix == ".parquet":
                prices.append(str(path))

    summaries, legs = [], []
    with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
        db.read_parquet(str(DATA / "CryUshio_trade_calendar.parquet")).create_view("calendar")
        daily = reference_data(db, report)
        for year, period in report["periods"].items():
            rows = db.execute("SELECT date FROM calendar WHERE is_trading_day AND date BETWEEN ? AND ? "
                              "ORDER BY date", [period["start"], period["end"]]).fetchall()
            sessions = [str(row[0])[:10] for row in rows]
            signals = checked_json(DATA / f"{year}_signals.json", period["signals_sha256"])
            check([s["date"] for s in signals] == sessions[:-1], "Missing signal session")
            check(Counter(s["status"] for s in signals) == period["status"], "Status mismatch")
            picks = {(s["date"], p["symbol"]): p for s in signals for p in s["picks"]}
            check(len(picks) == period["picks"], "Duplicate or missing pick")
            for scenario in period["scenarios"]:
                summaries.append(audit_scenario(year, scenario, sessions, picks, report["execution"], daily, legs))

        db.read_parquet(prices).create_view("bars")
        db.register("legs", pd.DataFrame(legs, columns=["code", "stamp", "price", "ref", "qty"]))
        matched, invalid = db.execute("""
            SELECT count(*), count(*) FILTER (WHERE (
                round(b.open, 2) = a.ref AND a.price BETWEEN round(b.low, 2) AND round(b.high, 2)
                AND a.qty <= b.volume * ? AND b.turnover > 0
            ) IS NOT TRUE)
            FROM legs a LEFT JOIN bars b ON a.code=b.symbol AND a.stamp::timestamp=b.timestamp
        """, [report["execution"]["participation"]]).fetchone()
        check(matched == len(legs) and invalid == 0, "Missing, duplicate or infeasible minute fill")
    print(json.dumps(dict(verified_legs=matched, scenarios=summaries), indent=2))


if __name__ == "__main__":
    main()
