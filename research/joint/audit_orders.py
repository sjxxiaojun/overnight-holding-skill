"""Recalculate the replay ledger and compare recorded fill bars to the vendor tape."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
import json
from math import isclose
from pathlib import Path

import duckdb
import pandas as pd


ROOT = Path(__file__).resolve().parents[2]
PRINCIPAL_CENTS = 10_000_000
TICK = Decimal("0.01")
BARS = ("open", "high", "low", "close", "volume", "amount")
COSTS = {"5bp": (5, 1), "15bp": (15, 1), "15bp_exit_only": (15, 1), "double": (10, 2)}
TIMED = {"open_0930": "09:31", "legacy_0935_label": "09:35", "time_0935": "09:36",
         "time_0945": "09:46", "time_1000": "10:01", "time_1030": "10:31"}
ROUTES = (*TIMED, "fixed_bracket", "trailing_stop", "opening_strength", "sector_breadth")
LABELS = tuple(f"{minute // 60:02}:{minute % 60:02}" for minute in [*range(570, 691), *range(781, 871)])


def require(condition, error):
    if not condition:
        raise ValueError(error)


def dec(value):
    return Decimal(str(value))


def cents(value):
    return int((dec(value) * 100).to_integral_value(rounding=ROUND_HALF_UP))


def _leg(fill, bar, shares, day, cost, *, buy):
    ref, low, high = (dec(bar[k]) for k in ("open", "low", "high"))
    price = dec(fill["price"])
    require(low <= ref <= high and low <= dec(bar["close"]) <= high and low > 0,
            f"Invalid bar price envelope for {day}")
    require(ref == dec(fill["reference"]) and bar["amount"] > 0 and dec(bar["volume"]) / 20 >= shares,
            f"Invalid reference or volume capacity for {day}")
    slip, fee_scale = COSTS[cost]
    direction = 1 if buy else -1
    slipped = (ref * (1 + direction * dec(slip) / 10000)).quantize(
        TICK, rounding=ROUND_CEILING if buy else ROUND_FLOOR,
    )
    expected = min(slipped, high) if buy else max(slipped, low)
    require(price == expected and price == price.quantize(TICK), f"Non-tick or inconsistent slippage for {day}")
    notional = price * shares
    commission = cents(max(dec(5), notional * dec("0.0003")) * fee_scale)
    transfer_rate = "0.00002" if day < "2022-04-29" else "0.00001"
    tax_rate = "0.001" if day < "2023-08-28" else "0.0005"
    transfer = cents(notional * dec(transfer_rate) * fee_scale)
    tax = 0 if buy else cents(notional * dec(tax_rate) * fee_scale)
    fees = commission + tax + transfer
    cash = -direction * cents(notional) - fees
    expected = {"notional": cents(notional), "commission": commission, "transfer_fee": transfer,
                "sell_tax": tax, "cash_flow": cash}
    require(all(cents(fill[key]) == value for key, value in expected.items()), f"Fee or cash mismatch for {day}")
    return cash, fees


def _exit_timing(fill, expected_route):
    first = fill["first_label"]
    filled = fill["fill_label"]
    require(first in LABELS and filled in LABELS and first <= filled, "Exit earlier than activation")
    require(fill["strategy"] == expected_route, "Exit route does not match the frozen rule")
    if expected_route in TIMED:
        require(first == TIMED[expected_route] and fill["observed_at"] is None, "Timed exit uses wrong label")
    elif observed := fill["observed_at"]:
        trigger = fill["trigger"]
        if expected_route in ("opening_strength", "sector_breadth"):
            require(observed == "09:35", "Opening condition used a different observation label")
        else:
            require(observed <= "10:30", "Price trigger observed after expiry")
        expected = "10:01" if trigger == "opening_hold" else LABELS[LABELS.index(observed) + 1]
        require(first == expected, "Condition used an execution at or before its observation")
        if bar := fill["observation_bar"]:
            require(bar["label"] == observed, "Observation bar timestamp mismatch")
            detail = fill["observation"]
            if expected_route == "fixed_bracket":
                implied = "stop" if bar["low"] <= detail["stop"] else "target"
                require(trigger == implied and (implied == "stop" or bar["high"] >= detail["target"]),
                        "Invalid bracket trigger or dual-touch priority")
            if expected_route == "trailing_stop":
                require(bar["low"] <= detail["stop"], "Trailing trigger without a touch")
    else:
        require(first == "10:31" and fill["trigger"] == "time_expiry", "Wrong dynamic exit expiry")
    blocked = sum(fill["blocked_attempts"].values())
    require(LABELS.index(filled) - LABELS.index(first) == blocked, "Execution skipped an unexplained minute")


def _record(observed, symbol, day, bar):
    key = symbol[:6], f"{day} {bar['label']}:00"
    row = tuple(bar[name] for name in BARS)
    require(observed.setdefault(key, row) == row, f"Conflicting minute evidence for {key}")


def _source_paths(cache, universe, codes):
    paths = []
    for code in sorted(codes):
        legacy = cache / f"neigezhu_{code}.parquet"
        if legacy.is_file():
            paths.append(str(legacy))
        elif universe == "broad":
            for source in ("bars", "retry"):
                path = cache / "joint" / source / f"{code}.parquet"
                if path.is_file():
                    paths.append(str(path))
    require(paths, "No raw source files for audit")
    return paths


def _verify_tape(cache, universe, observed):
    if not observed:
        return 0
    paths = _source_paths(cache, universe, {code for code, _ in observed})
    with duckdb.connect(config={"threads": 3, "memory_limit": "768MB"}) as db:
        keys = pd.DataFrame(observed.keys(), columns=["code", "stamp"])
        db.register("audit_bar_keys", keys)
        rows = db.execute("""
            select k.code, k.stamp, round(b.open, 2), round(b.high, 2), round(b.low, 2), round(b.close, 2),
                   b.volume, b.turnover
            from read_parquet(?, union_by_name=true) b join audit_bar_keys k
              on cast(b.symbol as varchar)=k.code and b.timestamp=k.stamp::timestamp
            where b.timestamp between ?::timestamp and ?::timestamp
        """, [paths, keys.stamp.min(), keys.stamp.max()]).fetchall()
    require(len(rows) == len(observed) and len({hist[:2] for hist in rows}) == len(rows),
            "Recorded leg evidence has missing or duplicate vendor bars")
    for code, stamp, *row in rows:
        for expected, actual in zip(observed[code, stamp], row):
            require(isclose(expected, actual, rel_tol=1e-12, abs_tol=1e-8),
                    f"Recorded leg evidence differs from market parquet for {code}/{stamp}")
    return len(rows)


def _orders(order_path, next_session, universe, observed):
    keys = ("year", "scenario", "cost", "capital_mode")
    day_books = defaultdict(Counter)
    counts = Counter()
    seen = set()
    with order_path.open(encoding="utf8") as source:
        for line in source:
            order = json.loads(line)
            day, symbol = order["date"], order["symbol"]
            identifier = tuple(order[key] for key in keys)
            expected_session = next_session.get(day)
            require(order["universe"] == universe and str(order["year"]) == day[:4], "Foreign order fold")
            require(order["exit_day"] == expected_session and expected_session is not None
                    and expected_session[:4] == day[:4], "Entry crossed the fold or next-session map")
            key = (*identifier, day, symbol)
            require(key not in seen, f"Duplicate order {key}")
            seen.add(key)
            counts["orders"] += 1
            event = day_books[(*identifier, day)]
            if not (entry := order.get("entry")):
                require(order["status"] in ("no_fill", "unknown_entry"), "Missing entry with inconsistent status")
                event["unknown_entries" if order["status"] == "unknown_entry" else "no_fills"] += 1
                continue
            qty = order["requested_shares"]
            require(qty == entry["shares"] > 0 and qty % 100 == 0, "Illegal share lot")
            require(not symbol.startswith("688") or qty >= 200, "STAR order below minimum share count")
            bar = order["entry_bar"]
            require(entry["timestamp"] == bar["timestamp"] == f"{day}T14:36:00"
                    and bar["label"] == "14:36", "Entry used the wrong minute")
            pick = order["pick"]
            for price in (entry["reference"], entry["price"]):
                require(pick["trigger_low"] <= price <= pick["trigger_high"] and price < order["upper_guard"],
                        "Entry violates frozen trigger or protective guard")
            debit, buy_fees = _leg(entry, bar, qty, day, order["cost"], buy=True)
            require(-debit <= cents(order["budget"]) and buy_fees == cents(order["entry_fee"]),
                    "Entry costs do not reconcile or exceed the reserved lot budget")
            event.update(cash=debit, fees=buy_fees, buys=1)
            counts["buy_legs"] += 1
            _record(observed, symbol, day, bar)
            attempts = order["exit_attempts"]
            require(attempts and attempts[0]["day"] == expected_session, "No first next-session exit attempt")
            require(all(next_session.get(prev["day"]) == nxt["day"] for prev, nxt in zip(attempts, attempts[1:])),
                    "Exit replay skipped a trading session")
            require(all(item["status"] == "unresolved" for item in attempts[:-1]), "Retried after a fill")
            if not (fill := order.get("exit")):
                require(order["status"] == attempts[-1]["status"] == "unresolved", "Missing exit exposed as closed")
                counts["unresolved_orders"] += 1
                continue
            sold = order["sell_day"]
            require(attempts[-1]["day"] == sold and order["status"] == fill["status"] == "closed",
                    "Inconsistent closing date or status")
            require({k: v for k, v in attempts[-1].items() if k != "day"} == fill, "Recorded exit attempt differs")
            route = order["scenario"].removeprefix("exit_") if order["scenario"].startswith("exit_") else "legacy_0935_label"
            _exit_timing(fill, route if sold == expected_session else "open_0930")
            close_cash, sell_fees = _leg(fill, fill["fill_bar"], qty, sold, order["cost"], buy=False)
            _record(observed, symbol, sold, fill["fill_bar"])
            if fill["observation_bar"]:
                _record(observed, symbol, sold, fill["observation_bar"])
            adjustment = cents(dec(fill["notional"]) * (dec(order["adjustment_ratio"]) - 1))
            require(adjustment == cents(order["corporate_action_proxy"]), "Corporate-action proxy mismatch")
            require(close_cash + adjustment == cents(order["sell_cash_flow"])
                    and debit + close_cash + adjustment == cents(order["net_pnl"]), "Trade P&L disagrees")
            day_books[(*identifier, sold)].update(cash=close_cash + adjustment, fees=sell_fees, sells=1)
            counts["sell_legs"] += 1
            counts["corporate_action_proxy_legs"] += order["adjustment_ratio"] != 1
    return day_books, counts


def _audit_curve(path, sessions, day_books, counts):
    data = pd.read_csv(path, dtype={"date": str, "year": int})
    for key, rows in data.groupby(["year", "scenario", "cost", "capital_mode"], sort=False):
        expected = [day for day in sessions if day[:4] == str(key[0])]
        require(rows.date.tolist() == expected, f"Equity ledger missing or duplicate dates for {key}")
        cash, prior, positions = PRINCIPAL_CENTS, PRINCIPAL_CENTS, 0
        for row in rows.itertuples(index=False):
            day = row.date
            books = day_books.pop((*key, day), Counter())
            require(positions >= books["sells"], "Exit occurred without previously held shares")
            positions += books["buys"] - books["sells"]
            require(cents(row.start_cash) == cash, f"Prior cash mismatch for {key}/{day}")
            cash += books["cash"]
            require(cash >= 0 and cents(row.cash) == cash and positions == row.positions,
                    f"Closing cash or position count mismatch for {key}/{day}")
            for field in ("buys", "sells", "no_fills", "unknown_entries"):
                require(getattr(row, field) == books[field], f"Ledger event count mismatch for {key}/{day}/{field}")
            require(cents(row.fees) == books["fees"], f"Daily fee reconciliation mismatch for {key}/{day}")
            if row.status in ("BLOCKED", "RISK_OFF", "NO_SETUP", "CARRY_BLOCK", "LIQUIDATION_ONLY"):
                require(not books["buys"], f"Buy occurred while scan was closed for {key}/{day}")
            equity = None if pd.isna(row.exposed_cny) else cash + cents(row.exposed_cny)
            require(pd.isna(row.equity) if equity is None else cents(row.equity) == equity,
                    f"Marked equity does not reconcile for {key}/{day}")
            if equity is not None and prior and not books["unknown_entries"]:
                require(isclose(row.net_strategy_return, equity / prior - 1, abs_tol=1e-12),
                        f"Daily return does not reconcile for {key}/{day}")
            else:
                require(pd.isna(row.net_strategy_return), f"Missing equity or entry priced as zero at {key}/{day}")
            prior = None if books["unknown_entries"] else equity
            counts["equity_rows"] += 1
            counts["scan_blocked_rows"] += row.status == "BLOCKED"
        require(rows.iloc[-1].status == "LIQUIDATION_ONLY", "Last session opened a new trade")
        counts["account_trials"] += 1
    require(not day_books, "Orders found outside the equity ledger")


def audit_portfolio(cache, universe, directory):
    sessions = json.loads((cache / "joint" / "sessions.json").read_text(encoding="utf8"))
    observed = {}
    days, counts = _orders(directory / "orders.jsonl", dict(zip(sessions, sessions[1:])), universe, observed)
    _audit_curve(directory / "equity_audit.csv", sessions, days, counts)
    counts["verified_vendor_minutes"] = _verify_tape(cache, universe, observed)
    return {"universe": universe, "portfolio": counts}


def audit_exit_cohorts(cache, universe, directory):
    sessions = json.loads((cache / "joint" / "sessions.json").read_text(encoding="utf8"))
    next_session = dict(zip(sessions, sessions[1:]))
    costs = ("5bp", "15bp_exit_only", "double")
    with (directory / "frozen_entries.jsonl").open(encoding="utf8") as source:
        entries = {}
        for line in source:
            entry = json.loads(line)
            day, symbol, exit_day = (entry[k] for k in ("date", "symbol", "exit_day"))
            require((day, symbol) not in entries and entry["universe"] == universe
                    and next_session.get(day) == exit_day and day[:4] == exit_day[:4],
                    "Frozen lot is duplicated or is invalid for next-session cohort")
            debit, fees = _leg(entry["entry"], entry["entry_bar"], entry["shares"], day, "5bp", buy=True)
            require(fees == cents(entry["entry_fee"]), "Frozen entry fee changed")
            entries[day, symbol] = (entry, -debit)
    counts, seen, observed = Counter(), set(), {}
    aggregates = defaultdict(Counter)
    with (directory / "exits" / "exit_fills.jsonl").open(encoding="utf8") as source:
        for line in source:
            record = json.loads(line)
            entry, fill, cost = (record[k] for k in ("entry", "exit", "cost"))
            day, symbol, sold = (entry[k] for k in ("date", "symbol", "exit_day"))
            frozen, debit = entries[day, symbol]
            route = fill["strategy"]
            key = day, symbol, cost, route
            require(key not in seen and frozen == entry and cost in costs and route in ROUTES
                    and record["exit_day"] == sold, "Exit comparison changed a frozen entry or duplicated it")
            seen.add(key)
            counts["exit_trials"] += 1
            event = aggregates[cost, route, day]
            event.update(entered=1, debit=debit, notional=cents(entry["notional"]))
            if fill["status"] != "closed":
                require(fill["net_pnl"] is None and fill["price"] is None, "Unresolved exit has priced outcome")
                counts["unresolved_exits"] += 1
                continue
            require(not record["corporate_action"] and record["tradable_exit"]
                    and min(fill["reference"], fill["price"]) > record["limit_down"],
                    "Exit violates corporate-action status or protective limit")
            _exit_timing(fill, route)
            cash, _ = _leg(fill, fill["fill_bar"], entry["shares"], sold, cost, buy=False)
            stress = cents(dec(entry["entry_fee"]) + max(dec(0), dec(entry["price"]) - dec(entry["reference"]))
                           * entry["shares"]) if cost == "double" else 0
            pnl = cash - debit - stress
            require(stress == cents(fill["entry_stress_charge"]) and cents(fill["net_pnl"]) == pnl
                    and isclose(fill["net_return"], pnl / debit, abs_tol=1e-12), "Exit cohort profit or stress mismatch")
            _record(observed, symbol, sold, fill["fill_bar"])
            if fill["observation_bar"]:
                _record(observed, symbol, sold, fill["observation_bar"])
            event.update(closed=1, pnl=pnl)
            counts["closed_exits"] += 1
    require(len(seen) == len(costs) * len(ROUTES) * len(entries), "Frozen route comparison has a missing order")
    equity = pd.read_csv(directory / "equity_audit.csv")
    baseline = equity.loc[(equity.scenario == "baseline_v4") & (equity.cost == "5bp") &
                          (equity.capital_mode == "compound")].set_index("date")
    daily = pd.read_csv(directory / "exits" / "daily.csv")
    require(set(daily.cost) == set(costs) and set(daily.strategy) == set(ROUTES), "Daily exit policy grid incomplete")
    for (cost, route), rows in daily.groupby(["cost", "strategy"]):
        require(rows.day.tolist() == sessions, f"Missing exchange date in exit policy {cost}/{route}")
        for row in rows.itertuples(index=False):
            day = row.day
            event = aggregates.pop((cost, route, day), Counter())
            reference = baseline.loc[day]
            require(row.universe == universe and row.baseline_status == reference.status
                    and row.unknown_entries == reference.unknown_entries, "Exit cohort scan status mismatch")
            require(row.entered == event["entered"] == reference.buys and row.closed == event["closed"]
                    and cents(row.entry_debit) == event["debit"] and cents(row.notional) == event["notional"],
                    "Exit cohort accounting does not match frozen lots")
            if row.baseline_status == "BLOCKED" or row.unknown_entries:
                expected = "entry_data_blocked"
            elif row.closed != row.entered:
                expected = "exit_unresolved"
            else:
                expected = "closed" if row.entered else "no_entry"
            require(row.cohort_status == expected, "Exit cohort availability classification differs")
            if expected in ("closed", "no_entry"):
                require(cents(row.net_pnl) == event["pnl"]
                        and isclose(row.account_100k_return, event["pnl"] / PRINCIPAL_CENTS, abs_tol=1e-12),
                        "Exit cohort return fails to reconcile")
                if event["debit"]:
                    require(isclose(row.invested_return, event["pnl"] / event["debit"], abs_tol=1e-12),
                            "Exit cohort invested return differs")
                else:
                    require(pd.isna(row.invested_return), "No-entry cohort has invested return")
            else:
                require(all(pd.isna(getattr(row, k)) for k in ("net_pnl", "invested_return", "account_100k_return")),
                        "Unavailable exit cohort was priced as a return")
            counts["cohort_rows"] += 1
            if cost == "5bp" and route == "legacy_0935_label":
                counts[f"control_{expected}"] += 1
    require(not aggregates, "Daily exit ledger omitted frozen lots")
    counts["verified_vendor_minutes"] = _verify_tape(cache, universe, observed)
    counts["frozen_entries"] = len(entries)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=ROOT / "market_data")
    parser.add_argument("--universe", choices=("original", "broad"), required=True)
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--skip-portfolio", action="store_true")
    parser.add_argument("--exit-cohorts", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    directory = args.directory or ROOT / "research_output" / "joint" / args.universe
    report = {"universe": args.universe}
    if not args.skip_portfolio:
        report.update(audit_portfolio(args.cache, args.universe, directory))
    if args.exit_cohorts:
        report["fixed_entry_exits"] = audit_exit_cohorts(args.cache, args.universe, directory)
    output = json.dumps(report, indent=2, allow_nan=False) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf8")
    else:
        print(output, end="")


if __name__ == "__main__":
    main()
