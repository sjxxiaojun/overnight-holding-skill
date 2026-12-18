"""Run the registered V4.2 exit rules on the same executed V4 entry cohort."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from dataclasses import asdict
from itertools import groupby
import json
from pathlib import Path
from statistics import fmean, median
from tempfile import TemporaryDirectory

import duckdb

from overnight_v4.replay import _money
from research.joint.exits import CHALLENGERS, CONTROL, POLICIES, FrozenEntry, simulate_exit
from research.joint.portfolio import COST_SCENARIOS, ENTRY_LABEL, PRINCIPAL, load_market
from research.joint.run_portfolio import PROTOCOL, _sha, read_sessions, resolve_raw_paths


ROOT = Path(__file__).resolve().parents[2]
BASELINE = "baseline_v4"
DAILY_FIELDS = (
    "universe", "cost", "strategy", "day", "entered", "closed", "notional", "entry_debit",
    "baseline_status", "unknown_entries", "cohort_status", "net_pnl", "invested_return",
    "account_100k_return",
)
COST_NAMES = {"5bp": "5bp", "15bp": "15bp_exit_only", "double": "double"}
COMPACT_FIELDS = (
    "universe", "period", "cost", "strategy", "frozen_entries", "closed", "unresolved",
    "unresolved_reasons", "blocked_attempts", "common_all_routes_trades", "mean_trade_return",
    "mean_invested_daily_return", "win_rate", "observed_pnl_cny", "common_mean_trade_return",
    "common_pnl_cny", "paired_vs_legacy_trades", "paired_mean_trade_delta",
    "paired_mean_invested_day_delta", "paired_pnl_delta_cny", "trigger_counts",
)


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _read_baseline(path, universe, sessions):
    """An unobserved entry day cannot become a zero-return observation."""
    available = set(sessions)
    days = {}
    with path.open(newline="", encoding="utf-8") as source:
        for row in csv.DictReader(source):
            day = row["date"]
            if (row["universe"], row["scenario"], row["cost"], row["capital_mode"]) != (
                universe, BASELINE, "5bp", "compound",
            ) or day not in available:
                continue
            if day in days:
                raise ValueError(f"Duplicate baseline entry audit on {day}")
            days[day] = (row["status"], int(row["buys"]), int(row["unknown_entries"]))
    if missing := available.difference(days):
        raise ValueError(f"Missing baseline entry audit on {len(missing)} dates, first {min(missing)}")
    return days


def _read_entries(path, universe, sessions, baseline):
    next_day = dict(zip(sessions, sessions[1:]))
    available = set(sessions)
    lots = {}
    with path.open(encoding="utf-8") as source:
        for line in source:
            raw = json.loads(line)
            if raw["date"] not in available:
                continue
            if (raw["universe"], raw["source_scenario"]) != (universe, BASELINE):
                raise ValueError("Frozen entries must come from the requested V4 baseline universe")
            entry = FrozenEntry(
                raw["date"], raw["exit_day"], raw["symbol"], raw["price"], raw["shares"],
                raw["entry_fee"], raw["reference"],
            )
            key = (entry.entry_day, entry.symbol)
            if key in lots:
                raise ValueError(f"Duplicate frozen entry {key}")
            if next_day.get(entry.entry_day) != entry.exit_day or entry.entry_day[:4] != entry.exit_day[:4]:
                raise ValueError(f"Frozen settlement is outside the entry's next exchange session or fold: {key}")
            if (
                raw["notional"] != _money(entry.price * entry.shares)
                or raw["notional"] != raw["entry"]["notional"]
                or any(raw[name] != raw["entry"][name] for name in ("price", "shares", "reference"))
                or entry.debit != -raw["entry"]["cash_flow"]
                or raw["entry"]["timestamp"][:16] != f"{entry.entry_day}T{ENTRY_LABEL}"
            ):
                raise ValueError(f"Frozen entry debit does not reconcile: {key}")
            lots[key] = (entry, raw)
    counts = Counter(day for day, _ in lots)
    for day, (_, expected, _) in baseline.items():
        if counts[day] != expected:
            raise ValueError(f"Frozen entries count differs from the baseline audit on {day}")
    return dict(sorted(lots.items()))


def _entry_stress(entry, cost):
    if cost != "double":
        return 0.0
    if entry.reference is None:
        raise ValueError("Double-cost stress requires a frozen buy reference")
    return _money(entry.entry_fee + max(0.0, entry.price - entry.reference) * entry.shares)


def _replay_period(feed, panel, archives, sessions, lots, evidence):
    schedule = defaultdict(lambda: {"picks": []})
    for entry, row in lots.values():
        schedule[entry.entry_day]["picks"].append({"symbol": entry.symbol, "sector": row["sector"]})
    market = load_market(feed, panel, archives, {BASELINE: schedule}, sessions)
    results = {COST_NAMES[cost.name]: {policy: {} for policy in POLICIES} for cost in COST_SCENARIOS}
    for key, (entry, raw) in lots.items():
        session = market.exit_session(entry.entry_day, entry.exit_day, entry.symbol)
        context = market.opening_context(entry.exit_day, raw["sector"])
        for cost in COST_SCENARIOS:
            cfg = cost.exit(entry.exit_day)
            name = COST_NAMES[cost.name]
            stress = _entry_stress(entry, cost.name)
            for policy in POLICIES:
                result = simulate_exit(entry, session, policy, cfg, context, entry_stress_charge=stress)
                results[name][policy][key] = result
                evidence.write(_json({
                    "cost": name, "exit_costs": asdict(cfg), "entry": raw,
                    "exit_day": session.day, "limit_down": session.limit_down,
                    "previous_close": session.prev_close, "tradable_exit": session.tradable,
                    "corporate_action": session.corporate_action,
                    "opening_context": asdict(context) if policy == "sector_breadth" and context else None,
                    "exit": asdict(result),
                }) + "\n")
    return results


def _daily(universe, sessions, baseline, lots, results):
    by_day = defaultdict(list)
    for key in lots:
        by_day[key[0]].append(key)
    for cost, strategies in results.items():
        for policy, orders in strategies.items():
            for day in sessions:
                keys = by_day.get(day, [])
                status, entered, unknown = baseline[day]
                closed = [orders[key] for key in keys if orders[key].status == "closed"]
                if status == "BLOCKED" or unknown:
                    cohort_status = "entry_data_blocked"
                elif len(closed) != entered:
                    cohort_status = "exit_unresolved"
                elif entered:
                    cohort_status = "closed"
                else:
                    cohort_status = "no_entry"
                pnl = (
                    _money(sum(result.net_pnl for result in closed))
                    if cohort_status in {"closed", "no_entry"} else None
                )
                debit = _money(sum(lots[key][0].debit for key in keys))
                yield {
                    "universe": universe, "cost": cost, "strategy": policy, "day": day,
                    "entered": entered, "closed": len(closed), "entry_debit": debit,
                    "notional": _money(sum(lots[key][1]["notional"] for key in keys)),
                    "baseline_status": status, "unknown_entries": unknown, "cohort_status": cohort_status,
                    "net_pnl": pnl, "invested_return": pnl / debit if pnl is not None and debit else None,
                    "account_100k_return": pnl / PRINCIPAL if pnl is not None else None,
                }


def _aggregate(keys, orders, lots, control=None):
    daily_pnl, daily_debit = defaultdict(float), defaultdict(float)
    trade_returns, pnl, costs = [], [], []
    for key in sorted(keys):
        result = orders[key]
        entry = lots[key][0]
        value = result.net_pnl if control is None else _money(result.net_pnl - control[key].net_pnl)
        daily_pnl[key[0]] += value
        daily_debit[key[0]] += entry.debit
        trade_returns.append(value / entry.debit)
        pnl.append(value)
        costs.append(entry.entry_fee + result.entry_stress_charge + result.commission
                     + result.sell_tax + result.transfer_fee)
    return {
        "trades": len(keys), "entry_days": len(daily_pnl),
        "mean_trade_return": fmean(trade_returns) if trade_returns else None,
        "median_trade_return": median(trade_returns) if trade_returns else None,
        "positive_trade_share": fmean(value > 0 for value in pnl) if pnl else None,
        "mean_invested_daily_return": (
            fmean(daily_pnl[day] / daily_debit[day] for day in daily_pnl) if daily_pnl else None
        ),
        "pnl_cny": _money(sum(pnl)) if pnl else None,
        "explicit_fees_and_entry_stress_cny": _money(sum(costs)) if costs and control is None else None,
    }


def _summarize(lots, results):
    costs = {}
    for name, by_policy in results.items():
        closed = {
            policy: {key for key, result in orders.items() if result.status == "closed"}
            for policy, orders in by_policy.items()
        }
        common = set.intersection(*closed.values())
        routes = {}
        for policy, orders in by_policy.items():
            blocked_attempts = Counter()
            for order in orders.values():
                blocked_attempts.update(order.blocked_attempts)
            routes[policy] = {
                "frozen_entries": len(lots),
                "unresolved": len(lots) - len(closed[policy]),
                "unresolved_reasons": dict(Counter(r.reason for r in orders.values() if r.status != "closed")),
                "blocked_attempts": dict(blocked_attempts),
                "closed_trigger_counts": dict(Counter(r.trigger for r in orders.values() if r.status == "closed")),
                "observed": _aggregate(closed[policy], orders, lots),
                "all_routes_common": _aggregate(common, orders, lots),
            }
            if policy != CONTROL:
                matched = closed[policy] & closed[CONTROL]
                routes[policy]["paired_delta_vs_legacy"] = _aggregate(matched, orders, lots, by_policy[CONTROL])
        costs[name] = {"common_filled_trades": len(common), "policies": routes}
    return costs


def _compact_rows(universe, period, costs):
    for cost, variants in costs.items():
        for policy, result in variants["policies"].items():
            observed, common = result["observed"], result["all_routes_common"]
            paired = result.get("paired_delta_vs_legacy", {})
            yield {
                "universe": universe, "period": period, "cost": cost, "strategy": policy,
                "frozen_entries": result["frozen_entries"], "closed": observed["trades"],
                "unresolved": result["unresolved"], "unresolved_reasons": _json(result["unresolved_reasons"]),
                "blocked_attempts": _json(result["blocked_attempts"]),
                "common_all_routes_trades": common["trades"], "mean_trade_return": observed["mean_trade_return"],
                "mean_invested_daily_return": observed["mean_invested_daily_return"],
                "win_rate": observed["positive_trade_share"], "observed_pnl_cny": observed["pnl_cny"],
                "common_mean_trade_return": common["mean_trade_return"], "common_pnl_cny": common["pnl_cny"],
                "paired_vs_legacy_trades": paired.get("trades"), "paired_mean_trade_delta": paired.get("mean_trade_return"),
                "paired_mean_invested_day_delta": paired.get("mean_invested_daily_return"),
                "paired_pnl_delta_cny": paired.get("pnl_cny"), "trigger_counts": _json(result["closed_trigger_counts"]),
            }


def write_evidence(summary, output):
    """Write compact, source-free summaries for repository review."""
    output.mkdir(parents=True, exist_ok=True)
    with (output / "exits_summary.csv").open("w", newline="", encoding="utf-8") as pooled:
        writer = csv.DictWriter(pooled, fieldnames=COMPACT_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(_compact_rows(summary["universe"], "pooled_descriptive", summary["pooled_descriptive_costs"]))
    with (output / "exits_by_year.csv").open("w", newline="", encoding="utf-8") as annual:
        writer = csv.DictWriter(annual, fieldnames=COMPACT_FIELDS, lineterminator="\n")
        writer.writeheader()
        for year, period in summary["periods"].items():
            writer.writerows(_compact_rows(summary["universe"], year, period["costs"]))


def run(panel, calendar, archives, frozen, equity, output, universe, from_year, to_year):
    protocol = json.loads(PROTOCOL.read_text(encoding="utf-8"))
    if protocol["execution"]["baseline_exit"] != CONTROL or tuple(protocol["execution"]["exit_challengers"]) != CHALLENGERS:
        raise ValueError("Exit rules disagree with the frozen baseline or challenger order")
    windows = protocol["windows"]
    sessions = [
        day for day in read_sessions(calendar)
        if windows["earliest_requested_session"] <= day <= windows["latest_requested_session"]
        and from_year <= int(day[:4]) <= to_year
    ]
    if not sessions:
        raise ValueError("Requested range has no exchange sessions")
    baseline = _read_baseline(equity, universe, sessions)
    lots = _read_entries(frozen, universe, sessions, baseline)
    output.mkdir(parents=True, exist_ok=True)
    summary = {
        "universe": universe, "control": CONTROL, "challengers": CHALLENGERS,
        "frozen_entry_sha256": _sha(frozen), "panel_sha256": _sha(panel), "calendar_sha256": _sha(calendar),
        "portfolio_protocol_sha256": _sha(PROTOCOL), "exit_engine_sha256": _sha(Path(__file__).with_name("exits.py")),
        "exit_protocol_sha256": _sha(ROOT / "docs" / "V4.2-EXITS.md"),
        "first_session": sessions[0], "last_session": sessions[-1], "sessions": len(sessions),
        "frozen_entries": len(lots), "blocked_baseline_days": sum(status == "BLOCKED" for status, _, _ in baseline.values()),
        "unknown_baseline_entries": sum(unknown for _, _, unknown in baseline.values()),
        "daily_return_denominator_cny": PRINCIPAL,
        "daily_estimate": "Fixed-entry realized net P&L by entry session divided by CNY 100000; non-compounding",
        "cost_scenarios": {
            "5bp": "Frozen buy costs and 5 bp modeled sell slippage with dated fees",
            "15bp_exit_only": "Frozen buy costs and 15 bp modeled sell slippage with dated fees",
            "double": "Frozen buy costs plus an extra copy of observed buy slippage and fees; sell slippage 10 bp and sell fees doubled",
        },
        "terminal_execution": "Next session only. Unresolved positions have no exit P&L or zero-return imputation.",
        "periods": {},
    }
    all_results = {name: {policy: {} for policy in POLICIES} for name in COST_NAMES.values()}
    feed = duckdb.connect(config={"threads": 3, "memory_limit": "1100MB"})
    with TemporaryDirectory(dir=output) as tmp:
        staged = Path(tmp)
        try:
            with (
                (staged / "exit_fills.jsonl").open("w", encoding="utf-8") as evidence,
                (staged / "daily.csv").open("w", newline="", encoding="utf-8") as daily,
            ):
                writer = csv.DictWriter(daily, fieldnames=DAILY_FIELDS)
                writer.writeheader()
                for year, dates in groupby(sessions, key=lambda day: day[:4]):
                    period = list(dates)
                    current = {key: value for key, value in lots.items() if key[0][:4] == year}
                    results = _replay_period(feed, panel, archives, period, current, evidence)
                    writer.writerows(_daily(universe, period, baseline, current, results))
                    summary["periods"][year] = {
                        "sessions": len(period), "frozen_entries": len(current),
                        "blocked_baseline_days": sum(baseline[day][0] == "BLOCKED" for day in period),
                        "unknown_baseline_entries": sum(baseline[day][2] for day in period),
                        "costs": _summarize(current, results),
                    }
                    for name, routes in results.items():
                        for policy, orders in routes.items():
                            all_results[name][policy].update(orders)
                    print(f"{universe} {year}: compared {len(current)} frozen entries under {len(POLICIES)} exit policies", flush=True)
        finally:
            feed.close()
        summary["pooled_descriptive_costs"] = _summarize(lots, all_results)
        summary["exit_fills_sha256"] = _sha(staged / "exit_fills.jsonl")
        summary["daily_sha256"] = _sha(staged / "daily.csv")
        (staged / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8"
        )
        for name in ("exit_fills.jsonl", "daily.csv", "summary.json"):
            (staged / name).replace(output / name)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--universe", choices=("original", "broad"), default="original")
    parser.add_argument("--cache", type=Path, default=ROOT / "market_data")
    parser.add_argument("--panel", type=Path)
    parser.add_argument("--calendar", type=Path)
    parser.add_argument("--portfolio-output", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--evidence-dir", type=Path)
    parser.add_argument("--from-year", type=int, default=2020)
    parser.add_argument("--to-year", type=int, default=2026)
    args = parser.parse_args()
    parent = args.portfolio_output or ROOT / "research_output" / "joint" / args.universe
    summary = run(
        args.panel or args.cache / "joint" / f"panel_{args.universe}.parquet",
        args.calendar or args.cache / "joint" / "sessions.json",
        resolve_raw_paths(args.universe, args.cache), parent / "frozen_entries.jsonl", parent / "equity_audit.csv",
        args.output or parent / "exits", args.universe, args.from_year, args.to_year,
    )
    if args.evidence_dir:
        write_evidence(summary, args.evidence_dir)


if __name__ == "__main__":
    main()
