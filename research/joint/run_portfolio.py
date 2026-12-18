"""Run the registered joint V4.1 portfolio research on audited local market data."""
from __future__ import annotations

import argparse
from collections import Counter
import csv
from hashlib import sha256
from itertools import groupby
import json
from pathlib import Path

import duckdb

from research.joint.factors import VARIANTS, build_factor_panel, select_day
from research.joint.portfolio import BASE_EXIT, COST_SCENARIOS, load_market, replay_year

ROOT = Path(__file__).resolve().parents[2]
PROTOCOL = Path(__file__).with_name("portfolio_protocol.json")
SPARSE = {"sparse_1": 1, "sparse_2": 2}


def _dump(obj):
    return json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _sha(path):
    out = sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            out.update(block)
    return out.hexdigest()


def resolve_raw_paths(universe, base):
    cache = Path(base)
    original = sorted(cache.glob("neigezhu_[0-9]*.parquet"))
    broader = sorted((cache / "joint" / "bars").glob("*.parquet"))
    originals_by_code = {p.stem.split("_")[-1]: p for p in original}
    if universe == "broad":
        deltas = {p.stem.split("_")[-1]: p for p in broader}
        deltas.update(originals_by_code)
        supplements = sorted((cache / "joint" / "retry").glob("*.parquet"))
        paths = list(deltas.values()) + [
            p for p in supplements
            if p.stem not in originals_by_code and p.stem in deltas
        ]
    else:
        paths = original
    etf = cache / "neigezhu_etf_510210.parquet"
    if etf.exists():
        paths.append(etf)
    if not paths:
        raise ValueError(f"No raw execution sources under {base}")
    return paths


def read_sessions(path):
    obj = json.loads(path.read_text())
    if isinstance(obj, dict):
        obj = obj["sessions"]
    if not obj or list(obj) != sorted(set(obj)):
        raise ValueError(f"Unordered or empty exchange calendar at {path}")
    return obj


def make_signals(connection, sessions):
    """Build date-indexed decisions using only the supplied PIT factor rows."""
    signals = {name: {} for name in [*(cfg.name for cfg in VARIANTS), *SPARSE]}
    cursor = connection.execute(
        """
        select day,symbol,name,sector,eligible,signal_price,change_rate,ret3,ret5,ma5,ma10,ma20,
               rs5,hl_streak,amplitude,turnover,amount_ratio,dist_ma10,prev_low,low,
               amount_15m,signed_amount_15m,relative_amount_15m,vwap_distance,
               v4_sector_rs,v4_sector_leader,v4_points_sector,v4_points_rs5,v4_points_higher_low,
               v4_points_amount,v4_points_trend,benchmark_valid,source_coverage,
               benchmark_signal_price,benchmark_ma5,benchmark_ma10,benchmark_ret3
          from joint_factors where day between ? and ? order by day,symbol
        """,
        [sessions[0], sessions[-1]],
    )
    column_names = [c[0] for c in cursor.description]

    def row_iter():
        while chunk := cursor.fetchmany(10_000):
            yield from chunk

    grouped = groupby(row_iter(), lambda x: str(x[0]))
    group_day, group = next(grouped, (None, ()))
    for i, day in enumerate(sessions):
        if group_day is not None and group_day < day:
            raise ValueError(f"Panel day absent from exchange calendar: {group_day}")
        rows = []
        if group_day == day:
            rows = [dict(zip(column_names, row)) for row in group]
            if len({row["symbol"] for row in rows}) != len(rows):
                raise ValueError(f"Duplicate panel symbols on {day}")
            group_day, group = next(grouped, (None, ()))
        for name, history in signals.items():
            if i == len(sessions) - 1:
                history[day] = {"status": "LIQUIDATION_ONLY", "reason": "annual_boundary",
                                "coverage": rows[0]["source_coverage"] if rows else None, "picks": []}
                continue
            cooling = {}
            source = signals["baseline_v4"] if name == "neutral_matched" else history
            for ago, penalty in ((2, 10), (1, 20)):
                if i >= ago:
                    cooling.update({p["symbol"]: penalty for p in source[sessions[i - ago]]["picks"]})
            result = select_day(rows, "baseline_v4" if name in SPARSE else name, cooling,
                                max_picks=SPARSE.get(name))
            excluded = result.pop("excluded")
            history[day] = {
                **result, "coverage": rows[0]["source_coverage"] if rows else None,
                "excluded_reasons": dict(Counter(excluded.values())),
            }
        if len(signals["baseline_v4"][day]["picks"]) != len(signals["neutral_matched"][day]["picks"]):
            raise ValueError(f"Neutral control does not match number of selected names on {day}")
    if group_day is not None:
        raise ValueError(f"Panel tail day absent from annual calendar: {group_day}")
    return signals


def _trial_plan(protocol):
    baseline = protocol["execution"]["baseline_exit"]
    assert baseline == BASE_EXIT
    ranking = [protocol["ranking"]["baseline"], *protocol["ranking"]["variants"]]
    assert set(ranking) == {*(cfg.name for cfg in VARIANTS), *SPARSE}
    for key in ranking:
        yield key, key, baseline
    for route in protocol["execution"]["exit_challengers"]:
        yield f"exit_{route}", "baseline_v4", route


def _write_frozen(file, order, universe, year):
    if entry := order.get("entry"):
        file.write(_dump({
            "universe": universe, "year": year, "source_scenario": "baseline_v4", "date": order["date"],
            "exit_day": order["exit_day"], "symbol": order["symbol"], "sector": order["sector"],
            "notional": entry["notional"], "shares": entry["shares"], "price": entry["price"],
            "reference": entry["reference"], "entry_fee": order["entry_fee"],
            "entry": entry, "entry_bar": order["entry_bar"],
        }) + "\n")


def run(panel, calendar, raw_paths, output, universe, from_year, to_year):
    output.mkdir(parents=True, exist_ok=True)
    protocol = json.loads(PROTOCOL.read_text())
    windows = protocol["windows"]
    sessions = [
        day for day in read_sessions(calendar)
        if windows["earliest_requested_session"] <= day <= windows["latest_requested_session"]
        and from_year <= int(day[:4]) <= to_year
    ]
    if not sessions:
        raise ValueError("No requested exchange sessions")
    yearly = {year: list(days) for year, days in groupby(sessions, lambda d: int(d[:4]))}
    feed = duckdb.connect(config={"threads": 3, "memory_limit": "1300MB"})
    feed.read_parquet(str(panel)).create_view("joint_panel")
    build_factor_panel(feed)
    results = {
        "universe": universe,
        "panel_sha256": _sha(panel),
        "exchange_calendar_sha256": _sha(calendar),
        "portfolio_protocol_sha256": _sha(PROTOCOL),
        "raw_sources_available": len(raw_paths),
        "scenario_registry": [key for key, _, _ in _trial_plan(protocol)],
        "year_coverage": {str(year): len(yearly.get(year, [])) for year in range(from_year, to_year + 1)},
        "years": {},
    }
    with (
        (output / "equity_audit.csv").open("w", newline="") as csv_out,
        (output / "orders.jsonl").open("w") as order_out,
        (output / "signals.jsonl").open("w") as signal_out,
        (output / "frozen_entries.jsonl").open("w") as frozen_out,
    ):
        writer = None
        for year, days in yearly.items():
            if len(days) < 2:
                raise ValueError(f"Too few dates for annual replay in {year}")
            signals = make_signals(feed, days)
            year_results = results["years"][str(year)] = []
            for name, series in signals.items():
                for day, signal in series.items():
                    signal_out.write(_dump({"universe": universe, "year": year, "scenario": name,
                                            "date": day, **signal}) + "\n")
            print(f"{universe} {year}: reading execution bars for {len(days)} sessions", flush=True)
            market = load_market(feed, panel, raw_paths, signals, days)
            for scenario, ranker, route in _trial_plan(protocol):
                for costs in COST_SCENARIOS:
                    for mode in ("compound", "fixed"):
                        ids = {"universe": universe, "year": year, "scenario": scenario,
                               "cost": costs.name, "capital_mode": mode}
                        summary, curve, orders = replay_year(
                            market, days, signals[ranker], costs, route=route, capital_mode=mode
                        )
                        year_results.append({**ids, "route": route, **summary})
                        if writer is None:
                            writer = csv.DictWriter(csv_out, fieldnames=[*ids, *curve[0]])
                            writer.writeheader()
                        for row in curve:
                            writer.writerow({**ids, **row})
                        for order in orders:
                            order_out.write(_dump({**ids, **order}) + "\n")
                            if scenario == "baseline_v4" and costs.name == "5bp" and mode == "compound":
                                _write_frozen(frozen_out, order, universe, year)
                        if scenario == "baseline_v4" and costs.name == "5bp" and mode == "compound":
                            frozen_out.flush()
                            print(f"{universe} {year}: baseline {summary['closed_trades']} closed, "
                                  f"{summary['unknown_entries']} unknown, {summary['net_return']} net",
                                  flush=True)
            (output / "portfolio_results.json").write_text(
                json.dumps(results, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
            )
            print(f"{universe} {year}: wrote {len(year_results)} account trials", flush=True)
            csv_out.flush()
            order_out.flush()
            signal_out.flush()
            del market
    feed.close()
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--universe", choices=["original", "broad"], default="original")
    parser.add_argument("--panel", type=Path)
    parser.add_argument("--calendar", type=Path, default=ROOT / "market_data/joint/sessions.json")
    parser.add_argument("--cache", type=Path, default=ROOT / "market_data")
    parser.add_argument("--output", type=Path, help="Default is research_output/joint/{universe}")
    parser.add_argument("--from-year", type=int, default=2020)
    parser.add_argument("--to-year", type=int, default=2026)
    args = parser.parse_args()
    panel = args.panel or args.cache / "joint" / f"panel_{args.universe}.parquet"
    output = args.output or ROOT / "research_output" / "joint" / args.universe
    run(panel, args.calendar, resolve_raw_paths(args.universe, args.cache), output,
        args.universe, args.from_year, args.to_year)


if __name__ == "__main__":
    main()
