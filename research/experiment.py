"""Exploratory minute study. Deliberately separate from strict replay or publication."""

from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import asdict
import json
import math
from statistics import fmean

from overnight_v4.replay import ReplayConfig, _fill, _liquid, _money, _size
from overnight_v4.strategy import StrategyConfig, digest, select
from research.inputs import CACHE, ETF, HERE, MANIFEST, load, sha, verify_sources

STRATEGY = StrategyConfig(min_coverage=0.90)


def signals(sample, sessions):
    history = []
    for day in sessions[:-1]:
        signal = select(sample, day, STRATEGY, history)
        if signal["status"] == "BLOCKED":
            raise RuntimeError(signal["reason"])
        history.append(signal)
    return history


def simulate(sample, sessions, history, bps):
    """One attempt at each label. Carry blocked sells. Never consult future exits at entry."""
    cfg = ReplayConfig(slippage_bps=bps)
    cash = peak = cfg.initial_cash
    dd = benchmark_pnl = 0.0
    orders, positions, curve, closed = [], [], [], []
    no_fill, delayed = Counter(), Counter()
    for i, day in enumerate(sessions):
        for o in positions.copy():
            s = o["symbol"]
            row = sample.tape.get((day, s, "09:35"))
            if row is None or not _liquid(row, o["shares"], cfg):
                delayed["absent_or_volume"] += 1
                continue
            h = sample.history[s]
            factor = h.at[day, "factor"]
            ref = h.at[sessions[i - 1], "close"] * h.at[sessions[i - 1], "factor"] / factor
            if not ref > 0 or row.open <= ref * (1 - o["guard"]):
                delayed["near_lower_limit_or_reference_missing"] += 1
                continue
            fill = _fill(row, row.open, o["shares"], cfg, buy=False)
            # This economic return approximation is not a corporate action settlement ledger.
            adjustment = _money(fill["notional"] * (factor / o["factor"] - 1))
            cash = _money(cash + fill["cash_flow"] + adjustment)
            pnl = _money(o["buy"]["cash_flow"] + fill["cash_flow"] + adjustment)
            base = sample.tape[day, ETF, "09:35"].open / sample.tape[o["date"], ETF, "14:36"].open - 1
            benchmark_pnl += base * o["buy"]["notional"]
            o.update(sell=fill, net_pnl=pnl, adjustment=adjustment, etf_gross_return=base)
            closed.append(o)
            positions.remove(o)
        budget_base = cash
        if i < len(history):
            for pick in history[i]["picks"]:
                s = pick["symbol"]
                guard = 0.19 if s.startswith(("30", "688")) else 0.09
                high = pick["trigger_high"]
                board = "STAR" if s.startswith("688") else "OTHER"
                qty = _size(min(cash, budget_base * pick["weight"]), high, board, cfg)
                row = sample.tape.get((day, s, "14:36"))
                h = sample.history[s]
                factor = h.at[day, "factor"]
                prev = sample.sessions[sample.sessions.index(day) - 1]
                ref = h.at[prev, "close"] * h.at[prev, "factor"] / factor
                if any(o["symbol"] == s for o in positions):
                    no_fill["existing_position"] += 1
                elif not qty:
                    no_fill["lot_budget"] += 1
                elif row is None or not _liquid(row, qty, cfg):
                    no_fill["absent_or_volume"] += 1
                elif row.open >= ref * (1 + guard):
                    no_fill["near_upper_limit"] += 1
                else:
                    buy = _fill(row, row.open, qty, cfg, buy=True)
                    if row.open < pick["trigger_low"] or buy["price"] > high:
                        no_fill["trigger"] += 1
                        continue
                    cash = _money(cash + buy["cash_flow"])
                    if cash < 0:
                        raise ValueError("Cash constraint violated")
                    order = dict(date=day, symbol=s, shares=qty, guard=guard, factor=float(factor), buy=buy)
                    positions.append(order)
                    orders.append(order)
        marks = [sample.tape[day, o["symbol"], "15:00"].close * o["shares"] for o in positions]
        equity = _money(cash + sum(marks))
        peak = max(peak, equity)
        dd = max(dd, 1 - equity / peak)
        curve.append(dict(day=day, cash=cash, equity=equity, open_positions=len(positions)))
    results = dict(
        slippage_bps=bps,
        no_fill=dict(no_fill),
        delayed_sells=dict(delayed),
        closed=len(closed),
        unresolved=len(positions),
        invested_nights=sum(d["open_positions"] > 0 for d in curve),
        corporate_action_proxy_count=sum(bool(o["adjustment"]) for o in closed),
        trade_win_rate=fmean(o["net_pnl"] > 0 for o in closed) if closed else None,
        mean_trade_return=fmean(o["net_pnl"] / -o["buy"]["cash_flow"] for o in closed) if closed else None,
        total_fees_cny=_money(
            sum(o["buy"]["commission"] + o["sell"]["commission"] + o["sell"]["sell_tax"] for o in closed)
        ),
        net_return=None,
        max_drawdown=None,
        same_notional_etf_gross_return=None,
    )
    if not positions:
        if abs(cash - cfg.initial_cash - sum(o["net_pnl"] for o in closed)) > 0.001:
            raise ValueError("Net P&L reconciliation failed")
        results.update(
            net_return=cash / cfg.initial_cash - 1,
            max_drawdown=dd,
            same_notional_etf_gross_return=benchmark_pnl / cfg.initial_cash,
        )
    # Ex-post diagnostic only. Never fed into the strategy, cash or selling logic.
    opportunities = []
    for o in orders:
        next_day = sessions[sessions.index(o["date"]) + 1]
        h = sample.history[o["symbol"]]
        high = h.at[next_day, "high"] * h.at[next_day, "factor"] / o["factor"]
        if math.isfinite(high) and high > 0:
            opportunities.append(bool(round(high / o["buy"]["price"] - 1, 10) > 0.02))
    results["next_day_high_over_2pct"] = dict(
        hits=sum(opportunities), observed=len(opportunities), unavailable=len(orders) - len(opportunities)
    )
    if not positions:
        gross = 0.0
        for o in closed:
            exit_day = o["sell"]["timestamp"][:10]
            ratio = sample.history[o["symbol"]].at[exit_day, "factor"] / o["factor"]
            gross += _money((o["sell"]["reference"] * ratio - o["buy"]["reference"]) * o["shares"])
        results["same_fills_before_slippage_and_fees"] = _money(gross) / cfg.initial_cash
    audit = dict(orders=orders, curve=curve)
    results["audit_sha256"] = digest(audit)
    return results, audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--download", action="store_true", help="Download missing public data, ~1.8 GiB")
    verify_sources(parser.parse_args().download)
    sample = load()
    summary = dict(
        mode="exploratory_only",
        universe_size=len(sample.roster),
        benchmark=ETF,
        config=asdict(STRATEGY),
        config_hash=STRATEGY.config_hash,
        execution=dict(
            initial_cash=100000,
            commission=0.0003,
            min_commission=5,
            sell_tax=0.0005,
            participation=0.05,
            signal_last_label="14:29",
            entry_label="14:36",
            exit_label="09:35",
        ),
        manifest_sha256=sha(MANIFEST),
        roster_sha256=sha(HERE / "universe.csv"),
        warmup_start=sample.sessions[0],
        data_check=sample.check,
        periods={},
    )
    for year in ("2025", "2026"):
        sessions = [day for day in sample.sessions if day.startswith(year)]
        history = signals(sample, sessions)
        period = dict(
            start=sessions[0],
            last_signal=sessions[-2],
            end=sessions[-1],
            status=dict(Counter(h["status"] for h in history)),
            sessions=len(sessions),
            picks=sum(len(h["picks"]) for h in history),
            min_coverage=min(h["coverage"] for h in history),
            mean_coverage=fmean(h["coverage"] for h in history),
            signals_sha256=digest(history),
            scenarios=[],
        )
        (CACHE / f"{year}_signals.json").write_text(
            json.dumps(history, ensure_ascii=False), encoding="utf8"
        )
        for bps in (5, 15):
            result, audit = simulate(sample, sessions, history, bps)
            period["scenarios"].append(result)
            (CACHE / f"{year}_audit_{bps}.json").write_text(json.dumps(audit), encoding="utf8")
        summary["periods"][year] = period
        print(year, period, flush=True)
    (CACHE / "results.json").write_text(
        json.dumps(summary, indent=2, allow_nan=False) + "\n", encoding="utf8"
    )


if __name__ == "__main__":
    main()
