"""Causal cash-account replay for frozen V4.1 signals and execution policies."""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from decimal import Decimal, ROUND_FLOOR
from math import isfinite, sqrt
from pathlib import Path
from statistics import fmean, pstdev

from overnight_v4.replay import ReplayConfig, _commission, _fill, _liquid, _money

ENTRY_LABEL = "14:36"
MARK_LABEL = "15:00"
BASE_EXIT = "legacy_0935_label"
MARKET_ETF = "510210.XSHG"
PRINCIPAL = 100_000.0
MIN_CONTEXT_MEMBERS = 3
SIGNAL_WEIGHT = 0.08


@dataclass(frozen=True)
class Costs:
    name: str
    slippage_bps: float
    fee_multiple: float

    def replay(self, day):
        return ReplayConfig(
            commission_rate=0.0003 * self.fee_multiple,
            min_commission=5.0 * self.fee_multiple,
            sell_tax_rate=stamp_rate(day) * self.fee_multiple,
            slippage_bps=self.slippage_bps,
        )

    def transfer(self, day):
        return (0.00002 if day < "2022-04-29" else 0.00001) * self.fee_multiple

    def exit(self, day):
        from research.joint.exits import ExitCosts

        cfg = self.replay(day)
        return ExitCosts(
            commission_rate=cfg.commission_rate, min_commission=cfg.min_commission,
            sell_tax_rate=cfg.sell_tax_rate, slippage_bps=cfg.slippage_bps,
            participation=cfg.participation, transfer_fee_rate=self.transfer(day),
        )


COST_SCENARIOS = (Costs("5bp", 5, 1), Costs("15bp", 15, 1), Costs("double", 10, 2))


def stamp_rate(day):
    return 0.001 if day < "2023-08-28" else 0.0005


def transfer_fee(notional, rate):
    return _money(Decimal(str(notional)) * Decimal(str(rate)))


def _positive(value):
    return value is not None and isfinite(value) and value > 0


@dataclass(frozen=True)
class Metadata:
    sector: str | None
    board: str | None
    prev_close: float | None
    adj_factor: float | None
    prior_is_st: bool | None
    guard: float | None

    def valid(self):
        return _positive(self.prev_close) and _positive(self.adj_factor) and _positive(self.guard)


def _guard(day, board, prior_is_st):
    if prior_is_st is None or board not in {"MAIN", "STAR", "CHINEXT"}:
        return None
    if prior_is_st:
        return 0.045
    if board == "STAR" or (board == "CHINEXT" and day >= "2020-08-24"):
        return 0.19
    return 0.09


@dataclass(frozen=True)
class EntryBar:
    label: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float
    timestamp: object

    def valid(self):
        if self.timestamp.second or self.timestamp.microsecond:
            return False
        if (self.volume is None or not isfinite(self.volume)
                or self.amount is None or not isfinite(self.amount)):
            return False
        if self.volume == 0:
            return self.amount == 0
        return (
            self.volume > 0 and self.amount > 0
            and all(_positive(p) and self.low <= p <= self.high
                    for p in (self.low, self.high, self.open, self.close))
        )


class PortfolioMarket:
    """Selected execution observations, with on-demand later-session carry reads."""

    def __init__(self, connection, panel_path, raw_paths, sessions):
        self.connection = connection
        self.sessions = tuple(sessions)
        if len(set(self.sessions)) != len(self.sessions) or tuple(sorted(self.sessions)) != self.sessions:
            raise ValueError("sessions must be unique and chronological")
        self.paths = {}
        for value in raw_paths:
            path = Path(value)
            code = path.stem.split("_")[-1]
            self.paths.setdefault(code, []).append(str(path))
        self.panel_path = str(panel_path)
        self.meta = {}
        self.bars = {}
        self.contexts = {}
        self.exit_cache = {}
        self.covered = set()

    def metadata(self, day, symbol):
        return self.meta.get((day, symbol))

    def bar(self, day, symbol, label):
        self._ensure(day, symbol)
        return self.bars.get((day, symbol), {}).get(label)

    def action_ratio(self, held_day, day, symbol):
        held, now = self.metadata(held_day, symbol), self.metadata(day, symbol)
        if held and now and _positive(held.adj_factor) and _positive(now.adj_factor):
            return now.adj_factor / held.adj_factor
        return None

    def exit_session(self, held_day, day, symbol, *, allow_action_proxy=False):
        from research.joint.exits import ExitSession, MinuteBar

        key = (held_day, day, symbol, allow_action_proxy)
        if key in self.exit_cache:
            return self.exit_cache[key]
        self._ensure(day, symbol)
        metadata = self.metadata(day, symbol)
        factor_ratio = self.action_ratio(held_day, day, symbol)
        valid = metadata is not None and metadata.valid() and factor_ratio is not None
        tape = {
            label: MinuteBar(
                label, bar.open, bar.high, bar.low, bar.close,
                bar.volume if bar.volume is not None else float("nan"),
                bar.amount if bar.amount is not None else float("nan"),
            )
            for label, bar in self.bars.get((day, symbol), {}).items()
            if "09:30" <= label <= "14:30" and not (bar.timestamp.second or bar.timestamp.microsecond)
        }
        result = ExitSession(
            day, symbol, tape,
            metadata.prev_close * (1 - metadata.guard) if valid else None,
            metadata.prev_close if valid else None,
            corporate_action=valid and factor_ratio != 1 and not allow_action_proxy,
            tradable=True if valid else None,
        )
        self.exit_cache[key] = result
        return result

    def opening_context(self, day, sector):
        return self.contexts.get((day, sector))

    def _ensure(self, day, symbol):
        key = (day, symbol)
        if key not in self.covered:
            self.load_keys([key])

    def load_keys(self, keys):
        import pandas as pd

        keys = set(keys) - self.covered
        if not keys:
            return
        wanted = pd.DataFrame([(day, symbol, symbol[:6]) for day, symbol in sorted(keys)],
                              columns=["day", "symbol", "code"])
        self.connection.register("portfolio_keys", wanted)
        try:
            rows = self.connection.execute(
                """
                select k.day, k.symbol, p.sector, p.board, p.prev_close,
                       p.adj_factor, p.prior_is_st
                from portfolio_keys k join read_parquet(?) p
                  on k.day = cast(p.day as varchar) and k.symbol = p.symbol
                """, [self.panel_path]
            ).fetchall()
            for day, symbol, sector, board, prev_close, factor, prior_is_st in rows:
                self.meta[(day, symbol)] = Metadata(
                    sector, board, prev_close, factor, prior_is_st, _guard(day, board, prior_is_st)
                )
            paths = [path for code in sorted(set(wanted.code) & self.paths.keys())
                     for path in self.paths[code]]
            if not paths:
                self.covered.update(keys)
                return
            start, end = wanted.day.min(), wanted.day.max()
            result = self.connection.execute(
                """
                select k.day, k.symbol, strftime(b.timestamp, '%H:%M') as label,
                       round(b.open, if(k.code='510210',3,2)),
                       round(b.high, if(k.code='510210',3,2)),
                       round(b.low, if(k.code='510210',3,2)),
                       round(b.close, if(k.code='510210',3,2)),
                       b.volume, b.turnover, b.timestamp
                  from read_parquet(?, union_by_name=true) b join portfolio_keys k
                    on cast(b.symbol as varchar) = k.code and b.timestamp::date = k.day::date
                 where b.timestamp >= ?::date and b.timestamp < ?::date + interval '1 day'
                   and (b.timestamp::time between time '09:30' and time '14:30'
                        or b.timestamp::time in (time '14:36', time '15:00'))
                """, [paths, start, end]
            )
            while chunk := result.fetchmany(50_000):
                for day, symbol, label, *bar in chunk:
                    tape = self.bars.setdefault((day, symbol), {})
                    if label in tape:
                        raise ValueError(f"Duplicate execution observation: {day} {symbol} {label}")
                    tape[label] = EntryBar(label, *bar)
            self.covered.update(keys)
        finally:
            self.connection.unregister("portfolio_keys")

    def load_contexts(self, keys):
        import pandas as pd
        from research.joint.exits import OpeningContext

        keys = set(keys)
        if not keys or not self.paths:
            return
        wanted = pd.DataFrame(sorted(keys), columns=["day", "sector"])
        paths = [p for per_code in self.paths.values() for p in per_code if Path(p).parent.name != "retry"]
        self.connection.register("portfolio_context_keys", wanted)
        try:
            rows = self.connection.execute(
                """
                with context_days as (
                    select distinct cast(day as date) as session_day from portfolio_context_keys
                ), target as (
                    select p.day::date as session_day,p.symbol,p.sector,p.prev_close
                      from read_parquet(?) p join context_days k
                        on p.day::date=k.session_day
                     where p.prev_close > 0 and p.prior_is_st is false
                ), observed as (
                    select target.session_day, target.sector, target.symbol,
                           count(*) as n, any_value(b.close / target.prev_close - 1) as ret
                      from read_parquet(?, union_by_name=true) b join target
                        on b.timestamp::date = target.session_day
                       and cast(b.symbol as varchar) = left(target.symbol, 6)
                     where b.timestamp >= ?::date and b.timestamp < ?::date + interval '1 day'
                       and b.timestamp::time = time '09:35' and b.close > 0
                       and b.volume > 0 and b.turnover > 0
                     group by 1,2,3
                ), breadth as (
                    select session_day, countif(ret>0)::double / count(*) AS fraction
                      from observed where n=1 group by 1 having count(*) >= ?
                ), sectors as (
                    select session_day,sector,fsum(ret) / count(*) as sector_return
                      from observed where n=1 group by 1,2 having count(*) >= ?
                )
                select k.day,k.sector,s.sector_return,b.fraction
                  from portfolio_context_keys k join sectors s
                    on cast(s.session_day as varchar)=k.day and s.sector=k.sector
                  join breadth b using (session_day)
                """,
                [self.panel_path, paths, wanted.day.min(), wanted.day.max(),
                 MIN_CONTEXT_MEMBERS, MIN_CONTEXT_MEMBERS],
            ).fetchall()
            self.contexts.update({(d, s): OpeningContext(r, b) for d, s, r, b in rows})
        finally:
            self.connection.unregister("portfolio_context_keys")


def load_market(connection, panel_path, raw_paths, signal_schedule, sessions):
    """Preload data only for selected stock/session pairs and sector-context keys."""
    market = PortfolioMarket(connection, panel_path, raw_paths, sessions)
    subsequent = dict(zip(sessions, sessions[1:]))
    keys, context_keys = set(), set()
    for signals in signal_schedule.values():
        for day, signal in signals.items():
            if day not in subsequent:
                continue
            next_day = subsequent[day]
            for pick in signal["picks"]:
                symbol = pick["symbol"]
                keys.update(((day, symbol), (next_day, symbol)))
                if pick.get("sector"):
                    context_keys.add((next_day, pick["sector"]))
    if MARKET_ETF[:6] in market.paths:
        keys.update((day, MARKET_ETF) for day in sessions)
    market.load_keys(keys)
    market.load_contexts(context_keys)
    return market


def _size(budget, trigger_high, board, cfg, rate):
    """Reserve the maximum buy notional and actual rounded entry charges."""
    budget = Decimal(str(budget))
    price_lot = 100 * Decimal(str(trigger_high))
    fee_min = Decimal(str(cfg.min_commission))
    fee_rate = Decimal(str(cfg.commission_rate))
    clearing = Decimal(str(rate))
    limit = min((budget - fee_min) / (1 + clearing), budget / (1 + fee_rate + clearing))
    lots = int(max(Decimal(0), limit) // price_lot)
    minimum = 2 if board == "STAR" else 1
    while lots >= minimum:
        notional = float(price_lot * lots)
        charge = _commission(notional, cfg) + transfer_fee(notional, rate)
        if Decimal(str(_money(notional + charge))) <= budget:
            return lots * 100
        lots -= 1
    return 0


def _session_check(info):
    return info is not None and info.valid() and info.prior_is_st is False


def enter(market, day, next_day, pick, budget, costs):
    symbol = pick["symbol"]
    order = {
        "date": day, "exit_day": next_day, "symbol": symbol, "sector": pick["sector"],
        "budget": budget, "pick": pick,
        "status": "unknown_entry", "reason": "missing_entry_metadata",
    }
    info = market.metadata(day, symbol)
    if not _session_check(info):
        return order
    cfg, rate = costs.replay(day), costs.transfer(day)
    low, high = pick["trigger_low"], pick["trigger_high"]
    qty = _size(budget, high, info.board, cfg, rate)
    order.update(requested_shares=qty, upper_guard=info.prev_close * (1 + info.guard))
    if not qty:
        return dict(order, status="no_fill", reason="lot_budget")
    bar = market.bar(day, symbol, ENTRY_LABEL)
    if bar is None or not bar.valid():
        return dict(order, reason="missing_or_invalid_entry_bar")
    order["entry_bar"] = {**asdict(bar), "timestamp": bar.timestamp.isoformat()}
    order["status"] = "no_fill"
    if not _liquid(bar, qty, cfg):
        return dict(order, reason="entry_volume")
    if bar.open >= order["upper_guard"]:
        return dict(order, reason="upper_guard")
    fill = _fill(bar, bar.open, qty, cfg, buy=True)
    if fill["price"] >= order["upper_guard"]:
        return dict(order, reason="upper_guard")
    if not (low <= fill["reference"] <= high and low <= fill["price"] <= high):
        return dict(order, reason="outside_trigger")
    transfer = transfer_fee(fill["notional"], rate)
    fill["transfer_fee"] = transfer
    fill["cash_flow"] = _money(fill["cash_flow"] - transfer)
    if -fill["cash_flow"] > budget:
        raise ValueError("entry exceeds its signal budget")
    return dict(order, entry=fill, status="open", reason="awaiting_exit",
                entry_fee=_money(fill["commission"] + transfer), exit_attempts=[])


def _close(market, day, order, route, costs):
    from research.joint.exits import FrozenEntry, simulate_exit

    assert order["exit_day"] <= day and order["date"] < day
    entry = order["entry"]
    session = market.exit_session(order["date"], day, order["symbol"], allow_action_proxy=True)
    factor_ratio = market.action_ratio(order["date"], day, order["symbol"])
    cost = costs.exit(day)
    # Use the same legacy economic proxy for splits/dividends. Keep the raw
    # order quantity and basis-based proceeds visible in the audit.
    frozen = FrozenEntry(
        order["date"], order["exit_day"], order["symbol"],
        entry["price"] / (factor_ratio or 1), entry["shares"], order["entry_fee"],
        entry["reference"],
    )
    policy = route if day == order["exit_day"] else "open_0930"
    result = simulate_exit(frozen, session, policy, cost,
                           market.opening_context(day, order["sector"]))
    raw = asdict(result)
    raw["execution_policy_net_pnl"] = raw.pop("net_pnl")
    raw["execution_policy_net_return"] = raw.pop("net_return")
    order["exit_attempts"].append({"day": day, **raw})
    order["reason"] = result.reason
    if result.status != "closed":
        return False
    adjustment = _money(result.notional * (factor_ratio - 1))
    sell_flow = _money(result.cash_flow + adjustment)
    etf_buy = market.bar(order["date"], MARKET_ETF, ENTRY_LABEL)
    etf_sell = market.bar(day, MARKET_ETF, result.fill_label)
    etf_pnl = None
    if etf_buy and etf_sell and etf_buy.valid() and etf_sell.valid() and etf_buy.volume and etf_sell.volume:
        etf_pnl = _money(entry["notional"] * (etf_sell.open / etf_buy.open - 1))
    order.update(
        status="closed", sell_day=day, exit=raw, adjustment_ratio=factor_ratio,
        corporate_action_proxy=adjustment, sell_cash_flow=sell_flow,
        etf_same_notional_gross_pnl=etf_pnl,
        net_pnl=_money(entry["cash_flow"] + sell_flow),
        gross_same_fills_pnl=_money(
            (result.reference * factor_ratio - entry["reference"]) * entry["shares"]
        ),
    )
    return True


def _mark(market, day, held):
    marks = []
    for order in held:
        bar = market.bar(day, order["symbol"], MARK_LABEL)
        ratio = market.action_ratio(order["date"], day, order["symbol"])
        if bar is None or not bar.valid() or not _positive(bar.close) or ratio is None:
            return None
        marks.append(bar.close * order["entry"]["shares"] * ratio)
    return _money(sum(marks))


def _total_fees(fill):
    return _money(sum(fill.get(key, 0) or 0 for key in ("commission", "sell_tax", "transfer_fee")))


def replay_year(market, sessions, signals, costs, *, route=BASE_EXIT, capital_mode="compound"):
    """One independent flat-start annual account; the last date is liquidation-only."""
    if capital_mode not in {"compound", "fixed"}:
        raise ValueError("Unknown capital mode")
    if not sessions or list(sessions) != sorted(set(sessions)):
        raise ValueError("Annual replay requires an ordered calendar")
    cash = prior_equity = PRINCIPAL
    orders, held, curve = [], [], []
    for i, day in enumerate(sessions):
        signal = signals.get(day, {"status": "BLOCKED", "picks": [], "reason": "missing_panel_day"})
        status = signal["status"] if i < len(sessions) - 1 else "LIQUIDATION_ONLY"
        next_day = sessions[i + 1] if i + 1 < len(sessions) else None
        start_cash, fees, buys, sells, unknown, no_fills = cash, 0.0, 0, 0, 0, 0
        for order in tuple(held):
            if _close(market, day, order, route, costs):
                cash = _money(cash + order["sell_cash_flow"])
                fees += _total_fees(order["exit"])
                sells += 1
                held.remove(order)
        if status == "SIGNAL" and held:
            status = "CARRY_BLOCK"
        elif status == "SIGNAL":
            base = cash if capital_mode == "compound" else PRINCIPAL
            for pick in signal["picks"]:
                if (not 0 < pick["weight"] <= SIGNAL_WEIGHT or
                        not 0 < pick["trigger_low"] <= pick["trigger_high"]):
                    raise ValueError(f"Invalid frozen pick on {day}")
                budget = min(cash, _money(Decimal(str(base)) * Decimal(str(pick["weight"])),
                                          ROUND_FLOOR))
                order = enter(market, day, next_day, pick, budget, costs)
                orders.append(order)
                if "entry" in order:
                    fees += order["entry_fee"]
                    cash = _money(cash + order["entry"]["cash_flow"])
                    buys += 1
                    held.append(order)
                elif order["status"] == "unknown_entry":
                    unknown += 1
                else:
                    no_fills += 1
        if cash < 0:
            raise ValueError(f"Cash constraint failed on {day}")
        exposure = _mark(market, day, held)
        equity = _money(cash + exposure) if exposure is not None else None
        daily_ret = equity / prior_equity - 1 if equity is not None and prior_equity and not unknown else None
        curve.append({
            "date": day, "status": status, "signal_status": signal["status"],
            "signal_reason": signal.get("reason"), "coverage": signal.get("coverage"),
            "picks": len(signal["picks"]) if status != "LIQUIDATION_ONLY" else 0,
            "buys": buys, "sells": sells, "unknown_entries": unknown, "no_fills": no_fills,
            "positions": len(held), "start_cash": start_cash, "cash": cash, "equity": equity,
            "exposure": exposure / equity if exposure is not None and equity else None,
            "exposed_cny": exposure, "fees": _money(fees), "net_strategy_return": daily_ret,
        })
        prior_equity = None if unknown else equity
    for order in held:
        order["status"] = "unresolved"
    return summarize(curve, orders), curve, orders


def summarize(curve, orders):
    closed = [o for o in orders if o["status"] == "closed"]
    open_orders = [o for o in orders if o["status"] == "unresolved"]
    unknown = sum(d["unknown_entries"] for d in curve)
    marks_missing = sum(d["equity"] is None for d in curve)
    closed_pnl = _money(sum(o["net_pnl"] for o in closed))
    available = not open_orders and not unknown and not marks_missing
    nofill = Counter(o["reason"] for o in orders if o["status"] == "no_fill")
    net = max_dd = sharpe = vol = None
    if available:
        cash = curve[-1]["cash"]
        if _money(cash - PRINCIPAL) != closed_pnl:
            raise ValueError("cash reconciliation failed")
        net = cash / PRINCIPAL - 1
        peak, max_dd = PRINCIPAL, 0.0
        for item in curve:
            peak = max(peak, item["equity"])
            max_dd = max(max_dd, 1 - item["equity"] / peak)
        daily = [d["net_strategy_return"] for d in curve]
        sd = pstdev(daily)
        vol, sharpe = sd * sqrt(252), fmean(daily) / sd * sqrt(252) if sd else None
    etf_observed = [o["etf_same_notional_gross_pnl"] for o in closed
                    if o["etf_same_notional_gross_pnl"] is not None]
    return {
        "start": curve[0]["date"], "end": curve[-1]["date"], "sessions": len(curve),
        "status_counts": dict(Counter(d["status"] for d in curve)),
        "trade_attempts": len(orders), "filled_entries": sum(d["buys"] for d in curve),
        "closed_trades": len(closed), "unresolved_positions": len(open_orders),
        "unresolved_reasons": dict(Counter(o["reason"] for o in open_orders)),
        "unknown_entries": unknown, "no_fills": sum(nofill.values()), "no_fill_reasons": dict(nofill),
        "mark_missing_days": marks_missing, "summary_complete": available,
        "entry_notional_cny": _money(sum(o["entry"]["notional"] for o in orders if "entry" in o)),
        "fees_cny": _money(sum(d["fees"] for d in curve)), "closed_pnl_cny": closed_pnl,
        "gross_same_fills_pnl_cny": _money(sum(o["gross_same_fills_pnl"] for o in closed)),
        "net_return": net, "max_drawdown": max_dd, "annualized_volatility": vol, "sharpe": sharpe,
        "invested_nights": sum(d["positions"] > 0 for d in curve),
        "average_exposure": (
            fmean(x["exposure"] for x in curve[:-1]) if len(curve) > 1 and not marks_missing else None
        ),
        "win_rate": fmean(o["net_pnl"] > 0 for o in closed) if closed else None,
        "mean_closed_trade_net_return": (
            fmean(o["net_pnl"] / -o["entry"]["cash_flow"] for o in closed) if closed else None
        ),
        "corporate_action_proxy_trades": sum(o["adjustment_ratio"] != 1 for o in closed),
        "corporate_action_proxy_pnl_cny": _money(sum(o["corporate_action_proxy"] for o in closed)),
        "delayed_exit_trades": sum(o["sell_day"] != o["exit_day"] for o in closed),
        "etf_same_notional_gross_cny": _money(sum(etf_observed)),
        "etf_coverage_closed_trades": len(etf_observed),
    }
