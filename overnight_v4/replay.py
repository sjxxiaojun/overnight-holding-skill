"""Deterministic, cash-only replay of frozen 14:30 decisions on raw one-minute bars."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, time
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from math import isfinite

from .data import DataError, expected_minutes
from .strategy import StrategyConfig, select


@dataclass(frozen=True)
class ReplayConfig:
    initial_cash: float = 100_000.0
    commission_rate: float = 0.0003
    min_commission: float = 5.0
    sell_tax_rate: float = 0.0005
    slippage_bps: float = 5.0
    participation: float = 0.05
    exit_mode: str = "open"
    stop_loss: float = 0.03
    take_profit: float = 0.025
    exit_time: str = "10:30"

    def __post_init__(self):
        for key, value in asdict(self).items():
            if key not in ("exit_mode", "exit_time"):
                if type(value) not in (float, int) or not isfinite(value) or value < 0:
                    raise ValueError(f"invalid {key}")
        if self.initial_cash < 0.01 or self.slippage_bps >= 10000:
            raise ValueError("invalid initial_cash or slippage_bps")
        if self.commission_rate >= 1 or self.sell_tax_rate >= 1:
            raise ValueError("invalid fee rate")
        if not 0 < self.participation <= 1 or self.exit_mode not in ("open", "bracket"):
            raise ValueError("invalid participation or exit_mode")
        if not 0 < self.stop_loss < 1 or self.take_profit <= 0:
            raise ValueError("invalid bracket")
        if not isinstance(self.exit_time, str):
            raise ValueError("invalid exit_time")
        expiry = time.fromisoformat(self.exit_time)
        if expiry.strftime("%H:%M") != self.exit_time or not (
            time(9, 30) <= expiry < time(11, 30) or time(13) <= expiry < time(14, 30)
        ):
            raise ValueError("exit_time must be a trading minute before 14:30")


ASSUMPTIONS = (
    "上海时间，原始一分钟线按结束时间标记。14:30 决策，14:35 仅尝试一次买入（14:36 线开盘）。",
    "按触发上限预留资金，100 股一手，STAR 最少两手。全额成交须满足该分钟成交量参与率，未模拟排队或部分成交。",
    "买入开盘价及滑点后价格均须在触发区间内。滑点按不利方向取整至分，限于该线价格范围。费用为固定假设。",
    "次交易日开盘卖出，或按实际买价设置止损止盈。跳空按开盘价，盘中双触先止损，到时按该分钟开盘价。",
    "卖出受阻后逐分钟按开盘重试至 14:30，缺线、无法卖出或复权因子变化保留未决并冻结后续买入。",
    "收盘权益按 15:00 原价估值，回撤仅按日末计算。末日只清仓。缺失关键数据时不报告整体收益。",
    "空仓率按可开仓日的收盘持仓统计，排除末日。数据不完整时不计算。",
    "机会统计仅比较完整次日有成交分钟的最高、最低价与买入成交价，含退出后的行情，不参与交易与损益。",
)


def _money(value, rounding=ROUND_HALF_UP):
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=rounding))


def _commission(notional, cfg):
    return _money(max(cfg.min_commission, Decimal(str(notional)) * Decimal(str(cfg.commission_rate))))


def _size(budget, ceiling, board, cfg):
    # Both constraints bind independently: budget covers minimum and proportional fee.
    budget = Decimal(str(budget))
    available = min(budget - Decimal(str(cfg.min_commission)),
                    budget / (1 + Decimal(str(cfg.commission_rate))))
    lots = int(available // (100 * Decimal(str(ceiling))))
    return 100 * lots if lots >= (2 if board == "STAR" else 1) else 0


def _fill(row, reference, shares, cfg, *, buy):
    # Only the fill simulation sees the execution bar. Quantity was set at signal time.
    scale = Decimal(str(cfg.slippage_bps)) / 10000
    theoretical = Decimal(str(reference)) * (1 + scale if buy else 1 - scale)
    slipped = _money(theoretical, ROUND_CEILING if buy else ROUND_FLOOR)
    price = float(min(row.high, slipped) if buy else max(row.low, slipped))
    notional = _money(shares * price)
    commission = _commission(notional, cfg)
    tax = 0.0 if buy else _money(Decimal(str(notional)) * Decimal(str(cfg.sell_tax_rate)))
    return {
        "timestamp": row.timestamp.isoformat(), "shares": shares, "price": price,
        "reference": float(reference), "notional": notional, "commission": commission,
        "sell_tax": tax, "cash_flow": _money((-notional if buy else notional) - commission - tax),
    }


def _liquid(bar, shares, cfg):
    return bar.amount > 0 and bar.volume * cfg.participation >= shares


def _evidence(row, info):
    available = getattr(row, "available_at", None)
    return {
        "timestamp": row.timestamp.isoformat(),
        "available_at": available.isoformat() if available is not None else None,
        "limit_up": float(info.limit_up), "limit_down": float(info.limit_down),
        **{k: float(getattr(row, k)) for k in ("open", "high", "low", "close", "volume", "amount")},
    }


def _enter(market, day, pick, budget, cfg):
    symbol = pick["symbol"]
    order = {
        "date": day, "symbol": symbol, "status": "unresolved", "reason": "missing_entry_data",
        "entry": None, "exit": None, "net_pnl": None,
    }
    try:
        info = market.master_at(day).loc[symbol]
        if not info.verified or info.status != "TRADING" or info.risk != "NORMAL":
            return dict(order, reason="invalid_entry_master")
        low, high = pick["trigger_low"], pick["trigger_high"]
        shares = _size(budget, high, info.board, cfg)
        order["requested_shares"] = shares
        if not shares:
            return dict(order, status="no_fill", reason="insufficient_budget")
        bars = market.bars(symbol, day, cutoff="14:36")
    except (DataError, KeyError):
        return order
    stamp = expected_minutes(day, cutoff="14:36")[-1]
    rows = bars[bars.timestamp == stamp]
    if len(rows) != 1:
        return order
    row = next(rows.itertuples())
    order.update(status="no_fill", entry_bar=_evidence(row, info))
    if row.open >= info.limit_up:
        return dict(order, reason="limit_up")
    if not _liquid(row, shares, cfg):
        return dict(order, reason="insufficient_volume")
    fill = _fill(row, row.open, shares, cfg, buy=True)
    if row.open < low or fill["price"] > high:
        return dict(order, reason="outside_trigger")
    return dict(order, entry=fill, status="unresolved", reason="awaiting_exit",
                adj_factor=float(info.adj_factor))


def _trigger(row, cfg, stop, target):
    # Bar labels are ends, so a timed exit at 10:30 uses the 10:31 opening print.
    if cfg.exit_mode == "open":
        return "open", row.open
    if row.timestamp.strftime("%H:%M") > cfg.exit_time:
        return "time", row.open
    if row.volume <= 0 or row.amount <= 0:
        return None, None
    if row.open <= stop:
        return "gap_stop", row.open
    if row.open >= target:
        return "gap_target", row.open
    if row.low <= stop:
        return "stop", stop
    if row.high >= target:
        return "target", target
    return None, None


def _exit_rows(market, symbol, day):
    """Use one vectorized read normally. A malformed later bar cannot undo an exit."""
    try:
        tape = market.bars(symbol, day, cutoff="14:30")
    except DataError:
        for stamp in expected_minutes(day, cutoff="14:30"):
            try:
                prefix = market.bars(symbol, day, cutoff=stamp.strftime("%H:%M"))
            except DataError:
                return
            if prefix.empty or prefix.iloc[-1].timestamp != stamp:
                return
            yield next(prefix.tail(1).itertuples())
    else:
        yield from tape.itertuples()


def _exit(market, day, order, cfg):
    symbol, entry = order["symbol"], order["entry"]
    order.update(exit_session=day, reason="missing_exit_data")
    try:
        info = market.master_at(day).loc[symbol]
        if not info.verified or info.status != "TRADING":
            order["reason"] = "untradable_exit"
            return
        if info.adj_factor != order["adj_factor"]:
            order["reason"] = "corporate_action"
            return
    except (DataError, KeyError):
        return
    rows = _exit_rows(market, symbol, day)
    price = Decimal(str(entry["price"]))
    stop = _money(price * (1 - Decimal(str(cfg.stop_loss))))
    target = _money(price * (1 + Decimal(str(cfg.take_profit))))
    trigger = None
    for stamp in expected_minutes(day, cutoff="14:30"):
        row = next(rows, None)
        if row is None or row.timestamp != stamp:
            order["reason"] = "missing_exit_data"
            return
        if trigger is None:
            trigger, reference = _trigger(row, cfg, stop, target)
            if trigger is None:
                continue
            order["trigger_at"] = stamp.isoformat()
            order["trigger"] = trigger
            order["trigger_bar"] = _evidence(row, info)
        else:
            # A blocked stop stays a sell instruction even if the price recovers.
            reference = row.open
        if reference <= info.limit_down:
            order["reason"] = "limit_down"
            continue
        if not _liquid(row, entry["shares"], cfg):
            order["reason"] = "insufficient_exit_volume"
            continue
        fill = _fill(row, reference, entry["shares"], cfg, buy=False)
        order.update(status="closed", reason=trigger, exit=fill, exit_bar=_evidence(row, info),
                     net_pnl=_money(entry["cash_flow"] + fill["cash_flow"]))
        return


def _submit(market, signal, cash, cfg):
    orders = []
    capital = cash
    allocation = Decimal(0)
    seen = set()
    for pick in signal["picks"]:
        weight, low, high = (pick[k] for k in ("weight", "trigger_low", "trigger_high"))
        if any(type(x) not in (float, int) or not isfinite(x) for x in (weight, low, high)):
            raise ValueError("invalid order parameters")
        allocation += Decimal(str(weight))
        if weight <= 0 or allocation > 1 or not 0.01 <= low <= high or pick["symbol"] in seen:
            raise ValueError("invalid allocation or trigger range")
        seen.add(pick["symbol"])
        budget = min(cash, _money(Decimal(str(capital)) * Decimal(str(weight)), ROUND_FLOOR))
        order = _enter(market, signal["date"], pick, budget, cfg)
        if order["entry"]:
            cash = _money(cash + order["entry"]["cash_flow"])
        orders.append(order)
    return orders, cash


def replay_signal(market, signal, config=ReplayConfig()):
    """Evaluate an immutable signal in isolation, with a fresh initial_cash budget."""
    day = signal["date"]
    session = market.next_session(day)
    if not session or session <= day or signal.get("next_session", session) != session:
        raise ValueError("signal next_session does not match the market calendar")
    orders, _ = _submit(market, signal, _money(config.initial_cash), config)
    for order in orders:
        if order["entry"]:
            _exit(market, session, order, config)
    return orders


def _mark(market, day, positions):
    exposure = 0.0
    end = expected_minutes(day, cutoff="15:00")[-1]
    for order in positions:
        try:
            bars = market.bars(order["symbol"], day)
        except DataError:
            return None
        if bars.empty or bars.iloc[-1].timestamp != end:
            return None
        exposure += bars.iloc[-1].close * order["entry"]["shares"]
    return _money(exposure)


def _opportunity(market, order):
    """Post-run diagnostic only. Missing data do not change the execution record."""
    day, symbol = order["exit_session"], order["symbol"]
    result = {"date": order["date"], "session": day, "symbol": symbol,
              "max_favorable": None, "max_adverse": None, "hit_2pct": None}
    try:
        info = market.master_at(day).loc[symbol]
        if not info.verified or info.status != "TRADING" or info.adj_factor != order["adj_factor"]:
            return result
        tape = market.bars(symbol, day)
    except (DataError, KeyError):
        return result
    if tape.timestamp.tolist() != expected_minutes(day).tolist():
        return result
    traded = tape[(tape.volume > 0) & (tape.amount > 0)]
    if traded.empty:
        return result
    paid = Decimal(str(order["entry"]["price"]))
    high, low = Decimal(str(traded.high.max())), Decimal(str(traded.low.min()))
    return dict(result, max_favorable=float(high / paid - 1), max_adverse=float(low / paid - 1),
                hit_2pct=high >= paid * Decimal("1.02"))


def _metrics(days, orders, initial, opportunities):
    closed = [o for o in orders if o["status"] == "closed"]
    pending = sum(o["status"] == "unresolved" for o in orders)
    observed = [o["hit_2pct"] for o in opportunities if o["hit_2pct"] is not None]
    complete = not pending and all(d["equity"] is not None and d["status"] != "BLOCKED" for d in days)
    result = {
        "complete": complete, "closed": len(closed), "unresolved": pending,
        "sessions": len(days), "signal_days": sum(d["status"] == "SIGNAL" for d in days),
        "blocked_days": sum(d["status"] == "BLOCKED" for d in days),
        "orders": len(orders), "filled": len(opportunities), "flat_day_rate": None,
        "no_fill": sum(o["status"] == "no_fill" for o in orders),
        "realized_net_pnl": _money(sum(o["net_pnl"] for o in closed)),
        "opportunity_observed": len(observed), "opportunity_total": len(opportunities),
        "opportunity_2pct_rate": sum(observed) / len(observed) if observed else None,
        "total_return": None, "max_drawdown": None, "win_rate": None,
    }
    if complete:
        peak, drawdown = initial, 0.0
        for day in days:
            peak = max(peak, day["equity"])
            drawdown = max(drawdown, 1 - day["equity"] / peak)
        result.update(total_return=days[-1]["equity"] / initial - 1, max_drawdown=drawdown)
        result["flat_day_rate"] = sum(not d["holdings"] for d in days[:-1]) / (len(days) - 1)
        if closed:
            result["win_rate"] = sum(o["net_pnl"] > 0 for o in closed) / len(closed)
    return result


def replay(market, start, end, config=ReplayConfig(), strategy_config=StrategyConfig()):
    """Inclusive session interval. Start flat, liquidate only on the final session."""
    if any(date.fromisoformat(d).isoformat() != d for d in (start, end)):
        raise ValueError("expected ISO dates")
    if start not in market.sessions or end not in market.sessions:
        raise ValueError("replay boundaries must be calendar sessions")
    sessions = [day for day in market.sessions if start <= day <= end]
    if len(sessions) < 2:
        raise ValueError("replay requires at least two calendar sessions")
    days, history, orders, positions = [], [], [], []
    cash = initial = _money(config.initial_cash)
    unknown_entry = False
    for day in sessions:
        for order in positions:
            if order["reason"] == "awaiting_exit":
                _exit(market, day, order, config)
                if order["exit"]:
                    cash = _money(cash + order["exit"]["cash_flow"])
        positions = [o for o in positions if not o["exit"]]
        frozen = bool(positions) or unknown_entry

        signal = None
        if frozen:
            status = "FROZEN"
        elif day == sessions[-1]:
            status = "LIQUIDATION_ONLY"
        else:
            signal = select(market, day, strategy_config, history)
            status = signal["status"]
            if status != "BLOCKED":
                history.append(signal)
                batch, cash = _submit(market, signal, cash, config)
                orders.extend(batch)
                positions = [o for o in batch if o["entry"]]
                unknown_entry = any(o["status"] == "unresolved" and not o["entry"] for o in batch)

        exposure = None if frozen or unknown_entry else _mark(market, day, positions)
        equity = None if exposure is None else _money(cash + exposure)
        days.append({"date": day, "status": status, "signal": signal,
                     "cash": None if unknown_entry else cash,
                     "exposure": exposure, "equity": equity,
                     "holdings": [o["symbol"] for o in positions]})
    opportunities = [_opportunity(market, order) for order in orders if order["entry"]]
    return {"config": asdict(config), "assumptions": list(ASSUMPTIONS), "days": days,
            "orders": orders, "opportunities": opportunities,
            "metrics": _metrics(days, orders, initial, opportunities)}
