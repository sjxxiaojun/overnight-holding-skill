"""V4.2 exit rules for frozen fills on raw, right-labeled minute bars."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from decimal import Decimal
from math import isfinite
from types import SimpleNamespace
from typing import Mapping

from overnight_v4.data import expected_minutes
from overnight_v4.replay import _fill, _liquid, _money


CONTROL = "legacy_0935_label"
TIMED_EXITS = {
    "open_0930": "09:31",
    CONTROL: "09:35",
    "time_0945": "09:46",
    "time_1000": "10:01",
    "time_1030": "10:31",
    "time_0935": "09:36",
}
CHALLENGERS = (
    "open_0930", "time_0935", "time_0945", "time_1000", "time_1030",
    "fixed_bracket", "trailing_stop", "opening_strength", "sector_breadth",
)
POLICIES = (CONTROL, *CHALLENGERS)
LABELS = tuple(dt.strftime("%H:%M") for dt in expected_minutes("2000-01-04", cutoff="14:30"))
NEXT_LABEL = dict(zip(LABELS, LABELS[1:]))
EXPIRY_OBSERVATION = "10:30"
EXPIRY_EXECUTION = NEXT_LABEL[EXPIRY_OBSERVATION]


@dataclass(frozen=True)
class FrozenEntry:
    entry_day: str
    exit_day: str
    symbol: str
    price: float
    shares: int
    entry_fee: float
    reference: float | None = None

    def __post_init__(self):
        if self.exit_day <= self.entry_day:
            raise ValueError("frozen exit_day must follow entry_day")
        if not _positive(self.price) or type(self.shares) is not int or self.shares <= 0:
            raise ValueError("invalid frozen entry price or shares")
        if not isfinite(self.entry_fee) or self.entry_fee < 0:
            raise ValueError("invalid frozen entry fees")
        if self.reference is not None and not _positive(self.reference):
            raise ValueError("invalid frozen entry reference")

    @property
    def debit(self) -> float:
        return _money(self.price * self.shares + self.entry_fee)


@dataclass(frozen=True)
class MinuteBar:
    label: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float


@dataclass(frozen=True)
class ExitSession:
    day: str
    symbol: str
    bars: Mapping[str, MinuteBar]
    limit_down: float | None
    prev_close: float | None
    corporate_action: bool = False
    tradable: bool | None = True


@dataclass(frozen=True)
class OpeningContext:
    sector_return: float | None
    breadth: float | None


@dataclass(frozen=True)
class ExitCosts:
    commission_rate: float = 0.0003
    min_commission: float = 5.0
    sell_tax_rate: float = 0.0005
    slippage_bps: float = 5.0
    participation: float = 0.05
    transfer_fee_rate: float = 0.0

    def __post_init__(self):
        if not all(isfinite(v) and v >= 0 for v in asdict(self).values()):
            raise ValueError("invalid exit costs")
        if not 0 < self.participation <= 1 or self.slippage_bps >= 10000:
            raise ValueError("invalid participation or slippage")

    def scaled(self, factor: float) -> ExitCosts:
        return ExitCosts(
            self.commission_rate * factor, self.min_commission * factor,
            self.sell_tax_rate * factor, self.slippage_bps * factor,
            self.participation, self.transfer_fee_rate * factor,
        )


@dataclass(frozen=True)
class ExitResult:
    status: str
    reason: str
    strategy: str
    trigger: str | None = None
    observed_at: str | None = None
    first_label: str | None = None
    fill_label: str | None = None
    reference: float | None = None
    price: float | None = None
    notional: float | None = None
    commission: float | None = None
    sell_tax: float | None = None
    transfer_fee: float | None = None
    cash_flow: float | None = None
    net_pnl: float | None = None
    net_return: float | None = None
    entry_stress_charge: float = 0.0
    blocked_attempts: dict[str, int] = field(default_factory=dict)
    fill_bar: MinuteBar | None = None
    observation_bar: MinuteBar | None = None
    observation: dict[str, float] = field(default_factory=dict)
    failure_label: str | None = None


def _positive(value: float | None) -> bool:
    return value is not None and isfinite(value) and value > 0


def _bar_ok(bar: MinuteBar, label: str) -> bool:
    if bar.label != label:
        return False
    if not all(value is not None and isfinite(value) and value >= 0 for value in (bar.volume, bar.amount)):
        return False
    if bar.volume == 0 and bar.amount == 0:
        return True
    return (
        bar.volume > 0 and bar.amount > 0
        and all(_positive(value) for value in (bar.open, bar.high, bar.low, bar.close))
        and bar.low <= bar.open <= bar.high and bar.low <= bar.close <= bar.high
    )


def _condition_order(result, session, context):
    """Choose using only observations by 09:35, when its right-labeled bar ends."""
    label = "09:35"
    if result.strategy == "sector_breadth":
        if (
            context is None or context.sector_return is None or context.breadth is None
            or not isfinite(context.sector_return) or not 0 <= context.breadth <= 1
        ):
            return replace(result, reason="missing_opening_context", failure_label=label)
        hold = context.sector_return > 0 and context.breadth >= 0.55
        evidence = {"sector_return": context.sector_return, "breadth": context.breadth}
        observed_bar = None
    else:
        opening = session.bars.get("09:31")
        observed_bar = session.bars.get(label)
        if not _positive(session.prev_close):
            return replace(result, reason="missing_previous_close", failure_label=label)
        for bar, required_label in ((opening, "09:31"), (observed_bar, label)):
            if bar is None:
                return replace(result, reason="missing_observation_bar", failure_label=required_label)
            if not _bar_ok(bar, required_label) or bar.volume <= 0:
                return replace(result, reason="invalid_observation_bar", failure_label=required_label)
        strength = observed_bar.close / session.prev_close - 1
        hold = observed_bar.close >= session.prev_close * 1.005 and observed_bar.close > opening.open
        evidence = {"opening": opening.open, "previous_close": session.prev_close, "strength": strength}
    return replace(
        result, trigger="opening_hold" if hold else "opening_exit", observed_at=label,
        first_label=TIMED_EXITS["time_1000"] if hold else NEXT_LABEL[label],
        observation_bar=observed_bar, observation=evidence,
    )


def _price_order(result, entry, session):
    entry_price = Decimal(str(entry.price))
    target = _money(entry_price * Decimal("1.025"))
    stop = _money(entry_price * Decimal("0.97"))
    trailing = result.strategy == "trailing_stop"
    watermark = entry.price
    for label in LABELS[:LABELS.index(EXPIRY_OBSERVATION) + 1]:
        bar = session.bars.get(label)
        if bar is None:
            return replace(result, reason="missing_observation_bar", failure_label=label)
        if not _bar_ok(bar, label):
            return replace(result, reason="invalid_observation_bar", failure_label=label)
        if bar.volume <= 0:
            continue
        if trailing:
            trail = _money(Decimal(str(watermark)) * Decimal("0.985"))
            if bar.low <= trail:
                return replace(
                    result, trigger="trailing_stop", observed_at=label, first_label=NEXT_LABEL[label],
                    observation_bar=bar, observation={"watermark": watermark, "stop": trail},
                )
            watermark = max(watermark, bar.high)
        elif bar.low <= stop or bar.high >= target:
            return replace(
                result, trigger="stop" if bar.low <= stop else "target", observed_at=label,
                first_label=NEXT_LABEL[label], observation_bar=bar,
                observation={"stop": stop, "target": target},
            )
    return replace(result, trigger="time_expiry", first_label=EXPIRY_EXECUTION)


def _sell(result, entry, session, costs):
    blocked = Counter()
    for label in LABELS[LABELS.index(result.first_label):]:
        bar = session.bars.get(label)
        if bar is None or not _bar_ok(bar, label):
            reason = "missing_execution_bar" if bar is None else "invalid_execution_bar"
            return replace(result, reason=reason, failure_label=label, blocked_attempts=dict(blocked))
        if bar.volume <= 0:
            blocked["no_trades"] += 1
            continue
        if bar.open <= session.limit_down:
            blocked["limit_down"] += 1
            continue
        if not _liquid(bar, entry.shares, costs):
            blocked["insufficient_exit_volume"] += 1
            continue
        evidence = SimpleNamespace(
            timestamp=datetime.fromisoformat(f"{session.day}T{label}:00"),
            high=bar.high, low=bar.low,
        )
        fill = _fill(evidence, bar.open, entry.shares, costs, buy=False)
        if fill["price"] <= session.limit_down:
            blocked["slipped_limit_down"] += 1
            continue
        transfer = _money(Decimal(str(fill["notional"])) * Decimal(str(costs.transfer_fee_rate)))
        cash_flow = _money(fill["cash_flow"] - transfer)
        pnl = _money(cash_flow - entry.debit - result.entry_stress_charge)
        return replace(
            result, status="closed", reason=result.trigger, fill_label=label, fill_bar=bar,
            blocked_attempts=dict(blocked), reference=fill["reference"], price=fill["price"],
            notional=fill["notional"], commission=fill["commission"], sell_tax=fill["sell_tax"],
            transfer_fee=transfer, cash_flow=cash_flow, net_pnl=pnl, net_return=pnl / entry.debit,
        )
    return replace(result, reason="unfilled_by_cutoff", blocked_attempts=dict(blocked))


def simulate_exit(
    entry: FrozenEntry,
    session: ExitSession,
    strategy: str,
    cfg: ExitCosts = ExitCosts(),
    context: OpeningContext | None = None,
    *,
    entry_stress_charge: float = 0.0,
) -> ExitResult:
    """Run one policy without changing the frozen entry or reading other sessions."""
    if strategy not in POLICIES:
        raise ValueError(f"unknown exit strategy: {strategy}")
    if entry.symbol != session.symbol:
        raise ValueError("entry and exit symbol mismatch")
    if not isfinite(entry_stress_charge) or entry_stress_charge < 0:
        raise ValueError("invalid entry stress charge")
    result = ExitResult("unresolved", "", strategy, entry_stress_charge=entry_stress_charge)
    if session.day < entry.exit_day:
        return replace(result, reason="t_plus_one")
    if session.corporate_action:
        return replace(result, reason="corporate_action")
    if session.tradable is None:
        return replace(result, reason="missing_exit_status")
    if not session.tradable:
        return replace(result, reason="untradable_exit")
    if not _positive(session.limit_down):
        return replace(result, reason="missing_exit_limit")
    if session.day > entry.exit_day:
        order = replace(result, trigger="carry_exit", first_label=TIMED_EXITS["open_0930"])
    elif strategy in TIMED_EXITS:
        order = replace(result, trigger="time", first_label=TIMED_EXITS[strategy])
    elif strategy in ("fixed_bracket", "trailing_stop"):
        order = _price_order(result, entry, session)
    else:
        order = _condition_order(result, session, context)
    if order.first_label is None:
        return order
    return _sell(order, entry, session, cfg)
