"""Deterministic 14:30 A-share research signal. No execution or persistent state."""

from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from decimal import Decimal, ROUND_HALF_UP
from hashlib import sha256
import json
import math
from statistics import fmean
from typing import Iterable

from . import __version__
from .data import DataError, MarketData

CUTOFF = "14:30"
LOOKBACK = 20
STRATEGY_VERSION = f"overnight-v{__version__}"


def digest(value) -> str:
    payload = json.dumps(value, sort_keys=True, ensure_ascii=False,
                         separators=(",", ":"), allow_nan=False)
    return sha256(payload.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class StrategyConfig:
    """Monetary thresholds in yuan, percentages as fractions of one."""

    min_turnover: float = 250_000_000.0
    max_dist_ma10: float = 0.055
    max_amplitude: float = 0.095
    min_drop_5d: float = -0.12
    min_change: float = -0.03
    max_change: float = 0.065
    min_rs5: float = 0.005
    breaker_ret3: float = -0.005
    sector_lead: float = -0.015
    sector_floor: float = -0.030
    min_score: int = 50
    max_picks: int = 5
    leader_cap: int = 2
    other_cap: int = 1
    weight: float = 0.08
    min_coverage: float = 1.0

    def __post_init__(self):
        for key, value in asdict(self).items():
            if key in {"min_score", "max_picks", "leader_cap", "other_cap"}:
                if type(value) is not int or value < (0 if key == "min_score" else 1):
                    raise ValueError(f"invalid integer threshold: {key}")
            elif type(value) not in (float, int) or not math.isfinite(value):
                raise ValueError(f"invalid numeric threshold: {key}")
            else:
                object.__setattr__(self, key, float(value))
        if min(self.min_turnover, self.max_dist_ma10, self.max_amplitude) < 0:
            raise ValueError("turnover, distance and amplitude cannot be negative")
        if self.min_change > self.max_change or self.sector_floor > self.sector_lead:
            raise ValueError("inverted strategy thresholds")
        if not (0 < self.min_coverage <= 1 and 0 < self.weight * self.max_picks <= 1):
            raise ValueError("invalid coverage or total allocation")

    @property
    def config_hash(self) -> str:
        return digest({"strategy_version": STRATEGY_VERSION, "cutoff": CUTOFF,
                       "lookback": LOOKBACK, "params": asdict(self)})


def _price(quote: float, factor: str) -> float:
    return float((Decimal(str(quote)) * Decimal(factor)).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP))


def _change(now, previous):
    # Round away binary noise at inclusive filter thresholds.
    return round(float(now) / float(previous) - 1, 12)


def _indicators(snapshot, symbol):
    today = snapshot.today[symbol]
    closes = snapshot.daily[symbol]["close"].astype(float).tolist()
    closes.append(float(today["close"]))
    return {
        "signal_price": closes[-1],
        "change_rate": _change(closes[-1], closes[-2]),
        "ret3": _change(closes[-1], closes[-4]),
        "ret5": _change(closes[-1], closes[-6]),
        "ma5": fmean(closes[-5:]),
        "ma10": fmean(closes[-10:]),
        "ma20": fmean(closes[-20:]),
    }


def _candidate(snapshot, symbol, indicators, index_ret, sector_rs, leaders, penalty, cfg):
    """Return a scored candidate or the first disqualifying rule."""
    master = snapshot.master.loc[symbol]
    sector = master["sector"]
    if sector_rs[sector] < cfg.sector_floor:
        return None, "sector_floor"
    today = snapshot.today[symbol]
    daily = snapshot.daily[symbol]
    last = indicators["signal_price"]
    low = float(today["low"])
    turnover = float(today["amount"])
    amplitude = round((float(today["high"]) - low) / float(daily["close"].iloc[-1]), 12)
    rs5 = round(indicators["ret5"] - index_ret, 12)
    dist = _change(last, indicators["ma10"])
    checks = (
        (turnover < cfg.min_turnover, "min_turnover"),
        (not cfg.min_change <= indicators["change_rate"] <= cfg.max_change, "change_rate"),
        (amplitude > cfg.max_amplitude, "max_amplitude"),
        (abs(dist) > cfg.max_dist_ma10, "max_dist_ma10"),
        (indicators["ret5"] < cfg.min_drop_5d, "min_drop_5d"),
        (rs5 < cfg.min_rs5, "min_rs5"),
        (last < indicators["ma5"], "below_ma5"),
        (low < float(daily["low"].iloc[-1]), "lower_low"),
    )
    for failed, reason in checks:
        if failed:
            return None, reason
    streak = 0
    lows = daily["low"].tail(3).astype(float).tolist() + [low]
    for i in range(1, 4):
        if lows[-i] < lows[-i-1]:
            break
        streak += 1
    # Cumulative 14:30 amount divided by five *completed* sessions' mean.
    mean_turnover = fmean(daily["amount"].tail(5))
    if not math.isfinite(mean_turnover) or mean_turnover <= 0:
        return None, "invalid_turnover_history"
    ratio = turnover / mean_turnover
    bullish = indicators["ma5"] >= indicators["ma10"] > indicators["ma20"]
    points = {
        "sector": 30 if sector in leaders[:2] else 15 if sector in leaders else 0,
        "rs5": 30 if rs5 >= 0.06 else 20 if rs5 >= 0.03 else 10 if rs5 >= 0.01 else 0,
        "higher_low": 25 if streak >= 2 else 10,
        "amount": 15 if 1.1 <= ratio <= 2.5 else 10 if 0.9 <= ratio < 1.1 else 0,
        "trend": 15 if bullish else 0,
    }
    score = sum(points.values()) - penalty
    if score < cfg.min_score:
        return None, "min_score"
    return {
        "symbol": symbol, "name": master["name"], "sector": sector,
        **indicators, "rs5": rs5, "hl_streak": streak, "amplitude": amplitude,
        "turnover": turnover, "amount_ratio": ratio, "dist_ma10": dist,
        "points": points, "score": score, "cooling_penalty": penalty,
        "trigger_low": _price(last, "0.99"), "trigger_high": _price(last, "1.005"),
        "weight": cfg.weight,
    }, None


def select(dataset: MarketData, day: str, config: StrategyConfig = StrategyConfig(),
           history: Iterable[dict] = ()) -> dict:
    """Scan one session. History contains prior signals in this experiment only."""
    result = {
        "date": day, "strategy_version": STRATEGY_VERSION, "config": asdict(config),
        "config_hash": config.config_hash, "picks": [],
    }
    try:
        snap = dataset.snapshot(day, cutoff=CUTOFF, lookback=LOOKBACK,
                                min_coverage=config.min_coverage)
    except DataError as exc:
        return {**result, "status": "BLOCKED", "reason": str(exc)}

    # Only exact exchange sessions count. Never stretch T-2 across an unobserved day.
    recent = {}
    for signal in history:
        prior_day = signal["date"]
        if prior_day in snap.prior_sessions[-2:] and signal["status"] == "SIGNAL":
            recent[prior_day] = sorted(pick["symbol"] for pick in signal["picks"])
    penalties = {}
    for prior_day, penalty in zip(snap.prior_sessions[-2:], (10, 20)):
        penalties.update(dict.fromkeys(recent.get(prior_day, []), penalty))

    idx = _indicators(snap, snap.benchmark)
    result.update(
        asof=snap.asof.isoformat(), coverage=snap.coverage,
        provenance={**snap.provenance, "snapshot_hash": snap.input_hash},
        input_hash=digest({"snapshot": snap.input_hash, "cooling_history": recent}),
        cooling_history=recent, benchmark=idx, excluded=dict(snap.excluded),
    )
    if idx["signal_price"] < min(idx["ma5"], idx["ma10"]) and idx["ret3"] < config.breaker_ret3:
        return {**result, "status": "RISK_OFF", "reason": "benchmark_below_ma5_ma10_and_ret3"}

    stocks = {s: _indicators(snap, s) for s in sorted(snap.today) if s != snap.benchmark}
    sectors = defaultdict(list)
    for symbol, metrics in stocks.items():
        sectors[snap.master.at[symbol, "sector"]].append(metrics["ret5"])
    strength = {k: round(fmean(v) - idx["ret5"], 12) for k, v in sectors.items()}
    ranking = sorted(strength, key=lambda k: (-strength[k], k))
    leaders = [k for k in ranking[:3] if strength[k] > config.sector_lead]
    result.update(sector_rs=strength, leaders=leaders)

    candidates = []
    for symbol, metrics in stocks.items():
        candidate, reason = _candidate(snap, symbol, metrics, idx["ret5"], strength,
                                       leaders, penalties.get(symbol, 0), config)
        if reason:
            result["excluded"][symbol] = reason
        else:
            candidates.append(candidate)

    counts = Counter()
    for pick in sorted(candidates, key=lambda x: (-x["score"], -x["rs5"], x["symbol"])):
        sector = pick["sector"]
        cap = config.leader_cap if sector in leaders else config.other_cap
        if counts[sector] >= cap:
            result["excluded"][pick["symbol"]] = "sector_cap"
        elif len(result["picks"]) >= config.max_picks:
            result["excluded"][pick["symbol"]] = "max_picks"
        else:
            result["picks"].append(pick)
            counts[sector] += 1
    result["status"] = "SIGNAL" if result["picks"] else "NO_SETUP"
    return result
