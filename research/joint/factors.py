"""Frozen V4.1 ranking rules and standalone 14:29 factor definitions."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from hashlib import sha256
from math import isfinite
import re

from overnight_v4.strategy import StrategyConfig, _price, digest

VERSION = "overnight-v4.1-joint-factors-1"
CONFIG = StrategyConfig(min_coverage=0.90)
POINTS = ("sector", "rs5", "higher_low", "amount", "trend")
NEUTRAL_SALT = "v41-neutral-1"
CHALLENGER = {
    "flow": 5.0, "vwap": 5.0, "relative_strength": 5.0, "crowding": -5.0,
}
# Pooled periods are reported alongside individual calendar years.
PERIODS = {
    "development_2020_22": ("2020-01-01", "2022-12-31"),
    "historical_validation_2023_24": ("2023-01-01", "2024-12-31"),
    "exposed_2025_26": ("2025-01-01", "2026-08-06"),
    **{str(year): (f"{year}-01-01", f"{year}-12-31") for year in range(2020, 2027)},
}


@dataclass(frozen=True)
class VariantSpec:
    name: str
    remove_points: str | None = None
    cooling: bool = True
    risk_breaker: bool = True
    ranking: str = "v4"


VARIANTS = (
    VariantSpec("baseline_v4"),
    VariantSpec("no_sector_scoring", remove_points="sector"),
    VariantSpec("no_relative_strength", remove_points="rs5"),
    VariantSpec("no_rising_lows", remove_points="higher_low"),
    VariantSpec("no_amount", remove_points="amount"),
    VariantSpec("no_trend", remove_points="trend"),
    VariantSpec("no_cooling", cooling=False),
    VariantSpec("no_risk_breaker", risk_breaker=False),
    VariantSpec("alt_flow_vwap_rs_crowding", ranking="flow"),
    VariantSpec("neutral_matched", ranking="neutral"),
)
VARIANT_BY_NAME = {variant.name: variant for variant in VARIANTS}


@dataclass(frozen=True)
class Factor:
    name: str
    family: str
    expression: str
    hypothesis: str


# Positive orientation is frozen in advance. Hypotheses can fail in either direction.
PRIMITIVES = [
    Factor("momentum_1d", "momentum", "change_rate", "Continuation relative to prior close"),
    Factor("momentum_3d", "momentum", "ret3", "Short swing continuation"),
    Factor("momentum_5d", "momentum", "ret5", "Weekly swing continuation"),
    Factor("benchmark_rs_1d", "relative_strength", "change_rate - benchmark_change_rate",
           "Excess over the benchmark since prior close"),
    Factor("benchmark_rs_3d", "relative_strength", "ret3 - benchmark_ret3",
           "Excess over the benchmark over three sessions"),
    Factor("benchmark_rs_5d", "relative_strength", "rs5", "Excess over the benchmark over five sessions"),
    Factor("sector_rs_1d", "relative_strength", "change_rate - sector_change_rate",
           "Continuation above peer returns since prior close"),
    Factor("sector_rs_5d", "relative_strength", "ret5 - sector_ret5", "Weekly continuation above peers"),
    Factor("ma5_distance", "trend", "signal_price / nullif(ma5, 0) - 1", "Support above the short average"),
    Factor("ma10_distance", "trend", "dist_ma10", "Continuation above the medium average"),
    Factor("ma20_distance", "trend", "signal_price / nullif(ma20, 0) - 1", "Continuation above the month average"),
    Factor("ma5_ma20_slope", "trend", "ma5 / nullif(ma20, 0) - 1", "Fast and slow trend separation"),
    Factor("low_vs_yesterday", "support", "low / nullif(prev_low, 0) - 1", "Higher intraday floor"),
    Factor("higher_low_streak", "support", "hl_streak", "Persistence of higher lows"),
    Factor("intraday_close_location", "support", "(signal_price - low) / nullif(high - low, 0)",
           "Price holds near the intraday high"),
    Factor("intraday_vwap_distance", "support", "vwap_distance", "Acceptance above the volume-weighted price"),
    Factor("log_turnover", "liquidity", "ln(nullif(turnover, 0))", "Larger observed trading capacity"),
    Factor("daily_relative_amount", "liquidity", "amount_ratio", "Unusually active trading versus completed days"),
    Factor("low_intraday_amplitude", "anti_crowding", "-amplitude", "Smaller intraday excursions"),
    Factor("low_daily_volatility", "anti_crowding", "-daily_volatility_20d", "Calmer preceding sessions"),
]

for window in (5, 15, 30):
    suffix = f"{window}m"
    momentum = f"momentum_{suffix}"
    amount = f"amount_{suffix}"
    signed_amount = f"signed_amount_{suffix}"
    relative_amount = f"relative_amount_{suffix}"
    price_range = f"range_{suffix}"
    volatility = f"volatility_{suffix}"
    signed_fraction = f"{signed_amount} / nullif({amount}, 0)"
    PRIMITIVES += [
        Factor(f"late_momentum_{suffix}", "late_momentum", momentum, "Trailing price continuation"),
        Factor(f"late_log_amount_{suffix}", "late_liquidity", f"ln(nullif({amount}, 0))",
               "High trailing turnover"),
        Factor(f"late_turnover_share_{suffix}", "late_liquidity", f"{amount} / nullif(turnover, 0)",
               "Late turnover increases as a share of the session"),
        Factor(f"late_relative_amount_{suffix}", "late_liquidity", relative_amount,
               "Unusual turnover versus the same clock window historically"),
        Factor(f"late_signed_amount_{suffix}", "late_flow", signed_amount, "Net up-bar turnover in yuan"),
        Factor(f"late_signed_fraction_{suffix}", "late_flow", signed_fraction,
               "Share of up-bar turnover net of down-bar turnover"),
        Factor(f"late_flow_x_activity_{suffix}", "late_flow", f"({signed_fraction}) * {relative_amount}",
               "Directional turnover accompanied by abnormal participation"),
        Factor(f"late_low_range_{suffix}", "anti_crowding", f"-{price_range}", "Smaller trailing range"),
        Factor(f"late_low_volatility_{suffix}", "anti_crowding", f"-{volatility}",
               "Less noisy trailing price changes"),
        Factor(f"late_momentum_per_vol_{suffix}", "late_momentum",
               f"{momentum} / nullif({volatility}, 0)", "Continuation per unit of trailing volatility"),
    ]
PRIMITIVES = tuple(PRIMITIVES)
FACTORS = PRIMITIVES + tuple(
    Factor(
        "sector_neutral__" + factor.name, factor.family,
        f"case when count({factor.name}) over peers >= 5 "
        f"then {factor.name} - avg({factor.name}) over peers end",
        f"{factor.hypothesis}, after demeaning within the contemporaneous sector",
    )
    for factor in PRIMITIVES
)


def identifier(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Invalid relation identifier: {name!r}")
    return '"' + name + '"'


def build_factor_panel(con, source="joint_panel", output="joint_factors"):
    """Build V4 score inputs using the PIT panel only. No forward label is read."""
    source, output = identifier(source), identifier(output)
    cfg = CONFIG
    con.execute(f"""
        create or replace temp table {output} as
        with sector_returns as (
            select day, sector, round(avg(ret5) - max(benchmark_ret5), 12) as v4_sector_rs
            from {source}
            where eligible
            group by day, sector
        ),
        sector_rank as (
            select *, row_number() over (
                partition by day order by v4_sector_rs desc nulls last, sector
            ) as v4_sector_rank
            from sector_returns
        )
        select s.*, r.v4_sector_rs, r.v4_sector_rank,
            coalesce(r.v4_sector_rank <= 3 and r.v4_sector_rs > {cfg.sector_lead}, false)
                as v4_sector_leader,
            case when r.v4_sector_rs <= {cfg.sector_lead} then 0
                 when r.v4_sector_rank <= 2 then 30
                 when r.v4_sector_rank = 3 then 15 else 0 end as v4_points_sector,
            case when rs5 >= .06 then 30 when rs5 >= .03 then 20
                 when rs5 >= .01 then 10 else 0 end as v4_points_rs5,
            case when hl_streak >= 2 then 25 else 10 end as v4_points_higher_low,
            case when amount_ratio between 1.1 and 2.5 then 15
                 when amount_ratio >= .9 and amount_ratio < 1.1 then 10
                 else 0 end as v4_points_amount,
            case when ma5 >= ma10 and ma10 > ma20 then 15 else 0 end as v4_points_trend
        from {source} s
        left join sector_rank r using (day, sector)
    """)
    return output


def _exclusion(row):
    cfg = CONFIG
    if not row["eligible"]:
        return "ineligible_snapshot"
    if row["v4_sector_rs"] is None:
        return "missing_sector_strength"
    if row["v4_sector_rs"] < cfg.sector_floor:
        return "sector_floor"
    if row["turnover"] < cfg.min_turnover:
        return "min_turnover"
    if not cfg.min_change <= row["change_rate"] <= cfg.max_change:
        return "change_rate"
    if row["amplitude"] > cfg.max_amplitude:
        return "max_amplitude"
    if abs(row["dist_ma10"]) > cfg.max_dist_ma10:
        return "max_dist_ma10"
    if row["ret5"] < cfg.min_drop_5d:
        return "min_drop_5d"
    if row["rs5"] < cfg.min_rs5:
        return "min_rs5"
    if row["signal_price"] < row["ma5"]:
        return "below_ma5"
    if row["low"] < row["prev_low"]:
        return "lower_low"
    if not _finite(row["amount_ratio"]) or row["amount_ratio"] <= 0:
        return "invalid_turnover_history"
    return None


def _finite(value):
    return value is not None and isfinite(value)


def _challenger_score(row, score):
    # Each correction is bounded to a fixed scale established before evaluation.
    # Missing trailing inputs contribute zero; no other stock is used to fill them.
    late_amount = row["amount_15m"]
    flow = row["signed_amount_15m"] / late_amount if (
        _finite(late_amount) and late_amount > 0 and _finite(row["signed_amount_15m"])
    ) else 0.0
    flow = max(-1.0, min(flow, 1.0))
    vwap = row["vwap_distance"]
    vwap = max(-1.0, min(vwap / 0.01, 1.0)) if _finite(vwap) else 0.0
    rs = max(0.0, min(row["rs5"] / 0.06, 1.0))
    activity = row["relative_amount_15m"]
    crowding = max(0.0, min((activity - 1.0) / 1.5, 1.0)) if _finite(activity) else 0.0
    return round(
        score + CHALLENGER["flow"] * flow + CHALLENGER["vwap"] * vwap
        + CHALLENGER["relative_strength"] * rs + CHALLENGER["crowding"] * crowding, 12
    )


def select_day(rows, variant: VariantSpec | str, cooling=None, *, max_picks=None):
    """Rank one session of PIT rows. Cooling maps symbols to exact T−1/T−2 penalties."""
    cfg = CONFIG
    if isinstance(variant, str):
        variant = VARIANT_BY_NAME[variant]
    max_picks = cfg.max_picks if max_picks is None else max_picks
    if not 1 <= max_picks <= cfg.max_picks:
        raise ValueError("max_picks outside the frozen V4 cap")
    rows = list(rows)
    result = {"status": "BLOCKED", "picks": [], "excluded": {}}
    if not rows:
        return {**result, "reason": "absent_snapshot"}
    first = rows[0]
    if not first["benchmark_valid"]:
        return {**result, "reason": "missing_benchmark"}
    if not _finite(first["source_coverage"]) or first["source_coverage"] < cfg.min_coverage:
        return {**result, "reason": "below_coverage_floor"}
    if variant.risk_breaker and first["benchmark_signal_price"] < min(
        first["benchmark_ma5"], first["benchmark_ma10"]
    ) and first["benchmark_ret3"] < cfg.breaker_ret3:
        return {**result, "status": "RISK_OFF", "reason": "benchmark_below_ma5_ma10_and_ret3"}

    candidates = []
    penalties = (cooling or {}) if variant.cooling else {}
    for row in rows:
        symbol = row["symbol"]
        reason = _exclusion(row)
        if reason:
            result["excluded"][symbol] = reason
            continue
        points = {component: row[f"v4_points_{component}"] for component in POINTS}
        if variant.remove_points:
            points[variant.remove_points] = 0
        penalty = penalties.get(symbol, 0)
        score = sum(points.values()) - penalty
        if score < cfg.min_score:
            result["excluded"][symbol] = "min_score"
            continue
        selection_score = _challenger_score(row, score) if variant.ranking == "flow" else score
        price = row["signal_price"]
        cap = cfg.leader_cap if row["v4_sector_leader"] else cfg.other_cap
        pick = {
            **{key: row[key] for key in (
                "symbol", "name", "sector", "signal_price", "change_rate", "ret3", "ret5",
                "ma5", "ma10", "ma20", "rs5", "hl_streak", "amplitude", "turnover",
                "amount_ratio", "dist_ma10",
            )},
            "points": points, "score": score, "selection_score": selection_score,
            "cooling_penalty": penalty, "trigger_low": _price(price, "0.99"),
            "trigger_high": _price(price, "1.005"), "weight": cfg.weight,
        }
        if variant.ranking == "neutral":
            token = f"{first['day']}|{symbol}|{NEUTRAL_SALT}".encode("ascii")
            order = (sha256(token).hexdigest(), symbol)
        else:
            order = (-selection_score, -row["rs5"], symbol)
        candidates.append((order, cap, pick))

    counts = Counter()
    for _, cap, pick in sorted(candidates, key=lambda candidate: candidate[0]):
        sector, symbol = pick["sector"], pick["symbol"]
        if counts[sector] >= cap:
            result["excluded"][symbol] = "sector_cap"
        elif len(result["picks"]) >= max_picks:
            result["excluded"][symbol] = "max_picks"
        else:
            result["picks"].append(pick)
            counts[sector] += 1
    result["status"] = "SIGNAL" if result["picks"] else "NO_SETUP"
    return result


def definition():
    """Machine-readable preregistration. Record with every result."""
    definitions = {
        "version": VERSION,
        "v4_score_components": list(POINTS),
        "v4_config": asdict(CONFIG),
        "variants": [asdict(variant) for variant in VARIANTS],
        "challenger_score": CHALLENGER,
        "challenger_thresholds": {
            "vwap_clip_fraction": 0.01, "rs5_clip_fraction": 0.06,
            "relative_amount_start": 1.0, "relative_amount_clip_width": 1.5,
        },
        "neutral_salt": NEUTRAL_SALT,
        "periods": PERIODS,
        "factors": [asdict(factor) for factor in FACTORS],
        "diagnostics": {
            "signal_last_bar_end": "14:29",
            "entry_bar_end": "14:36", "next_session_exit_bar_end": "09:35",
            "min_symbols": 20, "quintile_fraction": 0.2,
            "min_sector_peers": 5, "nw_lag_sessions": 5,
            "min_inference_sessions": 30, "two_sided": True,
            "net_label_initial_notional_cny": 8000.0,
            "net_label_minimum_commission_cny": 5.0,
            "net_label_commission_rate": 0.0003,
            "net_label_slippage_bps_per_side": 5.0,
            "net_label_sell_tax_pre_2023_08_28": 0.001,
            "net_label_sell_tax_from_2023_08_28": 0.0005,
            "correction": "Holm per period across all factor × metric hypotheses",
        },
    }
    return {**definitions, "definition_sha256": digest(definitions)}
