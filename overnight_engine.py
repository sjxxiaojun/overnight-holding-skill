#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
overnight_engine.py
隔夜持股 (Overnight Holding) 核心引擎 [V4 全A股事件驱动双轨狙击版]

审计实证架构（严格对齐 exp_audit_portfolio.py 与 exp_v4_no_kc_validation.py）：
1. 【全A股动态扫描与零硬编码】：
   完全移除旧版 124 只硬编码股票池与 baostock 依赖，通过 v4_data.py 动态获取全市场 A 股
   行情与前复权 K 线，基于全A有效样本（剔除 ST/退市/北交所）计算真实市场宽度。
2. 【账户权限硬隔离】：
   默认 `allow_kc=False`（严禁科创板 68* 与北交所 8*/4*/92*）、`allow_cyb=True`（主板 60*/00* + 创业板 30*），
   支持 `--allow-kc`、`--no-cyb` 灵活切换。
3. 【事件驱动双轨模型（P3c_FS_NoKC / P1d_FS_NoKC）】：
   - Track A 进攻轨（冰点狙击）：
     * C1 冰点抗跌狙击：`adv_ratio < 0.20` -> 筛选抗跌收高位标的（`ret1 > -1.5%`, `close_pos >= 0.55`，按 `ret1` 降序）。
     * C2 连跌三日超跌承接：`median_ret_3d < -3.0%` -> 筛选3日深跌且日内有承接标的
       （`amount >= 2亿`, `ret3 <= -5%`, `ret1 <= -1.5%`, `close_pos >= 0.35`，按 `ret3` 升序）。
     * 双轨融合规则：若 C1 与 C2 同日触发，取最多 3 只 C1 + 最多 2 只 C2（去重，上限 5 只）；若仅单轨触发，取该轨最多 5 只。
   - Track B 防守轨（情绪修复/尾盘高收低波主板轮动 — C3）：
     * 当 Track A 未产出标的时检测：(`prev_adv_ratio < 0.30 and adv_ratio > 0.50`) OR (`mean_close_pos > 0.65`)。
     * 仅在主板 10cm（60*/00*，严禁 20cm）中筛选 `amount >= 2亿`、`-3% <= ret1 <= +4%`、`std_20 > 0`，按 `std_20` 升序取前 5 只。
   - 空仓防守（CASH）：
     * 非事件震荡日（Track A 与 Track B 均未触发）强制空仓，留存现金或尾盘做 1 天期国债逆回购。
4. 【固定 5 槽位仓位管理与 T+1 14:50 收盘卖出口径】：
   - 默认半仓风控模式（总仓上限 50%，单票固定 10%）；`--full-pos` 为满仓进攻模式（总仓上限 100%，单票固定 20%）。
   - 严禁将空缺槽位集中加仓到少数标的上（若仅选出 k < 5 只，未用槽位保留为现金）。
   - 统一退出纪律：T+1 日 14:50 尾盘收盘卖出（close_sell），取消旧版 +2.5%/-3% 盘中窄止盈止损，禁止早盘竞价恐慌杀跌；
     仅标注 -7% 极端黑天鹅防线供突发重大利空人工熔断参考。
5. 【诚实净收益核验】：
   - 废除旧版 `次日最高价 >= +2%` 虚高口径，改用扣除 0.15% 双边交易成本后的真实 T+1 收盘净收益
     `(next_close - buy_price) / buy_price - 0.0015` 及组合真实净贡献 `sum(net_ret * slot_weight)`。
"""

from __future__ import annotations

import argparse
import functools
import json
import math
import os
import sys
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

# Ensure local directory is importable regardless of cwd
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

import v4_data

# Force unbuffered printing
print = functools.partial(print, flush=True)

STATE_FILE = os.path.join(BASE_DIR, "state.json")

# =============================================================================
# Audited V4 Strategy Constants (DO NOT re-tune on OOS)
# =============================================================================
ROUND_TRIP_COST = 0.0015  # 0.15% (印花税 + 双边佣金 + 滑点)
MAX_SLOTS = 5
BLACK_SWAN_GUARD_PCT = -0.07

DEFAULT_V4_PARAMS: Dict[str, Any] = {
    "strategy_version": "v4_dual_track_fs",
    "cost_rate": ROUND_TRIP_COST,
    "max_slots": MAX_SLOTS,
    "min_amount_base": 1.5e8,
    "min_price": 2.0,
    # Track A - C1 (Extreme Freeze Resilient)
    "c1_adv_ratio_th": 0.20,
    "c1_ret1_min": -0.015,
    "c1_close_pos_min": 0.55,
    "c1_fusion_slots": 3,
    # Track A - C2 (3-Day Drop Oversold Rebound)
    "c2_median_ret_3d_th": -0.030,
    "c2_ret3_max": -0.05,
    "c2_ret1_max": -0.015,
    "c2_close_pos_min": 0.35,
    "c2_min_amount": 2.0e8,
    # Track B - C3 (Recovery / Late-Bid Low-Vol Mainboard Defense)
    "c3_prev_adv_th": 0.30,
    "c3_now_adv_th": 0.50,
    "c3_mean_close_pos_th": 0.65,
    "c3_min_amount": 2.0e8,
    "c3_ret1_min": -0.03,
    "c3_ret1_max": 0.04,
}


# =============================================================================
# Formatting & Numeric Helpers
# =============================================================================
def _is_fin(val: Any) -> bool:
    return val is not None and isinstance(val, (int, float, np.floating, np.integer)) and math.isfinite(float(val))


def _fmt_pct(val: Optional[float], signed: bool = True, digits: int = 2) -> str:
    if not _is_fin(val):
        return "N/A"
    v = float(val) * 100.0
    return f"{v:+.{digits}f}%" if signed else f"{v:.{digits}f}%"


def _fmt_num(val: Optional[float], digits: int = 2) -> str:
    if not _is_fin(val):
        return "N/A"
    return f"{float(val):.{digits}f}"


def _board_cn(board: str) -> str:
    return {
        "mainboard": "主板10cm",
        "cyb": "创业板20cm",
        "kc": "科创板20cm",
        "bse": "北交所",
    }.get(board, board)


def _parse_slot_weight(pick: Dict[str, Any], default_weight: float = 0.10) -> float:
    """Backward-compatible slot weight parser for both V4 numeric and legacy V3 string ('8%')."""
    sw = pick.get("slot_weight")
    if _is_fin(sw) and float(sw) > 0:
        return float(sw)
    pos = pick.get("position")
    if isinstance(pos, str) and pos.strip().endswith("%"):
        try:
            v = float(pos.strip()[:-1]) / 100.0
            if v > 0:
                return v
        except ValueError:
            pass
    return default_weight


# =============================================================================
# State Persistence (Backward Compatible with Legacy V3 state.json)
# =============================================================================
def load_state() -> Dict[str, Any]:
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                data.setdefault("history", {})
                return data
        except Exception as e:
            print(f"⚠️ 读取 state.json 失败 ({e})，将初始化默认 V4 状态。")
    return {
        "schema_version": "v4.0",
        "params": dict(DEFAULT_V4_PARAMS),
        "history": {},
    }


def save_state(state: Dict[str, Any]) -> None:
    tmp_path = f"{STATE_FILE}.tmp.{os.getpid()}"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2, ensure_ascii=False)
        os.replace(tmp_path, STATE_FILE)
        print("💾 状态与历史记录已原子化持久化至 state.json")
    except Exception as e:
        print(f"❌ 状态保存失败: {e}")
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass


# =============================================================================
# 1. Honest Next-Day Verification (T+1 Close-Sell Net Return after 0.15% Cost)
# =============================================================================
def verify_previous(
    state: Dict[str, Any],
    target_date: str,
    live_snap_map: Optional[Dict[str, Dict[str, Any]]] = None,
    dry_run: bool = False,
) -> Optional[Dict[str, Any]]:
    """
    Verify the most recent prior recorded signal (< target_date) using realistic
    T+1 close-sell net return after 0.15% round-trip cost AND actual portfolio contribution.
    Fully backward-compatible with legacy V3 history entries.
    """
    history = state.get("history", {})
    past_dates = sorted(d for d in history.keys() if d < target_date)
    if not past_dates:
        print("📌 [1/3] 昨日信号核验：暂无前置历史交易日记录需要核验。\n")
        return None

    last_date = past_dates[-1]
    last_entry = history.get(last_date) or {}
    last_picks = last_entry.get("picks") or []
    last_mode = last_entry.get("mode_label") or (
        "大盘熔断空仓(V3)" if last_entry.get("circuit_breaker_triggered") else "历史记录"
    )

    if not last_picks:
        print(
            f"📌 [1/3] 昨日信号核验：上一记录日 ({last_date}) 为【空仓防守】({last_mode})，"
            f"真实组合净收益 0.00%（零敞口避险）。\n"
        )
        return {"date": last_date, "empty": True, "portfolio_net_ret": 0.0}

    exit_date = v4_data.get_next_trading_date(last_date, 1)
    if not exit_date or exit_date > target_date:
        print(
            f"📌 [1/3] 昨日信号核验：上一记录日 ({last_date}) 的 T+1 卖出交易日尚未到来，"
            f"暂不核验。\n"
        )
        return None

    # If already verified under V4 realistic close-sell schema for this exit_date, print stored summary
    if (
        last_entry.get("verification_version") == "v4_close_sell_net"
        and last_entry.get("verified_on") == exit_date
        and isinstance(last_entry.get("verification_details"), list)
    ):
        details = last_entry["verification_details"]
        port_ret = float(last_entry.get("portfolio_net_ret", 0.0))
        wr = float(last_entry.get("win_rate_net", 0.0))
        dep_w = float(last_entry.get("deployed_weight", 0.0))
        print(
            f"📌 [1/3] 昨日信号真实净收益核验（已核验 | 买入日 {last_date} -> T+1收盘卖出日 {exit_date} | 已扣 0.15% 成本）"
        )
        for row in details:
            print(
                f"  - {row['name']} ({row['symkey']}): "
                f"买价 {row['buy_price']:.2f} -> 次日收盘 {row['next_close']:.2f} | "
                f"毛收益 {_fmt_pct(row['gross_ret'])} | 净收益 {_fmt_pct(row['net_ret'])} | "
                f"仓位 {row['slot_weight']*100:.0f}% -> 组合贡献 {_fmt_pct(row['contrib'])}"
            )
        print(
            f"  ▶ 汇总：已核验 {len(details)} 只 | 真实净盈利胜率 {wr*100:.1f}% | "
            f"实投仓位 {dep_w*100:.0f}% | 组合真实净贡献 {_fmt_pct(port_ret)}\n"
        )
        return last_entry

    print(
        f"📌 [1/3] 昨日信号真实净收益核验（买入日 {last_date} -> T+1收盘卖出日 {exit_date} | 口径: close_sell 扣 0.15% 双边成本）"
    )
    if last_entry.get("engine_version") != "v4":
        print(f"  ℹ️ 注：上一记录日 ({last_date}) 为旧版 V3 遗留记录，按 V4 真实收盘净收益口径复盘（兼容保留原字段）。")

    symkeys = [p["symkey"] for p in last_picks if p.get("symkey")]
    use_live = live_snap_map if (live_snap_map is not None and exit_date == target_date) else None
    klines = v4_data.fetch_kline_batch(
        symkeys,
        end_date=exit_date,
        lookback_days=15,
        live_snapshot_map=use_live,
        max_workers=min(12, max(1, len(symkeys))),
        use_cache=True,
    )

    details: List[Dict[str, Any]] = []
    wins = 0
    total_contrib = 0.0
    deployed_weight = 0.0
    net_rets: List[float] = []

    for pick in last_picks:
        sym = pick.get("symkey", "")
        name = pick.get("name", sym)
        raw_buy_p = float(pick.get("buy_price", 0.0) or 0.0)
        slot_w = _parse_slot_weight(pick, default_weight=0.10)

        bars = klines.get(sym) or []
        by_date = {b["date"]: b for b in bars}
        entry_bar = by_date.get(last_date)
        exit_bar = by_date.get(exit_date)

        if not exit_bar or not _is_fin(exit_bar.get("close")) or float(exit_bar["close"]) <= 0:
            print(f"  - {name} ({sym}): 未获取到 {exit_date} 收盘行情（可能停牌或数据缺失），跳过。")
            continue

        # Use stored buy_price directly; only calibrate if legacy V3 entry has a split/qfq jump (>2%) vs Tencent qfq entry bar
        ref_buy_p = raw_buy_p
        calibrated = False
        if entry_bar and _is_fin(entry_bar.get("close")) and float(entry_bar["close"]) > 0:
            eb_c = float(entry_bar["close"])
            if ref_buy_p <= 0 or abs(ref_buy_p - eb_c) / eb_c > 0.02:
                ref_buy_p = eb_c
                calibrated = True

        if ref_buy_p <= 0:
            print(f"  - {name} ({sym}): 买入参考价无效，跳过。")
            continue

        next_open = float(exit_bar["open"])
        next_high = float(exit_bar["high"])
        next_low = float(exit_bar["low"])
        next_close = float(exit_bar["close"])

        gross_ret = (next_close - ref_buy_p) / ref_buy_p
        net_ret = gross_ret - ROUND_TRIP_COST
        contrib = net_ret * slot_w
        is_win = net_ret > 0.0
        if is_win:
            wins += 1
        net_rets.append(net_ret)
        total_contrib += contrib
        deployed_weight += slot_w

        status = "✅ 净盈利" if is_win else "❌ 净亏损"
        cal_tag = " [前复权对齐]" if calibrated else ""
        print(
            f"  - {name} ({sym}){cal_tag}: "
            f"买价 {ref_buy_p:.2f} -> 次日开 {next_open:.2f} / 高 {next_high:.2f} / 低 {next_low:.2f} / 收 {next_close:.2f} | "
            f"毛收益 {_fmt_pct(gross_ret)} | 净收益 {_fmt_pct(net_ret)} | "
            f"仓位 {slot_w*100:.0f}% -> 组合贡献 {_fmt_pct(contrib)} ({status})"
        )

        details.append({
            "symkey": sym,
            "name": name,
            "buy_price": round(ref_buy_p, 4),
            "next_open": round(next_open, 4),
            "next_high": round(next_high, 4),
            "next_low": round(next_low, 4),
            "next_close": round(next_close, 4),
            "gross_ret": round(gross_ret, 6),
            "net_ret": round(net_ret, 6),
            "slot_weight": round(slot_w, 4),
            "contrib": round(contrib, 6),
            "win": is_win,
            "qfq_calibrated": calibrated,
        })

    if not details:
        print(f"  ⚠️ 未能核验 {last_date} 的标的在 {exit_date} 的行情数据。\n")
        return None

    win_rate_net = wins / len(details)
    avg_net_ret = float(np.mean(net_rets))
    print(
        f"  ▶ 汇总：共核验 {len(details)}/{len(last_picks)} 只 | "
        f"真实净盈利胜率 {win_rate_net*100:.1f}% ({wins}/{len(details)}) | "
        f"等权平均净收益 {_fmt_pct(avg_net_ret)} | "
        f"实投仓位 {deployed_weight*100:.0f}% | 组合真实净贡献 {_fmt_pct(total_contrib)}\n"
    )

    ver_summary = {
        "verified_on": exit_date,
        "verification_version": "v4_close_sell_net",
        "cost_rate": ROUND_TRIP_COST,
        "win_rate_net": round(win_rate_net, 6),
        "avg_net_ret": round(avg_net_ret, 6),
        "portfolio_net_ret": round(total_contrib, 6),
        "deployed_weight": round(deployed_weight, 4),
        "verification_details": details,
    }

    if not dry_run:
        # Preserve legacy V3 keys while writing V4 realistic verification fields
        last_entry.update(ver_summary)
        history[last_date] = last_entry

    return ver_summary


# =============================================================================
# 2. Audited Dual-Track Event Selection Logic (Exact Parity with exp_audit_portfolio.py)
# =============================================================================
def _enforce_permissions(
    candidates: List[Dict[str, Any]],
    allow_kc: bool,
    allow_cyb: bool,
) -> List[Dict[str, Any]]:
    """Defense-in-depth permission filter inside engine (strictly blocks 68* by default & BSE always)."""
    clean: List[Dict[str, Any]] = []
    for c in candidates:
        sym = c.get("symkey", "")
        if not v4_data.is_allowed_symbol(sym, allow_kc=allow_kc, allow_cyb=allow_cyb):
            continue
        if v4_data.is_st_or_delisted(c.get("name", "")):
            continue
        if not c.get("tradable", False):
            continue
        clean.append(c)
    return clean


def _ensure_kline_field(
    subset: List[Dict[str, Any]],
    field: str,
    target_date: str,
    lookback_days: int = 40,
) -> List[Dict[str, Any]]:
    """Only call K-line enrichment for candidates missing the requested indicator (fast on historical & warm caches)."""
    if not subset:
        return []
    need = [c for c in subset if not _is_fin(c.get(field))]
    if not need:
        return subset
    enriched_need = v4_data.enrich_candidates_with_kline(
        need,
        end_date=target_date,
        lookback_days=lookback_days,
        max_workers=12,
        use_cache=True,
    )
    by_sym = {c["symkey"]: c for c in enriched_need}
    return [by_sym.get(c["symkey"], c) for c in subset]


def select_c1_ice_resilient(
    candidates: List[Dict[str, Any]],
    breadth: Dict[str, Any],
    params: Dict[str, Any],
) -> Tuple[bool, List[Dict[str, Any]]]:
    """
    C1 (Extreme Freeze Resilient):
      Trigger: adv_ratio < 0.20
      Filter : tradable & perm & ret1 > -0.015 & close_pos >= 0.55
      Rank   : ret1 desc, top 5
    """
    adv = breadth.get("adv_ratio")
    triggered = _is_fin(adv) and float(adv) < float(params["c1_adv_ratio_th"])
    if not triggered:
        return False, []

    ret1_min = float(params["c1_ret1_min"])
    cp_min = float(params["c1_close_pos_min"])
    max_n = int(params["max_slots"])

    matched = [
        c for c in candidates
        if _is_fin(c.get("ret1"))
        and float(c["ret1"]) > ret1_min
        and _is_fin(c.get("close_pos"))
        and float(c["close_pos"]) >= cp_min
    ]
    matched.sort(key=lambda c: (-float(c["ret1"]), -float(c.get("amount", 0.0)), c["symkey"]))
    picks = []
    for c in matched[:max_n]:
        row = dict(c)
        row["track"] = "C1"
        picks.append(row)
    return True, picks


def select_c2_drop3d_oversold(
    candidates: List[Dict[str, Any]],
    breadth: Dict[str, Any],
    target_date: str,
    params: Dict[str, Any],
) -> Tuple[bool, List[Dict[str, Any]]]:
    """
    C2 (3-Day Drop Oversold Rebound):
      Trigger: median_ret_3d < -0.030
      Filter : tradable & perm & amount >= 2e8 & ret3 <= -0.05 & ret1 <= -0.015 & close_pos >= 0.35
      Rank   : ret3 asc (most oversold first), top 5
    """
    med3 = breadth.get("median_ret_3d")
    triggered = _is_fin(med3) and float(med3) < float(params["c2_median_ret_3d_th"])
    if not triggered:
        return False, []

    min_amt = float(params["c2_min_amount"])
    ret1_max = float(params["c2_ret1_max"])
    cp_min = float(params["c2_close_pos_min"])
    ret3_max = float(params["c2_ret3_max"])
    max_n = int(params["max_slots"])

    # Pre-filter using snapshot fields first to minimize live K-line fetches
    pre = [
        c for c in candidates
        if float(c.get("amount", 0.0)) >= min_amt
        and _is_fin(c.get("ret1"))
        and float(c["ret1"]) <= ret1_max
        and _is_fin(c.get("close_pos"))
        and float(c["close_pos"]) >= cp_min
    ]
    if not pre:
        return True, []

    enriched = _ensure_kline_field(pre, "ret3", target_date=target_date, lookback_days=25)
    matched = [
        c for c in enriched
        if _is_fin(c.get("ret3")) and float(c["ret3"]) <= ret3_max
    ]
    matched.sort(key=lambda c: (float(c["ret3"]), -float(c.get("amount", 0.0)), c["symkey"]))
    picks = []
    for c in matched[:max_n]:
        row = dict(c)
        row["track"] = "C2"
        picks.append(row)
    return True, picks


def select_c3_climax_defense(
    candidates: List[Dict[str, Any]],
    breadth: Dict[str, Any],
    target_date: str,
    params: Dict[str, Any],
) -> Tuple[bool, bool, bool, List[Dict[str, Any]]]:
    """
    C3 (Recovery / Late-Bid Low-Vol Mainboard Defense):
      Trigger: (prev_adv_ratio < 0.30 and adv_ratio > 0.50) OR (mean_close_pos > 0.65)
      Filter : tradable & MAINBOARD ONLY (~is_20cm, 60*/00* ONLY)
               & amount >= 2e8 & -0.03 <= ret1 <= 0.04 & std_20 > 0
      Rank   : std_20 asc (lowest 20d volatility first), top 5
    """
    prev_adv = breadth.get("prev_adv_ratio")
    now_adv = breadth.get("adv_ratio")
    mcp = breadth.get("mean_close_pos")

    g_t5a = (
        _is_fin(prev_adv)
        and _is_fin(now_adv)
        and float(prev_adv) < float(params["c3_prev_adv_th"])
        and float(now_adv) > float(params["c3_now_adv_th"])
    )
    g_t5b = _is_fin(mcp) and float(mcp) > float(params["c3_mean_close_pos_th"])
    triggered = g_t5a or g_t5b
    if not triggered:
        return False, g_t5a, g_t5b, []

    min_amt = float(params["c3_min_amount"])
    r1_min = float(params["c3_ret1_min"])
    r1_max = float(params["c3_ret1_max"])
    max_n = int(params["max_slots"])

    # Strictly Mainboard (60*/00*) ONLY — never 20cm!
    pre = [
        c for c in candidates
        if c.get("is_mainboard")
        and (not c.get("is_20cm"))
        and float(c.get("amount", 0.0)) >= min_amt
        and _is_fin(c.get("ret1"))
        and r1_min <= float(c["ret1"]) <= r1_max
    ]
    if not pre:
        return True, g_t5a, g_t5b, []

    enriched = _ensure_kline_field(pre, "std_20", target_date=target_date, lookback_days=45)
    matched = [
        c for c in enriched
        if _is_fin(c.get("std_20")) and float(c["std_20"]) > 0.0
    ]
    matched.sort(key=lambda c: (float(c["std_20"]), -float(c.get("amount", 0.0)), c["symkey"]))
    picks = []
    for c in matched[:max_n]:
        row = dict(c)
        row["track"] = "C3"
        picks.append(row)
    return True, g_t5a, g_t5b, picks


def run_dual_track_selection(
    candidates: List[Dict[str, Any]],
    breadth: Dict[str, Any],
    target_date: str,
    params: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Execute audited Dual-Track selection (exact parity with exp_audit_portfolio.py `c1_c2_c3_blend`):
      1) Evaluate Track A (C1 & C2).
         - If BOTH p1 and p2 non-empty: up to 3 from C1 + deduplicated from C2 up to 5 total.
           (No backfill from C1[3:] if C2 has only 1 non-overlapping pick, exact parity.)
         - Else if p1 non-empty: up to 5 from C1.
         - Else if p2 non-empty: up to 5 from C2.
      2) If Track A produced 0 picks, evaluate Track B (C3).
      3) Otherwise, CASH_DEFENSE.
    """
    max_n = int(params["max_slots"])
    c1_slots = int(params["c1_fusion_slots"])

    c1_trig, p1 = select_c1_ice_resilient(candidates, breadth, params)
    c2_trig, p2 = select_c2_drop3d_oversold(candidates, breadth, target_date, params)

    # Also compute C3 gate status for transparent dashboard reporting
    prev_adv = breadth.get("prev_adv_ratio")
    now_adv = breadth.get("adv_ratio")
    mcp = breadth.get("mean_close_pos")
    c3_t5a_raw = (
        _is_fin(prev_adv)
        and _is_fin(now_adv)
        and float(prev_adv) < float(params["c3_prev_adv_th"])
        and float(now_adv) > float(params["c3_now_adv_th"])
    )
    c3_t5b_raw = _is_fin(mcp) and float(mcp) > float(params["c3_mean_close_pos_th"])
    c3_raw = c3_t5a_raw or c3_t5b_raw

    notes: List[str] = []
    if c1_trig and not p1:
        notes.append("C1 冰点阈值已触发，但允许股票池中无满足抗跌收高位条件的标的。")
    if c2_trig and not p2:
        notes.append("C2 连跌三日阈值已触发，但允许股票池中无同时满足成交额>=2亿、3日跌幅<=-5%且有日内承接的标的。")

    picks: List[Dict[str, Any]] = []
    mode = "CASH_DEFENSE"
    mode_label = "空仓防守模式（现金 / 国债逆回购）"

    if p1 and p2:
        merged = list(p1[:c1_slots])
        seen = {x["symkey"] for x in merged}
        for x in p2:
            if x["symkey"] not in seen:
                merged.append(x)
                seen.add(x["symkey"])
            if len(merged) >= max_n:
                break
        picks = merged
        mode = "TRACK_A_FUSION"
        mode_label = "Track A 进攻轨（冰点双引擎融合：C1 抗跌 + C2 超跌承接）"
    elif p1:
        picks = p1[:max_n]
        mode = "TRACK_A_C1"
        mode_label = "Track A 进攻轨（C1 极端冰点抗跌狙击）"
    elif p2:
        picks = p2[:max_n]
        mode = "TRACK_A_C2"
        mode_label = "Track A 进攻轨（C2 连跌三日超跌承接）"
    else:
        c3_trig, g_t5a, g_t5b, p3 = select_c3_climax_defense(candidates, breadth, target_date, params)
        if p3:
            picks = p3[:max_n]
            sub_tags = []
            if g_t5a:
                sub_tags.append("T5a 冰点次日修复")
            if g_t5b:
                sub_tags.append("T5b 尾盘普涨抢筹")
            mode = "TRACK_B_C3"
            mode_label = f"Track B 防守轨（C3 主板低波防御轮动：{' + '.join(sub_tags)}）"
        else:
            if c3_trig:
                notes.append("C3 防守阈值已触发，但未筛出符合条件的低波主板标的，自动降级为空仓防守。")
            mode = "CASH_DEFENSE"
            mode_label = "空仓防守模式（现金 / 国债逆回购）"

    return {
        "mode": mode,
        "mode_label": mode_label,
        "picks": picks,
        "triggers": {
            "c1_triggered": c1_trig,
            "c1_count": len(p1),
            "c2_triggered": c2_trig,
            "c2_count": len(p2),
            "c3_t5a_triggered": c3_t5a_raw,
            "c3_t5b_triggered": c3_t5b_raw,
            "c3_triggered": c3_raw,
        },
        "notes": notes,
    }


def build_avoid_list(
    all_valid: List[Dict[str, Any]],
    allow_kc: bool,
    allow_cyb: bool,
    picked_syms: set,
    max_items: int = 4,
) -> List[Dict[str, Any]]:
    """Extract representative real-market do-not-chase / falling-knife examples from today's snapshot."""
    permitted_all = [
        s for s in all_valid
        if v4_data.is_allowed_symbol(s["symkey"], allow_kc=allow_kc, allow_cyb=allow_cyb)
        and s["symkey"] not in picked_syms
        and float(s.get("amount", 0.0)) >= 3.0e8
    ]
    avoids: List[Dict[str, Any]] = []
    seen = set()

    # 1. High-amount falling knives (crash with weak close_pos, no support)
    knives = [
        s for s in permitted_all
        if _is_fin(s.get("ret1")) and float(s["ret1"]) <= -0.065
        and _is_fin(s.get("close_pos")) and float(s["close_pos"]) < 0.25
    ]
    knives.sort(key=lambda s: float(s["ret1"]))
    for s in knives[:2]:
        seen.add(s["symkey"])
        avoids.append({
            "symkey": s["symkey"],
            "name": s["name"],
            "board": s["board"],
            "reason": (
                f"放量急跌 {_fmt_pct(s['ret1'])} 且收盘位仅 {s['close_pos']:.2f}（全天无承接），"
                f"成交 {s['amount']/1e8:.1f}亿，严禁尾盘接飞刀"
            ),
        })

    # 2. Sealed limit-up stocks (cannot buy at close / next-day divergence trap)
    lu_list = [s for s in permitted_all if s.get("is_limit_up") and s["symkey"] not in seen]
    lu_list.sort(key=lambda s: -float(s.get("amount", 0.0)))
    for s in lu_list[:1]:
        seen.add(s["symkey"])
        avoids.append({
            "symkey": s["symkey"],
            "name": s["name"],
            "board": s["board"],
            "reason": (
                f"涨停封板（{_fmt_pct(s['ret1'])}，成交 {s['amount']/1e8:.1f}亿），"
                f"尾盘无买点且次日溢价透支，严禁排板追高"
            ),
        })

    # 3. High-surge fade / long upper shadow trap
    faders = [
        s for s in permitted_all
        if s["symkey"] not in seen
        and _is_fin(s.get("ret1")) and float(s["ret1"]) >= 0.06
        and _is_fin(s.get("close_pos")) and float(s["close_pos"]) < 0.50
    ]
    faders.sort(key=lambda s: -float(s.get("amount", 0.0)))
    for s in faders[:1]:
        seen.add(s["symkey"])
        avoids.append({
            "symkey": s["symkey"],
            "name": s["name"],
            "board": s["board"],
            "reason": (
                f"大涨冲高回落（{_fmt_pct(s['ret1'])}，收盘位 {s['close_pos']:.2f}，"
                f"成交 {s['amount']/1e8:.1f}亿），长上影派发分歧大，切忌追涨"
            ),
        })

    return avoids[:max_items]


def build_pick_plan(track: str, board: str, buy_price: float, slot_weight: float) -> Tuple[float, str]:
    guard_price = round(buy_price * (1.0 + BLACK_SWAN_GUARD_PCT), 2)
    w_pct = int(round(slot_weight * 100))
    if track == "C1":
        plan = (
            f"冰点抗跌核心（固定{w_pct}%仓位）：14:45–14:55尾盘确认买点，"
            f"T+1 14:50收盘统一卖出；禁止早盘竞价杀跌与窄止损，仅设-7%黑天鹅防线({guard_price:.2f})。"
        )
    elif track == "C2":
        plan = (
            f"连跌三日超跌承接（固定{w_pct}%仓位）：14:45–14:55低吸潜伏，"
            f"T+1 14:50收盘兑现修复；不因早盘低开恐慌割肉，仅设-7%黑天鹅防线({guard_price:.2f})。"
        )
    else:
        plan = (
            f"主板10cm低波防御轮动（固定{w_pct}%仓位）：14:45–14:55稳健建仓，"
            f"T+1 14:50收盘轮动退出；吃次日情绪延续溢价，仅设-7%黑天鹅防线({guard_price:.2f})。"
        )
    return guard_price, plan


# =============================================================================
# 3. Structured CLI Output & Main Execution
# =============================================================================
def print_breadth_dashboard(
    target_date: str,
    snap: Dict[str, Any],
    indices: Dict[str, Dict[str, Any]],
    triggers: Dict[str, Any],
    params: Dict[str, Any],
) -> None:
    b = snap["breadth"]
    st = snap["stats"]
    print(f"📌 [2/3] 全市场情绪与宽度仪表盘 ({target_date} | 数据源: {snap['source']} | 有效样本: {b.get('sample_count', 0)} 只全A)")

    if indices:
        idx_parts = []
        for sym in ("000001.XSHG", "399006.XSHE", "000300.XSHG"):
            info = indices.get(sym)
            if info:
                idx_parts.append(f"{info['name']} {info['close']:.2f} ({_fmt_pct(info.get('ret1'))})")
        if idx_parts:
            print(f"  📈 核心指数：{'  |  '.join(idx_parts)}")

    adv = b.get("adv_ratio")
    prev_adv = b.get("prev_adv_ratio")
    med1 = b.get("median_ret")
    med3 = b.get("median_ret_3d")
    mcp = b.get("mean_close_pos")
    bdr = b.get("big_down_ratio")
    tot_amt_yi = float(b.get("total_amount", 0.0) or 0.0) / 1e8

    print(
        f"  🌡️ 市场宽度：上涨家数占比 {_fmt_pct(adv, signed=False)} "
        f"(前日 {b.get('prev_trading_date') or 'T-1'}: {_fmt_pct(prev_adv, signed=False)}) | "
        f"个股中位数日涨跌 {_fmt_pct(med1)} | 3日累计中位数 {_fmt_pct(med3)}"
    )
    print(
        f"  📊 盘面结构：平均收盘位置 {_fmt_num(mcp, 3)} | 大跌(≤-5%)占比 {_fmt_pct(bdr, signed=False)} | "
        f"涨停 {b.get('lu_cnt', 0)} 家 / 跌停 {b.get('ld_cnt', 0)} 家 | 样本成交额 {tot_amt_yi:,.1f} 亿"
    )
    print(
        f"  🎯 候选股票池：已剔除 ST({st.get('excluded_st', 0)}) / 北交所({st.get('excluded_bse', 0)}) / "
        f"停牌({st.get('excluded_suspended', 0)}) -> 可交易池 {st.get('tradable_count', 0)} 只 "
        f"(主板 {st.get('tradable_mainboard_count', 0)} / 创业板 {st.get('tradable_cyb_count', 0)} / 科创板 {st.get('tradable_kc_count', 0)})"
    )

    c1_mark = "✅ 触发" if triggers["c1_triggered"] else "⬜ 未触发"
    c2_mark = "✅ 触发" if triggers["c2_triggered"] else "⬜ 未触发"
    c3_t5a_mark = "✅" if triggers["c3_t5a_triggered"] else "⬜"
    c3_t5b_mark = "✅" if triggers["c3_t5b_triggered"] else "⬜"
    c3_mark = "✅ 触发" if triggers["c3_triggered"] else "⬜ 未触发"

    print("  🚦 事件触发器诊断：")
    print(
        f"    - [Track A / C1 冰点抗跌] adv_ratio < {params['c1_adv_ratio_th']*100:.0f}% "
        f"(当前 {_fmt_pct(adv, signed=False)}) -> {c1_mark}"
    )
    print(
        f"    - [Track A / C2 连跌三日] median_ret_3d < {params['c2_median_ret_3d_th']*100:+.1f}% "
        f"(当前 {_fmt_pct(med3)}) -> {c2_mark}"
    )
    print(
        f"    - [Track B / C3 防守轮动] {c3_t5a_mark} T5a(前日<{params['c3_prev_adv_th']*100:.0f}%且今日>{params['c3_now_adv_th']*100:.0f}%) "
        f"OR {c3_t5b_mark} T5b(平均收盘位>{params['c3_mean_close_pos_th']:.2f}, 当前 {_fmt_num(mcp, 3)}) -> {c3_mark}"
    )
    print()


def print_execution_plan(
    target_date: str,
    sel: Dict[str, Any],
    formatted_picks: List[Dict[str, Any]],
    avoid_list: List[Dict[str, Any]],
    sizing: Dict[str, Any],
    allow_kc: bool,
    allow_cyb: bool,
) -> None:
    mode = sel["mode"]
    mode_label = sel["mode_label"]
    slot_w = sizing["slot_weight"]
    max_pos = sizing["max_total_pos"]
    dep_w = sizing["deployed_weight"]
    cash_w = sizing["cash_weight"]

    print(f"📌 [3/3] 今日轨道判定与尾盘执行清单 ({target_date})")
    print(f"  🧭 触发模式：【{mode_label}】")
    for note in sel.get("notes", []):
        print(f"  ℹ️ 过程提示：{note}")

    if mode == "CASH_DEFENSE" or not formatted_picks:
        print()
        print("  🛡️ 【主动空仓防守决策】")
        print("  今日市场既未进入极端情绪冰点（Track A），也未出现冰点次日强修复或尾盘普涨抢筹（Track B），")
        print("  属于常规震荡/混沌区间。根据 2026 年全市场实证审计，该区间隔夜持股扣费后期望收益为负。")
        print("  ▶ 执行建议：今日尾盘坚决执行【100% 空仓防守】，不强行开仓！可将闲置资金在 14:50 后操作")
        print("    1 天期国债逆回购（沪市 GC001 / 深市 R-001），保留弹药静待下一次高胜率情绪事件。")
        print(f"  ▶ 仓位配置：股票敞口 0% | 现金/逆回购 100%")
    else:
        pos_mode_cn = "满仓进攻模式 (100%上限 / 单槽20%)" if max_pos >= 0.99 else "半仓风控模式 (50%上限 / 单槽10%)"
        print(
            f"  💰 仓位管理：{pos_mode_cn} | 本次入选 {len(formatted_picks)}/{MAX_SLOTS} 槽 | "
            f"实投总仓位 {dep_w*100:.0f}% | 留存现金/逆回购 {cash_w*100:.0f}%"
        )
        if len(formatted_picks) < MAX_SLOTS:
            unused = MAX_SLOTS - len(formatted_picks)
            print(
                f"  ⚠️ 固定槽位纪律：今日仅 {len(formatted_picks)} 只标的达标，空缺的 {unused} 个槽位"
                f"（{unused*slot_w*100:.0f}% 仓位）严格保留为现金，严禁把未用槽位集中加仓到少数个股！"
            )
        print()
        print("  📋 建议尾盘潜伏标的清单（14:45–14:55 分批确认建仓，严禁追买已封涨停股）：")
        for idx, p in enumerate(formatted_picks, 1):
            extra_metric = ""
            if p["track"] == "C2":
                extra_metric = f" | 3日涨跌: {_fmt_pct(p.get('ret3'))}"
            elif p["track"] == "C3":
                extra_metric = f" | 20日波动率: {_fmt_pct(p.get('std_20'), signed=False)}"
            print(
                f"  {idx}. {p['name']} ({p['symkey']}) [{_board_cn(p['board'])} | {p['track']}轨]"
            )
            print(
                f"     尾盘参考价: {p['buy_price']:.2f} | 日涨跌: {_fmt_pct(p['ret1'])} | "
                f"收盘位: {_fmt_num(p['close_pos'], 2)}{extra_metric} | 成交额: {p['amount_yi']:.2f}亿"
            )
            print(
                f"     固定仓位: {p['position']} | 退出规则: {p['exit_rule']} | "
                f"-7%黑天鹅防线参考: {p['black_swan_guard']:.2f}"
            )
            print(f"     操盘要点: {p['plan']}")

        print()
        print("  ⏱️ 【统一退出与风控铁律（必读）】")
        print("    1. 统一退出时间：T+1 日 14:50–14:55 尾盘收盘卖出（close_sell）。")
        print("    2. 严禁早盘集合竞价/开盘恐慌杀跌，取消旧版盘中 +2.5% 止盈 / -3% 窄止损（实证窄止损严重截断深V修复利润）。")
        print("    3. 仅保留 -7% 极端黑天鹅防线：仅在个股突发重大利空/业绩暴雷/逼近跌停等极端风险时人工熔断干预。")

    print()
    print("  🚫 【今日高危避坑标的（严禁尾盘接飞刀或排板追高）】")
    if avoid_list:
        for a in avoid_list:
            print(f"    - {a['name']} ({a['symkey']}) [{_board_cn(a['board'])}]：{a['reason']}")
    else:
        print("    - 暂无显著高危异动样本；仍需严守不买涨停封板股与无承接急跌股纪律。")

    perm_note = []
    if not allow_kc:
        perm_note.append("已严格屏蔽科创板(68*)")
    if not allow_cyb:
        perm_note.append("已关闭创业板(30*)，仅限主板(60*/00*)")
    perm_note.append("永久屏蔽北交所(8*/4*/92*)与ST/退市股")
    print(f"  🔒 权限护栏：{'；'.join(perm_note)}。\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Overnight Holding V4 — All-A-Share Event-Driven Dual-Track Sniper Engine"
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Target trading date YYYY-MM-DD (defaults to latest A-share trading date via Tencent API)",
    )
    parser.add_argument(
        "--allow-kc",
        action="store_true",
        help="Allow STAR Market (68*, 20cm). Default is False (strictly excluded).",
    )
    parser.add_argument(
        "--no-cyb",
        action="store_true",
        help="Exclude ChiNext (30*, 20cm) and restrict to Mainboard (60*/00*) only.",
    )
    parser.add_argument(
        "--full-pos",
        action="store_true",
        help="Use full-position mode (100%% cap / 20%% per slot). Default is half-position (50%% cap / 10%% per slot).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run full verification and scan without modifying state.json.",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Reset strategy params in state.json to audited V4 defaults (preserves history).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    allow_kc = bool(args.allow_kc)
    allow_cyb = not bool(args.no_cyb)
    full_pos = bool(args.full_pos)
    dry_run = bool(args.dry_run)

    max_total_pos = 1.0 if full_pos else 0.5
    slot_weight = max_total_pos / MAX_SLOTS

    latest_td = v4_data.get_latest_trading_date()
    target_date = args.date or latest_td

    perm_desc_parts = ["主板 60*/00*"]
    if allow_cyb:
        perm_desc_parts.append("创业板 30*")
    if allow_kc:
        perm_desc_parts.append("科创板 68*")
    perm_desc = " + ".join(perm_desc_parts)
    if not allow_kc:
        perm_desc += "（严禁 68* 科创板与北交所）"
    else:
        perm_desc += "（严禁北交所）"

    run_tags = []
    run_tags.append("LIVE" if target_date == latest_td else "HIST")
    if dry_run:
        run_tags.append("DRY-RUN")
    pos_tag = "满仓100%/单槽20%" if full_pos else "半仓50%/单槽10%"

    print("=" * 88)
    print(f"🚀 隔夜持股引擎启动 [V4 全A股事件驱动双轨狙击版] | 日期: {target_date} | [{' / '.join(run_tags)}]")
    print(f"   账户权限: {perm_desc}")
    print(f"   仓位模式: {pos_tag} | 退出纪律: T+1 14:50 收盘卖出 (close_sell) | 交易成本口径: 0.15%")
    print("=" * 88)
    if not args.date:
        print(f"📌 [系统提示] 未指定日期，自动识别最新交易日为: {target_date}\n")

    state = load_state()
    state["schema_version"] = "v4.0"
    if args.reset or not isinstance(state.get("params"), dict) or state["params"].get("strategy_version") != "v4_dual_track_fs":
        state["params"] = dict(DEFAULT_V4_PARAMS)
        if args.reset:
            print("📌 [系统提示] 已将参数重置为 V4 审计基准默认值（保留所有历史记录）。\n")
    params = dict(DEFAULT_V4_PARAMS)
    params.update(state.get("params") or {})

    # Fetch unified market snapshot (live Sina or zero-look-ahead historical)
    try:
        snap = v4_data.get_market_snapshot_for_date(
            target_date=target_date,
            allow_kc=allow_kc,
            allow_cyb=allow_cyb,
            min_amount=float(params["min_amount_base"]),
            min_price=float(params["min_price"]),
        )
    except ValueError as e:
        print(f"❌ 日期校验失败: {e}")
        return 2

    # Build live snapshot map if running on latest trading date (for intraday verification merging)
    live_snap_map = (
        {s["symkey"]: s for s in snap.get("all_valid", [])}
        if target_date == latest_td
        else None
    )

    # 1. Honest next-day verification of previous signal
    verify_previous(state, target_date, live_snap_map=live_snap_map, dry_run=dry_run)

    # 2. Benchmark indices & dual-track selection
    try:
        indices = v4_data.get_index_snapshot(end_date=target_date)
    except Exception:
        indices = {}

    allowed_candidates = _enforce_permissions(
        snap.get("candidates", []),
        allow_kc=allow_kc,
        allow_cyb=allow_cyb,
    )
    breadth = snap["breadth"]
    sel = run_dual_track_selection(allowed_candidates, breadth, target_date, params)

    # Final hard assertion: never leak 68* when allow_kc=False, never leak BSE, never leak 20cm in C3
    formatted_picks: List[Dict[str, Any]] = []
    for p in sel["picks"]:
        sym = p["symkey"]
        if not v4_data.is_allowed_symbol(sym, allow_kc=allow_kc, allow_cyb=allow_cyb):
            raise RuntimeError(f"Permission guardrail violated: {sym} leaked under allow_kc={allow_kc}, allow_cyb={allow_cyb}")
        if p["track"] == "C3" and p.get("is_20cm"):
            raise RuntimeError(f"C3 Mainboard-only guardrail violated: {sym} is 20cm")

        buy_p = round(float(p["close"]), 4)
        guard_p, plan_str = build_pick_plan(p["track"], p["board"], buy_p, slot_weight)
        formatted_picks.append({
            "symkey": sym,
            "code": p["code"],
            "name": p["name"],
            "board": p["board"],
            "is_20cm": bool(p["is_20cm"]),
            "track": p["track"],
            "buy_price": round(buy_p, 2),
            "ret1": round(float(p["ret1"]), 6),
            "ret3": round(float(p["ret3"]), 6) if _is_fin(p.get("ret3")) else None,
            "close_pos": round(float(p["close_pos"]), 4) if _is_fin(p.get("close_pos")) else None,
            "std_20": round(float(p["std_20"]), 6) if _is_fin(p.get("std_20")) else None,
            "amount_yi": round(float(p.get("amount", 0.0)) / 1e8, 2),
            "turnover": round(float(p.get("turnover", 0.0)), 2),
            "slot_weight": round(slot_weight, 4),
            "position": f"{int(round(slot_weight * 100))}%",
            "exit_rule": "T+1 14:50 收盘卖出 (close_sell)",
            "black_swan_guard": guard_p,
            "plan": plan_str,
        })

    deployed_weight = round(len(formatted_picks) * slot_weight, 4)
    cash_weight = round(max(0.0, 1.0 - deployed_weight), 4)
    sizing = {
        "position_mode": "full" if full_pos else "half",
        "max_total_pos": max_total_pos,
        "max_slots": MAX_SLOTS,
        "slot_weight": round(slot_weight, 4),
        "deployed_weight": deployed_weight,
        "cash_weight": cash_weight,
    }

    picked_syms = {p["symkey"] for p in formatted_picks}
    avoid_list = build_avoid_list(
        snap.get("all_valid", []),
        allow_kc=allow_kc,
        allow_cyb=allow_cyb,
        picked_syms=picked_syms,
    )

    # Print Dashboard & Execution Plan
    print_breadth_dashboard(target_date, snap, indices, sel["triggers"], params)
    print_execution_plan(target_date, sel, formatted_picks, avoid_list, sizing, allow_kc, allow_cyb)

    # Persist state unless --dry-run
    if dry_run:
        print("🧪 [DRY-RUN] 演练模式未写入 state.json，原有历史状态保持原样。")
    else:
        state.setdefault("history", {})[target_date] = {
            "engine_version": "v4",
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "data_source": snap.get("source"),
            "mode": sel["mode"],
            "mode_label": sel["mode_label"],
            "triggers": sel["triggers"],
            "permissions": {"allow_kc": allow_kc, "allow_cyb": allow_cyb},
            "sizing": sizing,
            "breadth": {
                "adv_ratio": breadth.get("adv_ratio"),
                "prev_adv_ratio": breadth.get("prev_adv_ratio"),
                "median_ret": breadth.get("median_ret"),
                "median_ret_3d": breadth.get("median_ret_3d"),
                "mean_close_pos": breadth.get("mean_close_pos"),
                "big_down_ratio": breadth.get("big_down_ratio"),
                "lu_cnt": breadth.get("lu_cnt"),
                "ld_cnt": breadth.get("ld_cnt"),
                "sample_count": breadth.get("sample_count"),
            },
            "picks": formatted_picks,
            "avoid_buys": avoid_list,
        }
        save_state(state)

    print("=" * 88)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BrokenPipeError:
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())
        sys.exit(0)
