#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
v4_data.py
Overnight Holding V4 — Zero-Hardcoded-Stock-List All-A-Share Market Data & Breadth Layer.

Features:
1. Dynamic All-A-Share live snapshot via Sina HQNodeData (paginated, polite concurrency,
   retries, deduplication, and Eastmoney fallback). Zero hardcoded stock lists.
2. Strict board & permission filtering:
   - Always excludes ST / *ST / 退市 / PT and BSE (8*/4*/92*/bj*).
   - Separately flags Mainboard (60*/00*), ChiNext (30*), and STAR Market (68*).
   - Full-market breadth uses ALL valid non-ST/non-delisted/non-BSE A-shares (60*/00*/30*/68*).
   - Tradable candidate pool enforces user account permissions (default allow_kc=False,
     allow_cyb=True), liquidity floor (amount >= 1.5e8, close > 2.0), and excludes sealed limit-up.
3. Forward-adjusted (qfq) daily K-line batch fetcher via Tencent `newfqkline` with
   ThreadPoolExecutor, retries, atomic disk caching in `v4_cache/kline/`, and in-memory
   live intraday snapshot merging (e.g., at 14:45 before close).
4. Historical breadth (`v4_cache/breadth_history.json`) and unified `--date YYYY-MM-DD`
   snapshot support with automatic bootstrapping of missing dates so `prev_adv_ratio` (t-1)
   and `median_ret_3d` (sum of median_ret over t-2, t-1, t) work accurately both live and
   historically. Zero `baostock` dependency.
"""

from __future__ import annotations

import json
import math
import os
import random
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union

import numpy as np
import pandas as pd

# =============================================================================
# Paths & Constants
# =============================================================================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
V4_CACHE_DIR = os.path.join(BASE_DIR, "v4_cache")
KLINE_CACHE_DIR = os.path.join(V4_CACHE_DIR, "kline")
BREADTH_HISTORY_FILE = os.path.join(V4_CACHE_DIR, "breadth_history.json")
BOOTSTRAP_UNIVERSE_FILE = os.path.join(V4_CACHE_DIR, "bootstrap_universe.json")

# Optional pre-existing local K-line directory (opportunistic accelerator only, never required)
LEGACY_H2_DATA_DIR = os.path.join(BASE_DIR, "experiments_2026h2", "data")
LEGACY_H2_KLINE_DIR = os.path.join(LEGACY_H2_DATA_DIR, "kline")
LEGACY_H2_UNIVERSE_FILE = os.path.join(LEGACY_H2_DATA_DIR, "universe.json")

SINA_HQ_NODE_URL = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHQNodeData?page={page}&num={num}&sort=amount&asc=0&node=hs_a"
)
SINA_HQ_COUNT_URL = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHQNodeStockCount?node=hs_a"
)
TENCENT_KLINE_URL = (
    "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
    "?param={qq_code},day,{start},{end},{count},qfq"
)
EASTMONEY_CLIST_URL = (
    "https://push2.eastmoney.com/api/qt/clist/get"
    "?pn={page}&pz={num}&po=1&np=1&ut=bd1d9ddb04089700cf9c27f6f7426281"
    "&fltt=2&invt=2&fid=f6&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
    "&fields=f12,f13,f14,f2,f3,f5,f6,f8,f15,f16,f17,f18,f20,f21"
)

SINA_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.sina.com.cn",
    "Accept": "application/json, text/plain, */*",
}
TENCENT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Referer": "https://gu.qq.com/",
}

DEFAULT_MIN_AMOUNT = 1.5e8  # 1.5亿 CNY
DEFAULT_MIN_PRICE = 2.0
BOOTSTRAP_UNIVERSE_SIZE = 500

_CALENDAR_LOCK = threading.Lock()
_CALENDAR_CACHE: Dict[str, Any] = {"dates": None, "fetched_ts": 0.0}
_BREADTH_LOCK = threading.Lock()


# =============================================================================
# Filesystem & HTTP Helpers
# =============================================================================
def _ensure_cache_dirs() -> None:
    os.makedirs(V4_CACHE_DIR, exist_ok=True)
    os.makedirs(KLINE_CACHE_DIR, exist_ok=True)


def _atomic_write_json(path: str, payload: Any) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp_path = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)
    os.replace(tmp_path, path)


def _safe_float(val: Any, default: float = np.nan) -> float:
    if val is None or val == "" or val == "-":
        return default
    try:
        x = float(val)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def _http_get_text(
    url: str,
    headers: Optional[Dict[str, str]] = None,
    timeout: float = 12.0,
    retries: int = 3,
    backoff: float = 0.6,
) -> str:
    hdrs = headers or TENCENT_HEADERS
    last_err: Optional[Exception] = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=hdrs)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                return raw.decode("utf-8", errors="ignore")
        except Exception as e:
            last_err = e
            if attempt + 1 < retries:
                sleep_s = backoff * (2 ** attempt) + random.uniform(0.05, 0.25)
                time.sleep(sleep_s)
    raise RuntimeError(f"HTTP GET failed after {retries} attempts: {url} ({last_err})")


# =============================================================================
# Symbol & Board Permission Helpers
# =============================================================================
def symkey_to_qq(symkey: str) -> str:
    """Convert '600519.XSHG' / '000001.XSHE' / 'sh600519' -> 'sh600519' / 'sz000001'."""
    s = str(symkey).strip()
    low = s.lower()
    if low.startswith(("sh", "sz", "bj")) and len(low) == 8:
        return low
    if "." in s:
        code, exch = s.split(".", 1)
        exch_u = exch.upper()
        if exch_u in ("XSHG", "SH", "SS"):
            return f"sh{code}"
        if exch_u in ("XSHE", "SZ"):
            return f"sz{code}"
        if exch_u in ("BJ", "XBEI", "BSE"):
            return f"bj{code}"
    code = s.zfill(6) if s.isdigit() else s
    if code.startswith(("6", "9")):
        if code.startswith("92"):
            return f"bj{code}"
        return f"sh{code}"
    if code.startswith(("0", "3")):
        return f"sz{code}"
    if code.startswith(("4", "8")):
        return f"bj{code}"
    return f"sz{code}"


def qq_to_symkey(qq_code: str) -> str:
    """Convert 'sh600519' / 'sz300308' -> '600519.XSHG' / '300308.XSHE'."""
    s = str(qq_code).strip()
    if "." in s:
        code, exch = s.split(".", 1)
        exch_u = exch.upper()
        if exch_u in ("XSHG", "SH", "SS"):
            return f"{code}.XSHG"
        if exch_u in ("XSHE", "SZ"):
            return f"{code}.XSHE"
        return f"{code}.{exch_u}"
    low = s.lower()
    if low.startswith("sh"):
        return f"{low[2:]}.XSHG"
    if low.startswith("sz"):
        return f"{low[2:]}.XSHE"
    if low.startswith("bj"):
        return f"{low[2:]}.BJ"
    return symkey_to_qq(s)


def classify_board(code_or_symkey: str) -> Dict[str, Any]:
    """
    Classify A-share board strictly from symbol/code.
    - Mainboard: sh60*, sz00* (10cm)
    - ChiNext (创业板): sz30* (20cm)
    - STAR Market (科创板): sh68* (20cm)
    - BSE (北交所): bj* or code starting with 8*, 4*, 92*
    """
    qq = symkey_to_qq(code_or_symkey)
    prefix = qq[:2]
    code = qq[2:]

    is_bse = (prefix == "bj") or code.startswith(("8", "4", "92"))
    is_kc = (not is_bse) and (prefix == "sh") and code.startswith("68")
    is_cyb = (not is_bse) and (prefix == "sz") and code.startswith("30")
    is_mainboard = (not is_bse) and (
        (prefix == "sh" and code.startswith("60"))
        or (prefix == "sz" and code.startswith("00"))
    )
    is_20cm = is_cyb or is_kc

    if is_bse:
        board = "bse"
    elif is_kc:
        board = "kc"
    elif is_cyb:
        board = "cyb"
    elif is_mainboard:
        board = "mainboard"
    else:
        board = "other"

    return {
        "code": code,
        "qq_code": qq,
        "symkey": qq_to_symkey(qq),
        "board": board,
        "is_mainboard": is_mainboard,
        "is_cyb": is_cyb,
        "is_kc": is_kc,
        "is_20cm": is_20cm,
        "is_bse": is_bse,
        "is_valid_a_share": is_mainboard or is_cyb or is_kc,
    }


def is_st_or_delisted(name: str) -> bool:
    """Return True if stock name indicates ST, *ST, PT, or delisting (退市/退)."""
    if not name:
        return False
    u = str(name).upper().replace(" ", "")
    return ("ST" in u) or ("退" in u) or u.startswith("PT")


def is_allowed_symbol(
    code_or_symkey: str,
    allow_kc: bool = False,
    allow_cyb: bool = True,
) -> bool:
    """
    Check if a symbol is permitted under user's account permissions.
    - Strictly excludes BSE (8*/4*/92*/bj*) and unknown boards.
    - Always allows Mainboard (60*/00*).
    - Allows ChiNext (30*) iff allow_cyb=True.
    - Allows STAR Market (68*) iff allow_kc=True.
    """
    info = classify_board(code_or_symkey)
    if not info["is_valid_a_share"]:
        return False
    if info["is_mainboard"]:
        return True
    if info["is_cyb"]:
        return bool(allow_cyb)
    if info["is_kc"]:
        return bool(allow_kc)
    return False


# =============================================================================
# Tencent K-line & Trading Calendar (Zero Baostock Dependency)
# =============================================================================
def _parse_tencent_bars(raw_bars: List[Any]) -> List[Dict[str, Any]]:
    bars: List[Dict[str, Any]] = []
    for row in raw_bars or []:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            continue
        dt = str(row[0]).strip()
        if len(dt) != 10 or dt[4] != "-":
            continue
        o = _safe_float(row[1])
        c = _safe_float(row[2])
        h = _safe_float(row[3])
        l = _safe_float(row[4])
        vol_lots = _safe_float(row[5], 0.0)
        if not (math.isfinite(o) and math.isfinite(c) and math.isfinite(h) and math.isfinite(l)):
            continue
        if c <= 0 or h <= 0 or l <= 0:
            continue
        volume_shares = vol_lots * 100.0
        turnover = _safe_float(row[7], 0.0) if len(row) > 7 else 0.0
        if not math.isfinite(turnover):
            turnover = 0.0
        amt_wan = _safe_float(row[8], np.nan) if len(row) > 8 else np.nan
        if math.isfinite(amt_wan) and amt_wan > 0:
            amount_cny = amt_wan * 10000.0
        else:
            amount_cny = volume_shares * c
        bars.append({
            "date": dt,
            "open": round(o, 4),
            "high": round(h, 4),
            "low": round(l, 4),
            "close": round(c, 4),
            "volume": float(volume_shares),
            "turnover": float(turnover),
            "amount": float(amount_cny),
        })
    # Deduplicate & sort ascending by date
    by_date = {b["date"]: b for b in bars}
    return [by_date[d] for d in sorted(by_date.keys())]


def _fetch_tencent_kline_raw(
    qq_code: str,
    start_date: str,
    end_date: str,
    count: int = 160,
    retries: int = 3,
) -> Tuple[List[Dict[str, Any]], Optional[str]]:
    """
    Fetch qfq daily bars from Tencent newfqkline.
    Returns (bars, qt_date_str) where qt_date_str is the latest date seen in `qt` field (YYYY-MM-DD) if available.
    """
    url = TENCENT_KLINE_URL.format(
        qq_code=qq_code,
        start=start_date,
        end=end_date,
        count=max(int(count), 60),
    )
    txt = _http_get_text(url, headers=TENCENT_HEADERS, timeout=12.0, retries=retries, backoff=0.5)
    payload = json.loads(txt)
    data = payload.get("data")
    if not isinstance(data, dict) or qq_code not in data:
        return [], None
    node = data[qq_code]
    if not isinstance(node, dict):
        return [], None
    raw_bars = node.get("qfqday") or node.get("day") or []
    bars = _parse_tencent_bars(raw_bars)

    qt_date: Optional[str] = None
    qt_map = node.get("qt")
    if isinstance(qt_map, dict) and qq_code in qt_map:
        qt_arr = qt_map[qq_code]
        if isinstance(qt_arr, list) and len(qt_arr) > 30:
            ts = str(qt_arr[30]).strip()
            if len(ts) >= 8 and ts[:8].isdigit():
                qt_date = f"{ts[0:4]}-{ts[4:6]}-{ts[6:8]}"
    return bars, qt_date


def get_trading_dates(
    start_date: str = "2025-09-01",
    end_date: Optional[str] = None,
    force_refresh: bool = False,
) -> List[str]:
    """
    Fetch A-share trading dates using `sh000001` via Tencent `newfqkline` API (NO baostock).
    Includes today's date if live intraday quote `qt` on sh000001 shows trading has started today.
    """
    _ensure_cache_dirs()
    now_ts = time.time()
    today_str = datetime.now().strftime("%Y-%m-%d")
    req_end = end_date or today_str

    with _CALENDAR_LOCK:
        cached = _CALENDAR_CACHE.get("dates")
        if (
            not force_refresh
            and cached
            and (now_ts - _CALENDAR_CACHE["fetched_ts"]) < 300
            and cached[0] <= start_date
            and (end_date is None or cached[-1] >= min(req_end, cached[-1]))
        ):
            return [d for d in cached if start_date <= d <= req_end]

        fetch_start = min(start_date, "2025-08-25")
        fetch_end = max(req_end, today_str)
        # Estimate trading days needed (+ buffer)
        d0 = datetime.strptime(fetch_start, "%Y-%m-%d")
        d1 = datetime.strptime(fetch_end, "%Y-%m-%d")
        est_count = max(int((d1 - d0).days * 0.8) + 60, 320)

        bars, qt_date = _fetch_tencent_kline_raw("sh000001", fetch_start, fetch_end, count=est_count)
        if not bars:
            # Fallback to local cached 000001.XSHG.json if network glitches
            for fallback_p in (
                os.path.join(KLINE_CACHE_DIR, "000001.XSHG.json"),
                os.path.join(LEGACY_H2_KLINE_DIR, "000001.XSHG.json"),
            ):
                if os.path.exists(fallback_p):
                    with open(fallback_p, "r", encoding="utf-8") as f:
                        bars = json.load(f)
                    break

        if not bars:
            raise RuntimeError("Failed to fetch sh000001 trading calendar from Tencent API.")

        # Cache sh000001 bars (closed bars only if before 15:10 intraday)
        now_dt = datetime.now()
        bars_to_save = bars
        if now_dt.strftime("%Y-%m-%d") == bars[-1]["date"] and (now_dt.hour, now_dt.minute) < (15, 10):
            bars_to_save = bars[:-1]
        if bars_to_save:
            _atomic_write_json(os.path.join(KLINE_CACHE_DIR, "000001.XSHG.json"), bars_to_save)

        dates = [b["date"] for b in bars]
        if qt_date and qt_date > dates[-1] and qt_date <= today_str:
            dates.append(qt_date)
        dates = sorted(set(dates))

        _CALENDAR_CACHE["dates"] = dates
        _CALENDAR_CACHE["fetched_ts"] = now_ts
        return [d for d in dates if start_date <= d <= req_end]


def get_latest_trading_date(force_refresh: bool = False) -> str:
    """Return latest A-share trading date ('YYYY-MM-DD') via Tencent sh000001 API."""
    dates = get_trading_dates(start_date="2025-09-01", force_refresh=force_refresh)
    if not dates:
        raise RuntimeError("Empty trading calendar from sh000001.")
    return dates[-1]


def get_prev_trading_date(target_date: str, steps: int = 1) -> Optional[str]:
    """Return the trading date `steps` trading days before `target_date` (or None)."""
    dates = get_trading_dates(start_date="2025-08-25")
    if target_date in dates:
        idx = dates.index(target_date)
        return dates[idx - steps] if idx >= steps else None
    prior = [d for d in dates if d < target_date]
    if len(prior) >= steps:
        return prior[-steps]
    return None


def get_next_trading_date(target_date: str, steps: int = 1) -> Optional[str]:
    """Return the trading date `steps` trading days after `target_date` (or None)."""
    dates = get_trading_dates(start_date="2025-08-25")
    after = [d for d in dates if d > target_date]
    if len(after) >= steps:
        return after[steps - 1]
    return None


def get_index_snapshot(end_date: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """
    Fetch key benchmark indices (SH Composite, ChiNext, CSI 300) up to `end_date`
    for dashboard context. Uses Tencent newfqkline (zero baostock).
    """
    target = end_date or get_latest_trading_date()
    indices = {
        "000001.XSHG": "上证指数",
        "399006.XSHE": "创业板指",
        "000300.XSHG": "沪深300",
    }
    klines = fetch_kline_batch(list(indices.keys()), end_date=target, lookback_days=40, max_workers=3)
    out: Dict[str, Dict[str, Any]] = {}
    for sym, name in indices.items():
        bars = klines.get(sym) or []
        if not bars:
            continue
        ind = compute_kline_indicators(bars)
        ind["symkey"] = sym
        ind["name"] = name
        out[sym] = ind
    return out


# =============================================================================
# Breadth & Indicator Computation (100% Aligned with Audited framework.py)
# =============================================================================
def compute_kline_indicators(bars: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Compute audited V4 technical indicators at the latest bar of `bars` (zero look-ahead).
    Matches `experiments_2026h2/framework.py` formulas identically:
      - ret1 = close[t] / close[t-1] - 1
      - ret3 = close[t] / close[t-3] - 1
      - ret5 = close[t] / close[t-5] - 1
      - std_20 = sample std (ddof=1) of last 20 daily ret1 values (requires >= 21 bars)
      - close_pos = (close - low) / (high - low) if high > low else nan
      - ma5, ma10, ma20, ma60
    """
    if not bars:
        return {}
    last = bars[-1]
    closes = np.array([float(b["close"]) for b in bars], dtype=np.float64)
    n = len(closes)

    prev_close = float(closes[-2]) if n >= 2 else np.nan
    ret1 = float(closes[-1] / closes[-2] - 1.0) if (n >= 2 and closes[-2] > 0) else np.nan
    ret3 = float(closes[-1] / closes[-4] - 1.0) if (n >= 4 and closes[-4] > 0) else np.nan
    ret5 = float(closes[-1] / closes[-6] - 1.0) if (n >= 6 and closes[-6] > 0) else np.nan

    if n >= 21:
        rets_20 = closes[-20:] / closes[-21:-1] - 1.0
        std_20 = float(np.std(rets_20, ddof=1)) if np.all(np.isfinite(rets_20)) else np.nan
    else:
        std_20 = np.nan

    ma5 = float(np.mean(closes[-5:])) if n >= 5 else np.nan
    ma10 = float(np.mean(closes[-10:])) if n >= 10 else np.nan
    ma20 = float(np.mean(closes[-20:])) if n >= 20 else np.nan
    ma60 = float(np.mean(closes[-60:])) if n >= 60 else np.nan

    h = float(last["high"])
    l = float(last["low"])
    c = float(last["close"])
    close_pos = float((c - l) / (h - l)) if (h - l) > 1e-8 else np.nan

    return {
        "date": last["date"],
        "open": float(last["open"]),
        "high": h,
        "low": l,
        "close": c,
        "prev_close": prev_close,
        "volume": float(last.get("volume", 0.0)),
        "turnover": float(last.get("turnover", 0.0)),
        "amount": float(last.get("amount", 0.0)),
        "ret1": ret1,
        "ret3": ret3,
        "ret5": ret5,
        "std_20": std_20,
        "ma5": ma5,
        "ma10": ma10,
        "ma20": ma20,
        "ma60": ma60,
        "close_pos": close_pos,
    }


def _compute_breadth_from_records(
    valid_stocks: List[Dict[str, Any]],
    date_str: str,
    source: str,
) -> Dict[str, Any]:
    """Compute cross-sectional full-market breadth from valid active A-share records."""
    if not valid_stocks:
        return {
            "date": date_str,
            "adv_ratio": np.nan,
            "median_ret": np.nan,
            "mean_ret": np.nan,
            "mean_close_pos": np.nan,
            "big_up_ratio": np.nan,
            "big_down_ratio": np.nan,
            "lu_cnt": 0,
            "ld_cnt": 0,
            "total_amount": 0.0,
            "sample_count": 0,
            "source": source,
        }

    rets = np.array([s["ret1"] for s in valid_stocks], dtype=np.float64)
    cps = np.array(
        [s["close_pos"] if (s["close_pos"] is not None and math.isfinite(s["close_pos"])) else np.nan for s in valid_stocks],
        dtype=np.float64,
    )
    amts = np.array([s["amount"] for s in valid_stocks], dtype=np.float64)
    finite_mask = np.isfinite(rets)
    rets_valid = rets[finite_mask]
    n = len(rets_valid)

    adv_ratio = float(np.mean(rets_valid > 0.0)) if n > 0 else np.nan
    median_ret = float(np.median(rets_valid)) if n > 0 else np.nan
    mean_ret = float(np.mean(rets_valid)) if n > 0 else np.nan
    big_up_ratio = float(np.mean(rets_valid >= 0.05)) if n > 0 else np.nan
    big_down_ratio = float(np.mean(rets_valid <= -0.05)) if n > 0 else np.nan

    cp_valid = cps[np.isfinite(cps)]
    mean_close_pos = float(np.mean(cp_valid)) if len(cp_valid) > 0 else np.nan

    lu_cnt = int(sum(1 for s in valid_stocks if s.get("is_limit_up")))
    ld_cnt = int(sum(1 for s in valid_stocks if s.get("is_limit_down")))
    total_amount = float(np.nansum(amts))

    return {
        "date": date_str,
        "adv_ratio": round(adv_ratio, 6) if math.isfinite(adv_ratio) else None,
        "median_ret": round(median_ret, 6) if math.isfinite(median_ret) else None,
        "mean_ret": round(mean_ret, 6) if math.isfinite(mean_ret) else None,
        "mean_close_pos": round(mean_close_pos, 6) if math.isfinite(mean_close_pos) else None,
        "big_up_ratio": round(big_up_ratio, 6) if math.isfinite(big_up_ratio) else None,
        "big_down_ratio": round(big_down_ratio, 6) if math.isfinite(big_down_ratio) else None,
        "lu_cnt": lu_cnt,
        "ld_cnt": ld_cnt,
        "total_amount": round(total_amount, 2),
        "sample_count": int(n),
        "source": source,
    }


def _build_stock_record(
    *,
    qq_code: str,
    name: str,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    prev_close: float,
    volume: float,
    amount: float,
    turnover: float,
    mcap_yi: float = 0.0,
    nmc_yi: float = 0.0,
    allow_kc: bool = False,
    allow_cyb: bool = True,
    min_amount: float = DEFAULT_MIN_AMOUNT,
    min_price: float = DEFAULT_MIN_PRICE,
    extra: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    """Build normalized stock snapshot record with strict limit-up and permission flags."""
    binfo = classify_board(qq_code)
    if not binfo["is_valid_a_share"]:
        return None
    if not (math.isfinite(close_p) and math.isfinite(prev_close) and close_p > 0 and prev_close > 0):
        return None
    if not (math.isfinite(volume) and volume > 0 and math.isfinite(amount) and amount > 0):
        return None

    ret1 = (close_p - prev_close) / prev_close
    close_pos = (close_p - low_p) / (high_p - low_p) if (math.isfinite(high_p) and math.isfinite(low_p) and (high_p - low_p) > 1e-8) else np.nan
    limit_thresh = 0.194 if binfo["is_20cm"] else 0.094
    is_limit_up = bool((ret1 >= limit_thresh) and math.isfinite(high_p) and (close_p >= high_p * 0.998))
    is_limit_down = bool((ret1 <= -limit_thresh) and math.isfinite(low_p) and (close_p <= low_p * 1.002))

    allowed_by_perm = (
        binfo["is_mainboard"]
        or (allow_cyb and binfo["is_cyb"])
        or (allow_kc and binfo["is_kc"])
    )
    tradable = bool(
        allowed_by_perm
        and (amount >= min_amount)
        and (close_p > min_price)
        and (not is_limit_up)
    )

    rec: Dict[str, Any] = {
        "symkey": binfo["symkey"],
        "code": binfo["code"],
        "qq_code": binfo["qq_code"],
        "name": str(name).strip(),
        "board": binfo["board"],
        "is_mainboard": binfo["is_mainboard"],
        "is_cyb": binfo["is_cyb"],
        "is_kc": binfo["is_kc"],
        "is_20cm": binfo["is_20cm"],
        "open": float(open_p) if math.isfinite(open_p) else float(close_p),
        "high": float(high_p) if math.isfinite(high_p) else float(close_p),
        "low": float(low_p) if math.isfinite(low_p) else float(close_p),
        "close": float(close_p),
        "prev_close": float(prev_close),
        "volume": float(volume),
        "amount": float(amount),
        "turnover": float(turnover) if math.isfinite(turnover) else 0.0,
        "mcap_yi": float(mcap_yi) if math.isfinite(mcap_yi) else 0.0,
        "nmc_yi": float(nmc_yi) if math.isfinite(nmc_yi) else 0.0,
        "ret1": float(ret1),
        "close_pos": float(close_pos) if math.isfinite(close_pos) else np.nan,
        "is_limit_up": is_limit_up,
        "is_limit_down": is_limit_down,
        "allowed_by_perm": allowed_by_perm,
        "tradable": tradable,
    }
    if extra:
        rec.update(extra)
    return rec


# =============================================================================
# 1. Dynamic All-A-Share Live Snapshot (Sina HQNodeData + Eastmoney Fallback)
# =============================================================================
def _fetch_sina_page(page: int, num: int = 100) -> List[Dict[str, Any]]:
    url = SINA_HQ_NODE_URL.format(page=page, num=num)
    # Gentle jitter to avoid triggering Sina WAF
    time.sleep(random.uniform(0.02, 0.08))
    txt = _http_get_text(url, headers=SINA_HEADERS, timeout=12.0, retries=3, backoff=0.8)
    txt_s = txt.strip()
    if not txt_s or txt_s == "null":
        return []
    data = json.loads(txt_s)
    return data if isinstance(data, list) else []


def _fetch_sina_all_raw(max_workers: int = 4) -> List[Dict[str, Any]]:
    """Paginate through Sina HQNodeData node=hs_a with polite concurrency and retry fallback."""
    page_size = 100
    total_pages = 0
    try:
        cnt_raw = _http_get_text(SINA_HQ_COUNT_URL, headers=SINA_HEADERS, timeout=10.0, retries=2)
        total_cnt = int(json.loads(cnt_raw))
        total_pages = math.ceil(total_cnt / page_size) + 1  # +1 safety buffer
    except Exception:
        total_pages = 60

    items_by_sym: Dict[str, Dict[str, Any]] = {}
    failed_pages: List[int] = []

    with ThreadPoolExecutor(max_workers=max(1, min(max_workers, 6))) as ex:
        futs = {ex.submit(_fetch_sina_page, p, page_size): p for p in range(1, total_pages + 1)}
        for fut in as_completed(futs):
            p = futs[fut]
            try:
                rows = fut.result()
                for it in rows:
                    sym = it.get("symbol")
                    if sym:
                        # Keep highest-amount record if a stock shifted page boundary during live fetch
                        prev = items_by_sym.get(sym)
                        if prev is None or _safe_float(it.get("amount"), 0.0) > _safe_float(prev.get("amount"), 0.0):
                            items_by_sym[sym] = it
            except Exception:
                failed_pages.append(p)

    # Sequential polite retry for any failed pages
    if failed_pages:
        for p in sorted(failed_pages):
            time.sleep(0.35)
            try:
                rows = _fetch_sina_page(p, page_size)
                for it in rows:
                    sym = it.get("symbol")
                    if sym and sym not in items_by_sym:
                        items_by_sym[sym] = it
            except Exception:
                continue

    return list(items_by_sym.values())


def _fetch_eastmoney_all_raw() -> List[Dict[str, Any]]:
    """Fallback All-A-Share snapshot via Eastmoney clist API if Sina is unavailable."""
    page_size = 100
    all_rows: Dict[str, Dict[str, Any]] = {}
    for page in range(1, 70):
        url = EASTMONEY_CLIST_URL.format(page=page, num=page_size)
        txt = _http_get_text(url, headers=TENCENT_HEADERS, timeout=10.0, retries=2)
        obj = json.loads(txt)
        diff = ((obj.get("data") or {}).get("diff")) or []
        if not diff:
            break
        for r in diff:
            code = str(r.get("f12", "")).strip()
            mkt = r.get("f13")
            if not code or len(code) != 6:
                continue
            prefix = "sh" if mkt == 1 else "sz"
            sym = f"{prefix}{code}"
            all_rows[sym] = {
                "symbol": sym,
                "code": code,
                "name": str(r.get("f14", "")),
                "trade": _safe_float(r.get("f2"), 0.0),
                "settlement": _safe_float(r.get("f18"), 0.0),
                "open": _safe_float(r.get("f17"), 0.0),
                "high": _safe_float(r.get("f15"), 0.0),
                "low": _safe_float(r.get("f16"), 0.0),
                "volume": _safe_float(r.get("f5"), 0.0) * 100.0,
                "amount": _safe_float(r.get("f6"), 0.0),
                "turnoverratio": _safe_float(r.get("f8"), 0.0),
                "mktcap": _safe_float(r.get("f20"), 0.0) / 10000.0,
                "nmc": _safe_float(r.get("f21"), 0.0) / 10000.0,
            }
        if len(diff) < page_size:
            break
    return list(all_rows.values())


def fetch_all_a_snapshot(
    allow_kc: bool = False,
    allow_cyb: bool = True,
    min_amount: float = DEFAULT_MIN_AMOUNT,
    min_price: float = DEFAULT_MIN_PRICE,
    max_workers: int = 4,
    sync_breadth: bool = True,
) -> Dict[str, Any]:
    """
    Dynamically fetch the live/latest full A-share market snapshot (zero hardcoded stock list).

    Args:
        allow_kc: Allow STAR Market (68*) in `candidates` (default False).
        allow_cyb: Allow ChiNext (30*) in `candidates` (default True).
        min_amount: Liquidity floor in CNY for `candidates` (default 1.5e8).
        min_price: Minimum close price in CNY for `candidates` (default 2.0).
        max_workers: Concurrent Sina pagination workers (default 4).
        sync_breadth: If True, updates `v4_cache/breadth_history.json` and attaches
                      `prev_adv_ratio` (t-1) and `median_ret_3d` (t-2..t) to `breadth`.

    Returns:
        dict with keys: `date`, `source`, `fetched_at`, `permissions`, `breadth`,
        `stats`, `all_valid`, `candidates`.
    """
    _ensure_cache_dirs()
    snap_date = get_latest_trading_date()
    source = "sina_full_a"
    raw_items = _fetch_sina_all_raw(max_workers=max_workers)
    if len(raw_items) < 1000:
        # Fallback to Eastmoney if Sina returned abnormally few stocks
        em_items = _fetch_eastmoney_all_raw()
        if len(em_items) > len(raw_items):
            raw_items = em_items
            source = "eastmoney_full_a"

    if not raw_items:
        raise RuntimeError("Failed to fetch All-A-Share snapshot from both Sina and Eastmoney.")

    all_valid: List[Dict[str, Any]] = []
    excluded_st = 0
    excluded_bse = 0
    excluded_suspended = 0
    board_counts = {"mainboard": 0, "cyb": 0, "kc": 0}

    for it in raw_items:
        sym = str(it.get("symbol", "")).strip().lower()
        name = str(it.get("name", "")).strip()
        binfo = classify_board(sym)
        if binfo["is_bse"]:
            excluded_bse += 1
            continue
        if not binfo["is_valid_a_share"]:
            continue
        if is_st_or_delisted(name):
            excluded_st += 1
            continue

        rec = _build_stock_record(
            qq_code=sym,
            name=name,
            open_p=_safe_float(it.get("open"), np.nan),
            high_p=_safe_float(it.get("high"), np.nan),
            low_p=_safe_float(it.get("low"), np.nan),
            close_p=_safe_float(it.get("trade"), np.nan),
            prev_close=_safe_float(it.get("settlement"), np.nan),
            volume=_safe_float(it.get("volume"), 0.0),
            amount=_safe_float(it.get("amount"), 0.0),
            turnover=_safe_float(it.get("turnoverratio"), 0.0),
            mcap_yi=_safe_float(it.get("mktcap"), 0.0) / 10000.0,
            nmc_yi=_safe_float(it.get("nmc"), 0.0) / 10000.0,
            allow_kc=allow_kc,
            allow_cyb=allow_cyb,
            min_amount=min_amount,
            min_price=min_price,
        )
        if rec is None:
            excluded_suspended += 1
            continue
        all_valid.append(rec)
        board_counts[rec["board"]] += 1

    # Sort all_valid & candidates by amount descending
    all_valid.sort(key=lambda r: r["amount"], reverse=True)
    candidates = [r for r in all_valid if r["tradable"]]

    # Full-market breadth from ALL valid A-shares (60*/00*/30*/68*, excluding ST/delisted/BSE)
    breadth = _compute_breadth_from_records(all_valid, date_str=snap_date, source=source)

    # Save top-500 active universe metadata dynamically (for future historical bootstrap if needed)
    _save_dynamic_bootstrap_meta(all_valid[:BOOTSTRAP_UNIVERSE_SIZE], snap_date)

    if sync_breadth:
        _upsert_breadth_record(snap_date, breadth, overwrite_same_source=True)
        hist = ensure_breadth_history(snap_date, min_lookback_days=5)
        breadth = _attach_rolling_breadth_fields(breadth, snap_date, hist)
    else:
        hist = load_breadth_history()
        breadth = _attach_rolling_breadth_fields(breadth, snap_date, hist)

    stats = {
        "raw_count": len(raw_items),
        "valid_count": len(all_valid),
        "excluded_st": excluded_st,
        "excluded_bse": excluded_bse,
        "excluded_suspended": excluded_suspended,
        "board_counts": board_counts,
        "tradable_count": len(candidates),
        "tradable_mainboard_count": sum(1 for r in candidates if r["is_mainboard"]),
        "tradable_cyb_count": sum(1 for r in candidates if r["is_cyb"]),
        "tradable_kc_count": sum(1 for r in candidates if r["is_kc"]),
    }

    return {
        "date": snap_date,
        "source": source,
        "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "permissions": {"allow_kc": bool(allow_kc), "allow_cyb": bool(allow_cyb)},
        "breadth": breadth,
        "stats": stats,
        "all_valid": all_valid,
        "candidates": candidates,
    }


def _save_dynamic_bootstrap_meta(top_stocks: List[Dict[str, Any]], asof_date: str) -> None:
    if len(top_stocks) < 200:
        return
    meta = {
        "asof_date": asof_date,
        "count": len(top_stocks),
        "stocks": {
            s["symkey"]: {
                "symkey": s["symkey"],
                "qq_code": s["qq_code"],
                "name": s["name"],
                "mcap_yi": round(s.get("mcap_yi", 0.0), 2),
                "nmc_yi": round(s.get("nmc_yi", 0.0), 2),
            }
            for s in top_stocks
        },
    }
    try:
        _atomic_write_json(BOOTSTRAP_UNIVERSE_FILE, meta)
    except Exception:
        pass


# =============================================================================
# 2. Forward-Adjusted Daily K-line Batch Fetcher (Tencent newfqkline)
# =============================================================================
def _normalize_snapshot_map(
    live_snapshot_map: Optional[Union[Dict[str, Dict[str, Any]], List[Dict[str, Any]]]],
) -> Dict[str, Dict[str, Any]]:
    if not live_snapshot_map:
        return {}
    if isinstance(live_snapshot_map, dict):
        return {qq_to_symkey(k): v for k, v in live_snapshot_map.items()}
    if isinstance(live_snapshot_map, list):
        return {qq_to_symkey(r["symkey"]): r for r in live_snapshot_map if "symkey" in r}
    return {}


def _merge_live_bar(
    bars: List[Dict[str, Any]],
    snap: Dict[str, Any],
    snap_date: str,
) -> List[Dict[str, Any]]:
    """Merge today's live intraday snapshot as the latest bar in-memory without mutating cache."""
    c = _safe_float(snap.get("close"), np.nan)
    o = _safe_float(snap.get("open"), c)
    h = _safe_float(snap.get("high"), c)
    l = _safe_float(snap.get("low"), c)
    vol = _safe_float(snap.get("volume"), 0.0)
    amt = _safe_float(snap.get("amount"), 0.0)
    turn = _safe_float(snap.get("turnover"), 0.0)
    if not (math.isfinite(c) and c > 0 and vol > 0):
        return bars

    live_bar = {
        "date": snap_date,
        "open": round(o, 4),
        "high": round(h, 4),
        "low": round(l, 4),
        "close": round(c, 4),
        "volume": float(vol),
        "turnover": float(turn),
        "amount": float(amt),
    }
    out = [b for b in bars if b["date"] < snap_date]
    out.append(live_bar)
    return out


def _read_cached_kline(symkey: str) -> Tuple[Optional[List[Dict[str, Any]]], float]:
    """Read kline from v4_cache/kline (or fallback seed from legacy h2 kline if present)."""
    cache_path = os.path.join(KLINE_CACHE_DIR, f"{symkey}.json")
    if os.path.exists(cache_path):
        try:
            mtime = os.path.getmtime(cache_path)
            with open(cache_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list) and data:
                return data, mtime
        except Exception:
            pass
    legacy_path = os.path.join(LEGACY_H2_KLINE_DIR, f"{symkey}.json")
    if os.path.exists(legacy_path):
        try:
            mtime = os.path.getmtime(legacy_path)
            with open(legacy_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list) and data:
                return data, mtime
        except Exception:
            pass
    return None, 0.0


def _fetch_single_kline(
    symkey: str,
    end_date: str,
    lookback_days: int,
    live_snap: Optional[Dict[str, Any]],
    latest_trading_date: str,
    use_cache: bool,
) -> Tuple[str, List[Dict[str, Any]]]:
    sym = qq_to_symkey(symkey)
    qq_code = symkey_to_qq(sym)
    cache_path = os.path.join(KLINE_CACHE_DIR, f"{sym}.json")

    now_dt = datetime.now()
    today_str = now_dt.strftime("%Y-%m-%d")
    is_intraday_today = (end_date == today_str) and ((now_dt.hour, now_dt.minute) < (15, 10))

    # Determine if disk cache satisfies [end_date - lookback_days .. end_date]
    bars: Optional[List[Dict[str, Any]]] = None
    need_fetch = True

    if use_cache:
        cached_bars, mtime = _read_cached_kline(sym)
        if cached_bars:
            bars_le_end = [b for b in cached_bars if b["date"] <= end_date]
            last_cached_date = cached_bars[-1]["date"]
            # If live_snap is provided for end_date, we only need cached history up to prev trading day!
            if live_snap is not None and end_date == latest_trading_date:
                prev_td = get_prev_trading_date(end_date, 1) or end_date
                date_ok = last_cached_date >= prev_td
            else:
                date_ok = (last_cached_date >= end_date) and (not is_intraday_today)
            # Also accept recently-fetched cache (< 4h) for suspended/IPO stocks with fewer bars
            len_ok = (len(bars_le_end) >= lookback_days) or ((time.time() - mtime) < 14400)
            if date_ok and len_ok:
                bars = cached_bars
                need_fetch = False

    if need_fetch:
        end_dt = datetime.strptime(max(end_date, latest_trading_date), "%Y-%m-%d")
        cal_span = max(int(lookback_days * 1.85) + 45, 240)
        start_str = (end_dt - timedelta(days=cal_span)).strftime("%Y-%m-%d")
        fetch_end = max(end_date, latest_trading_date)
        req_count = max(lookback_days + 50, 160)
        try:
            fetched, _ = _fetch_tencent_kline_raw(qq_code, start_str, fetch_end, count=req_count, retries=3)
            if fetched:
                bars = fetched
                # Persist only closed bars (avoid writing unclosed intraday bar as final cache)
                to_save = fetched
                if is_intraday_today and fetched[-1]["date"] == today_str:
                    to_save = fetched[:-1]
                if to_save:
                    _atomic_write_json(cache_path, to_save)
        except Exception:
            # Graceful fallback to whatever cache we had
            cached_bars, _ = _read_cached_kline(sym)
            bars = cached_bars or []

    bars = bars or []
    # Strictly filter <= end_date (zero look-ahead bias!)
    bars = [b for b in bars if b["date"] <= end_date]

    # Merge live intraday snapshot if end_date matches latest_trading_date and live_snap provided
    if live_snap is not None and end_date == latest_trading_date:
        bars = _merge_live_bar(bars, live_snap, end_date)

    if lookback_days > 0 and len(bars) > lookback_days:
        bars = bars[-lookback_days:]

    return sym, bars


def fetch_kline_batch(
    symkeys: Iterable[str],
    end_date: Optional[str] = None,
    lookback_days: int = 120,
    live_snapshot_map: Optional[Union[Dict[str, Dict[str, Any]], List[Dict[str, Any]]]] = None,
    max_workers: int = 12,
    use_cache: bool = True,
) -> Dict[str, List[Dict[str, Any]]]:
    """
    Batch-fetch forward-adjusted (qfq) daily K-lines via Tencent `newfqkline`.

    Args:
        symkeys: Iterable of stock/index symkeys (e.g. '300308.XSHE', '600519.XSHG', 'sh600519').
        end_date: Inclusive upper bound date 'YYYY-MM-DD' (defaults to latest trading date).
                  Returned bars are strictly filtered to `date <= end_date` (zero look-ahead).
        lookback_days: Number of trading bars to return per symbol (default 120).
        live_snapshot_map: Optional dict {symkey: snapshot_dict} or list of snapshot dicts from
                           `fetch_all_a_snapshot`. When `end_date` is the latest trading date,
                           merges live intraday bar in-memory as the latest bar.
        max_workers: ThreadPoolExecutor workers (default 12).
        use_cache: Read/write `v4_cache/kline/{symkey}.json` (default True).

    Returns:
        Dict[symkey, list[bar_dict]] where each bar has:
        {date, open, high, low, close, volume (shares), turnover (%), amount (CNY)}.
    """
    _ensure_cache_dirs()
    latest_td = get_latest_trading_date()
    target_end = end_date or latest_td
    snap_map = _normalize_snapshot_map(live_snapshot_map)

    unique_syms = list(dict.fromkeys(qq_to_symkey(s) for s in symkeys if s))
    if not unique_syms:
        return {}

    results: Dict[str, List[Dict[str, Any]]] = {}
    workers = max(1, min(max_workers, len(unique_syms)))
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [
            ex.submit(
                _fetch_single_kline,
                sym,
                target_end,
                lookback_days,
                snap_map.get(sym),
                latest_td,
                use_cache,
            )
            for sym in unique_syms
        ]
        for fut in as_completed(futs):
            sym, bars = fut.result()
            results[sym] = bars

    return results


def enrich_candidates_with_kline(
    candidates: List[Dict[str, Any]],
    end_date: str,
    lookback_days: int = 60,
    max_workers: int = 12,
    use_cache: bool = True,
) -> List[Dict[str, Any]]:
    """
    Attach K-line derived indicators (`ret3`, `ret5`, `std_20`, `ma5`, `ma10`, `ma20`, `ma60`)
    to candidate snapshot dicts. Uses in-memory live bar merging automatically when `end_date`
    is the latest trading date.
    """
    if not candidates:
        return []
    syms = [c["symkey"] for c in candidates]
    klines = fetch_kline_batch(
        syms,
        end_date=end_date,
        lookback_days=lookback_days,
        live_snapshot_map=candidates,
        max_workers=max_workers,
        use_cache=use_cache,
    )
    enriched: List[Dict[str, Any]] = []
    for c in candidates:
        row = dict(c)
        bars = klines.get(c["symkey"]) or []
        if bars:
            ind = compute_kline_indicators(bars)
            for k in ("ret3", "ret5", "std_20", "ma5", "ma10", "ma20", "ma60"):
                row[k] = ind.get(k, np.nan)
        else:
            for k in ("ret3", "ret5", "std_20", "ma5", "ma10", "ma20", "ma60"):
                row.setdefault(k, np.nan)
        enriched.append(row)
    return enriched


# =============================================================================
# 3. Historical Breadth Persistence & Automatic Bootstrap + `--date` Support
# =============================================================================
def load_breadth_history() -> Dict[str, Dict[str, Any]]:
    """Load `v4_cache/breadth_history.json` -> dict keyed by date 'YYYY-MM-DD'."""
    _ensure_cache_dirs()
    if not os.path.exists(BREADTH_HISTORY_FILE):
        return {}
    try:
        with open(BREADTH_HISTORY_FILE, "r", encoding="utf-8") as f:
            obj = json.load(f)
        if isinstance(obj, dict) and isinstance(obj.get("records"), dict):
            return obj["records"]
        if isinstance(obj, dict):
            return {k: v for k, v in obj.items() if isinstance(v, dict) and "adv_ratio" in v}
    except Exception:
        return {}
    return {}


def _save_breadth_history(records: Dict[str, Dict[str, Any]]) -> None:
    _ensure_cache_dirs()
    ordered = {d: records[d] for d in sorted(records.keys())}
    payload = {
        "version": 1,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "count": len(ordered),
        "records": ordered,
    }
    _atomic_write_json(BREADTH_HISTORY_FILE, payload)


def _upsert_breadth_record(
    date_str: str,
    record: Dict[str, Any],
    overwrite_same_source: bool = True,
) -> None:
    with _BREADTH_LOCK:
        records = load_breadth_history()
        existing = records.get(date_str)
        new_src = record.get("source", "")
        old_src = (existing or {}).get("source", "")
        # Never downgrade a full-market Sina/Eastmoney record to a 500-stock bootstrap record
        if existing and old_src.endswith("_full_a") and not new_src.endswith("_full_a"):
            return
        if existing and not overwrite_same_source and old_src == new_src:
            return
        clean = {
            "date": date_str,
            "adv_ratio": record.get("adv_ratio"),
            "median_ret": record.get("median_ret"),
            "mean_ret": record.get("mean_ret"),
            "mean_close_pos": record.get("mean_close_pos"),
            "big_up_ratio": record.get("big_up_ratio"),
            "big_down_ratio": record.get("big_down_ratio"),
            "lu_cnt": record.get("lu_cnt"),
            "ld_cnt": record.get("ld_cnt"),
            "total_amount": record.get("total_amount"),
            "sample_count": record.get("sample_count"),
            "source": new_src,
        }
        records[date_str] = clean
        _save_breadth_history(records)


def _attach_rolling_breadth_fields(
    breadth: Dict[str, Any],
    date_str: str,
    hist: Dict[str, Dict[str, Any]],
) -> Dict[str, Any]:
    """Attach `prev_adv_ratio` (t-1) and `median_ret_3d` (sum over t-2, t-1, t)."""
    out = dict(breadth)
    d_m1 = get_prev_trading_date(date_str, 1)
    d_m2 = get_prev_trading_date(date_str, 2)

    rec_m1 = hist.get(d_m1) if d_m1 else None
    rec_m2 = hist.get(d_m2) if d_m2 else None

    prev_adv = rec_m1.get("adv_ratio") if rec_m1 else None
    out["prev_adv_ratio"] = round(float(prev_adv), 6) if (prev_adv is not None and math.isfinite(prev_adv)) else None

    m0 = out.get("median_ret")
    m1 = rec_m1.get("median_ret") if rec_m1 else None
    m2 = rec_m2.get("median_ret") if rec_m2 else None
    if all(x is not None and math.isfinite(x) for x in (m0, m1, m2)):
        out["median_ret_3d"] = round(float(m2) + float(m1) + float(m0), 6)
    else:
        out["median_ret_3d"] = None

    out["prev_trading_date"] = d_m1
    out["median_ret_3d_dates"] = [d_m2, d_m1, date_str]
    return out


def _get_active_bootstrap_universe() -> Dict[str, Dict[str, Any]]:
    """
    Obtain ~500 active high-liquidity A-shares (zero hardcoded list):
      1. If `experiments_2026h2/data/universe.json` + kline dir exist, use those symbols (local fast path).
      2. Else if `v4_cache/bootstrap_universe.json` exists, use it.
      3. Else dynamically fetch live Sina snapshot and take top 500 active A-shares by amount.
    """
    if os.path.exists(LEGACY_H2_UNIVERSE_FILE) and os.path.isdir(LEGACY_H2_KLINE_DIR):
        try:
            with open(LEGACY_H2_UNIVERSE_FILE, "r", encoding="utf-8") as f:
                meta = json.load(f)
            stocks = meta.get("stocks") or {}
            clean = {
                qq_to_symkey(sym): info
                for sym, info in stocks.items()
                if classify_board(sym)["is_valid_a_share"] and not is_st_or_delisted(info.get("name", ""))
            }
            if len(clean) >= 200:
                return clean
        except Exception:
            pass

    if os.path.exists(BOOTSTRAP_UNIVERSE_FILE):
        try:
            with open(BOOTSTRAP_UNIVERSE_FILE, "r", encoding="utf-8") as f:
                meta = json.load(f)
            stocks = meta.get("stocks") or {}
            if len(stocks) >= 200:
                return stocks
        except Exception:
            pass

    # Dynamically discover top 500 active A-shares from Sina live snapshot
    snap = fetch_all_a_snapshot(allow_kc=True, allow_cyb=True, sync_breadth=False)
    top = snap["all_valid"][:BOOTSTRAP_UNIVERSE_SIZE]
    return {
        s["symkey"]: {
            "symkey": s["symkey"],
            "qq_code": s["qq_code"],
            "name": s["name"],
            "mcap_yi": s.get("mcap_yi", 0.0),
            "nmc_yi": s.get("nmc_yi", 0.0),
        }
        for s in top
    }


def _load_universe_klines_up_to(
    universe_meta: Dict[str, Dict[str, Any]],
    target_date: str,
    lookback_days: int = 340,
) -> Dict[str, List[Dict[str, Any]]]:
    """
    Load K-lines for the ~500-stock active universe covering up to `target_date`.
    Fast path: reads directly from disk (`v4_cache/kline` or `experiments_2026h2/data/kline`)
    when already up to `target_date`; syncs missing/outdated symbols via Tencent `newfqkline`.
    """
    syms = sorted(universe_meta.keys())
    loaded: Dict[str, List[Dict[str, Any]]] = {}
    stale_syms: List[str] = []

    for sym in syms:
        bars, _ = _read_cached_kline(sym)
        if bars and bars[-1]["date"] >= target_date:
            loaded[sym] = bars
        else:
            stale_syms.append(sym)

    if stale_syms:
        fetched = fetch_kline_batch(
            stale_syms,
            end_date=target_date,
            lookback_days=lookback_days,
            max_workers=12,
            use_cache=False,
        )
        for sym, bars in fetched.items():
            if bars:
                loaded[sym] = bars

    return loaded


def _compute_panel_breadth_for_dates(
    klines: Dict[str, List[Dict[str, Any]]],
    dates: List[str],
    source: str = "bootstrap_kline_500",
) -> Dict[str, Dict[str, Any]]:
    """Vectorized cross-sectional breadth computation across all `dates` from aligned K-lines."""
    syms = sorted(klines.keys())
    T = len(dates)
    N = len(syms)
    if T == 0 or N == 0:
        return {}

    date_to_idx = {d: i for i, d in enumerate(dates)}
    is_20cm = np.array([classify_board(s)["is_20cm"] for s in syms], dtype=bool)

    high = np.full((T, N), np.nan, dtype=np.float64)
    low = np.full((T, N), np.nan, dtype=np.float64)
    close = np.full((T, N), np.nan, dtype=np.float64)
    amount = np.full((T, N), np.nan, dtype=np.float64)

    for j, sym in enumerate(syms):
        for b in klines[sym]:
            ti = date_to_idx.get(b["date"])
            if ti is not None:
                high[ti, j] = b["high"]
                low[ti, j] = b["low"]
                close[ti, j] = b["close"]
                amount[ti, j] = b["amount"]

    df_c = pd.DataFrame(close)
    ret1 = df_c.pct_change(1, fill_method=None).to_numpy()
    hl = high - low
    hl_safe = np.where(hl > 1e-8, hl, np.nan)
    close_pos = (close - low) / hl_safe

    limit_th = np.where(is_20cm, 0.194, 0.094)
    is_lu = (ret1 >= limit_th) & (close >= high * 0.998)
    is_ld = (ret1 <= -limit_th) & (close <= low * 1.002)

    out: Dict[str, Dict[str, Any]] = {}
    for ti, d in enumerate(dates):
        r_row = ret1[ti]
        valid = np.isfinite(r_row)
        cnt = int(valid.sum())
        if cnt < 50:
            continue
        rv = r_row[valid]
        cp_row = close_pos[ti]
        cp_v = cp_row[np.isfinite(cp_row)]
        out[d] = {
            "date": d,
            "adv_ratio": round(float(np.mean(rv > 0.0)), 6),
            "median_ret": round(float(np.median(rv)), 6),
            "mean_ret": round(float(np.mean(rv)), 6),
            "mean_close_pos": round(float(np.mean(cp_v)), 6) if len(cp_v) > 0 else None,
            "big_up_ratio": round(float(np.mean(rv >= 0.05)), 6),
            "big_down_ratio": round(float(np.mean(rv <= -0.05)), 6),
            "lu_cnt": int(is_lu[ti].sum()),
            "ld_cnt": int(is_ld[ti].sum()),
            "total_amount": round(float(np.nansum(amount[ti])), 2),
            "sample_count": cnt,
            "source": source,
        }
    return out


def ensure_breadth_history(
    target_date: str,
    min_lookback_days: int = 5,
) -> Dict[str, Dict[str, Any]]:
    """
    Ensure `v4_cache/breadth_history.json` contains `target_date` and at least `min_lookback_days`
    prior trading days (so `prev_adv_ratio` and `median_ret_3d` are always accurate).
    Automatically bootstraps missing dates from the active ~500-stock universe K-lines.
    """
    all_dates = get_trading_dates(start_date="2025-08-25")
    valid_dates = [d for d in all_dates if d <= target_date]
    if not valid_dates:
        raise ValueError(f"No trading dates found on or before {target_date}.")

    needed_window = valid_dates[-max(min_lookback_days, 3):]
    hist = load_breadth_history()
    missing = [d for d in needed_window if d not in hist]
    if not missing:
        return hist

    # Bootstrap all missing dates up to target_date in one fast vectorized pass
    universe_meta = _get_active_bootstrap_universe()
    klines = _load_universe_klines_up_to(universe_meta, target_date=valid_dates[-1], lookback_days=340)
    computed = _compute_panel_breadth_for_dates(klines, valid_dates, source="bootstrap_kline_500")

    with _BREADTH_LOCK:
        hist = load_breadth_history()
        changed = False
        for d, rec in computed.items():
            existing = hist.get(d)
            if existing is None:
                hist[d] = rec
                changed = True
            elif not str(existing.get("source", "")).endswith("_full_a"):
                # Keep existing bootstrap unless missing fields
                if existing.get("mean_close_pos") is None:
                    hist[d] = rec
                    changed = True
        if changed:
            _save_breadth_history(hist)
    return hist


def get_market_snapshot_for_date(
    target_date: Optional[str] = None,
    allow_kc: bool = False,
    allow_cyb: bool = True,
    min_amount: float = DEFAULT_MIN_AMOUNT,
    min_price: float = DEFAULT_MIN_PRICE,
) -> Dict[str, Any]:
    """
    Unified market snapshot entrypoint for BOTH live runs and historical `--date YYYY-MM-DD` runs.

    - If `target_date` is None or equals `get_latest_trading_date()`:
      Fetches the live/latest dynamic All-A-Share snapshot via Sina (`fetch_all_a_snapshot`),
      syncs `breadth_history.json`, and attaches `prev_adv_ratio` and `median_ret_3d`.
    - If `target_date` is a historical trading date (< latest_trading_date):
      Reconstructs the exact look-ahead-free market snapshot & tradable candidates on `target_date`
      from the dynamic ~500-stock active universe K-lines (strictly bars <= `target_date`),
      ensures `breadth_history.json` is bootstrapped, and attaches `prev_adv_ratio` and `median_ret_3d`.
      Historical candidates ALSO come pre-populated with `ret3`, `ret5`, `std_20`, `ma5`, `ma20`, `ma60`.

    Returns:
        Normalized snapshot dict with identical top-level schema as `fetch_all_a_snapshot`.
    """
    _ensure_cache_dirs()
    all_dates = get_trading_dates(start_date="2025-08-25")
    latest_td = all_dates[-1]

    if target_date is None or target_date == latest_td:
        return fetch_all_a_snapshot(
            allow_kc=allow_kc,
            allow_cyb=allow_cyb,
            min_amount=min_amount,
            min_price=min_price,
            sync_breadth=True,
        )

    # Validate target_date is an A-share trading day
    if target_date not in all_dates:
        prior = [d for d in all_dates if d < target_date]
        hint = prior[-1] if prior else "none"
        raise ValueError(
            f"Date {target_date} is not an A-share trading day (latest: {latest_td}, nearest prior: {hint})."
        )

    # Historical reconstruction (strictly <= target_date, zero look-ahead!)
    universe_meta = _get_active_bootstrap_universe()
    klines = _load_universe_klines_up_to(universe_meta, target_date=target_date, lookback_days=340)
    hist = ensure_breadth_history(target_date, min_lookback_days=5)

    all_valid: List[Dict[str, Any]] = []
    excluded_st = 0
    excluded_bse = 0
    excluded_suspended = 0
    board_counts = {"mainboard": 0, "cyb": 0, "kc": 0}

    for sym, meta in universe_meta.items():
        binfo = classify_board(sym)
        if binfo["is_bse"]:
            excluded_bse += 1
            continue
        if not binfo["is_valid_a_share"]:
            continue
        name = meta.get("name", sym)
        if is_st_or_delisted(name):
            excluded_st += 1
            continue

        bars_raw = klines.get(sym) or []
        bars = [b for b in bars_raw if b["date"] <= target_date]
        if len(bars) < 2 or bars[-1]["date"] != target_date:
            excluded_suspended += 1
            continue

        ind = compute_kline_indicators(bars)
        rec = _build_stock_record(
            qq_code=binfo["qq_code"],
            name=name,
            open_p=ind["open"],
            high_p=ind["high"],
            low_p=ind["low"],
            close_p=ind["close"],
            prev_close=ind["prev_close"],
            volume=ind["volume"],
            amount=ind["amount"],
            turnover=ind["turnover"],
            mcap_yi=_safe_float(meta.get("mcap_yi"), 0.0),
            nmc_yi=_safe_float(meta.get("nmc_yi"), 0.0),
            allow_kc=allow_kc,
            allow_cyb=allow_cyb,
            min_amount=min_amount,
            min_price=min_price,
            extra={
                "ret3": ind["ret3"],
                "ret5": ind["ret5"],
                "std_20": ind["std_20"],
                "ma5": ind["ma5"],
                "ma10": ind["ma10"],
                "ma20": ind["ma20"],
                "ma60": ind["ma60"],
            },
        )
        if rec is None:
            excluded_suspended += 1
            continue
        all_valid.append(rec)
        board_counts[rec["board"]] += 1

    all_valid.sort(key=lambda r: r["amount"], reverse=True)
    candidates = [r for r in all_valid if r["tradable"]]

    # Prefer recorded full-market breadth in history if this date was previously run live;
    # otherwise compute from the historical universe panel.
    if target_date in hist and str(hist[target_date].get("source", "")).endswith("_full_a"):
        breadth = dict(hist[target_date])
    else:
        breadth = _compute_breadth_from_records(all_valid, date_str=target_date, source="historical_kline_500")
        _upsert_breadth_record(target_date, breadth, overwrite_same_source=False)
        hist = load_breadth_history()

    breadth = _attach_rolling_breadth_fields(breadth, target_date, hist)

    stats = {
        "raw_count": len(universe_meta),
        "valid_count": len(all_valid),
        "excluded_st": excluded_st,
        "excluded_bse": excluded_bse,
        "excluded_suspended": excluded_suspended,
        "board_counts": board_counts,
        "tradable_count": len(candidates),
        "tradable_mainboard_count": sum(1 for r in candidates if r["is_mainboard"]),
        "tradable_cyb_count": sum(1 for r in candidates if r["is_cyb"]),
        "tradable_kc_count": sum(1 for r in candidates if r["is_kc"]),
    }

    return {
        "date": target_date,
        "source": "historical_kline_500",
        "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "permissions": {"allow_kc": bool(allow_kc), "allow_cyb": bool(allow_cyb)},
        "breadth": breadth,
        "stats": stats,
        "all_valid": all_valid,
        "candidates": candidates,
    }


# =============================================================================
# CLI Self-Test
# =============================================================================
if __name__ == "__main__":
    t_start = time.time()
    print("=== v4_data.py Self-Test ===")

    latest_td = get_latest_trading_date()
    print(f"[1] Latest trading date (Tencent sh000001): {latest_td}")
    print(f"    Prev trading date: {get_prev_trading_date(latest_td, 1)}, t-2: {get_prev_trading_date(latest_td, 2)}")

    t0 = time.time()
    live_snap = fetch_all_a_snapshot(allow_kc=False, allow_cyb=True)
    dt_live = time.time() - t0
    b = live_snap["breadth"]
    st = live_snap["stats"]
    kc_in_cands = [c["symkey"] for c in live_snap["candidates"] if c["code"].startswith("68")]
    bse_in_cands = [c["symkey"] for c in live_snap["candidates"] if c["code"].startswith(("8", "4", "92"))]
    st_in_cands = [c["symkey"] for c in live_snap["candidates"] if is_st_or_delisted(c["name"])]
    assert len(kc_in_cands) == 0, f"STAR 68* leaked into candidates: {kc_in_cands[:5]}"
    assert len(bse_in_cands) == 0, f"BSE leaked into candidates: {bse_in_cands[:5]}"
    assert len(st_in_cands) == 0, f"ST leaked into candidates: {st_in_cands[:5]}"

    print(f"\n[2] Live All-A-Share Snapshot ({live_snap['date']}, source={live_snap['source']}, {dt_live:.2f}s):")
    print(f"    Raw={st['raw_count']}, Valid={st['valid_count']}, ST={st['excluded_st']}, BSE={st['excluded_bse']}, Susp={st['excluded_suspended']}")
    print(f"    Board valid counts: {st['board_counts']}")
    print(f"    Tradable (allow_kc=False, allow_cyb=True): {st['tradable_count']} "
          f"(Mainboard={st['tradable_mainboard_count']}, CYB={st['tradable_cyb_count']}, KC={st['tradable_kc_count']})")
    print(f"    Breadth: adv_ratio={b['adv_ratio']:.4f}, prev_adv_ratio={b['prev_adv_ratio']}, "
          f"median_ret={b['median_ret']:.6f}, median_ret_3d={b['median_ret_3d']}, "
          f"mean_close_pos={b['mean_close_pos']:.4f}, big_down={b['big_down_ratio']:.4f}, "
          f"lu={b['lu_cnt']}, ld={b['ld_cnt']}, amt={b['total_amount']/1e8:.1f}亿")

    t1 = time.time()
    sample_syms = [c["symkey"] for c in live_snap["candidates"][:10]]
    klines = fetch_kline_batch(sample_syms, end_date=latest_td, lookback_days=60, live_snapshot_map=live_snap["candidates"])
    dt_kl = time.time() - t1
    print(f"\n[3] K-line Batch Fetch (10 stocks, {dt_kl:.2f}s):")
    for sym in sample_syms[:3]:
        bars = klines[sym]
        ind = compute_kline_indicators(bars)
        print(f"    {sym}: {len(bars)} bars ({bars[0]['date']}..{bars[-1]['date']}), "
              f"close={ind['close']}, ret1={ind['ret1']*100:+.2f}%, ret3={ind['ret3']*100:+.2f}%, std_20={ind['std_20']:.4f}")

    t2 = time.time()
    hist_snap = get_market_snapshot_for_date("2026-11-12", allow_kc=False, allow_cyb=True)
    dt_hist = time.time() - t2
    hb = hist_snap["breadth"]
    hst = hist_snap["stats"]
    assert all(not c["code"].startswith("68") for c in hist_snap["candidates"]), "68* leaked in historical snapshot!"
    print(f"\n[4] Historical Snapshot 2026-11-12 ({dt_hist:.2f}s, source={hist_snap['source']}):")
    print(f"    Valid={hst['valid_count']}, Tradable={hst['tradable_count']} "
          f"(Mainboard={hst['tradable_mainboard_count']}, CYB={hst['tradable_cyb_count']}, KC={hst['tradable_kc_count']})")
    print(f"    Breadth: adv_ratio={hb['adv_ratio']:.4f}, prev_adv_ratio={hb['prev_adv_ratio']}, "
          f"median_ret={hb['median_ret']:.6f}, median_ret_3d={hb['median_ret_3d']}, "
          f"mean_close_pos={hb['mean_close_pos']:.4f}")

    print(f"\nAll self-tests PASSED in {time.time() - t_start:.2f}s.")
