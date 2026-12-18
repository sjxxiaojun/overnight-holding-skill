"""Build a 14:30 A-share signal panel from historical data, without outcome columns."""

from __future__ import annotations

import argparse
from datetime import date, timedelta
import json
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd


CACHE = Path(__file__).resolve().parents[2] / "market_data"
ORIGINAL_ROSTER = CACHE.parent / "research" / "universe.csv"
ETF = "510210"
WINDOWS = (5, 15, 30)
LOOKBACK = 20
START = "2020-01-01"
END = "2026-08-06"


def summarize_minutes(db, paths, start, end):
    """Return one row per valid signal prefix from raw Neigezhu minute parquet.

    Dates are inclusive Shanghai trading dates. Labels end at 14:29; 09:30 is
    the published opening auction. Volume is in shares and turnover in yuan.
    Recent signed amounts use the sign of consecutive vendor bar closes.
    """
    windows = []
    for window in WINDOWS:
        earlier = 31 - window
        indexes = f"range({earlier + 1}, 32)"
        windows.extend([
            f"signal_price / recent_close[{earlier}] - 1 as momentum_{window}m",
            f"list_sum(recent_amount[{earlier + 1}:31]) as amount_{window}m",
            f"list_max(recent_high[{earlier + 1}:31]) / "
            f"list_min(recent_low[{earlier + 1}:31]) - 1 as range_{window}m",
            f"list_sum(list_transform({indexes}, lambda i: "
            f"sign(recent_close[i] - recent_close[i - 1]) * recent_amount[i])) as signed_amount_{window}m",
            f"sqrt(list_sum(list_transform({indexes}, lambda i: "
            f"pow(ln(recent_close[i] / recent_close[i - 1]), 2)))) as volatility_{window}m",
        ])
    return db.sql(f"""
        with prices as (
            select timestamp, timestamp::date as day, timestamp::time as label, symbol as code,
                   round(open, if(symbol='{ETF}', 3, 2)) as open,
                   round(high, if(symbol='{ETF}', 3, 2)) as high,
                   round(low, if(symbol='{ETF}', 3, 2)) as low,
                   round(close, if(symbol='{ETF}', 3, 2)) as close,
                   volume, turnover as amount
            from read_parquet(?)
            where timestamp >= ?::date and timestamp < ?::date + interval '1 day'
              and timestamp::time <= time '14:29'
        ), prefix as (
            select day, code,
                first(open order by label) filter (volume > 0) as open,
                max(high) filter (volume > 0) as high,
                min(low) filter (volume > 0) as low,
                last(close order by label) as signal_price,
                sum(volume)::double as volume, fsum(amount) as amount,
                count(*) as prefix_bars,
                list(if(close > 0, close, null) order by label)
                    filter (label >= time '13:59') as recent_close,
                list(amount order by label) filter (label >= time '13:59') as recent_amount,
                list(if(volume > 0, high, null) order by label)
                    filter (label >= time '13:59') as recent_high,
                list(if(volume > 0, low, null) order by label)
                    filter (label >= time '13:59') as recent_low
            from prices group by day, code
            having count(*) = 210 and count(distinct label) = 210
                and countif((label not between time '09:30' and time '11:30'
                         and label not between time '13:01' and time '14:29')
                         or timestamp <> date_trunc('minute', timestamp)) = 0
                and last(volume order by label) > 0
                and countif(volume is null or amount is null or not isfinite(amount)
                           or volume < 0 or amount < 0 or (volume=0 and amount<>0)) = 0
                and countif(volume > 0 and (not coalesce(low > 0 and high >= low
                    and isfinite(low) and isfinite(high) and open between low and high
                    and close between low and high and amount > 0, false))) = 0
        )
        select day, code, open, high, low, signal_price, volume, amount, prefix_bars,
               amount / volume as vwap, signal_price / (amount / volume) - 1 as vwap_distance,
               {', '.join(windows)}
        from prefix
    """, params=[[str(path) for path in paths], str(start), str(end)])


def _calendar(db, cache, start, end):
    sources = [
        (cache / "CryUshio_index_daily.parquet", "read_parquet", "index_code='000001'"),
        (cache / "CryUshio_trade_calendar.parquet", "read_parquet", "is_trading_day"),
        (cache / "neigezhu_market_calendar.csv", "read_csv_auto", "is_trading_day"),
    ]
    calendars = []
    for path, reader, condition in sources:
        rows = db.sql(f"""
            select date::date as day from {reader}(?) where {condition} order by day
        """, params=[str(path)]).fetchall()
        if not rows or len({r[0] for r in rows}) != len(rows):
            raise ValueError(f"Missing or duplicate exchange sessions in {path.name}")
        calendars.append([r[0] for r in rows])
    reference = calendars[0]
    for observed in calendars[1:]:
        first, last = max(start, reference[0], observed[0]), min(end, reference[-1], observed[-1])
        left = [d for d in reference if first <= d <= last]
        right = [d for d in observed if first <= d <= last]
        if not left or left != right:
            raise ValueError("Historical SSE calendar sources disagree within their overlap")
    return pd.DataFrame({"day": pd.to_datetime([d for d in reference if start <= d <= end])})


def _roster(db, cache, universe, original_roster):
    original = pd.read_csv(original_roster, dtype=str)
    original["code"] = original.symbol.str[:6]
    if universe == "original":
        roster = original.copy()
        roster["sector_kind"] = "static_v4"
    else:
        frozen = pd.read_csv(cache / "joint" / "universe.csv", dtype={"stock_code": str})
        venue = {"SH": "XSHG", "SZ": "XSHE"}
        exchange = frozen.exchange.str.upper().map(venue)
        if exchange.isna().any():
            raise ValueError("The broad roster must use Shanghai or Shenzhen symbols")
        roster = pd.DataFrame({"code": frozen.stock_code, "symbol": frozen.stock_code + "." + exchange})
        roster["name"] = roster.symbol
        roster["sector_kind"] = "exchange_board_proxy"
    if roster.empty or roster.code.duplicated().any() or not roster.code.str.fullmatch(r"\d{6}").all():
        raise ValueError("Missing or duplicate roster symbols")

    identity = db.sql("""
        select stock_code as code, exchange as historical_exchange, ipo_date, out_date
        from read_parquet(?)
    """, params=[str(cache / "CryUshio_stock_basic.parquet")]).df()
    roster = roster.merge(identity.loc[identity.code.isin(roster.code)], on="code", how="left", validate="1:1")
    expected = roster.symbol.str[-4:].map({"XSHG": "sh", "XSHE": "sz"})
    wrong_exchange = roster.historical_exchange.notna() & roster.historical_exchange.str.lower().ne(expected)
    if wrong_exchange.any() or expected.isna().any():
        raise ValueError("Roster and source disagree on stock exchange")
    roster["ipo_date"] = pd.to_datetime(roster.ipo_date, errors="coerce")
    roster["out_date"] = pd.to_datetime(roster.out_date, errors="coerce")
    roster["original"] = roster.code.isin(original.code)
    roster["board"] = np.select(
        [roster.code.str.startswith("688"), roster.code.str.startswith(("300", "301"))],
        ["STAR", "CHINEXT"], default="MAIN",
    )
    if universe == "broad":
        roster["sector"] = roster.symbol.str[-4:] + "_" + roster.board
    return roster.drop(columns="historical_exchange").sort_values("code")


def _history(db, cache, calendar, roster, etf_path):
    db.register("panel_sessions", calendar)
    db.register("panel_codes", roster[["code"]])
    db.read_parquet(str(cache / "CryUshio_adj_factor.parquet")).create_view("panel_factors")
    db.read_parquet(str(cache / "CryUshio_daily.parquet")).create_view("panel_daily")
    db.read_parquet(str(cache / "CryUshio_valuation.parquet")).create_view("panel_valuation")
    start, end = calendar.day.iloc[[0, -1]].dt.strftime("%Y-%m-%d")
    duplicate_factors = db.sql("""
        select count(*) from (
            select stock_code, ex_date from panel_factors where ex_date <= ?::date
            and stock_code in (select code from panel_codes)
            group by stock_code, ex_date having count(*) > 1
        )
    """, params=[end]).fetchall()[0][0]
    if duplicate_factors:
        raise ValueError("Ambiguous cumulative adjustment factors")
    stocks = db.sql("""
        with grid as (
            select day, code from panel_sessions cross join panel_codes
        ), factors as (
            select g.*, a.back_factor as adj_factor from grid g asof left join panel_factors a
            on g.code = a.stock_code and g.day >= a.ex_date
        ), daily as (
            select date as day, stock_code as code, round(close, 2) as raw_close,
                   round(low, 2) as raw_low, amount as daily_amount
            from panel_daily where date between ?::date and ?::date
              and stock_code in (select code from panel_codes)
        ), risk as (
            select date as day, stock_code as code, is_st
            from panel_valuation where date between ?::date and ?::date
              and stock_code in (select code from panel_codes)
        )
        select f.*, d.raw_close, d.raw_low, d.daily_amount, r.is_st
        from factors f left join daily d using(day, code) left join risk r using(day, code)
    """, params=[start, end, start, end]).df()
    etf = db.sql(f"""
        with daily as (
            select timestamp::date as day, last(round(close, 3) order by timestamp) as raw_close,
                min(round(low, 3)) filter(volume > 0) as raw_low, fsum(turnover) as daily_amount
            from read_parquet(?) where symbol='{ETF}' and timestamp >= ?::date
                and timestamp < ?::date + interval '1 day'
                and (timestamp::time between time '09:30' and time '11:30'
                    or timestamp::time between time '13:01' and time '15:00')
                and timestamp = date_trunc('minute', timestamp)
            group by day having count(*) = 241 and count(distinct timestamp) = 241
        )
        select s.day::date as day, '{ETF}' as code, 1.0 as adj_factor,
               d.raw_close, d.raw_low, d.daily_amount, false as is_st
        from panel_sessions s left join daily d on s.day::date = d.day
    """, params=[str(etf_path), start, end]).df()
    history = pd.concat([stocks, etf], ignore_index=True)
    if history.duplicated(["day", "code"]).any():
        raise ValueError("Ambiguous daily prices or risk metadata")
    return history


def _lagged_mean(values, codes, window):
    preceding = values.groupby(codes, sort=False).shift(1)
    return preceding.groupby(codes, sort=False).rolling(window).mean().droplevel(0)


def _assemble(history, prefix, roster, start):
    sessions = pd.DatetimeIndex(history.day.unique()).sort_values()
    panel = history.merge(prefix, on=["day", "code"], how="left", validate="1:1")
    panel = panel.sort_values(["code", "day"], ignore_index=True)
    codes = panel.code
    factor = panel.adj_factor.where(np.isfinite(panel.adj_factor) & panel.adj_factor.gt(0))
    daily_ok = np.isfinite(panel[["raw_close", "raw_low", "daily_amount"]]).all(axis=1) & (
        panel[["raw_close", "raw_low", "daily_amount"]].gt(0).all(axis=1)
    ) & factor.notna()
    prior_ok = _lagged_mean(daily_ok.astype(float), codes, LOOKBACK).eq(1)

    factors = factor.groupby(codes, sort=False)
    closes = panel.raw_close.where(daily_ok).groupby(codes, sort=False)
    lows = panel.raw_low.where(daily_ok).groupby(codes, sort=False)
    close = panel.signal_price
    panel["raw_prev_close"] = panel.raw_close.groupby(codes, sort=False).shift(1)
    prior_closes, prior_lows = {}, {}
    close_sum = close.to_numpy(dtype=np.longdouble, copy=True)
    for lag in range(1, 20):
        # Calculate the ratio first. Equal cumulative factors must leave the
        # raw price bit-for-bit unchanged at inclusive V4 price thresholds.
        adjustment = factors.shift(lag) / factor
        adjusted_close = closes.shift(lag) * adjustment
        if lag in (1, 3, 5):
            prior_closes[lag] = adjusted_close
        if lag <= 3:
            prior_lows[lag] = lows.shift(lag) * adjustment
        close_sum += adjusted_close.to_numpy()
        window = lag + 1
        if window in (5, 10, 20):
            # Use extended precision for the sum, then use V4's float division.
            panel[f"ma{window}"] = close_sum.astype(float) / window
    panel["prev_close"] = prior_closes[1]
    panel["prev_low"] = prior_lows[1]
    panel["prior_is_st"] = panel.is_st.astype("boolean").groupby(codes, sort=False).shift(1)
    panel["change_rate"] = (close / panel.prev_close - 1).round(12)
    for window in (3, 5):
        panel[f"ret{window}"] = (close / prior_closes[window] - 1).round(12)
    panel["dist_ma10"] = (close / panel.ma10 - 1).round(12)
    panel["amplitude"] = ((panel.high - panel.low) / panel.prev_close).round(12)
    panel["hl_streak"] = np.select([
        panel.low.ge(panel.prev_low) & prior_lows[1].ge(prior_lows[2]) & prior_lows[2].ge(prior_lows[3]),
        panel.low.ge(panel.prev_low) & prior_lows[1].ge(prior_lows[2]),
        panel.low.ge(panel.prev_low),
    ], [3, 2, 1], default=0)
    panel["turnover"] = panel.amount
    panel["amount_ratio"] = panel.amount / _lagged_mean(panel.daily_amount.where(daily_ok), codes, 5)
    for window in WINDOWS:
        amount = panel[f"amount_{window}m"]
        panel[f"relative_amount_{window}m"] = amount / _lagged_mean(amount, codes, LOOKBACK).replace(0, np.nan)
    log_diff = np.log((closes.shift(1) / closes.shift(2)) * (factors.shift(1) / factors.shift(2)))
    panel["daily_volatility_20d"] = (
        log_diff.groupby(codes, sort=False).rolling(LOOKBACK).std(ddof=0).droplevel(0)
    )
    panel["_eligible_base"] = (
        close.notna() & prior_ok & factor.notna() & panel.prior_is_st.eq(False).fillna(False)
    ).astype(bool)
    benchmark_cols = ["signal_price", "change_rate", "ret3", "ret5", "ma5", "ma10", "ma20",
                      "momentum_5m", "momentum_15m", "momentum_30m"]
    benchmark = panel.loc[codes.eq(ETF), ["day", *benchmark_cols, "_eligible_base"]].rename(
        columns={**{c: f"benchmark_{c}" for c in benchmark_cols}, "_eligible_base": "benchmark_valid"}
    )
    benchmark["benchmark_risk_off"] = benchmark.benchmark_valid & (
        benchmark.benchmark_signal_price.lt(benchmark[["benchmark_ma5", "benchmark_ma10"]].min(axis=1))
        & benchmark.benchmark_ret3.lt(-0.005)
    )

    panel = panel.loc[~codes.eq(ETF) & panel.day.ge(pd.Timestamp(start))].merge(
        roster, on="code", validate="m:1",
    ).merge(benchmark, on="day", validate="m:1")
    panel["active"] = panel.day.ge(panel.ipo_date) & (panel.out_date.isna() | panel.day.lt(panel.out_date))
    completed_sessions = sessions.searchsorted(panel.day) - sessions.searchsorted(panel.ipo_date)
    panel["recent_ipo"] = panel.active & (completed_sessions < LOOKBACK)
    seasoned = panel.active & ~panel.recent_ipo
    panel["eligible"] = seasoned & panel._eligible_base
    panel["guard"] = np.select([
        panel.prior_is_st.fillna(False).to_numpy(dtype=bool),
        panel.board.eq("STAR") | (panel.board.eq("CHINEXT") & panel.day.ge(pd.Timestamp("2020-08-24"))),
    ], [0.045, 0.19], default=0.09)
    panel["source_coverage"] = panel.groupby("day").eligible.transform("sum") / (
        seasoned.groupby(panel.day).transform("sum").replace(0, np.nan)
    )
    panel["rs5"] = (panel.ret5 - panel.benchmark_ret5).round(12)
    panel["sector_ret5"] = panel.ret5.where(panel.eligible).groupby([panel.day, panel.sector]).transform("mean")
    panel["sector_change_rate"] = (
        panel.change_rate.where(panel.eligible).groupby([panel.day, panel.sector]).transform("mean")
    )
    panel["sector_rs5"] = (panel.sector_ret5 - panel.benchmark_ret5).round(12)
    panel["sector_eligible_count"] = panel.groupby(["day", "sector"]).eligible.transform("sum")
    panel["prefix_bars"] = panel.prefix_bars.fillna(0).astype("int16")
    panel["day"] = panel.day.dt.strftime("%Y-%m-%d")
    return panel.drop(columns=[
        "_eligible_base", "raw_close", "raw_low", "daily_amount", "is_st", "ipo_date", "out_date",
    ]).sort_values(["day", "symbol"], ignore_index=True)


def build_panel(universe="original", cache=CACHE, start=START, end=END, threads=4,
                original_roster=ORIGINAL_ROSTER):
    """Write the requested panel and calendar, then return coverage metadata.

    Broad inputs use market's per-stock compact signal parquet files. Every
    frozen stock remains in the output grid, including a stock with no tape.
    """
    cache = Path(cache)
    start = date.fromisoformat(start)
    end = date.fromisoformat(end)
    if start > end or universe not in {"original", "broad"}:
        raise ValueError("Invalid date order or universe")
    warmup = start - timedelta(days=90)
    output = cache / "joint"
    output.mkdir(parents=True, exist_ok=True)
    etf_path = cache / "neigezhu_etf_510210.parquet"
    with duckdb.connect(config={"threads": threads, "memory_limit": "1700MB"}) as db:
        calendar = _calendar(db, cache, warmup, end)
        if not calendar.day.ge(pd.Timestamp(start)).any():
            raise ValueError("No exchange sessions in the requested interval")
        roster = _roster(db, cache, universe, Path(original_roster))
        history = _history(db, cache, calendar, roster, etf_path)
        if universe == "original":
            bars = [cache / f"neigezhu_{code}.parquet" for code in roster.code]
            missing = [code for code, path in zip(roster.code, bars) if not path.is_file()]
            if missing:
                raise FileNotFoundError(f"Original roster archives missing for {missing}")
            prefix = summarize_minutes(db, [*bars, etf_path], warmup, end).df()
        else:
            archives = [output / "signal" / f"{code}.parquet" for code in roster.code]
            missing = [code for code, path in zip(roster.code, archives) if not path.is_file()]
            if len(missing) == len(roster):
                raise FileNotFoundError("No broad universe signal archives are cached")
            compact = db.sql("""
                select * from read_parquet(?) where day between ?::date and ?::date
            """, params=[[str(path) for path in archives if path.is_file()], str(warmup), str(end)]).df()
            if not compact.code.isin(roster.code).all():
                raise ValueError("Compact broad archives contain symbols outside the frozen roster")
            prefix = pd.concat([compact, summarize_minutes(db, [etf_path], warmup, end).df()], ignore_index=True)
        panel = _assemble(history, prefix, roster, start)
        db.register("joint_panel_export", panel)
        path = output / f"panel_{universe}.parquet"
        staged = path.with_suffix(".part")
        db.sql("select * from joint_panel_export").write_parquet(str(staged), compression="zstd")
        staged.replace(path)
    sessions = calendar.loc[calendar.day.ge(pd.Timestamp(start)), "day"].dt.strftime("%Y-%m-%d").tolist()
    (output / "sessions.json").write_text(json.dumps(sessions) + "\n", encoding="utf-8")
    per_day = panel.drop_duplicates("day")[["day", "benchmark_valid", "source_coverage"]]
    metadata = {
        "universe": universe,
        "stocks": len(roster),
        "rows": len(panel),
        "eligible_rows": int(panel.eligible.sum()),
        "missed_identity_rows": int(roster.ipo_date.isna().sum()),
        "missing_archives": missing,
        "sessions": len(sessions),
        "first_session": sessions[0],
        "last_session": sessions[-1],
        "last_signal_label": "14:29",
        "benchmark_valid_sessions": int(per_day.benchmark_valid.sum()),
        "sessions_meeting_90pct_coverage": int(per_day.source_coverage.ge(0.90).sum()),
        "average_coverage": float(per_day.source_coverage.mean()),
    }
    (output / f"panel_{universe}_meta.json").write_text(
        json.dumps(metadata, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8",
    )
    return metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--universe", choices=["original", "broad"], default="original")
    parser.add_argument("--cache", type=Path, default=CACHE)
    parser.add_argument("--start", default=START)
    parser.add_argument("--end", default=END)
    parser.add_argument("--threads", type=int, default=4)
    options = parser.parse_args()
    print(json.dumps(build_panel(**vars(options)), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
