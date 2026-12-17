"""Frozen, exploratory-only public data. Never emits a 'verified' security master."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import shutil
from urllib.request import urlopen

import duckdb
import numpy as np
import pandas as pd

from overnight_v4.data import DataError, Snapshot
from overnight_v4.strategy import digest

HERE = Path(__file__).resolve().parent
CACHE = HERE.parent / "market_data"
MANIFEST = HERE / "sources.json"
ETF = "510210.XSHG"


def sha(path):
    check = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            check.update(chunk)
    return check.hexdigest()


def verify_sources(download=False):
    def fetch(item):
        key, dataset, path, checksum = item
        dest = CACHE / (key + "_" + Path(path).name)
        if not dest.exists() and download:
            url = f"https://huggingface.co/datasets/{dataset['repo']}/resolve/{dataset['commit']}/{path}"
            part = dest.with_suffix(".part")
            with urlopen(url, timeout=180) as response, part.open("wb") as out:
                shutil.copyfileobj(response, out)
            if sha(part) != checksum:
                raise ValueError(f"Checksum mismatch: {path}")
            part.replace(dest)
        if not dest.is_file() or sha(dest) != checksum:
            raise ValueError(f"Missing or invalid {dest}. Check cache or retry --download.")

    CACHE.mkdir(exist_ok=True)
    with ThreadPoolExecutor(4) as workers:
        list(
            workers.map(
                fetch,
                [
                    (k, d, p, h)
                    for k, d in json.loads(MANIFEST.read_text()).items()
                    for p, h in d["files"].items()
                ],
            )
        )


def load():
    roster = pd.read_csv(HERE / "universe.csv").set_index("symbol")
    stock = {s[:6]: s for s in roster.index}
    if len(stock) != len(roster) or len(stock) != 120:
        raise ValueError("Expected 120 unique stocks")
    names = {**stock, ETF[:6]: ETF}
    db = duckdb.connect(config={"threads": 4, "memory_limit": "1GB"})
    for key in ("trade_calendar", "stock_basic", "adj_factor", "valuation", "daily", "index_daily"):
        db.read_parquet(str(CACHE / f"CryUshio_{key}.parquet")).create_view(key)
    db.read_csv(str(CACHE / "neigezhu_market_calendar.csv")).create_view("other_calendar")
    db.read_parquet(
        [str(CACHE / f"neigezhu_{code}.parquet") for code in stock]
        + [str(CACHE / "neigezhu_etf_510210.parquet")]
    ).create_view("tape")
    dates = "date between '2024-11-01' and '2026-08-06'"
    sessions = []
    for source in (
        "trade_calendar where is_trading_day",
        "other_calendar where is_trading_day",
        "index_daily where index_code='000001'",
    ):
        rows = db.sql(f"select date::date from {source} and {dates} order by 1").fetchall()
        sessions.append(tuple(str(r[0]) for r in rows))
    if len(set(sessions)) != 1 or len(set(sessions[0])) != 429:
        raise ValueError("Session calendars / SSE Composite daily observations disagree")
    basic = db.sql("select * from stock_basic").df().set_index("stock_code")
    for code, s in stock.items():
        row = basic.loc[code]
        if (
            row.stock_name != roster.at[s, "name"]
            or row.exchange != ("sh" if s.endswith("XSHG") else "sz")
            or row.ipo_date > sessions[0][0]
        ):
            raise ValueError(f"Identity mismatch: {s}")
    roster["out_date"] = [basic.at[s[:6], "out_date"] or "9999-12-31" for s in roster.index]
    db.register("codes", pd.DataFrame({"stock_code": list(stock)}))
    # Grid, not an inner join to EOD prices. Signal eligibility must not depend on today's EOD data.
    daily = db.sql(f"""
        with grid as (select date, stock_code from trade_calendar cross join codes
                      where is_trading_day and {dates}),
        factors as (select g.*, a.back_factor from grid g
                    asof left join adj_factor a on g.stock_code=a.stock_code and g.date>=a.ex_date)
        select f.date::date::varchar as day, f.stock_code as code, f.back_factor as factor,
               round(d.close, 2) as close, round(d.low, 2) as low, round(d.high,2) as high, d.amount, v.is_st
        from factors f left join daily d using(stock_code,date) left join valuation v using(stock_code,date)
        order by 1,2
    """).df()
    db.sql("""
        create temp table bars as
        select symbol as code, timestamp::date::varchar as day, timestamp::time as t,
               round(open, precision_) as open, round(high, precision_) as high,
               round(low, precision_) as low, round(close, precision_) as close, volume, turnover as amount
        from (select *, if(symbol='510210',3,2) as precision_ from tape)
        where timestamp >= '2024-11-01' and timestamp < '2026-08-07'
    """)
    if db.sql("""select count(*) from bars where t not between '09:30' and '11:30'
                 and t not between '13:01' and '15:00'""").fetchall()[0][0]:
        raise ValueError("Unexpected time labels")
    # Include 09:30 auction observations. Ignore zero-trade rows for OHLC.
    intraday = db.sql("""
        select day, code, min(low) filter(volume>0) as low, max(high) filter(volume>0) as high,
               last(close order by t) as close, sum(amount) as amount
        from bars where t <= '14:29' group by day, code
        having count(*)=210 and count(distinct t)=210 and last(volume order by t)>0
        and countif(volume>0 and (low<=0 or high<low or close not between low and high
            or open not between low and high or amount<=0))=0 and min(volume)>=0
        order by day,code
    """).df()
    execution = db.sql("""
        select day, code, strftime((day::date+t), '%H:%M') as label,
               (day::date+t) as timestamp, open, high, low, close, volume, amount
        from bars where t in ('09:35','14:36','15:00') order by day,code,t
    """).df()
    if execution.duplicated(["day", "code", "label"]).any():
        raise ValueError("Duplicate execution observations")
    etf = db.sql("""
        select day,code,1.0 as factor,last(close order by t) as close,
               min(low) filter(volume>0) as low,sum(amount) as amount,false as is_st
        from bars where code='510210' group by day,code having count(distinct t)=241 and count(*)=241
    """).df()
    check = db.sql("""
        with obs as (select day,code,last(close order by t) as final,sum(amount) as total
                     from bars where code!='510210' group by day,code having count(*)=241)
        select count(*),countif(abs(o.final-d.close)>.005),
               countif(abs(o.total/d.amount-1)>.01)
        from obs o join daily d on o.day::date=d.date and d.stock_code=o.code
        where d.amount>0 and o.total>0
    """).fetchall()[0]
    gaps = pd.read_csv(CACHE / "neigezhu_no_bar_day_classification.csv", dtype={"symbol": str})
    gaps = gaps[gaps.symbol.isin(stock) & gaps.date.isin(sessions[0])]
    gap_counts = {str(k): int(v) for k, v in gaps.classification.value_counts().items()}
    db.close()
    history = pd.concat([daily, etf], ignore_index=True)
    if history.duplicated(["day", "code"]).any() or set(etf.day) != set(sessions[0]):
        raise ValueError("Invalid histories or incomplete ETF")
    active = execution.loc[execution.volume > 0]
    if not (
        active.open.between(active.low, active.high)
        & active.close.between(active.low, active.high)
        & (active.low > 0)
        & (active.amount > 0)
    ).all():
        raise ValueError("Invalid trading observations")
    for frame in (history, intraday, execution):
        frame["symbol"] = frame.code.map(names)
        if frame.symbol.isna().any():
            raise ValueError("Unknown instrument")
    sample = Sample(roster, sessions[0], history, intraday, execution, check)
    sample.check["source_no_bar_days"] = gap_counts
    return sample


class Sample:
    """Separate adapter for strategy.select only. Incompatible with strict replay's master_at/bars."""

    def __init__(self, roster, sessions, history, intraday, execution, check):
        self.roster = roster
        self.sessions = sessions
        self.history = {s: h.set_index("day").reindex(sessions) for s, h in history.groupby("symbol")}
        self.intraday = {
            day: f.set_index("symbol")[["low", "high", "close", "amount"]].to_dict("index")
            for day, f in intraday.groupby("day")
        }
        self.tape = {(r.day, r.symbol, r.label): r for r in execution.itertuples(index=False)}
        self.check = dict(
            matched_stock_days=check[0], close_mismatch=check[1], amount_diff_over_1pct=check[2]
        )

    def snapshot(self, day, cutoff, lookback, min_coverage):
        i = self.sessions.index(day)
        if i < lookback or cutoff != "14:30":
            raise ValueError("Window unavailable")
        prior = self.sessions[i - lookback : i]
        names = list(self.roster.index[self.roster.out_date > day])
        eligible = self.intraday.get(day, {})
        today, daily, excluded = {}, {}, {}
        for s in [ETF, *names]:
            if s not in eligible:
                excluded[s] = "absent_or_inactive_minutes"
                continue
            h = self.history[s]
            factor = h.at[day, "factor"]
            window = h.iloc[i - lookback : i]
            values = window[["close", "low", "amount", "factor"]].to_numpy(dtype=float, na_value=np.nan)
            if not (np.isfinite(values).all() and values.min() > 0 and np.isfinite(factor) and factor > 0):
                excluded[s] = "invalid_history"
                continue
            if pd.isna(h.at[prior[-1], "is_st"]) or h.at[prior[-1], "is_st"]:
                excluded[s] = "prior_risk"
                continue
            # New array: never mutate the historical frame on repeated as-of queries.
            adjusted = values[:, :3].copy()
            adjusted[:, :2] *= values[:, 3:4] / factor
            daily[s] = pd.DataFrame(adjusted, columns=["close", "low", "amount"])
            today[s] = eligible[s]
        coverage = (len(today) - 1) / len(names)
        if ETF not in today or coverage < min_coverage:
            raise DataError(f"Missing ETF or low coverage: {day}, {coverage:.2%}")
        provenance = dict(
            mode="research_only", benchmark=ETF, last_label="14:29", roster="static", available_at="unknown"
        )
        fingerprint = digest(
            [provenance, day, today, excluded, prior, {s: d.to_numpy().tolist() for s, d in daily.items()}]
        )
        return Snapshot(
            day,
            pd.Timestamp(day + " 14:30", tz="Asia/Shanghai"),
            ETF,
            self.roster[["name", "sector"]],
            prior,
            daily,
            {},
            today,
            excluded,
            coverage,
            provenance,
            fingerprint,
        )
