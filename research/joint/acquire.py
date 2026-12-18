"""Freeze a pre-2020 liquidity roster and acquire its pinned public minute tapes."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import hashlib
import json
from pathlib import Path
import re
import shutil
import threading
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

import duckdb

from research.inputs import CACHE, MANIFEST, sha
from research.joint.panel import summarize_minutes


HUB = "https://huggingface.co"
START = "2019-10-01"
END = "2026-08-06"
ROSTER_CUTOFF = "2019-12-31"
ROSTER_SIZE = 1000
MIN_LIQUIDITY_SESSIONS = 40
LIQUIDITY_SESSIONS = 60
COMPACT_JOBS = threading.Semaphore(4)
EVIDENCE = Path(__file__).resolve().parent / "evidence"


def atomic_json(path, data):
    partial = path.with_suffix(".part")
    partial.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    partial.replace(path)


def fetch(dataset, source_path, dest, checksum, expected_size=None):
    if dest.exists() and sha(dest) == checksum:
        return
    url = f"{HUB}/datasets/{dataset['repo']}/resolve/{dataset['commit']}/{source_path}"
    partial = dest.with_suffix(".part")
    for attempt in range(3):
        try:
            with urlopen(Request(url, headers={"User-Agent": "overnight-research/1"}), timeout=120) as src:
                with partial.open("wb") as stream:
                    shutil.copyfileobj(src, stream, 1024 * 1024)
            if expected_size is not None and partial.stat().st_size != expected_size:
                raise ValueError(f"Upstream size mismatch: {source_path}")
            if sha(partial) != checksum:
                raise ValueError(f"SHA-256 mismatch: {source_path}")
            partial.replace(dest)
            return
        except (HTTPError, URLError, OSError, ValueError) as error:
            partial.unlink(missing_ok=True)
            if attempt == 2 or isinstance(error, HTTPError) and error.code in (401, 404):
                raise
            sleep(2 ** attempt)


def tree(dataset, exchange):
    url = f"{HUB}/api/datasets/{dataset['repo']}/tree/{dataset['commit']}/data/stock_1m/{exchange}"
    output = {}
    while url:
        with urlopen(url, timeout=60) as response:
            entries = json.load(response)
            paging = re.search(r'<([^>]+)>\s*;\s*rel="next"', response.headers.get("Link", ""))
        for row in entries:
            match = re.fullmatch(rf"data/stock_1m/{exchange}/(\d{{6}})\.parquet", row["path"])
            checksum = row.get("lfs", {}).get("oid", "")
            if match and re.fullmatch(r"[0-9a-f]{64}", checksum):
                output[match[1]] = {"path": row["path"], "sha256": checksum, "size": row["size"]}
        url = paging[1] if paging else None
        if url and not (urlparse(url).scheme == "https" and urlparse(url).netloc == "huggingface.co"):
            raise ValueError("Unexpected Hugging Face pagination URL")
    return output


def make_plan(root, sources):
    dataset = sources["neigezhu"]
    daily = CACHE / "CryUshio_daily.parquet"
    index = CACHE / "CryUshio_index_daily.parquet"
    for path in (daily, index):
        expected = sources["CryUshio"]["files"]["base/" + path.name.removeprefix("CryUshio_")]
        if not path.is_file() or sha(path) != expected:
            raise ValueError(f"Need pinned input before freezing roster: {path}")
    with duckdb.connect(config={"threads": 2, "memory_limit": "512MB"}) as db:
        sessions = db.sql("""
            select distinct date from read_parquet(?) where index_code='000001' and date <= ?::date
            order by date desc limit ?
        """, params=[str(index), ROSTER_CUTOFF, LIQUIDITY_SESSIONS]).fetchall()
        if len(sessions) != LIQUIDITY_SESSIONS or str(sessions[0][0].date()) != ROSTER_CUTOFF:
            raise ValueError("Pre-sample trading calendar is incomplete")
        roster = db.sql("""
            with daily_amount as (
                select stock_code, date, max(amount) as amount
                from read_parquet(?)
                where date between ? and ? and isfinite(amount) and amount > 0 and volume > 0
                  and regexp_full_match(stock_code, '(60[0135]|68[89]|00[0123]|30[01])[0-9]{3}')
                group by stock_code,date having count(*)=1
            ), liquidity as (
                select stock_code, if(stock_code[1]='6', 'SH', 'SZ') as exchange,
                       avg(amount) as average_amount, count(*) as observed_sessions
                from daily_amount where date in (select unnest(?))
                group by stock_code having count(*) >= ?
            )
            select stock_code, exchange,
                   row_number() over (order by average_amount desc, stock_code) as rank,
                   average_amount, observed_sessions
            from liquidity order by rank limit ?
        """, params=[str(daily), sessions[-1][0], sessions[0][0], [row[0] for row in sessions],
                      MIN_LIQUIDITY_SESSIONS, ROSTER_SIZE])
        rows = roster.fetchall()
        if len(rows) != ROSTER_SIZE:
            raise ValueError(f"Only {len(rows)} pre-sample liquidity candidates")
        roster.write_csv(str(root / "universe.part"), header=True)
        (root / "universe.part").replace(root / "universe.csv")
    with ThreadPoolExecutor(2) as pool:
        market_trees = dict(zip(("SH", "SZ"), pool.map(lambda exchange: tree(dataset, exchange), ("SH", "SZ"))))
    audit = sorted((row[0] for row in rows), key=lambda code: hashlib.sha256(f"joint-audit-v1:{code}".encode()).digest())[:12]
    files = {code: market_trees[exchange].get(code) for code, exchange, *_ in rows}
    plan = {
        "source_manifest_sha256": sha(MANIFEST),
        "roster_sha256": sha(root / "universe.csv"),
        "minute_repo": dataset["repo"],
        "minute_commit": dataset["commit"],
        "start_inclusive": START,
        "end_inclusive": END,
        "ranking_start_inclusive": str(sessions[-1][0].date()),
        "ranking_end_inclusive": ROSTER_CUTOFF,
        "ranking_sessions": LIQUIDITY_SESSIONS,
        "min_observed_sessions": MIN_LIQUIDITY_SESSIONS,
        "universe_count": ROSTER_SIZE,
        "source_missing_count": sum(item is None for item in files.values()),
        "source_size_bytes": sum(item["size"] for item in files.values() if item),
        "raw_audit_codes": audit,
        "files": files,
    }
    atomic_json(root / "sources.json", plan)
    return plan


def write_source_evidence(root, plan):
    EVIDENCE.mkdir(exist_ok=True)
    roster = EVIDENCE / "broad_universe.csv"
    partial = roster.with_suffix(".part")
    shutil.copyfile(root / "universe.csv", partial)
    partial.replace(roster)
    manifest = EVIDENCE / "broad_minute_sha256.csv"
    partial = manifest.with_suffix(".part")
    with partial.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(("stock_code", "sha256"))
        for code, source in plan["files"].items():
            writer.writerow((code, source["sha256"] if source else ""))
    partial.replace(manifest)


def write_coverage_evidence(root, plan, status):
    receipts = [json.loads(path.read_text(encoding="utf-8")) for path in (root / "receipts").glob("*.json")]
    ready_codes = {item["code"] for item in receipts if item["status"] == "ready"}
    signal_paths = [str(root / "signal" / f"{code}.parquet") for code in sorted(ready_codes)]
    bar_paths = [str(root / "bars" / f"{code}.parquet") for code in sorted(ready_codes)]
    if not signal_paths:
        raise ValueError("Coverage needs at least one verified compact signal file")
    with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
        calendar = db.sql("""
            with limits as (select date '2020-01-01' as lo, ?::date as hi),
            cry as (select date::date as day from read_parquet(?), limits
                    where is_trading_day and date between lo and hi),
            neige as (select date::date as day from read_csv(?), limits
                      where is_trading_day and date between lo and hi),
            idx as (select date::date as day from read_parquet(?), limits
                    where index_code='000001' and date between lo and hi),
            etf as (select timestamp::date as day from read_parquet(?), limits
                    where timestamp >= lo and timestamp < hi + interval '1 day'
                    group by 1 having count(*)=241 and count(distinct timestamp)=241),
            checks as (select day, cry.day is not null and neige.day is not null and idx.day is not null as agree,
                              etf.day is not null as etf_full
                       from cry full join neige using(day) full join idx using(day) full join etf using(day))
            select year(day), count(*), countif(not agree), countif(not etf_full) from checks group by 1 order by 1
        """, params=[END, str(CACHE / "CryUshio_trade_calendar.parquet"),
                      str(CACHE / "neigezhu_market_calendar.csv"), str(CACHE / "CryUshio_index_daily.parquet"),
                      str(CACHE / "neigezhu_etf_510210.parquet")]).fetchall()
        coverage = db.sql("""
            with sessions as (select date::date as day from read_parquet(?)
                              where is_trading_day and date between '2020-01-01' and ?::date),
                 roster as (select stock_code from read_csv(?, types={'stock_code':'VARCHAR'})),
                 security_dates as (select stock_code, try_cast(ipo_date as date) as ipo,
                                           try_cast(out_date as date) as delisted from read_parquet(?)),
                 grid as (select day, stock_code as code from sessions cross join roster
                          left join security_dates using(stock_code)
                          where (ipo is null or day >= ipo) and (delisted is null or day < delisted)),
                 tape as (select day, code from read_parquet(?) group by day,code having count(*)=1),
                 gaps as (select date::date as day, symbol as code, min(classification) as reason
                          from read_csv(?, types={'symbol':'VARCHAR'}) group by day, code),
                 days as (select g.day, count(*) as roster_days, count(t.code) as valid,
                                 countif(t.code is null and reason='confirmed_suspension') as suspended,
                                 countif(t.code is null and reason='verified_trading_day_missing_minutes') as missing,
                                 countif(t.code is null and reason='zero_daily_no_trade') as zero_trade,
                                 countif(t.code is null and reason='unresolved_no_daily_or_suspend_record') as unresolved,
                                 countif(t.code is null and reason is null) as unclassified
                          from grid g left join tape t using(day,code) left join gaps using(day,code) group by g.day)
            select year(day), sum(roster_days), sum(valid), sum(suspended), sum(missing),
                   sum(zero_trade), sum(unresolved), sum(unclassified),
                   min(valid / roster_days), avg(valid / roster_days)
            from days group by 1 order by 1
        """, params=[str(CACHE / "CryUshio_trade_calendar.parquet"), END, str(root / "universe.csv"),
                      str(CACHE / "CryUshio_stock_basic.parquet"), signal_paths,
                      str(CACHE / "neigezhu_no_bar_day_classification.csv")]).fetchall()
        closes = db.sql("""
            with tape as (select symbol, timestamp::date as day, max(close) as close from read_parquet(?)
                          where timestamp::time=time '15:00' and timestamp::date between '2020-01-01' and ?::date
                          group by 1, 2 having count(*)=1)
            select year(day), count(*), countif(abs(t.close - d.close) > .005),
                   countif(abs(t.close / d.close - 1) > .01)
            from tape t join read_parquet(?) d on t.symbol=d.stock_code and t.day=d.date
            where d.amount>0 and d.close>0 and t.close>0 group by 1 order by 1
        """, params=[bar_paths, END, str(CACHE / "CryUshio_daily.parquet")]).fetchall()
    annual = {}
    for year, sessions, disagreements, etf_missing in calendar:
        annual[str(year)] = {"sessions": sessions, "calendar_disagreements": disagreements,
                             "missing_full_etf_days": etf_missing}
    for year, listed, valid, suspended, missing, zero_trade, unresolved, unclassified, min_day, mean_day in coverage:
        annual[str(year)].update(listed_roster_days=listed, valid_signal_prefix_days=valid,
                                 confirmed_suspension_days_without_prefix=suspended,
                                 verified_trading_days_without_minutes=missing,
                                 zero_trade_days_without_prefix=zero_trade,
                                 vendor_unresolved_days_without_prefix=unresolved,
                                 unclassified_days_without_prefix=unclassified,
                                 min_daily_prefix_coverage=min_day, mean_daily_prefix_coverage=mean_day)
    for year, pairs, half_cent, one_percent in closes:
        annual[str(year)].update(matched_positive_closes=pairs, close_mismatch_over_half_cent=half_cent,
                                 relative_close_mismatch_over_one_percent=one_percent)
    evidence = {key: value for key, value in plan.items() if key != "files"}
    evidence.update(acquisition=status, annual=annual)
    atomic_json(EVIDENCE / "broad_coverage.json", evidence)


def compact(root, dataset, code, source, audit, refresh):
    execution = root / "bars" / f"{code}.parquet"
    summary = root / "signal" / f"{code}.parquet"
    retry = root / "retry" / f"{code}.parquet"
    receipt_file = root / "receipts" / f"{code}.json"
    legacy = CACHE / f"neigezhu_{code}.parquet"
    saved_raw = root / "audit_raw" / f"{code}.parquet"
    staged_raw = root / "staging" / f"{code}.parquet"
    if source is None:
        receipt = {"code": code, "status": "missing_from_release"}
        atomic_json(receipt_file, receipt)
        return receipt
    if not refresh and all(path.is_file() for path in (receipt_file, execution, summary, retry)):
        prior = json.loads(receipt_file.read_text(encoding="utf-8"))
        if (prior.get("status") == "ready" and prior.get("sha256") == source["sha256"]
                and sha(execution) == prior.get("bars_sha256") and sha(summary) == prior.get("signal_sha256")
                and sha(retry) == prior.get("retry_sha256")):
            return prior
    try:
        if legacy.is_file() and sha(legacy) == source["sha256"]:
            raw = legacy
            if audit:
                shutil.copyfile(legacy, saved_raw)
        else:
            raw = saved_raw if audit else staged_raw
            fetch(dataset, source["path"], raw, source["sha256"], source["size"])
        with COMPACT_JOBS, duckdb.connect(config={"threads": 1, "memory_limit": "256MB"}) as db:
            invalid = db.sql("""
                select count(*) from read_parquet(?) where symbol <> ? or symbol is null
                    or exchange <> ? or exchange is null
            """, params=[str(raw), code, source["path"].split("/")[2]]).fetchall()[0][0]
            if invalid:
                raise ValueError(f"Unrecognized raw instrument: {code}")
            bars = db.sql("""
                select * from read_parquet(?)
                where timestamp >= ?::date and timestamp < ?::date + interval '1 day'
                  and (timestamp::time between time '09:30' and time '10:31'
                       or timestamp::time in (time '14:30', time '14:31', time '14:36', time '15:00'))
                order by timestamp
            """, params=[str(raw), START, END])
            bars_partial = execution.with_suffix(".part")
            bars.write_parquet(str(bars_partial), compression="zstd")
            retries = db.sql("""
                select * from read_parquet(?)
                where timestamp >= ?::date and timestamp < ?::date + interval '1 day'
                  and (timestamp::time between time '10:32' and time '11:30'
                       or timestamp::time between time '13:01' and time '14:29')
                order by timestamp
            """, params=[str(raw), START, END])
            retry_partial = retry.with_suffix(".part")
            retries.write_parquet(str(retry_partial), compression="zstd")
            signal = summarize_minutes(db, [raw], START, END)
            signal_partial = summary.with_suffix(".part")
            signal.write_parquet(str(signal_partial), compression="zstd")
            counts = db.sql("""
                select year(day), count(*) from read_parquet(?) group by 1 order by 1
            """, params=[str(signal_partial)]).fetchall()
        bars_partial.replace(execution)
        signal_partial.replace(summary)
        retry_partial.replace(retry)
        receipt = {"code": code, "status": "ready", "sha256": source["sha256"],
                   "bars_sha256": sha(execution), "signal_sha256": sha(summary),
                   "retry_sha256": sha(retry),
                   "valid_signal_days_by_year": dict(counts)}
    except (OSError, ValueError, duckdb.Error, URLError) as error:
        receipt = {"code": code, "status": "failed", "sha256": source["sha256"],
                   "error_type": type(error).__name__, "http_status": getattr(error, "code", None)}
    else:
        staged_raw.unlink(missing_ok=True)
    atomic_json(receipt_file, receipt)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=20, choices=range(1, 33), metavar="1-32")
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument("--write-evidence", action="store_true", help="Write roster, source hashes and annual coverage")
    parser.add_argument("--refresh", action="store_true", help="Rebuild compact inputs from pinned originals")
    args = parser.parse_args()
    root = CACHE / "joint"
    for folder in (root, *(root / name for name in ("bars", "signal", "retry", "receipts", "staging", "audit_raw"))):
        folder.mkdir(exist_ok=True)
    sources = json.loads(MANIFEST.read_text(encoding="utf-8"))
    plan_file = root / "sources.json"
    plan = json.loads(plan_file.read_text(encoding="utf-8")) if plan_file.is_file() else make_plan(root, sources)
    if (plan["source_manifest_sha256"] != sha(MANIFEST) or plan["roster_sha256"] != sha(root / "universe.csv")):
        raise ValueError("The previously frozen source manifest or roster differs")
    print(json.dumps({key: value for key, value in plan.items() if key != "files"}), flush=True)
    if args.write_evidence:
        write_source_evidence(root, plan)
    if args.plan_only:
        return
    audit = set(plan["raw_audit_codes"])
    result = {"ready": 0, "failed": 0, "missing_from_release": 0}
    with ThreadPoolExecutor(args.workers) as pool:
        jobs = [pool.submit(compact, root, sources["neigezhu"], code, source, code in audit, args.refresh)
                for code, source in sorted(plan["files"].items(), key=lambda item: item[0] not in audit)]
        for i, job in enumerate(as_completed(jobs), 1):
            receipt = job.result()
            status = receipt["status"]
            result[status] += 1
            if i % 25 == 0 or i == len(jobs) or status != "ready":
                print(json.dumps({"checked": i, **result, "latest_receipt": receipt["code"]}), flush=True)
    atomic_json(root / "acquisition_summary.json", result)
    if args.write_evidence:
        write_coverage_evidence(root, plan, result)
    if result["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
