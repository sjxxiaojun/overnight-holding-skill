"""Local-only CLI. Standard output is JSON, with no broker or network access."""

import argparse
from dataclasses import asdict
from datetime import date
from hashlib import file_digest
import json
from pathlib import Path
import sqlite3
import sys

from .data import DataError, MarketData
from .ledger import Ledger
from .replay import ReplayConfig, replay, replay_signal
from .strategy import STRATEGY_VERSION, StrategyConfig, digest, select


def _day(value):
    parsed = date.fromisoformat(value)
    if value != parsed.isoformat():
        raise argparse.ArgumentTypeError("日期格式为 YYYY-MM-DD")
    return value


def _parser():
    parser = argparse.ArgumentParser(
        description="隔夜研究 V4 · 本地 CSV / 上海时间 / 仅模拟，不下单。结果输出 JSON。",
        epilog="退出码 0 正常（含风控空仓和无候选），1 数据阻断或待验证，2 参数或存储错误。",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    scan = commands.add_parser("scan", help="14:30 信号，默认仅预览")
    backtest = commands.add_parser("replay", help="区间模拟，最后一个交易日仅平仓")
    verify = commands.add_parser("verify", help="按原信号日核验已发布记录，使用冻结参数和下一交易日")
    legacy = commands.add_parser("import-legacy", help="隔离保存 V3 原始历史，仅存档")
    for command in (scan, backtest, verify):
        command.add_argument("--data", type=Path, required=True,
                             help="包含 calendar/master/daily/minutes 四份 CSV 的目录")
    for command in (scan, backtest):
        command.add_argument("--config", type=Path, help="选股参数 JSON 文件，可仅列修改项")
        command.add_argument("--execution", type=Path, help="模拟成交参数 JSON 文件，可仅列修改项")
    for command in (scan, verify):
        command.add_argument("--date", type=_day, required=True, help="信号日 YYYY-MM-DD")
    scan.add_argument("--ledger", type=Path, help="SQLite 发布账本，提供后读取前两交易日冷却记录")
    scan.add_argument("--publish", action="store_true",
                      help="当日 14:30 至 14:35 前冻结本地记录，须提供 --ledger 和主数据、日线、分钟线 available_at")
    backtest.add_argument("--start", type=_day, required=True, help="开始日期 YYYY-MM-DD")
    backtest.add_argument("--end", type=_day, required=True, help="结束日期 YYYY-MM-DD")
    backtest.add_argument("--ledger", type=Path, help="与 --run-id 一并提供时保存独立研究记录")
    backtest.add_argument("--run-id", help="独立回放编号，同编号不可覆盖")
    for command in (verify, legacy):
        command.add_argument("--ledger", type=Path, required=True, help="SQLite 账本文件")
    legacy.add_argument("--file", type=Path, required=True, help="旧 state.json 文件")
    return parser


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("参数文件中存在重复字段")
    return fields


def _config(cls, path):
    values = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_fields) if path else {}
    if not isinstance(values, dict):
        raise ValueError("参数文件须为 JSON 对象")
    try:
        return cls(**values)
    except TypeError as exc:
        raise ValueError(f"{cls.__name__}: {exc}") from exc


def _existing(path):
    if not path.is_file():
        raise ValueError(f"找不到现有账本 {path}")
    return Ledger(path)


def _with_execution(signal, config):
    return {**signal, "execution_config": asdict(config), "execution_hash": digest(asdict(config))}


def _scan(args, market, strategy, execution):
    if args.publish and not args.ledger:
        raise ValueError("--publish 需要 --ledger")
    history = []
    if args.ledger and (args.ledger.exists() or not args.publish):
        history = _existing(args.ledger).signals()
    signal = _with_execution(select(market, args.date, strategy, history), execution)
    if signal["status"] == "BLOCKED":
        return signal, 1
    following = market.next_session(args.date)
    if args.publish:
        if not following:
            raise DataError("发布前需要下一交易日历")
        if signal["provenance"]["availability"] != "recorded":
            raise DataError("发布需要 available_at 实测可用时间")
        signal = Ledger(args.ledger).publish(signal, next_session=following)
    else:
        signal["next_session"] = following
    return signal, 0


def _dataset_hashes(folder):
    # Full-file digests are for offline experiment identity only, never for ranking.
    hashes = {}
    try:
        for name in ("calendar.csv", "master.csv", "daily.csv", "minutes.csv"):
            with (folder / name).open("rb") as stream:
                hashes[name] = file_digest(stream, "sha256").hexdigest()
    except OSError as exc:
        raise DataError(str(exc)) from exc
    return hashes


def _replay(args, market, strategy, execution, hashes):
    if (args.ledger is None) != (args.run_id is None):
        raise ValueError("--ledger 和 --run-id 必须同时提供")
    report = replay(market, args.start, args.end, execution, strategy)
    manifest = {
        "replay_range": [args.start, args.end],
        "replay_dataset_hashes": hashes,
        "strategy_version": STRATEGY_VERSION,
        "config_hash": strategy.config_hash,
        "execution_hash": digest(asdict(execution)),
    }
    report.update(manifest)
    if args.ledger:
        with Ledger(args.ledger).batch() as ledger:
            namespace = "replay:" + args.run_id
            report["namespace"] = namespace
            ledger.freeze_run(namespace, {**manifest, "strategy": asdict(strategy),
                                          "execution": asdict(execution)})
            outcomes = {}
            for order in report["orders"]:
                outcomes.setdefault(order["date"], {})[order["symbol"]] = order
            for day in report["days"]:
                signal = day["signal"]
                if not signal or signal["status"] == "BLOCKED":
                    continue
                session = market.next_session(day["date"])
                frozen = _with_execution(signal, execution)
                entry = ledger.publish(frozen, namespace=namespace, next_session=session)
                day["signal_id"] = entry["signal_id"]
                if entry["picks"]:
                    day["verification"] = ledger.verify(
                        entry["signal_id"], session=session, outcomes=outcomes.get(day["date"], {}))
    return report, int(not report["metrics"]["complete"])


def _verify(args, market):
    ledger = _existing(args.ledger)
    signal = next((s for s in ledger.signals() if s["date"] == args.date), None)
    if not signal:
        raise ValueError("发布账本中找不到该信号日")
    existing = ledger.verification(signal["signal_id"])
    if existing["status"] != "pending":
        return existing, 0
    if "execution_config" not in signal:
        raise ValueError("已发布记录缺少冻结的模拟成交参数")
    orders = replay_signal(market, signal, ReplayConfig(**signal["execution_config"]))
    result = ledger.verify(signal["signal_id"], session=signal["next_session"],
                           outcomes={o["symbol"]: o for o in orders if o["symbol"] in existing["pending"]})
    return result, int(result["status"] == "pending")


def _run(args):
    if args.command == "import-legacy":
        checksum = Ledger(args.ledger).import_legacy(args.file)
        return {"legacy_sha256": checksum}, 0
    hashes = _dataset_hashes(args.data) if args.command == "replay" else None
    market = MarketData.from_csv(args.data)
    if args.command == "verify":
        return _verify(args, market)
    strategy = _config(StrategyConfig, args.config)
    execution = _config(ReplayConfig, args.execution)
    if args.command == "scan":
        return _scan(args, market, strategy, execution)
    if _dataset_hashes(args.data) != hashes:
        raise DataError("回放数据在读取期间发生变化")
    return _replay(args, market, strategy, execution, hashes)


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        result, code = _run(args)
        print(json.dumps(result, ensure_ascii=False, allow_nan=False, sort_keys=True))
        return code
    except DataError as exc:
        print(json.dumps({"status": "BLOCKED", "reason": str(exc)}, ensure_ascii=False))
        return 1
    except (ValueError, OSError, sqlite3.Error, OverflowError) as exc:
        print(json.dumps({"status": "ERROR", "reason": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
