"""Deterministic synthetic signal rules and CLI flow. No real securities data."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

from overnight_v4.cli import main
from overnight_v4.data import BENCHMARK, MarketData, expected_minutes
from overnight_v4.ledger import Ledger
from overnight_v4.strategy import StrategyConfig, select


DAY = "2025-05-29"
NEXT = "2025-05-30"
SYMBOL = "600001.XSHG"


def example(folder):
    prior = list(pd.bdate_range(end=DAY, periods=21).strftime("%Y-%m-%d"))[:-1]
    pd.DataFrame({"date": prior + [DAY, NEXT]}).to_csv(folder / "calendar.csv", index=False)
    master = [
        (d, SYMBOL, "测试股份", "MAIN", "行业甲", "TRADING", "NORMAL", 1, 1, 11, 9, d+" 09:00")
        for d in prior + [DAY, NEXT]
    ]
    daily, minutes = [], []
    for symbol, base, quote in [(SYMBOL, 10.0, 10.2), (BENCHMARK, 3000.0, 3000.0)]:
        for d in prior:
            daily.append((d, symbol, base, base, base, base, 30000000, base*30000000, 1, d+" 15:01"))
        for stamp in expected_minutes(DAY):
            high = quote + 0.1
            minutes.append((stamp, symbol, quote, high, quote, quote, 150000, quote*150000, stamp))
    stamp = expected_minutes(NEXT)[0]
    minutes.append((stamp, SYMBOL, 10.4, 10.4, 10.4, 10.4, 150000, 1560000, stamp))
    fields = "symbol open high low close volume amount"
    for name, rows, columns in [
        ("daily", daily, "date " + fields + " adj_factor"),
        ("minutes", minutes, "timestamp " + fields),
        ("master", master, "date symbol name board sector status risk verified adj_factor limit_up limit_down"),
    ]:
        pd.DataFrame(rows, columns=columns.split()+["available_at"]).to_csv(folder/(name+".csv"), index=False)
    return MarketData.from_csv(folder)


class TestStrategy(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.market = example(self.folder)

    def test_all_old_state_parameters_are_used(self):
        base = select(self.market, DAY)
        self.assertEqual(base["status"], "SIGNAL")
        pick = base["picks"][0]
        self.assertEqual((pick["trigger_low"], pick["trigger_high"]), (10.10, 10.25))
        for field, value in [
            ("min_turnover", 400_000_000),
            ("max_amplitude", 0.009),
            ("max_dist_ma10", 0.01),
            ("min_drop_5d", 0.03),
            ("min_rs5", 0.03),
            ("min_score", 100),
        ]:
            with self.subTest(field=field):
                strict = select(self.market, DAY, StrategyConfig(**{field: value}))
                self.assertEqual(strict["status"], "NO_SETUP")
                self.assertEqual(strict["excluded"][SYMBOL], field)
                self.assertNotEqual(strict["config_hash"], base["config_hash"])

    def test_invalid_and_overallocated_configs_are_rejected(self):
        for params in [{"weight": 0.3}, {"max_picks": True}, {"min_coverage": 0},
                       {"min_change": 0.08}, {"min_turnover": float("nan")}]:
            with self.subTest(params=params), self.assertRaises(ValueError):
                StrategyConfig(**params)

    def test_cooling_on_exchange_sessions_and_future_ignored(self):
        original = select(self.market, DAY)
        dates = self.market.sessions
        for prior, penalty in [(dates[-5], 0), (dates[-4], 10), (dates[-3], 20),
                               (DAY, 0), (NEXT, 0)]:
            with self.subTest(day=prior):
                result = select(self.market, DAY, history=[dict(original, date=prior)])
                self.assertEqual(result["picks"][0]["cooling_penalty"], penalty)
                self.assertEqual(result["input_hash"] == original["input_hash"], penalty == 0)

    def test_master_drives_non_leader_cap_and_equal_score_ordering(self):
        snap = self.market.snapshot(DAY)
        # A tied, alphabetically fourth sector may contribute only one stock.
        snap.master.at[SYMBOL, "sector"] = "D"
        symbols = ["60000%d.XSHG" % i for i in range(2, 6)]
        for symbol, sector in zip(symbols, ("D", "C", "B", "A")):
            snap.master.loc[symbol] = snap.master.loc[SYMBOL]
            snap.master.at[symbol, "sector"] = sector
            snap.today[symbol] = snap.today[SYMBOL]
            snap.daily[symbol] = snap.daily[SYMBOL]
        with patch.object(self.market, "snapshot", return_value=snap):
            signal = select(self.market, DAY, StrategyConfig(min_score=0))
        self.assertEqual(signal["leaders"], ["A", "B", "C"])
        self.assertEqual(len(signal["picks"]), 4)
        self.assertEqual(signal["excluded"][symbols[0]], "sector_cap")
        self.assertEqual([p["symbol"] for p in signal["picks"][:2]], symbols[-2:])

    def test_risk_off_distinct_from_missing_minutes(self):
        path = self.folder / "minutes.csv"
        df = pd.read_csv(path)
        df.loc[df.symbol == BENCHMARK, ["open", "high", "low", "close"]] = 2900
        df.to_csv(path, index=False)
        result = select(MarketData.from_csv(self.folder), DAY)
        self.assertEqual((result["status"], result["picks"]), ("RISK_OFF", []))
        df.iloc[1:].to_csv(path, index=False)
        result = select(MarketData.from_csv(self.folder), DAY)
        self.assertEqual((result["status"], result["picks"]), ("BLOCKED", []))
        self.assertIn("coverage", result["reason"])


class TestCLI(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        example(self.folder)
        self.path = self.folder / "ledger.sqlite"
        self.db = ["--ledger", str(self.path)]
        self.data = ["--data", str(self.folder)]

    def invoke(self, *args, code=0):
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            actual = main(args)
        self.assertEqual(actual, code, err.getvalue() + out.getvalue()[:500])
        return json.loads((err if code == 2 else out).getvalue())

    def test_publish_idempotent_then_verify_without_reselection(self):
        scan = ["scan", *self.data, "--date", DAY]
        preview = self.invoke(*scan)
        self.assertFalse(self.path.exists())
        self.assertEqual(preview["next_session"], NEXT)
        self.invoke(*scan, "--publish", code=2)
        with patch("overnight_v4.ledger._now", return_value=datetime.fromisoformat(DAY+"T14:32:00+08:00")):
            original = self.invoke(*scan, *self.db, "--publish")
            self.assertEqual(self.invoke(*scan, *self.db, "--publish"), original)
            config = self.folder/"config.json"
            config.write_text('{"min_turnover":500000000}', encoding="utf-8")
            self.invoke(*scan, *self.db, "--publish", "--config", str(config), code=2)
        self.assertEqual(Ledger(self.path).signals(), [original])
        with patch("overnight_v4.cli.select", side_effect=AssertionError("reselection")), \
                patch("overnight_v4.ledger._now", return_value=datetime.fromisoformat(NEXT+"T15:00:00+08:00")):
            verify = ["verify", *self.data, "--date", DAY, *self.db]
            result = self.invoke(*verify)
            self.assertEqual(result["status"], "complete")
            self.assertEqual(result["session"], NEXT)
            self.assertEqual(self.invoke(*verify), result)

    def test_replay_namespace_and_legacy_archive(self):
        args = ["replay", *self.data, "--start", DAY, "--end", NEXT, *self.db]
        self.invoke(*args, code=2)
        result = self.invoke(*args, "--run-id", "unit")
        self.assertTrue(result["metrics"]["complete"])
        self.assertEqual(self.invoke(*args, "--run-id", "unit"), result)
        ledger = Ledger(self.path)
        self.assertEqual(ledger.signals(), [])
        namespace = "replay:unit"
        self.assertEqual(len(ledger.signals(namespace=namespace)), 1)
        self.assertEqual(set(result["replay_dataset_hashes"]),
                         {"calendar.csv", "master.csv", "daily.csv", "minutes.csv"})
        frozen = ledger.run_metadata(namespace)
        self.assertEqual(frozen["replay_dataset_hashes"], result["replay_dataset_hashes"])
        # Same data points, a different raw input file. Require a new run ID.
        with (self.folder / "minutes.csv").open("ab") as stream:
            stream.write(b"\n")
        self.invoke(*args, "--run-id", "unit", code=2)
        revised = self.invoke(*args, "--run-id", "unit2")
        self.assertEqual(result["days"][0]["signal"], revised["days"][0]["signal"])
        self.assertNotEqual(result["replay_dataset_hashes"], revised["replay_dataset_hashes"])
        self.assertEqual(ledger.run_metadata(namespace), frozen)
        state = self.folder/"state.json"
        state.write_bytes(b'{"history": {}}')
        old = self.invoke("import-legacy", "--file", str(state), *self.db)
        self.assertEqual(ledger.legacy(old["legacy_sha256"]), state.read_bytes())
        self.assertEqual(ledger.signals(), [])

    def test_missing_config_file_and_market_errors_have_distinct_exit_status(self):
        args = ["scan", *self.data, "--date", DAY]
        bad = self.invoke(*args, "--config", str(self.folder / "absent.json"), code=2)
        self.assertEqual(bad["status"], "ERROR")
        (self.folder/"minutes.csv").unlink()
        data = self.invoke(*args, code=1)
        self.assertEqual(data["status"], "BLOCKED")
