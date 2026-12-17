"""Offline, synthetic end-to-end checks. Prices here are not market observations."""
import multiprocessing
import tempfile
import unittest
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd

from overnight_v4.data import MarketData
from overnight_v4.ledger import ConflictError, Ledger
from overnight_v4.replay import ReplayConfig, replay
from overnight_v4.strategy import StrategyConfig, select


DAY = "2025-07-04"  # Friday in the synthetic calendar.
NEXT = "2025-07-07"
BENCH = "000001.XSHG"
SYMBOLS = ("600001.XSHG", "600002.XSHG", "600003.XSHG")
NAMESPACE = "replay:acceptance"


def minutes(day):
    # Build independently of the loader's clock to catch endpoint errors.
    for start, end in (("09:31", "11:30"), ("13:01", "15:00")):
        yield from pd.date_range(f"{day} {start}", f"{day} {end}", freq="min")


def market(folder, *, late_price=10.20, missing=None, reverse=False):
    """Three tied stocks in one sector. All qualify, two may be selected."""
    dates = list(pd.bdate_range(end=NEXT, periods=22).strftime("%Y-%m-%d"))
    pd.DataFrame({"date": dates}).to_csv(folder / "calendar.csv", index=False)
    master, daily, bars = [], [], []
    for symbol in (*SYMBOLS, BENCH):
        index = symbol == BENCH
        for day in dates:
            if not index:
                base = late_price if day == NEXT else 10
                master.append((day, symbol, "样本" + symbol[:6], "MAIN", "样本行业",
                               "TRADING", "NORMAL", 1, 1, round(base * 1.1, 2), round(base * .9, 2)))
            if day < DAY:
                price = 3000 if index else 10
                daily.append((day, symbol, price, price + .05, price - .05, price,
                              30_000_000, price * 30_000_000, 1))
                continue
            observed = []
            for stamp in minutes(day):
                if index:
                    price = 3000
                elif day == DAY:
                    price = 10.20 if stamp.strftime("%H:%M") <= "14:30" else late_price
                else:
                    # A profitable afternoon high is unavailable at the morning exit.
                    price = 10.10 if stamp.hour < 13 else 10.90
                observed.append(price)
                if (symbol, str(stamp)) != missing:
                    bars.append((stamp, symbol, price, round(price + .02, 2), round(price - .02, 2),
                                 price, 160_000, 160_000 * price))
            daily.append((day, symbol, observed[0], round(max(observed) + .02, 2),
                          round(min(observed) - .02, 2), observed[-1],
                          160_000 * len(observed), round(160_000 * sum(observed), 2), 1))
    fields = "symbol open high low close volume amount"
    for filename, rows, columns in [
        ("master", master, "date symbol name board sector status risk verified adj_factor limit_up limit_down"),
        ("daily", daily, "date " + fields + " adj_factor"),
        ("minutes", bars, "timestamp " + fields),
    ]:
        pd.DataFrame(rows[::-1] if reverse else rows, columns=columns.split()).to_csv(
            folder / f"{filename}.csv", index=False)
    return MarketData.from_csv(folder)


def init_worker(barrier):
    global start_gate
    start_gate = barrier


def publish_worker(path, signal):
    ledger = Ledger(path)
    start_gate.wait(timeout=30)
    try:
        return ledger.publish(signal, namespace=NAMESPACE, next_session=NEXT)["signal_id"]
    except ConflictError:
        return None


class Acceptance(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)

    def test_future_prices_and_input_order_cannot_change_frozen_ranking(self):
        baseline = select(market(self.folder), DAY)
        self.assertEqual(baseline["status"], "SIGNAL")
        self.assertEqual([p["symbol"] for p in baseline["picks"]], list(SYMBOLS[:2]))
        self.assertTrue(baseline["strategy_version"])
        self.assertTrue(baseline["provenance"])
        for field in ("input_hash", "config_hash"):
            self.assertRegex(baseline[field], r"^[0-9a-f]{64}$")
        # Also changes T's final daily close, amount and the T+1 limit prices.
        for variant in ({"late_price": 10.80}, {"reverse": True}):
            with self.subTest(**variant):
                self.assertEqual(select(market(self.folder, **variant), DAY), baseline)

    def test_one_missing_benchmark_minute_blocks_otherwise_valid_signal(self):
        data = market(self.folder, missing=(BENCH, f"{DAY} 14:30:00"))
        signal = select(data, DAY)
        self.assertEqual(signal["status"], "BLOCKED")
        self.assertEqual(signal["picks"], [])

    def test_two_processes_cannot_replace_a_frozen_day_even_if_empty(self):
        data = market(self.folder)
        base = select(data, DAY)
        strict = select(data, DAY, StrategyConfig(min_turnover=1_000_000_000))
        self.assertEqual(base["status"], "SIGNAL")
        self.assertEqual(strict["status"], "NO_SETUP")
        self.assertNotEqual(base["config_hash"], strict["config_hash"])
        path = self.folder / "events.sqlite"
        ctx = multiprocessing.get_context("spawn")
        with ProcessPoolExecutor(max_workers=2, mp_context=ctx, initializer=init_worker,
                                 initargs=(ctx.Barrier(2),)) as workers:
            results = [workers.submit(publish_worker, path, signal) for signal in (base, strict)]
            ids = [future.result(timeout=60) for future in results]
        ledger = Ledger(path)
        records = ledger.signals(namespace=NAMESPACE)
        self.assertEqual(len(records), 1)
        self.assertEqual([i for i in ids if i], [records[0]["signal_id"]])
        original, other = (base, strict) if ids[0] else (strict, base)
        self.assertEqual(records[0]["picks"], original["picks"])
        self.assertEqual(ledger.publish(original, namespace=NAMESPACE, next_session=NEXT), records[0])
        with self.assertRaises(ConflictError):
            ledger.publish(other, namespace=NAMESPACE, next_session=NEXT)
        self.assertEqual(Ledger(path).signals(namespace=NAMESPACE), records)
        self.assertEqual(ledger.signals(), [])

    def test_friday_to_monday_realized_payoff_reconciles_after_costs(self):
        cfg = ReplayConfig(exit_mode="open")
        result = replay(market(self.folder), DAY, NEXT, cfg)
        stats = result["metrics"]
        self.assertTrue(stats["complete"])
        self.assertEqual(stats["closed"], 2)
        self.assertEqual(stats["win_rate"], 0)
        net = 0
        for order in result["orders"]:
            buy, sell = order["entry"], order["exit"]
            self.assertEqual(buy["timestamp"], DAY + "T14:36:00+08:00")
            self.assertEqual(sell["timestamp"], NEXT + "T09:31:00+08:00")
            self.assertEqual(buy["shares"], sell["shares"])
            self.assertEqual(buy["shares"], 700)
            self.assertEqual(buy["price"], 10.21)
            self.assertEqual(sell["price"], 10.09)
            self.assertGreaterEqual(buy["commission"], cfg.min_commission)
            self.assertGreaterEqual(sell["commission"], cfg.min_commission)
            self.assertEqual(sell["sell_tax"], 3.53)
            self.assertEqual(order["net_pnl"], -97.53)
            pnl = sell["cash_flow"] + buy["cash_flow"]
            self.assertLess(pnl, (10.10 - 10.20) * buy["shares"])
            self.assertAlmostEqual(order["net_pnl"], pnl, places=2)
            net += pnl
        self.assertAlmostEqual(result["days"][-1]["cash"], cfg.initial_cash + net, places=2)
        self.assertAlmostEqual(stats["total_return"], net / cfg.initial_cash, places=7)

    def test_pre_order_prices_cannot_fill_after_the_market_moves_away(self):
        result = replay(market(self.folder, late_price=10.80), DAY, NEXT)
        self.assertEqual(result["metrics"]["no_fill"], 2)
        self.assertEqual(result["metrics"]["closed"], 0)
        self.assertIsNone(result["metrics"]["win_rate"])
        self.assertEqual(result["days"][-1]["cash"], ReplayConfig().initial_cash)

    def test_missing_next_open_cannot_be_marked_a_loss_or_a_success(self):
        data = market(self.folder, missing=(SYMBOLS[0], f"{NEXT} 09:31:00"))
        report = replay(data, DAY, NEXT, ReplayConfig(exit_mode="open"))
        self.assertFalse(report["metrics"]["complete"])
        self.assertGreaterEqual(report["metrics"]["unresolved"], 1)
        self.assertIsNone(report["metrics"]["total_return"])

    def test_uncovered_end_is_not_clipped_to_last_available_session(self):
        data = market(self.folder)
        with self.assertRaises(ValueError):
            replay(data, DAY, "2025-07-08")

    def test_unknown_entry_does_not_release_cash_and_exit_repair_is_append_only(self):
        incomplete = market(self.folder, missing=(SYMBOLS[0], f"{DAY} 14:36:00"))
        report = replay(incomplete, DAY, NEXT)
        self.assertIsNone(report["days"][0]["cash"])
        self.assertEqual(report["days"][1]["status"], "FROZEN")
        self.assertFalse(report["metrics"]["complete"])
        ledger = Ledger(self.folder / "repair.sqlite")
        frozen = ledger.publish(report["days"][0]["signal"], namespace=NAMESPACE, next_session=NEXT)

        def verify(result):
            return ledger.verify(frozen["signal_id"], session=NEXT,
                                 outcomes={o["symbol"]: o for o in result["orders"]})

        before = verify(report)
        self.assertEqual(before["pending"], [SYMBOLS[0]])
        partial = replay(market(self.folder, missing=(SYMBOLS[0], f"{NEXT} 09:31:00")), DAY, NEXT)
        self.assertEqual(verify(partial)["status"], "pending")
        repaired = verify(replay(market(self.folder), DAY, NEXT))
        self.assertEqual(repaired["status"], "complete")
        self.assertEqual(repaired["outcomes"][SYMBOLS[1]], before["outcomes"][SYMBOLS[1]])
        self.assertEqual(verify(report), repaired)
        self.assertEqual(ledger.signals(namespace=NAMESPACE), [frozen])
