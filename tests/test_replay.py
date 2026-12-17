"""Synthetic execution edge cases with fixed signals and an exchange calendar."""
import json
import unittest
from unittest.mock import patch

import pandas as pd

from overnight_v4.data import DataError, expected_minutes
from overnight_v4.replay import ReplayConfig, replay, replay_signal


FRI, MON, TUE = "2025-01-03", "2025-01-06", "2025-01-07"
SYMBOL = "600001.XSHG"


def signal(day=FRI):
    return {"date": day, "status": "SIGNAL",
            "picks": [{"symbol": SYMBOL, "trigger_low": 9.90, "trigger_high": 10.05,
                       "weight": 0.08}]}


class Tape:
    sessions = (FRI, MON, TUE)

    def __init__(self):
        self.master, self.tapes = {}, {}
        for day in self.sessions:
            self.master[day] = pd.DataFrame([{
                "status": "TRADING", "risk": "NORMAL", "verified": 1, "board": "MAIN",
                "limit_up": 11., "limit_down": 9., "adj_factor": 1.,
            }], index=[SYMBOL])
            self.tapes[day] = pd.DataFrame({
                "timestamp": expected_minutes(day), "open": 10., "low": 9.98,
                "high": 10.02, "close": 10., "volume": 50_000, "amount": 500_000.,
            })

    def next_session(self, day):
        return self.sessions[self.sessions.index(day) + 1]

    def master_at(self, day):
        return self.master[day]

    def bars(self, symbol, day, cutoff="15:00"):
        tape = self.tapes[day]
        rows = tape[tape.timestamp <= expected_minutes(day, cutoff)[-1]]
        if rows.empty or (rows.high < rows.low).any():
            raise DataError("missing or invalid minutes")
        return rows

    def change(self, day, minute, **values):
        tape = self.tapes[day]
        mask = tape.timestamp.dt.strftime("%H:%M") == minute
        for key, value in values.items():
            tape.loc[mask, key] = value


class ReplayTest(unittest.TestCase):
    def setUp(self):
        self.market = Tape()

    def single(self, **kwargs):
        return replay_signal(self.market, signal(), ReplayConfig(**kwargs))[0]

    def portfolio(self, end=MON, **kwargs):
        with patch("overnight_v4.replay.select", side_effect=lambda _, d, *a: signal(d)):
            return replay(self.market, FRI, end, ReplayConfig(**kwargs))

    def test_ticks_minimum_commission_tax_and_cash_reconcile(self):
        self.market.change(FRI, "14:35", open=9.5, low=9.5)
        self.market.change(MON, "09:31", open=10.2, high=10.2)
        result = self.portfolio()
        order = result["orders"][0]
        self.assertEqual(order["entry"]["shares"], 700)
        self.assertEqual(order["entry"]["price"], 10.01)
        self.assertEqual(order["entry"]["cash_flow"], -7012.)
        self.assertEqual(order["exit"]["price"], 10.19)
        self.assertEqual(order["exit"]["sell_tax"], 3.57)
        self.assertEqual(order["net_pnl"], 112.43)
        self.assertEqual(result["days"][0]["equity"], 99988.)
        self.assertEqual(result["days"][0]["exposure"], 7000.)
        self.assertEqual(result["days"][1]["equity"], 100112.43)
        self.assertAlmostEqual(result["metrics"]["max_drawdown"], 12 / 100000)
        self.assertEqual(result["days"][-1]["status"], "LIQUIDATION_ONLY")
        self.assertEqual(json.dumps(result, allow_nan=False), json.dumps(self.portfolio()))

    def test_dual_touch_is_stop_first_but_known_open_has_priority(self):
        self.market.change(MON, "09:31", high=10.5, low=9.3)
        order = self.single(exit_mode="bracket", slippage_bps=0)
        self.assertEqual(order["reason"], "stop")
        self.assertEqual(order["exit"]["price"], 9.70)
        for opening, expected in [(9.4, "gap_stop"), (10.4, "gap_target")]:
            self.market.change(MON, "09:31", open=opening)
            order = self.single(exit_mode="bracket", slippage_bps=0)
            self.assertEqual(order["reason"], expected)
            self.assertEqual(order["exit"]["price"], opening)

    def test_expiry_uses_next_open_before_later_extremes(self):
        self.market.change(MON, "10:31", open=9.90, high=10.90, low=9.20)
        order = self.single(exit_mode="bracket", slippage_bps=0)
        self.assertEqual(order["reason"], "time")
        self.assertEqual(order["exit"]["price"], 9.90)
        self.assertEqual(order["exit"]["timestamp"][:16], MON + "T10:31")

    def test_slippage_cannot_cross_buy_ceiling(self):
        self.market.change(FRI, "14:36", open=10.05, high=10.10)
        self.assertEqual(self.single()["reason"], "outside_trigger")
        self.assertEqual(self.single(slippage_bps=0)["status"], "closed")

    def test_limit_and_volume_rejections_do_not_generate_pnl(self):
        for changes, reason in [
            (dict(open=11., high=11., low=11., close=11.), "limit_up"),
            (dict(open=10., high=10., low=10., close=10., volume=100), "insufficient_volume")
        ]:
            self.market.change(FRI, "14:36", **changes)
            order = self.single()
            self.assertEqual(order["status"], "no_fill")
            self.assertEqual(order["reason"], reason)
            self.assertIsNone(order["net_pnl"])
            self.assertIsNone(order["entry"])

    def test_blocked_stop_remains_a_sell_instruction_on_recovery(self):
        self.market.change(MON, "09:31", low=9.50, volume=100)
        self.market.change(MON, "09:32", open=9.60, low=9.60)
        order = self.single(exit_mode="bracket", slippage_bps=0)
        self.assertEqual(order["reason"], "stop")
        self.assertEqual(order["trigger_at"][:16], MON + "T09:31")
        self.assertEqual(order["exit"]["timestamp"][:16], MON + "T09:32")
        self.assertEqual(order["exit"]["price"], 9.60)

    def test_no_trade_minute_cannot_trigger_a_stop(self):
        self.market.change(MON, "09:31", open=9.20, low=9.20, high=9.20,
                           close=9.20, volume=0, amount=0)
        order = self.single(exit_mode="bracket")
        self.assertEqual(order["reason"], "time")

    def test_no_setup_day_is_counted_separately_from_blocked(self):
        for status in ("NO_SETUP", "BLOCKED"):
            empty = {"date": FRI, "status": status, "picks": []}
            with patch("overnight_v4.replay.select", return_value=empty):
                metrics = replay(self.market, FRI, MON)["metrics"]
            self.assertEqual(metrics["complete"], status == "NO_SETUP")
            self.assertEqual(metrics["flat_day_rate"], 1.0 if status == "NO_SETUP" else None)
            self.assertIsNone(metrics["win_rate"])

    def test_unresolved_limit_down_never_reuses_capital(self):
        self.market.tapes[MON][["open", "low", "high", "close"]] = 9.
        report = self.portfolio(TUE)
        self.assertEqual(len(report["orders"]), 1)
        self.assertEqual(report["orders"][0]["reason"], "limit_down")
        self.assertIsNone(report["orders"][0]["net_pnl"])
        self.assertEqual(report["days"][-1]["holdings"], [SYMBOL])
        self.assertEqual(report["days"][-1]["cash"], 92988.)
        self.assertIsNone(report["days"][-1]["equity"])
        self.assertFalse(report["metrics"]["complete"])
        self.assertIsNone(report["metrics"]["total_return"])

    def test_suspension_and_corporate_actions_cannot_fabricate_exits(self):
        for field, change, reason in [("adj_factor", 2., "corporate_action"),
                                       ("status", "SUSPENDED", "untradable_exit")]:
            self.market.master[MON].at[SYMBOL, field] = change
            order = self.single()
            self.assertEqual(order["reason"], reason)
            self.assertIsNone(order["exit"])

    def test_unobserved_entry_freezes_future_purchases(self):
        tape = self.market.tapes[FRI]
        self.market.tapes[FRI] = tape[tape.timestamp.dt.strftime("%H:%M") != "14:36"]
        report = self.portfolio(TUE)
        self.assertEqual(len(report["orders"]), 1)
        self.assertEqual(report["metrics"]["unresolved"], 1)
        self.assertFalse(report["metrics"]["complete"])
        self.assertIsNone(report["days"][0]["cash"])
        self.assertEqual(report["days"][1]["status"], "FROZEN")

    def test_bad_future_bars_cannot_undo_fills(self):
        expected = self.single()
        self.market.change(FRI, "14:45", high=9.4)
        self.market.change(MON, "10:00", high=9.4)
        self.assertEqual(self.single(), expected)
        self.assertIsNone(self.portfolio()["metrics"]["max_drawdown"])

    def test_opportunity_is_post_exit_only_and_requires_a_complete_day(self):
        self.market.change(MON, "14:59", high=10.20, low=9.50)
        full = self.portfolio(slippage_bps=0)
        self.assertEqual(full["metrics"]["win_rate"], 0)
        self.assertEqual(full["metrics"]["opportunity_2pct_rate"], 1)
        self.assertEqual(full["opportunities"][0]["max_adverse"], -.05)
        self.assertEqual(full["orders"][0]["exit_bar"]["high"], 10.02)
        self.market.tapes[MON] = self.market.tapes[MON].iloc[:-1]
        partial = self.portfolio(slippage_bps=0)
        self.assertEqual(full["orders"], partial["orders"])
        self.assertTrue(partial["metrics"]["complete"])
        self.assertEqual(partial["metrics"]["opportunity_total"], 1)
        self.assertEqual(partial["metrics"]["opportunity_observed"], 0)
        self.assertIsNone(partial["metrics"]["opportunity_2pct_rate"])

    def test_star_minimum_quantity_and_proportional_fee(self):
        self.market.master[FRI].at[SYMBOL, "board"] = "STAR"
        self.assertEqual(self.single(initial_cash=20000)["reason"], "insufficient_budget")
        order = self.single(commission_rate=.01, slippage_bps=0)
        self.assertEqual(order["entry"]["commission"], 70.)

    def test_calendar_config_and_order_guards(self):
        for kwargs in (dict(initial_cash=True), dict(slippage_bps=float("nan")),
                       dict(exit_time="11:30"), dict(participation=0), dict(stop_loss=-.1)):
            with self.assertRaises(ValueError):
                ReplayConfig(**kwargs)
        with self.assertRaises(ValueError):
            self.portfolio("2025-01-08")
        with self.assertRaises(ValueError):
            replay(self.market, "2025-01-05", TUE)
        with self.assertRaises(ValueError):
            replay_signal(self.market, dict(signal(), next_session=TUE))
        bad = signal()
        bad["picks"][0]["weight"] = 1.2
        with self.assertRaises(ValueError):
            replay_signal(self.market, bad)
