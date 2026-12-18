"""Test portfolio execution details that differ from strict V4 single-run replay."""
from datetime import datetime
import unittest

from research.joint.portfolio import (
    BASE_EXIT, COST_SCENARIOS, ENTRY_LABEL, MARK_LABEL, MARKET_ETF, EntryBar, Metadata,
    PortfolioMarket, _size, replay_year,
)

FRIDAY = "2023-08-25"
MONDAY = "2023-08-28"
TUESDAY = "2023-08-29"
SYMBOL = "600001.XSHG"
PICK = {
    "symbol": SYMBOL, "sector": "Test", "trigger_low": 9.90,
    "trigger_high": 10.05, "weight": 0.08,
}
SIGNAL = {"status": "SIGNAL", "coverage": 1, "picks": [PICK]}
COSTS = COST_SCENARIOS[0]


def market_for(days):
    market = PortfolioMarket(None, "unused.parquet", [], days)
    for day in days:
        market.covered.update(((day, SYMBOL), (day, MARKET_ETF)))
        market.meta[(day, SYMBOL)] = Metadata("Test", "MAIN", 10, 1, False, 0.09)
        market.bars[(day, SYMBOL)] = {
            label: EntryBar(label, 10, 10.02, 9.98, 10, 50000, 500000,
                            datetime.fromisoformat(f"{day}T{label}"))
            for label in ("09:31", "09:35", ENTRY_LABEL, MARK_LABEL)
        }
    return market


class JointPortfolioTests(unittest.TestCase):
    def test_t_plus_one_liquidation_and_dated_fee_reconcile(self):
        days = [FRIDAY, MONDAY]
        summary, curve, orders = replay_year(
            market_for(days), days, {FRIDAY: SIGNAL, MONDAY: SIGNAL}, COSTS
        )
        self.assertEqual(len(orders), 1)
        order = orders[0]
        self.assertEqual(order["entry"]["shares"], 700)
        self.assertEqual(order["entry"]["timestamp"], f"{FRIDAY}T14:36:00")
        self.assertEqual(order["exit"]["strategy"], BASE_EXIT)
        self.assertEqual(order["exit"]["fill_label"], "09:35")
        self.assertEqual(order["sell_day"], MONDAY)
        self.assertEqual(order["entry"]["transfer_fee"], 0.07)
        self.assertEqual(order["exit"]["transfer_fee"], 0.07)
        self.assertEqual(order["exit"]["sell_tax"], 3.50)
        self.assertEqual(curve[-1]["status"], "LIQUIDATION_ONLY")
        self.assertEqual(curve[-1]["cash"], 99972.36)
        self.assertAlmostEqual(summary["net_return"], -0.0002764)

    def test_missing_execution_evidence_stays_visible_and_carries(self):
        days = [FRIDAY, MONDAY, TUESDAY]
        market = market_for(days)
        del market.bars[(MONDAY, SYMBOL)]["09:35"]
        summary, curve, orders = replay_year(market, days, {d: SIGNAL for d in days}, COSTS)
        self.assertEqual(curve[1]["status"], "CARRY_BLOCK")
        self.assertEqual(curve[1]["positions"], 1)
        self.assertEqual(summary["delayed_exit_trades"], 1)
        self.assertEqual(orders[0]["exit_attempts"][0]["reason"], "missing_execution_bar")
        self.assertEqual(orders[0]["exit_attempts"][1]["fill_label"], "09:31")
        self.assertEqual(orders[0]["sell_day"], TUESDAY)

    def test_missing_entry_bar_suppresses_account_summary_without_inventing_fill(self):
        days = [FRIDAY, MONDAY]
        market = market_for(days)
        del market.bars[(FRIDAY, SYMBOL)][ENTRY_LABEL]
        summary, curve, orders = replay_year(market, days, {FRIDAY: SIGNAL}, COSTS)
        self.assertEqual(orders[0]["status"], "unknown_entry")
        self.assertEqual(summary["no_fills"], 0)
        self.assertIsNone(summary["net_return"])
        self.assertIsNone(curve[0]["net_strategy_return"])

    def test_legacy_action_economic_proxy_is_explicit(self):
        days = [FRIDAY, MONDAY]
        market = market_for(days)
        market.meta[(MONDAY, SYMBOL)] = Metadata("Test", "MAIN", 10, 1.01, False, 0.09)
        summary, _, orders = replay_year(market, days, {FRIDAY: SIGNAL}, COSTS)
        order = orders[0]
        self.assertEqual(summary["corporate_action_proxy_trades"], 1)
        self.assertAlmostEqual(order["adjustment_ratio"], 1.01)
        self.assertEqual(order["corporate_action_proxy"], 69.93)
        self.assertEqual(summary["closed_pnl_cny"], 42.29)

    def test_round_lot_and_historical_cost_boundaries(self):
        cfg = COSTS.replay("2023-08-25")
        self.assertEqual(cfg.sell_tax_rate, 0.001)
        self.assertEqual(COSTS.replay("2023-08-28").sell_tax_rate, 0.0005)
        self.assertEqual(COSTS.transfer("2022-04-28"), 0.00002)
        self.assertEqual(COSTS.transfer("2022-04-29"), 0.00001)
        self.assertEqual(_size(8000, 45, "MAIN", cfg, COSTS.transfer(FRIDAY)), 100)
        self.assertEqual(_size(8000, 45, "STAR", cfg, COSTS.transfer(FRIDAY)), 0)
        self.assertEqual(_size(8000, 20, "STAR", cfg, COSTS.transfer(FRIDAY)), 300)


if __name__ == "__main__":
    unittest.main()
