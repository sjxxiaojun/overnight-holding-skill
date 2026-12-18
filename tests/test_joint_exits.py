from dataclasses import replace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from research.joint.exits import (
    CONTROL, LABELS, POLICIES, ExitCosts, ExitSession, FrozenEntry, MinuteBar,
    OpeningContext, simulate_exit,
)
from research.joint.paired_exits import _daily, _read_entries, _summarize


def tape():
    entry = FrozenEntry("2025-01-02", "2025-01-03", "600000.XSHG", 10, 700, 5.07, 9.99)
    bars = {
        label: MinuteBar(label, 10, 10.02, 9.98, 10, 20000, 200000)
        for label in LABELS
    }
    return entry, ExitSession(entry.exit_day, entry.symbol, bars, 9, 10)


class JointExitsTest(unittest.TestCase):
    def test_frozen_routes_attempt_the_declared_label(self):
        for route, label in (
            ("open_0930", "09:31"), (CONTROL, "09:35"), ("time_0935", "09:36"),
            ("time_0945", "09:46"), ("time_1000", "10:01"), ("time_1030", "10:31"),
            ("fixed_bracket", "10:31"), ("trailing_stop", "10:31"),
            ("opening_strength", "09:36"), ("sector_breadth", "09:36"),
        ):
            with self.subTest(route=route):
                entry, session = tape()
                result = simulate_exit(entry, session, route, context=OpeningContext(-0.01, 0.7))
                assert result.status == "closed"
                assert result.first_label == result.fill_label == label
        assert set(POLICIES) == {
            "open_0930", CONTROL, "time_0935", "time_0945", "time_1000", "time_1030",
            "fixed_bracket", "trailing_stop", "opening_strength", "sector_breadth",
        }

    def test_dual_touch_prefers_stop_and_uses_next_bar(self):
        entry, session = tape()
        session.bars["09:31"] = MinuteBar("09:31", 10, 10.4, 9.6, 10, 20000, 200000)
        session.bars["09:32"] = MinuteBar("09:32", 9.95, 9.96, 9.94, 9.95, 20000, 199000)
        result = simulate_exit(entry, session, "fixed_bracket")
        assert (result.observed_at, result.fill_label, result.trigger) == ("09:31", "09:32", "stop")
        assert result.reference == 9.95
        assert result.price == 9.94


    def test_trailing_stop_uses_prior_high_only(self):
        entry, session = tape()
        session.bars["09:31"] = MinuteBar("09:31", 10, 10.4, 9.99, 10.4, 20000, 203000)
        session.bars["09:32"] = MinuteBar("09:32", 10.4, 10.4, 10.21, 10.25, 20000, 206000)
        result = simulate_exit(entry, session, "trailing_stop")
        assert result.observed_at == "09:32"
        assert result.fill_label == "09:33"
        assert result.observation == {"watermark": 10.4, "stop": 10.24}


    def test_opening_conditions_only_use_0935_then_submit_later(self):
        entry, session = tape()
        session.bars["09:35"] = MinuteBar("09:35", 10.08, 10.09, 10.05, 10.07, 20000, 201200)
        session.bars["09:36"] = MinuteBar("09:36", 10.03, 10.06, 9.3, 9.3, 20000, 199000)
        strength = simulate_exit(entry, session, "opening_strength")
        breadth = simulate_exit(entry, session, "sector_breadth", context=OpeningContext(0.001, 0.55))
        assert strength.first_label == breadth.first_label == "10:01"
        assert strength.observed_at == breadth.observed_at == "09:35"
        assert simulate_exit(entry, session, "sector_breadth").reason == "missing_opening_context"


    def test_locked_order_remains_pending_through_volume_failure(self):
        entry, session = tape()
        session.bars["09:31"] = MinuteBar("09:31", 9.8, 10, 9.67, 9.8, 20000, 196000)
        session.bars["09:32"] = MinuteBar("09:32", 9, 9.8, 9, 9.7, 20000, 185000)
        session.bars["09:33"] = replace(session.bars["09:33"], volume=100, amount=1000)
        result = simulate_exit(entry, session, "fixed_bracket")
        assert result.trigger == "stop"
        assert result.fill_label == "09:34"
        assert result.blocked_attempts == {"limit_down": 1, "insufficient_exit_volume": 1}


    def test_needed_missing_bars_are_unresolved_even_before_a_possible_later_fill(self):
        entry, session = tape()
        del session.bars["09:31"]
        assert simulate_exit(entry, session, "fixed_bracket").reason == "missing_observation_bar"
        assert simulate_exit(entry, session, "open_0930").reason == "missing_execution_bar"
        assert simulate_exit(entry, session, CONTROL).status == "closed"
        del session.bars["10:31"]
        assert simulate_exit(entry, session, CONTROL).status == "closed"
        assert simulate_exit(entry, session, "time_1030").reason == "missing_execution_bar"


    def test_non_cent_limit_guard_never_creates_a_synthetic_fill(self):
        entry, session = tape()
        session.bars["09:31"] = MinuteBar("09:31", 9.01, 9.02, 9.0, 9.01, 20000, 180200)
        result = simulate_exit(entry, replace(session, limit_down=9.005), "open_0930")
        assert result.fill_label == "09:32"
        assert result.blocked_attempts == {"slipped_limit_down": 1}


    def test_t_plus_one_and_corporate_action_are_enforced(self):
        entry, session = tape()
        early = simulate_exit(entry, replace(session, day=entry.entry_day), CONTROL)
        action = simulate_exit(entry, replace(session, corporate_action=True), CONTROL)
        assert early.status == action.status == "unresolved"
        assert early.reason == "t_plus_one"
        assert action.reason == "corporate_action"
        assert simulate_exit(entry, replace(session, limit_down=None), CONTROL).reason == "missing_exit_limit"


    def test_fee_stress_keeps_buy_price_quantity_and_denominator_frozen(self):
        entry, session = tape()
        costs = ExitCosts(sell_tax_rate=0.001, transfer_fee_rate=0.00002)
        base = simulate_exit(entry, session, CONTROL, costs)
        double = simulate_exit(entry, session, CONTROL, costs.scaled(2), entry_stress_charge=12.07)
        assert base.notional == double.notional == 6993
        assert base.commission == 5 and double.commission == 10
        assert base.sell_tax == 6.99 and double.sell_tax == 13.99
        assert base.transfer_fee == 0.14 and double.transfer_fee == 0.28
        assert base.net_pnl == -24.2 and double.net_pnl == -48.41
        assert base.net_return == base.net_pnl / entry.debit
        assert double.net_return == double.net_pnl / entry.debit

    def test_paired_daily_ledger_keeps_blocked_sessions_unknown(self):
        entry, session = tape()
        key = (entry.entry_day, entry.symbol)
        lots = {key: (entry, {"notional": 7000})}
        results = {"5bp": {
            policy: {key: simulate_exit(entry, session, policy)}
            for policy in POLICIES
        }}
        baseline = {
            "2025-01-02": ("SIGNAL", 1, 0),
            "2025-01-03": ("RISK_OFF", 0, 0),
            "2025-01-06": ("BLOCKED", 0, 0),
            "2025-01-07": ("SIGNAL", 0, 1),
        }
        rows = {(r["strategy"], r["day"]): r for r in _daily("original", list(baseline), baseline, lots, results)}
        for day, status in baseline.items():
            if status[0] == "BLOCKED" or status[2]:
                assert rows[(CONTROL, day)]["account_100k_return"] is None
        assert rows[(CONTROL, "2025-01-03")]["account_100k_return"] == 0
        assert rows[(CONTROL, "2025-01-02")]["account_100k_return"] < 0
        assert rows[("sector_breadth", "2025-01-02")]["account_100k_return"] is None
        summary = _summarize(lots, results)["5bp"]
        assert summary["common_filled_trades"] == 0
        assert summary["policies"]["time_0935"]["paired_delta_vs_legacy"]["trades"] == 1

    def test_frozen_settlement_cannot_cross_annual_fold_boundary(self):
        entry = {
            "universe": "original", "source_scenario": "baseline_v4", "date": "2024-12-31",
            "exit_day": "2025-01-02", "symbol": "600000.XSHG", "price": 10.0, "shares": 100,
            "entry_fee": 5.0, "reference": 10.0, "notional": 1000.0,
            "entry": {"price": 10.0, "shares": 100, "reference": 10.0, "notional": 1000.0, "cash_flow": -1005.0},
        }
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "frozen_entries.jsonl"
            path.write_text(json.dumps(entry), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "outside the entry's next exchange session or fold"):
                _read_entries(path, "original", [entry["date"], entry["exit_day"]], {})
