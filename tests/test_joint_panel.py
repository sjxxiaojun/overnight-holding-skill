import importlib.util
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import numpy as np
import pandas as pd

if importlib.util.find_spec("duckdb") is not None:
    import duckdb

    from research.joint.panel import _assemble, summarize_minutes


@unittest.skipUnless(importlib.util.find_spec("duckdb"), "research dependency duckdb required")
class JointPanelTest(unittest.TestCase):
    def test_prefix_excludes_future_and_requires_actual_labels(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        tmp_path = Path(temp.name)
        day = "2024-02-01"
        minute = pd.date_range(f"{day} 09:30", f"{day} 11:30", freq="min").append(
            pd.date_range(f"{day} 13:01", f"{day} 14:31", freq="min")
        )
        close = 10 + np.arange(len(minute)) / 100
        bars = pd.DataFrame({
            "symbol": "600030", "timestamp": minute,
            "open": close, "high": close, "low": close, "close": close,
            "volume": 1_000, "turnover": close * 1_000,
        })
        with duckdb.connect() as db:
            def aggregate(frame):
                db.register("bars", frame)
                path = tmp_path / "bars.parquet"
                db.sql("select * from bars").write_parquet(str(path))
                return summarize_minutes(db, [path], day, day).df()

            original = aggregate(bars)
            self.assertEqual(original.shape[0], 1)
            self.assertEqual(original.at[0, "prefix_bars"], 210)
            self.assertEqual(original.at[0, "open"], 10)
            self.assertEqual(original.at[0, "signal_price"], 12.09)
            self.assertAlmostEqual(original.at[0, "momentum_5m"], 12.09 / 12.04 - 1)
            self.assertAlmostEqual(original.at[0, "vwap"], 11.045)
            self.assertAlmostEqual(original.at[0, "amount_5m"], 60_350)
            self.assertAlmostEqual(original.at[0, "signed_amount_5m"], 60_350)
            bars.loc[bars.timestamp.gt(pd.Timestamp(f"{day} 14:29")), "turnover"] = 10**14
            pd.testing.assert_frame_equal(aggregate(bars), original)
            self.assertTrue(aggregate(bars.drop(index=0)).empty)
            self.assertTrue(aggregate(pd.concat([bars, bars.iloc[[0]]])).empty)
            last = bars.timestamp.eq(pd.Timestamp(f"{day} 14:29"))
            bars.loc[last, ["volume", "turnover"]] = 0
            self.assertTrue(aggregate(bars).empty)


    def test_stock_snapshot_has_no_same_day_eod_and_keeps_calendar_gaps(self):
        day = pd.date_range("2024-01-02", periods=24, freq="B")
        codes = ["600030", "510210"]
        prefix = pd.concat([
            pd.DataFrame({"day": day, "code": code, "open": 10.3, "high": 10.4, "low": 10.1,
                          "signal_price": 10.3, "amount": 800_000, "prefix_bars": 210,
                          **{f"amount_{w}m": 1_000 for w in (5, 15, 30)},
                          **{f"momentum_{w}m": 0.01 for w in (5, 15, 30)}})
            for code in codes
        ], ignore_index=True)
        history = pd.concat([
            pd.DataFrame({"day": day, "code": code, "adj_factor": 1.0, "raw_close": 20.0,
                          "raw_low": 19.8, "daily_amount": 1_000_000, "is_st": False})
            for code in codes
        ], ignore_index=True)
        roster = pd.DataFrame({"code": ["600030"], "symbol": ["600030.XSHG"],
                               "board": ["MAIN"], "sector": ["券商"],
                               "ipo_date": [pd.Timestamp("2010-01-04")],
                               "out_date": pd.to_datetime([None])})
        target = day[21]
        target_text = target.strftime("%Y-%m-%d")
        action = history.code.eq("600030") & history.day.ge(target)
        history.loc[action, "adj_factor"] = 2.0
        base = _assemble(history, prefix, roster, target)
        self.assertEqual(base.at[0, "raw_prev_close"], 20)
        self.assertEqual(base.at[0, "prev_close"], 10)
        self.assertAlmostEqual(base.at[0, "change_rate"], 0.03)
        self.assertAlmostEqual(base.at[0, "ma5"], 10.06)
        self.assertEqual(base.at[0, "relative_amount_15m"], 1)
        self.assertTrue(base.at[0, "eligible"])
        history.loc[action, ["raw_close", "raw_low", "daily_amount", "is_st"]] = [99.0, 88.0, 0, True]
        changed_future = _assemble(history, prefix, roster, target)
        pd.testing.assert_frame_equal(changed_future.loc[changed_future.day.eq(target_text)], base.iloc[[0]])
        self.assertFalse(changed_future.at[1, "eligible"])

        history.loc[history.code.eq("600030") & history.day.eq(day[5]), "raw_close"] = np.nan
        gap = _assemble(history, prefix, roster, target)
        self.assertFalse(gap.at[0, "eligible"])
        self.assertEqual(gap.at[0, "prefix_bars"], 210)
        self.assertEqual(gap.at[0, "source_coverage"], 0)

        stock = history.code.eq("600030")
        history.loc[stock, ["raw_close", "raw_low", "adj_factor", "daily_amount", "is_st"]] = [
            58.0, 57.4, 1.432362, 1_000_000, False,
        ]
        prefix.loc[prefix.code.eq("600030"), ["signal_price", "low"]] = [59.05, 57.4]
        at_equal_low = _assemble(history, prefix, roster, target)
        self.assertEqual(at_equal_low.at[0, "prev_low"], 57.4)
        self.assertEqual(at_equal_low.at[0, "hl_streak"], 3)
