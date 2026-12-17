"""Small independent CSV fixtures for the point-in-time boundary."""
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from overnight_v4.data import BENCHMARK, DataError, MarketData, expected_minutes


DAY = "2026-09-24"
NEXT = "2026-09-28"
PREV = "2026-09-23"
SYM = "600001.XSHG"
OTHER = "600002.XSHG"


class DataContract(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.calendar = pd.DataFrame({"date": [PREV, DAY, NEXT]})
        self.master = pd.DataFrame([dict(
            date=DAY, symbol=SYM, name="合成样本", sector="样本行业", board="MAIN",
            verified=1, adj_factor=2, risk="NORMAL", status="TRADING", limit_up=11, limit_down=9,
        )])
        daily, minutes = [], []
        for symbol in (SYM, BENCHMARK):
            close = 20 if symbol == SYM else 3000
            daily.append(dict(date=PREV, symbol=symbol, open=close, high=close+1, low=close-1,
                              close=close, adj_factor=1, volume=1000, amount=1000*close))
            price = 10 if symbol == SYM else 3000
            for end in ("09:31", "09:32", "09:33"):
                minutes.append(dict(timestamp=f"{DAY} {end}:00", symbol=symbol, open=price,
                                    high=price, low=price, close=price, volume=100, amount=100*price))
        self.daily, self.minutes = pd.DataFrame(daily), pd.DataFrame(minutes)

    def load(self):
        for file in ("calendar", "master", "daily", "minutes"):
            getattr(self, file).to_csv(self.folder / f"{file}.csv", index=False)
        return MarketData.from_csv(self.folder)

    def snap(self, **kwargs):
        return self.load().snapshot(DAY, cutoff="09:32", lookback=1, **kwargs)

    def record(self):
        self.master["available_at"] = f"{DAY} 09:00:00"
        self.daily["available_at"] = f"{PREV} 15:10:00"
        self.minutes["available_at"] = self.minutes.timestamp + "+08:00"

    def test_shanghai_endpoints_and_exchange_sessions(self):
        market = self.load()
        self.assertEqual(market.next_session(DAY), NEXT)
        self.assertEqual(len(expected_minutes(DAY)), 240)
        times = expected_minutes(DAY, "14:30")
        self.assertEqual(len(times), 210)
        self.assertEqual(times[120].strftime("%H:%M"), "13:01")
        self.assertEqual(times[-1].isoformat(), f"{DAY}T14:30:00+08:00")
        for cutoff in ("09:30", "12:00", "14:30:00", "15:01"):
            with self.assertRaises(DataError):
                expected_minutes(DAY, cutoff)
        with self.assertRaises(DataError):
            market.snapshot("2026-09-25")
        with self.assertRaises(DataError):
            market.next_session(NEXT)
        with self.assertRaises(DataError):
            market.master_at(NEXT)
        for bad in ("2026-09-25", "2026-09-26", "2026-02-30", DAY):
            self.calendar.loc[3] = [bad]
            with self.assertRaises(DataError):
                self.load()

    def test_adjusted_indicators_but_raw_execution_and_benchmark(self):
        s = self.snap()
        self.assertEqual(s.daily[SYM].iloc[0].close, 10)
        self.assertEqual(s.daily[SYM].iloc[0].low, 9.5)
        self.assertEqual(s.daily[SYM].iloc[0].amount, 20_000)
        self.assertEqual(s.daily[BENCHMARK].iloc[0].close, 3000)
        self.assertEqual(s.today[SYM]["amount"], 2000)
        self.assertEqual(self.load().bars(SYM, DAY, "09:32").close.tolist(), [10, 10])
        self.assertEqual(s.provenance["availability"], "assumed_bar_end")
        with self.assertRaises(DataError):
            self.snap(require_available_at=True)

    def test_causal_hash_ignores_eod_and_future_but_tracks_actual_edits(self):
        original = self.snap()
        self.daily.loc[2] = self.daily.iloc[0]
        self.daily.loc[2, ["date", "close"]] = [DAY, -1]
        self.minutes.loc[2, "low"] = 0
        self.minutes["future_returns"] = 999
        self.master.loc[1] = self.master.iloc[0]
        self.master.loc[1, ["date", "verified"]] = [NEXT, 0]
        changed = self.snap()
        self.assertEqual(changed.input_hash, original.input_hash)
        self.assertNotIn("future_returns", changed.minutes[SYM])
        market = self.load()
        self.assertEqual(len(market.bars(SYM, DAY, "09:32")), 2)
        with self.assertRaises(DataError):
            market.bars(SYM, DAY)
        self.minutes.loc[1, ["volume", "amount"]] = [120, 1200]
        self.assertNotEqual(self.snap().input_hash, original.input_hash)

    def test_recorded_availability_enforced_on_all_inputs(self):
        self.record()
        self.assertEqual(self.snap(require_available_at=True).provenance["availability"], "recorded")
        for source, index, when in [
            ("master", 0, f"{DAY} 14:00:00"), ("daily", 0, f"{DAY} 09:33:00"),
            ("daily", 0, f"{PREV} 14:59:59"), ("minutes", 0, f"{DAY} 09:30:00"),
            ("minutes", 1, f"{DAY} 09:32:00.001"), ("minutes", 1, f"{DAY} 09:32:00Z"),
        ]:
            with self.subTest(source=source, when=when), self.assertRaises(DataError):
                self.record()
                getattr(self, source).loc[index, "available_at"] = when
                self.snap()
        self.record()
        del self.daily["available_at"]
        self.assertEqual(self.snap().provenance["availability"], "partial")
        with self.assertRaises(DataError):
            self.snap(require_available_at=True)

    def test_no_replacement_for_stale_or_duplicate_bars(self):
        for source, index in [("minutes", 1), ("minutes", 4), ("daily", 0), ("daily", 1)]:
            with self.subTest(source=source, index=index):
                frame = getattr(self, source)
                setattr(self, source, frame.drop(index))
                with self.assertRaises(DataError):
                    self.snap()
                setattr(self, source, pd.concat([frame, frame.iloc[[index]]]))
                with self.assertRaises(DataError):
                    self.snap()
                setattr(self, source, frame)
        self.daily.loc[0, "date"] = "2026-09-22"
        with self.assertRaises(DataError):
            self.snap()

    def test_master_is_verified_and_date_specific(self):
        original = self.master.copy()
        for fields in [
            dict(symbol="002970.XSHE", name="锐捷网络"), dict(symbol="601989.XSHG"),
            dict(symbol="688018.XSHG", name="银之杰", board="STAR"),
            dict(verified=0), dict(name="*ST样本"), dict(sector=""), dict(board="STAR"),
            dict(date=PREV), dict(status="UNKNOWN"), dict(risk="UNKNOWN"),
            dict(limit_up=9), dict(limit_down=float("inf")), dict(adj_factor=0),
            dict(schema_version="v1"),
        ]:
            with self.subTest(fields=fields), self.assertRaises(DataError):
                self.master = original.assign(**fields)
                self.load().master_at(DAY)

    def test_bad_numeric_inputs_and_price_limits(self):
        for field, bad in [("open", 12), ("high", 9), ("low", 0), ("close", float("inf")),
                           ("volume", -1), ("amount", None), ("amount", 0), ("high", 12),
                           ("volume", 1), ("amount", 1000000)]:
            with self.subTest(field=field, value=bad), self.assertRaises(DataError):
                old = self.minutes.copy()
                self.minutes[field] = self.minutes[field].astype(float)
                self.minutes.loc[0, field] = bad
                try:
                    self.snap()
                finally:
                    self.minutes = old
        self.master["adj_factor"] = 1e-308
        with self.assertRaises(DataError):
            self.snap()

    def test_explicit_idle_bar_cannot_be_a_fresh_last_price(self):
        self.minutes.loc[0, ["volume", "amount"]] = 0
        self.minutes.loc[0, ["open", "high", "low", "close"]] = 9
        aggregate = self.snap().today[SYM]
        self.assertEqual(aggregate["amount"], 1000)
        self.assertEqual(aggregate["low"], 10)
        self.minutes.loc[1, ["volume", "amount"]] = 0
        with self.assertRaises(DataError):
            self.snap()
        self.assertEqual(self.load().bars(SYM, DAY, "09:32").volume.sum(), 0)

    def test_minimum_coverage_and_named_exclusions(self):
        self.master.loc[1] = self.master.iloc[0]
        self.master.loc[1, ["symbol", "name"]] = [OTHER, "合成样本二"]
        with self.assertRaisesRegex(DataError, "coverage"):
            self.snap()
        snap = self.snap(min_coverage=.5)
        self.assertEqual(snap.coverage, .5)
        self.assertIn(OTHER, snap.excluded)
        self.assertNotIn(OTHER, snap.today)
        self.master.loc[1, "status"] = "SUSPENDED"
        self.assertEqual(self.snap().excluded[OTHER], "SUSPENDED")
        self.master.loc[1, ["status", "risk"]] = ["TRADING", "ST"]
        self.assertEqual(self.snap().excluded[OTHER], "ST")
        self.master.loc[0, "status"] = "SUSPENDED"
        with self.assertRaisesRegex(DataError, "no eligible"):
            self.snap()
