"""Regression checks for predeclared research scoring and factor diagnostics."""

import json
from pathlib import Path

import tempfile
import unittest

try:
    import duckdb
except ImportError as exc:
    raise unittest.SkipTest("DuckDB is an optional research dependency") from exc

from research.joint.factor_diagnostics import (
    _inference, apply_holm, build_labels, compute_daily, summarize, write_evidence,
)
from research.joint.factors import FACTORS, POINTS, PRIMITIVES, build_factor_panel, definition, select_day


def _row(symbol="000001.XSHE", sector="A", **changes):
    return {
        "day": "2024-04-01", "symbol": symbol, "sector": sector, "name": symbol, "eligible": True,
        "benchmark_valid": True, "source_coverage": 1.0,
        "benchmark_signal_price": 10., "benchmark_ma5": 10., "benchmark_ma10": 10.,
        "benchmark_ret3": 0., "benchmark_ret5": 0., "benchmark_change_rate": 0.,
        "signal_price": 10., "ma5": 9.9, "ma10": 9.8, "ma20": 9.7, "prev_low": 9.6,
        "low": 9.7, "high": 10.1, "ret3": 0.01, "ret5": 0.04, "rs5": 0.04,
        "hl_streak": 3, "turnover": 350_000_000., "sector_ret5": 0.025,
        "sector_change_rate": 0.01, "daily_volatility_20d": 0.01, "change_rate": 0.02,
        "amplitude": 0.04, "dist_ma10": 0.02, "amount_ratio": 1.3, "amount_15m": 1000.,
        "signed_amount_15m": 500., "relative_amount_15m": 1.5, "vwap_distance": 0.005,
        **changes,
    }


def _register(con, table, rows):
    columns = list(rows[0])
    values = [tuple(row[col] for col in columns) for row in rows]
    fields = []
    for col, value in rows[0].items():
        fields.append(f'"{col}" ' + {
            str: "varchar", float: "double", int: "bigint", bool: "boolean"
        }[type(value)])
    con.execute(f"create temp table {table} ({', '.join(fields)})")
    markers = ", ".join("?" for _ in columns)
    con.executemany(f"insert into {table} values ({markers})", values)


def _as_dicts(con, table):
    query = con.execute(f"select * from {table}")
    keys = [col[0] for col in query.description]
    return [dict(zip(keys, row)) for row in query.fetchall()]


class JointFactorsTest(unittest.TestCase):
    def test_frozen_manifest(self):
        frozen = json.loads(Path("research/joint/factor_registry.json").read_text(encoding="utf-8"))
        assert frozen == json.loads(json.dumps(definition()))
        assert len({factor.name for factor in FACTORS}) == len(FACTORS) == 2 * len(PRIMITIVES) == 100


    def test_v4_scoring_preserves_exact_filters_cooling_and_caps(self):
        rows = [
            _row(),
            _row("000002.XSHE", rs5=0.045),
            _row("000003.XSHE", rs5=0.05),
            _row("000004.XSHE", "B", rs5=0.003, ret5=0.003),
            _row("000005.XSHE", "C", low=9.5, hl_streak=0),
            _row("000006.XSHE", "D", turnover=200_000_000.),
            _row("000007.XSHE", "E", ma5=10.01),
        ]
        with duckdb.connect() as con:
            _register(con, "joint_panel", rows)
            build_factor_panel(con)
            scored = _as_dicts(con, "joint_factors")
        cooling = {"000003.XSHE": 20}
        baseline = select_day(scored, "baseline_v4", cooling)
        assert baseline["status"] == "SIGNAL"
        assert [pick["symbol"] for pick in baseline["picks"]] == ["000002.XSHE", "000001.XSHE"]
        for pick in baseline["picks"]:
            assert pick["points"] == {"sector": 30, "rs5": 20, "higher_low": 25, "amount": 15, "trend": 15}
            assert pick["score"] == 105
            assert (pick["trigger_low"], pick["trigger_high"]) == (9.9, 10.05)
        for variant, component, symbol, reason in zip(
            ("no_relative_strength", "no_rising_lows", "no_amount", "no_trend"),
            POINTS[1:],
            ("000004.XSHE", "000005.XSHE", "000006.XSHE", "000007.XSHE"),
            ("min_rs5", "lower_low", "min_turnover", "below_ma5"),
        ):
            trial = select_day(scored, variant, cooling)
            assert trial["excluded"][symbol] == reason
            for pick in trial["picks"]:
                expected = baseline["picks"][0]["points"].copy()
                expected[component] = 0
                assert pick["points"] == expected
        no_sector_scoring = select_day(scored, "no_sector_scoring", cooling)
        assert {pick["points"]["sector"] for pick in no_sector_scoring["picks"]} == {0}
        neutral = select_day(reversed(scored), "neutral_matched", cooling)
        assert len(neutral["picks"]) == len(baseline["picks"])
        assert neutral == select_day(scored, "neutral_matched", cooling)
        assert select_day(scored, "no_cooling", cooling)["picks"][0]["symbol"] == "000003.XSHE"
        risk = [dict(row, benchmark_signal_price=9., benchmark_ret3=-0.01) for row in scored]
        assert select_day(risk, "baseline_v4")["status"] == "RISK_OFF"
        assert select_day(risk, "no_risk_breaker")["status"] == "SIGNAL"
        assert select_day([dict(row, source_coverage=0.89) for row in scored], "no_risk_breaker")[
            "reason"
        ] == "below_coverage_floor"


    def test_factor_daily_uses_matched_rank_midpoints_and_fractional_quintiles(self):
        rows, labels = [], []
        for i in range(20):
            symbol = f"{i:06d}.XSHE"
            change = i // 3 / 100
            row = _row(symbol, change_rate=change)
            for window in (5, 15, 30):
                row.update({
                    f"momentum_{window}m": change, f"signed_amount_{window}m": 10.,
                    f"amount_{window}m": 20., f"relative_amount_{window}m": 1.,
                    f"range_{window}m": 0.04, f"volatility_{window}m": 0.05,
                })
            rows.append(row)
            labels.append({
                "day": "2024-04-01", "exit_day": "2024-04-02", "symbol": symbol,
                "gross_return": change, "net_return": i / 100,
            })
        with duckdb.connect() as con:
            _register(con, "joint_panel", rows)
            _register(con, "factor_labels", labels)
            compute_daily(con, batch_size=13)
            result = con.execute("""
                select observations, rank_ic, bottom_net_return, top_net_return
                from factor_daily where factor = 'momentum_1d'
            """).fetchone()
            for observed, expected in zip(result, (20, 1.0, 0.0175, 0.1725)):
                self.assertAlmostEqual(observed, expected)
            assert con.execute("select count(*) from factor_daily where factor = 'momentum_3d'").fetchone() == (0,)
            workspace = tempfile.TemporaryDirectory()
            self.addCleanup(workspace.cleanup)
            calendar = Path(workspace.name) / "calendar.parquet"
            con.execute("""
                copy (select d::date as date, true as is_trading_day
                      from (values ('2023-12-29'), ('2024-04-01'), ('2024-04-02')) t(d))
                to ? (format parquet)
            """, [str(calendar)])
            report = summarize(con, calendar)
            self.assertEqual(report["historical_validation_2023_24"]["sessions"], 1)
            assert report["2024"]["label_coverage"] == 1.0
            indicator = next(row for row in report["2024"]["factors"] if row["name"] == "momentum_1d")
            assert indicator["rank_ic"]["sessions"] == 1 and indicator["rank_ic"]["p_holm"] is None
            write_evidence({"universe": "original", "periods": report}, workspace.name)
            csv_path = Path(workspace.name) / "original" / "factors_2024.csv"
            self.assertEqual(len(csv_path.read_text(encoding="utf-8").splitlines()), 101)
            self.assertLess(csv_path.stat().st_size, 100_000)



    def test_labels_use_only_next_exchange_session_and_asof_factors(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        calendar = Path(workspace.name) / "calendar.parquet"
        bars = Path(workspace.name) / "prices.parquet"
        with duckdb.connect() as con:
            con.execute("""
                copy (select d::date as date, true as is_trading_day
                      from (values ('2023-12-29'), ('2024-03-29'), ('2024-04-01'), ('2024-04-02')) t(d))
                to ? (format parquet)
            """, [str(calendar)])
            con.execute("""
                create table joint_panel as select * from (values
                    ('2023-12-29', '000001.XSHE', true, 1.0),
                    ('2024-03-29', '000001.XSHE', true, 1.0),
                    ('2024-04-01', '000001.XSHE', false, 2.0),
                    ('2024-03-29', '000002.XSHE', true, 1.0),
                    ('2024-04-02', '000002.XSHE', true, 1.0)
                ) t(day, symbol, eligible, adj_factor)
            """)
            con.execute("""
                copy (select code as symbol, stamp::timestamp as timestamp, price as open,
                             price as high, price as low, 1000 as volume, 5000 as turnover
                      from (values
                          ('000001', '2023-12-29 14:36:00', 99.00),
                          ('000001', '2024-03-29 09:35:00', 99.00),
                          ('000001', '2024-03-29 14:29:00', 99.00),
                          ('000001', '2024-03-29 14:36:00', 10.00),
                          ('000001', '2024-04-01 09:35:00', 5.05),
                          ('000002', '2024-03-29 14:36:00', 10.00),
                          ('000002', '2024-04-02 09:35:00', 11.00)
                      ) t(code, stamp, price))
                to ? (format parquet)
            """, [str(bars)])
            build_labels(con, bars, calendar)
            labels = con.execute(
                "select symbol, exit_day, gross_return, net_return from factor_labels"
            ).fetchall()
        self.assertEqual(len(labels), 1)
        symbol, exit_day, gross, net = labels[0]
        self.assertEqual((symbol, exit_day), ("000001.XSHE", "2024-04-01"))
        self.assertAlmostEqual(gross, 0.01)
        self.assertLess(net, gross)

    def test_holm_counts_untestable_family_members_and_nw_respects_gaps(self):
        stats = [{"p": 0.01}, {"p": 0.02}, {"p": None}]
        apply_holm(stats)
        assert [row["p_holm"] for row in stats] == [0.03, 0.04, None]
        values = {str(i): i / 100 for i in range(42)}
        contiguous = _inference(values, {day: int(day) for day in values})
        gapped = _inference(values, {day: int(day) * 10 for day in values})
        assert contiguous["mean"] == gapped["mean"]
        assert contiguous["standard_error"] > gapped["standard_error"]
