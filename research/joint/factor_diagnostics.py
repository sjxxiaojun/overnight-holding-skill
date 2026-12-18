"""Standalone frozen factor evaluation on the historical 14:29 research panel."""

from __future__ import annotations

import argparse
from collections import defaultdict
import csv
from hashlib import file_digest
import json
import math
from pathlib import Path
from statistics import fmean

from research.joint.factors import FACTORS, PERIODS, PRIMITIVES, definition, identifier

SPEC = definition()["diagnostics"]
METRICS = ("rank_ic", "net_quintile_spread")


def build_labels(con, bars, calendar, *, panel="joint_panel", output="factor_labels"):
    """Materialize ex-post labels on the exchange calendar, separately from PIT predictors."""
    panel, output = identifier(panel), identifier(output)
    entry_time = SPEC["entry_bar_end"]
    exit_time = SPEC["next_session_exit_bar_end"]
    base = SPEC["net_label_initial_notional_cny"]
    minimum = SPEC["net_label_minimum_commission_cny"]
    rate = SPEC["net_label_commission_rate"]
    slip = SPEC["net_label_slippage_bps_per_side"] / 10000
    early_tax = SPEC["net_label_sell_tax_pre_2023_08_28"]
    late_tax = SPEC["net_label_sell_tax_from_2023_08_28"]
    con.execute(f"""
        create or replace temp table factor_label_bars as
        select substr(symbol, 1, 6) as code, timestamp::date::varchar as day,
               timestamp::time as label, round(open, 2) as open
        from read_parquet(?)
        where timestamp::time in ('{entry_time}', '{exit_time}')
            and open > 0 and isfinite(open) and open between low and high
            and volume > 0 and turnover > 0
    """, [str(bars)])
    duplicate = con.execute("""
        select day, code, label from factor_label_bars group by all having count(*) > 1 limit 1
    """).fetchone()
    if duplicate:
        raise ValueError(f"Duplicate factor-label minute: {duplicate}")
    con.execute(f"""
        create or replace temp table {output} as
        with sessions as (
            select distinct date::date::varchar as day
            from read_parquet(?) where is_trading_day
        ),
        dates as (
            select day, lead(day) over (order by day) as exit_day from sessions
        ),
        labeled as (
            select p.day, d.exit_day, p.symbol, b.open as entry_price, x.open as exit_price,
                p.adj_factor as entry_factor, n.adj_factor as exit_factor,
                x.open * n.adj_factor / (b.open * p.adj_factor) as exit_to_entry_ratio
            from {panel} p
            join dates d on d.day = p.day
            join factor_label_bars b
                on b.day = p.day and b.code = substr(p.symbol, 1, 6) and b.label = '{entry_time}'
            join factor_label_bars x
                on x.day = d.exit_day and x.code = substr(p.symbol, 1, 6) and x.label = '{exit_time}'
            join {panel} n on n.day = d.exit_day and n.symbol = p.symbol
            where p.eligible and left(p.day, 4) = left(d.exit_day, 4)
                and p.adj_factor > 0 and n.adj_factor > 0
                and isfinite(p.adj_factor) and isfinite(n.adj_factor)
        ),
        proceeds as (
            select *, {base} * exit_to_entry_ratio * (1 - {slip}) / (1 + {slip}) as sell_notional,
                case when exit_day < '2023-08-28' then {early_tax} else {late_tax} end as sell_tax
            from labeled where isfinite(exit_to_entry_ratio) and exit_to_entry_ratio > 0
        )
        select day, exit_day, symbol, entry_price, exit_price, entry_factor, exit_factor,
               exit_to_entry_ratio - 1 as gross_return,
               (sell_notional * (1 - sell_tax) - greatest({minimum}, {rate} * sell_notional))
                   / ({base} + greatest({minimum}, {rate} * {base})) - 1 as net_return
        from proceeds
    """, [str(calendar)])


def _build_predictors(con, panel):
    source = identifier(panel)
    primitive_sql = ",\n".join(
        f"case when isfinite(({f.expression})::double) then ({f.expression})::double end as {f.name}"
        for f in PRIMITIVES
    )
    neutral_sql = ",\n".join(
        f"{f.expression} as {f.name}" for f in FACTORS[len(PRIMITIVES):]
    )
    con.execute(f"""
        create or replace temp table factor_predictors as
        with primitives as (
            select day, symbol, sector, {primitive_sql} from {source}
            where eligible and day between '2020-01-01' and '2026-08-06'
        )
        select *, {neutral_sql} from primitives
        window peers as (partition by day, sector)
    """)


def compute_daily(con, *, panel="joint_panel", labels="factor_labels", batch_size=10):
    """Use tie midranks for IC and split quantile-boundary tie weight fractionally."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    labels = identifier(labels)
    _build_predictors(con, panel)
    con.execute("""
        create or replace temp table factor_daily (
            day varchar, exit_day varchar, factor varchar, observations bigint,
            rank_ic double, bottom_net_return double, top_net_return double,
            net_quintile_spread double
        )
    """)
    fraction = SPEC["quintile_fraction"]
    minimum = SPEC["min_symbols"]
    for start in range(0, len(FACTORS), batch_size):
        batch = ", ".join(f.name for f in FACTORS[start:start + batch_size])
        con.execute(f"""
            insert into factor_daily
            with stack as (
                unpivot (select day, symbol, {batch} from factor_predictors)
                on {batch} into name factor value value
            ),
            ranks as (
                select s.day, l.exit_day, factor, value, net_return,
                    count(*) over group_ as n,
                    rank() over (partition by s.day, factor order by value) as r_x,
                    rank() over (partition by s.day, factor order by gross_return) as r_y,
                    count(*) over (partition by s.day, factor, value) as ties_x,
                    count(*) over (partition by s.day, factor, gross_return) as ties_y
                from stack s join {labels} l using (day, symbol)
                window group_ as (partition by s.day, factor)
            ),
            weighted as (
                select *,
                    greatest(0, least(r_x + ties_x - 1, n * {fraction}) - (r_x - 1))
                        / ties_x as low_weight,
                    greatest(0, r_x + ties_x - 1 - greatest(r_x - 1, n * (1 - {fraction})))
                        / ties_x as high_weight
                from ranks where n >= {minimum}
            ),
            aggregated as (
                select day, exit_day, factor, count(*) as observations,
                    corr(r_x + (ties_x - 1) / 2., r_y + (ties_y - 1) / 2.) as rank_ic,
                    sum(low_weight * net_return) / sum(low_weight) as bottom_net_return,
                    sum(high_weight * net_return) / sum(high_weight) as top_net_return
                from weighted group by day, exit_day, factor
                having min(value) < max(value)
            )
            select day, exit_day, factor, observations, if(isfinite(rank_ic), rank_ic, null),
                bottom_net_return, top_net_return, top_net_return - bottom_net_return
            from aggregated
        """)


def _inference(values, date_index):
    """Newey–West on one observation per exchange session, retaining calendar gaps."""
    n = len(values)
    result = {
        "sessions": n, "mean": None, "standard_error": None, "t": None, "p": None,
        "ci95": None,
    }
    if not n:
        return result
    mean = result["mean"] = fmean(values.values())
    if n < SPEC["min_inference_sessions"]:
        return result
    lag_max = SPEC["nw_lag_sessions"]
    centered = {date_index[day]: value - mean for day, value in values.items()}
    variance = sum(residual ** 2 for residual in centered.values())
    for lag in range(1, lag_max + 1):
        covariance = sum(residual * centered.get(index - lag, 0)
                         for index, residual in centered.items())
        variance += 2 * (1 - lag / (lag_max + 1)) * covariance
    se = math.sqrt(max(0.0, variance) / (n * (n - 1)))
    if se > 0:
        t = mean / se
        result.update(
            standard_error=se, t=t, p=math.erfc(abs(t) / math.sqrt(2)),
            ci95=[mean - 1.959964 * se, mean + 1.959964 * se],
        )
    return result


def apply_holm(metrics):
    """Untestable members keep null p-values and remain in the family size."""
    tested = sorted((row for row in metrics if row["p"] is not None), key=lambda row: row["p"])
    running = 0.0
    for row in metrics:
        row["p_holm"] = None
    for rank, row in enumerate(tested):
        running = max(running, min(1.0, (len(metrics) - rank) * row["p"]))
        row["p_holm"] = running


def summarize(con, calendar):
    dates = [
        day for (day,) in con.execute("""
            select distinct date::date::varchar from read_parquet(?) where is_trading_day order by 1
        """, [str(calendar)]).fetchall()
    ]
    date_index = {day: i for i, day in enumerate(dates)}
    coverage = con.execute("""
        select p.day, count(*) as eligible_rows, count(l.net_return) as labeled_rows
        from factor_predictors p left join factor_labels l using (day, symbol)
        group by p.day order by p.day
    """).fetchall()
    coverage = {day: [eligible, labeled] for day, eligible, labeled in coverage}
    observations = defaultdict(list)
    for row in con.execute(
        "select * from factor_daily order by factor, day"
    ).fetchall():
        observations[row[2]].append(row)

    report = {}
    data_stop = PERIODS["exposed_2025_26"][1]
    for period, (start, requested_stop) in PERIODS.items():
        stop = min(requested_stop, data_stop)
        # Purge year-end overnight labels even when reporting multiple years together.
        days = {d for d, next_day in zip(dates, dates[1:])
                if start <= d and next_day <= stop and d[:4] == next_day[:4]}
        period_coverage = [coverage[d] for d in days if d in coverage]
        eligible_rows = sum(pair[0] for pair in period_coverage)
        labeled_rows = sum(pair[1] for pair in period_coverage)
        summaries = []
        for factor in FACTORS:
            rows = [row for row in observations[factor.name]
                    if row[0] in days and row[1] <= stop and row[0][:4] == row[1][:4]]
            metrics = {
                metric: _inference({row[0]: row[column] for row in rows if row[column] is not None}, date_index)
                for metric, column in zip(METRICS, (4, 7))
            }
            summaries.append({
                "name": factor.name, "family": factor.family,
                "observations": sum(row[3] for row in rows),
                "mean_symbols_per_date": fmean(row[3] for row in rows) if rows else None,
                "mean_bottom_net": fmean(row[5] for row in rows) if rows else None,
                "mean_top_net": fmean(row[6] for row in rows) if rows else None,
                **metrics,
            })
        apply_holm([row[metric] for row in summaries for metric in METRICS])
        report[period] = {
            "start": start, "stop": stop, "sessions": len(days),
            "sessions_with_eligible_rows": len(period_coverage),
            "eligible_rows": eligible_rows, "labeled_rows": labeled_rows,
            "label_coverage": labeled_rows / eligible_rows if eligible_rows else None,
            "factors": summaries,
        }
    return report


def write_evidence(report, directory):
    """Export every registered result as one small, inspectable CSV per period."""
    output = Path(directory) / report["universe"]
    output.mkdir(parents=True, exist_ok=True)
    window_coverage = []
    version = report.get("definition", {}).get("definition_sha256")
    sources = report.get("sources", {})
    for period, row in report["periods"].items():
        window_coverage.append({
            "period": period, **{field: value for field, value in row.items() if field != "factors"},
            "definition_sha256": version, "panel_sha256": sources.get("panel_sha256"),
            "calendar_sha256": sources.get("calendar_sha256"),
        })
        records = []
        for factor in row["factors"]:
            record = {field: value for field, value in factor.items() if field not in METRICS}
            for metric in METRICS:
                values = factor[metric]
                prefix = "ic" if metric == "rank_ic" else "spread"
                record.update({
                    f"{prefix}_{field}": value for field, value in values.items() if field != "ci95"
                })
                interval = values["ci95"]
                record[f"{prefix}_ci95_low"] = interval[0] if interval else None
                record[f"{prefix}_ci95_high"] = interval[1] if interval else None
                adjusted = values["p_holm"]
                record[f"{prefix}_significant_5pct_holm"] = adjusted <= 0.05 if adjusted is not None else None
            records.append(record)
        _write_csv(output / f"factors_{period}.csv", records)
    _write_csv(output / "factors_coverage.csv", window_coverage)


def _write_csv(path, rows):
    staged = path.with_suffix(".part")
    with staged.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    staged.replace(path)


def _sha256(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def main():
    import duckdb

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--panel", type=Path, required=True)
    parser.add_argument("--bars", required=True, help="Parquet glob for compact raw trade bars")
    parser.add_argument("--calendar", type=Path, required=True)
    parser.add_argument("--universe", required=True, choices=("original", "broad"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, help="Optional parent directory for reviewable CSVs")
    arguments = parser.parse_args()
    registry = Path(__file__).with_name("factor_registry.json")
    frozen = json.loads(registry.read_text(encoding="utf-8"))
    current = json.loads(json.dumps(definition()))
    if frozen != current:
        raise ValueError("Factor definitions differ from the preregistered registry")
    arguments.output.mkdir(parents=True, exist_ok=True)
    panel_sha256 = _sha256(arguments.panel)
    calendar_sha256 = _sha256(arguments.calendar)
    daily_file = arguments.output / f"factor_daily_{arguments.universe}.parquet"
    staged_daily = daily_file.with_suffix(".part")
    with duckdb.connect(config={"threads": 4, "memory_limit": "2GB"}) as con:
        con.read_parquet(str(arguments.panel)).create_view("joint_panel")
        build_labels(con, arguments.bars, arguments.calendar)
        compute_daily(con)
        report = {
            "universe": arguments.universe, "definition": frozen,
            "sources": {
                "panel": arguments.panel.name, "panel_sha256": panel_sha256,
                "calendar": arguments.calendar.name, "calendar_sha256": calendar_sha256,
                "bars_glob": arguments.bars,
            },
            "interpretation": "Standalone conditional return diagnostics, no result-based promotion",
            "periods": summarize(con, arguments.calendar),
        }
        if _sha256(arguments.panel) != panel_sha256 or _sha256(arguments.calendar) != calendar_sha256:
            raise ValueError("Factor input panel or exchange calendar changed during evaluation")
        con.execute(
            "copy (select * from factor_daily order by factor, day) to ? (format parquet)",
            [str(staged_daily)],
        )
    staged_daily.replace(daily_file)
    destination = arguments.output / f"factor_results_{arguments.universe}.json"
    staged_report = destination.with_suffix(".part")
    staged_report.write_text(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
                             encoding="utf-8")
    staged_report.replace(destination)
    if arguments.evidence is not None:
        write_evidence(report, arguments.evidence)


if __name__ == "__main__":
    main()
