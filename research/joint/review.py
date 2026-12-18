"""Replicate the 2023–24 paired tests without downloading any market data."""
import argparse
import json
import math

import numpy as np
import pandas as pd

from research.joint.audit import EXIT_VARIANTS, RANK_VARIANTS, paired_inference
from research.joint.publish_accounts import CACHE, EVIDENCE, OUT, SESSION_COUNTS, expected_keys, require

YEARS = ("2023", "2024")
RANK = {"baseline_v4_vs_neutral_matched": ("baseline_v4", "neutral_matched"),
        **{name: (name, "baseline_v4") for name in RANK_VARIANTS}}
SELL = {name: (name, "legacy_0935_label") for name in EXIT_VARIANTS}
FAMILIES = {"rank": RANK, "sell": SELL}


def columns(contrasts):
    return sorted({arm for pair in contrasts.values() for arm in pair})


def export(pool):
    """Build public daily net returns. Keep unavailable observations blank."""
    dates = json.loads((CACHE / "sessions.json").read_text())
    source = OUT / pool
    accounts = pd.read_csv(source / "equity_audit.csv")
    accounts = accounts.loc[(accounts.cost == "5bp") & (accounts.capital_mode == "compound") &
                            accounts.scenario.isin(columns(RANK))].copy()
    accounts.loc[(accounts.status == "LIQUIDATION_ONLY") & (accounts.positions != 0),
                 "net_strategy_return"] = np.nan
    exits = pd.read_csv(source / "exits" / "daily.csv")
    exits = exits.loc[exits.cost == "5bp"]
    for family, rows, key, arm, value in (
        ("rank", accounts, "date", "scenario", "net_strategy_return"),
        ("sell", exits, "day", "strategy", "account_100k_return"),
    ):
        require(set(rows.universe) == {pool}, "wrong pool")
        require(len(rows) == len(dates) * len(columns(FAMILIES[family])), "missing rows")
        daily = rows.pivot(index=key, columns=arm, values=value).sort_index()
        require(list(daily.index) == dates, "unexpected calendar")
        for year in YEARS:
            subset = daily.loc[daily.index.str.startswith(year)]
            subset.to_csv(EVIDENCE / pool / f"daily_{family}_{year}.csv", index_label="day")


def review(pool):
    folder = EVIDENCE / pool
    parts = {name: [] for name in FAMILIES}
    for year in YEARS:
        totals = pd.read_csv(folder / f"accounts_{year}.csv")
        require(len(totals) == len(expected_keys()), "annual matrix incomplete")
        for family, definitions in FAMILIES.items():
            daily = pd.read_csv(folder / f"daily_{family}_{year}.csv", index_col="day",
                                float_precision="round_trip")
            require(list(daily.columns) == columns(definitions), "wrong trial set")
            require(len(daily) == SESSION_COUNTS[year] and daily.index.str.startswith(year).all(),
                    "wrong calendar")
            parts[family].append(daily)
        frame = parts["rank"][-1]
        require(frame.index.equals(parts["sell"][-1].index), "unaligned families")
        for arm in frame.columns:
            row = totals.loc[(totals.scenario == arm) & (totals.cost == "5bp") &
                             (totals.capital_mode == "compound")].squeeze()
            if row.summary_complete:
                compounded = (1.0 + frame[arm]).prod(skipna=False) - 1
                require(math.isclose(compounded, row.net_return, abs_tol=1e-9), "annual return mismatch")
            else:
                require(pd.isna(row.net_return), "invented return")
    rank, sell = (pd.concat(parts[family]) for family in ("rank", "sell"))
    dates = rank.index.to_list()
    shared = sell.index[np.isfinite(sell).all(axis=1)].to_list()
    return {
        "rank": paired_inference(rank, RANK, sessions=dates),
        "full_calendar_primary": paired_inference(sell, SELL, sessions=dates),
        "complete_case_secondary": paired_inference(sell, SELL, sessions=dates, available_sessions=shared),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export", action="store_true", help="Refresh derived CSVs from full local ledgers")
    parser.add_argument("--pool", choices=("original", "broad"))
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    reports = {}
    for name in ([args.pool] if args.pool else ["original", "broad"]):
        if args.export:
            export(name)
        reports[name] = review(name)
        if not args.json:
            for test, group in reports[name].items():
                print(name, test, "calendar", group["sessions"], "restricted out", group["excluded_sessions"])
                for label, row in group["comparisons"].items():
                    if row["status"] == "estimated":
                        print(f"  {label:32} {row['mean_daily_difference'] * 1e4:+.4f} bp/day "
                              f"adjusted p={row['familywise_p']:.5f}")
                    else:
                        print(f"  {label:32} {row['status']} paired={row['paired_sessions']}")
    if args.json:
        print(json.dumps(reports, indent=2, allow_nan=False))
