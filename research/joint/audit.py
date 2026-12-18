"""Independent checks for the joint study and paired daily-return inference."""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
from pathlib import Path

import numpy as np
import pandas as pd


BLOCK_SESSIONS = 5
BOOTSTRAP_REPETITIONS = 10_000
BOOTSTRAP_SEED = 41_742
FAMILY_ERROR_RATE = 0.05
PHASES = {
    "development_context": ("2020", "2021", "2022"),
    "primary_historical_validation": ("2023", "2024"),
    "already_exposed": ("2025", "2026"),
}
RANK_VARIANTS = (
    "no_sector_scoring", "no_relative_strength", "no_rising_lows", "no_amount",
    "no_trend", "no_cooling", "no_risk_breaker", "alt_flow_vwap_rs_crowding",
    "sparse_1", "sparse_2",
)
EXIT_VARIANTS = (
    "open_0930", "time_0935", "time_0945", "time_1000", "time_1030",
    "fixed_bracket", "trailing_stop", "opening_strength", "sector_breadth",
)


def _session_index(values: Sequence[str]) -> pd.Index:
    dates = pd.Index(values)
    canonical = pd.DatetimeIndex(pd.to_datetime(dates, format="%Y-%m-%d", errors="raise"))
    if (
        dates.empty
        or canonical.hasnans
        or not canonical.is_unique
        or not canonical.is_monotonic_increasing
        or not dates.equals(pd.Index(canonical.strftime("%Y-%m-%d")))
    ):
        raise ValueError("Expected nonempty, unique, ordered ISO trading sessions")
    return dates


def paired_inference(
    returns: pd.DataFrame,
    comparisons: Mapping[str, tuple[str, str]],
    *,
    sessions: Sequence[str],
    available_sessions: Sequence[str] | None = None,
) -> dict:
    """Estimate mean strategy-minus-control daily net return on an exchange calendar.

    Record idle sessions as zero net return in the source ledger. An absent session
    or nonfinite value blocks inference for the corresponding contrast. Pass all
    predeclared comparisons in the family, including any unavailable arms. An
    explicit common-date restriction is a descriptive sensitivity for which the
    blocks still traverse the full exchange calendar.
    """
    dates = _session_index(sessions)
    if not returns.columns.is_unique or not comparisons:
        raise ValueError("Expected unique return columns and a declared comparison family")
    if len(returns.index) and not _session_index(returns.index).isin(dates).all():
        raise ValueError("Return ledger contains dates outside the evaluation calendar")
    included = np.ones(len(dates), dtype=bool)
    if available_sessions is not None:
        if len(available_sessions):
            selected = _session_index(available_sessions)
            if not selected.isin(dates).all():
                raise ValueError("Restricted dates fall outside the exchange calendar")
        included = dates.isin(available_sessions)
    clean = returns.reindex(dates)
    results, differences = {}, {}
    for name, (strategy, control) in comparisons.items():
        if strategy == control:
            raise ValueError(f"A strategy cannot serve as its own control for {name}")
        row = {"strategy": strategy, "control": control, "paired_sessions": 0}
        results[name] = row
        if strategy not in clean or control not in clean:
            row["status"] = "missing_arm"
            continue
        pair = clean[[strategy, control]].to_numpy(dtype=float, na_value=np.nan)
        finite = np.isfinite(pair).all(axis=1) & included
        if (pair[finite] < -1).any():
            raise ValueError(f"Return below -100% in {name}")
        row["paired_sessions"] = int(finite.sum())
        if not included.any():
            row["status"] = "no_common_support"
            continue
        if not np.array_equal(finite, included):
            row["status"] = "missing_paired_returns"
            continue
        difference = pair[:, 0] - pair[:, 1]
        row["mean_daily_difference"] = float(difference[included].mean())
        row["sessions_with_nonzero_difference"] = int(np.count_nonzero(difference[included]))
        if np.count_nonzero(included) < 6 * BLOCK_SESSIONS:
            row["status"] = "short_calendar"
        elif np.ptp(difference[included]) == 0:
            row["status"] = "no_variation"
        else:
            differences[name] = difference

    # Resample within calendar-year cash-reset boundaries. All arms use the same
    # circular contiguous blocks, preserving their contemporaneous correlations.
    # Each year retains its original weight and the last block may be truncated.
    rng = np.random.default_rng(BOOTSTRAP_SEED)
    years = dates.str[:4].to_numpy()
    strata = []
    for year in np.unique(years):
        indices = np.flatnonzero(years == year)
        blocks, tail = divmod(len(indices), BLOCK_SESSIONS)
        starts = rng.integers(len(indices), size=(BOOTSTRAP_REPETITIONS, blocks + bool(tail)))
        strata.append((indices, blocks, tail, starts))

    def resampled_sum(values, blocks, tail, starts):
        totals = np.zeros(BOOTSTRAP_REPETITIONS)
        if blocks:
            block_sums = sum(np.roll(values, -offset) for offset in range(BLOCK_SESSIONS))
            totals += block_sums[starts[:, :blocks]].sum(axis=1)
        if tail:
            tail_sums = sum(np.roll(values, -offset) for offset in range(tail))
            totals += tail_sums[starts[:, -1]]
        return totals

    denominators = sum(resampled_sum(included[indices].astype(float), blocks, tail, starts)
                       for indices, blocks, tail, starts in strata)
    standardized = {}
    for name, values in differences.items():
        sums = np.zeros(BOOTSTRAP_REPETITIONS)
        for indices, blocks, tail, starts in strata:
            mask = included[indices]
            if not mask.any():
                continue
            observations = values[indices]
            centered = np.where(mask, observations - observations[mask].mean(), 0.0)
            sums += resampled_sum(centered, blocks, tail, starts)
        if not np.all(denominators > 0):
            results[name]["status"] = "insufficient_resampled_support"
            continue
        deviation = sums / denominators
        se = float(deviation.std(ddof=1))
        if not np.isfinite(se) or se <= np.finfo(float).eps * np.max(np.abs(values[included])):
            results[name]["status"] = "degenerate_bootstrap"
            continue
        standardized[name] = np.abs(deviation / se)
        results[name]["bootstrap_se"] = se

    method = "bootstrap_max_t" if len(standardized) == len(comparisons) else "bootstrap_bonferroni"
    if standardized:
        maximum = np.max(np.stack(list(standardized.values())), axis=0)
        for name, scores in standardized.items():
            row = results[name]
            estimate, se = row["mean_daily_difference"], row["bootstrap_se"]
            if method == "bootstrap_max_t":
                reference, family_size = maximum, 1
            else:
                # Keep the full predeclared multiplicity penalty when some results
                # are missing, instead of treating the remaining tests as the family.
                reference, family_size = scores, len(comparisons)
            critical = float(np.quantile(reference, 1 - FAMILY_ERROR_RATE / family_size, method="higher"))
            exceedances = int(np.count_nonzero(reference >= abs(estimate / se)))
            adjusted_p = min(1.0, family_size * (exceedances + 1) / (BOOTSTRAP_REPETITIONS + 1))
            row.update(
                status="estimated",
                familywise_ci=[estimate - critical * se, estimate + critical * se],
                familywise_p=adjusted_p,
            )
    return {
        "estimand": "mean paired daily net return difference",
        "familywise_method": method,
        "family_error_rate": FAMILY_ERROR_RATE,
        "family_size": len(comparisons),
        "sessions": len(dates),
        "included_sessions": int(np.count_nonzero(included)),
        "excluded_sessions": int(np.count_nonzero(~included)),
        "restriction": "observed_complete_case_descriptive" if available_sessions is not None else None,
        "bootstrap_strata": {str(year): int(np.count_nonzero(years == year)) for year in np.unique(years)},
        "block_sessions": BLOCK_SESSIONS,
        "repetitions": BOOTSTRAP_REPETITIONS,
        "seed": BOOTSTRAP_SEED,
        "comparisons": results,
    }


def _by_phase(table, date_col, strategy_col, return_col, comparisons, sessions, *, complete_case=False):
    reports = {}
    for phase, years in PHASES.items():
        dates = [day for day in sessions if day[:4] in years]
        if not dates:
            raise ValueError(f"Exchange calendar does not cover {phase}")
        subset = table.loc[table[date_col].str[:4].isin(years)]
        returns = subset.pivot(index=date_col, columns=strategy_col, values=return_col).sort_index()
        restricted = None
        if complete_case:
            arms = sorted({arm for pair in comparisons.values() for arm in pair})
            covered = np.isfinite(returns.reindex(columns=arms).to_numpy(dtype=float)).all(axis=1)
            restricted = returns.index[covered].tolist()
        reports[phase] = paired_inference(returns, comparisons, sessions=dates, available_sessions=restricted)
    return reports


def portfolio_inference(ledger, sessions):
    """Infer rank differences and secondary comparisons of full-account exit paths."""
    ranks = {"baseline_v4_vs_neutral_matched": ("baseline_v4", "neutral_matched")}
    ranks.update({name: (name, "baseline_v4") for name in RANK_VARIANTS})
    exits = {name: (f"exit_{name}", "baseline_v4") for name in EXIT_VARIANTS}
    scenarios = ledger.loc[(ledger.cost == "5bp") & (ledger.capital_mode == "compound")].copy()
    terminal_unresolved = scenarios.status.eq("LIQUIDATION_ONLY") & scenarios.positions.ne(0)
    scenarios.loc[terminal_unresolved, "net_strategy_return"] = np.nan
    return {
        universe: {
            "rank": _by_phase(rows, "date", "scenario", "net_strategy_return", ranks, sessions),
            "exit_full_account_secondary": _by_phase(rows, "date", "scenario", "net_strategy_return", exits, sessions),
            "baseline_blocked_scans_by_year": {
                str(year): {str(reason): int(count) for reason, count in group.signal_reason.value_counts().items()}
                for year, group in rows.loc[rows.scenario.eq("baseline_v4") & rows.status.eq("BLOCKED")].groupby("year")
            },
        }
        for universe, rows in scenarios.groupby("universe", sort=True)
    }


def exit_inference(daily, sessions):
    """Infer synthetic fixed-entry cohort differences, normalized by CNY 100,000."""
    scenarios = daily.loc[daily.cost == "5bp"]
    contrasts = {name: (name, "legacy_0935_label") for name in EXIT_VARIANTS}
    def families(rows):
        return {
            name: _by_phase(rows, "day", "strategy", "account_100k_return", contrasts, sessions,
                            complete_case=restrict)
            for name, restrict in (("full_calendar_primary", False), ("complete_case_secondary", True))
        }

    if "universe" not in scenarios:
        return families(scenarios)
    return {
        universe: families(rows)
        for universe, rows in scenarios.groupby("universe", sort=True)
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sessions", type=Path, required=True)
    parser.add_argument("--portfolio-daily", type=Path)
    parser.add_argument("--exit-daily", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.portfolio_daily is None and args.exit_daily is None:
        parser.error("pass at least one daily return ledger")
    sessions = json.loads(args.sessions.read_text(encoding="utf8"))
    _session_index(sessions)
    report = {}
    if args.portfolio_daily is not None:
        report["portfolio"] = portfolio_inference(pd.read_csv(args.portfolio_daily), sessions)
    if args.exit_daily is not None:
        report["fixed_entry_exits"] = exit_inference(pd.read_csv(args.exit_daily), sessions)
    output = json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    if args.output is not None:
        args.output.write_text(output, encoding="utf8")
    else:
        print(output, end="")


if __name__ == "__main__":
    main()
