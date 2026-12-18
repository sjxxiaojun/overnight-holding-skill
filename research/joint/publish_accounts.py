"""Reconcile both annual account matrices and export small, auditable tables.

Run from the checkout root after both full replays. No quotes or order records
are included. The input digests bind the tables to this specific local run.
"""
import csv
import hashlib
import itertools
import json
import math
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CACHE = ROOT / "market_data" / "joint"
OUT = ROOT / "research_output" / "joint"
EVIDENCE = HERE / "evidence"
PROTOCOL = HERE / "portfolio_protocol.json"
SESSION_COUNTS = {str(2020 + i): n for i, n in enumerate((243, 243, 242, 242, 242, 243, 143))}


def checksum(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def expected_keys():
    plan = json.loads(PROTOCOL.read_text())
    scenarios = [plan["ranking"]["baseline"], *plan["ranking"]["variants"]]
    scenarios += ["exit_" + name for name in plan["execution"]["exit_challengers"]]
    costs = [row["name"] for row in plan["execution"]["cost_scenarios"]]
    return set(itertools.product(scenarios, costs, ("compound", "fixed")))


def validate(row, sessions):
    require(row["sessions"] == sessions == sum(row["status_counts"].values()), "session mismatch")
    require(row["status_counts"].get("LIQUIDATION_ONLY") == 1, "annual boundary")
    require(row["trade_attempts"] == row["filled_entries"] + row["unknown_entries"] +
            row["no_fills"], "order accounting")
    require(sum(row["no_fill_reasons"].values()) == row["no_fills"], "no-fill reasons")
    require(row["filled_entries"] == row["closed_trades"] + row["unresolved_positions"],
            "unmatched trades")
    complete = not (row["unknown_entries"] or row["unresolved_positions"] or row["mark_missing_days"])
    require(row["summary_complete"] == complete, "incomplete ledger")
    if complete:
        require(math.isclose(row["closed_pnl_cny"], row["net_return"] * 100000, abs_tol=0.005),
                "account PnL mismatch")
        require(0 <= row["max_drawdown"] <= 1, "drawdown outside bounds")
    else:
        require(row["net_return"] is None and row["max_drawdown"] is None, "invented account outcome")


def publish(pool):
    work, output = OUT / pool, EVIDENCE / pool
    report = json.loads((work / "portfolio_results.json").read_text())
    files = {"panel_sha256": CACHE / f"panel_{pool}.parquet",
             "exchange_calendar_sha256": CACHE / "sessions.json",
             "portfolio_protocol_sha256": PROTOCOL}
    for field, path in files.items():
        require(checksum(path) == report[field], f"stale replay: {path}")
    require(report["universe"] == pool and report["year_coverage"] == SESSION_COUNTS,
            "wrong sample or missing sessions")
    expected = expected_keys()
    require(set(report["years"]) == set(SESSION_COUNTS), "missing year")
    require(set(report["scenario_registry"]) == {k[0] for k in expected}, "registry mismatch")
    output.mkdir(parents=True, exist_ok=True)
    for year, rows in report["years"].items():
        keys = {(r["scenario"], r["cost"], r["capital_mode"]) for r in rows}
        require(keys == expected and len(rows) == len(expected), "incomplete trial matrix")
        for r in rows:
            require(r["universe"] == pool and r["year"] == int(year), "wrong year or universe")
            validate(r, SESSION_COUNTS[year])
        with (output / f"accounts_{year}.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            for r in rows:
                writer.writerow({k: (json.dumps(v, sort_keys=True, separators=(",", ":"))
                                     if isinstance(v, dict) else round(v, 10)
                                     if isinstance(v, float) else v) for k, v in r.items()})
    meta = {k: v for k, v in report.items() if k != "years"}
    meta["local_execution_sha256"] = {p: checksum(work / p) for p in (
        "equity_audit.csv", "orders.jsonl", "signals.jsonl", "frozen_entries.jsonl", "portfolio_results.json")}
    meta["panel"] = json.loads((CACHE / f"panel_{pool}_meta.json").read_text())
    (output / "accounts.json").write_text(json.dumps(meta, indent=2, allow_nan=False) + "\n")
    print(pool, len(expected) * len(SESSION_COUNTS), "annual accounts checked")


if __name__ == "__main__":
    for universe in ("original", "broad"):
        publish(universe)
