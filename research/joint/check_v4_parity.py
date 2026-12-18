"""Replay the original 2025–2026 V4 signal periods through both data adapters."""

from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path

import duckdb

from research.experiment import signals
from research.inputs import CACHE, load, sha, verify_sources
from research.joint.factors import build_factor_panel, select_day


DEFAULT_EVIDENCE = Path(__file__).resolve().parent / "evidence" / "original" / "v4_signal_parity.json"


def _pick_signature(result):
    return [(pick["symbol"], pick["score"], pick["points"], pick["cooling_penalty"],
             pick["trigger_low"], pick["trigger_high"]) for pick in result["picks"]]


def check_parity(panel):
    verify_sources()
    source_hash = sha(panel)
    original = load()
    report = {
        "panel_sha256": source_hash,
        "comparison": ["status", "ordered_symbols", "scores", "score_components", "cooling", "trigger_prices"],
        "yearly_history_reset": True,
        "periods": {},
    }
    with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
        db.read_parquet(str(panel)).create_view("joint_panel")
        build_factor_panel(db)
        for year in ("2025", "2026"):
            dates = [day for day in original.sessions if day.startswith(year)]
            legacy = signals(original, dates)
            rows = db.sql("""
                select * from joint_factors where left(day, 4) = ? order by day, symbol
            """, params=[year]).df()
            per_day = rows.groupby("day", sort=False)
            recent, mismatches = [], []
            for expected in legacy:
                day = expected["date"]
                penalties = {}
                for last, penalty in zip(reversed(recent[-2:]), (20, 10)):
                    for pick in last["picks"]:
                        penalties.setdefault(pick["symbol"], penalty)
                current = select_day(per_day.get_group(day).to_dict("records"), "baseline_v4", penalties)
                recent.append(current)
                if expected["status"] != current["status"] or _pick_signature(expected) != _pick_signature(current):
                    mismatches.append({
                        "day": day, "legacy_status": expected["status"], "panel_status": current["status"],
                        "legacy_picks": _pick_signature(expected), "panel_picks": _pick_signature(current),
                    })
            report["periods"][year] = {
                "first_signal_session": legacy[0]["date"], "last_signal_session": legacy[-1]["date"],
                "evaluated_sessions": len(legacy), "matched_sessions": len(legacy) - len(mismatches),
                "status_counts": dict(Counter(signal["status"] for signal in legacy)),
                "picks": sum(len(signal["picks"]) for signal in legacy), "mismatches": mismatches,
            }
    if sha(panel) != source_hash:
        raise ValueError("Panel changed during the parity replay")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--panel", type=Path, default=CACHE / "joint" / "panel_original.parquet")
    parser.add_argument("--output", type=Path, default=DEFAULT_EVIDENCE)
    options = parser.parse_args()
    report = check_parity(options.panel)
    options.output.parent.mkdir(parents=True, exist_ok=True)
    evidence = json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    options.output.write_text(evidence, encoding="utf-8")
    print(evidence, end="")
    return int(any(period["mismatches"] for period in report["periods"].values()))


if __name__ == "__main__":
    raise SystemExit(main())
