---
name: overnight-holding
description: Run the V4 A-share overnight-holding point-in-time research engine, audit a dated 14:30 signal, replay next-session simulated execution, or import legacy history evidence. Requires a validated local dataset.
---

# Overnight Holding V4

Use this project for offline research and simulation. Read README.md for required files, timing, commands and data semantics.

1. Confirm the requested date and local market dataset. The supplied historical security master and exchange calendar must be verified. Never infer a historical master from today's stocks.
2. For a dated selection run `python overnight_engine.py scan --data <directory> --date YYYY-MM-DD`. For research run `python overnight_engine.py replay --data <directory> --start YYYY-MM-DD --end YYYY-MM-DD`. Do not assume a current or recent session when the dataset is stale.
3. Interpret SIGNAL, NO_SETUP, RISK_OFF and BLOCKED independently. BLOCKED means the inputs could not support a selection.
4. Report the signal time, data coverage and provenance, strategy version, candidates, and exclusions. A score is not a calibrated profit probability.
5. For a replay, report time sequence, fees, no-fills, unresolved positions and data blocks. Separate closed-trade results and overall net account results. If incomplete, explicitly state why aggregate performance is unavailable.
6. Never overwrite a published signal or treat a historical research replay as if it were published at that time. Keep legacy imports isolated. Do not send real orders.

If the required raw minute bars, dated master, official trading calendar, or benchmark are absent, explain the specific missing data. A separate daily/approximate research run may be useful if labeled with its assumptions and limitations.
