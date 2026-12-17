#!/usr/bin/env python3
"""Offline V4 entrypoint. The V3 engine is preserved in git history."""

from overnight_v4.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
