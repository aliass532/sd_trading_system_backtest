#!/usr/bin/env python3
"""打印若干报告的关键指标（CI 排障用，避免在 YAML 里嵌 heredoc）。"""
import glob
import json
import sys

for p in sorted(glob.glob("/tmp/det_*/**/*.json", recursive=True)):
    try:
        d = json.load(open(p))
    except Exception:  # noqa: BLE001
        continue
    m = d.get("money_report") or {}
    print(f"  {p} trades={m.get('closed_trades')} net={float(m.get('net_pnl') or 0):.2f}")
sys.exit(0)
