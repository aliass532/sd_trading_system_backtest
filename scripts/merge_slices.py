#!/usr/bin/env python3
"""把**按时间段切分**的多份回测报告合并成一份（用于并行加速）。

背景（2026-12-08）：单臂 6 个月 × 5 品种 ≈ 100 分钟；按 4 段切分并行 ⇒ 墙钟 ≈ 30 分钟。
约束：R/笔数/胜率/PF/期望可直接相加；**最大回撤为近似值**（按分段 pnl 序列拼接后重算，
  跨段权益不复利，故 DD 与逐笔连续回测略有差异，报告中标注 merged=true）。

用法：
  python scripts/merge_slices.py out.json slice1.json slice2.json ...
"""
from __future__ import annotations

import json
import sys


def main() -> int:
    if len(sys.argv) < 3:
        print("用法: merge_slices.py out.json slice1.json [slice2.json ...]")
        return 2
    out, parts = sys.argv[1], sys.argv[2:]

    trades: list[dict] = []
    symbol = None
    prov_any = None
    for p in parts:
        d = json.load(open(p))
        symbol = symbol or d.get("symbol")
        prov_any = prov_any or (d.get("provenance") or None)
        trades.extend((d.get("money_report") or {}).get("trades") or [])

    trades.sort(key=lambda t: str(t.get("entry_time") or ""))
    pnls = [float(t.get("pnl_money") or 0) for t in trades]
    rs = [float(t.get("pnl_r") or 0) for t in trades]
    wins = [x for x in pnls if x > 0]
    losses = [x for x in pnls if x <= 0]
    equity, peak, max_dd = 0.0, 0.0, 0.0
    for x in pnls:
        equity += x
        peak = max(peak, equity)
        max_dd = min(max_dd, equity - peak)

    money = {
        "closed_trades": len(trades),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": (100.0 * len(wins) / len(trades)) if trades else 0.0,
        "gross_profit": sum(wins),
        "gross_loss": abs(sum(losses)),
        "net_pnl": sum(pnls),
        "profit_factor": (sum(wins) / abs(sum(losses))) if losses else float("inf"),
        "expectancy": (sum(pnls) / len(trades)) if trades else 0.0,
        "net_r": sum(rs),
        "r_per_trade": (sum(rs) / len(trades)) if trades else 0.0,
        "max_dd_money": max_dd,
        "max_dd_pct": (100.0 * abs(max_dd) / max(1.0, peak)) if peak else 0.0,
        "merged": True,
        "slices": len(parts),
        "trades": trades,
    }
    json.dump({"symbol": symbol, "money_report": money, "provenance": prov_any or {}},
              open(out, "w"), ensure_ascii=False, indent=2)
    print(f"✅ 合并 {len(parts)} 段 → {out}: {len(trades)} 笔 净R{sum(rs):+.2f} "
          f"每笔{sum(rs)/len(trades) if trades else 0:+.3f}R 净利{sum(pnls):+.2f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
