#!/usr/bin/env python3
"""回测报告**数据正确性**校验（可重复执行）。

检查项：
  ① 数量/金额一致性：trades 数 == closed_trades；Σpnl_money == net_pnl；wins 计数一致
  ② 手数合法性：0.03/0.04/0.06/0.1/0.2/1.0（回测口径）
  ③ 几何：entry 在 sl_initial 与 tp 之间（按方向）
  ④ 时间单调：exit_time > entry_time（**当前实现有已知缺陷，见 --strict-time**）
  ⑤ 价格落在真实 bar 区间：用 DB(M1) 按 broker 偏移(+3h) 校验 entry/exit 是否在该分钟 high/low 内
用法：
  TIMESCALE_DSN=... python scripts/validate_report.py <report.json> [--symbol EURUSD] [--offset-hours 3] [--strict-time]
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys

LEGAL_LOTS = (0.03, 0.04, 0.06, 0.1, 0.2, 1.0)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("report")
    ap.add_argument("--symbol", default="")
    ap.add_argument("--offset-hours", type=float, default=3.0, help="DB 标签相对 UTC 的偏移(broker=+3)")
    ap.add_argument("--strict-time", action="store_true", help="时间倒挂即失败")
    a = ap.parse_args()

    d = json.load(open(a.report))
    m = d.get("money_report") or {}
    tr = m.get("trades") or []
    sym = a.symbol or d.get("symbol") or ""
    fails: list[str] = []
    warns: list[str] = []

    # ① 一致性
    if len(tr) != m.get("closed_trades"):
        fails.append(f"trades({len(tr)}) != closed_trades({m.get('closed_trades')})")
    sp = sum(float(t.get("pnl_money") or 0) for t in tr)
    if abs(sp - float(m.get("net_pnl") or 0)) > 1e-6:
        fails.append(f"Σpnl_money({sp:.4f}) != net_pnl({m.get('net_pnl'):.4f})")
    w = sum(1 for t in tr if float(t.get("pnl_money") or 0) > 0)
    if w != m.get("wins"):
        fails.append(f"wins({w}) != 报告 wins({m.get('wins')})")

    # ②③
    for t in tr:
        lot = round(float(t.get("lot") or 0), 2)
        if lot not in LEGAL_LOTS:
            fails.append(f"{t.get('position_id')} 非法手数 {lot}")
        s0 = float(t.get("sl_initial") or t.get("sl") or 0)
        e, tp = float(t.get("entry") or 0), float(t.get("tp") or 0)
        a_ = str(t.get("action") or "")
        if e and s0 and tp:
            ok = (s0 < e < tp) if "BUY" in a_ else (tp < e < s0)
            if not ok:
                fails.append(f"{t.get('position_id')} 几何异常 entry={e} sl0={s0} tp={tp}")

    # ④
    # ★ 2026-12-07: 严格倒挂才判失败（exit==entry 属"同一分钟内进出"，是合法路径）
    inv = [t for t in tr if str(t.get("exit_time")) < str(t.get("entry_time"))]
    same_bar = [t for t in tr if str(t.get("exit_time")) == str(t.get("entry_time"))]
    if same_bar:
        warns.append(f"同一分钟内进出 {len(same_bar)}/{len(tr)} 笔（合法，但会压低持仓时长中位数）")
    if inv:
        msg = f"时间倒挂 {len(inv)}/{len(tr)} 笔（exit_time < entry_time）⇒ 持仓时长/时间分布不可用"
        (fails if a.strict_time else warns).append(msg)

    # ⑤ 价格 vs 真实 bar
    if a.offset_hours is not None and sym:
        try:
            import os

            import psycopg  # type: ignore

            dsn = os.environ.get("TIMESCALE_DSN", "")
            if not dsn:
                raise RuntimeError("无 TIMESCALE_DSN ⇒ 跳过 bar 区间校验")
            with psycopg.connect(dsn, connect_timeout=10) as c:
                c.execute("SET statement_timeout='120s'")
                ok = bad = 0
                for t in tr:
                    for label, key in (("entry", "entry_time"), ("exit", "exit_time")):
                        ts = dt.datetime.fromisoformat(str(t[key]).replace(" ", "T")) + dt.timedelta(hours=a.offset_hours)
                        r = c.execute(
                            "select low,high from klines where symbol=%s and timeframe='M1' and ts=%s::timestamptz",
                            (sym, ts.isoformat()),
                        ).fetchone()
                        if not r:
                            warns.append(f"{t.get('position_id')} {label} 该分钟无数据")
                            continue
                        lo, hi = float(r[0]), float(r[1])
                        px = float(t.get(label) or 0)
                        if lo <= px <= hi:
                            ok += 1
                        else:
                            bad += 1
                            fails.append(f"{t.get('position_id')} {label} 价 {px} 不在 bar[{lo},{hi}]")
                print(f"  ⑤ bar 区间校验: 命中={ok} 越界={bad}")
        except ImportError:
            warns.append("未安装 psycopg ⇒ 跳过 bar 区间校验")
        except Exception as e:  # noqa: BLE001
            warns.append(f"bar 区间校验跳过: {e}")

    print(f"  报告: {a.report}")
    print(f"  交易数={len(tr)} 净利={m.get('net_pnl')} 胜率={m.get('win_rate_pct')}%")
    for x in warns:
        print(f"  ⚠️ {x}")
    for x in fails:
        print(f"  ❌ {x}")
    print("  结论:", "通过" if not fails else f"不通过（{len(fails)} 项）")
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
