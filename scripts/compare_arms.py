#!/usr/bin/env python3
"""A/B 差异断言 —— 两臂回测结果**必须真的不同**，否则判红拒出结论。

背景（2026-12-08 复盘，12 次无效回测）：
  多次出现"三臂结果逐笔相同"，根因都是**参数没生效**（env 空/极性反/cfg 装错类/默认未对齐）。
  这些事故本质上都能被一条断言拦住：**两臂的交易签名若完全相同，就说明实验是假的**。

用法：
  python scripts/compare_arms.py A目录 B目录 [--allow-same]

判定：
  ① 逐品种比较交易签名 (position_id, entry_time, entry, exit) 的排序元组
  ② 全部品种签名相同 ⇒ **退出码 1**（除非 --allow-same）
  ③ 同时比较报告内 provenance.exit_arm；参数相同而结果也相同 ⇒ 报"参数未生效"提示
"""
from __future__ import annotations

import argparse
import glob
import json
import sys


def _sig(trade: dict) -> tuple:
    return (
        str(trade.get("position_id") or ""),
        str(trade.get("entry_time") or ""),
        round(float(trade.get("entry") or 0.0), 8),
        round(float(trade.get("exit") or 0.0), 8),
    )


def load_dir(path: str) -> dict[str, dict]:
    """→ {symbol: {"sigs": [...], "provenance": {...}, "trades": n}}"""
    out: dict[str, dict] = {}
    for f in glob.glob(f"{path}/**/*.json", recursive=True):
        try:
            d = json.load(open(f))
        except Exception:  # noqa: BLE001
            continue
        if "money_report" not in d:
            continue
        sym = str(d.get("symbol") or f.split("/")[-1])
        tr = (d.get("money_report") or {}).get("trades") or []
        out[sym] = {
            "sigs": sorted(_sig(t) for t in tr),
            "trades": len(tr),
            "provenance": d.get("provenance") or {},
            "net_r": sum(float(t.get("pnl_r") or 0) for t in tr),
        }
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("a")
    ap.add_argument("b")
    ap.add_argument("--allow-same", action="store_true", help="允许两臂相同（排障用）")
    a = ap.parse_args()

    A, B = load_dir(a.a), load_dir(a.b)
    common = sorted(set(A) & set(B))
    if not common:
        print("❌ 两臂没有共同品种 ⇒ 无法比较（检查产物路径）")
        return 2

    same_all = True
    for sym in common:
        sa, sb = A[sym]["sigs"], B[sym]["sigs"]
        same = sa == sb
        same_all &= same
        mark = "❌ 相同" if same else "✅ 不同"
        print(f"  {sym:7s} {mark} | A: {A[sym]['trades']:3d}笔 {A[sym]['net_r']:+.2f}R "
              f"| B: {B[sym]['trades']:3d}笔 {B[sym]['net_r']:+.2f}R")
        if same:
            pa = (A[sym]["provenance"].get("exit_arm") or {})
            pb = (B[sym]["provenance"].get("exit_arm") or {})
            if pa and pb and pa == pb:
                print(f"          ⚠️ provenance.exit_arm 也相同 ⇒ 参数很可能**根本没生效**")
            elif pa or pb:
                print(f"          A 参数={pa}")
                print(f"          B 参数={pb}")

    if same_all and not a.allow_same:
        print("\n❌ 断言失败：**所有品种逐笔相同** ⇒ 该实验无效（参数未生效 / 两臂配置一致）")
        print("   历史教训：env 空、极性反、cfg 装错类、回测默认未对齐生产 —— 全部表现为这一现象。")
        return 1
    print(f"\n✅ 断言通过：{sum(1 for s in common if A[s]['sigs'] != B[s]['sigs'])}/{len(common)} 品种存在差异")
    return 0


if __name__ == "__main__":
    sys.exit(main())
