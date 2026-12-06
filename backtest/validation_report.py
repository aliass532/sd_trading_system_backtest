"""阶段 5：把「结论诚实性」做成回测报告的**固定章节**。

## 为什么必须做
本工程反复吃过"结论不可迁移"的亏（参数漂移、成本缺失、样本过小、闸门被旁路）。
人不会每次都记得这些前提，**报告必须自动带上**，否则任何人（包括未来的我）都会
把 n=8、无佣金、跳过保证金闸门的回测当成事实。

## 三段内容
1. `bias`     —— 复用被吸收栈 `backtest/bias_validator.BiasValidator`（不重写 ✗）
2. `monte_carlo` —— 复用 `backtest/monte_carlo.MonteCarloStressTester`（不重写 ✗）
3. `cost_realism` / `sample` —— 本模块新增的**显式失真清单**，逐条由真实运行参数推导：
   · 佣金费率 / 隔夜利息是否为 0（生产链路两者都未建模 ⇒ 回测偏乐观）
   · 哪些生产闸门在回测中被跳过（tick 新鲜度、账户保证金 …… 逐条列出）
   · 样本规模与 M1 深度 ⇒ 给出"能不能下结论"的硬判定（n<30 或分组<10 即判不可下结论）

⚠️ 口径边界（已显式处理，不静默）：
`BiasValidator.check_spread_costs` 的点差影响估算用 `pips/10000`（**5 位外汇口径**）
⇒ 对 USDJPY(0.01) / XAUUSD(0.1) 会失真 ✗ ⇒ 本模块**只对 5 位外汇调用**，
其余品种在报告里写明"跳过该检查及原因"，而不是给一个错数 ✗。
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

#: 5 位小数报价的外汇品种（只有这些适用 check_spread_costs 的 pips/10000 估算）
FIVE_DIGIT_FX = {"EURUSD", "GBPUSD", "USDCAD", "AUDUSD", "NZDUSD", "EURGBP", "EURJPY"}

MIN_TRADES_FOR_VERDICT = 30       # 少于 30 笔不给结论
MIN_GROUP_FOR_SUBGROUP = 10       # 分组少于 10 笔不给分组结论


def _mc_section(trades: list[dict], initial_balance: float, num_sims: int) -> dict:
    """蒙特卡洛压力测试（复用被吸收栈实现）。每笔收益率 = 该笔金额盈亏 / 初始资金。"""
    if not trades:
        return {"skipped": "无成交样本 ⇒ 不做蒙特卡洛（避免用 0 笔推出任何分布）"}
    try:
        import numpy as np

        from sd_trading_system.simulation.monte_carlo import (
            MCConfig,
            MonteCarloStressTester,
        )

        rets = np.array(
            [float(t.get("pnl_money", 0.0) or 0.0) / float(initial_balance or 1.0) for t in trades],
            dtype=float,
        )
        # ⚠️ 被吸收栈的连亏分析对**全胜样本**无定义: 亏损笔掩码为空 ⇒ np.percentile(空数组) 抛
        #    IndexError("index -1 ... size 0")。此处前置判定并显式跳过(不自己另写一份 MC ✗)。
        if rets.size and not np.any(rets < 0):
            return {"skipped": f"样本 {rets.size} 笔**全为盈利** ⇒ 连亏分布无定义, 跳过蒙特卡洛(不得编造分布)"}
        cfg = MCConfig(num_simulations=int(num_sims), initial_balance=float(initial_balance))
        # ⚠️ 必须 return_curves=True: 被吸收栈 run_simulation 的连亏分析依赖资金曲线数组,
        #    默认 return_curves=False 时该数组为空 ⇒ 抛 IndexError("index -1 ... size 0")
        #    (实测: 本模块首次接入即踩到 ⇒ 此处显式传参并留注释)
        rep = MonteCarloStressTester(rets, cfg).run_simulation(return_curves=True)
        return {
            "num_simulations": rep.num_simulations,
            "bootstrap_from_trades": len(rets),
            "ruin_probability": float(rep.ruin_probability),
            "median_max_dd": float(rep.median_max_dd),
            "worst_5pct_dd": float(rep.worst_5pct_dd),
            "worst_1pct_dd": float(rep.worst_1pct_dd),
            "median_final_equity": float(rep.median_final_equity),
            "median_sharpe": float(rep.median_sharpe),
            "median_calmar": float(rep.median_calmar),
            "dd_percentiles": {str(k): float(v) for k, v in rep.max_dd_percentiles.items()},
            "max_consec_losses_pct": {str(k): int(v) for k, v in rep.max_consecutive_losses_percentiles.items()},
            "note": (
                f"自助重采样自 {len(rets)} 笔真实成交"
                + ("（样本过小 ⇒ 分布仅示意，非统计结论）" if len(rets) < MIN_TRADES_FOR_VERDICT else "")
            ),
        }
    except Exception as e:  # noqa: BLE001
        logger.error("❌ [阶段5] 蒙特卡洛执行失败(不静默): %s", e)
        return {"error": str(e)}


def _bias_section(trades: list[dict], symbol: str, avg_spread_pips: float) -> dict:
    """复用被吸收栈的 BiasValidator；品种口径不适用时**显式跳过并说明**。"""
    out: dict[str, Any] = {"symbol": symbol}
    try:
        from sd_trading_system.simulation.bias_validator import BiasValidator

        v = BiasValidator()
        applicable = symbol.upper() in FIVE_DIGIT_FX
        if not applicable:
            out["spread_check"] = (
                f"跳过：check_spread_costs 使用 pips/10000 的 5 位外汇估算，对 {symbol} 不适用"
            )
        else:
            rows = [{"pnl": float(t.get("pnl_money", 0.0) or 0.0)} for t in trades]
            issues = v.check_spread_costs(rows, float(avg_spread_pips or 0.0))
            out["spread_issues"] = [
                {"type": i.bias_type.value, "severity": i.severity.value,
                 "location": i.location, "evidence": getattr(i, "evidence", "")} for i in issues
            ]
        out["spread_check_applicable"] = applicable
    except Exception as e:  # noqa: BLE001
        logger.error("❌ [阶段5] BiasValidator 执行失败(不静默): %s", e)
        out["error"] = str(e)
    return out


def build_validation_report(
    trades: list[dict],
    *,
    symbol: str,
    initial_balance: float,
    avg_spread_pips: float,
    commission_rate: float = 0.0,
    swap_enabled: bool = False,
    gates_skipped: tuple[str, ...] = (),
    m1_bars: int = 0,
    num_sims: int = 2000,
) -> dict:
    """回测报告的可迁移性章节（结论必须自带前提）。"""
    n = len(trades)
    cost_realism: list[str] = []
    if float(commission_rate or 0.0) == 0.0:
        cost_realism.append("佣金 = 0（生产链路未建模佣金）⇒ 回测系统性**偏乐观**")
    if not swap_enabled:
        cost_realism.append("隔夜利息未计入（生产链路未建模 swap）⇒ 持仓过夜成本缺失")
    for g in gates_skipped:
        cost_realism.append(f"生产闸门在回测中被跳过：{g} ⇒ 该闸门在回测里**不会**拦单")
    if n < MIN_TRADES_FOR_VERDICT:
        cost_realism.append(f"样本仅 {n} 笔（< {MIN_TRADES_FOR_VERDICT}）⇒ **不得**据此下任何统计结论")

    # ★ v0.36.0: 信号集同构性声明 ────────────────────────────────────────────
    #   实测(2026-09-24): 回测成交的区域**全为 M15**(13/13), 而生产从 M15+H1+H4 三路派发
    #   (实盘 47 单里 20 单来自 H1/H4) ⇒ 两侧吃的不是同一批信号 ⇒ **胜率不得直接对比** ✗
    #   本段把该缺口写进产物(禁静默 ✓), 使任何读者先看到前提。
    _tf_hist: dict[str, int] = {}
    for _t in trades:
        _z = str(_t.get("zone_id") or "")
        _tf = _z.split("_")[0].upper() if _z else ""
        if _tf == "15M":
            _tf = "M15"
        _tf_hist[_tf or "?"] = _tf_hist.get(_tf or "?", 0) + 1
    _htf_missing = [k for k in ("H1", "H4") if not _tf_hist.get(k)]
    if _tf_hist and "?" not in _tf_hist:
        if _htf_missing:
            cost_realism.append(
                f"信号集**不同构**：本次成交区域周期分布 = {_tf_hist}，缺 {','.join(_htf_missing)} "
                f"⇒ 与生产多周期派发(M15+H1+H4)不同构 ⇒ **胜率/期望不得与实盘直接比较** ✗"
                f"(补法: 让回测纳入 HTF 派发, 或生产停用 HTF)")
        else:
            cost_realism.append(f"信号集同构：成交区域周期分布 = {_tf_hist}（含 HTF）✓")

    verdict = (
        f"样本 {n} 笔 < {MIN_TRADES_FOR_VERDICT} ⇒ 结论不可用于实盘决策"
        if n < MIN_TRADES_FOR_VERDICT
        else f"样本 {n} 笔，分组结论仍需每组 ≥ {MIN_GROUP_FOR_SUBGROUP} 笔"
    )
    return {
        "signal_parity": {"zone_tf_hist": _tf_hist, "htf_missing": _htf_missing},
        "symbol": symbol,
        "sample": {"trades": n, "m1_bars": int(m1_bars or 0),
                   "min_group_for_subgroup": MIN_GROUP_FOR_SUBGROUP},
        "verdict": verdict,
        "cost_realism": cost_realism,
        "bias": _bias_section(trades, symbol, avg_spread_pips),
        "monte_carlo": _mc_section(trades, initial_balance, num_sims),
    }


def format_validation_report(rep: dict) -> str:
    """人读版（打进回测 stdout / 报告尾部）。"""
    lines = ["", "=" * 78, "📋 可迁移性/诚实性章节 (阶段5)", "=" * 78,
             f"品种: {rep.get('symbol')} | 样本: {rep['sample']['trades']} 笔 | M1 深度: {rep['sample']['m1_bars']} 根",
             f"结论判定: {rep.get('verdict')}"]
    if rep.get("cost_realism"):
        lines.append("失真清单:")
        lines += [f"  ❗ {x}" for x in rep["cost_realism"]]
    mc = rep.get("monte_carlo") or {}
    if mc.get("skipped"):
        lines.append(f"蒙特卡洛: 跳过 —— {mc['skipped']}")
    elif mc.get("error"):
        lines.append(f"蒙特卡洛: 失败 —— {mc['error']}")
    else:
        lines.append(
            f"蒙特卡洛(自助 {mc['bootstrap_from_trades']} 笔 × {mc['num_simulations']} 次): "
            f"破产概率={mc['ruin_probability']:.2%} | 中位最大回撤={mc['median_max_dd']:.2%} | "
            f"最差5%回撤={mc['worst_5pct_dd']:.2%} | 中位夏普={mc['median_sharpe']:.2f}"
        )
        lines.append(f"  注: {mc['note']}")
    b = rep.get("bias") or {}
    if b.get("spread_check"):
        lines.append(f"点差成本检查: {b['spread_check']}")
    elif b.get("spread_issues"):
        lines += [f"  ⚠️ [{i['type']}/{i['severity']}] {i['location']}" for i in b["spread_issues"]]
    else:
        lines.append("点差成本检查: 无问题")
    return "\n".join(lines)
