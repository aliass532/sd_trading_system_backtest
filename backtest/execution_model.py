"""回测执行模型 —— 点差/成本的**单一权威**（修复 G1）。

★ 2026-10-31 审查发现：`testing/dual_track_backtester.py` 从
  `sd_trading_system.simulation.execution_model` 导入 `ExecutionModel`，但**该模块不存在**
  ⇒ 每次构造都抛 ModuleNotFoundError、被 except 吞掉、回测退回 `declared spread`。
  而 declared 口径常用统一 1.0 pip，risk.yaml 的分品种点差是
  EURUSD 1.0 / GBPUSD 1.5 / **XAUUSD 3.0** ⇒ 黄金成本被低估约 3 倍。

本模块只做一件事：**把已有的成本权威接回回测**，不发明新物理。
  · 基础点差：`engine.paper_engine.resolve_base_spread_pips(app_cfg, symbol)`（权威=risk.yaml）
  · 波动放大：默认**关闭**（`BT_SPREAD_VOL_MULT=0`）；开启时用
    `spread = base × (1 + (atr/baseline_atr)^2 × k)`，与 cost_guard 的滑点公式同形，
    但**分母必须是分品种 baseline_atr**，缺失则退回静态点差并告警。
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SpreadQuote:
    spread_pips: float
    base_spread_pips: float
    source: str


class ExecutionModel:
    """回测侧的执行/成本模型（薄适配器：不复制任何成本公式）。"""

    def __init__(self, app_config: Any, *, strict_costs: bool = True) -> None:
        self.cfg = app_config
        self.strict_costs = bool(strict_costs)
        self._vol_mult = float(os.getenv("BT_SPREAD_VOL_MULT", "0") or 0.0)
        cg = getattr(getattr(app_config, "global_settings", None), "cost_guard", None)
        self._cg = cg
        sm = getattr(cg, "slippage_model", None)
        self._symbols = getattr(sm, "symbol_params", None) or {}

    # ── 点差 ────────────────────────────────────────────────────────────────
    def _base_spread(self, symbol: str) -> tuple[float, str]:
        try:
            from sd_trading_system.engine.paper_engine import resolve_base_spread_pips  # noqa: PLC0415

            v, src = resolve_base_spread_pips(self.cfg, symbol)
            return float(v), str(src)
        except Exception as e:  # noqa: BLE001 — 解析失败必须响亮（strict ⇒ 抛）
            if self.strict_costs:
                raise
            logger.warning("[ExecutionModel] %s 基础点差解析失败(%r) ⇒ 回落 1.0 pip", symbol, e)
            return 1.0, "fallback"

    def spread(self, symbol: str, *, atr: float | None = None, atr_tf: str | None = None) -> SpreadQuote:
        base, src = self._base_spread(symbol)
        if self._vol_mult <= 0 or not atr or atr <= 0:
            return SpreadQuote(round(base, 4), round(base, 4), src)
        # 波动放大：需要分品种 baseline_atr（与 risk.yaml 同源），缺失即退回静态
        try:
            p = (self._symbols or {}).get(str(symbol).upper())
            baseline = float(getattr(p, "baseline_atr", 0.0) or 0.0)
        except Exception:  # noqa: BLE001
            baseline = 0.0
        if baseline <= 0:
            if not getattr(self, "_warned_baseline", False):
                self._warned_baseline = True
                logger.warning("[ExecutionModel] %s 缺 baseline_atr ⇒ 点差按静态基础值"
                               "（BT_SPREAD_VOL_MULT 忽略）", symbol)
            return SpreadQuote(round(base, 4), round(base, 4), src)
        ratio = float(atr) / baseline
        spread = base * (1.0 + ratio ** 2 * self._vol_mult)
        return SpreadQuote(round(spread, 4), round(base, 4), f"{src}+vol")
