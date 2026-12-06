#!/usr/bin/env python3
"""
sd_trading_system/testing/dual_track_backtester.py
双轨策略多时区回测与仿真引擎

核心功能：
1. 同步推进 15m 与 1m K 线数据
2. 15m Bar 闭合时更新 POI 池 + 下发 Swing 限价单
3. 1m Bar 推进时高频检测微观 ChoCh/FVG 触发 Scalp 市价单
4. 虚拟撮合器：Swing 匹配 Limit Price，Scalp 计算点差侵蚀
5. 按 Magic Number 隔离统计绩效，验证 POI 锁定机制
"""

import asyncio
import inspect
import logging
import os
from dataclasses import dataclass, replace as dataclass_replace
from datetime import datetime, timezone
from typing import Any, Dict, List

import numpy as np
import pandas as pd

from types import SimpleNamespace
from sd_trading_system.config.constants import MIN_BARS_BY_PURPOSE as _MIN_BARS
from sd_trading_system.config.yaml_config_loader import SystemAppConfig
from sd_trading_system.models import (
    OrderAction,
    StrategyType,
    TradeSignal,
)
from sd_trading_system.strategy.htf_ltf_pipeline import HTFLTFPipelineManager
from sd_trading_system.strategy.order_router import OrderRouter
from sd_trading_system.shadow_engine import ShadowEngine
from backtest.spread_helper import DEFAULT_SYMBOL_SPREADS, get_real_tick_spread

logger = logging.getLogger("DualTrackBacktester")


def digits_for(symbol: str, pip_size: float = 0.0) -> int:
    """**权威优先**: 品种注册表 `SYMBOL_REGISTER[symbol].digits` ✓ 取不到才回落 pip 公式 ✓

    为何必须按品种(实测 2026-09-20): 金子的 tick `pip_size` 并非 0.1 ✗ ⇒ 由 pip 推位数会得 4 位
      ⇒ XAUUSD 出场价仍出现 4433.4601 这类 4 位小数 ✗(应为 2 位 ✓)
    注册表口径(用户权威): XAUUSD digits=2 pip=0.1 · USDJPY digits=3 pip=0.01 · 5 位外汇 digits=5 ✓
    """
    try:
        from sd_trading_system.config.symbol_config import SYMBOL_REGISTER as _reg
        cfg = _reg.get(str(symbol).upper())
        d = int(getattr(cfg, "digits", 0) or 0)
        if d > 0:
            return d
    except Exception:
        pass
    return price_digits(pip_size)


def price_digits(pip_size: float) -> int:
    """由 pip_size 推报价小数位(**唯一权威**, 无需新表 ✓)。

    依据用户权威口径(2026-09): 5 位外汇 pip=0.0001 ⇒ 5 位; USDJPY pip=0.01 ⇒ 3 位; XAUUSD pip=0.1 ⇒ 2 位 ✓
    用途: 追踪止损价 = 锚点 ∓ 1.5×ATR 是**未取整浮点** ✗ ⇒ 必须按品种位数规范化后再落
      (否则 ① 报告出现 7 位小数出场价 ② SL 是否被触及与实盘(MT5 按 digits 取整)不一致 ✗)
    """
    import math as _m
    p = float(pip_size or 0.0)
    if p <= 0:
        return 5
    return max(0, int(round(-_m.log10(p))) + 1)


@dataclass
class SimulatedPosition:
    """虚拟持仓记录"""
    position_id: str
    symbol: str
    magic_number: int
    strategy_type: StrategyType
    action: str
    entry_price: float
    sl_price: float
    tp_price: float
    entry_time: datetime
    entry_bar_idx: int  # 1m bar index
    zone_id: str = ""   # v0.23.6 归因: 来源区域 (此前缺失 ⇒ 无法按区域/HTF背书做归因)
    pnl_r: float = 0.0
    status: str = "OPEN"  # "OPEN", "TP", "SL", "REJECTED_BY_SPREAD_GUARD"
    spread_pips_at_entry: float = 0.0
    # v0.30.26 (阶段3 成本同源)
    spread_source: str = ""            # 点差来源(synthesized=生产执行模型合成 / declared=旧口径)
    base_spread_pips: float = 0.0      # 合成留痕
    commission: float = 0.0            # 佣金($, 建仓+平仓, 按名义额×费率)
    swap: float = 0.0                  # 隔夜利息($, 持仓过夜)
    sl_pips_at_entry: float = 0.0
    spread_ratio_at_entry: float = 0.0
    # v0.23.8 离线 A/B 遥测: 建单瞬间 |entry−现价| / ATR (0 = ATR 缺失/未知)
    created_distance_ratio: float = 0.0
    # --- v0.23.6 资金口径 ($) : 初始资金 → 逐笔盈亏 ---
    exit_price: float = 0.0
    exit_time: Any = None
    lot: float = 0.0                 # 实际手数 (动态风险反算, 受 fixed_lot 上限 + min_lot 下限约束)
    contract_value: float = 0.0      # 账户货币口径的合约价值 (含非 USD 报价换算)
    lot_fixed_at_entry: bool = False # 手数是否已在入场时锁定 (v0.23.6: 生产语义)
    risk_amount: float = 0.0         # 目标风险金额 ($) = 权益 × risk_pct
    actual_risk_amount: float = 0.0  # 实际风险金额 ($) = 手数 × SL距离 × 合约 (min_lot 抬升后)
    pnl_money: float = 0.0           # 本笔盈亏 ($)
    equity_after: float = 0.0        # 平仓后权益 ($)
    # --- v0.23.7 路径遥测 ---
    execution_mode: str = ""         # SINGLE_TOUCH / CONFLICT_CONSERVATIVE_SL_FIRST / CONFLICT_CANDLE_* 
    path_conflict: bool = False      # 本笔是否在"同 bar 双触达"下裁决
    pnl_r_alt: float = 0.0           # 冲突时**反序**结果 (双界遥测: 主界/反界)
    pnl_money_alt: float = 0.0       # 反序的 $ 结果 (仅遥测, **不进权益曲线**)


@dataclass
class BacktestStats:
    """回测统计"""
    swing_signals: int = 0
    scalp_signals: int = 0
    spread_rejections: int = 0
    sl_pips_rejections: int = 0
    poi_locked_rejections: int = 0
    total_fills: int = 0
    swing_fills: int = 0
    scalp_fills: int = 0
    swing_tp: int = 0
    swing_sl: int = 0
    scalp_tp: int = 0
    scalp_sl: int = 0
    # --- v0.23.7 路径遥测 (bar 内触达顺序) ---
    path_conflicts: int = 0          # 同一根 bar 内 TP 与 SL **同时**落在 high/low 区间内的次数
    resolved_sl_first: int = 0       # 冲突时按 SL 优先裁决的次数 (保守/阴线BUY/阳线SELL)
    resolved_tp_first: int = 0       # 冲突时按 TP 优先裁决的次数
    single_touch_exits: int = 0      # 无冲突 (仅一侧被触达) 的正常出场次数
    stale_zone_rejections: int = 0   # v0.23.8: 发单层 CostGuard 闸门拒绝 (含 entry_distance 陈旧 zone)


def apply_profile_geometry(signal: Any, current_tick: Dict[str, Any]) -> Any:
    """**影子模式**几何改写: 按品种 Profile 重算 SL(buffer)/TP(R 截断+ATR 盖帽) —— 仅回测 Harness 使用 ✓

    生产链路完全不动: 本函数只在 `DualTrackBacktester._dispatch_with_profile`
    (回测拦截器) 内调用, 用于离线评估"接入 Profile 后会变成什么样"。

    规则 (与 pair_profiles 单一权威一致):
      1. SL  = 结构 SL 距离 + profile.sl_buffer_pips
      2. raw_r = 原结构 TP 距离 / 新 SL 距离
      3. target_r = clamp(raw_r, min_tp_r, max_tp_r)
      4. 若 use_atr_tp_cap 且 tick 带 atr_value ⇒ TP 距离再受 atr×atr_tp_multiplier 封顶
      5. size_scale = profile.size_scale × signal.size_scale (HTF 背书) —— 组合规则走 compose_size_scale
    """
    from sd_trading_system.config.pair_profiles import compose_size_scale, get_pair_profile

    prof = get_pair_profile(getattr(signal, "symbol", ""))
    pip = float(current_tick.get("pip_size") or 0.0001)
    entry = float(signal.entry_price)
    is_buy = str(getattr(signal.action, "value", signal.action)).upper().startswith("BUY")

    sl_dist = abs(entry - float(signal.sl_price))
    new_sl_dist = sl_dist + prof.sl_buffer_pips * pip
    if new_sl_dist <= 0:
        return signal

    raw_r = (abs(float(signal.tp_price) - entry) / new_sl_dist) if new_sl_dist else 1.0
    target_r = min(max(raw_r, prof.min_tp_r), prof.max_tp_r)

    atr = float(current_tick.get("atr_value") or current_tick.get("atr") or 0.0)
    capped = False
    if prof.use_atr_tp_cap and atr > 0:
        atr_pips = atr / pip
        if target_r * new_sl_dist > atr * prof.atr_tp_multiplier:
            target_r = (atr * prof.atr_tp_multiplier) / new_sl_dist
            capped = True
    tp_dist = target_r * new_sl_dist

    new_sl = entry - new_sl_dist if is_buy else entry + new_sl_dist
    new_tp = entry + tp_dist if is_buy else entry - tp_dist
    new_signal = dataclass_replace(
        signal,
        sl_price=new_sl,
        tp_price=new_tp,
        sl_pips=new_sl_dist / pip,
        size_scale=compose_size_scale(getattr(signal, "symbol", ""),
                                      float(getattr(signal, "size_scale", 1.0) or 1.0)),
    )
    logger.debug(
        "[Profile] %s %s: R %.2f→%.2f (SL %.1f→%.1f pips, buffer %.1fp%s) size_scale=%.2f",
        prof.symbol, "BUY" if is_buy else "SELL", raw_r, target_r,
        sl_dist / pip, new_sl_dist / pip, prof.sl_buffer_pips, ", ATR盖帽" if capped else "",
        float(getattr(new_signal, "size_scale", 1.0)),
    )
    return new_signal


class VirtualOrderMatcher:
    """
    虚拟撮合器
    
    Swing (Magic: 10001)：限价单 - 匹配 High/Low 是否触及 Limit Price
    Scalp (Magic: 20001)：市价单 - 计算点差侵蚀，超标标记 REJECTED
    """

    def __init__(self, config: Dict[str, Any], initial_balance: float = 1000.0,
                 risk_pct: float | None = None, min_lot: float | None = None,
                 bar_path_mode: str = "conservative_sl_first",
                 spread_mult: float = 1.0, slip_pips: float = 0.0):
        self.config = config
        self.positions: List[SimulatedPosition] = []
        # v0.32.8: 实盘同构闸门计数(与实盘漏斗拒绝原因同名 ✓ 便于对照 ✓)
        from collections import defaultdict as _dd
        self.live_gate_blocked = _dd(int)
        # v0.32.11 成本压力旋钮(默认中性 ⇒ 零行为变更 ✓): 点差×乘数 / 入场额外滑移(pips)
        self.spread_mult = float(spread_mult or 1.0)
        self.slip_pips = float(slip_pips or 0.0)
        self.live_exposure_gate = False   # 已撤除(交回生产判据 ✓ 见 §v0.32.10)      # 与实盘一致 ✓ 置 False 回宽松口径(对照用 ✓)
        self.order_counter = 0
        self.stats = BacktestStats()

        # --- v0.23.6 资金口径 ($): 初始资金 + 动态手数 (权威: symbol_config 合约 + config symbol_routing) ---
        self.initial_balance = float(initial_balance)
        self.equity = float(initial_balance)
        self.equity_curve: List[Dict[str, Any]] = []
        self.trades: List[Dict[str, Any]] = []
        self._risk_pct_override = risk_pct
        self._min_lot_override = (float(min_lot) if min_lot else None)   # v0.23.6: 统一最小手数 (可选)
        # v0.23.7: bar 内触达顺序裁决模式 —— "conservative_sl_first" (Default-to-Loss, 默认)
        #          | "candle_direction" (阳线 low→high / 阴线 high→low)
        if bar_path_mode not in ("conservative_sl_first", "candle_direction"):
            raise ValueError(f"未知 bar_path_mode: {bar_path_mode}")
        self.bar_path_mode = bar_path_mode
        self._current_bar_time: Any = None
        # ★ v0.38.10 (P0-A 源头修复): 回测**时钟提供者** —— 由 harness 注入 ✗
        #   真因: 建单路径可为**异步后台任务**(`_bridge_send`/`_dispatch_with_profile` 经 `_capture_task` 派发)
        #         ⇒ 跑在 1m 主循环之外 ⇒ 看不到 `_current_bar_time`(实测全程 None ✗)
        #         ⇒ 回落 `signal.timestamp` = 生产 `datetime.now()` = **跑测墙钟** ✗
        #   修法: harness 提供时钟源(可调用或值) ⇒ 建单时间与回测进度**严格一致** ✓
        #   优先级: clock_provider > _current_bar_time > signal.timestamp(墙钟, 仅最后兜底)
        self._clock_provider: Any = None
        self._last_price: float = 0.0
        self._load_sizing_authority()
        
        # 从配置获取参数 (config 现在是 dual_track_system dict)
        scalp_cfg = config.get("scalp_strategy", {})
        self.max_spread_to_sl_ratio = scalp_cfg.get("max_spread_to_sl_ratio", 0.25)
        self.min_sl_pips = scalp_cfg.get("min_sl_pips", 2.0)
        
        logger.info(f"🎯 [VirtualMatcher] 初始化: max_spread_ratio={self.max_spread_to_sl_ratio}, min_sl_pips={self.min_sl_pips}")
        logger.info(
            f"💰 [VirtualMatcher] 资金口径: 初始资金 ${self.initial_balance:,.2f} | "
            f"risk_pct={'显式' if self._risk_pct_override else 'symbol_routing'} | "
            f"手数上限: {self._routing_cap_lot or '(无)'} | min_lot 下限生效 (实际风险 $ 单独记录)"
        )

    # ==================== v0.23.6 资金口径 ($) ====================

    def _load_sizing_authority(self) -> None:
        """加载**单一权威**手数/风险来源: config.yaml → symbol_routing (risk_pct / fixed_lot 上限)。

        取不到 (如单测环境) ⇒ 空字典 + 走 swing_strategy.risk_per_trade 兜底, 不抛异常 ✓
        """
        self._routing_risk_pct: Dict[str, float] = {}
        self._routing_cap_lot: Dict[str, float] = {}
        self._default_risk_pct = float(self.config.get("swing_strategy", {}).get("risk_per_trade", 0.01) or 0.01)
        try:
            from sd_trading_system.config.yaml_config_loader import SystemAppConfig

            app = SystemAppConfig.load_from_yaml("config.yaml")
            routing = getattr(app, "symbol_routing", {}) or {}
            for sym, rule in routing.items():
                rp = getattr(rule, "risk_pct", None)
                fl = getattr(rule, "fixed_lot", None)
                if rp:
                    self._routing_risk_pct[str(sym).upper()] = float(rp)
                if fl:
                    self._routing_cap_lot[str(sym).upper()] = float(fl)
        except Exception as e:  # noqa: BLE001
            logger.debug(f"symbol_routing 读取失败, 使用兜底 risk_pct: {e}")

    def _quote_to_account_factor(self, symbol: str, price: float) -> tuple[float, str]:
        """报价货币 → 账户货币 (USD) 换算因子 —— **v0.23.6 修正 (原实现漏换算 ⇒ JPY/CAD 品种金额虚高)**。

        规则 (单一、可审计):
          * 报价货币 == USD (EURUSD/GBPUSD/XAUUSD...)            ⇒ 因子 1.0  (P&L 本就是美元)
          * 报价货币 != USD 且 USD 为基础货币 (USDJPY/USDCAD...)  ⇒ 因子 1/price
            —— 此时该货币对本身就是 YYY/USD 的倒数 ⇒ **严格成立** ✓
            (USDJPY ¥915 ÷ 155.11 = $5.90 ; USDCAD C$ ÷ 1.38)
          * 其它交叉盘 (如 EURJPY) ⇒ 同样用该对自身汇率近似, 属近似口径 (需显式声明)
        实测反例: 未换算时 USDJPY 单笔"风险" = 0.183×0.05×100000 = $915 = 1076% 权益 ✗✗
        """
        sym = (symbol or "").upper()
        quote = sym[-3:] if len(sym) >= 6 else "USD"
        if quote == "USD":
            return 1.0, "USD"
        if price and price > 0:
            return 1.0 / float(price), quote
        return 1.0, quote

    def _resolve_sizing(self, symbol: str, sl_distance: float,
                        scale: float = 1.0) -> tuple[float, float, float, float]:
        """动态手数反算 (生产口径): 手数 = 目标风险$ ÷ (SL距离 × 合约) 。

        Returns: (lot, contract_size, target_risk_$, actual_risk_$)
        - 合约大小取自 symbol_config.SYMBOL_REGISTER (单一权威: 外汇 100000 / 黄金 100)
        - 手数向下取整到 0.01, 下限 = 品种 min_lot, 上限 = symbol_routing.fixed_lot (v0.14.0 cap 语义)
        - min_lot 抬升会放大实际风险 ⇒ actual_risk_$ 单独记录 (不掩盖)
        """
        contract = 100000.0
        min_lot = 0.01
        try:
            from sd_trading_system.config.symbol_config import get_min_lot, get_symbol_config

            contract = float(get_symbol_config(symbol).contract_size)
            min_lot = float(get_min_lot(symbol))
        except Exception:  # noqa: BLE001
            pass

        risk_pct = self._risk_pct_override
        if risk_pct is None:
            risk_pct = self._routing_risk_pct.get(symbol.upper(), self._default_risk_pct)
        # scale = 生产 HTF 背书软约束 (signal.size_scale: 无同向 H1/H4 背书 ⇒ 0.5 缩仓) ✓
        target_risk = max(self.equity, 0.0) * float(risk_pct) * float(scale)

        # 合约价值按**账户货币**折算: 外汇/黄金的 1 手点值均以报价货币计 ⇒ 非 USD 报价需换算 ✓
        q_factor, _q = self._quote_to_account_factor(symbol, self._last_price)
        contract_value = contract * q_factor   # 账户货币 / 价格单位 / 手

        lot = 0.0
        if sl_distance > 0 and contract_value > 0:
            lot = int((target_risk / (sl_distance * contract_value)) * 100) / 100.0
        # 最小手数: 显式覆盖优先 (v0.23.6 需求: 统一最小手 0.05) ⇒ 否则取品种 min_lot ✓
        floor = self._min_lot_override if self._min_lot_override else min_lot
        if lot < floor:
            lot = floor
        cap = self._routing_cap_lot.get(symbol.upper())
        if cap and lot > cap:
            # 若上限低于要求的最小手 (如 XAUUSD cap=0.01 < 0.05) ⇒ 以最小手为准并大声标注 ✗ 不静默
            if floor > cap:
                logger.warning(
                    f"⚠️ [手数口径冲突] {symbol}: 要求最小手 {floor} > symbol_routing.fixed_lot 上限 {cap} "
                    f"⇒ 以最小手 {floor} 为准 (本次回测口径已放宽上限; 生产上线前需显式裁决)"
                )
                lot = floor
            else:
                lot = cap
        # ── ★ 审计修复 (2026-09-24): **券商手数层**必须与实盘同判定 ─────────────
        #   实盘证据(2026-09-24 12:42): XAUUSD calc_lot=0.01 → 券商步长 1.00 对齐为 0
        #   → 依用户裁决回退**券商最小手 1.00**(风险 $13.56 ≤ 上限) ⇒ 实盘黄金 = 1.00 手;
        #   而回测此前**没有这一层** ⇒ 用 0.01(腿 0.005) ⇒ 与实盘差 **100 倍**,
        #   黄金 32 笔风险仅 $0.07/笔(目标的 0.8%) ⇒ 黄金统计无经济含义 ✗
        #   现同构接入 risk/broker_lot_guard 的语义:
        #     ① 步长对齐(与服务端 _normalize_volume 同式, 直接复用 align_lot ✓)
        #     ② 对齐后低于券商最小手 ⇒ 回退最小手, **须在风险上限内**
        #        (equity × risk_pct × 1.5, 同 v0.30.13 裁决); 超限 ⇒ 不下单(同实盘拒单)
        try:
            if not hasattr(self, "_lot_guard"):
                self._lot_guard = {"aligned": 0, "fallback": 0, "over_cap": 0}

            from sd_trading_system.config.symbol_config import get_broker_lot_spec
            from sd_trading_system.risk.broker_lot_guard import align_lot as _align

            _vmin, _vstep = get_broker_lot_spec(symbol)
            if _vstep > 0:
                _aligned = _align(lot, _vstep)
                if abs(_aligned - lot) > 1e-12:
                    self._lot_guard["aligned"] += 1
                lot = _aligned
            if _vmin > 0 and lot < _vmin:
                _fb_risk = _vmin * float(sl_distance) * float(contract_value)
                _cap_risk = max(getattr(self, "equity", 0.0), 0.0) * float(risk_pct) * 1.5
                if _cap_risk <= 0 or _fb_risk <= _cap_risk:
                    lot = _vmin
                    self._lot_guard["fallback"] += 1
                    logger.warning(
                        f"⬆️ [券商手数回退] {symbol}: 对齐后 {_aligned:g} < 券商最小手 {_vmin:g} "
                        f"⇒ 回退 {_vmin:g} 手 (风险 ${_fb_risk:.2f} ≤ 上限 ${_cap_risk:.2f}) "
                        f"—— 与实盘 broker_lot_guard 同判定 ✓")
                else:
                    self._lot_guard["over_cap"] += 1
                    logger.error(
                        f"❌ [券商手数回退] {symbol}: 回退 {_vmin:g} 手风险 ${_fb_risk:.2f} "
                        f"> 上限 ${_cap_risk:.2f} ⇒ **不下单**(与实盘拒单同判定 ✗); "
                        f"所需上限 = {_fb_risk / max(max(getattr(self, 'equity', 0.0), 1e-9), 1e-9) * 100.0:.2f}% 权益")
                    lot = 0.0
        except Exception as _e:  # noqa: BLE001  守卫异常不得阻断建仓(但必须可见)
            logger.warning(f"⚠️ [券商手数层] 对齐失败(按策略层手数继续): {_e}")
        actual_risk = lot * sl_distance * contract_value if sl_distance > 0 else 0.0
        return lot, contract_value, target_risk, actual_risk

    def try_dispatch_signal(self, signal: TradeSignal, current_tick: Dict[str, float], bar_idx: int) -> bool:
        """
        尝试派发信号 - 返回是否成功创建虚拟持仓
        
        Args:
            signal: 统一交易信号
            current_tick: 当前行情 {bid, ask, spread_pips, pip_size}
            bar_idx: 当前 1m bar 索引
        """
        pip_size = current_tick.get("pip_size", 0.0001)
        spread_pips = current_tick.get("spread_pips", 1.0)
        
        # 计算 SL pips
        sl_pips = abs(signal.entry_price - signal.sl_price) / pip_size
        
        # 风控拦截：Scalp 专属
        if signal.strategy_type == StrategyType.SCALP_1M:
            # 1. 最小止损保护
            if sl_pips < self.min_sl_pips:
                logger.debug(f"🚫 [Scalp Guard] SL 过小: {sl_pips:.1f} < {self.min_sl_pips} pips")
                self.stats.sl_pips_rejections += 1
                return False
            
            # 2. 点差侵蚀卡口
            spread_ratio = spread_pips / sl_pips if sl_pips > 0 else 1.0
            if spread_ratio > self.max_spread_to_sl_ratio:
                logger.info(f"🚫 [Scalp Guard] 点差侵蚀超标: {spread_ratio:.1%} > {self.max_spread_to_sl_ratio:.0%} (Spread: {spread_pips:.1f} pips, SL: {sl_pips:.1f} pips)")
                self.stats.spread_rejections += 1
                # 创建被拦截记录用于统计
                self._create_rejected_position(signal, current_tick, bar_idx, "REJECTED_BY_SPREAD_GUARD", spread_ratio)
                return False
        
        # ── v0.32.10 撤除本栈自建闸门(v0.32.8 ✗) —— 它**重复**且**过严** ──────────────
        # 事实(证据): 本栈**早已**装配生产同构影子层(v0.30.26 ✓):
        #   VirtualOrderManager(真 sqlite ✓) + 生产 ShadowEngine ✓ + ShadowBridgeHost
        #   (继承生产 ShadowExecutionMixin ✓ 决策代码一字不改 ✓) + 虚拟券商桥接 ✓
        # ⇒ 实盘暴露闸门(htf_ltf_pipeline: near_side_dup 8pips / opposite_conflict 8pips /
        #   active_order_exists 同zone ✓ 数据源=影子库活跃单 PENDING/BRIDGING/BRIDGED ✓)
        #   **在回测里本就生效** ✓ ⇒ 我自建的"同品种任一在途即拒"①重复 ②比实盘更严 ✗
        #   ⇒ 误伤不同点位合法单(用户 2026-09-20 指出 ✓) ⇒ 撤除 ✓ 交回生产判据 ✓
        # 计数器保留(供观测 ✓ 现恒不触发 ✓)

        # 创建虚拟持仓
        return self._create_virtual_position(signal, current_tick, bar_idx, spread_pips, sl_pips, pip_size)

    def _resolve_entry_time(self, signal: Any) -> Any:
        """建单时间戳解析 (v0.38.10) —— 优先级: harness 时钟锚 > 撮合时钟 > 信号墙钟(兜底)。

        为何需要: 建单路径可为**异步后台任务** ⇒ 跑在 1m 主循环之外 ⇒
        `_current_bar_time` 恒为 None(实测 16/16 笔) ⇒ 回落 `signal.timestamp`
        (= 生产 `datetime.now()` = **跑测墙钟**) ⇒ `entry_time` 晚于 `exit_time` ✗
        ⇒ 持仓时长/隔夜/日内分布全部失真。故由 harness 注入时钟源 ✓
        """
        for _src in (self._clock_provider, self._current_bar_time):
            try:
                _v = _src() if callable(_src) else _src
                if _v is not None:
                    return _v
            except Exception:  # noqa: BLE001  时钟源异常不得阻断建单 ⇒ 退下一级 ✓
                continue
        return getattr(signal, "timestamp", None)

    def _create_virtual_position(self, signal: TradeSignal, current_tick: Dict[str, float], 
                                  bar_idx: int, spread_pips: float, sl_pips: float, 
                                  pip_size: float) -> bool:
        """创建虚拟持仓。

        v0.23.8 遥测: 记录建单瞬间 |entry−现价| / ATR (created_distance_ratio) —— 仅记录,
        不影响任何判定; 用于离线 A/B (方案A 池TTL分层 / 方案B 建单距离≤2.0×ATR) 的分桶判据。
        """
        self.order_counter += 1
        _atr_now = float(current_tick.get("atr_value") or current_tick.get("atr") or 0.0)
        _mid_now = (((current_tick.get("bid") or 0) + (current_tick.get("ask") or 0)) / 2
                    or signal.entry_price)
        created_dist_ratio = (abs(float(signal.entry_price) - float(_mid_now)) / _atr_now
                              if _atr_now > 0 else 0.0)
        
        # v0.32.11: 建仓即按品种报价位数规范化 tp/sl ✓
        #   病因(用户发现): XAUUSD 的 tp/sl 由区域几何(ATR 推算)得出 ⇒ 天然 5 位小数 ✗
        #   影响: ①报告显示超位 ②TP/SL **是否被触及**的判定与 MT5(按 digits 取整)不一致 ✗
        _dg_new = digits_for(getattr(signal, "symbol", ""), pip_size)
        pos = SimulatedPosition(
            position_id=f"SIM_{self.order_counter:06d}",
            symbol=signal.symbol,
            magic_number=signal.strategy_type.value,
            strategy_type=signal.strategy_type,
            action=signal.action.value,
            entry_price=signal.entry_price,
            sl_price=signal.sl_price,
            tp_price=signal.tp_price,
            entry_time=self._resolve_entry_time(signal),
            # v0.23.6 修复: 原实现取 signal.timestamp = datetime.now() (回测运行时刻!)
            # ⇒ 时间戳与行情时间不符 (实测 entry=2026-09-13T03:10 而 exit=2026-09-07T08:51 ✗)
            # v0.38.10: 改走 `_resolve_entry_time()` —— harness 时钟锚优先 ⇒ 异步建单亦正确 ✓
            entry_bar_idx=bar_idx,
            spread_pips_at_entry=spread_pips,
            spread_source=str(getattr(self, "_spread_source", "") or ""),   # v0.30.26 留痕
            base_spread_pips=float(getattr(self, "_base_spread", 0.0) or 0.0),
            sl_pips_at_entry=sl_pips,
            spread_ratio_at_entry=(spread_pips / sl_pips if sl_pips > 0 else 0.0),
            zone_id=str(getattr(signal, "htf_zone_id", "") or ""),   # v0.23.6 归因: 来源区域
            created_distance_ratio=created_dist_ratio,               # v0.23.8 A/B 遥测
        )
        
        # v0.30.26 阶段3: 建仓即计佣金(名义额 × 费率; 费率默认 0 ⇒ 零行为变更)
        _crate = float(getattr(self, "commission_rate", 0.0) or 0.0)
        if _crate > 0:
            # ★ 审计修复 M2 (2026-09-24): 原式 `|entry| × lot` 缺 contract_size
            #   ⇒ 外汇名义额差 1e5 倍 (费率>0 时佣金几乎为零) ✗
            #   USD 基准货币对(JPY)名义额 = 手数×合约(不乘价); 其余 = 手数×合约×价 ✓
            _sym_u = str(getattr(self, "symbol", "") or "").upper()
            try:
                from sd_trading_system.config.symbol_config import get_symbol_config as _gsc

                _cs = float(getattr(_gsc(_sym_u), "contract_size", 0.0) or 0.0)
            except Exception:  # noqa: BLE001
                _cs = float(getattr(pos, "contract_size", 0.0) or 0.0)
            _cs = _cs or 1.0
            _lots = float(getattr(pos, "lot", 1.0) or 1.0)
            _notional = _lots * _cs
            if not _sym_u.endswith("JPY"):
                _notional *= abs(float(pos.entry_price))
            pos.commission = 2.0 * _notional * _crate      # 开+平双边
        _swd = float((getattr(self, "swap_pips_per_day", {}) or {}).get(
            str(getattr(signal, "symbol", "")).upper(), 0.0) or 0.0)
        if _swd:
            pos.swap = _swd
        # ★ 补齐 pip_size(2026-09-20): 报价位数取整依赖它 ✗ 缺失会回落默认 0.0001
        #   ⇒ JPY/XAU 的追踪价仍出 5 位小数(实测 14+22 条 ✗) ⇒ 在此从 tick 权威补齐 ✓
        try:
            _ps = float((current_tick or {}).get("pip_size") or 0.0)
            if _ps > 0:
                pos.pip_size = _ps
        except Exception:
            pass
        self.positions.append(pos)

        # v0.23.6 修正: 手数在**入场时**按当时权益锁定 (与生产"信号创建即定手数"一致)。
        # 原实现仅在平仓时反算 ⇒ 重叠持仓会用到已变化的权益 (实测 30d: EURUSD 4 对 / GBPUSD 5 对重叠 ✗)
        try:
            self._last_price = float(pos.entry_price)
            lot, contract_value, target_risk, actual_risk = self._resolve_sizing(
                pos.symbol, abs(float(pos.entry_price) - float(pos.sl_price)),
                scale=float(getattr(signal, "size_scale", 1.0) or 1.0),   # HTF 背书缩仓 (0.5) ✓
            )
            pos.lot = lot
            pos.contract_value = contract_value
            pos.risk_amount = target_risk
            pos.actual_risk_amount = actual_risk
            pos.lot_fixed_at_entry = True
        except Exception as e:  # noqa: BLE001  定手失败不得阻断建仓 (平仓时会再算一次兜底)
            logger.warning(f"💰 [Entry] 入场定手失败 {pos.position_id}: {e}")
        
        if signal.strategy_type == StrategyType.SWING_15M:
            self.stats.swing_signals += 1
        else:
            self.stats.scalp_signals += 1
            
        logger.info(
            f"✅ [Virtual Fill] {signal.strategy_type.name} (Magic: {signal.strategy_type.value}) | "
            f"{pos.action} @ {pos.entry_price:.5f} | SL: {pos.sl_price:.5f} | TP: {pos.tp_price:.5f} | "
            f"Spread: {spread_pips:.1f}pips, SL: {sl_pips:.1f}pips, Ratio: {pos.spread_ratio_at_entry:.1%}"
        )
        return True

    def _create_rejected_position(self, signal: TradeSignal, current_tick: Dict[str, float],
                                   bar_idx: int, status: str, spread_ratio: float) -> None:
        """创建被拦截的记录用于统计"""
        self.order_counter += 1
        pos = SimulatedPosition(
            position_id=f"REJ_{self.order_counter:06d}",
            symbol=signal.symbol,
            magic_number=signal.strategy_type.value,
            strategy_type=signal.strategy_type,
            action=signal.action.value,
            entry_price=signal.entry_price,
            sl_price=signal.sl_price,
            tp_price=signal.tp_price,
            entry_time=(self._current_bar_time if self._current_bar_time is not None else signal.timestamp),
            # v0.23.6 修复: 原实现取 signal.timestamp = datetime.now() (回测运行时刻!)
            # ⇒ 时间戳与行情时间不符 (实测 entry=2026-09-13T03:10 而 exit=2026-09-07T08:51 ✗)
            entry_bar_idx=bar_idx,
            status=status,
            spread_pips_at_entry=current_tick.get("spread_pips", 0),
            sl_pips_at_entry=abs(signal.entry_price - signal.sl_price) / current_tick.get("pip_size", 0.0001),
            spread_ratio_at_entry=spread_ratio,
        )
        # ★ 补齐 pip_size(2026-09-20): 报价位数取整依赖它 ✗ 缺失会回落默认 0.0001
        #   ⇒ JPY/XAU 的追踪价仍出 5 位小数(实测 14+22 条 ✗) ⇒ 在此从 tick 权威补齐 ✓
        try:
            _ps = float((current_tick or {}).get("pip_size") or 0.0)
            if _ps > 0:
                pos.pip_size = _ps
        except Exception:
            pass
        self.positions.append(pos)

    # ==================== v0.23.7 bar 内触达顺序裁决 ====================

    def _resolve_bar_exit(self, pos: SimulatedPosition, high: float, low: float,
                          open_: float, close_: float) -> tuple[str | None, str, bool]:
        """判定本根 bar 的出场 —— **含 bar 内触达顺序裁决** (替代"同 bar 盲猜")。

        返回: (exit_type | None, execution_mode, path_conflict)

        机制:
          1. 先判两侧是否被触达 (BUY: SL=low<=sl / TP=high>=tp ; SELL: SL=ask_high>=sl / TP=ask_low<=tp,
             其中 ask=bid+建仓时点差 —— P1-14: 实盘 SELL 的 SL=buy-stop、TP=buy-limit 均在 ask 触发)
          2. 仅一侧触达 ⇒ 正常出场 (mode=SINGLE_TOUCH)
          3. **两侧同时触达 ⇒ path_conflict** (OHLC 无法给出真实先后) ⇒ 按模式裁决:
             * conservative_sl_first (Default-to-Loss, 默认): 一律判 SL ⇒ 给出**悲观界** (不虚增收益)
             * candle_direction: 阳线 (close>=open) 视为 low 先于 high; 阴线视为 high 先于 low
          4. 冲突时把**另一种顺序的结果**写入 pos.pnl_r_alt/pnl_money_alt ⇒ 单次回测即可出**双界遥测** ✓
        """
        is_buy = pos.action in ("BUY", "BUY_LIMIT")
        sl, tp, entry = float(pos.sl_price), float(pos.tp_price), float(pos.entry_price)
        # ★ 修正(2026-09-20, 用户发现): R 的分母必须用**初始 SL** ✗
        #   曾用 `sl`(当前 SL ✗) ⇒ 保本/追踪把 SL 移到入场价附近后分母≈0 ⇒ R 爆炸 ✗
        #   实测: EURUSD SIM_000013 sl=1.16301(=BE后 ✓ 风险仅 1pip) ⇒ r_mult=0.0025/0.0001=**25R** ✗✗
        _sl0 = float(getattr(pos, "sl_initial", None) or sl)
        r_mult = abs(tp - entry) / abs(entry - _sl0) if abs(entry - _sl0) > 0 else 0.0

        # ★ 2026-12-05：平仓侧同样叠加 `slip_pips`（不利方向）—— 否则只算入场滑点 = 半套成本。
        _slip_exit = float(getattr(self, "slip_pips", 0.0) or 0.0) * float(
            getattr(pos, "pip_size", 0.0) or 0.0)
        if is_buy:
            # BUY 平仓在 bid 侧：滑点使成交更差 ⇒ 等价于 SL 更早触发/TP 更难触及
            sl_hit, tp_hit = (low <= sl + _slip_exit), (high - _slip_exit >= tp)
        else:
            # P1-14 回测诚实: 实盘 SELL 持仓的 SL 是 buy-stop、TP 是 buy-limit,
            #   均在 ask 触发; 本函数 bars 为 bid 序列 ⇒ 用 ask(=bid+建仓时点差) 判定,
            #   否则系统性少判止损 / 早判止盈 (XAUUSD 点差 7~8.7pips 下偏差显著)。
            #   点差缺失时回落 0 ⇒ 退化为旧口径 (零行为变更兜底)。
            _sp = float(getattr(pos, "spread_pips_at_entry", 0.0) or 0.0) * float(
                getattr(pos, "pip_size", 0.0) or 0.0)
            sl_hit, tp_hit = (high + _sp >= sl), (low + _sp <= tp)

        if not sl_hit and not tp_hit:
            return None, "NO_TOUCH", False

        if sl_hit and not tp_hit:
            self.stats.single_touch_exits += 1
            pos.pnl_r = -1.0                      # ← v0.23.7 回归修复: 单侧触达也必须写回 R ✗(曾遗漏⇒R 口径全 0)
            return "SL", "SINGLE_TOUCH", False
        if tp_hit and not sl_hit:
            self.stats.single_touch_exits += 1
            pos.pnl_r = r_mult                    # ← 同上: 写回 +kR
            return "TP", "SINGLE_TOUCH", False

        # ---- 冲突: 同 bar 内两侧均被触达 ----
        self.stats.path_conflicts += 1
        if self.bar_path_mode == "conservative_sl_first":
            first = "SL"
            mode = "CONFLICT_CONSERVATIVE_SL_FIRST"
        else:
            bull = float(close_) >= float(open_)
            low_first = bull                       # 阳线: low → high ; 阴线: high → low
            if is_buy:
                first = "SL" if low_first else "TP"
            else:
                first = "TP" if low_first else "SL"
            mode = f"CONFLICT_CANDLE_{'BULL' if bull else 'BEAR'}_LOWFIRST" if low_first else \
                   f"CONFLICT_CANDLE_{'BULL' if bull else 'BEAR'}_HIGHFIRST"

        alt = "TP" if first == "SL" else "SL"
        # 双界遥测: 主判定 = first, 反向 = alt (仅冲突时存在) ✓
        pos.pnl_r = -1.0 if first == "SL" else r_mult          # 主界 R (与旧实现同序, 不改变现有口径)
        pos.pnl_r_alt = -1.0 if alt == "SL" else r_mult        # 反界 R
        if first == "SL":
            self.stats.resolved_sl_first += 1
        else:
            self.stats.resolved_tp_first += 1
        return first, mode, True

    def match_positions(self, bar_1m: pd.Series, bar_idx: int) -> None:
        """
        根据 1m Bar 的 High/Low/Close 撮合持仓

        Swing (Limit): 触及 Limit Price 即按 Limit 价格成交
        Scalp (Market): 已按市价成交，只需判定 SL/TP

        v0.23.7: 出场判定统一走 `_resolve_bar_exit()` —— 补上 bar 内触达顺序裁决 + 双界遥测
        """
        high = bar_1m["high"]
        low = bar_1m["low"]
        open_ = bar_1m["open"] if hasattr(bar_1m, "__getitem__") and "open" in bar_1m else high
        close_ = bar_1m["close"] if hasattr(bar_1m, "__getitem__") and "close" in bar_1m else low
        self._current_bar_time = bar_1m.get("time") if hasattr(bar_1m, "get") else None

        for pos in self.positions:
            if pos.status != "OPEN":
                continue

            # ── ⑦ (v0.32.8): 逐 bar 出场策略(与生产**同一函数** ✓ 单一权威 ✓) ──
            # 只作用于"本 bar 未命中 SL/TP"的分支 ⇒ 命中判定/悲观路径/冲突计数**零改动** ✓
            # ⚠️ 注释更正(2026-09-28): 此处**曾写**"R 分母用当前 SL"—— 与代码不符且已过时 ✗
            #   (生产 `check_trailing_be_tp` 的当前-SL 分母是 **bug**, 已于 v0.41.0 修为 `initial_sl` ✓;
            #    本函数下方 :692 实际一直传 `pos.sl_initial` ✓)。留着会误导读者照注释改回去 ✗
            #   ⇒ 由 tests/unit/test_exit_authority_switch_v0411.py 钉住"必须传 sl_initial"。
            _atr = float(bar_1m.get("atr", 0.0) or 0.0) if hasattr(bar_1m, "get") else 0.0
            try:
                from sd_trading_system.execution.exit_policy import next_exit_state as _nx
                from sd_trading_system.engine.components.position_manager import seed_extreme_price
                _sgn = "BUY" if str(pos.action).upper().startswith("BUY") else "SELL"
                if _sgn == "BUY":
                    pos.highest_price = seed_extreme_price(getattr(pos, "highest_price", None), pos.entry_price)
                    pos.highest_price = max(pos.highest_price, float(high))
                else:
                    pos.lowest_price = seed_extreme_price(getattr(pos, "lowest_price", None), pos.entry_price)
                    pos.lowest_price = min(pos.lowest_price, float(low))
                # ★ 修正(2026-09-19): R 分母必须是**初始 SL**
                #   曾用当前 SL ⇒ 保本把 SL 移到入场价后 risk=0 ⇒ 守卫提前返回
                #   ⇒ TP1/TP2/追踪**全部失效** ⇒ 所有到 1R 的单被"保本"抹平亏损
                #   ⇒ 毛损腰斩、PF 虚高(该结果已作废 ✓ 归档为 *VOID_rsldenom.json)
                #   惰性锁定: 回测中只有本段会移动 SL ⇒ 首次进入时的 sl_price 即初始 SL ✓
                if getattr(pos, "sl_initial", None) is None:
                    pos.sl_initial = float(pos.sl_price)
                _done = float(getattr(pos, "partial_closed_pct", 0.0) or 0.0)
                _stage = "TP2_DONE" if _done >= 0.60 else ("TP1_DONE" if _done > 0 else "INITIAL")
                _ext = getattr(pos, "highest_price", None) if _sgn == "BUY" else getattr(pos, "lowest_price", None)
                _st = _nx(action=_sgn, entry=float(pos.entry_price),
                          sl_initial=float(pos.sl_initial), sl_now=float(pos.sl_price),
                          price=float(close_), atr=_atr, closed_pct=_done, stage=_stage,
                          extreme=(float(_ext) if _ext else None),
                          spread_offset=float(getattr(pos, "pip_size", 0.0) or 0.0))
                # ★ 报价位数规范化(2026-09-20, 真 bug 修复): 追踪价 = 锚点 ∓ 1.5×ATR 是**未取整浮点**
                #   ⇒ 直接落到 pos.sl_price ⇒ ① 报告出现 7 位小数出场价(用户一眼看出 ✓)
                #     ② **更严重**: SL 是否被触及的判定与实盘(MT5 按 digits 取整 ✓)不一致 ✗
                #   位数由 pip_size 推出(唯一权威 ✓ 无需新表): 0.0001→5位 · 0.01→3位(日元) · 0.1→2位(金)
                _dg = digits_for(getattr(pos, "symbol", ""), getattr(pos, "pip_size", 0.0001))
                if _st.partial_pct > 0:
                    self._partial_close(pos, _st.partial_pct,
                                        exit_price=round(float(close_), _dg),
                                        exit_type=("TP2" if _stage == "TP1_DONE" else "TP1"))
                if _st.new_sl is not None:
                    pos.sl_price = round(float(_st.new_sl), _dg)
                    pos.sl_moved_count = int(getattr(pos, "sl_moved_count", 0)) + 1
            except Exception as _exc:  # noqa: BLE001
                logger.warning(f"⚠️ [出场策略] 逐 bar 决策失败(不影响命中判定 ✓): {_exc!r}")
            exit_type, mode, conflict = self._resolve_bar_exit(pos, high, low, open_, close_)
            if exit_type is None:
                continue
            pos.status = exit_type
            pos.execution_mode = mode
            pos.path_conflict = conflict
            self._record_close(pos, exit_type)

    # ── A-0 (v0.32.6): 部分平仓能力骨架 ────────────────────────────────────────
    # 背景: 生产端出场完备(保本/ATR×1.5 追踪/分段止盈 TP1 1.5R平50% → TP2 3R平30% → 尾仓追踪),
    #       而本地回测撮合层**完全没有建模** ✗ ⇒ 出场类结论不可用于实盘(已作废留档 ✓)。
    # 本方法只做"状态 + 守卫"(零行为变更 ✓): 累计减仓比例跟踪 + 余量维护 + 越界响亮拒绝 ✗。
    # **资金记账不在此实现** —— 留待 A-1 把 `_leg_money()` 抽为单一权威后一次接入 ✓
    # (此处另写一份盈亏公式 = 制造第二个源 ✗ 明令禁止 ✓)。
    def _partial_close(self, pos: SimulatedPosition, pct: float,
                       exit_price: float | None = None, exit_type: str = "TP1") -> bool:
        """按比例减仓 + 记账（A-0 状态骨架 + A-1 单一资金权威 ✓）。

        `exit_price` 缺省 ⇒ **只做状态**(向后兼容 ✓ 与 A-0 首版行为一致 ✓);
        给定 `exit_price` ⇒ 用 `execution.exit_policy.leg_money()` **唯一权威**结算该腿 ✓
        (本文件内**禁止**再写一份盈亏公式 ✗ —— 由 tests/unit 守卫锁定 ✓)。

        记账口径(避免重复记账 ✓): 该腿按 pct 结算, 同时把 `pos.commission/swap`
        **按 pct 扣减** ⇒ 最终整仓平仓只会结算剩余部分 ✓ (两腿之和 = 整仓 ✓)

        返回 False 表示被守卫拒绝(响亮 ✓ 不静默截断 ✗)。
        """
        try:
            _pct = float(pct)
        except Exception:
            logger.warning(f"⚠️ [部分平仓] 比例非法 ⇒ 拒绝: {pct!r} | {pos.position_id}")
            return False
        if not (0.0 < _pct <= 1.0):
            logger.warning(f"⚠️ [部分平仓] 比例越界(须 0<pct<=1) ⇒ 拒绝: {_pct} | {pos.position_id}")
            return False
        _done = float(getattr(pos, "partial_closed_pct", 0.0) or 0.0)
        if _done + _pct > 1.0 + 1e-9:
            logger.warning(
                f"⚠️ [部分平仓] 累计减仓将超过 100% ⇒ **拒绝**(绝不静默截断 ✗): "
                f"已减 {_done:.4f} + 本次 {_pct:.4f} | {pos.position_id}")
            return False
        _lot0 = float(getattr(pos, "lot", 0.0) or 0.0)
        _closed_lot = _lot0 * _pct
        pos.partial_closed_pct = _done + _pct
        pos.lot = max(0.0, _lot0 - _closed_lot)
        legs = getattr(pos, "partial_legs", None)
        if legs is None:
            legs = []
            pos.partial_legs = legs
        legs.append({"pct": _pct, "lot": _closed_lot, "time": self._current_bar_time,
                     "remaining_lot": pos.lot})
        # ── 记账(A-1 单一权威 ✓): 仅当给出成交价 ⇒ 结算该腿 ✓ ──
        if exit_price is not None:
            _cv = float(getattr(pos, "contract_value", 0.0) or 0.0)   # 字段名: contract_value ✓(勿写成 contract_val ✗)
            _cm = float(getattr(pos, "commission", 0.0) or 0.0)
            _sw = float(getattr(pos, "swap", 0.0) or 0.0)
            if _cv <= 0:
                logger.warning(f"⚠️ [部分平仓] contract_val 缺失 ⇒ **不记账**(绝不按 0 静默结算 ✗) | {pos.position_id}")
            else:
                from sd_trading_system.execution.exit_policy import leg_money as _leg_money
                _dg = digits_for(getattr(pos, "symbol", ""), getattr(pos, "pip_size", 0.0001))
                _money = _leg_money(entry=float(pos.entry_price), exit_price=float(exit_price),
                                    action=str(pos.action), lot=_closed_lot, contract_value=_cv,
                                    commission=_cm * _pct, swap=_sw * _pct)
                pos.partial_realized_money = float(getattr(pos, "partial_realized_money", 0.0) or 0.0) + _money
                pos.commission = _cm * (1.0 - _pct)   # 余仓只保留未结算部分 ⇒ 不重复记账 ✓
                pos.swap = _sw * (1.0 - _pct)
                self.equity += _money
                self.equity_curve.append({"time": self._current_bar_time, "equity": self.equity,
                                          "position_id": pos.position_id, "pnl": _money})
                self.trades.append({
                    "position_id": pos.position_id, "symbol": pos.symbol, "magic": pos.magic_number,
                    "strategy": pos.strategy_type.name, "action": pos.action,
                    "entry_time": pos.entry_time, "exit_time": self._current_bar_time,
                    "entry": float(pos.entry_price), "exit": round(float(exit_price), _dg),
                    "sl": round(float(pos.sl_price), _dg), "tp": round(float(pos.tp_price), _dg),
                # 展示用: 初始 SL 与当前(移动后)SL 必须分开给出 ✓ 否则观感像"止损设错" ✗
                "sl_initial": round(float(getattr(pos, "sl_initial", pos.sl_price) or pos.sl_price), _dg),
                "sl_moved": bool(int(getattr(pos, "sl_moved_count", 0) or 0)),
                    "zone_id": getattr(pos, "zone_id", ""),
                    # ★ 腿记录必须与整仓记录**同构**(否则 get_money_report 遍历时 KeyError ✗
                    #   实测: KeyError 'equity_after' ⇒ 回测跑完但报告生成崩溃 ⇒ 无 JSON 产出 ✗)
                    "leg": exit_type, "is_leg": True, "leg_pct": _pct, "leg_lot": _closed_lot,
                    "lot": _closed_lot,
                    # ★ 带上风险基准与初始 SL: 否则仓位级 R 重算无基准被跳过 ✗
                    #   (实测: 盈利仓位仍显示 -1R ✗ —— 沿用了"最后一条腿的 R" ✓)
                    "target_risk": float(getattr(pos, "risk_amount", 0.0) or 0.0),
                    "risk_amount": float(getattr(pos, "risk_amount", 0.0) or 0.0),
                    "actual_risk": float(getattr(pos, "actual_risk_amount", 0.0) or 0.0),
                    "pnl_money": _money, "equity_after": self.equity, "pnl_r": 0.0,
                    "pnl_money_alt": 0.0, "pnl_r_alt": 0.0, "is_executed": True,
                    "execution_mode": "PARTIAL_LEG", "path_conflict": False,
                    "risk_suspect": False, "actual_risk_pct": 0.0, "trade_r": 0.0,
                })
                logger.info(f"✂️ [部分平仓] {pos.position_id} {exit_type} 平 {_pct:.0%}"
                            f"(手 {_closed_lot}) ⇒ ${_money:,.2f} | 余手 {pos.lot} 权益 {self.equity:,.2f}")
        logger.debug(f"✂️ [部分平仓] {pos.position_id} 减 {_pct:.0%}(手 {_lot0}→{pos.lot}) | 累计 {pos.partial_closed_pct:.0%}")
        return True

    def _record_close(self, pos: SimulatedPosition, exit_type: str) -> None:
        """记录平仓"""
        self.stats.total_fills += 1
        
        if pos.strategy_type == StrategyType.SWING_15M:
            self.stats.swing_fills += 1
            if exit_type == "TP":
                self.stats.swing_tp += 1
            else:
                self.stats.swing_sl += 1
        else:
            self.stats.scalp_fills += 1
            if exit_type == "TP":
                self.stats.scalp_tp += 1
            else:
                self.stats.scalp_sl += 1
        
        logger.debug(f"📊 [Close] {pos.strategy_type.name} {pos.action} {exit_type} @ R={pos.pnl_r:.2f}")

        # --- v0.23.6 资金口径: 逐笔 $ 盈亏 + 权益曲线 ---
        try:
            # ★ v0.36.0 守卫: 非 TP/SL 的出场**禁止**以 sl_price 合成收盘价 ──────────
            #   现行调用图 `_resolve_bar_exit` 仅返回 TP/SL/None ⇒ 尚安全 ✓
            #   但一旦新增 exit_type(结构性出场/BE/移动止损), 此处会**静默记错出场价** ✗
            if exit_type not in ("TP", "SL"):
                logger.warning(
                    f"⚠️ [出场价合成风险] {getattr(pos, 'position_id', '?')} "
                    f"exit_type={exit_type!r} 非 TP/SL ⇒ 将按 sl_price 合成收盘价; "
                    f"调用侧应直接传真实出场价 ✓")
            exit_price = float(pos.tp_price if exit_type == "TP" else pos.sl_price)
            pos.exit_price = exit_price
            pos.exit_time = self._current_bar_time
            sl_distance = abs(float(pos.entry_price) - float(pos.sl_price))
            # 手数优先取**入场时锁定**的值 (生产语义); 未锁定 (如手工构造的持仓) 才在平仓时兜底反算 ✓
            if getattr(pos, "lot_fixed_at_entry", False) and pos.lot > 0:
                lot = pos.lot
                contract_value = pos.contract_value
                target_risk = pos.risk_amount
                actual_risk = pos.actual_risk_amount
            else:
                self._last_price = float(pos.entry_price)
                lot, contract_value, target_risk, actual_risk = self._resolve_sizing(pos.symbol, sl_distance)
            sign = 1.0 if pos.action in ("BUY", "BUY_LIMIT") else -1.0
            _gross = (exit_price - float(pos.entry_price)) * sign * lot * contract_value
            # v0.30.26 阶段3: 成本同源 —— 佣金(名义额×费率) + 隔夜利息(按过夜数)
            _cm = float(getattr(pos, "commission", 0.0) or 0.0)
            _sw = float(getattr(pos, "swap", 0.0) or 0.0)
            pnl_money = _gross - _cm - _sw
            pos.lot = lot
            pos.risk_amount = target_risk
            pos.actual_risk_amount = actual_risk
            pos.pnl_money = pnl_money
            pos.pnl_money_alt = pnl_money / float(pos.pnl_r) * float(pos.pnl_r_alt) if pos.pnl_r else 0.0
            self.equity += pnl_money
            pos.equity_after = self.equity
            self.equity_curve.append({"time": self._current_bar_time, "equity": self.equity,
                                      "position_id": pos.position_id, "pnl": pnl_money})
            _risk_pct_actual = (actual_risk / self.equity * 100.0) if self.equity else 0.0
            _suspect = _risk_pct_actual > 25.0   # 单笔风险 >25% 权益 ⇒ 口径/换算可疑, 大声告警 ✗ 不静默
            if _suspect:
                logger.warning(
                    f"⚠️ [资金口径可疑] {pos.symbol} {pos.position_id}: 单笔实际风险 "
                    f"${actual_risk:,.2f} = {_risk_pct_actual:.1f}% 权益 (>25%) | 手数 {lot} | "
                    f"SL距离 {sl_distance} | 合约折算 {contract_value:,.2f} —— 请检查报价货币换算/合约大小"
                )
            self.trades.append({
                "position_id": pos.position_id, "symbol": pos.symbol, "magic": pos.magic_number,
                "strategy": pos.strategy_type.name, "action": pos.action,
                "entry_time": pos.entry_time, "exit_time": pos.exit_time,
                "entry": float(pos.entry_price), "exit": exit_price,
                "sl": float(pos.sl_price), "tp": float(pos.tp_price),
                # v0.39.11: 整仓记录也必须给**初始 SL** 与"是否移动过" ——
                #   此前只有腿记录带这两个字段 ⇒ 报告层看整仓时只能拿到移动后的 sl
                #   (保本/追踪后常 ≈ 入场价 ⇒ 观感像"止损设错" ✗), 且 R 的分母无法复核 ✗。
                "sl_initial": float(getattr(pos, "sl_initial", 0.0) or pos.sl_price),
                "sl_moved": bool(int(getattr(pos, "sl_moved_count", 0) or 0)),
                "zone_id": getattr(pos, "zone_id", ""),
                # v0.23.8 A/B 遥测: 建单距离比值 + 是否成交 + 成交后 R (方案A/B 判据三字段)
                "created_distance_ratio": float(getattr(pos, "created_distance_ratio", 0.0)),
                "is_executed": bool(exit_type in ("TP", "SL")),
                "trade_r": float(pos.pnl_r),
                "lot": lot, "contract": contract_value,
                "target_risk": target_risk, "actual_risk": actual_risk,
                "actual_risk_pct": _risk_pct_actual, "risk_suspect": _suspect,
                "pnl_r": float(pos.pnl_r), "pnl_money": pnl_money, "equity_after": self.equity,
                "exit_type": exit_type,
                # v0.23.7 路径遥测 (双界)
                "execution_mode": getattr(pos, "execution_mode", ""),
                "path_conflict": bool(getattr(pos, "path_conflict", False)),
                "pnl_r_alt": float(getattr(pos, "pnl_r_alt", 0.0)),
                "pnl_money_alt": float(getattr(pos, "pnl_money_alt", 0.0)),
            })
        except Exception as e:  # noqa: BLE001  资金记账失败不得影响撮合主流程
            logger.warning(f"💰 [Close] 资金记账失败 {pos.position_id}: {e}")

    def get_performance_report(self) -> pd.DataFrame:
        """生成分轨绩效报告"""
        if not self.positions:
            logger.warning("未搜集到任何撮合交易数据")
            return pd.DataFrame()
        
        df_pos = pd.DataFrame([p.__dict__ for p in self.positions])
        
        # 只统计已平仓的交易
        closed_trades = df_pos[df_pos['status'].isin(["TP", "SL"])].copy()
        
        if closed_trades.empty:
            logger.warning("无已平仓交易")
            return pd.DataFrame()
        
        # ★ 审计修复 (2026-09-24) — R 序列失真 + 夏普频率错配:
        #   ① 原 `.fillna(0)` 把「无法定义 R」的记录变成 0R ⇒ 与真实 0R 混同 ⇒ 统计被稀释 ✗
        #      现保留 NaN, 并在下表单列 `R不可用` 计数 (R 缺失不得伪装成 0) ✓
        #   ② 原年化因子 √(252×24×60) 假定「每样本 = 1 分钟」, 而样本是**每笔** ⇒ 放大 ~602× ✗
        #      现按该组真实成交时间跨度换算「每年笔数」再年化; 跨度不可得则**不年化**(√1) ✓
        closed_trades['pnl_r'] = pd.to_numeric(closed_trades['pnl_r'], errors='coerce')

        summary_rows = []
        for magic, group in closed_trades.groupby("magic_number"):
            strategy_name = StrategyType(magic).name if magic in [s.value for s in StrategyType] else f"UNKNOWN({magic})"
            
            total_trades = len(group)
            wins = len(group[group['status'] == "TP"])
            win_rate = wins / total_trades if total_trades > 0 else 0.0
            total_r = float(group['pnl_r'].sum(skipna=True))
            avg_r = total_r / total_trades if total_trades > 0 else 0.0
            _r_missing = int(group['pnl_r'].isna().sum())

            # 夏普: 按**实际交易频率**年化 (无风险利率=0)
            returns = group['pnl_r'].dropna()
            _ann = 1.0
            if len(returns) > 1 and 'exit_time' in group.columns:
                _ts = pd.to_datetime(group.loc[returns.index, 'exit_time'], errors='coerce').dropna()
                if len(_ts) > 1:
                    _span_days = (_ts.max() - _ts.min()).total_seconds() / 86400.0
                    if _span_days > 0:
                        _ann = max(1.0, len(returns) / (_span_days / 365.25))   # 每年笔数
            _std = float(returns.std()) if len(returns) > 1 else 0.0
            sharpe = (float(returns.mean()) / _std * np.sqrt(_ann)) if _std > 0 else 0.0
            
            # Max Drawdown
            cumulative = returns.cumsum()
            running_max = cumulative.expanding().max()
            drawdown = (cumulative - running_max)
            max_dd = drawdown.min()
            
            summary_rows.append({
                "Magic": magic,
                "Strategy": strategy_name,
                "Total Trades": total_trades,
                "Wins": wins,
                "Losses": total_trades - wins,
                "Win Rate": f"{win_rate:.1%}",
                "Total R": f"{total_r:.2f}R",
                "Avg R/Trade": f"{avg_r:.2f}R",
                "R不可用": _r_missing,          # ★ R 无法定义的笔数 (不得伪装成 0R)
                "Sharpe (按实际频率年化)": f"{sharpe:.2f}",   # ★ 原标签 "Sharpe (Ann.)" 含 602× 错配
                "Max DD (R)": f"{max_dd:.2f}R",
            })
        
        report_df = pd.DataFrame(summary_rows)
        
        # 添加风控拦截统计
        rejected = df_pos[df_pos['status'].str.contains("REJECTED", na=False)]
        if not rejected.empty:
            rejection_summary = rejected.groupby("magic_number").size().reset_index(name="Rejections")
            report_df = report_df.merge(rejection_summary, left_on="Magic", right_on="magic_number", how="left")
            report_df["Rejections"] = report_df["Rejections"].fillna(0).astype(int)
            report_df = report_df.drop(columns=["magic_number"], errors="ignore")
        
        return report_df

    def print_report(self) -> None:
        """打印完整报告"""
        report = self.get_performance_report()
        
        print("\n" + "=" * 70 + " 双轨策略回测绩效报告 " + "=" * 70)
        
        if not report.empty:
            print(report.to_string(index=False))
        else:
            print("无有效交易数据")
        
        print("\n" + "-" * 70 + " 撮合统计 " + "-" * 70)
        print(f"Swing 信号数:     {self.stats.swing_signals}")
        print(f"Swing 成交数:     {self.stats.swing_fills} (TP: {self.stats.swing_tp}, SL: {self.stats.swing_sl})")
        print(f"Scalp 信号数:     {self.stats.scalp_signals}")
        print(f"Scalp 成交数:     {self.stats.scalp_fills} (TP: {self.stats.scalp_tp}, SL: {self.stats.scalp_sl})")
        print(f"点差侵蚀拦截:     {self.stats.spread_rejections}")
        print(f"最小SL拦截:       {self.stats.sl_pips_rejections}")
        print(f"POI锁定拦截:      {self.stats.poi_locked_rejections}")
        print(f"总成交数:         {self.stats.total_fills}")
        
        # POI 锁定统计
        locked_positions = [p for p in self.positions if p.status == "OPEN"]
        logger.info(f"未平仓持仓: {len(locked_positions)} 个")

    # ==================== v0.23.6 资金报告 ($) ====================

    def get_money_report(self) -> Dict[str, Any]:
        """资金口径绩效报告: 初始资金 → 逐笔盈亏 → 期末权益 / 回撤 / 盈亏比。

        口径声明 (必须与结论同时引用):
          * 手数 = 动态风险反算 (目标风险$ ÷ (SL距离 × 合约)), 受 min_lot 下限与
            symbol_routing.fixed_lot 上限约束; min_lot 抬升会放大实际风险 ⇒ 单独统计 actual_risk
          * 合成/档位点差 (无逐 tick 真实点差), 无佣金/隔夜费/滑点/排队
          * 仅已平仓 (TP/SL) 计入; 未平仓按未实现处理 (此处忽略)
        """
        trades = list(self.trades)

        # ★ 审计修复 (2026-09-24): 为「风险基准缺失」的记录预置**隐含合约规模**。
        #   背景: sl 被移到保本后 |entry-sl|=0 ⇒ 无法算 R (实测 283/469 条) ⇒ 赢单记 0R ✗
        #   做法: 用同批**风险可用**样本反推 contract = actual_risk / (|entry - sl_initial| × lot),
        #         取中位数(抗异常), 再供下方 _tr==0 分支用**初始 SL** 反推 R ✓
        try:
            _samples: list[float] = []
            for _t in trades:
                _r = 0.0
                for _k in ("target_risk", "risk_amount", "actual_risk"):
                    _v = float(_t.get(_k, 0.0) or 0.0)
                    if _v > 0:
                        _r = _v
                        break
                _e = float(_t.get("entry") or 0.0)
                _s0 = float(_t.get("sl_initial") or 0.0)
                _lot = float(_t.get("lot") or 0.0)
                if _r > 0 and _e > 0 and _s0 > 0 and _lot > 0 and abs(_e - _s0) > 0:
                    _samples.append(_r / (abs(_e - _s0) * _lot))
            if _samples:
                _implied = float(sorted(_samples)[len(_samples) // 2])
                for _t in trades:
                    _t["_implied_contract"] = _implied
        except Exception:  # noqa: BLE001  (纯派生量, 失败不影响既有口径)
            pass
        # ★ 修正(2026-09-19): 部分平仓**腿记录**须归并回所属仓位 ✗
        #   否则笔数/胜负被腿数虚增(1 仓 = 2~3 条) ✗; 每条腿的 $ 已各自计入 equity ✓ 故此处
        #   仅做**展示口径**归并: 金额求和 ✓ 权益取该仓位最后一条 ✓
        if any(t.get("is_leg") for t in trades):
            _by: dict = {}
            for _t in trades:
                _k = _t.get("position_id")
                if _k not in _by:
                    _by[_k] = dict(_t)
                    # ★ v0.38.9 修复: 首条若**本身是腿记录** ⇒ 须即时把该腿补进 leg_detail ✗
                    #   真因: 合并只对「非首条」做 append(line ~1035) ⇒ 首条走 `dict(_t)` 当 base,
                    #         其腿信息**永不落 leg_detail** ⇒ 实测 5/16 笔 `leg='TP1'` 却 `leg_detail=[]`
                    #         ⇒ 腿级账目不可复核(完整性守卫会告警, 但告警≠可复核 ✗)
                    #   判据: `is_leg` 或 `leg` 有值 ⇒ 该记录带腿语义 ✓
                    #   口径: 与 line ~1038 的 append 同构(字段名/来源完全一致 ✓ 禁写第二份口径)
                    if _t.get("is_leg") or _t.get("leg"):
                        _by[_k]["leg_detail"] = [{
                            "leg": _t.get("leg"), "pct": _t.get("leg_pct"),
                            "price": _t.get("exit"), "time": _t.get("exit_time"),
                            "lot": _t.get("lot"), "money": _t.get("pnl_money"),
                        }]
                else:
                    _m = _by[_k]
                    _m["pnl_money"] = float(_m.get("pnl_money", 0.0)) + float(_t.get("pnl_money", 0.0))
                    # ★ 报告层修正(2026-09-20): 「出场点位异常」的真因就在这里 ✗
                    #   原实现把这些字段一路覆盖 ⇒ 最终 `exit` 可能落到派生/均值值上(实测 7+ 位小数 ✗
                    #   如 1.1568735714285716), 而**腿本身的价是正常的**(打点: 1.15678 ✓)。
                    #   现改为: ① 逐腿留 `leg_detail` 真实价 ✓ ② `exit` 取**最后一次成交的真实价** ✓
                    _ld = _m.get("leg_detail") or []
                    if _t.get("is_leg") or _t.get("leg"):
                        # ★ v0.36.0: 腿明细须**自含价量金** ⇒ 审计者可直接复核该腿账目 ✓
                        #   (2026-09-24 教训: 只有价没有量/金 ⇒ 无法复核, 且易把仓位级金额÷腿级价量误读为"虚高 2×")
                        _ld.append({"leg": _t.get("leg"), "pct": _t.get("leg_pct"),
                                    "price": _t.get("exit"), "time": _t.get("exit_time"),
                                    "lot": _t.get("lot"), "money": _t.get("pnl_money")})
                    # v0.40.1 修复: 合并记录必须与既有平仓记录**同构** —— 原实现只搬 4 个字段 ⇒
                    #   合并后丢掉 exit_type/contract/created_distance_ratio/sl_initial 等 ✗
                    #   实测 s3 产物 34/51 条合并记录缺 exit_type ⇒ 报告层/分析层只能按几何**补判** ✗
                    #   (SKILL 铁律: 新增记录类型字段须为既有记录的**超集**, 否则消费端裸索引即崩)
                    for _f in ("exit_time", "equity_after", "pnl_r", "execution_mode",
                               "exit_type", "contract", "created_distance_ratio",
                               "sl", "tp", "sl_initial", "sl_moved", "is_executed",
                               "target_risk", "actual_risk", "actual_risk_pct", "risk_suspect",
                               "strategy", "magic", "path_conflict"):
                        _m[_f] = _t.get(_f, _m.get(_f))
                    if _t.get("exit") is not None:
                        _m["exit"] = _t.get("exit")          # 真实成交价(腿或最终平仓 ✓)
                    _m["leg_detail"] = _ld      # 始终写累积值(勿被无腿记录清空 ✗ 我上一版就是这错 ✓)
                    # ★ v0.36.0 口径自描述 + 腿明细完整性守卫 ─────────────────────────
                    #   合并记录的 `pnl_money` 是**仓位级**(Σ各腿), 而 `lot/exit` 是**腿级**(最后一条)
                    #   ⇒ 若不显式标注口径, 任何"金额 ÷ 价量"的反推都会得到 ~2× 假象(2026-09-24 连错三次 ✗)
                    _m["money_basis"] = "position"     # pnl_money 口径 = 仓位级
                    _m["lot_basis"] = "leg_last"       # lot / exit 口径 = 最后一条腿
                    _m["lot_total"] = round(float(_m.get("lot_total") or 0.0)
                                            + float(_t.get("lot") or 0.0), 4)
                    # 注: 完整性判定放在**合并结束后**统一做(此处 `legs` 尚在累加中 ⇒ 判不准 ✗
                    # ★ 仓位级 R 需与**资金自洽** ✗ 原实现取"最后一条腿的 R" ⇒ 盈利仓位显示 -1R ✗
                    # 基准稳健化: 记录里字段名不统一(target_risk / risk_amount / actual_risk ✗)
                    #   ⇒ 取任一 >0 者; 全缺则不动(宁可保留也不瞎算 ✓)
                    _tr = 0.0
                    for _k in ("target_risk", "risk_amount", "actual_risk"):
                        _v = float(_m.get(_k, 0.0) or 0.0)
                        if _v > 0:
                            _tr = _v
                            break
                    if _tr > 0:
                        _m["pnl_r"] = round(float(_m.get("pnl_money", 0.0)) / _tr, 3)
                    else:
                        # ★ 审计修复 (2026-09-24) — 本条是「R 序列整体失真」的根因:
                        #   腿/保本记录把 sl 覆盖到 entry(=保本) ⇒ |entry-sl|=0 ⇒ 风险基准为 0;
                        #   原实现此处**不动** ⇒ pnl_r 沿用腿记录的 0.0 ⇒ **赢单也记 0R** ✗
                        #   (实测 469 条记录中 283 条受此影响 ⇒ 报表 R/夏普列不可用)
                        #   现: 用**初始 SL** |entry - sl_initial| × 手数 × 隐含合约 反推基准 ✓
                        try:
                            _e = float(_m.get("entry") or 0.0)
                            _sl0 = float(_m.get("sl_initial") or 0.0)
                            _lot = float(_m.get("lot") or 0.0)
                            _cs_implied = float(_m.get("_implied_contract") or 0.0)
                            _derived = abs(_e - _sl0) * _lot * _cs_implied
                            if _derived > 0:
                                _m["pnl_r"] = round(float(_m.get("pnl_money", 0.0)) / _derived, 3)
                                _m["r_risk_derived"] = True
                            else:
                                _m["r_unavailable"] = True
                        except Exception:  # noqa: BLE001
                            _m["r_unavailable"] = True
                    _m["leg"] = _t.get("leg") or _m.get("leg")
                    _m["is_leg"] = False
                    _m["legs"] = int(_m.get("legs", 1)) + 1
            trades = list(_by.values())
            # ★ v0.36.0 腿明细完整性守卫(**合并结束后**统一判定) ──────────────────
            #   合并期间 `legs` 仍在累加 ⇒ 那时判会恒真(实测踩过 ✗); 此处以最终腿数判:
            #   leg_detail 只收「非首条」记录 ⇒ 期望条数 = legs - 1 ✓
            for _m in trades:
                if _m.get("money_basis") != "position":
                    continue
                _n_legs = int(_m.get("legs") or 0)
                _ld_n = len(_m.get("leg_detail") or [])
                # ★ v0.38.9: 残仓结算须入明细 ⇒ 使 `Σlegs_money == pnl_money` **可自洽复核** ✗
                #   真因: `leg_detail` 只收「腿记录」, 余仓的最终平仓是**非腿记录** ⇒ 不入明细
                #         ⇒ 实测 5 笔 `money=138.55` 而 `Σlegs=133.35`, 差 5.20 无处交代
                #         ⇒ 审计者只能看到"金额对不上", 无法判断是记账错还是余仓 ⇒ 必须显式列出 ✓
                _ld = _m.get("leg_detail") or []
                _ld_sum = sum(float(x.get("money") or 0.0) for x in _ld)
                _resid = round(float(_m.get("pnl_money") or 0.0) - _ld_sum, 4)
                if abs(_resid) > 0.005:
                    _ld.append({
                        "leg": "RESIDUAL",       # 余仓(最终平仓, 非分批腿 ✓)
                        "pct": round(1.0 - float(_m.get("partial_closed_pct") or 0.0), 4),
                        "price": _m.get("exit"), "time": _m.get("exit_time"),
                        "lot": round(float(_m.get("lot") or 0.0), 4), "money": _resid,
                    })
                    _m["leg_detail"] = _ld
                _ld_n = len(_ld)
                _m["leg_detail_complete"] = bool(_n_legs <= 1 or _ld_n >= _n_legs - 1)
                _m["leg_detail_sums_ok"] = bool(abs((_ld_sum + (0.0 if abs(_resid) <= 0.005 else _resid))
                                                   - float(_m.get("pnl_money") or 0.0)) <= 0.01)

                if not _m["leg_detail_complete"]:
                    logger.warning(
                        f"⚠️ [腿明细缺失] {_m.get('position_id')} 声明 {_n_legs} 腿但仅存 {_ld_n} 条明细 "
                        f"⇒ **腿级账目不可复核**(禁静默 ✗): lot_total={_m.get('lot_total')}")
            # ★ P0-A 时间戳自洽守卫 (2026-09-27) ────────────────────────────────
            #   实证: `entry_time` 落到**回测运行墙钟**(如 2026-09-27T22:51), 而行情窗到 09-25 ✗
            #   真因: 建单发生在 bar 循环**之外**(`_create_virtual_position` 由 zone→signal 链路调用,
            #         此时 `matcher._current_bar_time` 尚未被 `_process_bar` 赋值 ⇒ 为 None)
            #         ⇒ 回落 `signal.timestamp` = 生产 `datetime.now()` = 墙钟 ✗
            #   后果: 持仓时长 / 隔夜隔周 / 日内分布 **全部不可用** ⇒ 必须显式标记, 禁静默 ✓
            _susp_n = 0
            for _m in trades:
                _et = str(_m.get("entry_time") or "")
                _xt = str(_m.get("exit_time") or "")
                # 判据: 同一批次跑测的墙钟日 == 今天 ⇒ 可疑 (真实行情时间不可能落在跑测当天之后)
                _susp = bool(_et) and _et[:10] >= _xt[:10] and _et > _xt
                _m["entry_time_source"] = "wallclock_suspect" if _susp else "bar_time"
                if _susp:
                    _susp_n += 1
            if _susp_n:
                logger.warning(
                    f"⚠️ [时间戳口径] {_susp_n}/{len(trades)} 笔 `entry_time` 晚于 `exit_time` "
                    f"⇒ **时间维度指标不可用**(持仓时长/隔夜/日内分布), 已逐笔标 `entry_time_source"
                    f"=wallclock_suspect` ⇒ 报告须显示该口径 ✗ 禁静默")

        # ★ 审计修复 (2026-09-24) —— R 列不可用的**根因**，两层:
        #   ① 逐笔 `pnl_r` 由撮合按 exit 类型写死(如 SL ⇒ −1.0), 与资金口径无关
        #      ⇒ 实测「盈利 +$1.00 却记 −1R」(EURUSD 2 条) ⇒ **符号都反** ✗
        #   ② 腿合并后 分子 = 多腿金额**之和**, 分母 = 单仓**目标风险** ⇒ 量纲错配
        #      (实测合并记录 pnl/实际风险 ≈ 1.9 而报告 R = 0.883 ✗)
        #   现统一按**资金口径**重算 ⇒ R 与 $ 同源、可逐笔对账 ✓
        #   无法算(风险基准全缺) ⇒ r_unavailable 标记 + 计入 r_coverage(不静默填 0 ✓)
        _r_ok = _r_bad = 0
        _risk_under = 0
        _fill: list[float] = []
        for _t in trades:
            _risk = float(_t.get("actual_risk") or 0.0)
            _basis = "actual_risk"
            if _risk <= 0:
                _risk = float(_t.get("risk_amount") or 0.0) or float(_t.get("target_risk") or 0.0)
                _basis = "target_risk"
            if _risk > 0:
                _t["pnl_r"] = round(float(_t.get("pnl_money") or 0.0) / _risk, 3)
                _t["r_basis"] = _basis
                _r_ok += 1
            else:
                _t["pnl_r"] = 0.0
                _t["r_unavailable"] = True
                _r_bad += 1
            # 「风险被手数上限截断」显式化: 实际风险远低于目标 ⇒ 该笔的 $ 不可与其它笔同尺度比较
            _tr = float(_t.get("target_risk") or 0.0)
            if _tr > 0:
                _ratio = float(_t.get("actual_risk") or 0.0) / _tr
                _fill.append(_ratio)
                if _ratio < 0.5:
                    _t["risk_underfilled"] = True
                    _risk_under += 1
        _fill.sort()
        _fill_median = _fill[len(_fill) // 2] if _fill else 0.0
        closed = len(trades)
        wins = [t for t in trades if t["pnl_money"] > 0]
        losses = [t for t in trades if t["pnl_money"] < 0]
        gross_profit = sum(t["pnl_money"] for t in wins)
        gross_loss = abs(sum(t["pnl_money"] for t in losses))
        net = sum(t["pnl_money"] for t in trades)
        final_equity = self.initial_balance + net

        # ★ v0.36.0 账实相符守卫 ──────────────────────────────────────────────
        #   对**未合并**记录: `pnl_money` 必须 ≈ (exit−entry)×方向×lot×contract_value;
        #   不相等 ⇒ 极可能是字段混源(腿级价量 + 仓位级金额) ⇒ 响亮标记, 不静默 ✗
        #   (合并记录已显式标注 money_basis="position" ⇒ 本检验不适用于它们 ✓)
        _mismatch = 0
        for _t in trades:
            if _t.get("money_basis") == "position":
                continue
            _e = float(_t.get("entry") or 0.0)
            _x = float(_t.get("exit") or 0.0)
            _lot = float(_t.get("lot") or 0.0)
            _cv = float(_t.get("contract") or 0.0)
            if _e <= 0 or _x <= 0 or _lot <= 0 or _cv <= 0:
                continue
            _sgn = 1.0 if "BUY" in str(_t.get("action", "")).upper() else -1.0
            _exp = (_x - _e) * _sgn * _lot * _cv
            if abs(_exp - float(_t.get("pnl_money") or 0.0)) > max(0.05, abs(_exp) * 0.02):
                _mismatch += 1
                _t["money_mismatch"] = True
        if _mismatch:
            logger.warning(
                f"⚠️ [账实相符] {_mismatch}/{len(trades)} 笔: 记录金额 ≠ (价差×手数×合约折算) "
                f"⇒ 请核对是否字段混源(腿级价量 / 仓位级金额); 已逐笔标 money_mismatch ✓")

        # 权益曲线回撤 ($ / %)
        peak = self.initial_balance
        max_dd = 0.0
        max_dd_pct = 0.0
        for t in trades:
            eq = t["equity_after"]
            peak = max(peak, eq)
            dd = peak - eq
            if dd > max_dd:
                max_dd = dd
                max_dd_pct = (dd / peak * 100.0) if peak > 0 else 0.0

        # 最长连亏 (笔数与 $)
        streak = worst_streak = 0
        streak_sum = worst_streak_sum = 0.0
        for t in trades:
            if t["pnl_money"] < 0:
                streak += 1
                streak_sum += t["pnl_money"]
                if streak > worst_streak:
                    worst_streak, worst_streak_sum = streak, streak_sum
            else:
                streak, streak_sum = 0, 0.0

        per_symbol: Dict[str, Dict[str, Any]] = {}
        for t in trades:
            s = per_symbol.setdefault(t["symbol"], {"trades": 0, "wins": 0, "pnl": 0.0,
                                                     "lots": set(), "max_risk_pct": 0.0})
            s["trades"] += 1
            s["wins"] += 1 if t["pnl_money"] > 0 else 0
            s["pnl"] += t["pnl_money"]
            s["lots"].add(round(t["lot"], 2))
            s["max_risk_pct"] = max(s["max_risk_pct"], t["actual_risk_pct"])

        return {
            "initial_balance": self.initial_balance,
            "final_equity": final_equity,
            "net_pnl": net,
            "return_pct": (net / self.initial_balance * 100.0) if self.initial_balance else 0.0,
            "closed_trades": closed,
            "wins": len(wins), "losses": len(losses),
            "win_rate_pct": (len(wins) / closed * 100.0) if closed else 0.0,
            "gross_profit": gross_profit, "gross_loss": gross_loss,
            "profit_factor": (gross_profit / gross_loss) if gross_loss > 0 else float("inf"),
            "avg_win": (gross_profit / len(wins)) if wins else 0.0,
            "avg_loss": (gross_loss / len(losses)) if losses else 0.0,
            "expectancy": (net / closed) if closed else 0.0,
            "max_dd_money": max_dd, "max_dd_pct": max_dd_pct,
            "worst_losing_streak": worst_streak, "worst_streak_sum": worst_streak_sum,
            "max_actual_risk_pct": max((t["actual_risk_pct"] for t in trades), default=0.0),
            "risk_suspect_trades": sum(1 for t in trades if t.get("risk_suspect")),
            # ★ 审计修复 (2026-09-24): R 覆盖率 + 「风险被上限截断」显式台账
            #   (R 列已改为按资金口径重算 ⇒ 与 $ 列同源; 无法算者计入 unavailable ✓)
            "r_coverage": {"recomputed_from_money": _r_ok, "unavailable": _r_bad,
                           "total": closed},
            "risk_underfilled_trades": _risk_under,
            "risk_fill_ratio_median": round(_fill_median, 4),
            # ★ 审计修复 (2026-09-24): **券商手数层**统计(步长对齐/回退最小手/超限不下单)
            #   实盘同一条守卫见 risk/broker_lot_guard.py; 此处为回测侧同判定计数 ⇒ 必须可见 ✓
            "broker_lot_guard": dict(getattr(self, "_lot_guard", {})),
            # v0.23.7 路径遥测 (bar 内触达顺序): 冲突率 + 双界 R
            "path": {
                "mode": self.bar_path_mode,
                "conflicts": self.stats.path_conflicts,
                "conflict_pct": (self.stats.path_conflicts / closed * 100.0) if closed else 0.0,
                "resolved_sl_first": self.stats.resolved_sl_first,
                "resolved_tp_first": self.stats.resolved_tp_first,
                "single_touch": self.stats.single_touch_exits,
                "net_r_main": sum(t["pnl_r"] for t in trades),
                # 完全反序界: 冲突单取反序结果, 非冲突单保持主结果 ✓
                "net_r_alt_total": sum((t["pnl_r_alt"] if t.get("path_conflict") else t["pnl_r"])
                                       for t in trades),
            },
            "quote_conversion_note": ("非 USD 报价品种 (USDJPY/USDCAD 等) 的 P&L 与风险已按该对汇率"
                                      "折算回账户货币 USD; 交叉盘 (如 EURJPY) 用自身汇率近似"),
            "per_symbol": {k: {kk: (sorted(vv) if isinstance(vv, set) else vv) for kk, vv in v.items()}
                           for k, v in per_symbol.items()},
            "trades": trades,
        }

    # ── v0.30.28 (阶段5): 结论诚实性章节 —— 报告自带前提 ──────────────────────
    def validation_report(self, *, symbol: str | None = None, initial_balance: float | None = None,
                          num_sims: int = 2000) -> dict:
        """生成可迁移性/诚实性章节(偏差 + 蒙特卡洛 + 失真清单 + 样本判定)。"""
        from backtest.validation_report import build_validation_report

        # 成交可能挂在 self.trades 或自研驱动所用的 self.matcher.trades ⇒ 两级取用(实测二者并存)
        trades = list(getattr(self, "trades", None) or
                      getattr(getattr(self, "matcher", None), "trades", None) or [])
        spreads = [float(t.get("spread_pips_at_entry", 0.0) or 0.0) for t in trades
                   if t.get("spread_pips_at_entry")]
        return build_validation_report(
            trades,
            symbol=symbol or str(getattr(self, "symbol", "") or ""),
            initial_balance=float(initial_balance or getattr(self, "initial_balance", 10000.0) or 10000.0),
            avg_spread_pips=(sum(spreads) / len(spreads)) if spreads else 0.0,
            commission_rate=float(getattr(self, "commission_rate", 0.0) or 0.0),
            swap_enabled=bool(getattr(self, "swap_pips_per_day", {}) or {}),
            # ⚠️ 回测**固有**跳过的生产闸门(如实列出, 不粉饰):
            gates_skipped=("Tick 新鲜度闸门(回测 tick 无接收时间戳)", "账户保证金闸门(回测无账户视图)"),
            m1_bars=int(getattr(self, "m1_bars", 0) or 0),
            num_sims=num_sims,
        )

    def print_validation_report(self, **kw) -> dict:
        """打印诚实性章节并返回该章节(供 JSON 落盘复用, 不重复计算)。"""
        from backtest.validation_report import format_validation_report

        rep = self.validation_report(**kw)
        logger.info(format_validation_report(rep))
        return rep

    def print_money_report(self) -> None:
        """打印资金口径报告 (初始资金 → 期末权益)"""
        r = self.get_money_report()
        print("\n" + "=" * 68 + " 资金口径绩效 ($) " + "=" * 68)
        print(f"初始资金: ${r['initial_balance']:,.2f}  →  期末权益: ${r['final_equity']:,.2f}  "
              f"| 净盈亏: ${r['net_pnl']:+,.2f} ({r['return_pct']:+.2f}%)")
        print(f"已平仓: {r['closed_trades']} 笔 (盈 {r['wins']} / 亏 {r['losses']}, 胜率 {r['win_rate_pct']:.1f}%)  "
              f"| 盈亏比 PF: {r['profit_factor']:.2f}")
        print(f"平均盈利: ${r['avg_win']:+,.2f}  |  平均亏损: ${-r['avg_loss']:+,.2f}  "
              f"|  单笔期望: ${r['expectancy']:+,.2f}")
        print(f"最大回撤: ${r['max_dd_money']:,.2f} ({r['max_dd_pct']:.2f}%)  "
              f"|  最长连亏: {r['worst_losing_streak']} 笔 (${r['worst_streak_sum']:+,.2f})  "
              f"|  单笔最大实际风险: {r['max_actual_risk_pct']:.2f}% 权益")
        if r["per_symbol"]:
            print("\n按品种:")
            for sym, s in sorted(r["per_symbol"].items()):
                print(f"  {sym:7s} {s['trades']:3d} 笔  胜率 {s['wins'] / max(s['trades'], 1):5.1%}  "
                      f"净盈亏 ${s['pnl']:+9,.2f}  手数 {s['lots']}  单笔最大实际风险 {s['max_risk_pct']:.2f}%")
        print("口径: 动态手数反算 (risk×权益÷(SL×合约), min_lot 下限/fixed_lot 上限) | "
              "合成档位点差 | 无佣金·隔夜费·滑点 | 仅已平仓计入")
        p = r.get("path") or {}
        if p:
            print(f"路径遥测: 模式={p.get('mode')} | 同bar双触达冲突 {p.get('conflicts')} 笔 ({p.get('conflict_pct', 0):.1f}%) "
                  f"| 主界净R {p.get('net_r_main', 0):+.1f} vs 完全反序净R {p.get('net_r_alt_total', 0):+.1f} "
                  f"⇒ 几何结论的不确定带宽 {abs(p.get('net_r_alt_total', 0) - p.get('net_r_main', 0)):.1f}R")


class DualTrackBacktester:
    """
    双轨策略回测主引擎
    
    集成：
    - HTFLTFPipelineManager (POI 管理 + 状态机 + 信号生成)
    - VirtualOrderMatcher (虚拟撮合 + 风控拦截)
    - 性能报告生成
    """

    def __init__(self, config: Dict[str, Any], detector_15m: Any,
                 initial_balance: float = 1000.0, risk_pct: float | None = None,
                 min_lot: float | None = None, bar_path_mode: str = "conservative_sl_first",
                 profile_mode: bool = False,
                 spread_mult: float = 1.0, slip_pips: float = 0.0,
                 strict_costs: bool = True,
                 app_config: Any | None = None):
        self.spread_mult = float(spread_mult or 1.0)   # v0.32.12 成本压力(默认中性 ✓)
        self.slip_pips = float(slip_pips or 0.0)
        # ★ 审计修复 M2/M3 (2026-09-24): 严格成本模型开关(回测侧默认开 ✓)
        #   False ⇒ 复现修复前口径(仅用于 A/B 对照, 不得用于结论)
        self.strict_costs = bool(strict_costs)
        self.profile_mode = bool(profile_mode)   # v0.23.7 影子模式开关 (默认关 ⇒ 行为与旧版一致 ✓)
        self.config = config
        # ── v0.23.12: HTF 方向锁专项 A/B (生产同一实现接入 mock) ──────────────
        #   htf_lock_mode_override: None=用 config.yaml 的 htf_lock.mode; 否则强制 off/soft/hard
        #   htf_lock_blocked: 被锁信号明细 (供几何复现 / 样本扩增取证)
        self.htf_lock_mode_override: str | None = None
        self.htf_lock_blocked: list[dict] = []
        self.htf_lock_rejections: int = 0
        self.symbol: str = ""
        # ── v0.23.13: 挂单阶段 (pending) + TTL 实验支持 ──────────────────────
        #   原实现: 下发瞬间即按挂单价建仓 (不等触达、无 TTL) ⇒ ①成交量被系统性高估
        #   ②TTL 参数在回测中**恒无效应** (两臂必然逐位相同 ✗ 曾踩)。
        #   现状: pending_mode=True 时, 下发只登记挂单; 1m bar 上"限价被从正确一侧穿越"
        #   才成交, 超过该周期 TTL 未触达 ⇒ 过期注销 (与生产语义对齐) ✓
        self.pending_mode: bool = False
        # ★★ 2026-12-05（准确性 B）：**1m 驱动管线** ★★
        #   病灶：回测只按 15m bar 驱动管线 ⇒ 14 天约 1,344 次评估，而实盘 ~10s 一轮约 12 万次
        #     ⇒ 建单数 12 vs 实盘 151（差 12 倍）。价格在 15m 内穿越入场位时，回测"看不见"。
        #   修法：在 1m 循环里，用**同一批已收盘 15m bar** + **当前 1m 价**再驱动一次管线
        #     （与实盘"HTF bar 不变、价格在变"的驱动方式一致）。
        #   开关：0=关闭(旧行为)；N=每 N 分钟驱动一次（默认 1 = 每分钟）。
        try:
            self.drive_every_min: int = int(os.getenv("BT_DRIVE_EVERY_MIN", "0") or 0)
        except Exception:  # noqa: BLE001
            self.drive_every_min = 0
        self._bt_15m_slice = None      # 本轮已收盘 15m 切片（供 1m 驱动复用）
        # ★★ 2026-12-05（准确性 C2）：**预热期不交易** ★★
        #   实盘检测器预热 M15=17,280 根（detector.yaml preload_windows）；
        #   回测若只喂 2 周(1,344 根) ⇒ 原始区 2~7 个 vs 实盘 77~103 个 ⇒ 建单差 **12.6 倍**
        #   （历史窗口差 12.9 倍，两者吻合）。故支持传入更长历史做预热，预热期只喂检测器、不下单。
        self.trade_start = None
        self._suppress_orders = False
        self.pending_expiry_min: dict[str, int] = {}          # 实验覆盖 (空=用 constants)
        self.pending: list[dict] = []
        self.pending_stats: dict = {"created": 0, "filled": 0, "expired": 0, "rejected_at_dispatch": 0}
        self.zone_attempt_count: dict = {}                     # zone_id → 尝试次数 (重建率)
        self.max_concurrent_pending: int = 0
        self.detector_15m = detector_15m
        
        # 加载 YAML 配置
        # ⚠️ v0.46.15: 原实现**硬编码** "config.yaml" ⇒ 调用方传的 `--config`(A/B 臂配置)
        #   根本进不到本模块 ⇒ 两臂实际跑的是同一份配置 ⇒ **A/B 报告逐字节相同**(实测两臂
        #   net/trades 全等) ✗。现允许注入 (默认 None ⇒ 读 config.yaml ⇒ 零行为变更 ✓)。
        self.app_config = (app_config if app_config is not None
                           else SystemAppConfig.load_from_yaml("config.yaml"))
        self.dual_track_cfg = self.app_config.global_settings.dual_track_system
        
        # 初始化组件
        # v0.23.5 清理: 移除 LTFEntryTrigger 的构造与注入 —— 该触发器自 v0.9.x 起已废弃,
        # pipeline 收到后会打 [DEPRECATED] 告警并**直接忽略** (独立 Scalp 轨由 pipeline 内部
        # 的 refined_trigger.evaluate_1m_choch_independent 驱动) ⇒ 属死代码+误导性告警,
        # 回测结果会被误读为"Scalp 接线断裂"(实测 30d/90d 回测 ltf_scans=0)。
        # 注: Scalp 轨 0 信号的真实原因是 **config.yaml 的 scalp_strategy.enabled=false**
        #     (v0.7.60 用户裁决), 与本处接线无关 ✓
        # ── v0.30.26 (阶段4a 真影子引擎): 替换原 MagicMock(spec=ShadowEngine) ──────────
        # 原实现用一个 unittest.mock 替身顶替 ShadowEngine ⇒「影子单 → 桥接」这条**当前实盘成交的唯一来源**在回测里完全不被模拟 ✗,
        # 且 create_shadow_order 由替身恒返回 1 ⇒ 影子漏斗不可复现、四列审计字段无从校验。
        # 现改为生产同构装配(与 paper_engine.py:543-544 一字不差):
        #     VirtualOrderManager(db_path=<本次回测独立临时库>) + ShadowEngine(vom=vom)
        # ⇒ 回测内影子单**真实落库**(含 size_scale/htf_backed/d1_alignment/m5_alignment 四列),
        #   库文件保留供事后审计(worst-case 复核)。
        self.vom = None
        self.shadow_engine = None
        self.shadow_path_ok = False
        try:
            import tempfile as _tempfile

            from sd_trading_system.virtual_order_manager import VirtualOrderManager

            _dir = _tempfile.mkdtemp(prefix="bt_shadow_")
            self._shadow_db = f"{_dir}/shadow_orders.db"
            # ★ 2026-12-05：注入**回测 bar 时钟** ⇒ 影单 created_at 用历史时间（否则永不过期、
            #   一直占住同价去重位；实测 14 天只建 9 单 vs 实盘 151 单）。
            self.vom = VirtualOrderManager(
                db_path=self._shadow_db,
                clock=lambda: getattr(self, "_pending_now_ts", None))
            self.shadow_engine = ShadowEngine(vom=self.vom)
            logger.info("🌑 [真影子引擎] 已装配(生产同构): db=%s", self._shadow_db)


            self.shadow_path_ok = True
        except Exception as _e:  # noqa: BLE001
            # 响亮告警 —— 影子漏斗不可用时**绝不静默**(回测结论会失真)
            self.shadow_path_ok = False
            logger.error("❌ [真影子引擎] 装配失败 ⇒ 影子路径不可用(结论不可用于实盘迁移): %s", _e)

        # ── v0.30.23 (阶段1): 真 OrderRouter + 假券商 ─────────────────────────
        # 原实现 `self.router.dispatch = self._mock_dispatch` ⇒ **生产发单链整体旁路** ✗:
        #   EquityGuard / 动态手数 / enforce_min_lot / 暴露闸门 / 建单 / 影子 / 桥接 全不执行
        #   (闸门引用 6 vs 生产 45) ⇒ 出单率与手数不可比, 结论不可迁移。
        # 现改为: **dispatch 保持真实**(整条闸门链 + 建单真跑), 只把**执行侧(券商)**换成虚拟撮合,
        #   注入点与生产同构 (生产 paper_engine:579 `execution_callback=self._execute_router_callback`)。
        self._loop = asyncio.new_event_loop()
        self._pending_tasks: set = set()
        self._loop.set_task_factory(self._capture_task)
        self.router = OrderRouter(
            app_config=self.app_config,
            shadow_engine=self.shadow_engine,
            notifier=None,
            execution_callback=self._virtual_broker,
        )


        self.original_dispatch = self.router.dispatch
        # 薄包装(仍走真 dispatch): 仅 profile_mode 下变换信号几何, 其余原样转发
        self.router.dispatch = self._dispatch_with_profile

        # ── ★ 审计修复 (2026-09-24): 真桥接装配**必须排在建 router 之后** ──────────
        #   原实现把本段放在建 router **之前** ⇒ 其中 `router=self.router` 引用时该属性尚不存在
        #   ⇒ AttributeError 被 except 吞掉 ⇒ **真影子引擎 + 真桥接自引入起从未装配成功**
        #   (五品种实测: 每品种仅留一行 ERROR, "影子单→桥接"这条实盘成交唯一来源全程不模拟 ⇒
        #    v0.30.26/27 注释所声称的"生产同构"从未成立 ✗)
        #   现: VOM/ShadowEngine 仍在前(router 构造需 shadow_engine), 本段后移 ✓
        if self.shadow_engine is not None:
            try:
                from sd_trading_system.risk.equity_curve_guard import EquityCurveGuard as _ECG
                from backtest.shadow_bridge_host import ShadowBridgeHost, VirtualBrokerMCP

                self.bridge_mcp = VirtualBrokerMCP(send_cb=self._bridge_send)
                self.bridge_positions: dict = {}          # 生产 current_positions 形状(ticket -> dict)
                self.bridge_host = ShadowBridgeHost(
                    shadow_engine=self.shadow_engine,
                    router=self.router,
                    config=self.config,                   # 必须是有 .magic 的引擎级配置(非轨道子配置)
                    equity_guard=getattr(self.router, "equity_guard", None) or _ECG(),
                    mcp=self.bridge_mcp,
                    current_positions=self.bridge_positions,
                )
                logger.info("🌉 [真桥接] 宿主已装配(生产 ShadowExecutionMixin + 假券商) | 桥接委托计数从 0 起")
            except Exception as _e:  # noqa: BLE001
                self.shadow_path_ok = False
                logger.error("❌ [真桥接] 装配失败 ⇒ 桥接成交不可复现(结论不可用于实盘迁移): %s", _e)
        self.matcher = VirtualOrderMatcher(self.dual_track_cfg.model_dump(),
                                           initial_balance=initial_balance, risk_pct=risk_pct,
                                           min_lot=min_lot, bar_path_mode=bar_path_mode)
        # ★ v0.38.10 (P0-A 源头): 把回测时钟注入 matcher ✗
        #   建单路径含**异步后台任务** ⇒ 主循环设的 `_current_bar_time` 对它不可见(实测恒 None ✗)
        #   ⇒ 由 harness 提供"当前 bar 时间"锚(每根 1m bar 更新) ⇒ 建单时间与行情严格一致 ✓
        #   生产零影响: 仅回测 harness 侧注入 ✓
        self.matcher._clock_provider = lambda: getattr(self, "_pending_now_ts", None)
        # v0.30.23 阶段1: dispatch 结局漏斗(供"真闸门链 vs 旧旁路"对照)
        # ⚠️ 计数与分档必须分开存 —— 曾把 "rejected" 同时当计数器与嵌套字典 ⇒ TypeError(实测)
        self._dispatch_stats: dict = {"outcomes": {}, "by_gate": {}}
        # ── v0.30.26 (阶段3 成本同源): 接入生产执行模型 ────────────────────────
        # 点差/滑点一律由 backtest/execution_model.ExecutionModel 给出(与实盘 CostGuard 同源,
        # 禁止第二份物理引擎 ✗); 取不到时**响亮告警**并回落旧口径(declared spread)。
        self.exec_model = None
        try:
            from backtest.execution_model import ExecutionModel

            self.exec_model = (ExecutionModel(self.app_config, strict_costs=self.strict_costs)
                               if self.app_config is not None else None)
        except Exception as _e:  # noqa: BLE001
            logger.error("❌ [成本同源] ExecutionModel 构造失败 ⇒ 回落旧点差口径: %s", _e)
        _cg = None
        try:
            _cg = self.app_config.global_settings.cost_guard if self.app_config is not None else None
        except Exception:  # noqa: BLE001
            _cg = None
        # 佣金费率/隔夜利息: 生产未建模 ⇒ 默认 0 表示与生产**行为一致**(零行为变更 ✓)
        self.commission_rate: float = float(getattr(_cg, "commission_rate", 0.0) or 0.0)
        self.swap_pips_per_day: dict = dict(getattr(_cg, "swap_pips_per_day_by_symbol", None) or {})
        logger.info(
            "💰 [成本同源] 执行模型=%s | 佣金费率=%.6f | 隔夜品种数=%d "
            "(默认 0 = 与生产行为一致; 生产链路亦未建模 swap)",
            "已接入" if self.exec_model is not None else "缺失(回落 declared spread)",
            self.commission_rate, len(self.swap_pips_per_day))
        
        # 创建 HTF/LTF 管道
        self.pipeline = HTFLTFPipelineManager(
            htf_detector=detector_15m,
            order_router=self.router,
            config=self.dual_track_cfg,
        )

        # ══════════════════════════════════════════════════════════════════════
        # ★ 2026-11-01 (R1/S3): **OrderSink 取代猴子补丁**
        #   旧做法: `vom.create_shadow_order = ...`（改实例属性）——三次尝试均未生效,
        #   失败还完全静默。新做法: 生产侧 `ShadowEngine.on_order_created` 可选回调
        #   (默认 None ⇒ 零行为变更), 回测挂一个 sink 订阅 ⇒ 直通单与 dispatch 单同账。
        #   回退: BACKTEST_ORDER_ROUTE=off ⇒ 不装配, 回到旧行为。
        # ══════════════════════════════════════════════════════════════════════
        try:
            from backtest.backtest_order_sink import (
                BacktestOrderSink, route_mode as _route_mode,
            )
            _rm = _route_mode()
            if _rm != "off":
                self.order_sink = BacktestOrderSink(matcher=self.matcher,
                                                    queue=self.pending, mode=_rm)
                # ★ 2026-11-01: 必须挂到**管道实际使用**的 ShadowEngine 上。
                #   实测 router.shadow_engine 与 self.shadow_engine 是**不同对象**
                #   (id 不同), 只挂后者 ⇒ 回调永不触发。两个都挂, 幂等。
                _engines = {id(x): x for x in (self.shadow_engine,
                                               getattr(self.router, "shadow_engine", None))
                            if x is not None}
                for _se in _engines.values():
                    _se.on_order_created = self.order_sink.on_order_created
                logger.info("🔗 [OrderSink] 已挂载 %d 个 ShadowEngine 实例", len(_engines))
                logger.info("🔗 [OrderSink] 已装配 route=%s ⇒ 直通单进统一账本", _rm)
            else:
                self.order_sink = None
                logger.warning("⚠️ [OrderSink] BACKTEST_ORDER_ROUTE=off ⇒ 不装配(旧行为)")
        except Exception as _e_w:  # noqa: BLE001
            self.order_sink = None
            logger.error("❌ [OrderSink] 装配失败(回测将少计直通单): %r", _e_w, exc_info=True)
        
        # 状态
        self.current_bar_idx = 0
        self.symbol = config.get("symbol", "EURUSD")
        
    # ══════════════════════════════════════════════════════════════════════════
    # v0.30.23 阶段1: 真 dispatch + 假券商(virtual broker)
    # ══════════════════════════════════════════════════════════════════════════
    def _capture_task(self, loop, coro, **kwargs):
        """捕获 router 内 asyncio.create_task 调度的执行回调 ⇒ 便于**按序排空**(成交时点确定)。

        ⚠️ 必须**直接构造 Task** —— 用 `asyncio.ensure_future` 会回调本 factory ⇒
        无限递归(create_task → factory → ensure_future → create_task ✗, 实测首 bar 即炸)。
        """
        task = asyncio.tasks.Task(coro, loop=loop, **kwargs)
        task.add_done_callback(self._pending_tasks.discard)
        self._pending_tasks.add(task)
        return task

    def _run_with_loop(self, fn, *args, **kwargs):
        """在"有运行中 event loop"的上下文里调用同步 fn —— router.dispatch 内部用
        asyncio.create_task 调度执行回调, 没有 running loop 时会退化为"仅记录"(no_event_loop)✗。
        调用后**立即排空**已调度的回调 ⇒ 挂单/成交发生在本 bar, 而非漂到后续 bar。"""
        async def _wrap():
            # ★★ 2026-12-06 修复（#37 实证）：`fn` 可能是**协程函数**（如
            #   `ShadowBridgeHost.drive_once` 是 `async def`）⇒ 直接 `return fn(...)`
            #   得到的是**未 await 的协程** ⇒ 桥接**从未真正执行**（日志里 27,067 条
            #   "coroutine was never awaited"），限价单永远等不到成交（1 周 104 单 → 2 成交）。
            #   修法：结果是 awaitable 就 await 它。
            _r = fn(*args, **kwargs)
            if inspect.isawaitable(_r):
                _r = await _r
            return _r
        out = self._loop.run_until_complete(_wrap())
        self._drain_tasks()
        return out

    def _drain_tasks(self) -> None:
        while self._pending_tasks:
            pend = list(self._pending_tasks)
            self._pending_tasks.clear()
            self._loop.run_until_complete(asyncio.gather(*pend, return_exceptions=True))

    def _bridge_send(self, payload: dict) -> float:
        """把**桥接委托**(绝对价格形状)翻译成 A 栈撮合载荷(点数形状)并成交。

        只做**数据形状适配**(绝对价→pips), 不含任何桥接决策 ⇒ 桥接判定仍 100% 走生产代码。
        """
        symbol = str(payload.get("symbol") or "").upper()
        pip = float(payload.get("_pip") or self.pip_size or 0.0) or self.pip_size
        entry = float(payload.get("price") or 0.0)
        sl = float(payload.get("sl") or 0.0)
        tp = float(payload.get("tp") or 0.0)
        sig = SimpleNamespace(
            symbol=symbol,
            action=str(payload.get("order_type") or "BUY").upper(),
            entry_price=entry,
            sl_price=sl,
            tp_price=tp,
            sl_pips=abs(entry - sl) / pip if pip else 0.0,
            tp_pips=abs(tp - entry) / pip if pip else 0.0,
            size_scale=1.0,
            stake=1.0,
            htf_zone_id=str(payload.get("comment") or ""),
            trigger_type="BRIDGE",
            strategy_type="BRIDGE",
            reason="shadow_bridge",
        )
        tick = {"bid": entry, "ask": entry, "spread_pips": 0.0, "pip_size": pip}
        self.matcher.try_dispatch_signal(sig, tick, getattr(self, "_current_bar_idx", 0))
        logger.info("🌉 [桥接成交] %s %s vol=%s @ %.5f (SL %.5f / TP %.5f)",
                    symbol, sig.action, payload.get("volume"), entry, sl, tp)
        return entry

    def drive_bridge(self, current_tick: dict | None = None) -> dict:
        """每 bar 驱动一次桥接(生产口径: get_pending_bridge_orders → _execute_shadow_order)。"""
        host = getattr(self, "bridge_host", None)
        if host is None:
            return {}
        # ★ 审计修复 (2026-09-24): 原写 `host.drive_once(...)` ⇒ 传入的是**协程对象**,
        #   而 _run_with_loop 内部会 `fn(*args)` 去"调用"它 ⇒
        #   `TypeError: 'coroutine' object is not callable` + "was never awaited" ✗
        #   (该 bug 一直被「真桥接从未装配成功」掩盖: 装配一修好, 首个 bar 即崩)
        #   正解: 传**可调用对象**, 由 _run_with_loop 在运行中的 loop 里 await ✓
        return self._run_with_loop(host.drive_once, current_tick=current_tick)

    # 点差合成的 ATR 基准周期(必须与品种配置 baseline_atr_tf 一致; EURUSD=M15)
    # v0.32.2: 见 _apply_live_spread 注释 —— 拿撮合帧自身 ATR 会被硬断言拒绝。
    BASELINE_ATR_TF = "M15"

    def _apply_live_spread(self, tick: dict, symbol: str, row, atr_tf: str,
                          baseline_row=None) -> None:
        """点差合成外壳：调用内部实现后**统一施加成本系数** `spread_mult`。

        ★★ 2026-12-05 修复（成本压力测试曾是假参数）★★
          病灶：`self.spread_mult` 只被赋值、从未被读取 ⇒
            `cost_1x/2x/3x` 三档报告的 **MD5 完全相同**（5 品种 × 3 档全同，实证）。
          修法：在**所有分支的出口**统一乘系数（内部实现在多种情况下会提前 return，
            只改某一个分支不够 —— 实测第一版挂在 tick 生成处仍被 `p["spread_pips"]` 覆盖）。
        """
        self._apply_live_spread_inner(tick, symbol, row, atr_tf, baseline_row)
        _spm = float(getattr(self, "spread_mult", 1.0) or 1.0)
        if _spm != 1.0:
            try:
                tick["spread_pips"] = float(tick.get("spread_pips") or 0.0) * _spm
            except (TypeError, ValueError):
                pass

    def _apply_live_spread_inner(self, tick: dict, symbol: str, row, atr_tf: str,
                                baseline_row=None) -> None:
        """v0.30.26 (阶段3 成本同源): 点差改由**生产执行模型**合成(与实盘 CostGuard 同一模型/参数)。

        铁律(取自 backtest/execution_model 的设计): 点差不由数据臆造、也不在回测里另写一套，
        而是 base_spread × (1 + (ATR/baseline)^power) 并由本函数**留痕**(source/base_spread)。
        取不到 ⇒ 响亮 ERROR 并回落 declared 口径(绝静默)。
        """
        self._spread_source = "declared"
        self._base_spread = float(tick.get("spread_pips") or 0.0)
        if self.exec_model is None:
            return
        try:
            # v0.32.2 (成本同源修复): 点差合成必须用**基准周期**(symbol 的 baseline_atr_tf,
            # EURUSD=M15)的 ATR 与**该周期的标签**; 若拿 M1 撮合帧自身 ATR 去合成, 会触发
            # execution_model 的跨周期硬断言("点差合成的 ATR 周期错配: 撮合 M1 vs 基准 M15")
            # ⇒ 回落 declared 口径(实测: 一个月回测全程 17 次) ✗。该断言本身**正确**,
            # 故此处不绕过断言, 而是喂入正确的基准 ATR ✓。
            # 注意: baseline_row 是 pandas Series ⇒ 绝不能对它用 `or`(truth value ambiguous ✗)
            # v0.32.2: baseline_row 未给时 ⇒ **用 row 本身**(M15 那一路 row 就是基准周期行 ✓);
            # 仅当两处都取不到才判定"基准 ATR 不可得"。
            _baseline_atr = 0.0
            _src_row = baseline_row if baseline_row is not None else row
            if _src_row is not None:
                try:
                    _v = float(_src_row.get("atr"))
                    # NaN 安全: nan > 0 为 False ⇒ 若不做此判定会被静默当成"取不到"
                    if _v == _v and _v > 0:
                        _baseline_atr = _v
                except (TypeError, ValueError, KeyError):
                    _baseline_atr = 0.0
            if _baseline_atr <= 0:
                # 基准周期 ATR 不可得 ⇒ **不合成**(绝不用错周期标签去撞硬断言) ⇒ 保持 declared
                if not getattr(self, "_baseline_atr_warned", False):
                    self._baseline_atr_warned = True
                    logger.warning("[成本同源] %s 基准周期(%s) ATR 不可得 ⇒ 点差保持 declared 口径"
                                   "(仅告警一次; 若持续出现说明喂入的基准行缺 atr)", symbol,
                                   self.BASELINE_ATR_TF)
                return
            if _baseline_atr > 0:
                _atr, _atr_tf = _baseline_atr, self.BASELINE_ATR_TF
            else:
                _atr, _atr_tf = float(row.get("atr") or 0.0), atr_tf
            if _atr <= 0:
                return
            q = self.exec_model.spread(symbol, atr=_atr, atr_tf=_atr_tf)
            tick["spread_pips"] = float(q.spread_pips)
            self._spread_source = "synthesized"
            self._base_spread = float(q.base_spread_pips)
        except Exception as e:  # noqa: BLE001
            logger.error("❌ [成本同源] %s %s 点差合成失败 ⇒ 回落 declared: %s", symbol, atr_tf, e)

    def _dispatch_with_profile(self, signal, current_tick, htf_bias=None):
        """薄包装: profile_mode 下变换信号几何 ⇒ 仍走**真实** dispatch(全闸门链)。
        同时记录 dispatch 结局(供漏斗对照), 替代原 mock 里的手工计数。"""
        if self.profile_mode:
            signal = apply_profile_geometry(signal, current_tick)
        outcome = self.original_dispatch(signal, current_tick, htf_bias=htf_bias)
        st = str(getattr(outcome, "status", "?") or "?")
        _oc = self._dispatch_stats.setdefault("outcomes", {})
        _oc[st] = _oc.get(st, 0) + 1
        # v0.30.24: HTF 锁遥测**改接**到真 dispatch 的结局(原 mock 里 append ⇒ 删除 mock 后成死字段 ✗)
        if st == "rejected" and str(getattr(outcome, "gate", "")) == "htf_lock":
            self.htf_lock_rejections += 1
            _dec = getattr(self.router, "_last_htf_lock", None) or {}
            self.htf_lock_blocked.append({
                "symbol": str(getattr(signal, "symbol", "") or self.symbol),
                "zone_id": getattr(signal, "htf_zone_id", None),
                "action": str(getattr(getattr(signal, "action", None), "value", "")),
                "htf_bias": htf_bias,
                "bar_time": str(getattr(self, "_current_bar_time", "")),
                "detail": _dec.get("detail") or current_tick.get("htf_bias_detail"),
            })
        if st == "rejected":
            _g = str(getattr(outcome, "gate", "") or "unknown")
            _rg = self._dispatch_stats.setdefault("by_gate", {})
            _rg[_g] = _rg.get(_g, 0) + 1
        return outcome

    async def _virtual_broker(self, symbol: str, payload: dict) -> None:
        if self._suppress_orders:      # 预热期：只建区不下单
            return
        """**假券商**: 真 router 已跑完全部闸门并建单 ⇒ 这里只做"执行"。
        与生产 `engine/components/shadow_mixin._execute_router_callback` 同构(同一 payload 形状),
        差异仅: 生产提交券商, 此处提交虚拟撮合器。"""
        signal = self._rebuild_signal(symbol, payload)
        if signal is None:
            return
        tick = dict(getattr(self, "_last_tick", {}) or {})
        tick.setdefault("pip_size", self.pip_size)
        tick.setdefault("spread_pips", self.spread_pips or 0.0)
        if self.pending_mode:
            self._register_pending(signal, tick)
        else:
            _ok = self.matcher.try_dispatch_signal(signal, tick, self.current_bar_idx)
            # ★★ 2026-12-05 修复（准确性 H-2）：**成交必须回写影单行** ★★
            #   病灶：回测有**两套账本** —— 影单表(去重/暴露闸门读它) 与 SimulatedPosition(算 PnL)。
            #     成交只写后者 ⇒ 影单行永远 PENDING ⇒ 直到 TTL 才 EXPIRED
            #     ⇒ 与实盘"成交即 EXECUTED/BROKED"语义不一致（实测 12 张单 fill_price 全 None）。
            #   修法：虚拟撮合成交后，把对应 PENDING 影单置 EXECUTED 并写 fill_price/fill_time，
            #     使闸门看到的"活跃单"与真实持仓一致。
            if _ok:
                try:
                    self._mark_shadow_filled(signal, tick)
                except Exception as _e_ms:  # noqa: BLE001 — 回写失败不得中断回测
                    logger.warning("⚠️ [回测·影单回写] 失败: %r", _e_ms)

    def _rebuild_signal(self, symbol: str, payload: dict):
        """由 router 的 execution_payload 重建 TradeSignal(与生产接收同一载荷)。"""
        try:
            _act = payload.get("action")
            action = _act if isinstance(_act, OrderAction) else OrderAction[str(_act)]
            _st = str(payload.get("strategy_type") or "")
            strategy = getattr(StrategyType, _st, StrategyType.SWING_15M)
            return TradeSignal(
                symbol=symbol,
                action=action,
                strategy_type=strategy,
                # ⚠️ 生产 execution_payload 的字段名 = price/sl/tp/comment/risk_pct
                # (实测重建失败 3 次: 漏 risk_pct/reason 必填 ⇒ TypeError; 且 entry 取到 0)
                entry_price=float(payload.get("entry_price") or payload.get("target_price")
                                  or payload.get("price") or 0.0),
                sl_price=float(payload.get("sl_price") or payload.get("sl") or 0.0),
                tp_price=float(payload.get("tp_price") or payload.get("tp") or 0.0),
                risk_pct=float(payload.get("risk_pct") or 0.01),
                reason=str(payload.get("reason") or payload.get("comment") or "backtest"),
                volume=float(payload.get("volume") or 0.0),
                htf_zone_id=str(payload.get("htf_zone_id") or payload.get("zone_id") or ""),
                trigger_type=str(payload.get("trigger_type") or "CHOCH"),
                magic_number=payload.get("magic_number") or payload.get("magic"),
            )
        except Exception as e:  # noqa: BLE001 —— 载荷映射失败必须响亮
            logger.error("❌ [假券商] payload→信号 重建失败 ⇒ 本单不执行: %s (keys=%s)", e, sorted(payload))
            return None

    def _ttl_minutes_for(self, tf: str) -> int:
        """该周期挂单存活期 (分钟): 实验覆盖优先, 否则读生产权威表。"""
        if tf in self.pending_expiry_min:
            return int(self.pending_expiry_min[tf])
        try:
            from sd_trading_system.config.constants import pending_expiry_limits
            return int(pending_expiry_limits(tf)[0])
        except Exception:  # noqa: BLE001
            return 90

    def _register_pending(self, signal: TradeSignal, current_tick: Dict[str, float]) -> bool:
        """登记挂单 (不建仓) —— 等价格触达。"""
        zid = str(getattr(signal, "htf_zone_id", "") or "")
        tf = (zid.split("_")[0].upper() if zid else "M15")
        self.zone_attempt_count[zid] = self.zone_attempt_count.get(zid, 0) + 1
        self.pending.append({
            "signal": signal, "zone_id": zid, "tf": tf,
            # ⚠️ `_current_bar_time` 属于 **matcher** (harness 自身没有该属性 ✗); 首根 1m 前为 None
            #    ⇒ 回退到 harness 自己在 15m/1m 循环里维护的 `_pending_now_ts`
            "created": getattr(self.matcher, "_current_bar_time", None) or getattr(self, "_pending_now_ts", None),
            "ttl": self._ttl_minutes_for(tf),
            "spread_pips": current_tick.get("spread_pips"),
        })
        self.pending_stats["created"] += 1
        self.max_concurrent_pending = max(self.max_concurrent_pending, len(self.pending))
        return True

    def _queue_direct_pending(self, order: dict) -> None:
        """把直通影单登记为**待撮合挂单**（限价语义，由 `_process_pending` 统一处理）。

        2026-11-01: 直通路径只写 VOM、不经过 router.dispatch ⇒ matcher 永远看不到这些单
        ⇒ 报告 0 trades。本方法把它们并入同一挂单队列。
        单字段映射直接取影单自身算好的 entry/SL/TP（不重算 ⇒ 与影单口径一致）。
        """
        from enum import Enum
        from types import SimpleNamespace

        class _Act(str, Enum):
            BUY = "BUY"
            SELL = "SELL"

        _act = str(order.get("action") or "").upper()
        try:
            _entry = float(order.get("entry_price") or 0.0)
            _sl = float(order.get("sl_price") or 0.0)
            _tp = float(order.get("tp_price") or 0.0)
        except (TypeError, ValueError):
            logger.error("❌ [直通挂单入队] 价格非法 ⇒ 跳过: %r", order.get("zone_id"))
            return
        if _entry <= 0:
            logger.error("❌ [直通挂单入队] entry<=0 ⇒ 跳过: %r", order.get("zone_id"))
            return
        _sig = SimpleNamespace(
            symbol=str(order.get("symbol") or ""),
            action=(_Act.BUY if _act.startswith("BUY") else _Act.SELL),
            entry_price=_entry,
            sl_price=_sl,
            tp_price=_tp,
            zone_id=str(order.get("zone_id") or ""),
            volume=float(order.get("volume") or 0.0),
        )
        # ★★ 2026-12-05 修复（回测与实盘严重不一致：同期 9 单 vs 实盘 151 单）★★
        #   病灶：`created` 缺省用 **`pd.Timestamp.now()`（真实运行时刻）**，
        #     而回测 bar 时间是 2026-11 —— 于是 `age = bar_now - created` **恒为负**
        #     ⇒ 挂单**永不过期** ⇒ 一直占着"同价邻域"去重位 ⇒ 后续建单被 549 次
        #     `同价邻域(<=0.5×ATR) 已有活跃单` 挡掉 ⇒ 14 天只出 9 张单（实盘 151 张）。
        #   修法：① created 取**回测当前 bar 时间**（bar 时钟优先，绝不用真实 now）；
        #         ② TTL 用**生产权威表**（原来硬编码 1440 分钟 = 24h，实盘 M15 仅 90 分钟 ✗）。
        _zid = str(order.get("zone_id") or "")
        _tf = (_zid.split("_")[0].upper() if _zid else "M15")
        _created = (order.get("created_at")
                    or getattr(self, "_pending_now_ts", None)
                    or getattr(self.matcher, "_current_bar_time", None))
        if _created is None:
            _created = pd.Timestamp.now(tz="UTC")      # 极端兜底（无 bar 时钟可用时）
        self.pending.append({
            "signal": _sig,
            "created": pd.Timestamp(_created),
            "ttl": float(self._ttl_minutes_for(_tf)),
            "spread_pips": float(order.get("entry_spread_pips") or 0.0),
        })
        self.pending_stats["created"] += 1
        self.max_concurrent_pending = max(getattr(self, "max_concurrent_pending", 0), len(self.pending))

    def _mark_shadow_filled(self, signal: Any, tick: Dict[str, float]) -> bool:
        """把与本次成交对应的 **PENDING 影单** 置 EXECUTED 并写成交价/时间。

        匹配口径：同 symbol + zone_id 前缀相同（影单带 `-LEG1/-LEG2` 后缀）+ 手数最接近；
        找不到 ⇒ 返回 False（不臆造，绝不影响 PnL 口径）。
        """
        if self.vom is None:
            return False
        _sym = str(getattr(signal, "symbol", "") or "").upper()
        _zid = str(getattr(signal, "htf_zone_id", "") or "")
        _vol = float(getattr(signal, "volume", 0.0) or 0.0)
        try:
            rows = self.vom.get_all_active_orders() or []
        except Exception:  # noqa: BLE001
            return False
        best, best_d = None, 1e9
        for so in rows:
            if str(so.get("status") or "").upper() != "PENDING":
                continue
            if str(so.get("symbol") or "").upper() != _sym:
                continue
            _sz = str(so.get("zone_id") or "")
            if _zid and not (_sz.startswith(_zid[:28]) or _zid.startswith(_sz[:28])):
                continue
            _d = abs(float(so.get("volume") or 0.0) - _vol)
            if _d < best_d:
                best, best_d = so, _d
        if best is None:
            return False
        _px = float(tick.get("bid") or tick.get("ask") or 0.0)
        _now = getattr(self, "_pending_now_ts", None)
        if _now is None:
            _now = pd.Timestamp.now(tz="UTC")
        self.vom.update_position(best["id"], {
            "status": "EXECUTED",
            "fill_price": _px,
            "fill_time": pd.Timestamp(_now).isoformat(),
        })
        return True

    def _wake_pending_shadow_orders(self, row_1m: Any, now_ts: Any) -> int:
        """把**价格已触达**的 PENDING 影单置 EXECUTED（实盘由引擎的唤醒逻辑完成）。

        ★★ 2026-12-06 修复（#37 实证）：**这是成交链最后一环** ★★
          回测里影单由 pipeline 直接落库为 PENDING，但**没有任何代码在价格触达时把它置 EXECUTED**
          ⇒ 桥接宿主 `get_pending_bridge_orders()`（只取 EXECUTED）永远取不到单
          ⇒ 1 周建单 104 张、成交 **2** 笔（且那 2 笔来自 router 的另一条路径）。
          实盘这一步在 `engine/components/shadow_mixin` 的唤醒逻辑里；回测必须同构补上。
        """
        if self.vom is None:
            return 0
        try:
            hi, lo = float(row_1m["high"]), float(row_1m["low"])
        except Exception:  # noqa: BLE001
            return 0
        n = 0
        try:
            rows = self.vom.get_all_active_orders() or []
        except Exception:  # noqa: BLE001
            return 0
        for so in rows:
            try:
                if str(so.get("status") or "").upper() != "PENDING":
                    continue
                _act = str(so.get("action") or "").upper()
                _entry = float(so.get("entry_price") or so.get("target_price") or 0.0)
                if _entry <= 0:
                    continue
                _is_buy = "BUY" in _act
                _touched = (lo <= _entry <= hi) if _is_buy else (lo <= _entry <= hi)
                if not _touched:
                    continue
                self.vom.update_position(so["id"], {
                    "status": "EXECUTED",
                    "fill_price": _entry,
                    "fill_time": pd.Timestamp(now_ts).isoformat(),
                })
                n += 1
            except Exception:  # noqa: BLE001 — 单条异常不得中断扫描
                continue
        return n

    def _expire_stale_shadow_orders(self, now_ts: Any) -> int:
        """把**超过静态 TTL** 的 PENDING 影单置 EXPIRED —— 与实盘 `paper_engine` 的
        `[Shadow Distant]` 扫描同义（本函数只做静态 TTL 部分，距离/TP 自适应在实盘另算）。

        ★★ 2026-12-05 修复（回测与实盘严重不一致：同期 9 单 vs 实盘 151 单）★★
          病灶：回测复用 pipeline/router/shadow_engine，但**没有**实盘那条"挂单超时撤单"扫描
            ⇒ 影单永远停在 PENDING ⇒ 一直占住「同价邻域(<=0.5×ATR)」与「zone_id 已在活跃单」
            两个去重位 ⇒ 后续建单被连续挡掉（实测 549 次同价跳过 / 126 次区间已占用）。
          本修复让回测的**挂单生命周期**与实盘一致。
        """
        try:
            if self.vom is None or now_ts is None:
                return 0
            from sd_trading_system.config.constants import pending_expiry_limits  # noqa: PLC0415
            # ★ VOM 的权威出口是 `get_all_active_orders()`（不是 `get_active_orders`）。
            #   首版用 hasattr 兜底 ⇒ 方法不存在 ⇒ 返回空 ⇒ 扫描恒 0（实测 0 次撤单）。
            rows = (self.vom.get_all_active_orders() if hasattr(self.vom, "get_all_active_orders")
                    else (self.vom.get_orders_by_status(["PENDING"])
                          if hasattr(self.vom, "get_orders_by_status") else []))
            n = 0
            for so in rows or []:
                try:
                    if str(so.get("status") or "").upper() != "PENDING":
                        continue
                    zid = str(so.get("zone_id") or "")
                    tf = zid.split("_")[0].upper() if zid else "M15"
                    try:
                        ttl = float(pending_expiry_limits(tf)[0])
                    except Exception:  # noqa: BLE001
                        ttl = 90.0
                    created = so.get("created_at")
                    if created is None:
                        continue
                    age_min = (pd.Timestamp(now_ts) - pd.Timestamp(created)).total_seconds() / 60.0
                    if age_min >= ttl:
                        self.vom.update_position(so["id"], {
                            "status": "EXPIRED",
                            "reason": f"回测静态TTL={ttl:.0f}min (龄={age_min:.0f}min)"})
                        n += 1
                except Exception:  # noqa: BLE001 — 单条异常不得中断扫描
                    continue
            return n
        except Exception:  # noqa: BLE001 — 过期扫描失败不得中断回测
            return 0

    def _process_pending(self, row_1m: Any, idx_1m: int, current_tick: Dict[str, float]) -> None:
        """1m bar 上处理挂单: 触达成交 / 超 TTL 注销。

        触达判据 (与生产 LIMIT 语义一致): SELL 限价在现价上方 ⇒ 本 bar high 上穿限价;
        BUY 限价在现价下方 ⇒ 本 bar low 下穿限价。**并剔除"限价已在错误一侧"的伪触达**
        (价格跳空越过限价 ⇒ 真实交易所不会以该限价成交)。
        """
        if not self.pending:
            return
        hi, lo, op = float(row_1m["high"]), float(row_1m["low"]), float(row_1m["open"])
        now = pd.Timestamp(row_1m["time"])
        keep: list[dict] = []
        for p in self.pending:
            sig = p["signal"]
            entry = float(sig.entry_price)
            is_buy = "BUY" in str(sig.action.value).upper()
            # ★★ 2026-12-05 修复（BUY 早成交 + 入场不付点差）★★
            #   OHLC 是 **bid** 序列。BUY_LIMIT 挂在 entry（ask 侧）⇒ 必须等
            #   bid 跌到 `entry - spread` 才成交；原实现用 `lo <= entry` 直接判死，
            #   ⇒ BUY 比真实市场**提前一个点差**成交，且入场点差成本=0（多头系统性优待）。
            #   SELL_LIMIT 本来就挂在 bid 侧 ⇒ `hi >= entry` 正确、不改。
            _sp_px = float(p.get("spread_pips") or 0.0) * float(getattr(self, "pip_size", 0.0) or 0.0)
            _buy_trig = entry - _sp_px if is_buy else entry
            wrong_side = (entry > op) if is_buy else (entry < op)
            touched = (lo <= _buy_trig) if is_buy else (hi >= entry)
            if touched and not wrong_side:
                self.pending_stats["filled"] += 1
                try:
                    _tick = dict(current_tick)
                    # ★ 2026-12-05：成交价按**真实侧**定 —— BUY 在 ask(=entry)、SELL 在 bid(=entry)；
                    #   再叠加 `slip_pips`（此前该参数只赋值不使用 ⇒ `--slip-pips` 完全无效）。
                    _slip_px = float(getattr(self, "slip_pips", 0.0) or 0.0) * float(
                        getattr(self, "pip_size", 0.0) or 0.0)
                    if is_buy:
                        _fill = entry + _slip_px          # 不利方向：买更贵
                        _tick["bid"], _tick["ask"] = _fill - _sp_px, _fill
                    else:
                        _fill = entry - _slip_px          # 不利方向：卖更便宜
                        _tick["bid"], _tick["ask"] = _fill, _fill + _sp_px
                    if p.get("spread_pips"):
                        _tick["spread_pips"] = p["spread_pips"]
                    _ok_fill = self.matcher.try_dispatch_signal(sig, _tick, idx_1m)
                    # ★ 2026-12-05：挂单成交同样要回写影单行（这是直通单的实际成交路径）
                    if _ok_fill:
                        try:
                            self._mark_shadow_filled(sig, _tick)
                        except Exception as _e_ms2:  # noqa: BLE001
                            logger.warning("⚠️ [回测·影单回写] 失败: %r", _e_ms2)
                except Exception as _e_pf:  # noqa: BLE001
                    # ★ 2026-11-01: 原来 `pass` ⇒ 挂单成交失败**完全静默**(直通单因此永久 PENDING
                    #   且报告 0 trades, 排障时看不到任何线索)。改为 ERROR + 计数。
                    self.pending_stats["fill_error"] = self.pending_stats.get("fill_error", 0) + 1
                    logger.error("❌ [挂单成交] 触达但建仓失败(该单不会进账) zone=%s: %r",
                                 getattr(sig, "zone_id", "?"), _e_pf, exc_info=True)
                continue
            try:
                age = (now - pd.Timestamp(p["created"])).total_seconds() / 60.0
            except Exception:  # noqa: BLE001
                age = 0.0
            if age >= float(p["ttl"]):
                self.pending_stats["expired"] += 1
                continue
            keep.append(p)
        self.pending = keep

    def run_backtest(self,
                     symbol: str,
                     df_15m: pd.DataFrame,
                     df_1m: pd.DataFrame,
                     pip_size: float = 0.0001,
                     spread_pips: float = None,
                     df_h1: pd.DataFrame | None = None,
                     df_h4: pd.DataFrame | None = None,
                     htf_passes: bool = True,
                     trade_start: Any = None) -> "DualTrackBacktester":
        """
        同步回放 15m 与 1m 数据进行回测
        
        Args:
            symbol: 交易品种
            df_15m: 15m K 线 DataFrame (必须包含 time, open, high, low, close, volume)
            df_1m: 1m K 线 DataFrame (必须包含 time, open, high, low, close, volume)
            pip_size: 点值
            spread_pips: 点差 pips (默认使用品种标准点差映射)
        """
        self.symbol = symbol
        # 预热期起点（None=全程交易；给了就只在该时刻后下单，之前仅喂检测器）
        self.trade_start = trade_start
        # v0.30.23 阶段1: 假券商需要点值/点差与最近 tick(用于撮合登记)
        self.pip_size = float(pip_size)
        self.spread_pips = float(spread_pips if spread_pips is not None else 0.0)
        self._last_tick: Dict[str, Any] = {}
        
        # 确定默认点差 (如果未指定)
        if spread_pips is None:
            spread_pips = DEFAULT_SYMBOL_SPREADS.get(symbol.upper(), 1.0)
        
        logger.info(f"🎬 开始双轨策略回测: {symbol} | 15m Bars: {len(df_15m)} | 1m Bars: {len(df_1m)} | Base Spread: {spread_pips:.1f} pips")
        
        # 确保时间列为 datetime
        df_1m = df_1m.copy()
        df_15m = df_15m.copy()
        df_1m['time'] = pd.to_datetime(df_1m['time'])
        df_15m['time'] = pd.to_datetime(df_15m['time'])
        
        # 确保时区
        for df in [df_1m, df_15m]:
            if df['time'].dt.tz is None:
                df['time'] = df['time'].dt.tz_localize('UTC')
            else:
                df['time'] = df['time'].dt.tz_convert('UTC')

        # v0.23.5 回测/实盘同口径: 生产端 df 一律由 bar_buffer 附带 atr 列,
        # 而回测直传 MCP 原始 K 线 (无 atr) ⇒ Scalp 轨 refined_trigger 会 KeyError、
        # HTF 邻近度过滤会退化为固定 150 pips。此处按生产口径补齐 ✓
        from sd_trading_system.data_pipeline.resampler import ensure_atr_column
        _before = ("atr" in df_15m.columns, "atr" in df_1m.columns)
        df_15m = ensure_atr_column(df_15m)
        df_1m = ensure_atr_column(df_1m)
        if not all(_before):
            logger.info(
                "回测输入已补齐 atr 列 (15m:%s 1m:%s) ⇒ 与生产 bar_buffer 口径一致 ✓",
                "atr" in df_15m.columns, "atr" in df_1m.columns,
            )
        
        # ★ 审计修复 (2026-09-24): 诚实性章节的样本判定依赖 M1 根数, 而该属性从未被赋值
        #   ⇒ 章节里 m1_bars 恒 0(少报撮合颗粒度, 与"精度已声明"原则相悖) ✗
        self.m1_bars = int(len(df_1m))

        # 遍历每一根 15m Bar
        for idx_15m, row_15m in df_15m.iterrows():
            current_time = row_15m['time']
            self._pending_now_ts = current_time           # v0.23.13: 挂单时间锚 (15m pass 先于 1m 循环)
            # 预热期（trade_start 之前）：照常喂检测器建区，但**不下单、不撮合**
            if self.trade_start is not None:
                # 统一时区口径（bar 是 tz-aware UTC；--start 字符串是 naive）⇒ 显式对齐，禁混比
                _ts_now = pd.Timestamp(current_time)
                _ts_start = pd.Timestamp(self.trade_start)
                if _ts_now.tzinfo is None and _ts_start.tzinfo is not None:
                    _ts_now = _ts_now.tz_localize(_ts_start.tzinfo)
                elif _ts_now.tzinfo is not None and _ts_start.tzinfo is None:
                    _ts_start = _ts_start.tz_localize(_ts_now.tzinfo)
                self._suppress_orders = bool(_ts_now < _ts_start)
            
            # 1. 触发 15m 闭合逻辑
            # ★ 审计修复 M1 (致命-1「A 栈同 bar 前视」, 2026-09-24) ──────────────────
            #   原实现: sub_df_15m 含**当根**(iloc[:idx+1]) 且实时价用**当根 close**,
            #   随后才回放该 bar 内的 M1 ⇒ 等于「先知道本 bar 收盘, 再回到 bar 内入场」✗
            #   现实现: ① HTF 切片只含**已收盘** bar; ② 实时价取**上一根已收盘** close ✓
            # ★★ 2026-12-05（准确性 C2）：**检测窗口必须与实盘缓冲区同量级** ★★
            #   病灶（实测）：回测里 `df_htf = iloc[:idx]` 只给检测器 2~192 根 bar
            #     ⇒ 原始区 2~3 个/次；而实盘引擎缓冲区约 1000 根 ⇒ 原始区 **77~103 个/次**
            #     ⇒ 池内可用区差 ~30 倍 ⇒ 建单数 12 vs 实盘 151（同窗口）。
            #   修法：按 `BT_HTF_LOOKBACK_BARS`（默认 1000，与实盘缓冲同量级）截取
            #     **以 idx_15m 结尾**的滚动窗口；仍只含已收盘 bar（不含当根）✓
            try:
                _lb = int(os.getenv("BT_HTF_LOOKBACK_BARS", "1000") or 1000)
            except Exception:  # noqa: BLE001
                _lb = 1000
            _start_15m = max(0, idx_15m - max(200, _lb))
            sub_df_15m = df_15m.iloc[_start_15m:idx_15m]
            if sub_df_15m.empty:
                # 首根无已收盘 HTF bar ⇒ 用最小可用切片(仅作预热, 不产生交易)
                sub_df_15m = df_15m.iloc[:1]
            _rt_close = (float(df_15m['close'].iloc[idx_15m - 1])
                         if idx_15m > 0 else float(row_15m['open']))

            # 构造当前 tick (上一根已收盘 M15 收盘价, 注入品种真实点差)
            current_tick = get_real_tick_spread(row_15m, symbol, pip_size)
            self._apply_live_spread(current_tick, symbol, row_15m, "M15")   # v0.30.26 成本同源
            # v0.30.27 (阶段4b): 每 M15 bar 驱动一次生产桥接
            self.drive_bridge(current_tick=current_tick)
            # bid/ask 用「上一根已收盘」收盘价 (当根 close 属未来信息 ✗)
            current_tick["bid"] = _rt_close
            current_tick["ask"] = _rt_close + (current_tick["spread_pips"] * pip_size)
            self._last_tick = current_tick      # v0.30.23: 供假券商撮合使用
            
            self._bt_15m_slice = sub_df_15m      # ★ 供 1m 驱动复用（同一批已收盘 bar）
            self._run_with_loop(self.pipeline.update_htf_pois, 
                symbol=symbol,
                df_htf=sub_df_15m,
                timeframe="15m",
                current_tick=current_tick,
            )

            # ── v0.23.12: H1/H4 pass (生产同构) ──────────────────────────────
            #   生产每周期都调 update_htf_pois ⇒ 权威 `htf_bias` 由 H4 (次 H1) 写, M15 不覆写。
            #   原回测只跑 M15 pass ⇒ 回测里的"HTF 锁"实为 **M15 自我锁**, 与生产口径不符 ✗。
            #   仅在该周期有新 bar 收盘时调用 (对齐生产节奏, 且几乎不增加耗时)。
            if htf_passes:
                for _htf_label, _htf_df in (("h1", df_h1), ("h4", df_h4)):
                    if _htf_df is None or _htf_df.empty:
                        continue
                    # ★ 审计修复 M1b (致命-2, 2026-09-24) ─────────────────────────────
                    #   原判据 `time <= current_time`: H1/H4 bar 的 time 是**开盘时刻**,
                    #   正在形成的 bar (如 14:00 标签的 H1, 覆盖 14:00-15:00) 会被当成已收盘
                    #   ⇒ 最多看到 4 小时未来 (H4) ✗
                    #   现按 **Δ 回退**: 只保留 time + 周期 <= current_time 的已收盘 bar ✓
                    #   (范式同 engine/state_machine.py:553-554, 回测/生产同构 ✓)
                    _tf_hours = 1 if _htf_label == "h1" else 4
                    _delta = pd.Timedelta(hours=_tf_hours)
                    try:
                        _d = pd.to_datetime(_htf_df["time"]).diff().dropna()
                        if len(_d):
                            _m = _d.median()
                            if _m is not None and not pd.isna(_m) and _m > pd.Timedelta(0):
                                _delta = _m          # 用真实周期(含午休/假期不规则)
                    except Exception:  # noqa: BLE001
                        pass
                    _sub = _htf_df[pd.to_datetime(_htf_df["time"]) + _delta <= current_time]
                    if len(_sub) < _MIN_BARS["EMA_WARMUP"]:
                        continue
                    _last_t = _sub["time"].iloc[-1]
                    _mark = getattr(self, "_last_htf_bar", None)
                    if _mark is None:
                        self._last_htf_bar = {}
                        _mark = self._last_htf_bar
                    if _mark.get(_htf_label) == _last_t:
                        continue                      # 该周期尚未收盘新 bar
                    _mark[_htf_label] = _last_t
                    try:
                        self._run_with_loop(self.pipeline.update_htf_pois, 
                            symbol=symbol,
                            df_htf=_sub,
                            timeframe=_htf_label,
                            current_tick=current_tick,
                            is_warmup=False,
                        )
                    except TypeError:
                        # 兼容不同签名 (无 is_warmup 形参)
                        self._run_with_loop(self.pipeline.update_htf_pois, 
                            symbol=symbol, df_htf=_sub, timeframe=_htf_label,
                            current_tick=current_tick,
                        )
            
            # 2. 推进该 15m Bar 时间窗口内的所有 1m Bars
            next_time = current_time + pd.Timedelta(minutes=15)
            mask_1m = (df_1m['time'] >= current_time) & (df_1m['time'] < next_time)
            slice_1m = df_1m.loc[mask_1m]
            
            for idx_1m, row_1m in slice_1m.iterrows():
                self.current_bar_idx = idx_1m
                self._pending_now_ts = row_1m["time"]      # v0.23.13: 挂单时间锚 (harness 侧)
                
                # 关键修复：从当前 1m Bar 计算真实动态点差
                current_tick = get_real_tick_spread(row_1m, symbol, pip_size)
                # v0.32.2: 传当前 M15 基准行 ⇒ 用**基准周期 ATR** 合成点差(见 _apply_live_spread)
                self._apply_live_spread(current_tick, symbol, row_1m, "M1",
                                        baseline_row=row_15m)
                current_tick["bid"] = row_1m['close']
                current_tick["ask"] = row_1m['close'] + (current_tick["spread_pips"] * pip_size)
                
                sub_df_1m = df_1m.loc[:idx_1m]
                
                # DEBUG: Log active POIs and current price every 100 bars
                if idx_1m % 1000 == 0:
                    status = self.pipeline.get_poi_status(symbol)
                    logger.debug(f"[DEBUG] Bar {idx_1m}: price={row_1m['close']:.5f}, state={status['current_state']}, active_pois={len(self.pipeline.active_pois.get(symbol, []))}")
                
                # ★ v0.38.10 修复 (P0-A 源头): 建单时钟须由回测**驱动侧显式推送** ✗
                #   真因: `match_positions`(`:1962`) 才设 `matcher._current_bar_time`, 而建单路径
                #         `pipeline.process_1m_bar`(`:1955`) → `try_dispatch_signal` → `_create_virtual_position`
                #         **跑在它之前** ⇒ 建单时该值为 None(首轮)或上一根 bar(后续) ⇒ 回落
                #         `signal.timestamp` = 生产 `datetime.now()` = **跑测墙钟** ✗
                #         ⇒ 实测 16/16 笔 `entry_time` = 2026-09-27T22:51(跑测时刻) 晚于 `exit_time` ✗
                #   修法: 每根 1m bar 处理前先把时钟推给 matcher ⇒ 建单/挂单/撮合**共用同一时钟** ✓
                #   (生产零改动: 仅回测 harness 驱动侧赋值 ⇒ 不影响实盘 `_current_bar_time` 语义 ✓)
                self.matcher._current_bar_time = row_1m["time"]

                # 处理 1m bar (Scalp 轨道)
                self._run_with_loop(self.pipeline.process_1m_bar, 
                    symbol=symbol,
                    df_1m=sub_df_1m,
                    current_tick=current_tick,
                )
                
                # 3. 虚拟撮合当前开启的持仓
                self.matcher.match_positions(row_1m, idx_1m)

                # 3b. v0.23.13: 挂单触达/过期 (放在 match 之后 ⇒ 新成交最早在下一根 bar 评估,
                #     避免"同一根 bar 内先成交再被其自身振幅平掉"的乐观偏差 ✓)
                # ★ 2026-11-01: 原条件仅 `pending_mode` ⇒ 直通单入队后**永远不被处理**
                #   (实测: 10 张单全 PENDING、无任何成交尝试日志)。
                #   改为"有待撮合挂单就跑" —— pending_mode=False 且队列为空时行为不变。
                # ★★ 2026-12-06（准确性）：**桥接必须按 1m 驱动** ★★
                #   病灶（实证 #36）：1 周 CI 建单 104 张，但只有 **2 笔成交** ——
                #   因为 `drive_bridge()` 原来只在**每根 15m bar** 调一次（96 次/天、
                #   且用的是上一根 15m 收盘价）⇒ 限价单几乎等不到"价格触达"。
                #   实盘是 tick 级（~10s）驱动桥接 ⇒ 成交率完全不同。
                #   修法：每根 1m bar 用当前 1m 收盘价驱动一次桥接。
                try:
                    self._wake_pending_shadow_orders(row_1m, row_1m["time"])
                except Exception:  # noqa: BLE001
                    pass
                try:
                    _tb = {"bid": float(row_1m["close"]), "pip_size": self.pip_size,
                           "spread_pips": float(current_tick.get("spread_pips") or 0.0),
                           "symbol": symbol}
                    _tb["ask"] = _tb["bid"] + float(_tb["spread_pips"]) * self.pip_size
                    self.drive_bridge(current_tick=_tb)
                except Exception as _e_br:  # noqa: BLE001 — 桥接驱动异常不得中断回测
                    logger.debug("[BT 1m-drive] 桥接跳过: %r", _e_br)

                # ★ 1m 驱动：HTF 切片不变，价格用当前 1m 收盘 ⇒ 与实盘"tick 驱动"同构
                if (self.drive_every_min > 0 and self._bt_15m_slice is not None
                        and (idx_1m % self.drive_every_min == 0)):
                    try:
                        _t1 = {"bid": float(row_1m["close"]), "pip_size": self.pip_size,
                               "spread_pips": float(current_tick.get("spread_pips") or 0.0),
                               "symbol": symbol}
                        _t1["ask"] = _t1["bid"] + float(_t1["spread_pips"]) * self.pip_size
                        self._pending_now_ts = pd.Timestamp(row_1m["time"])
                        self._last_tick = _t1
                        self._run_with_loop(self.pipeline.update_htf_pois,
                                            symbol=symbol,
                                            df_htf=self._bt_15m_slice,
                                            timeframe="15m",
                                            current_tick=_t1)
                    except Exception as _e_drv:  # noqa: BLE001 — 驱动异常不得中断回测
                        logger.debug("[BT 1m-drive] 跳过: %r", _e_drv)
                if (not self._suppress_orders) and (self.pending_mode or self.pending):
                    self._process_pending(row_1m, idx_1m, current_tick)
                self._expire_stale_shadow_orders(row_1m["time"])
        
        logger.info("✅ 回测完成")
        return self

    def generate_report(self) -> pd.DataFrame:
        """生成并打印绩效报告 (R 口径 + 资金口径 $)"""
        report = self.matcher.get_performance_report()
        self.matcher.print_report()
        self.matcher.print_money_report()
        return report

    def get_money_report(self) -> Dict[str, Any]:
        """资金口径报告 (初始资金 → 期末权益); 透传到 VirtualOrderMatcher ✓

        ★ 2026-11-01 (R2 报告可信度门禁): **零交易必须自报为无效**。
          背景: 实测回测建了 10 张直通单、全部 PENDING、从未成交,
          报告却照常打印 PF / 胜率 / 净值 —— 空集统计被当成结论。
          现在: trades 为空 ⇒ 报告标记 `empty_run=True` + 抑制绩效指标 + ERROR 留痕。
          回测"跑完了"不等于"有结论"。
        """
        rep = self.matcher.get_money_report()
        try:
            _trades = rep.get("trades") if isinstance(rep, dict) else None
            _n = len(_trades) if isinstance(_trades, (list, tuple)) else (_trades if isinstance(_trades, int) else 0)
        except Exception:  # noqa: BLE001
            _n = 0
        if not _n:
            _pend = len(getattr(self, "pending", []) or [])
            _stats = getattr(self, "pending_stats", {}) or {}
            logger.error(
                "❌ [报告门禁] EMPTY_RUN: 零交易 ⇒ 本报告**不得用于决策** "
                "(pending=%d, created=%s, filled=%s, fill_error=%s)",
                _pend, _stats.get("created", 0), _stats.get("filled", 0),
                _stats.get("fill_error", 0),
            )
            if isinstance(rep, dict):
                _keep = {"symbol", "initial_balance", "final_balance", "validation"}
                rep = {k: v for k, v in rep.items() if k in _keep}
                rep.update({"empty_run": True, "trades": [],
                            "reason": "零交易(空集统计) ⇒ 绩效指标不可用"})
        return rep

    def validation_report(self, **kw: Any) -> Dict[str, Any]:
        """★ 审计修复 (2026-09-24): 诚实性章节**委派** —— 该方法原先只存在于
        VirtualOrderMatcher, 而落盘脚本与其守卫都按 `bt.validation_report()` 取用
        ⇒ hasattr 恒 False ⇒ 章节静默为 None(v0.32.1 起的守卫从未真正生效 ✗)。
        现按 get_money_report 同例透传 ⇒ 产物必带口径声明/偏差/样本判定 ✓
        """
        kw.setdefault("symbol", str(getattr(self, "symbol", "") or ""))
        return self.matcher.validation_report(**kw)

    def print_validation_report(self, **kw: Any) -> Dict[str, Any]:
        """打印诚实性章节(委派) —— 同上, 原 hasattr 恒 False ⇒ 从未打印 ✗"""
        kw.setdefault("symbol", str(getattr(self, "symbol", "") or ""))
        return self.matcher.print_validation_report(**kw)

    def print_report(self) -> None:
        """★ 审计修复 (2026-09-24): R 口径表打印委派 —— 原缺 ⇒ 落盘脚本
        `print_report()` 抛 AttributeError, 只留一行 `报告打印失败(不掩盖)` ✗"""
        self.matcher.print_report()

    def print_money_report(self) -> None:
        """★ 审计修复 (2026-09-24): 资金口径表打印委派(同 print_report) ✓"""
        self.matcher.print_money_report()

    def get_poi_lock_status(self) -> Dict[str, Any]:
        """获取 POI 锁定状态用于验证"""
        status = self.pipeline.get_poi_status(self.symbol)
        pois = self.pipeline.active_pois.get(self.symbol, [])
        
        return {
            "current_state": status["current_state"],
            "current_poi": status["current_poi"],
            "current_poi_locked": status["current_poi_locked"],
            "active_pois": [
                {
                    "zone_id": p.zone_id,
                    "zone_type": p.zone_type.value,
                    "price_range": f"[{p.low_price:.5f}, {p.high_price:.5f}]",
                    "score": p.score,
                    "is_locked": p.is_locked_for_scalp,
                    "locked_until": p.locked_until.isoformat() if p.locked_until else None,
                }
                for p in pois
            ],
            "stats": status["stats"],
        }
