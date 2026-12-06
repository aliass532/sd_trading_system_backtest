"""R1：回测建单统一入口（OrderSink）。

## 为什么需要它
回测有两条建单路径，但历史上只有一条被记账：

| 路径 | 谁记录 | 有撮合 | 计入报告 |
|---|---|---|---|
| `dispatch` → matcher | matcher | ✅ | ✅ |
| 完全直通 → VOM | VOM | ❌ | ❌ |

⇒ 实测 10 张直通单全部 PENDING、`fill_price=NULL`，报告却是 `trades=0`
（空集统计被当成结论）。本模块把两条路径收敛到**一个入口**，
最终都落到 `VirtualOrderMatcher` ⇒ 单账本。

## 接线方式（显式，非猴子补丁）
```python
sink = BacktestOrderSink(matcher=bt.matcher, queue=bt.pending, mode="direct")
bt.shadow_engine.on_order_created = sink.on_order_created   # 可选回调
```

**mode**:
  · `"direct"`  —— 直通单走**挂单队列**（限价语义：触及才成交）【默认，忠实复现生产】
  · `"dispatch"` —— 直通单转市价走 matcher（用于 A/B 对照；会高估过滤强度）

**回退**: `BACKTEST_ORDER_ROUTE=off` ⇒ 不装配 sink，回到旧行为。
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from typing import Any, Protocol

import pandas as pd

logger = logging.getLogger(__name__)


class OrderSink(Protocol):
    def submit(self, payload: dict, *, source: str) -> int: ...


def route_mode() -> str:
    """`direct`(默认) / `dispatch` / `off`。"""
    v = str(os.getenv("BACKTEST_ORDER_ROUTE", "direct") or "direct").strip().lower()
    return v if v in ("direct", "dispatch", "off") else "direct"


@dataclass
class BacktestOrderSink:
    """回测唯一建单入口。两条路径最终都进 matcher。"""

    matcher: Any
    queue: list                                  # 由 DualTrackBacktester._process_pending 消费
    mode: str = "direct"
    stats: dict = field(default_factory=lambda: {
        "direct_queued": 0, "dispatched": 0, "skipped": 0, "error": 0})

    # ── 回调入口（ShadowEngine.on_order_created 的订阅方）─────────────────
    def on_order_created(self, order_id: int, payload: dict) -> None:
        self.submit({**(payload or {}), "_vom_id": int(order_id)}, source="direct")

    # ── 统一入口 ────────────────────────────────────────────────────────
    def submit(self, payload: dict, *, source: str) -> int:
        _oid = int(payload.get("_vom_id") or 0)
        try:
            if not self._is_direct(payload):
                self.stats["skipped"] += 1
                return _oid
            if self.mode == "dispatch":
                self._to_matcher(payload)
                self.stats["dispatched"] += 1
            else:
                self._to_queue(payload)
                self.stats["direct_queued"] += 1
        except Exception as exc:  # noqa: BLE001 — 记账失败必须可见，但不得中断回测
            self.stats["error"] += 1
            logger.error("❌ [OrderSink] 记账失败(该单不进账) zone=%s: %r",
                         payload.get("zone_id"), exc, exc_info=True)
        return _oid

    # ── 内部 ────────────────────────────────────────────────────────────
    @staticmethod
    def _is_direct(payload: dict) -> bool:
        blob = " ".join(str(payload.get(k, "") or "") for k in
                        ("track", "chain_stage", "reason", "zone_score_src"))
        return ("full_direct_path" in blob) or ("完全直通" in blob) or ("direct_path" in blob)

    @staticmethod
    def _entry_sl_tp(payload: dict) -> tuple[float, float, float]:
        def _f(*keys: str) -> float:
            for k in keys:
                if payload.get(k) not in (None, ""):
                    try:
                        return float(payload[k])
                    except (TypeError, ValueError):
                        continue
            return 0.0
        return (_f("entry_price", "target_price", "proximal"),
                _f("sl_price", "sl", "sl_at_entry"),
                _f("tp_price", "tp"))

    def _to_queue(self, payload: dict) -> None:
        entry, sl, tp = self._entry_sl_tp(payload)
        if entry <= 0:
            self.stats["skipped"] += 1
            logger.warning("⚠️ [OrderSink] 直通单无有效入场价 ⇒ 不入队 zone=%s", payload.get("zone_id"))
            return
        from types import SimpleNamespace
        from enum import Enum

        from sd_trading_system.models import StrategyType as _StrategyType

        class _Act(str, Enum):
            BUY = "BUY"
            SELL = "SELL"

        _act = str(payload.get("action") or payload.get("side") or "").upper()
        self.queue.append({
            "signal": SimpleNamespace(
                symbol=str(payload.get("symbol") or ""),
                action=(_Act.BUY if _act.startswith("BUY") else _Act.SELL),
                entry_price=entry, sl_price=sl, tp_price=tp,
                zone_id=str(payload.get("zone_id") or ""),
                volume=float(payload.get("volume") or 0.0),
                # ★ 2026-11-01: matcher.try_dispatch_signal 需要这些字段;
                #   缺 strategy_type 会 AttributeError(实测 '触达但建仓失败')。
                # ★ matcher 要**枚举**而非字符串(实测 'str' object has no attribute 'value')
                strategy_type=_StrategyType.SWING_15M,
                magic_number=int(payload.get("magic") or 10000),
                risk_pips=abs(entry - sl),
                commentary="",
            ),
            "created": pd.Timestamp(payload.get("_now") or pd.Timestamp.now(tz="UTC")),
            "ttl": 1440.0,
            "spread_pips": float(payload.get("entry_spread_pips") or 0.0),
        })

    def _to_matcher(self, payload: dict) -> None:
        entry, sl, tp = self._entry_sl_tp(payload)
        if entry <= 0:
            self.stats["skipped"] += 1
            return
        from types import SimpleNamespace
        from enum import Enum

        class _Act(str, Enum):
            BUY = "BUY"
            SELL = "SELL"

        _act = str(payload.get("action") or "").upper()
        sig = SimpleNamespace(
            symbol=str(payload.get("symbol") or ""),
            action=(_Act.BUY if _act.startswith("BUY") else _Act.SELL),
            entry_price=entry, sl_price=sl, tp_price=tp,
            zone_id=str(payload.get("zone_id") or ""),
            volume=float(payload.get("volume") or 0.0),
        )
        self.matcher.try_dispatch_signal(sig, {"bid": entry, "ask": entry}, int(payload.get("bar_idx") or 0))
