"""阶段 4b：回测内的**桥接宿主** —— 复用生产桥接逻辑，绝不重写第二份。

## 为什么这样做
「影子单 → 桥接」是当前实盘成交的**唯一来源**，而桥接判定（CAS 抢占 / AUTO_TRADE 模式闸 /
EquityGuard / 最小 SL / 跳空穿越 / TTL / 重复下单防护 …）全部写在
`engine/components/shadow_mixin.py::_execute_shadow_order` 里。

在回测里重写一份桥接 = 经典"第二份物理引擎" ✗（本工程已因同类问题吃过亏：
近邻度阈值两层分叉、参数三源漂移）。

因此本模块**继承生产 `ShadowBridgeMixin`**，只补齐它运行时依赖的 9 个宿主属性
（shadow_engine / router / config / equity_guard / mcp / current_positions /
alert_manager / slippage_tracker / risk_manager / reconcile_manager），
把**唯一**的券商侧接口 `mcp.place_order(...)` 换成回测内的**假券商**（撮合回调 + 假 ticket）：
   · 决策（要不要桥接、以什么手数/价格）→ 生产代码，一字不改 ✓
   · 执行（把单送出去）→ 回测撮合（与 order_router 的 execution_callback 同构）✓

生产侧 `place_order` 的返回形状被消费三处（见 shadow_mixin:315-372）：
`result.order`（ticket）· `result.retcode`（必须 10009/10010 才算成交）· `result.price`（成交价）。
假券商据此返回 `_BrokerResult`，并支持 `refuse_retcode=` 以复现"券商拒单/未成交"分支。
"""

from __future__ import annotations

import logging
from typing import Any

from sd_trading_system.engine.components.shadow_mixin import ShadowExecutionMixin

logger = logging.getLogger(__name__)

RETCODE_DONE = 10009
RETCODE_DONE_PLACED = 10010


class _BrokerResult:
    """生产侧 `mcp.place_order` 的返回形状（属性访问，非 dict）。"""

    __slots__ = ("order", "price", "retcode", "comment")

    def __init__(self, order: int, price: float, retcode: int = RETCODE_DONE, comment: str = "") -> None:
        self.order = order
        self.price = price
        self.retcode = retcode
        self.comment = comment


class VirtualBrokerMCP:
    """假券商：回测内**唯一**被替换的券商侧接口（其余一律走生产代码）。

    - `send_cb(payload) -> float | Awaitable[float]`：撮合回调，返回**成交价**；
      与 `OrderRouter(execution_callback=...)` 同构（可同步可异步）。
    - `refuse_retcode`：非 None 时一律返回该 retcode（复现"券商拒单 ⇒ 桥接按未成交处理"）。
    """

    def __init__(self, send_cb: Any = None, refuse_retcode: int | None = None) -> None:
        self._send = send_cb
        self.refuse_retcode = refuse_retcode
        self.placed: list[dict] = []      # 桥接送出的全部委托（审计用）
        self._ticket = 900000

    async def place_order(self, **kw: Any) -> _BrokerResult:
        self.placed.append(dict(kw))
        if self.refuse_retcode is not None:
            return _BrokerResult(0, 0.0, retcode=self.refuse_retcode)
        px = float(kw.get("price") or 0.0)
        if self._send is not None:
            try:
                _r = self._send(kw)
                if hasattr(_r, "__await__"):
                    _r = await _r
                if _r:
                    px = float(_r)
            except Exception as e:  # noqa: BLE001
                # 撮合失败**不静默**: 大声报错并退回委托价(桥接本身仍按生产逻辑判定)
                logger.error("❌ [假券商·桥接] 撮合回调异常 ⇒ 退回委托价 %.5f: %s", px, e)
        self._ticket += 1
        return _BrokerResult(self._ticket, px, retcode=RETCODE_DONE)


class _AlertShim:
    """`self.alert_manager` 占位 —— ⚠️ 生产侧的 info/error 是 **async**（`await self.alert_manager.info(...)`）
    ⇒ 本 shim 必须也是协程，否则生产代码会抛 `object NoneType can't be used in 'await' expression`
    （实测：这一条被端到端用例当场抓住）。"""

    async def info(self, *a: Any, **k: Any) -> None:
        logger.info("[桥接告警] %s", a[0] if a else "")

    async def error(self, *a: Any, **k: Any) -> None:
        logger.error("[桥接告警] %s", a[0] if a else "")


class _SlippageShim:
    """`self.slippage_tracker.process_execution`（回测侧只留痕，不做在线统计）。"""

    def __init__(self) -> None:
        self.records: list[Any] = []

    def process_execution(self, *a: Any, **k: Any) -> None:
        self.records.append((a, k))


class _ReconcileShim:
    """`self.reconcile_manager.handle_order_rejected`（回测无券商对账）。"""

    def __init__(self) -> None:
        self.rejected: list[Any] = []

    def handle_order_rejected(self, *a: Any, **k: Any) -> None:
        self.rejected.append((a, k))
        logger.warning("⚠️ [假券商·拒单] 桥接被拒: %s %s", a, k)


class _PipAdapter:
    """`self.risk_manager.adapter.get_pip_size` —— 委托**生产权威**（不另造点值口径）。"""

    def __init__(self, pip_fn: Any = None) -> None:
        self._pip_fn = pip_fn

    def get_pip_size(self, symbol: str) -> float:
        if self._pip_fn is not None:
            return float(self._pip_fn(symbol))
        from sd_trading_system.detection.refined_1m_trigger import get_pip_size

        return float(get_pip_size(symbol))


class _RiskManagerShim:
    def __init__(self, pip_fn: Any = None) -> None:
        self.adapter = _PipAdapter(pip_fn)


class ShadowBridgeHost(ShadowExecutionMixin):
    """生产桥接逻辑在回测内的宿主（唯一被替换的是券商侧）。"""

    def __init__(
        self,
        *,
        shadow_engine: Any,
        router: Any,
        config: Any,
        equity_guard: Any,
        mcp: VirtualBrokerMCP,
        current_positions: dict,
        pip_fn: Any = None,
    ) -> None:
        self.shadow_engine = shadow_engine
        self.router = router
        self.config = config
        self.equity_guard = equity_guard
        self.mcp = mcp
        self.current_positions = current_positions
        self.alert_manager = _AlertShim()
        self.slippage_tracker = _SlippageShim()
        self.reconcile_manager = _ReconcileShim()
        self.risk_manager = _RiskManagerShim(pip_fn)

    async def drive_once(
        self, *, current_tick: dict | None = None, bar: Any = None, ltf_df: Any = None
    ) -> dict[str, int]:
        """按生产口径驱动一轮桥接：`get_pending_bridge_orders()` → `_execute_shadow_order()`。"""
        out = {"pending": 0, "attempted": 0}
        try:
            pending = self.shadow_engine.get_pending_bridge_orders() or []
        except Exception as e:  # noqa: BLE001
            logger.error("❌ [桥接宿主] 取待桥接单失败: %s", e)
            return out
        out["pending"] = len(pending)
        for so in pending:
            try:
                await self._execute_shadow_order(so, bar, ltf_df, current_tick)
                out["attempted"] += 1
            except Exception as e:  # noqa: BLE001
                logger.error("❌ [桥接宿主] 执行影子单失败(生产逻辑抛错, 非回测问题): %s", e)
        return out
