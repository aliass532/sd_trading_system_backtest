"""阶段 7b：`ReplayFeedMCP` —— 用**本地 `market_store`** 实现引擎所需的 MCP 接口面。

## 目标（L3 控制流同源）
目标态是 **ReplayFeed 驱动真 `PaperTradingEngine`**：同一份引擎代码，换掉"数据+券商+时钟"
三个外部世界，从而让回测结论**可迁移**。7a 已给引擎装上 `clock=` / `mcp_client=` 两个接缝；
本模块提供接缝另一侧的实现。

## 设计要点
1. **零 MCP 负载** ✓：数据全部来自本地 `market_store`（MCP 是单线程共享桥，回测走它会压垮实盘通道 ✗）。
2. **反未来** ✓：`get_klines` 只返回 `time <= 虚拟时钟当下` 的 bar；`get_tick` 推进虚拟时钟到
   下一根 bar 之后才产出 tick ⇒ 引擎任何时刻都不可能看到"尚未发生"的行情。
3. **接口面精确对齐**：只实现引擎真实调用的 13 项；**其余一律响亮报错**（绝不静默返回假数据 ✗）。
4. 券商侧为**虚拟撮合记录**（记录而非重构撮合物理——撮合仍由引擎自己的 `fill_physics` 负责）。

## 用法（示意）
    clock = VirtualClock(start_ts)
    feed  = ReplayFeedMCP("EURUSD", clock=clock, frames={"M1": df1, "M15": df15, ...})
    engine = PaperTradingEngine(cfg, clock=clock, mcp_client=feed)   # 引擎零改动
    await engine.run()
"""

from __future__ import annotations
from sd_trading_system.timebase import to_epoch

import logging
import time as _time
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)

RETCODE_DONE = 10009
RETCODE_DONE_PLACED = 10010

#: 引擎真实调用的接口面（未实现的调用一律响亮报错 ⇒ 绝不静默）
_IMPLEMENTED = (
    "connect", "disconnect", "get_tick", "get_klines", "get_account_info",
    "get_positions", "get_orders", "place_order", "modify_order", "cancel_order",
    "close_position", "set_equity_provider", "reset_lot_spec_cache",
)


class VirtualClock:
    """可注入引擎的虚拟时钟（接口与 `time.time` 一致，返回 Unix 秒）。"""

    def __init__(self, start_ts: float) -> None:
        self._now = float(start_ts)
        self._monotonic = 0.0

    def __call__(self) -> float:
        return self._now

    def advance_to(self, ts: float) -> None:
        if ts < self._now:
            raise ValueError(f"虚拟时钟不可回退: {ts} < {self._now}")
        self._now = float(ts)

    def monotonic(self) -> float:
        self._monotonic += 1.0
        return self._monotonic


class _Fill(dict):
    """假券商的委托回执（生产侧消费 .order / .retcode / .price 三个字段）。"""

    __slots__ = ()

    def __getattr__(self, item: str) -> Any:
        try:
            return self[item]
        except KeyError as e:  # pragma: no cover - 明确报错而非静默 None
            raise AttributeError(f"{type(self).__name__} 无字段 {item!r}") from e


class ReplayFeedMCP:
    """实现引擎 MCP 接口面的历史回放数据源 + 假券商（零 MCP 负载）。"""

    def __init__(
        self,
        symbol: str,
        *,
        clock: VirtualClock | None = None,
        frames: dict[str, pd.DataFrame] | None = None,
        start: Any = None,
        end: Any = None,
        timeframes: tuple[str, ...] = ("M1", "M5", "M15", "M30", "H1", "H4", "D1"),
        tick_tf: str = "M1",
        initial_equity: float = 10_000.0,
        spread_pips: float = 1.0,
        pip_size: float | None = None,
    ) -> None:
        self.symbol = symbol.upper()
        self.frames = self._load_frames(frames, timeframes, start, end)
        self.tick_tf = tick_tf
        self._tick_df = self.frames.get(tick_tf)
        if self._tick_df is None or self._tick_df.empty:
            raise ValueError(f"回放需要 {tick_tf} 数据（frames 或 market_store 均未提供）")
        if not pip_size or pip_size <= 0:
            # v0.34.2: 原默认 0.0001 是 EURUSD 口径 ⇒ JPY(0.01)/XAU(0.1) 静默差 100×/1000×,
            #   会污染回放产出的标签与验收数据 ⇒ 改为按品种解析(失败打 ERROR 后回落 0.0001)。
            from sd_trading_system.config.cfg_resolve import symbol_pip_size

            pip_size = symbol_pip_size(self.symbol, default=0.0001, who="ReplayFeed") or 0.0001
        self.pip_size = float(pip_size)
        self.spread_pips = float(spread_pips)
        self.initial_equity = float(initial_equity)
        first_ts = to_epoch(pd.Timestamp(self._tick_df["time"].iloc[0]))
        self.clock = clock or VirtualClock(first_ts)
        self._cursor = 0
        # 券商侧（虚拟）
        self.orders: dict[int, dict] = {}
        self.positions: dict[int, dict] = {}
        self.fills: list[dict] = []
        self._ticket = 900_000
        self._equity_provider: Any = None
        self._connected = False
        self._lot_spec_ttl_sec = 60.0
        self.realized_pnl = 0.0
        logger.info(
            "🎞️ [ReplayFeed] %s 就绪: 周期=%s | %s 根 | 起点 %s ⇒ 回放用**本地数据**(零 MCP ✓)",
            self.symbol, ",".join(sorted(self.frames)), len(self._tick_df),
            pd.Timestamp(first_ts, unit="s", tz="UTC"),
        )

    # ── 数据装载 ────────────────────────────────────────────────────────────
    def _load_frames(self, frames, timeframes, start, end) -> dict[str, pd.DataFrame]:
        if frames is not None:
            return self._normalize(frames)
        from sd_trading_system.data_pipeline import market_store  # 延迟导入, 避免硬依赖

        out: dict[str, pd.DataFrame] = {}
        for tf in timeframes:
            try:
                df = market_store.load(self.symbol, tf, start, end, allow_file_fallback=True)   # ★ F10: 离线回放 ⇒ 显式 opt-in（裁定要求）
            except Exception as e:  # noqa: BLE001
                logger.error("❌ [ReplayFeed] 本地 %s %s 读取失败: %s", self.symbol, tf, e)
                continue
            if df is not None and len(df):
                out[tf] = df
        if not out:
            raise ValueError(
                f"本地 market_store 无 {self.symbol} 任何周期数据 ⇒ 回放无法进行"
                "（采集器可能未运行/数据未就绪）"
            )
        return self._normalize(out)

    @staticmethod
    def _normalize(frames: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
        out = {}
        for tf, df in frames.items():
            d = df.copy()
            if "time" not in d.columns and "timestamp" in d.columns:
                d = d.rename(columns={"timestamp": "time"})
            d["time"] = pd.to_datetime(d["time"])
            if d["time"].dt.tz is None:
                d["time"] = d["time"].dt.tz_localize("UTC")
            out[tf] = d.sort_values("time").reset_index(drop=True)
        return out

    # ── 连接与账户 ──────────────────────────────────────────────────────────
    async def connect(self) -> bool:
        self._connected = True
        return True

    async def disconnect(self) -> None:
        self._connected = False

    def set_equity_provider(self, provider: Any) -> None:
        self._equity_provider = provider

    def reset_lot_spec_cache(self) -> None:
        return None

    async def get_account_info(self) -> dict[str, Any]:
        equity = self.initial_equity + self.realized_pnl
        return {"login": 0, "equity": equity, "balance": equity, "margin_free": equity,
                "currency": "USD", "leverage": 100, "server": "REPLAY"}

    # ── 行情：只暴露"已经发生"的部分（反未来）────────────────────────────────
    def _now_ts(self) -> float:
        return float(self.clock())

    async def get_klines(self, symbol: str, timeframe: str, count: int = 500) -> list[dict[str, Any]]:
        df = self.frames.get(timeframe)
        if df is None:
            logger.warning("⚠️ [ReplayFeed] 无 %s 周期数据 ⇒ 返回空(引擎需自行处理)", timeframe)
            return []
        cutoff = pd.Timestamp(self._now_ts(), unit="s", tz="UTC")
        vis = df[df["time"] <= cutoff]
        if count:
            vis = vis.iloc[-int(count):]
        return vis.to_dict("records")

    async def get_tick(self, symbol: str) -> dict[str, Any] | None:
        """产出**下一根** tick bar 的合成报价，并把虚拟时钟推进到该 bar 之后。

        反未来保证：tick 只在该 bar 已"发生"后产出 ⇒ 引擎眼中行情永远只到当下。
        """
        if self._cursor >= len(self._tick_df):
            return None
        row = self._tick_df.iloc[self._cursor]
        self._cursor += 1
        ts = pd.Timestamp(row["time"])
        self.clock.advance_to(to_epoch(ts))
        close = float(row["close"])
        half = self.spread_pips * self.pip_size / 2.0
        return {"symbol": self.symbol, "time": int(to_epoch(ts)),
                "bid": close - half, "ask": close + half,
                "volume": int(row.get("volume", 0) or 0)}

    # ── 券商侧（虚拟，仅记录）───────────────────────────────────────────────
    async def place_order(self, **kw: Any) -> _Fill:
        self._ticket += 1
        fill = _Fill(order=self._ticket, price=float(kw.get("price") or 0.0),
                     retcode=RETCODE_DONE, comment=str(kw.get("comment") or ""))
        self.orders[self._ticket] = dict(kw)
        self.fills.append(dict(kw) | {"ticket": self._ticket})
        logger.info("🧾 [ReplayFeed] 委托成交 #%s %s vol=%s @ %s",
                    self._ticket, kw.get("symbol"), kw.get("volume"), fill["price"])
        return fill

    async def modify_order(self, **kw: Any) -> dict[str, Any]:
        t = kw.get("ticket")
        if t in self.orders:
            self.orders[t].update({k: v for k, v in kw.items() if k != "ticket"})
        return {"retcode": RETCODE_DONE, "ticket": t}

    async def cancel_order(self, ticket: int) -> dict[str, Any]:
        self.orders.pop(int(ticket), None)
        return {"retcode": RETCODE_DONE, "ticket": ticket}

    async def close_position(self, ticket: int, volume: float | None = None) -> dict[str, Any]:
        pos = self.positions.pop(int(ticket), None)
        if pos is not None:
            self.realized_pnl += float(pos.get("profit", 0.0) or 0.0)
        return {"retcode": RETCODE_DONE, "ticket": ticket, "volume": volume}

    async def get_positions(self, symbol: str | None = None) -> list[dict[str, Any]]:
        return [p for p in self.positions.values()
                if symbol is None or str(p.get("symbol", "")).upper() == symbol.upper()]

    async def get_orders(self, symbol: str = "") -> list[dict[str, Any]]:
        return [o for o in self.orders.values()
                if not symbol or str(o.get("symbol", "")).upper() == symbol.upper()]

    # ── 未实现即响亮报错（绝不静默糊弄）──────────────────────────────────────
    def __getattr__(self, item: str) -> Any:
        if item.startswith("__"):
            raise AttributeError(item)
        raise NotImplementedError(
            f"ReplayFeedMCP 未实现引擎所需的接口 {item!r} ⇒ 回放无法继续"
            f"（已实现: {', '.join(_IMPLEMENTED)}）。"
            "请实现该接口或改用真实通道 —— 绝不静默返回假数据 ✗"
        )
