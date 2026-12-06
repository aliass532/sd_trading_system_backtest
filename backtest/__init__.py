"""sd_trading_system 回测子系统（独立仓库）。

从主仓 `sd_trading_system` 拆出：回测引擎、撮合/桥接宿主、成本模型、验证报告。
**核心交易逻辑（区域检测/管线/路由/影子单）仍然来自主仓** —— 本仓库只是"驱动器 + 对照组"，
严禁在此复制任何生产判定逻辑（否则必然漂移）。
"""
from backtest.engine import DualTrackBacktester  # noqa: F401

__all__ = ["DualTrackBacktester"]
