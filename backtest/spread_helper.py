"""
sd_trading_system/testing/spread_helper.py
真实点差解析与品种标准点差映射器
"""

from typing import Any, Dict

# 典型 ECN 账户/嘉盛 (FOREX.com) 真实平均点差参考 (Pips)
DEFAULT_SYMBOL_SPREADS: Dict[str, float] = {
    "EURUSD": 0.8,
    "GBPUSD": 1.2,
    "USDJPY": 0.9,
    "XAUUSD": 2.5,  # 黄金 25 美分 = 2.5 pips
    "USDCAD": 1.0,
}


def get_real_tick_spread(row_1m: Any, symbol: str, pip_size: float | None = None) -> Dict[str, float]:
    """
    优先根据 1m Bar/Tick 中的真实 Ask/Bid 计算点差，
    若无 Ask 字段，则基于品种基础映射提取真实点差。

    v0.34.2: `pip_size` 默认由 None 改为**按品种解析**(原默认 0.0001 是 EURUSD 口径 ⇒
    对 USDJPY/XAUUSD 静默差 100×/1000×, 会污染回放/回测证据链)。解析失败打 ERROR 并回落 0.0001。
    """
    if not pip_size or pip_size <= 0:
        from sd_trading_system.config.cfg_resolve import symbol_pip_size

        pip_size = float(symbol_pip_size(symbol, default=0.0001, who="spread_helper.get_real_tick_spread") or 0.0001)
    close_price = float(row_1m['close'])

    # 1. 尝试从数据集中提取真实 Ask/Bid
    if 'ask' in row_1m and 'bid' in row_1m and row_1m['ask'] > 0:
        bid = float(row_1m['bid'])
        ask = float(row_1m['ask'])
        spread_pips = (ask - bid) / pip_size
    else:
        # 2. 降级采用品种真实历史平均点差
        bid = close_price
        spread_pips = DEFAULT_SYMBOL_SPREADS.get(symbol.upper(), 1.0)
        ask = bid + (spread_pips * pip_size)

    return {
        "bid": bid,
        "ask": ask,
        "spread_pips": spread_pips,
        "pip_size": pip_size
    }
