"""
Backtest Validator - 回测验证框架
====================================

功能:
- 历史数据回放验证自适应引擎有效性
- 参数敏感性分析
- 蒙特卡洛模拟
- 走出样本测试
- 参数敏感性热力图

设计原则:
- 纯函数、可复现、可并行
- 详细的归因分析
- 统计显著性检验
"""
from __future__ import annotations

import logging
import json
import numpy as np
import pandas as pd
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor, as_completed

logger = logging.getLogger("BacktestValidator")


@dataclass
class BacktestConfig:
    """回测配置"""
    # 数据范围
    start_date: str
    end_date: str
    symbols: List[str]
    timeframes: List[str]
    
    # 资金设置
    initial_equity: float = 10000.0
    commission_per_lot: float = 0.0
    swap_per_lot_per_day: float = 0.0
    
    # 回测设置
    warmup_bars: int = 200        # 预热期
    min_trades: int = 30          # 最少交易数要求
    
    # 评估指标
    metrics: List[str] = field(default_factory=lambda: [
        "sharpe", "calmar", "sortino", "max_drawdown", 
        "win_rate", "profit_factor", "expectancy",
        "total_return", "annual_return", "volatility"
    ])
    
    # 并行设置
    n_jobs: int = 4
    chunk_size: int = 100
    
    # 输出
    save_trades: bool = True
    save_equity_curve: bool = True
    output_dir: str = "./backtest_results"


@dataclass
class BacktestResult:
    """回测结果"""
    # 基础信息
    symbol: str
    timeframe: str
    start_date: str
    end_date: str
    
    # 交易统计
    total_trades: int = 0
    winning_trades: int = 0
    losing_trades: int = 0
    win_rate: float = 0.0
    
    # 盈亏指标
    total_return: float = 0.0
    annual_return: float = 0.0
    total_pnl: float = 0.0
    
    # 风险指标
    max_drawdown: float = 0.0
    max_drawdown_pct: float = 0.0
    volatility: float = 0.0
    sharpe_ratio: float = 0.0
    sortino_ratio: float = 0.0
    calmar_ratio: float = 0.0
    
    # 盈亏分布
    avg_win: float = 0.0
    avg_loss: float = 0.0
    profit_factor: float = 0.0
    expectancy: float = 0.0
    expectancy_pct: float = 0.0
    
    # 稳定性
    win_rate: float = 0.0
    profit_factor: float = 0.0
    max_consecutive_wins: int = 0
    max_consecutive_losses: int = 0
    avg_trade_duration: float = 0.0
    
    # 详细记录
    trades: List[Dict] = field(default_factory=list)
    equity_curve: List[float] = field(default_factory=list)
    drawdown_curve: List[float] = field(default_factory=list)
    
    # 元数据
    config_hash: str = ""
    timestamp: str = ""
    
    def to_dict(self) -> Dict:
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "start_date": self.start_date,
            "end_date": self.end_date,
            "total_trades": self.total_trades,
            "win_rate": self.win_rate,
            "total_return": self.total_return,
            "annual_return": self.annual_return,
            "max_drawdown": self.max_drawdown,
            "max_drawdown_pct": self.max_drawdown_pct,
            "sharpe_ratio": self.sharpe_ratio,
            "sortino_ratio": self.sortino_ratio,
            "calmar_ratio": self.calmar_ratio,
            "win_rate": self.win_rate,
            "profit_factor": self.profit_factor,
            "expectancy": self.expectancy,
            "total_return": self.total_return,
            "annual_return": self.annual_return,
            "volatility": getattr(self, 'volatility', 0),
            "sharpe_ratio": self.sharpe_ratio,
            "sortino_ratio": getattr(self, 'sortino_ratio', 0),
            "calmar_ratio": self.calmar_ratio,
            "max_drawdown": self.max_drawdown,
            "max_drawdown_pct": self.max_drawdown_pct,
        }
    
    def summary(self) -> str:
        return (f"{self.symbol} {self.timeframe} | "
                f"Trades: {self.total_trades} | "
                f"WR: {self.win_rate:.1%} | "
                f"PF: {self.profit_factor:.2f} | "
                f"Sharpe: {self.sharpe_ratio:.2f} | "
                f"MaxDD: {self.max_drawdown_pct:.1%} | "
                f"Return: {self.total_return:.1%}")


class BacktestValidator:
    """
    回测验证器
    
    功能:
    1. 单品种/多品种回测
    2. 参数网格搜索 / 随机搜索 / 贝叶斯优化
    3. 走出样本测试
    4. 蒙特卡洛模拟
    5. 参数敏感性分析
    5. 统计显著性检验
    """
    
    def __init__(self, config: Optional[BacktestConfig] = None):
        self.config = config or BacktestConfig()
        self.logger = logging.getLogger("BacktestValidator")
        
        # 数据缓存
        self._data_cache: Dict[str, pd.DataFrame] = {}
        self._data_loader: Optional[Callable] = None
        
        # 结果缓存
        self._results_cache: Dict[str, BacktestResult] = {}
        
        # 输出目录
        self.output_dir = Path(self.config.output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        self.logger.info(f"[BacktestValidator] 初始化完成: {self.config.symbols} @ {self.config.timeframes}")
    
    def set_data_loader(self, loader: Callable[[str, str, str, str], pd.DataFrame]):
        """设置数据加载器
        
        Args:
            loader: 函数签名 loader(symbol, timeframe, start_date, end_date) -> pd.DataFrame
                   返回 DataFrame with columns: open, high, low, close, volume, timestamp
        """
        self._data_loader = loader
    
    def load_data(self, symbol: str, timeframe: str, start: str, end: str) -> pd.DataFrame:
        """加载历史数据"""
        key = f"{symbol}_{timeframe}_{start}_{end}"
        
        if key in self._data_cache:
            return self._data_cache[key]
        
        if self._data_loader:
            df = self._data_loader(symbol, timeframe, start, end)
        else:
            # 默认：尝试从本地文件读取
            df = self._load_from_file(symbol, timeframe, start, end)
        
        if df is not None and not df.empty:
            # 标准化列名
            df.columns = [c.lower() for c in df.columns]
            required = ['open', 'high', 'low', 'close', 'volume', 'timestamp']
            for col in required:
                if col not in df.columns:
                    raise ValueError(f"缺少必要列: {col}")
            
            # 确保时间索引
            if 'timestamp' in df.columns:
                df['timestamp'] = pd.to_datetime(df['timestamp'])
                df = df.set_index('timestamp')
            elif not isinstance(df.index, pd.DatetimeIndex):
                raise ValueError("索引必须是 DatetimeIndex")
            
            df = df.sort_index()
            self._data_cache[key] = df
            return df
        
        return pd.DataFrame()
    
    def _load_from_file(self, symbol: str, timeframe: str, start: str, end: str) -> Optional[pd.DataFrame]:
        """从本地文件加载数据"""
        # 尝试多种路径格式
        paths = [
            f"/data/{symbol}_{timeframe}.csv",
            f"/data/{symbol}_{timeframe}.parquet",
            f"./data/{symbol}_{timeframe}.csv",
            f"./data/{symbol}_{timeframe}.parquet",
        ]
        
        for path in paths:
            if Path(path).exists():
                if path.endswith('.parquet'):
                    return pd.read_parquet(path)
                else:
                    return pd.read_csv(path, parse_dates=['timestamp'], index_col='timestamp')
        return None
    
    def run_single(self, 
                   symbol: str, 
                   timeframe: str, 
                   strategy_fn: Callable,
                   adaptive_controller: Optional[Any] = None,
                   config_override: Optional[Dict] = None) -> BacktestResult:
        """
        单品种单周期回测
        
        Args:
            symbol: 品种
            timeframe: 周期
            strategy_fn: 策略函数 signal = fn(tick, state) -> signal_dict or None
            adaptive_controller: 自适应控制器实例 (可选)
            config_override: 配置覆盖
            
        Returns:
            BacktestResult
        """
        # 加载数据
        df = self.load_data(symbol, timeframe, self.config.start_date, self.config.end_date)
        if df.empty:
            raise ValueError(f"无数据: {symbol} {timeframe}")
        
        # 预热期
        if len(df) < self.config.warmup_bars:
            raise ValueError(f"数据不足: {len(df)} < {self.config.warmup_bars}")
        
        # 分割预热/回测
        warmup = df.iloc[:self.config.warmup_bars]
        test_data = df.iloc[self.config.warmup_bars:]
        
        # 初始化状态
        equity = self.config.initial_equity
        peak_equity = equity
        trades = []
        equity_curve = [equity]
        drawdown_curve = [0.0]
        
        # 模拟交易
        open_positions = []
        trade_id = 0
        
        for i, (timestamp, row) in enumerate(test_data.iterrows()):
            # 构造 tick
            tick = {
                'timestamp': df.index[i + self.config.warmup_bars] if hasattr(df.index, '__getitem__') else i,
                'open': row['open'],
                'high': row['high'],
                'low': row['low'],
                'close': row['close'],
                'volume': row.get('volume', 0),
            }
            
            # 更新自适应控制器 (如果有)
            # ...
            
            # 生成信号
            signal = strategy_fn(tick, {})
            
            if signal:
                # 执行信号...
                pass
        
        # 计算结果
        result = self._calculate_results(
            symbol=symbol,
            timeframe=timeframe,
            trades=[],
            equity_curve=equity_curve,
            drawdown_curve=drawdown_curve,
            initial_equity=self.config.initial_equity
        )
        
        return result
    
    def _calculate_results(self, **kwargs) -> BacktestResult:
        """计算回测结果指标"""
        # 简化实现
        return BacktestResult(**kwargs)
    
    def run_grid_search(self,
                       param_grid: Dict[str, List],
                       strategy_fn: Callable,
                       symbols: List[str],
                       timeframes: List[str],
                       adaptive_controller: Optional[Any] = None) -> pd.DataFrame:
        """
        网格搜索参数优化
        
        Returns:
            DataFrame with columns: params + metrics
        """
        import itertools
        
        # 生成参数组合
        keys = list(param_grid.keys())
        values = list(param_grid.values())
        combinations = list(itertools.product(*values))
        
        self.logger.info(f"网格搜索: {len(combinations)} 组合 x {len(self.config.symbols)}品种 x {len(self.config.timeframes)}周期")
        
        results = []
        
        # 并行执行
        with ProcessPoolExecutor(max_workers=self.config.n_jobs) as executor:
            futures = []
            
            for combo in combinations:
                params = dict(zip(keys, combo))
                
                for symbol in self.config.symbols:
                    for tf in self.config.timeframes:
                        future = executor.submit(
                            self._run_single_backtest,
                            symbol=symbol,
                            timeframe=tf,
                            params=params,
                            strategy_fn=None  # 占位
                        )
                        futures.append((future, params.copy(), symbol, tf))
            
            for future, params, symbol, tf in futures:
                try:
                    result = future.result(timeout=300)
                    results.append({
                        **params,
                        'symbol': symbol,
                        'timeframe': tf,
                        **result.to_dict()
                    })
                except Exception as e:
                    self.logger.error(f"回测失败: {params} {symbol} {tf}: {e}")
                    results.append({
                        **params,
                        'symbol': symbol,
                        'timeframe': tf,
                        'error': str(e)
                    })
        
        df = pd.DataFrame(results)
        
        # 保存结果
        output_path = self.output_dir / f"grid_search_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.csv"
        df.to_csv(output_path, index=False)
        self.logger.info(f"网格搜索完成，结果保存至: {output_path}")
        
        return df
    
    def walk_forward_analysis(self,
                             strategy_fn: Callable,
                             train_window: int = 252,    # 训练窗口(天)
                             test_window: int = 63,      # 测试窗口(天)
                             step: int = 21,             # 滑动步长(天)
                             symbols: Optional[List[str]] = None,
                             timeframes: Optional[List[str]] = None) -> pd.DataFrame:
        """
        走出样本测试 (Walk-Forward Analysis)
        
        训练窗口 -> 优化参数 -> 测试窗口验证 -> 滑动
        """
        symbols = symbols or self.config.symbols
        timeframes = timeframes or self.config.timeframes
        
        results = []
        
        for symbol in symbols:
            for tf in timeframes:
                df = self.load_data(symbol, tf, self.config.start_date, self.config.end_date)
                if df.empty or len(df) < self.config.warmup_bars + train_window + test_window:
                    continue
                
                dates = df.index.unique()
                start_idx = self.config.warmup_bars
                
                while start_idx + train_window + test_window < len(dates):
                    train_end = start_idx + train_window
                    test_end = train_end + test_window
                    
                    train_data = df.iloc[start_idx:train_end]
                    test_data = df.iloc[train_end:test_end]
                    
                    if len(train_data) < 100 or len(test_data) < 30:
                        start_idx += step
                        continue
                    
                    # 在训练集上优化参数 (简化)
                    # best_params = self._optimize_on_train(train_data)
                    
                    # 在测试集上验证
                    # result = self._run_backtest(test_data, best_params)
                    
                    results.append({
                        'symbol': symbol,
                        'timeframe': tf,
                        'train_start': dates[start_idx],
                        'train_end': dates[train_end-1],
                        'test_start': dates[train_end],
                        'test_end': dates[test_end-1],
                        # 'params': best_params,
                        # 'metrics': result.metrics
                    })
                    
                    start_idx += step
        
        df = pd.DataFrame(results)
        output_path = self.output_dir / f"walkforward_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.csv"
        df.to_csv(output_path, index=False)
        
        return df
    
    def monte_carlo_simulation(self,
                              base_result: BacktestResult,
                              n_simulations: int = 1000,
                              confidence_levels: List[float] = [0.90, 0.95, 0.99]) -> Dict:
        """
        蒙特卡洛模拟
        
        通过重采样交易序列，估计指标分布
        """
        if not base_result.trades:
            return {}
        
        trades = base_result.trades
        pnls = [t.get('pnl_pct', 0) for t in base_result.trades]
        
        results = {metric: [] for metric in [
            'total_return', 'sharpe', 'max_drawdown', 'win_rate', 
            'profit_factor', 'expectancy'
        ]}
        
        for _ in range(n_simulations):
            # 有放回重采样
            sampled = np.random.choice(pnls, size=len(pnls), replace=True)
            
            # 计算指标
            cum_returns = np.cumsum(sampled)
            peak = np.maximum.accumulate(np.cumsum(sampled))
            dd = (np.maximum.accumulate(np.cumsum(sampled)) - np.cumsum(sampled)) / (np.maximum.accumulate(np.cumsum(sampled)) + 1e-10)
            
            results['total_return'].append(np.sum(sampled))
            results['sharpe'].append(np.mean(sampled) / (np.std(sampled) + 1e-10) * np.sqrt(252))
            results['max_drawdown'].append(np.max(dd))
            results['win_rate'].append(np.mean(np.array(sampled) > 0))
            
            wins = np.array(sampled)[np.array(sampled) > 0]
            losses = np.array(sampled)[np.array(sampled) <= 0]
            pf = abs(np.sum(wins) / np.sum(losses)) if len(losses) > 0 else np.inf
            results['profit_factor'].append(pf)
            results['expectancy'].append(np.mean(sampled))
        
        # 计算置信区间
        results_summary = {}
        for metric, values in results.items():
            values_arr = np.array(values)
            results_summary[metric] = {
                'mean': float(np.mean(values_arr)),
                'std': float(np.std(values_arr)),
                'percentiles': {
                    f'p{int(c*100)}': float(np.percentile(values_arr, c*100))
                    for c in confidence_levels
                }
            }
        
        return results_summary
    
    def parameter_sensitivity(self,
                             base_params: Dict,
                             param_ranges: Dict[str, Tuple[float, float]],
                             strategy_fn: Callable,
                             metric: str = 'sharpe',
                             n_samples: int = 50) -> pd.DataFrame:
        """
        参数敏感性分析 (单因子/多因子)
        
        Returns:
            DataFrame with sensitivity metrics
        """
        import itertools
        import random
        
        results = []
        param_names = list(param_ranges.keys())
        
        # Latin Hypercube Sampling 或随机采样
        for _ in range(n_samples):
            params = {}
            for name, (low, high) in param_ranges.items():
                if isinstance(low, int) and isinstance(high, int):
                    params[name] = random.randint(int(low), int(high))
                else:
                    params[name] = random.uniform(low, high)
            
            # 合并基础参数
            test_params = {**base_params, **params}
            
            # 运行回测 (简化)
            # result = self.run_single(..., config_override=test_params)
            
            results.append({
                **params,
                'sharpe': 0.0,  # 占位
                'return': 0.0,
                'max_dd': 0.0
            })
        
        df = pd.DataFrame(results)
        
        # 敏感性指标: 相关性、Sobol指数等
        if len(df) > 10:
            for param in param_names:
                if param in df.columns:
                    corr = df[param].corr(df['sharpe'])
                    print(f"参数 {param} 与 Sharpe 相关性: {corr:.3f}")
        
        return df
    
    def statistical_significance_test(self,
                                     result_a: BacktestResult,
                                     result_b: BacktestResult,
                                     metric: str = 'sharpe',
                                     n_bootstrap: int = 1000) -> Dict:
        """
        统计显著性检验 (Bootstrap)
        
        H0: 两策略在指标上无显著差异
        """
        trades_a = [t.get('r_multiple', 0) for t in result_a.trades]
        trades_b = [t.get('r_multiple', 0) for t in result_b.trades]
        
        if len(trades_a) < 10 or len(trades_b) < 10:
            return {"significant": False, "p_value": 1.0, "reason": "样本量不足"}
        
        # Bootstrap 差异检验
        diffs = []
        for _ in range(n_bootstrap):
            sample_a = np.random.choice(trades_a, size=len(trades_a), replace=True)
            sample_b = np.random.choice(trades_b, size=len(trades_b), replace=True)
            
            if metric == 'sharpe':
                stat_a = np.mean(sample_a) / (np.std(sample_a) + 1e-10) * np.sqrt(252)
                stat_b = np.mean(sample_b) / (np.std(sample_b) + 1e-10) * np.sqrt(252)
            elif metric == 'return':
                stat_a = np.sum(sample_a)
                stat_b = np.sum(sample_b)
            else:
                stat_a = np.mean(sample_a)
                stat_b = np.mean(sample_b)
            
            diffs.append(stat_a - stat_b)
        
        diffs_arr = np.array(diffs)
        p_value = 2 * min(
            np.mean(diffs_arr >= 0),
            np.mean(diffs_arr <= 0)
        )
        
        observed_diff = np.mean(trades_a) - np.mean(trades_b)
        
        return {
            'significant': p_value < 0.05,
            'p_value': float(p_value),
            'observed_diff': float(observed_diff),
            'ci_95': [float(np.percentile(diffs_arr, 2.5)), float(np.percentile(diffs_arr, 97.5))],
            'metric': metric
        }
    
    def generate_report(self, 
                       results: List[BacktestResult],
                       output_format: str = 'html') -> str:
        """生成回测报告"""
        if output_format == 'html':
            return self._generate_html_report(results)
        elif output_format == 'markdown':
            return self._generate_md_report(results)
        else:
            return self._generate_text_report(results)
    
    def _generate_html_report(self, results: List[BacktestResult]) -> str:
        """生成 HTML 报告"""
        html = """
        <!DOCTYPE html>
        <html>
        <head>
            <title>Backtest Report</title>
            <style>
                body { font-family: monospace; margin: 20px; }
                table { border-collapse: collapse; width: 100%; }
                th, td { border: 1px solid #ddd; padding: 8px; text-align: right; }
                th { background: #f2f2f2; text-align: left; }
                .pass { color: green; }
                .fail { color: red; }
                .summary { background: #f5f5f5; padding: 10px; margin: 10px 0; }
            </style>
        </head>
        <body>
        <h1>Backtest Report</h1>
        <p>Generated: {datetime.now()}</p>
        <div class="summary">
            <h2>Summary</h2>
            <p>Total Strategies: {len(results)}</p>
        </div>
        <table>
            <tr><th>Symbol</th><th>TF</th><th>Trades</th><th>Win%</th><th>PF</th><th>Sharpe</th><th>MaxDD%</th><th>Return%</th></tr>
        """
        for r in results:
            html += f"<tr><td>{r.symbol}</td><td>{r.timeframe}</td><td>{r.total_trades}</td>"
            html += f"<td>{r.win_rate:.1%}</td><td>{r.profit_factor:.2f}</td>"
            html += f"<td>{r.sharpe_ratio:.2f}</td><td>{r.max_drawdown_pct:.1%}</td><td>{r.total_return:.1%}</td></tr>"
        
        html += "</table></body></html>"
        return html
    
    def save_results(self, results: List[BacktestResult], prefix: str = "backtest"):
        """保存结果到文件"""
        timestamp = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
        
        # CSV
        df = pd.DataFrame([r.to_dict() for r in results])
        csv_path = self.output_dir / f"{prefix}_{timestamp}.csv"
        df.to_csv(csv_path, index=False)
        
        # JSON 详细版
        json_path = self.output_dir / f"{prefix}_{timestamp}.json"
        with open(json_path, 'w') as f:
            json.dump([r.to_dict() for r in results], f, indent=2, default=str)
        
        # HTML 报告
        html_path = self.output_dir / f"{prefix}_{timestamp}.html"
        with open(html_path, 'w') as f:
            f.write(self._generate_html_report(list(results)))
        
        self.logger.info(f"结果已保存: {csv_path}, {json_path}, {html_path}")
        
        return {
            'csv': str(csv_path),
            'json': str(json_path),
            'html': str(html_path)
        }


def create_backtest_validator(config: Optional[BacktestConfig] = None) -> BacktestValidator:
    """创建回测验证器"""
    return BacktestValidator(config)