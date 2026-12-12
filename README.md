# sd_trading_system_backtest

`sd_trading_system` 的**回测子系统**（从主仓拆出）。

## 为什么独立

- 回测是 CPU 密集（单次 6 个月 M5 ≈ 数十分钟），不该占用实盘主机；
- 云端 GitHub Actions 可 `matrix` 并行 5 品种，**对实盘零影响**；
- 数据以 **Parquet 快照**（Release 资产）提供，CI 无需访问内网数据库。

## 组成

| 文件 | 作用 |
|---|---|
| `backtest/engine.py` | 双轨回测引擎（驱动主仓的 pipeline/router/shadow_engine）|
| `backtest/shadow_bridge_host.py` | 影子单→实盘的桥接宿主（虚拟券商）|
| `backtest/execution_model.py` | 执行/成本模型（点差、滑点）|
| `backtest/backtest_validator.py` | 结果验证（样本量/成本现实性/蒙特卡洛）|
| `scripts/run_backtest.py` | CLI 驱动（Parquet 或 DB 取数）|

**核心交易逻辑不在此仓库**：区域检测、管线、路由、影子单全部来自主仓（通过 PYTHONPATH 引入）。

## 核心算法加密（重要）

本仓库是**公开的**，因此**不含任何策略源码**：

| 内容 | 位置 |
|---|---|
| 工作流 / CLI / 依赖清单 | 本仓库（明文）|
| 区域检测、管线、路由、影子单、回测引擎 | **AES-256 加密载荷**（Release 资产 `payload_v1.12.0.tar.gz.enc`）|

CI 用仓库 secret `PAYLOAD_KEY` 解密后运行，明文只在 runner 内存/临时盘上短暂存在。

**重新打包**（主仓代码有改动时）：

```bash
PAYLOAD_KEY=<与 GitHub secret 同值> ./scripts/pack_payload.sh payload_v1.12.0.tar.gz.enc
gh release upload data-2026-12-06 payload_v1.12.0.tar.gz.enc --clobber
```

## 本地运行（两步）

```bash
# ① 解包核心载荷（需 PAYLOAD_KEY / GH_TOKEN）
PAYLOAD_KEY=<密钥> GH_TOKEN=<PAT> ./scripts/fetch_payload.sh
# ② 跑回测（PYTHONPATH 指向 core/）
MARKET_DATA_DIR=$PWD/data PYTHONPATH=$PWD/core python scripts/run_backtest.py ...
```

> 主仓 `sd_trading_system` 的 `scripts/backtest_from_db.py` 会**自动委派**到本仓库执行
> （找不到本仓库时回退主仓副本并告警）。

## 旧节：本地运行

```bash
git clone --depth 1 --branch v1.12.0 https://github.com/aliass532/sd_trading_system.git core
export PYTHONPATH="$PWD/core:$PWD"
export MARKET_DATA_DIR="$PWD/data"; export TIMESCALE_DSN=""

python scripts/run_backtest.py --symbol EURUSD --source parquet --allow-fallback \
  --decision-tf M5 --start 2026-06-01 --end 2026-12-04 --warmup-days 60 \
  --tag baseline --out-dir reports
```

## 云端运行

Actions → `backtest` → Run workflow（参数：`start/end/decision_tf/warmup_days`）。
数据来自本仓库 Release 的 `sd_market_data.tar.gz`。

## JSON 数据链与旧栈冻结（2026-12-13）

回测数据改为 JSON：新验证驱动 `scripts/run_local_validation.py` 只有
`--source json` 一个合法源（`auto`/`parquet`/`timescale` 响亮拒绝，无任何
回退），行情只经主仓单一权威读者读分窗 JSON.gz，本仓不解析 bar、不含策略
源码/常数/凭据。正式回测去 GitHub 云端，本地仅通过性验证。

旧栈**冻结**：`scripts/run_backtest.py`、旧 workflows
（`backtest`/`determinism`/`compare-arms`）、旧载荷与旧数据资产不扩展、
不给它加 `json` 选项、不产可引用数字；删除须独立理由逐项裁决。新云端
workflow `json-validation.yml` 在核心来源/资产/样本裁决前 fail-closed。
