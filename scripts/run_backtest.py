#!/usr/bin/env python3
"""阶段 7c 驱动: 把**采集数据库(TimescaleDB)** 接入**专用回测模块** `testing/dual_track_backtester.py`。

## 为什么需要本文件(取证结论)
`DualTrackBacktester.run_backtest(symbol, df_15m, df_1m, pip_size, spread_pips, df_h1, df_h4)` 只接受
**DataFrame** —— 它自己不读库 ✗; 而根目录那批 `run_*_backtest.py` 全是 `np.random/np.sin/date_range`
造的**合成行情** ✗(跑出来无意义) ⇒ 全仓**缺少"喂真实数据"的驱动** ⇒ 本文件即补这个缺口(阶段 7c)。

## 设计纪律(沿用项目既有铁律)
· **复用而非重写**: 取数只调 `data_pipeline.market_store.load`(自带 DB→Parquet 回退 ✓
  且是"禁第二份 SQL"的既有权威入口 ✓), 绝不自己写第二条 SQL ✗
· **时间口径单一权威 (v0.46.14 更新)**: 库内 `ts` 的时间基**必须实测**(`market_store.detect_timebase`,
  按"最新 bar 标签 vs 此刻"判定), 不得写死常量 —— 实测本库为**真 UTC**(lead≈-53s) ⇒ 不位移;
  若实测为源端墙钟(BKT)则减该小时数。写死 `-3h` 会在"库已是 UTC"时凭空错 3 小时、DST 后错 1 小时 ✗
  (skill `timebase-and-freshness-integrity` §1/§2/§5e); 判定不出 ⇒ **报错退出**, 禁猜 ✓
· **取不到必须响亮**: 两条路都取不到 ⇒ 抛错, 绝不用空 DataFrame 冒充"暂无数据" ✗
· **只读**: 本文件不改任何生产代码, 只读库 + 调回测模块 ✓

## 用法
    # ① 只验"数据库是否真的接进来了"(推荐先跑这个)
    TIMESCALE_DSN=... python3 scripts/backtest_from_db.py --probe --symbol EURUSD

    # ② 真跑回测(区间可选; 不传则用库里全部)
    TIMESCALE_DSN=... python3 scripts/backtest_from_db.py --symbol EURUSD \
        --start 2026-07-01 --end 2026-09-18
"""
from __future__ import annotations

import argparse
import pathlib as _pathlib
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _core_root() -> Path:
    """**主仓根目录**（本仓库只做驱动，配置/核心代码都在主仓）。

    解析顺序：`SD_CORE_ROOT` 环境变量 → `./core`（CI 用 actions/checkout 到 core/）
    → 本仓库自身（本地单仓调试）。
    """
    env = os.getenv("SD_CORE_ROOT", "").strip()
    if env and (Path(env) / "config.yaml").exists():
        return Path(env)
    for cand in (ROOT / "core", ROOT.parent / "sd_trading_system"):
        if (cand / "config.yaml").exists():
            return cand
    return ROOT


CORE_ROOT = _core_root()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("BacktestFromDB")

#: 回测模块要求的列(`run_backtest` docstring 明示: time/open/high/low/close/volume)
REQUIRED_COLS = ("time", "open", "high", "low", "close", "volume")


def _load_env_dsn_via_store() -> None:
    """委托给 `market_store.load_env_dsn` (注入点唯一 ✓; 见 v0.46.14)。"""
    from sd_trading_system.data_pipeline import market_store as ms

    ms.load_env_dsn()


def _load_env_dsn() -> None:
    """从仓库内 `.env` 兜底注入 DSN(非密键之外的值只做进程内使用, 不打印 ✗)。

    ⚠️ 只读键名/长度自证, **绝不打印 DSN 内容**。
    """
    if os.environ.get("TIMESCALE_DSN"):
        return
    env_file = ROOT / "deploy" / "data-fetcher" / ".env"
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8", errors="ignore").splitlines():
        if line.startswith("TIMESCALE_DSN="):
            os.environ["TIMESCALE_DSN"] = line.split("=", 1)[1].strip()
            logger.info("DSN 已从 deploy/data-fetcher/.env 注入(长度 %d, 内容不打印 ✓)",
                        len(os.environ["TIMESCALE_DSN"]))
            return


def load_frames(symbol: str, start=None, end=None, match_tf: str = "M1",
                allow_file_fallback: bool = True) -> dict:
    """从采集数据库取 4 个周期(复用 market_store ✓ 单一取数权威 ✓)。

    `match_tf`: A 栈逐 bar 撮合帧。**券商 M1 历史上限 ≈100 天** ⇒ 长区间(如 1 年)不可能有 M1 ✗
    ⇒ 当 match_tf != "M1" 时 M1 **非必需**(响亮提示后跳过 ✓ 不静默 ✗);
       而 match_tf 本身取不到数据 ⇒ 仍**响亮抛错**(禁静默 ✓)。
    """
    from sd_trading_system.data_pipeline import market_store as ms

    if not ms.db_available():
        logger.warning("⚠️ market_store.db_available()=False ⇒ 将走 Parquet 回退; 若两者皆无会抛错 ✓")
    logger.info("取数源: %s | DSN=%s | 文件回退=%s | 严格模式=%s",
                "TimescaleDB(直连 8050)" if ms.db_available() else "Parquet 副本",
                ms.mask_dsn(ms.resolve_dsn()), allow_file_fallback,
                os.getenv("MARKET_DB_STRICT", "1"))
    frames = {}
    for tf in ("M15", "M5", "M1", "H1", "H4"):
        df = ms.load(symbol, tf, start=start, end=end,
                     allow_file_fallback=allow_file_fallback)
        if df is None or len(df) == 0:
            if tf == "M1" and match_tf != "M1":
                logger.warning(
                    "⚠️ [%s M1] 该区间无 M1(券商历史上限≈100 天) ⇒ 本次撮合帧=%s ⇒ **无需 M1** ✓ 已跳过"
                    "(精度已声明: 撮合颗粒度 M15 ✓)", symbol, match_tf)
                continue
            raise RuntimeError(
                f"❌ [{symbol} {tf}] 采集库与离线副本都取不到数据 ⇒ 不上报'暂无数据'(禁静默 ✗); "
                "请先确认采集器在跑 / DSN / 区间"
            )
        missing = [c for c in REQUIRED_COLS if c not in df.columns]
        if missing:
            raise RuntimeError(f"❌ [{symbol} {tf}] 缺少回测模块要求的列 {missing} ⇒ 当前列={list(df.columns)}")
        frames[tf] = df
    if match_tf not in frames:
        raise RuntimeError(
            f"❌ [{symbol} {match_tf}] **撮合帧**取不到数据 ⇒ 无法回测(禁静默 ✓); "
            "请确认区间是否在采集覆盖内")
    return frames


def to_utc(frames: dict) -> dict:
    """把库内 `ts` 换算为**真实 UTC** —— 偏移取**实测**值 (v0.46.14), 不再写死常量。

    纪律依据 (skill `timebase-and-freshness-integrity` §1/§2/§5e): 库内标签可能
    **真 UTC** 或 **源端墙钟(BKT)** 且可能口径混存 ⇒ 硬编码 `-3h` 在"库已是 UTC"时会
    **凭空错 3 小时**, 在 DST 切换后同样错 1 小时。故:
      ① 先用 `market_store.detect_timebase()` 实测 (比"最新 bar 标签"与"此刻");
      ② offset=0 ⇒ **不位移**; offset=N ⇒ 减 N 小时; 判不了 ⇒ **报错退出** (禁猜 ✗);
      ③ 生效值 + 证据打进日志 (可复核)。
    """
    import pandas as pd

    from sd_trading_system.data_pipeline import market_store as ms

    # ★ 2026-12-06（云端回测）：无 DB（CI 用 Parquet）时必须允许**文件回退**，
    #   否则 detect_timebase 因读不到库而直接判死 ⇒ 云端回测无法启动
    #   （实测 CI 报错: 取样失败 (未回退文件副本)）。
    _no_db = not (os.getenv("TIMESCALE_DSN", "").strip())
    tb = ms.detect_timebase("EURUSD", "M1", allow_file_fallback=_no_db)
    off = tb.get("offset_hours")
    # ★ 显式覆盖必须先于 None 检查 —— 否则"实测失败"时这个逃生口**永远走不到**,
    #   而它恰恰只在失败时最需要 (实测: 周末/采集滞后 ⇒ lead 非整数小时 ⇒ 判不了 ⇒ 直接中止,
    #   操作员无法用文档承诺的 MARKET_TS_OFFSET_HOURS 继续做对照实验 ✗)。
    #   语义区分严格保留: 显式覆盖 = **操作员断言**(响亮留痕 ✓), 无覆盖时仍 fail-closed(禁猜 ✓)。
    env_off = os.getenv("MARKET_TS_OFFSET_HOURS")
    if env_off not in (None, ""):
        try:
            forced = float(env_off)
        except ValueError:
            raise RuntimeError(f"❌ MARKET_TS_OFFSET_HOURS 非法: {env_off!r}") from None
        if off is None:
            logger.warning(
                "⚠️ 时间基**实测失败** (%s) ⇒ 采用显式强制值 %+.2fh (操作员断言, 非自动猜测) ✓",
                tb.get("evidence"), forced)
        else:
            logger.warning("时间基偏移被环境变量强制为 %+.2fh (实测为 %+.2fh) ⇒ 仅用于对照实验 ✓",
                           forced, off)
        off = forced
    if off is None:
        raise RuntimeError(f"❌ 无法判定库内时间基 ⇒ 拒绝猜测 (禁静默错时) ✗: {tb.get('evidence')}")
    logger.info("时间基实测: %s ⇒ 用 %+.2fh 换算真实 UTC (证据: %s)", tb.get("symbol"),
                off, tb.get("evidence"))

    for tf, df in frames.items():
        t = pd.to_datetime(df["time"])
        naive = t.dt.tz_localize(None) if getattr(t.dt, "tz", None) is not None else t
        shifted = naive - pd.Timedelta(hours=off)
        # 必须回填时区: 引擎/生产口径用 **tz-aware UTC** ⇒ 留 naive 会引发
        # "Invalid comparison between dtype=datetime64[us] and Timestamp" ✗
        df["time"] = pd.DatetimeIndex(shifted).tz_localize("UTC")
        frames[tf] = df
    logger.info("时间口径已换算: 库内标签 → 真实 UTC(减 %.2fh, 实测口径) ✓", off)
    return frames


def _db_counts(symbol: str, start, end) -> dict:
    """库侧权威对账 (只读, 有界): 各周期在该窗口内的行数。不可用 ⇒ 返回 {} 并记录原因。"""
    out: dict = {}
    dsn = os.environ.get("TIMESCALE_DSN") or ""
    if not dsn:
        return out
    try:
        import psycopg  # noqa: PLC0415
        with psycopg.connect(dsn, connect_timeout=8) as conn:
            with conn.cursor() as cur:
                cur.execute("set statement_timeout='30s'")
                for tf in ("M15", "M5", "M1", "H1", "H4"):
                    sql = "select count(*) from klines where symbol=%s and timeframe=%s"
                    params: list = [symbol, tf]
                    if start:
                        sql += " and ts >= %s"
                        params.append(start)
                    if end:
                        sql += " and ts <= %s"
                        params.append(end)
                    cur.execute(sql, params)
                    out[tf] = int(cur.fetchone()[0])
    except Exception as exc:  # noqa: BLE001
        logger.warning("⚠️ 库侧对账失败(不影响取数, 但**无法证明**数据来自库): %r", exc)
    return out


def probe(symbol: str, frames: dict, start=None, end=None) -> bool:
    """打印**接入自证**并返回 db_confirmed (False ⇒ 数据来自本机 Parquet 镜像 ✗)。

    配方要求(见 SKILL `references/db-backed-backtest-driver.md` §3): 必须同时打印
    `dsn 已配置` + `db_available` + 各周期行数/首末时间, 且行数要与**库侧 count**对账 ——
    否则"没报错"会被误当成"接上了", 而实际读的是陈旧镜像(实测过) ✗。
    """
    import pandas as pd  # noqa: PLC0415

    from sd_trading_system.data_pipeline import market_store as ms  # noqa: PLC0415
    _dsn_ok = bool(ms.dsn())
    _db_ok = bool(ms.db_available())
    print(f"\n===== 数据库接入自证 · {symbol} =====")
    print(f"  dsn 已配置={_dsn_ok} | db_available={_db_ok}")
    if not _db_ok:
        d = _pathlib.Path(str(ms.data_dir()))
        files = sorted(d.glob(f"{symbol}_*.parquet")) if d.exists() else []
        mt = max((f.stat().st_mtime for f in files), default=0.0)
        import time as _t  # noqa: PLC0415
        print(f"  ⚠️ DB 不可用 ⇒ 本次数据来自**本机 Parquet 镜像**: {d} "
              f"({len(files)} 文件, 最新 mtime={_t.strftime('%Y-%m-%d %H:%M', _t.localtime(mt)) if mt else 'n/a'})")
        print("     ⚠️ 镜像可能整体陈旧 ⇒ 结论不得当作'采集库口径' ✗")
    rows = {}
    for tf, df in frames.items():
        t = pd.to_datetime(df["time"])
        rows[tf] = len(df)
        print(f"  {tf:4s}: {len(df):>7d} 根 | {t.min()} → {t.max()} | 列={','.join(df.columns[:8])}")
    if _db_ok:
        auth = _db_counts(symbol, start, end)
        if auth:
            print("  ---- 库侧对账 (权威 count, 同窗口):")
            bad = []
            for tf, n in auth.items():
                got = rows.get(tf)
                mark = "✓" if got is not None and abs(got - n) <= max(5, n * 0.02) else "⚠️"
                if mark == "⚠️" and got is not None:
                    bad.append(f"{tf}: 驱动 {got} vs 库 {n}")
                print(f"    {tf:4s}: 驱动 {got if got is not None else '-':>7} | 库 {n:>7} {mark}")
            if bad:
                print("    ⚠️ 对账偏差超 2% ⇒ 先查取数口径(时间窗/单位)再读结论: " + "; ".join(bad))
        else:
            print("  ---- 库侧对账: 跳过 (无法连库; 仅 db_available=True 不足以证明同源)")
    print("  ⇒ 数据已就绪 ✓(用 --probe 到此为止 / 去掉 --probe 执行回测)\n")
    return _db_ok


def ms_mask() -> str:
    """日志用 DSN (口令打码, 绝不打印明文 ✗)。"""
    from sd_trading_system.data_pipeline import market_store as ms

    return ms.mask_dsn(ms.resolve_dsn())


def _apply_source(source: str) -> str:
    """裁定并落地数据源 (v0.46.14); 返回实际生效的源。

    · `timescale`: 强制采集库 (**直连 8050**, 不经 ssh ✓)。DSN 解析不到 ⇒ 立刻退出 (禁静默换源 ✗),
      并强制 `MARKET_DB_STRICT=1` (窗口读失败/缺口 ⇒ 报错, 不返回残缺数据)。
    · `parquet`: 强制本机文件副本 (清 DSN + 关分项兜底) —— 云端 Actions 的口径 ✓。
    · `auto`: 有 DSN 走库, 无则文件 (默认; CI 里 DSN 为空 ⇒ 行为与历史完全一致 ✓)。
    """
    import os

    from sd_trading_system.data_pipeline import market_store as ms

    if source == "timescale":
        if not ms.resolve_dsn():
            logger.error("❌ --source timescale 但解析不到 DSN (TIMESCALE_DSN / 分项皆空) "
                         "⇒ 退出 (禁静默换源 ✗); 可先跑 --probe 验连通 ✓")
            raise SystemExit(2)
        os.environ.setdefault("MARKET_DB_STRICT", "1")
        return "timescale"
    if source == "parquet":
        os.environ["TIMESCALE_DSN"] = ""
        os.environ["MARKET_DSN"] = ""
        os.environ["MARKET_DB_DIRECT"] = "0"
        return "parquet"
    return "timescale" if ms.resolve_dsn() else "parquet"


def main() -> int:
    ap = argparse.ArgumentParser(description="从采集数据库(TimescaleDB)驱动专用回测模块")
    ap.add_argument("--spread-mult", type=float, default=1.0,
                    help="成本压力: 点差乘数(默认 1.0 中性 ✓ 零行为变更)")
    ap.add_argument("--slip-pips", type=float, default=0.0,
                    help="成本压力: 入场额外滑移(pips, 默认 0 ✓)")
    ap.add_argument("--no-strict-costs", dest="strict_costs", action="store_false",
                    help="★A/B 对照专用: 关闭严格成本模型(佣金合约/滑点量纲/TP 成交价) "
                         "⇒ 复现修复前口径; 默认**开启**(审计修复 M2/M3)。"
                         "关闭臂的结论不得用于决策 ✗")
    ap.set_defaults(strict_costs=True)
    ap.add_argument("--tag", default="", help="结果文件臂标签(A/B 区分 ✓)")
    ap.add_argument("--out-dir", default="", help="报告输出目录(默认 reports/; 不可写则 /data/backtest_reports)")
    ap.add_argument("--warmup-days", type=int, default=0,
                    help="预热天数: 交易从 --start 开始，但检测器额外喂这么久的历史"
                         "(实盘 M15 预热 17,280 根≈120 天; 0=不预热=旧行为)")
    ap.add_argument("--drive-every-min", type=int, default=0,
                    help="管线驱动节拍(分钟): 0=只按15m bar驱动(旧行为); 1=每分钟驱动(与实盘同构)")
    ap.add_argument("--config", default="", help="配置路径(A/B 用仓库外配置; 默认=仓库 config.yaml ✓)")
    ap.add_argument("--decision-tf", default="M15", choices=["M5", "M15"],
                    help="**决策周期**(建单/结构扫描层)。默认 M15 ✓ 零行为变更;"
                         " M5=与生产 M5 通道对齐(券商 M5 深度足够) ⇒ 用于验证 M5 层策略 ✓")
    ap.add_argument("--match-tf", default="M1", choices=["M5", "M15", "M1", "H1", "H4"],
                    help="A 栈逐 bar **撮合帧**: M1=最精细(受券商 M1 上限≈100 天限制 ✓);"
                         " M15/M30=粗一档但可覆盖数年 ⇒ 长区间回测须显式指定, **并在报告中声明精度下降** ✓")
    ap.add_argument("--symbol", default="EURUSD")
    ap.add_argument("--start", default=None, help="起始(含), 如 2026-07-01")
    ap.add_argument("--end", default=None, help="结束(含), 如 2026-09-18")
    ap.add_argument("--probe", action="store_true", help="只验数据接入, 不跑回测")
    ap.add_argument("--allow-fallback", action="store_true",
                    help="允许在采集库不可用时用本机 Parquet 镜像继续 (默认**拒绝**, 防静默陈旧)")
    ap.add_argument("--htf-passes", type=int, default=1, help="HTF 通道开关(1=允许 H1/H4 ✓)")
    ap.add_argument("--source", default="auto", choices=["auto", "timescale", "parquet"],
                    help="数据源: auto(有 DSN 走采集库=直连 8050, 无则 Parquet ✓ 默认) / "
                         "timescale(强制采集库, 取不到就**报错**, 绝不静默换源 ✗) / parquet(强制文件)")
    args = ap.parse_args()

    # ★★ 2026-12-06（拆分仓库）：核心代码内部按**相对路径**读 `config.yaml`
    #   （`scalp_risk_manager.create_scalp_risk_manager` 等），因此必须让 CWD = 主仓根。
    #   同时先把 `--out-dir` 绝对化，避免 chdir 后产物落到主仓里。
    _abs_out = os.path.abspath(args.out_dir) if getattr(args, "out_dir", "") else ""
    if _abs_out:
        args.out_dir = _abs_out
    if str(CORE_ROOT) != os.getcwd():
        os.chdir(CORE_ROOT)

    _load_env_dsn()
    src = _apply_source(args.source)
    logger.info("★ 数据源裁定: --source=%s ⇒ 实际=%s (DSN=%s)", args.source, src,
                ms_mask())
    frames = to_utc(load_frames(args.symbol, args.start, args.end, args.match_tf,
                                allow_file_fallback=(src != "timescale")))
    db_ok = probe(args.symbol, frames, args.start, args.end)
    if not db_ok and not args.allow_fallback:
        logger.error(
            "❌ 采集库不可用 (db_available=False) 且未给 --allow-fallback ⇒ **拒绝出结论** ✗"
            " (本机 Parquet 镜像是静态快照, 可能整体陈旧 ⇒ 结论无法归因到'采集库口径')")
        return 2
    if args.probe:
        return 0

    # ── 真跑回测: 构造检测器(唯一工厂 ✓) + 专用回测模块 ✓ ──
    from sd_trading_system.config.yaml_config_loader import SystemAppConfig
    from backtest.engine import DualTrackBacktester

    app = SystemAppConfig.load_from_yaml(args.config or str(CORE_ROOT / "config.yaml"))
    cfg = dict(getattr(app.global_settings, "dual_track_system", {}) or {})
    cfg["_app_config"] = app  # 供回测模块取 symbol_routing / symbol_config 权威 ✓
    # ⚠️ v0.46.15: 回测器内部原**硬编码** load_from_yaml("config.yaml") ⇒ `--config` 只影响本脚本
    #   自建的检测器, **进不到网关/风控/闸门** ⇒ A/B 两臂报告逐字节相同(A/B 形同虚设 ✗)。
    #   现显式注入 ⇒ `--config` 真正贯穿全链路 ✓
    cfg["ltf_timeframe"] = args.decision_tf  # 决策周期(默认 M15) ⇒ 回测器 ltf_timeframe 与之一致 ✓

    from sd_trading_system.config.detector_factory import build_detection_config
    from sd_trading_system.core.advanced_zone_detector import AdvancedZoneDetector

    gs = app.global_settings
    paper_cfg = getattr(gs, "paper_trading", None) or getattr(gs, "paper", None)
    det_tune = getattr(gs, "detector_tuning", None) or getattr(gs, "detector", None)
    det_cfg = build_detection_config(paper_cfg, det_tune)
    # keyword-only config= (记忆中的坑: 位置传参会静默赋给 atr_period) ✓
    detector = AdvancedZoneDetector(config=det_cfg)
    logger.info("检测器已由唯一工厂构造 ✓ (DetectionConfig -> AdvancedZoneDetector(config=...)) ✓")

    if detector is None:
        logger.error("❌ 工厂返回 None(未构造出检测器) ⇒ 中止(不用空检测器冒充 ✓)")
        return 2

    bt = DualTrackBacktester(cfg, detector, profile_mode=False,
                            spread_mult=args.spread_mult, slip_pips=args.slip_pips,
                            strict_costs=bool(getattr(args, "strict_costs", True)),
                            app_config=app)      # ★ 注入 ⇒ --config 贯穿闸门链/风控/成本 ✓
    bt.router.config = app                   # 兜底同源 (router 若在构造期已用默认配置)
    if getattr(args, "drive_every_min", 0) and args.drive_every_min > 0:
        bt.drive_every_min = int(args.drive_every_min)
        logger.info("🔁 [驱动节拍] 每 %d 分钟驱动一次管线（实盘同构; 0=仅 15m bar）", bt.drive_every_min)
    # ★ 预热：检测器需要长历史（实盘 17,280 根 M15）才能产出与实盘同量级的区。
    #   实现：HTF 帧起点前移 warmup_days，交易起点仍是 --start（预热期不下单）。
    _trade_start = None
    if getattr(args, "warmup_days", 0) and args.warmup_days > 0:
        import datetime as _dt
        _s = _dt.date.fromisoformat(str(args.start)[:10]) - _dt.timedelta(days=int(args.warmup_days))
        # load_frames 的真实签名: (symbol, start, end, match_tf, allow_file_fallback)
        frames = to_utc(load_frames(args.symbol, _s.isoformat(), args.end, args.match_tf,
                                    allow_file_fallback=(src != "timescale")))
        _trade_start = str(args.start)
        logger.info("🔥 [预热] HTF 历史起点前移至 %s（交易仍从 %s 开始）", _s, args.start)
    bt.run_backtest(
        symbol=args.symbol,
        df_15m=frames[args.decision_tf],   # 决策周期帧(M15 或 M5) ✓
        df_1m=frames["M1"],
        df_h1=frames.get("H1"),
        df_h4=frames.get("H4"),
        trade_start=_trade_start,
        htf_passes=bool(args.htf_passes),
    )
    # v0.32.1: 回测入口必须带"诚实性章节"(守卫 v0.30.28 的本意 ✓); 访问器按 A 栈真契约
    try:
        bt.print_report()
        bt.matcher.print_report()
        bt.matcher.print_money_report()
    except Exception as exc:
        logger.warning("报告打印失败(不掩盖): %r", exc)
    if hasattr(bt, "print_validation_report"):
        bt.print_validation_report()          # 诚实性章节(成交挂载/样本/前提) ✓
    report = bt.get_money_report() if hasattr(bt, "get_money_report") else {}
    # v0.32.1 诚实性章节必须**进入落盘结果**(v0.30.28 守卫本意 ✓)
    import json as _json
    validation = bt.validation_report() if hasattr(bt, "validation_report") else None
    # ★ 审计修复 (2026-09-24): 该守卫此前**从未生效** —— validation_report 只存在于
    #   VirtualOrderMatcher ⇒ 对 bt 的 hasattr 恒 False ⇒ 章节静默为 None, 产物只有数字 ✗
    #   现: ① 已在 DualTrackBacktester 补委派 ② 此处**缺失即响亮报错并标记**(禁静默 ✓)
    if not validation:
        logger.error("❌ [诚实性章节] 缺失/为空 ⇒ 该产物**不合格**(不得只交数字 ✗); "
                     "请检查 matcher.validation_report 与 build_validation_report")
    # ★ 审计修复 (2026-09-24): 影子/桥接路径是否真的装配成功**必须随产物落盘** ——
    #   该路径是实盘成交的唯一来源; 未装配时「结论不可迁移」, 不能只留日志 ✗
    _sp = bool(getattr(bt, "shadow_path_ok", False))
    if not _sp:
        logger.error("❌ [影子/桥接路径] 未装配成功 ⇒ 该产物**不可用于实盘迁移**"
                     "(影子漏斗与桥接成交未模拟)")
    # ── 实验指纹（版本 / 出场参数 / 成本 / 数据规模）──────────────────────────
    # ★ 2026-12-08: CI 用的是**本仓**的 run_backtest.py（不是主仓脚本）⇒ 指纹必须在此实现，
    #   否则 workflow 的"指纹门"会把所有报告判红（实测 #35 全 5 品种失败）。
    _provenance = {}
    try:
        import subprocess as _sp2  # noqa: PLC0415
        _provenance["version"] = str(getattr(__import__("sd_trading_system"), "version", "?"))
        _provenance["git"] = _sp2.check_output(
            ["git", "-C", str(_pathlib.Path(__file__).resolve().parents[1]),
             "describe", "--tags", "--always", "--dirty"],
            text=True, stderr=_sp2.DEVNULL).strip()
    except Exception:  # noqa: BLE001
        pass
    _provenance["exit_arm"] = {k: os.getenv(k, "") for k in (
        "BT_EXIT_BE_R", "BT_EXIT_PARTIAL_R", "BT_EXIT_PARTIAL_PCT", "BT_EXIT_TRAILING",
        "ZONE_TP_FALLBACK_MULT", "ZONE_TP_DISP_ANCHOR", "ZONE_TP_USE_DETECTOR_OPP")}
    _provenance["cost"] = {"commission_rate": os.getenv("BT_COMMISSION_RATE") or "",
                           "swap_usd_per_lot_night": os.getenv("BT_SWAP_USD_PER_LOT_NIGHT") or ""}
    try:
        _provenance["rows"] = {k: int(len(v)) for k, v in (frames or {}).items() if v is not None}
    except Exception:  # noqa: BLE001
        _provenance["rows"] = {}
    result = {"symbol": args.symbol, "start": args.start, "end": args.end,
              # ★ 2026-09-24: 证据 schema —— 2 = 必带诚实性章节 + 影子/桥接装配标记
              #   (CI 门按此判定; 旧产物无此字段 ⇒ 不追溯, 但仍计入统计 ✓)
              "evidence_schema": 2,
              "money_report": report, "validation": validation,
              "validation_missing": (not bool(validation)), "shadow_path_ok": _sp,
              "provenance": _provenance,
              # ★ 2026-12-08（P2 对账）: 影单生命周期计数 —— 与实盘"建单数"直接对账
              #   （实盘 EURUSD 224 张/月；回测若只报成交数会被误读为"量少 10 倍"）
              "order_stats": dict(getattr(bt, "order_stats", {}) or {})}
    # ★★ 2026-12-05 修复：容器内 `/app` 为只读（进程非 root）⇒ 原实现
    #   `out_dir.mkdir(exist_ok=True)` 直接 PermissionError，**回测跑完却拿不到报告**。
    #   现：优先 `--out-dir` / `BT_OUT_DIR`；默认 `reports/` 不可写则退到 `/data/backtest_reports`（可写卷）。
    _od = str(getattr(args, "out_dir", "") or os.getenv("BT_OUT_DIR", "") or "").strip()
    # ★ 容器内实测：`/data` **只读**（root 所有），`/app/data` 可写（sdtrader）
    #   ⇒ 回退顺序必须把 /app/data 放前，否则两条候选都不可写（实测踩过）。
    _cands = ([_pathlib.Path(_od)] if _od else []) + [ROOT / "reports",
                                                     ROOT / "data" / "backtest_reports",
                                                     _pathlib.Path("/tmp/backtest_reports")]
    out_dir = None
    for _c in _cands:
        try:
            _c.mkdir(parents=True, exist_ok=True)
            _probe = _c / ".write_probe"
            _probe.write_text("ok", encoding="utf-8")
            _probe.unlink(missing_ok=True)
            out_dir = _c
            break
        except Exception as _e:
            logger.warning("⚠️ [输出目录] %s 不可写(%s) ⇒ 尝试下一个", _c, type(_e).__name__)
    if out_dir is None:
        raise RuntimeError("❌ 无任何可写的报告输出目录（尝试: %s）" % ", ".join(str(c) for c in _cands))
    if out_dir != ROOT / "reports":
        logger.info("📁 [输出目录] 使用 %s（默认 reports/ 不可写）", out_dir)
    # P0-2: 文件名含臂标签(默认取 config 目录名) ⇒ A/B 两臂不再互相覆盖 ✗

    _arm = str(args.tag or "").strip()

    if not _arm and args.config:

        _arm = _pathlib.Path(args.config).resolve().parent.name

    out_file = out_dir / ("backtest_from_db_" + str(args.symbol) + "_" + str(args.start)

                          + (("_" + _arm) if _arm else "") + ".json")
    out_file.write_text(_json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    logger.info("结果已落盘: %s (含 validation 章节 ✓)", out_file)
    print(f"\n===== {args.symbol} 回测报告 =====")
    for k, v in (report or {}).items():
        print(f"  {k}: {v}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
