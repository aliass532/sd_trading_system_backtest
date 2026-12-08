#!/usr/bin/env bash
# 打包并加密"核心算法载荷"（主仓代码 + 回测引擎），供 CI 解密运行。
# 用法: CORE=/root/sd_trading_system BT=/root/sd_trading_system_backtest ./scripts/pack_payload.sh <输出路径>
# 前置: 环境变量 PAYLOAD_KEY 必须是 GitHub 仓库 secret PAYLOAD_KEY 的值（同一把钥匙）。
set -euo pipefail
CORE="${CORE:-/root/sd_trading_system}"
BT="${BT:-/root/sd_trading_system_backtest}"
OUT="${1:-payload_v1.15.3.tar.gz.enc}"
: "${PAYLOAD_KEY:?必须设置 PAYLOAD_KEY（与 GitHub secret 同值）}"

TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
cp -r "$CORE/sd_trading_system" "$TMP/"
cp -r "$CORE/config" "$TMP/"
cp "$CORE/config.yaml" "$TMP/"
cp "$CORE/requirements.txt" "$TMP/"
# 回测引擎源码取自主仓（canonical），不是本仓库
cp -r "$CORE/sd_trading_system/testing" "$TMP/bt_src"
python3 - "$TMP" <<'PY'
import pathlib, shutil, sys
t = pathlib.Path(sys.argv[1])
dst = t / "backtest"; dst.mkdir(exist_ok=True)
src = t / "bt_src"
for f, n in [("dual_track_backtester.py","engine.py"), ("spread_helper.py","spread_helper.py"),
             ("replay_feed.py","replay_feed.py"), ("shadow_bridge_host.py","shadow_bridge_host.py"),
             ("backtest_order_sink.py","backtest_order_sink.py"),
             ("backtest_validation_report.py","validation_report.py")]:
    shutil.copy(src / f, dst / n)
shutil.copy(t / "sd_trading_system/simulation/execution_model.py", dst / "execution_model.py")
shutil.copy(t / "sd_trading_system/risk/adaptive/backtest_validator.py", dst / "backtest_validator.py")
(dst / "__init__.py").write_text('from backtest.engine import DualTrackBacktester\n__all__ = ["DualTrackBacktester"]\n')
shutil.rmtree(src)
for p in list(dst.rglob("*.py")):
    s = p.read_text()
    for old, new in {
        "sd_trading_system.testing.dual_track_backtester": "backtest.engine",
        "sd_trading_system.testing.spread_helper": "backtest.spread_helper",
        "sd_trading_system.testing.replay_feed": "backtest.replay_feed",
        "sd_trading_system.testing.shadow_bridge_host": "backtest.shadow_bridge_host",
        "sd_trading_system.testing.backtest_order_sink": "backtest.backtest_order_sink",
        "sd_trading_system.testing.backtest_validation_report": "backtest.validation_report",
        "sd_trading_system.simulation.execution_model": "backtest.execution_model",
        "sd_trading_system.risk.adaptive.backtest_validator": "backtest.backtest_validator",
    }.items():
        s = s.replace(f"from {old} import", f"from {new} import")
    p.write_text(s)
PY
find "$TMP" -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true
# ⚠️ 压缩包必须写到 TMP **之外** —— 否则 tar 会把自己也打进去（"file changed as we read it"）
WORK=$(mktemp -d); trap 'rm -rf "$TMP" "$WORK"' EXIT
tar -czf "$WORK/payload.tar.gz" -C "$TMP" .
openssl enc -aes-256-cbc -pbkdf2 -iter 200000 -salt -in "$WORK/payload.tar.gz" -out "$OUT" -pass "env:PAYLOAD_KEY"
echo "已生成: $OUT ($(du -h "$OUT" | cut -f1))"
