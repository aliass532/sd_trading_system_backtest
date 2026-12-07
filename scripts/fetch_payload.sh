#!/usr/bin/env bash
# 取回并解密核心载荷到 ./core（本地开发/排查用；CI 在 workflow 内联完成同样步骤）。
# 用法: PAYLOAD_KEY=<密钥> ./scripts/fetch_payload.sh
set -euo pipefail
: "${PAYLOAD_KEY:?必须设置 PAYLOAD_KEY（与 GitHub secret 同值）}"
TAG="${TAG:-data-2026-12-06}"
mkdir -p /tmp/pl core
# 用 REST 直连下载（gh 各版本 flag 不一致，且私有仓需 token）
: "${GH_TOKEN:?必须设置 GH_TOKEN（有 repo 读取权限的 PAT）}"
ASSET_ID=$(curl -sS -H "Authorization: Bearer $GH_TOKEN" \
  "https://api.github.com/repos/aliass532/sd_trading_system_backtest/releases/tags/$TAG" \
  | python3 -c "import sys,json;print([a['id'] for a in json.load(sys.stdin)['assets'] if a['name'].startswith('payload')][0])")
curl -sSL -H "Authorization: Bearer $GH_TOKEN" -H "Accept: application/octet-stream" \
  "https://api.github.com/repos/aliass532/sd_trading_system_backtest/releases/assets/$ASSET_ID" \
  -o /tmp/pl/payload_v1.13.3.tar.gz.enc
openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 \
  -in /tmp/pl/payload_v1.13.3.tar.gz.enc -out /tmp/pl/payload.tar.gz -pass env:PAYLOAD_KEY
tar -xzf /tmp/pl/payload.tar.gz -C core
rm -f /tmp/pl/payload.tar.gz
echo "已解包到 $(pwd)/core:"; ls core | tr '\n' ' '; echo
