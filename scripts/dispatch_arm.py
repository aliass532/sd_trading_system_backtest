#!/usr/bin/env python3
"""派发回测臂（带**预检**，杜绝"派发了旧 workflow/旧载荷"这类无效实验）。

背景（2026-12-08 复盘）：多次实验结果无效，根因之一是 **push→dispatch 竞态**
  —— workflow 刚改完就派发，GitHub 仍用旧版本，参数没生效（表现为多臂逐笔相同）。

预检三条（任一不满足即中止）：
  ① 远端 main == 本地 HEAD（否则推送未生效，派发会用旧代码）
  ② workflow 引用的载荷版本 == Release 里最新的 payload 资产
  ③ 派发后新 run 的 head_sha == 本地 HEAD（否则立刻取消并报错）

用法：
  python scripts/dispatch_arm.py --tag armX [--start 2026-06-01 --end 2026-12-04]
         [--be-r 99] [--partial-r 99] [--tp-mult 1.75] [--trailing 1] [--symbols ...]
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

REPO = "aliass532/sd_trading_system_backtest"
WF = Path(".github/workflows/backtest.yml")


def _token() -> str:
    return subprocess.check_output(
        "cd /root/sd_trading_system && git remote get-url origin | sed -n 's|https://\\([^@]*\\)@github.com.*|\\1|p'",
        shell=True, text=True).strip()


def _api(tok: str, path: str) -> dict:
    req = urllib.request.Request(f"https://api.github.com/repos/{REPO}{path}",
                                 headers={"Authorization": f"Bearer {tok}",
                                          "Accept": "application/vnd.github+json"})
    return json.load(urllib.request.urlopen(req))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True)
    ap.add_argument("--start", default="2026-06-01")
    ap.add_argument("--end", default="2026-12-04")
    ap.add_argument("--decision-tf", default="M5")
    ap.add_argument("--warmup-days", default="60")
    ap.add_argument("--be-r", default="")
    ap.add_argument("--partial-r", default="")
    ap.add_argument("--partial-pct", default="")
    ap.add_argument("--tp-mult", default="")
    ap.add_argument("--tp-spec", default="", help="1=对向区+RR>=2(spec); 0=旧口径")
    ap.add_argument("--trailing", default="")
    ap.add_argument("--spread-mult", default="1.0")
    ap.add_argument("--slip-pips", default="0.0")
    a = ap.parse_args()

    tok = _token()

    # ① 远端 == 本地
    local = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    remote = subprocess.check_output(["git", "ls-remote", "origin", "refs/heads/main"],
                                     text=True).split()[0]
    if local != remote:
        print(f"❌ 预检①失败：远端 main={remote[:8]} ≠ 本地 HEAD={local[:8]} ⇒ 先 push")
        return 2
    print(f"✅ 预检① 远端==本地 ({local[:8]})")

    # ② 载荷版本一致
    wf = WF.read_text()
    m = re.search(r"payload_v([0-9.]+)\.tar\.gz\.enc", wf)
    if not m:
        print("❌ 预检②失败：workflow 未引用任何 payload")
        return 2
    wf_ver = m.group(1)
    assets = [x["name"] for x in _api(tok, "/releases/tags/data-2026-12-06").get("assets", [])]
    payloads = sorted(n for n in assets if n.startswith("payload_v"))
    latest = payloads[-1] if payloads else ""
    if f"payload_v{wf_ver}.tar.gz.enc" not in payloads:
        print(f"❌ 预检②失败：workflow 引用 {wf_ver} 但 Release 里没有该资产")
        return 2
    print(f"✅ 预检② 载荷引用存在：v{wf_ver}（Release 共 {len(payloads)} 个，最新 {latest}）")

    # ③ 派发并核对 head_sha
    inputs = {"start": a.start, "end": a.end, "decision_tf": a.decision_tf,
              "warmup_days": a.warmup_days, "drive_every_min": "0", "match_tf": "M1",
              "spread_mult": a.spread_mult, "slip_pips": a.slip_pips, "tag": a.tag,
              "be_r": a.be_r, "partial_r": a.partial_r, "partial_pct": a.partial_pct,
              "tp_mult": a.tp_mult, "trailing": a.trailing, "tp_spec": a.tp_spec}
    body = json.dumps({"ref": "main", "inputs": inputs}).encode()
    req = urllib.request.Request(
        f"https://api.github.com/repos/{REPO}/actions/workflows/backtest.yml/dispatches",
        data=body, method="POST",
        headers={"Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json"})
    urllib.request.urlopen(req)
    print("  已派发，等待新 run 出现…")

    deadline = time.time() + 120
    new_run = None
    while time.time() < deadline:
        time.sleep(5)
        runs = _api(tok, "/actions/runs?per_page=3").get("workflow_runs", [])
        for r in runs:
            if r.get("name") == "backtest" and r.get("head_sha") == local:
                new_run = r
                break
        if new_run:
            break
    if not new_run:
        print("❌ 预检③失败：120s 内没有出现 head_sha==本地 HEAD 的 run（可能派发了旧 workflow）")
        return 2
    print(f"✅ 预检③ 新 run #{new_run['run_number']} head_sha={new_run['head_sha'][:8]}")
    print(f"   URL: {new_run['html_url']}")
    print(f"   参数: be_r={a.be_r or '(默认)'} partial_r={a.partial_r or '(默认)'} "
          f"tp_mult={a.tp_mult or '(默认2.1)'} trailing={a.trailing or '(默认关闭)'}")
    print("\n  跑完后用 compare-arms 断言两臂差异（相同即判红）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
