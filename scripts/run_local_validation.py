#!/usr/bin/env python3
"""Local mechanism-validation driver: this repo orchestrates, the core repo is canonical.

Zero-copy and fail-closed by construction:

* the core tree, its expected commit, the data batch and the output directory
  are all explicit arguments -- no sibling guessing, no ``core/`` snapshot,
  no payload, no environment fallback chain;
* data source is explicit and singular: ``--source json`` (auto/parquet/
  timescale are loudly rejected, never fallen back to). Windows are read
  only through the core repo's pinned JSON batch reader -- this repo parses
  no bars itself -- then adapted
  by an explicit column mapping declared in the manifest. Wall-clock labels
  are carried unshifted (they are broker wall clock, NOT UTC; the engine's
  tz-aware contract is an encoding tag only, see manifest), gaps and NULL
  bar-minimum spreads are kept, and the bar-minimum spread is never injected
  as an execution spread;
* the engine is imported from the core tree itself, never from a renamed
  ``backtest`` package (its presence on the path is a hard failure);
* outputs are mechanism counts and fingerprints only. Money / net-R / edge
  figures from this stack are known-invalid and are not written at all.

This file is strategy-agnostic: it contains no strategy constants, thresholds
or configuration values. Engine and detector use their own defaults and the
core repo's own configuration, unmodified.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import logging
import os
import platform
import re
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# Environment allowlist, deliberately NOT a denylist of core switches.
# A denylist can only name switches someone remembered to list, and naming
# them here would also copy core-repo detail into this repo. Instead every
# key that is not a generic operating-system / shell / locale / Python /
# CI-runner key aborts the run, whatever it is called and even when its
# value is empty: switches the core reads today, switches added later,
# names built at runtime (per-symbol suffixes and the like), names held in
# registries, data-source and clock overrides, and interpreter redirection
# (PYTHONPATH, PYTHONHOME, PYTHONSTARTUP, TZ, ...) are all refused by the
# same rule, with no core key named anywhere in this repo. Values are never
# read into any artifact; only allowlisted key names are recorded.
#
# Allowed surface: a clean local environment (``env -i`` plus PATH/HOME and
# friends) and the common GitHub Actions Ubuntu runner environment -- the
# GITHUB_/RUNNER_/ACTIONS_ platform namespaces, runner-image toolchain
# homes, and setup-python's additions. The cloud workflow additionally
# invokes this driver under ``env -i`` with an explicit minimal set, so an
# unlisted future runner-image key fails closed here rather than silently
# widening the surface; widening this list is a reviewed change.
ALLOWED_ENV_EXACT = {
    # OS / shell / session
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "PWD", "OLDPWD", "SHLVL",
    "_", "TERM", "COLORTERM", "HOSTNAME", "TMPDIR", "DISPLAY", "LANG",
    "LANGUAGE", "LS_COLORS", "EDITOR", "VISUAL", "LESS", "MANPATH",
    "INFOPATH", "HOSTTYPE", "OSTYPE", "MACHTYPE", "DBUS_SESSION_BUS_ADDRESS",
    "DEBIAN_FRONTEND", "ACCEPT_EULA", "ImageOS", "ImageVersion",
    "AGENT_TOOLSDIRECTORY", "DEPLOYMENT_BASEPATH", "PERFLOG_LOCATION_SETTING",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE",
    "NODE_EXTRA_CA_CERTS", "LD_LIBRARY_PATH", "PKG_CONFIG_PATH",
    # Python (runtime only; no import redirection, no hash-seed pinning)
    "VIRTUAL_ENV", "PYTHONIOENCODING", "PYTHONDONTWRITEBYTECODE",
    "PYTHONUNBUFFERED", "pythonLocation", "Python_ROOT_DIR",
    "Python2_ROOT_DIR", "Python3_ROOT_DIR", "CONDA",
    # CI marker and runner-image toolchain homes (generic, read by no core code)
    "CI", "AZURE_EXTENSION_DIR", "CHROMEWEBDRIVER", "CHROME_BIN",
    "EDGEWEBDRIVER", "GECKOWEBDRIVER", "SELENIUM_JAR_PATH", "GRADLE_HOME",
    "M2_HOME", "MAVEN_OPTS", "ANT_HOME", "LEIN_HOME", "LEIN_JAR", "NVM_DIR",
    "VCPKG_INSTALLATION_ROOT", "SWIFT_PATH", "PHPROOT", "JULIA_DEPOT_PATH",
    "GOPATH", "GOROOT", "CARGO_HOME", "RUSTUP_HOME", "JAVA_HOME",
    "POWERSHELL_DISTRIBUTION_CHANNEL", "MSDEPLOY_PATH", "DOTNET_ROOT",
}
# Platform namespaces only. No core switch lives under any of these (proved
# by re-enumerating the core tree's env readers at the pinned commit; see
# the guard report), and a core switch cannot appear under them without
# being named like a CI/toolchain variable.
ALLOWED_ENV_PREFIXES = (
    "LC_", "XDG_", "GITHUB_", "RUNNER_", "ACTIONS_", "ANDROID_", "DOTNET_",
    "HOMEBREW_", "PIPX_", "CONDA_", "JAVA_HOME_", "GOROOT_", "BOOST_ROOT_",
)
_CREDENTIAL_LIKE = re.compile(
    r"TOKEN|SECRET|PASSWORD|PASSWD|PASSPHRASE|CREDENTIAL|COOKIE|DSN|"
    r"API_?KEY|PRIVATE|WEBHOOK", re.IGNORECASE)
_FULL_SHA = re.compile(r"^[0-9a-f]{40}$")

ADAPTER_DECLARATION = {
    "time": "time_wall label carried unshifted; broker wall clock, NOT UTC. "
            "tz-aware 'UTC' tag is the engine's encoding contract only "
            "(known defect M-02), no offset applied, no DST rule claimed",
    "open/high/low/close": "bid OHLC as returned, unchanged",
    "volume": "tickvol (tick volume, not real volume); renamed only because "
              "the engine requires the column",
    "spread_points_min": "bar-internal minimum spread in points, cost lower "
                         "bound only; kept as its own column, NOT injected "
                         "as execution spread; NULLs preserved",
    "gaps": "retained, never filled",
}


class GuardError(RuntimeError):
    pass


def forbidden_env_present(env) -> list[str]:
    """Every present key outside the platform allowlist (names only).

    Presence is what counts: an empty value is still an override someone
    set, so ``KEY=`` is refused exactly like ``KEY=1``.
    """
    return sorted(k for k in env
                  if k not in ALLOWED_ENV_EXACT
                  and not k.startswith(ALLOWED_ENV_PREFIXES))


def env_snapshot(env) -> dict:
    """Safe artifact record: allowlisted key names, never any value.

    Credential-like allowlisted names (the CI runtime token family) are
    counted, not named, so the artifact carries no credential shape at all.
    """
    bad = set(forbidden_env_present(env))
    allowed = sorted(k for k in env if k not in bad)
    named = [k for k in allowed if not _CREDENTIAL_LIKE.search(k)]
    return {"allowlisted_keys_present": named,
            "credential_like_allowlisted_keys_present_count":
                len(allowed) - len(named),
            "forbidden_env_present": []}


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def canonical_sha256(obj) -> str:
    return hashlib.sha256(
        json.dumps(obj, sort_keys=True, ensure_ascii=False, default=str).encode()
    ).hexdigest()


def _git(repo: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-C", str(repo), *args], text=True, stderr=subprocess.DEVNULL).strip()


def repo_state(repo: Path) -> dict:
    return {"path": str(repo), "head": _git(repo, "rev-parse", "HEAD"),
            "branch": _git(repo, "rev-parse", "--abbrev-ref", "HEAD"),
            "porcelain": _git(repo, "status", "--porcelain")}


def check_guards(core: Path, expect_sha: str, env) -> dict:
    """G0 guards. Refuse or pass only -- never repair, fall back or guess."""
    bad = forbidden_env_present(env)
    if bad:
        raise GuardError("environment keys outside the platform allowlist "
                         f"present (names only): {bad}")
    # A pin that accepts a prefix (or the empty string) pins nothing: the
    # expected core commit must be one full lowercase SHA, checked before
    # the tree is even looked at, and then equal to HEAD exactly.
    if not _FULL_SHA.fullmatch(expect_sha or ""):
        raise GuardError("--expect-core-sha must be a full 40-character "
                         "lowercase hex commit SHA")
    for rel in ("sd_trading_system/__init__.py", "research/clean_model", "config.yaml", ".git"):
        if not (core / rel).exists():
            raise GuardError(f"core root missing {rel}")
    core_state, self_state = repo_state(core), repo_state(ROOT)
    if expect_sha != core_state["head"]:
        raise GuardError(f"core HEAD {core_state['head']} != expected {expect_sha}")
    if core_state["porcelain"] or self_state["porcelain"]:
        raise GuardError("working tree not clean (core or driver repo)")
    if (ROOT / "core").exists() or (ROOT / "backtest").exists():
        raise GuardError("core/ snapshot or renamed backtest/ package present; zero-copy only")
    return {"core": core_state, "driver_repo": self_state,
            "env": env_snapshot(env)}


def artifact_repo_state(state: dict) -> dict:
    """Hashes/counts only: no absolute path, no porcelain file names."""
    return {"head": state["head"], "branch": state["branch"],
            "clean": not state["porcelain"]}


# Arguments whose values are filesystem locations. The artifact records
# that they were declared, never where they pointed.
_PATH_FLAGS = {"--core-root": "<core-root>", "--data-root": "<data-root>",
               "--json-manifest": "<json-manifest>", "--out-dir": "<out-dir>"}


def artifact_argv(argv) -> list[str]:
    out, skip = [], None
    for i, arg in enumerate(argv):
        if i == 0:
            out.append(Path(arg).name)
        elif skip is not None:
            out.append(skip)
            skip = None
        elif arg in _PATH_FLAGS:
            out.append(arg)
            skip = _PATH_FLAGS[arg]
        elif "=" in arg and arg.split("=", 1)[0] in _PATH_FLAGS:
            flag = arg.split("=", 1)[0]
            out.append(f"{flag}={_PATH_FLAGS[flag]}")
        elif Path(arg).is_absolute():
            out.append("<path>")
        else:
            out.append(arg)
    return out


def config_hashes(core: Path) -> dict:
    files = [core / "config.yaml"] + sorted((core / "config").rglob("*.yaml"))
    per_file = {str(p.relative_to(core)): sha256_file(p) for p in files if p.is_file()}
    return {"combined_sha256": canonical_sha256(per_file), "files": per_file}


def loaded_core_modules(core: Path) -> dict:
    out = {}
    for name, mod in sorted(sys.modules.items()):
        f = getattr(mod, "__file__", None)
        if (f and Path(f).resolve().is_relative_to(core)
                and not Path(f).resolve().is_relative_to(core / ".venv")
                and Path(f).suffix == ".py"):
            out[name] = {"path": str(Path(f).resolve().relative_to(core)),
                         "sha256": sha256_file(Path(f))}
    return out


def adapt(series, start: datetime, end: datetime):
    """Explicit column adapter (see ADAPTER_DECLARATION). Half-open window."""
    import pandas as pd

    bars = [b for b in series.bars() if start <= b.key.open_wall.value < end]
    if not bars:
        raise GuardError(f"no bars in window for {series.symbol} {series.provenance.timeframe}")
    df = pd.DataFrame({
        "time": pd.DatetimeIndex([b.key.open_wall.value for b in bars]).tz_localize("UTC"),
        "open": [b.open for b in bars], "high": [b.high for b in bars],
        "low": [b.low for b in bars], "close": [b.close for b in bars],
        "volume": [b.tickvol for b in bars],
        "spread_points_min": pd.array([b.spread_points_min for b in bars], dtype="Int64"),
    })
    gaps = [g for g in series.gaps() if start <= g.after_open.value < end]
    info = {
        "rows_in_window": len(bars),
        "first_wall": bars[0].key.open_wall.iso(), "last_wall": bars[-1].key.open_wall.iso(),
        "gap_segments_in_window": len(gaps),
        "gap_missing_nominal_bars_in_window": sum(g.missing_nominal_bars for g in gaps),
        "null_spread_in_window": sum(b.spread_points_min is None for b in bars),
        "window_fingerprint": canonical_sha256(
            [[b.key.open_wall.iso(), b.open, b.high, b.low, b.close, b.tickvol,
              b.spread_points_min] for b in bars]),
        "source": getattr(series.provenance, "source", None),
        "windows": [{"file": w.file, "index": w.index, "rows": w.rows,
                     "bytes": w.bytes, "sha256": w.sha256,
                     "content_sha256": w.content_sha256}
                    for w in getattr(series.provenance, "windows", ())],
        "gap_ledger_sha256": canonical_sha256(
            [[g.after_open.iso(), g.before_open.iso(), g.missing_nominal_bars,
              g.gap_seconds] for g in series.gaps()]),
        "gap_segments_total": len(series.gaps()),
        "file": series.provenance.file, "file_sha256": series.provenance.sha256,
        "file_rows": series.provenance.rows, "file_bytes": series.provenance.bytes,
        "file_first_wall": series.provenance.first_wall.iso(),
        "file_last_wall": series.provenance.last_wall.iso(),
        "file_missing_spread": series.provenance.missing_spread,
    }
    return df, info


def shadow_ledger_counts(bt) -> dict:
    db = getattr(bt, "_shadow_db", None)
    if not db or not Path(db).is_file():
        return {"present": False}
    out: dict = {"present": True, "tables": {}}
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        for (table,) in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
            cols = [r[1] for r in con.execute(f"PRAGMA table_info({table})")]
            rows = con.execute(f"SELECT * FROM {table}").fetchall()
            # Hashes/counts only: the ledger schema itself (column names)
            # is core detail and never lands in a shareable artifact; its
            # count and hash still pin exactly which schema produced this.
            entry = {"rows": len(rows), "column_count": len(cols),
                     "columns_sha256": canonical_sha256(cols),
                     "rows_sha256": canonical_sha256(sorted(map(str, rows)))}
            if "status" in cols:
                entry["by_status"] = dict(con.execute(
                    f"SELECT status, COUNT(*) FROM {table} GROUP BY status"))
            out["tables"][table] = entry
    finally:
        con.close()
    return out


def mechanism_counts(bt, symbol: str) -> dict:
    matcher = getattr(bt, "matcher", None)
    trades = list(getattr(matcher, "trades", []) or [])
    positions = list(getattr(matcher, "positions", []) or [])
    return {
        "order_stats": dict(getattr(bt, "order_stats", {}) or {}),
        "pending_stats": {k: v for k, v in dict(getattr(bt, "pending_stats", {}) or {}).items()
                          if isinstance(v, (int, float, str))},
        "pending_open": len(getattr(bt, "pending", []) or []),
        "matcher_trades": len(trades),
        "matcher_positions": len(positions),
        "matcher_trades_sha256": canonical_sha256(trades),
        "live_gate_blocked": dict(getattr(matcher, "live_gate_blocked", {}) or {}),
        "htf_lock_rejections": getattr(bt, "htf_lock_rejections", None),
        "max_concurrent_pending": getattr(bt, "max_concurrent_pending", None),
        "active_pois_at_end": len((getattr(getattr(bt, "pipeline", None),
                                           "active_pois", {}) or {}).get(symbol, [])),
        "shadow_path_ok": bool(getattr(bt, "shadow_path_ok", False)),
        "shadow_ledger": shadow_ledger_counts(bt),
        "m1_bars_seen_by_engine": getattr(bt, "m1_bars", None),
    }


def write_result(out_dir: Path, result: dict) -> Path:
    """The only path to a success artifact, gated.

    A run whose shadow path failed to assemble is a failed batch, not a
    result with a warning in it: it raises here, before the output
    directory is created, so no ``result.json`` exists to be mistaken for
    a completed run. Probe mode assembles no engine and has no such gate.
    """
    if result.get("mode") == "run":
        counts = result.get("counts") or {}
        if counts.get("shadow_path_ok") is not True:
            raise GuardError("shadow_path_ok is not True; assembly failed, "
                             "whole batch FAIL, no success artifact")
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "result.json"
    out_file.write_text(json.dumps(result, ensure_ascii=False, indent=2,
                                   default=str), encoding="utf-8")
    return out_file


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__)
    # One legal value on purpose: the source of every run is in argv and in
    # the artifact, and a second source would need an explicit reviewed
    # change here -- auto/parquet/timescale exit nonzero via choices.
    ap.add_argument("--source", required=True, choices=("json",))
    ap.add_argument("--core-root", required=True)
    ap.add_argument("--expect-core-sha", required=True)
    ap.add_argument("--data-root", required=True)
    ap.add_argument("--batch-id", required=True)
    ap.add_argument("--json-manifest", required=True,
                    help="sanitized derived JSON manifest (core repo or asset copy)")
    ap.add_argument("--json-manifest-sha256", required=True)
    ap.add_argument("--symbol", required=True)
    ap.add_argument("--start-wall", required=True, help="naive broker wall ISO, inclusive")
    ap.add_argument("--end-wall", required=True, help="naive broker wall ISO, exclusive")
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--mode", choices=("probe", "run"), required=True)
    ap.add_argument("--label", required=True)
    return ap


def main() -> int:
    args = build_parser().parse_args()
    logging.basicConfig(level=logging.WARNING,
                        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    core = Path(args.core_root).resolve()
    out_dir = Path(args.out_dir).resolve()
    start, end = datetime.fromisoformat(args.start_wall), datetime.fromisoformat(args.end_wall)
    if start.tzinfo or end.tzinfo or not start < end:
        raise GuardError("window must be naive wall clock, start < end")
    if out_dir.exists() and any(out_dir.iterdir()):
        raise GuardError(f"output directory exists and is not empty: {out_dir}")
    state = check_guards(core, args.expect_core_sha, os.environ)
    if importlib.util.find_spec("backtest") is not None:
        raise GuardError("a top-level 'backtest' package is importable; renamed engine refused")

    sys.path.insert(0, str(core))
    os.chdir(core)  # core code reads some paths relatively; declared in manifest
    t0 = time.monotonic()

    from research.clean_model.data8002 import JsonBatchRef, SymbolScope, load_json_batch
    from research.clean_model.types import WallTimeframe
    import sd_trading_system
    from sd_trading_system.testing.dual_track_backtester import DualTrackBacktester

    engine_file = Path(sys.modules[DualTrackBacktester.__module__].__file__).resolve()
    for label, p in (("package", Path(sd_trading_system.__file__).resolve()),
                     ("engine", engine_file)):
        if not p.is_relative_to(core):
            raise GuardError(f"{label} imported from outside core root: {p}")
    blob = subprocess.check_output(
        ["git", "-C", str(core), "show",
         f"{state['core']['head']}:{engine_file.relative_to(core)}"])
    if hashlib.sha256(blob).hexdigest() != sha256_file(engine_file):
        raise GuardError("engine file differs from the pinned core commit blob")

    tfs = (WallTimeframe.M15, WallTimeframe.M1, WallTimeframe.H1, WallTimeframe.H4)
    series = load_json_batch(
        JsonBatchRef(Path(args.data_root).resolve(), args.batch_id,
                     Path(args.json_manifest).resolve(), args.json_manifest_sha256),
        scope=SymbolScope.PRODUCTION_FIVE, symbols=(args.symbol,), timeframes=tfs)
    frames, data_info = {}, {}
    for tf in tfs:
        frames[str(tf)], data_info[str(tf)] = adapt(series[(args.symbol, tf)], start, end)

    result = {
        "kind": "mechanism_only_local_validation",
        "label": (Path(args.label).name if Path(args.label).is_absolute()
                  else args.label),
        "mode": args.mode, "symbol": args.symbol,
        "window_wall_half_open": [args.start_wall, args.end_wall],
        "decision_tf": "M15", "match_frame": "M1", "htf_inputs": ["H1", "H4"],
        "assembly": "engine/detector own defaults; core config unmodified; "
                    "no warmup beyond the declared window; no cost/exit arms",
        "money_net_r_edge": "INVALID for this stack and deliberately not produced",
        # Hashes/counts only: locations are declared by role, never by
        # absolute path, and the environment by allowlisted names only.
        "repos": {"core": artifact_repo_state(state["core"]),
                  "driver_repo": artifact_repo_state(state["driver_repo"])},
        "cwd": "<core-root>",
        "argv": artifact_argv(sys.argv),
        "python": sys.version, "platform": platform.platform(),
        "generated_at_host_utc": datetime.now(timezone.utc).isoformat(),
        "env": state["env"], "forbidden_env_present": [],
        "pythonpath_set": False,
        "engine": {"module": DualTrackBacktester.__module__,
                   "file": str(engine_file.relative_to(core)),
                   "sha256": sha256_file(engine_file),
                   "equals_pinned_commit_blob": True},
        "config": config_hashes(core),
        "data": {"source": args.source, "root": "<data-root>",
                 "batch_id": args.batch_id,
                 "json_manifest": Path(args.json_manifest).name,
                 "json_manifest_sha256": args.json_manifest_sha256,
                 "scope": "production_five",
                 "adapter": ADAPTER_DECLARATION, "frames": data_info},
        "seed": "deterministic (no random process driven; validation Monte Carlo not called)",
    }

    if args.mode == "run":
        from sd_trading_system.config.detector_factory import build_detection_config
        from sd_trading_system.config.yaml_config_loader import SystemAppConfig
        from sd_trading_system.core.advanced_zone_detector import AdvancedZoneDetector

        app = SystemAppConfig.load_from_yaml(str(core / "config.yaml"))
        cfg = dict(getattr(app.global_settings, "dual_track_system", {}) or {})
        cfg["_app_config"] = app
        cfg["ltf_timeframe"] = "M15"
        gs = app.global_settings
        det_cfg = build_detection_config(
            getattr(gs, "paper_trading", None) or getattr(gs, "paper", None),
            getattr(gs, "detector_tuning", None) or getattr(gs, "detector", None))
        detector = AdvancedZoneDetector(config=det_cfg)
        bt = DualTrackBacktester(cfg, detector, app_config=app)
        bt.router.config = app
        result["detector_file"] = str(
            Path(sys.modules[AdvancedZoneDetector.__module__].__file__).resolve()
            .relative_to(core))
        t_run = time.monotonic()
        bt.run_backtest(symbol=args.symbol, df_15m=frames["M15"], df_1m=frames["M1"],
                        df_h1=frames["H1"], df_h4=frames["H4"], htf_passes=True)
        result["engine_seconds"] = round(time.monotonic() - t_run, 3)
        result["counts"] = mechanism_counts(bt, args.symbol)
        result["validation_report_callable"] = callable(getattr(bt, "validation_report", None))

    post = {"core": repo_state(core), "driver_repo": repo_state(ROOT)}
    result["repos_after"] = {"core": artifact_repo_state(post["core"]),
                             "driver_repo": artifact_repo_state(post["driver_repo"])}
    result["tree_drift_during_run"] = bool(
        post["core"]["porcelain"] or post["driver_repo"]["porcelain"]
        or post["core"]["head"] != state["core"]["head"])
    result["loaded_core_modules"] = loaded_core_modules(core)
    result["total_seconds"] = round(time.monotonic() - t0, 3)
    out_file = write_result(out_dir, result)  # shadow gate lives here
    print(json.dumps({"out": out_file.name, "label": result["label"],
                      "rows": {k: v["rows_in_window"] for k, v in data_info.items()},
                      "counts": result.get("counts"),
                      "engine_seconds": result.get("engine_seconds"),
                      "tree_drift_during_run": result["tree_drift_during_run"]},
                     ensure_ascii=False, default=str))
    return 3 if result["tree_drift_during_run"] else 0


if __name__ == "__main__":
    sys.exit(main())
