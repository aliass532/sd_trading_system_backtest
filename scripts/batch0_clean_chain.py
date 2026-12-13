#!/usr/bin/env python3
"""Batch 0 clean-chain driver helpers: freeze gate, passthrough, ledger IO.

This repo orchestrates; the core repo is canonical for every meaning.
Nothing here parses bars, validates a declaration's semantics, knows a
strategy value, or computes a statistic.

BT0-01, said plainly: this tree is not clean by pretending the old stack
is absent.  Every script is classified -- frozen old stack, the isolated
mechanism probe, or new chain -- an unclassified script is red, a frozen
file going missing is red (frozen is not deleted; deletion is a separate
ruling that must also update this registry), and only the new chain is
scanned for old-stack imports.  The mechanism probe
(``run_local_validation.py``) does import the old engine: that is exactly
why it carries isolation markers, produces mechanism counts only, and may
not be imported by the new chain.  Static limits: computed module names
(string concatenation, decoding, ``getattr`` with a computed name) and
callables handed in by a caller are not caught.

BT0-02: a declaration passes through as a file name plus a verified hash.
Its semantics are validated in the core repo; pins never arrive through a
dispatch input here either -- the caller names a committed file and the
hash it must have.

BT0-04: ledger rows are built and validated by the core repo; the driver
only lands them, in a ledger file separate from any result artifact, so
registering a run cannot change a guard artifact's hash.  The driver
checks the hash chain it is appending to and nothing about the row's
meaning.  No existing driver is wired to this yet: the mechanism probe's
behaviour and artifacts are unchanged in this batch, and the new-chain
driver that will call this is a later batch.
"""
from __future__ import annotations

import ast
import hashlib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

NEW_CHAIN = {"scripts/batch0_clean_chain.py"}
# The probe imports the old engine on purpose; these markers are what keep
# it a mechanism probe instead of a backtest, and losing one is red.
MECHANISM_PROBE_ISOLATED = {
    "scripts/run_local_validation.py": (
        "mechanism_only_local_validation",
        "INVALID for this stack and deliberately not produced",
    ),
}
FROZEN_OLD = {
    "scripts/compare_arms.py", "scripts/dispatch_arm.py",
    "scripts/fetch_payload.sh", "scripts/merge_slices.py",
    "scripts/pack_payload.sh", "scripts/report_summary.py",
    "scripts/run_backtest.py", "scripts/validate_report.py",
}

_BANNED_PREFIXES = (
    "sd_trading_system.testing", "sd_trading_system.replay",
    "sd_trading_system.simulation", "sd_trading_system.data_pipeline.market_store",
    "scripts.ops.tp_replay", "tp_replay", "dual_track_backtester",
    "replay_feed", "market_store", "backtest", "run_local_validation",
    "run_backtest", "compare_arms", "dispatch_arm", "merge_slices",
    "report_summary", "validate_report",
)
_BANNED_CALLS = {"__import__", "import_module", "eval", "exec", "compile"}
_BANNED_MODULES = ("importlib", "runpy", "pkgutil")


class CleanChainError(RuntimeError):
    pass


def _banned(name: str) -> bool:
    return any(name == p or name.startswith(p + ".")
               for p in _BANNED_PREFIXES + _BANNED_MODULES)


def check_new_chain_source(source: str, *, filename: str = "<memory>") -> list:
    """Old-stack contact in one new-chain source text, naming the module."""
    problems = []
    # This file is the registry: it must spell the banned names to ban
    # them, so its literals are exempt while its imports and calls are not.
    is_registry = Path(filename).name == "batch0_clean_chain.py"
    for node in ast.walk(ast.parse(source, filename=filename)):
        if isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names = [node.module] + [f"{node.module}.{a.name}"
                                     for a in node.names if a.name != "*"]
            if any(a.name == "*" for a in node.names):
                problems.append(f"{filename}:{node.lineno}: star import")
        else:
            names = []
        for name in names:
            if _banned(name):
                problems.append(f"{filename}:{node.lineno}: old-stack import {name}")
        if isinstance(node, ast.Call):
            leaf = ast.unparse(node.func).rsplit(".", 1)[-1]
            if leaf in _BANNED_CALLS:
                problems.append(f"{filename}:{node.lineno}: dynamic loading {leaf}")
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) \
                and not is_registry and _banned(node.value):
            problems.append(f"{filename}:{node.lineno}: "
                            f"old-stack module literal {node.value!r}")
    return problems


def check_freeze_gate(root: Path = ROOT) -> list:
    """Classify every script; scan the new chain; verify the probe markers."""
    problems = []
    scripts = {f"scripts/{p.name}" for p in (root / "scripts").iterdir()
               if p.suffix in (".py", ".sh")}
    classified = NEW_CHAIN | FROZEN_OLD | set(MECHANISM_PROBE_ISOLATED)
    for name in sorted(scripts - classified):
        problems.append(f"{name}: unclassified script (new chain, isolated "
                        "probe or frozen old stack must be declared)")
    for name in sorted(classified - scripts):
        problems.append(f"{name}: classified but missing (frozen is not deleted)")
    for name in sorted(NEW_CHAIN & scripts):
        problems.extend(check_new_chain_source(
            (root / name).read_text(encoding="utf-8"), filename=name))
    for name, markers in MECHANISM_PROBE_ISOLATED.items():
        if name in scripts:
            text = (root / name).read_text(encoding="utf-8")
            for marker in markers:
                if marker not in text:
                    problems.append(f"{name}: isolation marker missing: {marker!r}")
    return problems


def declaration_ref(path, expected_sha256: str) -> dict:
    """Passthrough only: a committed file and the hash it must have."""
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256 or ""):
        raise CleanChainError("declaration hash must be a full sha256 digest")
    path = Path(path)
    if not path.is_file():
        raise CleanChainError(f"declaration file missing: {path.name}")
    actual = hashlib.sha256(path.read_bytes()).hexdigest()
    if actual != expected_sha256:
        raise CleanChainError("declaration file hash does not match the declared pin")
    return {"declaration_file": path.name, "declaration_sha256": actual}


def _canonical_sha256(obj) -> str:
    return hashlib.sha256(json.dumps(
        obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    ).hexdigest()


def append_ledger_row(path, row: dict) -> dict:
    """Land one core-built ledger row, separate from any result artifact.

    Chain linkage and the row's own hash are checked; the row's meaning
    is the core repo's, and a row that does not chain onto the file it is
    being appended to refuses instead of forking the ledger.
    """
    path = Path(path)
    if path.name == "result.json":
        raise CleanChainError("the ledger is its own file; registering a run "
                              "must not touch a guard result artifact")
    if not isinstance(row, dict) \
            or not {"previous_record_sha256", "record_sha256"} <= set(row):
        raise CleanChainError("ledger row has no hash chain keys")
    body = {k: v for k, v in row.items() if k != "record_sha256"}
    if _canonical_sha256(body) != row["record_sha256"]:
        raise CleanChainError("ledger row hash does not match its content")
    existing = []
    if path.exists():
        existing = [json.loads(line) for line in
                    path.read_text(encoding="utf-8").splitlines() if line.strip()]
    tail = existing[-1]["record_sha256"] if existing else None
    if row["previous_record_sha256"] != tail:
        raise CleanChainError("ledger row does not chain onto this file's tail "
                              "(edited history, a missing row, or the wrong book)")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(row, sort_keys=True, ensure_ascii=False) + "\n")
    return {"ledger_file": path.name, "rows": len(existing) + 1,
            "record_sha256": row["record_sha256"]}
