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
callables handed in by a caller are not caught.  Bindings are
resolved, so aliases/from-imports are not a way around it (R3).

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
_BANNED_MODULES = ("importlib", "runpy", "pkgutil", "subprocess", "pty",
                   "multiprocessing", "ctypes")
# Process spawning in ordinary spellings (R2/R3: subprocess, aliased and
# from-imported os.system/exec, pty.spawn running an old script were
# green).  The new chain spawns nothing.
_DANGEROUS = {"os.system", "os.popen", "os.posix_spawn", "os.posix_spawnp",
              "os.fork", "os.startfile"}
_OLD_LEAVES = {name.rsplit(".", 1)[-1] for name in _BANNED_PREFIXES} | \
    {"testing", "replay", "simulation"}


class CleanChainError(RuntimeError):
    pass


def _banned(name: str) -> bool:
    return any(name == p or name.startswith(p + ".")
               for p in _BANNED_PREFIXES + _BANNED_MODULES)


def _literal_is_old(value: str) -> bool:
    """A literal naming an old module/script, path spellings included."""
    if any(value == p or value.startswith(p + ".") for p in _BANNED_PREFIXES):
        return True
    # Token-bounded leaf, with or without .py: "python scripts/run_backtest.py",
    # "run_backtest", "x/tp_replay.py" -- but not a longer identifier.
    return any(re.search(rf"(?<![0-9A-Za-z_]){re.escape(name)}(?:\\.py)?"
                         r"(?![0-9A-Za-z_])", value) for name in _OLD_LEAVES)


def _dotted(node) -> str:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
    return ".".join(reversed(parts))


def _dangerous(resolved: str) -> bool:
    return resolved in _DANGEROUS or resolved.startswith(("os.exec", "os.spawn"))


def check_new_chain_source(source: str, *, filename: str = "<memory>") -> list:
    """Old-stack contact in one new-chain source text, naming the module.

    Import bindings are resolved first (R3, as the core ``_boundaries``
    gate already did): aliases and from-imports of process functions are
    the same functions, a dangerous reference is red whether or not this
    file calls it, and an old module/script literal is red wherever it
    sits, not only inside a call.  Docstrings are prose, not literals.
    Registry assignments may spell the banned names only in this gate
    file itself.  Computed names remain the stated static limit.
    """
    problems = []
    tree = ast.parse(source, filename=filename)
    is_gate = Path(filename).resolve() == Path(__file__).resolve() \
        or filename == "scripts/batch0_clean_chain.py"
    registry = ("NEW_CHAIN", "MECHANISM_PROBE_ISOLATED", "FROZEN_OLD",
                "_BANNED_PREFIXES", "_BANNED_MODULES", "_OLD_LEAVES")
    exempt = {id(n) for node in ast.walk(tree) if is_gate
              and isinstance(node, ast.Assign) and any(
                  isinstance(x, ast.Name) and x.id in registry
                  for x in node.targets)
              for n in ast.walk(node)}
    for node in ast.walk(tree):          # docstrings are not executable
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef,
                             ast.AsyncFunctionDef)) and node.body \
                and isinstance(node.body[0], ast.Expr) \
                and isinstance(node.body[0].value, ast.Constant):
            exempt.add(id(node.body[0].value))

    bindings = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                bindings[a.asname or a.name.split(".")[0]] = \
                    a.name if a.asname else a.name.split(".")[0]
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
            for a in node.names:
                if a.name != "*":
                    bindings[a.asname or a.name] = f"{node.module}.{a.name}"

    def resolve(dotted: str) -> str:
        head, _, rest = dotted.partition(".")
        origin = bindings.get(head)
        return f"{origin}.{rest}" if origin and rest else origin or dotted

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            names = []
            if node.module:
                names.append(node.module)
            for a in node.names:
                if a.name == "*":
                    problems.append(f"{filename}:{node.lineno}: star import")
                else:
                    names.append(a.name if node.level else
                                 f"{node.module}.{a.name}" if node.module else a.name)
                    if node.level and node.module:
                        names.append(f"{node.module}.{a.name}")
            if node.level:
                for name in names:
                    if set(name.split(".")) & _OLD_LEAVES and not _banned(name):
                        problems.append(f"{filename}:{node.lineno}: "
                                        f"old-stack relative import {name}")
        else:
            names = []
        for name in names:
            if _banned(name):
                problems.append(f"{filename}:{node.lineno}: old-stack import {name}")
            elif _dangerous(name):
                problems.append(f"{filename}:{node.lineno}: process spawning "
                                f"{name} imported into the new chain")
        if isinstance(node, ast.Attribute) and _dangerous(resolve(_dotted(node))):
            problems.append(f"{filename}:{node.lineno}: process spawning "
                            f"{resolve(_dotted(node))} in the new chain")
        if isinstance(node, ast.Call):
            dotted = _dotted(node.func)
            resolved = resolve(dotted)
            if dotted.rsplit(".", 1)[-1] in _BANNED_CALLS \
                    or resolved.rsplit(".", 1)[-1] in _BANNED_CALLS:
                problems.append(f"{filename}:{node.lineno}: dynamic loading {dotted}")
            if _dangerous(resolved) or _banned(resolved.split(".")[0]) \
                    and resolved.split(".")[0] in _BANNED_MODULES:
                problems.append(f"{filename}:{node.lineno}: process spawning "
                                f"{resolved} in the new chain")
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) \
                and id(node) not in exempt and _literal_is_old(node.value):
            problems.append(f"{filename}:{node.lineno}: old-stack literal "
                            f"{node.value!r}")
    return problems

def check_freeze_gate(root: Path = ROOT) -> list:
    """Classify every script; scan the new chain; verify the probe markers."""
    problems = []
    # R2/R3: recursive, and suffix-blind -- everything under scripts/ is
    # script surface (.bash, extensionless and the next spelling too),
    # and unclassified is red.
    scripts = {p.relative_to(root).as_posix()
               for p in (root / "scripts").rglob("*")
               if p.is_file() and "__pycache__" not in p.parts}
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
    """Passthrough only: a committed file and the hash it must have.

    ``declaration_sha256`` has exactly one meaning in both repos (R2):
    the core canonical-JSON hash of the declaration mapping
    (``declaration.declaration_sha256``: sort_keys, compact separators,
    ensure_ascii=False), so formatting a file does not change its
    identity.  The file-bytes hash is reported under its own name,
    ``declaration_file_sha256``, never as the declaration hash.  Parsing
    JSON here judges no semantics; the core validates those.
    """
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256 or ""):
        raise CleanChainError("declaration hash must be a full sha256 digest")
    path = Path(path)
    if not path.is_file():
        raise CleanChainError(f"declaration file missing: {path.name}")
    raw = path.read_bytes()
    try:
        declaration = _strict_json_loads(raw)
    except (ValueError, UnicodeDecodeError) as exc:
        raise CleanChainError(f"declaration file is not JSON: {exc}") from exc
    if not isinstance(declaration, dict):
        raise CleanChainError("declaration file must contain a JSON object")
    actual = _canonical_sha256(declaration)
    if actual != expected_sha256:
        raise CleanChainError("declaration canonical hash does not match "
                              "the declared pin")
    return {"declaration_file": path.name, "declaration_sha256": actual,
            "declaration_file_sha256": hashlib.sha256(raw).hexdigest()}

def _canonical_sha256(obj) -> str:
    return hashlib.sha256(json.dumps(
        obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        allow_nan=False).encode()).hexdigest()


def _strict_json_loads(text):
    """One reading only (R3): duplicate keys and NaN/Infinity refuse,
    matching the core ``strict_json_loads``."""
    def no_duplicates(pairs):
        out = {}
        for key, value in pairs:
            if key in out:
                raise ValueError(f"duplicate JSON key {key!r}")
            out[key] = value
        return out
    def no_constant(name):
        raise ValueError(f"{name} is not JSON")
    return json.loads(text, object_pairs_hook=no_duplicates,
                      parse_constant=no_constant)


def _anchor_path(path: Path) -> Path:
    return path.with_name(path.name + ".head.json")


def verify_ledger_rows(rows: list, *, anchor: dict) -> list:
    """Full chain + anchor (R2): edited history, removed middle/tail red."""
    problems, previous = [], None
    if not isinstance(anchor, dict) or set(anchor) != {"rows", "head_record_sha256"}:
        return ["anchor must be {rows, head_record_sha256}"]
    if anchor["rows"] != len(rows):
        problems.append(f"row count {len(rows)} != anchored {anchor['rows']}")
    head = rows[-1].get("record_sha256") if rows and isinstance(rows[-1], dict) else None
    if head != anchor["head_record_sha256"]:
        problems.append("head_record_sha256 does not match the anchor")
    for index, row in enumerate(rows):
        if not isinstance(row, dict) or not {"previous_record_sha256",
                                              "record_sha256"} <= set(row):
            problems.append(f"row {index}: chain keys missing"); continue
        if row["previous_record_sha256"] != previous:
            problems.append(f"row {index}: previous_record_sha256 mismatch")
        body = {k: v for k, v in row.items() if k != "record_sha256"}
        if _canonical_sha256(body) != row["record_sha256"]:
            problems.append(f"row {index}: record_sha256 does not match its content")
        previous = row["record_sha256"]
    return problems


def append_ledger_row(path, row: dict) -> dict:
    """Land one core-built ledger row, separate from any result artifact.

    The WHOLE existing chain and its head anchor are verified before
    appending (R2: checking only the tail accepted edited history), and
    the anchor is advanced with the row.  The row's meaning is the core
    repo's; a row that does not chain on refuses instead of forking.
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
        for number, line in enumerate(
                path.read_text(encoding="utf-8").splitlines(), 1):
            if not line.strip():
                raise CleanChainError(f"{path.name}:{number}: blank ledger line")
            existing.append(_strict_json_loads(line))
    side = _anchor_path(path)
    anchor = _strict_json_loads(side.read_text(encoding="utf-8")) if side.exists() else None
    if existing and anchor is None:
        raise CleanChainError("refusing to append to an unanchored ledger")
    if not existing and anchor is not None and anchor.get("rows"):
        raise CleanChainError("ledger empty/missing but its anchor records rows")
    problems = verify_ledger_rows(
        existing, anchor=anchor or {"rows": 0, "head_record_sha256": None})
    if problems:
        raise CleanChainError(f"refusing to append to a broken ledger: {problems}")
    tail = existing[-1]["record_sha256"] if existing else None
    if row["previous_record_sha256"] != tail:
        raise CleanChainError("ledger row does not chain onto this file's tail "
                              "(edited history, a missing row, or the wrong book)")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(row, sort_keys=True, ensure_ascii=False,
                                    allow_nan=False) + "\n")
    tmp = side.with_name(side.name + ".tmp")
    tmp.write_text(json.dumps({"rows": len(existing) + 1,
                               "head_record_sha256": row["record_sha256"]},
                              sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(side)
    return {"ledger_file": path.name, "rows": len(existing) + 1,
            "record_sha256": row["record_sha256"]}
